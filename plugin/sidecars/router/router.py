#!/usr/bin/env python3
"""Antigravity Sidecar router for session-bus.

Watches ~/.gemini/antigravity/session-bus/bus.sqlite and proactively delivers
queued cross-project messages to target conversations via the official
`agentapi send-message <conversation_id> <prompt>` CLI provided inside Sidecars.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

PLUGIN_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PLUGIN_ROOT / "lib"))

import bus_core  # noqa: E402

POLL_INTERVAL_SECONDS = 1.0
HEARTBEAT_INTERVAL_SECONDS = 5.0
SYNC_INTERVAL_SECONDS = 15.0
SUPERVISE_INTERVAL_SECONDS = 5.0
SUPERVISE_IDLE_GRACE_SECONDS = 10.0
BATCH_IDLE_GRACE_SECONDS = 10.0
SUPERVISE_STALLED_RUNNING_SECONDS = bus_core.DEFAULT_STALLED_RUNNING_SECONDS
MAX_PUSH_ATTEMPTS = 4
MAX_BUSY_WAIT_SECONDS = 120.0
AGENTAPI_SIGKILL_COOLDOWN_SECONDS = 600.0
URGENT_STUCK_NOTIFY_SECONDS = 5.0
URGENT_NOTIFY_MAX_AGE_SECONDS = 3600.0
RC9_RECOVERY_MAX_AGE_SECONDS = 6 * 3600.0
RUNNING = True
BUSY_WAIT_STARTED: dict[str, float] = {}
AGENTAPI_COOLDOWN_UNTIL = 0.0
NOTIFIED_STUCK_MSG_IDS: set[str] = set()


def _handle_stop(signum, frame):
    global RUNNING
    RUNNING = False


def log(msg: str) -> None:
    sys.stderr.write(f"[{bus_core.utc_now_iso()}] [session-bus-router] {msg}\n")
    sys.stderr.flush()


def find_agentapi_cmd() -> list[str]:
    """Resolve official Antigravity agentapi command (matches built-in Sidecars)."""
    exe = (os.environ.get("ANTIGRAVITY_AGENTAPI_EXE") or "").strip()
    if exe and os.path.exists(exe):
        if Path(exe).name.lower().startswith("agentapi"):
            return [exe]
        return [exe, "agentapi"]
    which = shutil.which("agentapi") or ""
    return [which] if which else []


def find_agentapi() -> str:
    cmd = find_agentapi_cmd()
    return cmd[0] if cmd else ""


def probe_agentapi_health(agentapi_cmd: str | list[str]) -> tuple[bool, str]:
    """Run a single lightweight `agentapi --help` probe on startup to clear stale rc=-9 errors."""
    base = [agentapi_cmd] if isinstance(agentapi_cmd, str) and agentapi_cmd else (
        list(agentapi_cmd) if isinstance(agentapi_cmd, list) else []
    )
    if not base:
        return False, "agentapi binary not found on Sidecar PATH"
    try:
        proc = subprocess.run(
            [*base, "--help"],
            capture_output=True,
            text=True,
            timeout=8,
        )
    except subprocess.TimeoutExpired:
        return False, "agentapi --help health probe timed out after 8s"
    except OSError as exc:
        return False, f"Failed to execute agentapi health probe: {exc}"
    if proc.returncode == 0:
        return True, ""
    if proc.returncode == -9 or proc.returncode == 137:
        return False, (
            "rc=-9 (macOS 26.6 XNU SIGKILL / Code Signature Invalid on Antigravity 232MB language_server agentapi — "
            "known upstream OS/binary re-exec issue that may recur minutes after reboot; do NOT repeatedly reboot macOS — "
            "rely on watcher/PreInvocation inbox or click the target conversation link to wake it)"
        )
    err = (proc.stderr or proc.stdout or "").strip()[:240]
    return False, f"rc={proc.returncode}" + (f" | {err}" if err else "")


def update_heartbeat(
    conn,
    started_at: str,
    agentapi_path: str,
    last_error: str = "",
    pushed_delta: int = 0,
    failed_delta: int = 0,
    clear_error: bool = False,
) -> None:
    def _op() -> None:
        now = bus_core.utc_now_iso()
        has_ls = 1 if bus_core.ls_api_available() else 0
        ls_addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "")
        conn.execute(
            """
            INSERT INTO router_status (
                id, pid, started_at, last_heartbeat_at, agentapi_path,
                has_ls_api, ls_address, last_error, pushed_count, failed_count
            )
            VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                pid = excluded.pid,
                started_at = CASE WHEN router_status.pid != excluded.pid THEN excluded.started_at ELSE router_status.started_at END,
                last_heartbeat_at = excluded.last_heartbeat_at,
                agentapi_path = excluded.agentapi_path,
                has_ls_api = excluded.has_ls_api,
                ls_address = excluded.ls_address,
                last_error = CASE
                    WHEN ? THEN ''
                    WHEN excluded.last_error != '' THEN excluded.last_error
                    ELSE router_status.last_error
                END,
                pushed_count = router_status.pushed_count + excluded.pushed_count,
                failed_count = router_status.failed_count + excluded.failed_count
            """,
            (
                os.getpid(),
                started_at,
                now,
                agentapi_path,
                has_ls,
                ls_addr,
                last_error,
                pushed_delta,
                failed_delta,
                1 if clear_error else 0,
            ),
        )
        conn.commit()

    bus_core.run_with_db_retry(conn, _op)


def target_is_running(target_cid: str) -> bool:
    resp = bus_core.call_conversation_service(
        "GetConversation", {"conversationId": target_cid}, timeout=2.5
    )
    if not resp:
        return False
    state = resp.get("state") or {}
    return state.get("runState") == "RUN_STATE_RUNNING"


def push_via_agentapi(
    agentapi_cmd: str | list[str], target_cid: str, formatted_prompt: str, title: str = ""
) -> tuple[bool, str]:
    base = [agentapi_cmd] if isinstance(agentapi_cmd, str) else list(agentapi_cmd)
    cmd = [*base, "send-message"]
    if title:
        cmd.append(f"--title={title[:120]}")
    cmd.extend([target_cid, formatted_prompt])
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except subprocess.TimeoutExpired:
        return False, "agentapi send-message timed out after 30s"
    except OSError as exc:
        return False, f"Failed to execute agentapi: {exc}"

    out = (proc.stdout or "").strip()
    err = (proc.stderr or "").strip()
    if proc.returncode == -9 or proc.returncode == 137:
        detail = (
            "rc=-9 (macOS 26.6 XNU SIGKILL / Code Signature Invalid on Antigravity 232MB language_server agentapi — "
            "known upstream OS/binary re-exec issue that may recur minutes after reboot; do NOT repeatedly reboot macOS — "
            "rely on watcher/PreInvocation inbox or click the target conversation link to wake it)"
        )
        return False, detail
    detail = " | ".join(p for p in [f"rc={proc.returncode}", out[:300], err[:300]] if p)
    return proc.returncode == 0, detail


def process_queued_messages(conn, agentapi_cmd: str | list[str]) -> tuple[int, int, str]:
    global AGENTAPI_COOLDOWN_UNTIL
    cmd_list = [agentapi_cmd] if isinstance(agentapi_cmd, str) and agentapi_cmd else (
        list(agentapi_cmd) if isinstance(agentapi_cmd, list) else []
    )
    rows = conn.execute(
        """
        SELECT * FROM messages
        WHERE status = 'queued' AND delivery_mode IN ('auto', 'push')
        ORDER BY
            CASE priority WHEN 'high' THEN 0 WHEN 'normal' THEN 1 ELSE 2 END,
            created_at ASC
        LIMIT 30
        """
    ).fetchall()
    if not rows:
        return 0, 0, ""

    pushed = 0
    failed = 0
    last_err = ""
    for row in rows:
        msg = dict(row)
        msg_id = msg["msg_id"]
        target_cid = msg["to_conversation_id"]

        # Back off immediately during SIGKILL cooldown to avoid spamming macOS DiagnosticReports
        # while still letting fallback watcher / PreInvocation hook deliver cleanly.
        if time.monotonic() < AGENTAPI_COOLDOWN_UNTIL:
            now = bus_core.utc_now_iso()
            conn.execute(
                """
                UPDATE messages
                SET status = 'push_failed',
                    last_error = 'agentapi temporarily unavailable (rc=-9 cooldown); falling back to hook/watcher',
                    updated_at = ?
                WHERE msg_id = ?
                """,
                (now, msg_id),
            )
            conn.commit()
            continue

        if not cmd_list:
            now = bus_core.utc_now_iso()
            last_err = "agentapi binary not found on Sidecar PATH"
            conn.execute(
                """
                UPDATE messages
                SET status = 'push_failed', last_error = ?, updated_at = ?
                WHERE msg_id = ?
                """,
                (last_err, now, msg_id),
            )
            conn.commit()
            failed += 1
            continue

        # Avoid interrupting a busy conversation while it is actively executing a turn,
        # without burning push retry attempts.
        if target_is_running(target_cid):
            first_seen = BUSY_WAIT_STARTED.setdefault(msg_id, time.monotonic())
            waited = time.monotonic() - first_seen
            if waited < MAX_BUSY_WAIT_SECONDS:
                log(f"Target {target_cid} is RUNNING; deferring {msg_id} ({waited:.0f}s/{MAX_BUSY_WAIT_SECONDS:.0f}s)")
                continue
        BUSY_WAIT_STARTED.pop(msg_id, None)

        prompt = bus_core.format_cross_session_prompt(msg)
        sender_label = msg.get("from_title") or msg["from_conversation_id"][:8]
        subj = msg.get("subject") or ("Reply" if msg.get("in_reply_to") else "Cross-session message")
        push_title = f"Session Bus · {sender_label}: {subj}"
        ok, detail = push_via_agentapi(cmd_list, target_cid, prompt, title=push_title)
        now = bus_core.utc_now_iso()
        if ok:
            AGENTAPI_COOLDOWN_UNTIL = 0.0
            conn.execute(
                """
                UPDATE messages
                SET status = 'pushed',
                    delivery_method = 'sidecar_agentapi',
                    delivery_attempts = delivery_attempts + 1,
                    last_error = '',
                    delivered_at = ?,
                    updated_at = ?
                WHERE msg_id = ?
                """,
                (now, now, msg_id),
            )
            conn.commit()
            pushed += 1
            log(f"Pushed {msg_id} -> {target_cid} ({detail})")
        else:
            attempts = int(msg["delivery_attempts"]) + 1
            if "rc=-9" in detail:
                # Binary killed by macOS code-signing; fail fast and cool down 60s instead of 4x crash dumps.
                AGENTAPI_COOLDOWN_UNTIL = time.monotonic() + AGENTAPI_SIGKILL_COOLDOWN_SECONDS
                new_status = "push_failed"
            else:
                new_status = "push_failed" if attempts >= MAX_PUSH_ATTEMPTS else "queued"
            conn.execute(
                """
                UPDATE messages
                SET status = ?,
                    delivery_attempts = ?,
                    last_error = ?,
                    updated_at = ?
                WHERE msg_id = ?
                """,
                (new_status, attempts, detail, now, msg_id),
            )
            conn.commit()
            failed += 1
            last_err = detail
            log(f"Push attempt {attempts} failed for {msg_id} -> {target_cid}: {detail}")
    return pushed, failed, last_err


def process_queued_commands(conn, agentapi_cmd: str | list[str]) -> None:
    cmd_list = [agentapi_cmd] if isinstance(agentapi_cmd, str) and agentapi_cmd else (
        list(agentapi_cmd) if isinstance(agentapi_cmd, list) else []
    )
    rows = conn.execute(
        "SELECT * FROM commands WHERE status = 'queued' ORDER BY created_at ASC LIMIT 5"
    ).fetchall()
    for row in rows:
        cmd_id = row["cmd_id"]
        cmd_type = row["cmd_type"]
        payload = json.loads(row["payload_json"])
        now = bus_core.utc_now_iso()
        if cmd_type == "new_conversation":
            # Prefer ConversationService if available in Sidecar env so projectId/title/model are respected.
            cs_body = {
                "title": payload.get("title", ""),
                "model": bus_core.resolve_model_alias(payload.get("model", "flash")),
                "tags": payload.get("tags", []),
                "prompt": [{"text": payload["prompt"]}],
            }
            if payload.get("project_id"):
                cs_body["projectId"] = payload["project_id"]
            resp, cs_err = bus_core.call_conversation_service_detailed("CreateConversation", cs_body, timeout=10.0)
            if resp and "conversation" in resp:
                child_cid = str((resp.get("conversation") or {}).get("id") or "")
                parent_cid = str(payload.get("parent_conversation_id") or "").strip()
                if child_cid and parent_cid and bool(payload.get("notify_parent_on_stop", True)):
                    try:
                        bus_core.register_supervised_child(
                            conn,
                            child_conversation_id=child_cid,
                            parent_conversation_id=parent_cid,
                            model=cs_body["model"],
                            title=cs_body["title"],
                            ttl_minutes=int(
                                payload.get("supervise_ttl_minutes", bus_core.DEFAULT_SUPERVISE_TTL_MINUTES)
                            ),
                            created_at=str(payload.get("registered_at") or now),
                        )
                    except Exception as exc:
                        log(f"Failed to register supervision for {child_cid}: {exc}")
                conn.execute(
                    "UPDATE commands SET status='done', result_json=?, updated_at=? WHERE cmd_id=?",
                    (json.dumps(resp, ensure_ascii=False), now, cmd_id),
                )
                conn.commit()
                log(f"Executed {cmd_id} via ConversationService/CreateConversation")
                continue
            if cs_err and not cs_err.get("transport_error"):
                conn.execute(
                    "UPDATE commands SET status='failed', result_json=?, last_error=?, updated_at=? WHERE cmd_id=?",
                    (json.dumps(cs_err, ensure_ascii=False), cs_err.get("message", "")[:400], now, cmd_id),
                )
                conn.commit()
                log(f"Command {cmd_id} rejected by CreateConversation: {cs_err.get('code')} {cs_err.get('message')}")
                continue
            if cmd_list:
                proc = subprocess.run(
                    [*cmd_list, "new-conversation", "--", payload["prompt"]],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                if proc.returncode == 0:
                    conn.execute(
                        "UPDATE commands SET status='done', result_json=?, updated_at=? WHERE cmd_id=?",
                        (json.dumps({"stdout": proc.stdout.strip()}, ensure_ascii=False), now, cmd_id),
                    )
                else:
                    conn.execute(
                        "UPDATE commands SET status='failed', last_error=?, updated_at=? WHERE cmd_id=?",
                        ((proc.stderr or proc.stdout).strip()[:400], now, cmd_id),
                    )
                conn.commit()
            else:
                conn.execute(
                    "UPDATE commands SET status='failed', last_error='agentapi unavailable', updated_at=? WHERE cmd_id=?",
                    (now, cmd_id),
                )
                conn.commit()


def _sanitize_alert_field(value: str, max_len: int = 400) -> str:
    text = (value or "").strip()
    if not text:
        return ""
    if bus_core.detect_secret(text):
        return "[redacted: matched credential-like pattern]"
    return text[:max_len]


def process_supervised_children(
    conn,
    idle_grace_seconds: float = SUPERVISE_IDLE_GRACE_SECONDS,
    stalled_running_seconds: float = SUPERVISE_STALLED_RUNNING_SECONDS,
    now_dt: datetime | None = None,
) -> int:
    """Monitor supervised child sessions and alert parents fast on quota/error/mid-run stop/pseudo-RUNNING stall."""
    cur_dt = now_dt or datetime.now(timezone.utc)
    now_iso = cur_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    bus_core.cleanup_expired_supervised_children(conn, now_iso=now_iso)
    rows = bus_core.list_active_supervised_children(conn, now_iso=now_iso)
    if not rows:
        return 0

    alerted = 0
    for row in rows:
        child_cid = row["child_conversation_id"]
        parent_cid = row["parent_conversation_id"]
        try:
            if bus_core.has_child_messaged_parent(conn, child_cid, parent_cid, since_iso=row["created_at"]):
                bus_core.update_supervised_child(conn, child_cid, notified=1, resolution="child_reported")
                log(f"Supervised child {child_cid} already messaged parent {parent_cid}; closing cleanly.")
                continue

            live_conv, cs_err = bus_core.call_conversation_service_detailed(
                "GetConversation", {"conversationId": child_cid}, timeout=2.5
            )
            health = bus_core.inspect_transcript_health(child_cid)
            live_state = (live_conv.get("state") if isinstance(live_conv, dict) else None) or {}
            live_ann = (live_conv.get("annotations") if isinstance(live_conv, dict) else None) or {}
            run_state = str(live_state.get("runState") or "")
            child_title = str(live_ann.get("title") or row["title"] or child_cid[:8])
            child_model = str(health.get("last_model") or row["model"] or "")
            incomplete_stop = bus_core.compute_incomplete_stop(health, run_state)
            stalled_running, stalled_seconds = bus_core.compute_stalled_running(
                health,
                run_state,
                threshold_seconds=stalled_running_seconds,
                now_dt=cur_dt,
                created_at=row["created_at"],
            )
            is_idle_or_stopped = bool(run_state) and run_state != "RUN_STATE_RUNNING"

            trigger_reason = ""
            if health["quota_exhausted"]:
                trigger_reason = "quota_exhausted"
            elif health["trailing_error"]:
                trigger_reason = "trailing_error"
            elif (
                live_conv is None
                and cs_err
                and not cs_err.get("transport_error")
                and (
                    cs_err.get("http_status") == 404
                    or "not_found" in str(cs_err.get("code", "")).lower()
                )
            ):
                run_state = "NOT_FOUND"
                trigger_reason = "child_not_found"
            elif stalled_running:
                trigger_reason = "stalled_running"
            elif is_idle_or_stopped:
                if not row["idle_since"]:
                    bus_core.update_supervised_child(conn, child_cid, idle_since=now_iso)
                    continue
                idle_dt = bus_core.parse_iso_utc(row["idle_since"])
                idle_secs = (cur_dt - idle_dt).total_seconds() if idle_dt else idle_grace_seconds
                if idle_secs >= idle_grace_seconds:
                    trigger_reason = "incomplete_stop_idle" if incomplete_stop else "idle_without_parent_report"
                else:
                    continue
            elif run_state == "RUN_STATE_RUNNING" and row["idle_since"]:
                bus_core.update_supervised_child(conn, child_cid, idle_since="")
                continue
            else:
                continue

            # Final race check right before enqueuing alert.
            if bus_core.has_child_messaged_parent(conn, child_cid, parent_cid, since_iso=row["created_at"]):
                bus_core.update_supervised_child(conn, child_cid, notified=1, resolution="child_reported")
                continue

            fallback_recommended = bool(
                health["quota_exhausted"]
                or health["trailing_error"]
                or incomplete_stop
                or stalled_running
                or trigger_reason == "child_not_found"
                or (is_idle_or_stopped and not health["has_assistant_reply"])
            )
            safe_title = _sanitize_alert_field(child_title, 120) or child_cid[:8]
            safe_error = _sanitize_alert_field(health.get("last_error", ""), 400) or "(none)"
            step_type = health.get("last_meaningful_type") or health.get("last_step_type") or "(none)"
            step_status = health.get("last_meaningful_status") or health.get("last_step_status") or "(none)"
            lines = [
                "[SESSION-BUS SUPERVISED CHILD STOP ALERT]",
                "A supervised child session stopped, stalled, or hit an error without messaging this parent session.",
                "",
                f"- child_conversation_id: {child_cid}",
                f"- title: {safe_title}",
                f"- model: {child_model or '(unknown)'}",
                f"- trigger_reason: {trigger_reason}",
                f"- run_state: {run_state or '(unknown)'}",
                f"- quota_exhausted: {bool(health['quota_exhausted'])}",
                f"- trailing_error: {bool(health['trailing_error'])}",
                f"- incomplete_stop: {bool(incomplete_stop)}",
                f"- stalled_running: {bool(stalled_running)}",
                f"- stalled_seconds: {stalled_seconds if stalled_seconds is not None else '(n/a)'}",
                f"- has_assistant_reply: {bool(health['has_assistant_reply'])}",
                f"- last_step_type: {step_type}",
                f"- last_step_status: {step_status}",
                f"- last_step_at: {health.get('last_step_at') or '(none)'}",
                f"- last_error: {safe_error}",
                f"- fallback_recommended: {fallback_recommended}",
            ]
            if health.get("last_assistant_text"):
                snippet = _sanitize_alert_field(health["last_assistant_text"], 220).replace("\n", " ")
                lines.append(f"- last_assistant_snippet: {snippet}")
            lines.extend(
                [
                    "",
                    "Recommended action: inspect partial on-disk outputs and/or call "
                    f"`get_session(target={child_cid!r}, tail_messages=8)` to recover checkpoint progress "
                    "or immediately fall back to your primary workflow instead of waiting for a long watchdog timer.",
                ]
            )
            bus_core.enqueue_message(
                conn,
                from_conversation_id=child_cid,
                to=parent_cid,
                subject=f"[Child Stop Alert] {safe_title[:60]} ({trigger_reason})",
                message="\n".join(lines),
                expect_reply=False,
                priority="high",
                delivery_mode="auto",
                idempotency_key=f"child-stop:{child_cid}",
            )
            bus_core.update_supervised_child(
                conn,
                child_cid,
                notified=1,
                resolution=f"alerted_parent:{trigger_reason}",
            )
            alerted += 1
            log(f"Alerted parent {parent_cid} for supervised child {child_cid} ({trigger_reason})")
        except Exception as exc:
            log(f"Supervision check failed for child {child_cid}: {exc}")
    return alerted


def _send_macos_notification(title: str, subtitle: str, body: str) -> bool:
    if sys.platform != "darwin":
        return False

    def _esc(val: str) -> str:
        return (val or "").replace("\\", "\\\\").replace('"', '\\"').replace("\r", " ").replace("\n", " ")[:200]

    script = (
        f'display notification "{_esc(body)}" '
        f'with title "{_esc(title)}" '
        f'subtitle "{_esc(subtitle)}"'
    )
    try:
        proc = subprocess.run(["osascript", "-e", script], capture_output=True, text=True, timeout=4)
        return proc.returncode == 0
    except Exception:
        return False


def notify_stuck_urgent_messages(
    conn,
    *,
    stuck_seconds: float = URGENT_STUCK_NOTIFY_SECONDS,
    max_age_seconds: float = URGENT_NOTIFY_MAX_AGE_SECONDS,
    now_dt: datetime | None = None,
    notifier=_send_macos_notification,
) -> int:
    """Alert the user once on macOS if an expect_reply=1 message stalls on an asleep target."""
    if bus_core.router_push_ready(conn):
        return 0
    cur_dt = now_dt or datetime.now(timezone.utc)
    rows = conn.execute(
        """
        SELECT msg_id, from_conversation_id, from_title, to_conversation_id, to_title, subject, created_at
        FROM messages
        WHERE expect_reply = 1
          AND status IN ('queued', 'queued_watcher', 'push_failed', 'inbox_only')
          AND (read_at = '' OR read_at IS NULL)
        ORDER BY created_at ASC
        LIMIT 15
        """
    ).fetchall()
    if not rows:
        return 0

    sent = 0
    active_cids = {w["conversation_id"] for w in bus_core.get_active_watchers(conn)}
    for row in rows:
        msg = dict(row)
        msg_id = msg["msg_id"]
        if msg_id in NOTIFIED_STUCK_MSG_IDS:
            continue
        if msg["to_conversation_id"] in active_cids:
            continue
        created_dt = bus_core.parse_iso_utc(msg.get("created_at"))
        if not created_dt:
            continue
        age = (cur_dt - created_dt).total_seconds()
        if age < stuck_seconds or age > max_age_seconds:
            continue
        sender = (msg.get("from_title") or msg["from_conversation_id"][:8]).strip()
        target = (msg.get("to_title") or msg["to_conversation_id"][:8]).strip()
        subj = (msg.get("subject") or "Cross-project question").strip()
        NOTIFIED_STUCK_MSG_IDS.add(msg_id)
        if len(NOTIFIED_STUCK_MSG_IDS) > 500:
            NOTIFIED_STUCK_MSG_IDS.clear()
            NOTIFIED_STUCK_MSG_IDS.add(msg_id)
        ok = notifier(
            "Session Bus · Urgent Reply Waiting",
            f"{sender} -> {target}",
            f"'{subj}' waiting {int(age)}s for asleep session {target}. Open {target} to deliver.",
        )
        if ok:
            sent += 1
            log(f"Sent stuck-urgent macOS notification for {msg_id} ({sender} -> {target})")
    return sent


def process_active_batches(
    conn,
    *,
    now_dt: datetime | None = None,
    get_conv_fn=None,
    inspect_fn=None,
    read_tail_fn=None,
) -> int:
    """Track broadcast batches silently and push ONE consolidated summary when all targets finish."""
    batches = bus_core.list_active_batches(conn)
    if not batches:
        return 0

    cur_dt = now_dt or datetime.now(timezone.utc)
    now_iso = cur_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    get_conv = get_conv_fn or (
        lambda cid: bus_core.call_conversation_service("GetConversation", {"conversationId": cid}, timeout=2.5)
    )
    inspect_health = inspect_fn or bus_core.inspect_transcript_health
    read_tail = read_tail_fn or bus_core.read_transcript_tail
    push_ready = bus_core.router_push_ready(conn)
    finalized = 0

    for batch in batches:
        batch_id = batch["batch_id"]
        created_dt = bus_core.parse_iso_utc(batch.get("created_at")) or cur_dt
        expires_dt = bus_core.parse_iso_utc(batch.get("expires_at")) or cur_dt
        timeout_sec = max(60, int(batch.get("timeout_seconds") or 1800))
        hard_cap_sec = max(timeout_sec * 2, timeout_sec + 1800)
        hard_cap_dt = datetime.fromtimestamp(created_dt.timestamp() + hard_cap_sec, tz=timezone.utc)

        rows = conn.execute(
            """
            SELECT bi.*, m.status AS msg_status, m.delivered_at, m.read_at,
                   m.ack_note, m.last_error AS msg_error
            FROM batch_items bi
            LEFT JOIN messages m ON m.msg_id = bi.msg_id
            WHERE bi.batch_id = ?
            ORDER BY bi.rowid ASC
            """,
            (batch_id,),
        ).fetchall()

        any_actively_running = False
        pending_items: list[dict] = []

        for row in rows:
            item = dict(row)
            msg_id = item["msg_id"]
            to_cid = item["to_conversation_id"]
            cur_status = item["item_status"] or "pending"
            if cur_status in bus_core.BATCH_TERMINAL_STATUSES:
                continue

            # 1) Explicit reply_message check (must run before read_at fallback so
            #    blocking clarifying questions with expect_reply=1 stay open!)
            rep = conn.execute(
                """
                SELECT body, expect_reply FROM messages
                WHERE in_reply_to = ?
                ORDER BY created_at DESC LIMIT 1
                """,
                (msg_id,),
            ).fetchone()
            if rep and not bool(rep["expect_reply"]):
                snippet = " ".join(str(rep["body"] or "").strip().split())[:300]
                bus_core.update_batch_item(
                    conn, batch_id, msg_id, item_status="replied", receipt_note=snippet or "Replied"
                )
                continue

            # 2) Explicit ack_message (skip if item is waiting on a blocking clarifying question)
            waiting_clarification = cur_status == "needs_clarification" or bool(rep and bool(rep["expect_reply"]))
            if item.get("read_at") and not waiting_clarification:
                note = (item.get("ack_note") or item.get("receipt_note") or "Acknowledged").strip()
                bus_core.update_batch_item(conn, batch_id, msg_id, item_status="acked", receipt_note=note)
                continue

            msg_status = item.get("msg_status") or ""
            # 3) Per-target push failure while agentapi itself is healthy
            if msg_status == "push_failed" and push_ready:
                err_txt = (item.get("msg_error") or "push_failed").strip()[:240]
                bus_core.update_batch_item(conn, batch_id, msg_id, item_status="failed", receipt_note=err_txt)
                continue

            if msg_status in ("pushed", "delivered_watcher", "delivered_hook"):
                if cur_status == "pending":
                    cur_status = "delivered"
                    bus_core.update_batch_item(conn, batch_id, msg_id, item_status="delivered")

                delivered_dt = bus_core.parse_iso_utc(item.get("delivered_at")) or created_dt
                live_conv = get_conv(to_cid)
                run_state = ""
                if isinstance(live_conv, dict):
                    run_state = str((live_conv.get("state") or {}).get("runState") or "")
                health = inspect_health(to_cid)
                last_step_dt = bus_core.parse_iso_utc(health.get("last_step_at"))
                last_err_dt = bus_core.parse_iso_utc(health.get("last_error_at"))
                if waiting_clarification:
                    clar_dt = bus_core.parse_iso_utc(item.get("updated_at")) or delivered_dt
                    has_fresh_activity = bool(last_step_dt and clar_dt and last_step_dt > clar_dt)
                else:
                    has_fresh_activity = bool(last_step_dt and last_step_dt >= delivered_dt)
                has_fresh_error = bool(last_err_dt and last_err_dt >= delivered_dt)

                stalled_running, stalled_sec = bus_core.compute_stalled_running(
                    health,
                    run_state,
                    threshold_seconds=SUPERVISE_STALLED_RUNNING_SECONDS,
                    now_dt=cur_dt,
                    created_at=item.get("delivered_at") or batch.get("created_at") or "",
                )
                if has_fresh_error and health.get("quota_exhausted"):
                    bus_core.update_batch_item(
                        conn,
                        batch_id,
                        msg_id,
                        item_status="failed",
                        receipt_note=f"quota_exhausted: {(health.get('last_error') or '')[:200]}",
                    )
                    continue
                if has_fresh_error and health.get("trailing_error"):
                    bus_core.update_batch_item(
                        conn,
                        batch_id,
                        msg_id,
                        item_status="failed",
                        receipt_note=f"api_error: {(health.get('last_error') or '')[:200]}",
                    )
                    continue

                if run_state == "RUN_STATE_RUNNING":
                    if stalled_running:
                        bus_core.update_batch_item(
                            conn,
                            batch_id,
                            msg_id,
                            item_status="failed",
                            receipt_note=f"stalled_running ({int(stalled_sec or 0)}s without progress)",
                        )
                        continue
                    any_actively_running = True
                    bus_core.update_batch_item(
                        conn, batch_id, msg_id, item_status="running", seen_running=1, idle_since=""
                    )
                    item["item_status"] = "running"
                    pending_items.append(item)
                    continue

                # Target is idle/stopped after running or producing fresh transcript activity
                if run_state and run_state != "RUN_STATE_RUNNING" and (
                    int(item.get("seen_running") or 0) == 1 or has_fresh_activity
                ):
                    idle_since = item.get("idle_since") or ""
                    if not idle_since:
                        bus_core.update_batch_item(conn, batch_id, msg_id, idle_since=now_iso)
                        pending_items.append(item)
                        continue
                    idle_dt = bus_core.parse_iso_utc(idle_since)
                    if idle_dt and (cur_dt - idle_dt).total_seconds() < BATCH_IDLE_GRACE_SECONDS:
                        pending_items.append(item)
                        continue
                    if has_fresh_activity and bus_core.compute_incomplete_stop(health, run_state):
                        bus_core.update_batch_item(
                            conn,
                            batch_id,
                            msg_id,
                            item_status="failed",
                            receipt_note="stopped mid-run before final assistant reply",
                        )
                        continue
                    snippet = ""
                    try:
                        tail = read_tail(to_cid, tail_messages=4)
                        for m in reversed(tail):
                            if m.get("role") == "assistant" and m.get("text"):
                                snippet = " ".join(str(m["text"]).strip().split())[:240]
                                break
                    except Exception:
                        snippet = ""
                    bus_core.update_batch_item(
                        conn,
                        batch_id,
                        msg_id,
                        item_status="completed_no_ack",
                        receipt_note=snippet or "Completed turn (no explicit ack_message)",
                    )
                    continue

            pending_items.append(item)

        final_status = ""
        if not pending_items:
            final_status = "completed"
        elif cur_dt >= expires_dt and (not any_actively_running or cur_dt >= hard_cap_dt):
            for p_it in pending_items:
                p_msg_status = p_it.get("msg_status") or ""
                if p_it.get("item_status") == "running":
                    note = "still running past hard timeout cap"
                elif p_msg_status == "push_failed":
                    note = f"push_failed ({p_it.get('msg_error') or 'target asleep'})"
                elif p_msg_status in ("pushed", "delivered_watcher", "delivered_hook"):
                    note = "delivered, no completion receipt before timeout"
                else:
                    note = f"not delivered before timeout ({p_msg_status or 'queued'})"
                bus_core.update_batch_item(
                    conn, batch_id, p_it["msg_id"], item_status="timed_out", receipt_note=note
                )
            final_status = "timed_out"

        if final_status:
            snapshot = bus_core.get_batch_snapshot(conn, batch_id, include_live_state=False)
            snapshot["status"] = final_status
            summary_msg_id = ""
            if int(batch.get("notify_on_complete") or 0) == 1:
                counts = snapshot["counts"]
                subj = (batch.get("subject") or batch_id).strip()[:80]
                summary_res = bus_core.enqueue_message(
                    conn,
                    from_conversation_id=bus_core.SYSTEM_ROUTER_SENDER_ID,
                    to=batch["from_conversation_id"],
                    subject=f"[Batch Report] {subj} ({counts['completed']}/{counts['total']} done)",
                    message=bus_core.format_batch_summary_body(snapshot),
                    expect_reply=False,
                    priority="normal",
                    delivery_mode="auto",
                    idempotency_key=f"batch-summary:{batch_id}",
                )
                summary_msg_id = str(summary_res.get("msg_id") or "")
            bus_core.finalize_batch(conn, batch_id, final_status, summary_msg_id=summary_msg_id)
            finalized += 1
            log(
                f"Finalized batch {batch_id} ({final_status}: "
                f"{snapshot['counts']['completed']}/{snapshot['counts']['total']} completed, "
                f"summary_msg={summary_msg_id})"
            )

    return finalized


def requeue_rc9_push_failed(
    conn,
    *,
    max_age_seconds: float = RC9_RECOVERY_MAX_AGE_SECONDS,
    limit: int = 10,
    now_dt: datetime | None = None,
) -> list[str]:
    """Re-queue recent, unread, undelivered expect_reply=1 rc=-9 push_failed messages on recovery.

    Strictly bounded (expect_reply=1 only, <= max_age_seconds, never already delivered/read/replied,
    capped by `limit`) so recovering after a macOS reboot delivers live pending questions without
    ever waking stale one-way FYI/broadcast sessions from days earlier.
    """
    cur_dt = now_dt or datetime.now(timezone.utc)
    cutoff_iso = datetime.fromtimestamp(cur_dt.timestamp() - float(max_age_seconds), tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    now_iso = cur_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    def _op() -> list[str]:
        rows = conn.execute(
            """
            SELECT m.msg_id
            FROM messages m
            WHERE m.status = 'push_failed'
              AND m.delivery_mode IN ('auto', 'push')
              AND m.expect_reply = 1
              AND (m.read_at = '' OR m.read_at IS NULL)
              AND (m.delivered_at = '' OR m.delivered_at IS NULL)
              AND m.last_error LIKE '%rc=-9%'
              AND m.created_at >= ?
              AND NOT EXISTS (
                  SELECT 1 FROM messages r WHERE r.in_reply_to = m.msg_id
              )
            ORDER BY m.created_at ASC
            LIMIT ?
            """,
            (cutoff_iso, int(limit)),
        ).fetchall()
        ids = [str(r["msg_id"]) for r in rows]
        if ids:
            placeholders = ",".join("?" for _ in ids)
            conn.execute(
                f"""
                UPDATE messages
                SET status = 'queued',
                    last_error = '',
                    updated_at = ?
                WHERE msg_id IN ({placeholders})
                """,
                [now_iso, *ids],
            )
            conn.commit()
        return ids

    return bus_core.run_with_db_retry(conn, _op)


def main() -> None:
    global AGENTAPI_COOLDOWN_UNTIL
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    started_at = bus_core.utc_now_iso()
    agentapi_cmd = find_agentapi_cmd()
    agentapi_label = " ".join(agentapi_cmd)
    log(
        f"Starting router pid={os.getpid()} agentapi={agentapi_label!r} "
        f"has_ls_api={bus_core.ls_api_available()}"
    )

    last_sync = 0.0
    last_beat = 0.0
    last_supervise = 0.0
    probed_startup = False
    conn = None
    try:
        while RUNNING:
            try:
                if conn is None:
                    conn = bus_core.run_with_db_retry(None, bus_core.connect_db)
                if not probed_startup:
                    probed_startup = True
                    probe_ok, probe_err = probe_agentapi_health(agentapi_cmd)
                    if probe_ok:
                        AGENTAPI_COOLDOWN_UNTIL = 0.0
                        update_heartbeat(conn, started_at, agentapi_label, "", 0, 0, clear_error=True)
                        recovered_ids = requeue_rc9_push_failed(conn)
                        if recovered_ids:
                            log(
                                f"Startup agentapi health probe OK (rc=0); re-queued {len(recovered_ids)} "
                                f"recent rc=-9 pending question(s): {', '.join(recovered_ids)}"
                            )
                        else:
                            log("Startup agentapi health probe OK (rc=0); native push ready.")
                    else:
                        if "rc=-9" in probe_err:
                            AGENTAPI_COOLDOWN_UNTIL = time.monotonic() + AGENTAPI_SIGKILL_COOLDOWN_SECONDS
                        update_heartbeat(conn, started_at, agentapi_label, probe_err, 0, 0, clear_error=False)
                        log(f"Startup agentapi health probe failed: {probe_err}")
                    last_beat = time.monotonic()
                now_mono = time.monotonic()
                if now_mono - last_sync >= SYNC_INTERVAL_SECONDS:
                    bus_core.sync_live_conversations(conn, include_archived=False)
                    last_sync = now_mono
                if not agentapi_cmd:
                    agentapi_cmd = find_agentapi_cmd()
                    agentapi_label = " ".join(agentapi_cmd)
                if now_mono - last_supervise >= SUPERVISE_INTERVAL_SECONDS:
                    process_supervised_children(conn)
                    process_active_batches(conn)
                    notify_stuck_urgent_messages(conn)
                    last_supervise = now_mono
                pushed, failed, err = process_queued_messages(conn, agentapi_cmd)
                process_queued_commands(conn, agentapi_cmd)
                if pushed > 0 or failed > 0 or err or (now_mono - last_beat >= HEARTBEAT_INTERVAL_SECONDS):
                    update_heartbeat(
                        conn,
                        started_at,
                        agentapi_label,
                        err,
                        pushed,
                        failed,
                        clear_error=(pushed > 0 and not err),
                    )
                    last_beat = now_mono
            except Exception as exc:
                log(f"Loop error: {exc}")
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = None
            time.sleep(POLL_INTERVAL_SECONDS)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    log("Router stopped cleanly.")


if __name__ == "__main__":
    main()
