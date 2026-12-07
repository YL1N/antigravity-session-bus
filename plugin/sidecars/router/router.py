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
import cdp_ui  # noqa: E402

POLL_INTERVAL_SECONDS = 1.0
HEARTBEAT_INTERVAL_SECONDS = 5.0
SYNC_INTERVAL_SECONDS = 15.0
SUPERVISE_INTERVAL_SECONDS = 5.0
SUPERVISE_IDLE_GRACE_SECONDS = 10.0
SUPERVISE_STALLED_RUNNING_SECONDS = bus_core.DEFAULT_STALLED_RUNNING_SECONDS
MAX_PUSH_ATTEMPTS = 4
MAX_BUSY_WAIT_SECONDS = 120.0
AGENTAPI_SIGKILL_COOLDOWN_SECONDS = 600.0
URGENT_STUCK_NOTIFY_SECONDS = 30.0
URGENT_NOTIFY_MAX_AGE_SECONDS = 3600.0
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
            "rc=-9 (macOS SIGKILL / Code Signature Invalid on Antigravity agentapi binary; "
            "watcher & PreInvocation hook fallback active)"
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
        LIMIT 10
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


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    started_at = bus_core.utc_now_iso()
    agentapi_cmd = find_agentapi_cmd()
    agentapi_label = " ".join(agentapi_cmd)
    log(
        f"Starting router pid={os.getpid()} agentapi={agentapi_label!r} "
        f"has_ls_api={bus_core.ls_api_available()}"
    )

    ui_bridge = cdp_ui.CdpUiBridge(log_fn=log)
    ui_bridge.start()

    last_sync = 0.0
    last_beat = 0.0
    last_supervise = 0.0
    conn = None
    try:
        while RUNNING:
            try:
                if conn is None:
                    conn = bus_core.run_with_db_retry(None, bus_core.connect_db)
                now_mono = time.monotonic()
                if now_mono - last_sync >= SYNC_INTERVAL_SECONDS:
                    bus_core.sync_live_conversations(conn, include_archived=False)
                    last_sync = now_mono
                if not agentapi_cmd:
                    agentapi_cmd = find_agentapi_cmd()
                    agentapi_label = " ".join(agentapi_cmd)
                if now_mono - last_supervise >= SUPERVISE_INTERVAL_SECONDS:
                    process_supervised_children(conn)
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
        ui_bridge.stop()
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    log("Router stopped cleanly.")


if __name__ == "__main__":
    main()
