#!/usr/bin/env python3
"""Antigravity Sidecar router for session-bus.

Watches ~/.gemini/antigravity/session-bus/bus.sqlite and proactively delivers
queued cross-project messages to target conversations via the official
`agentapi send-message <conversation_id> <prompt>` CLI provided inside Sidecars.
"""

from __future__ import annotations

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
MAX_PUSH_ATTEMPTS = 4
MAX_BUSY_WAIT_SECONDS = 120.0
AGENTAPI_SIGKILL_COOLDOWN_SECONDS = 60.0
RUNNING = True
BUSY_WAIT_STARTED: dict[str, float] = {}
AGENTAPI_COOLDOWN_UNTIL = 0.0


def _handle_stop(signum, frame):
    global RUNNING
    RUNNING = False


def log(msg: str) -> None:
    sys.stderr.write(f"[{bus_core.utc_now_iso()}] [session-bus-router] {msg}\n")
    sys.stderr.flush()


def find_agentapi() -> str:
    return shutil.which("agentapi") or ""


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
    agentapi_bin: str, target_cid: str, formatted_prompt: str, title: str = ""
) -> tuple[bool, str]:
    cmd = [agentapi_bin, "send-message"]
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
    detail = " | ".join(p for p in [f"rc={proc.returncode}", out[:300], err[:300]] if p)
    return proc.returncode == 0, detail


def process_queued_messages(conn, agentapi_bin: str) -> tuple[int, int, str]:
    global AGENTAPI_COOLDOWN_UNTIL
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

        if not agentapi_bin:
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
        ok, detail = push_via_agentapi(agentapi_bin, target_cid, prompt, title=push_title)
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


def process_queued_commands(conn, agentapi_bin: str) -> None:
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
            if agentapi_bin:
                proc = subprocess.run(
                    [agentapi_bin, "new-conversation", "--", payload["prompt"]],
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


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    started_at = bus_core.utc_now_iso()
    agentapi_bin = find_agentapi()
    log(
        f"Starting router pid={os.getpid()} agentapi={agentapi_bin!r} "
        f"has_ls_api={bus_core.ls_api_available()}"
    )

    last_sync = 0.0
    last_beat = 0.0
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
                if not agentapi_bin:
                    agentapi_bin = find_agentapi()
                pushed, failed, err = process_queued_messages(conn, agentapi_bin)
                process_queued_commands(conn, agentapi_bin)
                if pushed > 0 or failed > 0 or err or (now_mono - last_beat >= HEARTBEAT_INTERVAL_SECONDS):
                    update_heartbeat(
                        conn,
                        started_at,
                        agentapi_bin,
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
