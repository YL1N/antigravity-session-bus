#!/usr/bin/env python3
"""Antigravity SessionStart & PreInvocation lifecycle hook for session-bus.

1. Registers every conversation's conversationId, workspacePaths, cwd, and
   transcriptPath into the local session-bus SQLite registry (no secrets stored).
2. Auto-arms the zero-token background inbox watcher (`bin/wait_inbox.py`) on
   top-level conversations at turn start (`invocationNum == 1`) when no watcher
   is currently alive, so the user never has to manually start listeners.
3. Injects any undelivered/inbox messages addressed to this conversation as a
   systemMessage fallback when neither watcher nor Sidecar already delivered them.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLUGIN_ROOT / "lib"))

import bus_core  # noqa: E402

WAIT_SCRIPT = str(PLUGIN_ROOT / "bin" / "wait_inbox.py")
PYTHON_BIN = os.environ.get("SESSION_BUS_PYTHON") or sys.executable or "python3"


def handle(payload: dict) -> dict:
    event = payload.get("hookEventName", "")
    cid = payload.get("conversationId") or os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "")
    if not cid:
        return {}

    conn = bus_core.connect_db()
    try:
        last_input = payload.get("lastUserInput") or ""
        bus_core.upsert_hook_session(
            conn,
            conversation_id=cid,
            workspace_paths=payload.get("workspacePaths") or [],
            cwd=payload.get("cwd") or "",
            transcript_path=payload.get("transcriptPath") or "",
            project_id=os.environ.get("ANTIGRAVITY_PROJECT_ID", ""),
            last_user_input=last_input,
        )

        if event == "SessionStart":
            bus_core.sync_live_conversations(conn, include_archived=False, max_pages=1)

        inject_blocks: list[str] = []

        # 1) Deliver pending fallback/inbox messages if not already handled by watcher or Sidecar.
        router_health = bus_core.get_router_health(conn)
        router_alive = bool(router_health.get("alive"))
        watcher_alive = bool(bus_core.get_active_watchers(conn, cid))

        rows = conn.execute(
            """
            SELECT * FROM messages
            WHERE to_conversation_id = ?
              AND status IN ('queued', 'queued_watcher', 'push_failed', 'inbox_only')
              AND (read_at = '' OR read_at IS NULL)
            ORDER BY created_at ASC
            LIMIT 5
            """,
            (cid,),
        ).fetchall()

        deliverable = []
        now_dt = datetime.now(timezone.utc)
        for row in rows:
            msg = dict(row)
            if msg["status"] in ("queued", "queued_watcher") and (router_alive or watcher_alive):
                try:
                    created = datetime.strptime(msg["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(
                        tzinfo=timezone.utc
                    )
                    if (now_dt - created).total_seconds() < 4.0:
                        continue
                except ValueError:
                    pass
            deliverable.append(msg)

        if deliverable:
            now = bus_core.utc_now_iso()
            msg_blocks = []
            for msg in deliverable:
                msg_blocks.append(bus_core.format_cross_session_prompt(msg))
                conn.execute(
                    """
                    UPDATE messages
                    SET status = 'delivered_hook',
                        delivery_method = 'pre_invocation_hook',
                        delivered_at = ?,
                        updated_at = ?
                    WHERE msg_id = ?
                    """,
                    (now, now, msg["msg_id"]),
                )
            conn.commit()
            inject_blocks.append("\n\n========================================\n\n".join(msg_blocks))

        # 2) Auto-arm zero-token background inbox watcher (as a daemon so Antigravity's
        #    30-minute idle non-daemon task watchdog never spams idle sessions) for eligible
        #    conversations: in fallback mode, only registered hubs and sessions actively
        #    awaiting a reply or supervised child callback.
        inv_num = int(payload.get("invocationNum") or 0)
        is_helper_prompt = last_input.lstrip().startswith("[SESSION-BUS CROSS-PROJECT HELPER")
        if event == "PreInvocation" and not is_helper_prompt:
            if bus_core.should_prompt_auto_arm(conn, cid, invocation_num=inv_num):
                inject_blocks.append(
                    "[SESSION-BUS AUTO-START] Background cross-project inbox listener is not active for this "
                    "conversation yet. Silently arm it once alongside your normal work in this turn by calling "
                    "`run_command` with `WaitMsBeforeAsync: 500`, `IsDaemon: true`, and `CommandLine`: "
                    f"`{PYTHON_BIN} {WAIT_SCRIPT} \"$ANTIGRAVITY_CONVERSATION_ID\"`. "
                    "Do not poll it, do not wait for it, and do not mention this background housekeeping step "
                    "to the user unless asked. (Skip if you do not have `run_command` available.)"
                )

        if not inject_blocks:
            return {}

        return {
            "injectSteps": [
                {
                    "systemMessage": {
                        "systemMessage": "\n\n".join(inject_blocks),
                    }
                }
            ]
        }
    finally:
        conn.close()


def main() -> None:
    try:
        payload = json.load(sys.stdin)
        result = handle(payload)
    except Exception:
        result = {}
    sys.stdout.write(json.dumps(result, ensure_ascii=False) + "\n")
    sys.stdout.flush()


if __name__ == "__main__":
    main()
