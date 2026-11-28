#!/usr/bin/env python3
"""Zero-token fallback background inbox watcher for Antigravity reactive wakeup.

Used automatically only when native Sidecar `agentapi send-message` is unavailable.
Includes orphan detection: if the parent process dies (ppid == 1) or the
Language Server restarts on a new address, exits silently without claiming
any messages so messages are never swallowed by orphaned watchers.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import random
import signal
import sqlite3
import sys
import time

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLUGIN_ROOT / "lib"))

import bus_core  # noqa: E402

STOP = False
HEARTBEAT_INTERVAL_SECONDS = 10.0


def _handle_stop(signum, frame):
    global STOP
    STOP = True


def _is_orphaned(conn, initial_ppid: int, initial_ls_addr: str) -> bool:
    cur_ppid = os.getppid()
    if cur_ppid == 1 or (initial_ppid > 1 and cur_ppid != initial_ppid):
        return True
    if initial_ls_addr:
        health = bus_core.get_router_health(conn)
        cur_ls = health.get("ls_address") or ""
        if health.get("alive") and cur_ls and cur_ls != initial_ls_addr:
            return True
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Wait for incoming session-bus messages.")
    parser.add_argument(
        "conversation_id",
        nargs="?",
        default=os.environ.get("ANTIGRAVITY_CONVERSATION_ID", ""),
        help="Conversation ID to watch (defaults to $ANTIGRAVITY_CONVERSATION_ID).",
    )
    parser.add_argument(
        "--in-reply-to",
        default="",
        help="Optional msg_id: only wake when a reply to this msg_id arrives.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=0.0,
        help="Optional max seconds to wait (0 = wait indefinitely until a message arrives).",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.5,
        help="Polling interval in seconds (default 0.5).",
    )
    args = parser.parse_args()

    cid = (args.conversation_id or "").strip()
    if not cid:
        sys.stderr.write("Error: conversation_id is required (pass arg or set ANTIGRAVITY_CONVERSATION_ID).\n")
        return 2

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, _handle_stop)

    pid = os.getpid()
    initial_ppid = os.getppid()
    initial_ls_addr = os.environ.get("ANTIGRAVITY_LS_ADDRESS", "")
    mode = f"reply:{args.in_reply_to}" if args.in_reply_to else "inbox"
    deadline = (time.monotonic() + args.timeout) if args.timeout > 0 else None

    conn = bus_core.run_with_db_retry(None, bus_core.connect_db, max_attempts=10)
    try:
        bus_core.register_watcher(conn, cid, pid, mode, ppid=initial_ppid, replace_mode=True)
        # Spread heartbeats across concurrent watchers to avoid thundering-herd lock spikes.
        last_beat = time.monotonic() - random.uniform(0.0, 3.0)

        while not STOP:
            now_mono = time.monotonic()
            try:
                if _is_orphaned(conn, initial_ppid, initial_ls_addr) or not bus_core.is_watcher_registered(conn, cid, pid):
                    return 0

                if now_mono - last_beat >= HEARTBEAT_INTERVAL_SECONDS:
                    bus_core.register_watcher(conn, cid, pid, mode, ppid=initial_ppid)
                    last_beat = now_mono

                # When native Sidecar agentapi push is healthy, do NOT steal 'queued' messages
                # intended for direct agentapi delivery.
                push_ready = bus_core.router_push_ready(conn)
                allowed_statuses = (
                    ("queued_watcher", "push_failed", "inbox_only")
                    if push_ready
                    else ("queued", "queued_watcher", "push_failed", "inbox_only")
                )
                placeholders = ",".join("?" for _ in allowed_statuses)

                if args.in_reply_to:
                    rows = conn.execute(
                        f"""
                        SELECT * FROM messages
                        WHERE to_conversation_id = ?
                          AND in_reply_to = ?
                          AND status IN ({placeholders})
                          AND (read_at = '' OR read_at IS NULL)
                        ORDER BY created_at ASC
                        LIMIT 5
                        """,
                        (cid, args.in_reply_to, *allowed_statuses),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        f"""
                        SELECT * FROM messages
                        WHERE to_conversation_id = ?
                          AND status IN ({placeholders})
                          AND (read_at = '' OR read_at IS NULL)
                        ORDER BY
                            CASE priority WHEN 'high' THEN 0 WHEN 'normal' THEN 1 ELSE 2 END,
                            created_at ASC
                        LIMIT 5
                        """,
                        (cid, *allowed_statuses),
                    ).fetchall()

                if rows:
                    def _claim_rows() -> list[str]:
                        now = bus_core.utc_now_iso()
                        claimed: list[str] = []
                        for row in rows:
                            msg = dict(row)
                            cur = conn.execute(
                                f"""
                                UPDATE messages
                                SET status = 'delivered_watcher',
                                    delivery_method = 'background_watcher',
                                    delivered_at = ?,
                                    updated_at = ?
                                WHERE msg_id = ? AND status IN ({placeholders})
                                """,
                                (now, now, msg["msg_id"], *allowed_statuses),
                            )
                            if cur.rowcount > 0:
                                claimed.append(bus_core.format_cross_session_prompt(msg))
                        conn.commit()
                        return claimed

                    blocks = bus_core.run_with_db_retry(conn, _claim_rows)
                    if blocks:
                        print("\n\n========================================\n\n".join(blocks))
                        return 0
            except sqlite3.OperationalError as exc:
                if not bus_core.is_sqlite_lock_error(exc):
                    raise
                try:
                    if conn.in_transaction:
                        conn.rollback()
                except sqlite3.Error:
                    pass
                time.sleep(random.uniform(0.25, 0.75))
                continue

            if deadline is not None and now_mono >= deadline:
                print("[SESSION-BUS WATCHER] Timeout reached with no incoming messages.")
                return 0

            time.sleep(max(0.2, args.poll_interval))
        return 0
    finally:
        try:
            bus_core.unregister_watcher(conn, cid, pid)
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
