#!/usr/bin/env python3
"""Zero-token fallback background inbox watcher for Antigravity reactive wakeup.

Policy-enforced self-guard (v0.2.9):
- Checks `bus_core.evaluate_watcher_policy()` at startup (after claiming any immediately
  unread messages): if the conversation is NOT eligible to keep a background watcher
  (e.g., an ordinary idle session in `hubs`/`fallback` mode attempting a stale-history
  re-arm), exits synchronously in <50ms with rc=0 BEFORE Antigravity backgrounds it.
- Registered hubs in `hubs` mode stay persistently armed so messages to hubs arrive
  immediately without manual checking.
- Ephemeral active waiters (ordinary sessions waiting for an `expect_reply=True` reply
  or supervised child callback) run with a bounded default TTL (30 min) and exit cleanly
  as soon as the reply/callback completes or expires, never hanging forever.
- Includes orphan detection: if the parent process dies (ppid == 1) or the Language
  Server restarts on a new address, exits silently without claiming messages.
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
POLICY_CHECK_INTERVAL_SECONDS = 2.0
EPHEMERAL_IDLE_GRACE_SECONDS = 45.0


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


def _claim_unread_messages(conn, cid: str, in_reply_to: str = "") -> list[str]:
    push_ready = bus_core.router_push_ready(conn)
    allowed_statuses = (
        ("queued_watcher", "push_failed", "inbox_only")
        if push_ready
        else ("queued", "queued_watcher", "push_failed", "inbox_only")
    )
    placeholders = ",".join("?" for _ in allowed_statuses)

    if in_reply_to:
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
            (cid, in_reply_to, *allowed_statuses),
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

    if not rows:
        return []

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

    return bus_core.run_with_db_retry(conn, _claim_rows)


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
        help="Optional max seconds to wait (0 = policy default: persistent for hubs/all, 1800s for ephemeral waiters).",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=0.5,
        help="Polling interval in seconds (default 0.5).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Bypass auto_listen_mode startup self-guard (for manual debugging/testing only).",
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

    conn = bus_core.run_with_db_retry(None, bus_core.connect_db, max_attempts=10)
    registered = False
    try:
        # Always deliver any already-queued unread messages immediately before checking stay-alive policy.
        initial_blocks = _claim_unread_messages(conn, cid, args.in_reply_to)
        if initial_blocks:
            print("\n\n========================================\n\n".join(initial_blocks))
            return 0

        policy = bus_core.evaluate_watcher_policy(
            conn,
            cid,
            explicit_timeout=args.timeout,
            in_reply_to=args.in_reply_to,
        )
        if not args.force and not policy["allowed"]:
            print(
                f"[SESSION-BUS WATCHER] Persistent background watcher disabled for this session "
                f"(mode={policy['mode']}, reason={policy['reason']}). "
                "Incoming messages auto-deliver via PreInvocation hook; do not re-arm."
            )
            return 0

        persistent = bool(policy["persistent"]) or bool(args.force and args.timeout <= 0)
        eff_timeout = float(args.timeout) if args.force else float(policy["effective_timeout"])
        deadline = (time.monotonic() + eff_timeout) if eff_timeout > 0 else None

        bus_core.register_watcher(conn, cid, pid, mode, ppid=initial_ppid, replace_mode=True)
        registered = True
        # Spread heartbeats across concurrent watchers to avoid thundering-herd lock spikes.
        last_beat = time.monotonic() - random.uniform(0.0, 3.0)
        last_beat_wall = time.time()
        last_policy_check = time.monotonic()
        ephemeral_no_need_since: float | None = None

        while not STOP:
            now_mono = time.monotonic()
            now_wall = time.time()
            try:
                if _is_orphaned(conn, initial_ppid, initial_ls_addr):
                    return 0

                if bus_core.is_watcher_superseded(conn, cid, pid, mode):
                    return 0

                # Refresh heartbeat on monotonic interval, wall-clock jump (post-sleep wake),
                # or if our row was pruned while no newer watcher replaced us.
                need_beat = (
                    (now_mono - last_beat >= HEARTBEAT_INTERVAL_SECONDS)
                    or (abs(now_wall - last_beat_wall) >= HEARTBEAT_INTERVAL_SECONDS)
                    or (not bus_core.is_watcher_registered(conn, cid, pid))
                )
                if need_beat:
                    bus_core.register_watcher(conn, cid, pid, mode, ppid=initial_ppid)
                    last_beat = now_mono
                    last_beat_wall = now_wall

                blocks = _claim_unread_messages(conn, cid, args.in_reply_to)
                if blocks:
                    print("\n\n========================================\n\n".join(blocks))
                    return 0

                if not args.force and (now_mono - last_policy_check >= POLICY_CHECK_INTERVAL_SECONDS):
                    last_policy_check = now_mono
                    # Re-check policy frequently so per-session UI toggle (常驻 -> 休眠) takes effect within ~2s.
                    live_pol = bus_core.evaluate_watcher_policy(
                        conn,
                        cid,
                        explicit_timeout=args.timeout,
                        in_reply_to=args.in_reply_to,
                    )
                    if not live_pol["allowed"]:
                        if live_pol["reason"] == "session_policy=sleep":
                            print(
                                "[SESSION-BUS WATCHER] User switched this conversation to SLEEP mode. "
                                "Listener stopped cleanly; do not re-arm."
                            )
                            return 0
                        if not persistent:
                            if ephemeral_no_need_since is None:
                                ephemeral_no_need_since = now_mono
                            elif (now_mono - ephemeral_no_need_since) >= EPHEMERAL_IDLE_GRACE_SECONDS:
                                print(
                                    "[SESSION-BUS WATCHER] Pending reply/callback already resolved; "
                                    "exiting cleanly (do not re-arm)."
                                )
                                return 0
                        else:
                            print(
                                f"[SESSION-BUS WATCHER] Policy changed (mode={live_pol['mode']}, "
                                f"reason={live_pol['reason']}); exiting cleanly."
                            )
                            return 0
                    else:
                        ephemeral_no_need_since = None
                        persistent = bool(live_pol["persistent"])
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
                print("[SESSION-BUS WATCHER] Timeout reached with no incoming messages (do not re-arm unless still waiting).")
                return 0

            time.sleep(max(0.2, args.poll_interval))
        return 0
    finally:
        if registered:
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
