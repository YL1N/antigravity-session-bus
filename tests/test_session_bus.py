#!/usr/bin/env python3
"""Unit tests for Antigravity Session Bus (isolated temporary SQLite DB)."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
PLUGIN_ROOT = REPO_ROOT / "plugin"
sys.path.insert(0, str(PLUGIN_ROOT / "lib"))
sys.path.insert(0, str(PLUGIN_ROOT / "server"))
sys.path.insert(0, str(PLUGIN_ROOT / "hooks"))
sys.path.insert(0, str(PLUGIN_ROOT / "sidecars" / "router"))

import bus_core  # noqa: E402
import bus_mcp  # noqa: E402
import router as bus_router  # noqa: E402
import session_hook  # noqa: E402

CID_A = "11111111-1111-4111-8111-111111111111"
CID_B = "22222222-2222-4222-8222-222222222222"
CID_C = "33333333-3333-4333-8333-333333333333"
CID_D = "44444444-4444-4444-8444-444444444444"


class SessionBusTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._old_dir = os.environ.get("SESSION_BUS_DATA_DIR")
        os.environ["SESSION_BUS_DATA_DIR"] = self._tmp.name

    def tearDown(self) -> None:
        if self._old_dir is None:
            os.environ.pop("SESSION_BUS_DATA_DIR", None)
        else:
            os.environ["SESSION_BUS_DATA_DIR"] = self._old_dir
        self._tmp.cleanup()

    def test_alias_send_reply_and_hop_guard(self) -> None:
        reg = bus_mcp.handle_tool(
            "register_alias",
            {"alias": "docs", "conversation_id": CID_B, "description": "Docs hub"},
        )
        self.assertEqual(reg["alias"], "docs")
        self.assertEqual(reg["conversation_id"], CID_B)

        sent = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": "docs",
                "subject": "Schema update",
                "message": "Please update API docs for v2.",
                "expect_reply": True,
                "max_hops": 1,
            },
        )
        self.assertEqual(sent["to_conversation_id"], CID_B)
        self.assertEqual(sent["hop_count"], 0)

        inbox = bus_mcp.handle_tool("check_inbox", {"conversation_id": "docs"})
        self.assertEqual(inbox["count"], 1)
        self.assertEqual(inbox["messages"][0]["msg_id"], sent["msg_id"])

        reply = bus_mcp.handle_tool(
            "reply_message",
            {
                "in_reply_to": sent["msg_id"],
                "from_conversation_id": CID_B,
                "message": "Docs updated.",
                "expect_reply": False,
            },
        )
        self.assertEqual(reply["to_conversation_id"], CID_A)
        self.assertEqual(reply["hop_count"], 1)

        # Exceeding max_hops must be rejected to prevent ping-pong loops
        with self.assertRaises(ValueError):
            bus_mcp.handle_tool(
                "reply_message",
                {
                    "in_reply_to": reply["msg_id"],
                    "from_conversation_id": CID_A,
                    "message": "Ping-pong",
                },
            )

    def test_secret_blocker_and_deduplication(self) -> None:
        with self.assertRaises(ValueError):
            bus_mcp.handle_tool(
                "send_session_message",
                {
                    "from_conversation_id": CID_A,
                    "to": CID_B,
                    "message": "Use key sk-proj-abcdefghijklmnopqrstuvwxyz123456",
                },
            )

        first = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_B,
                "message": "Idempotent ping",
                "idempotency_key": "k-1",
            },
        )
        second = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_B,
                "message": "Different text same key",
                "idempotency_key": "k-1",
            },
        )
        self.assertTrue(second.get("deduplicated"))
        self.assertEqual(first["msg_id"], second["msg_id"])

    def test_watcher_ppid_orphan_cleanup_and_replace_mode(self) -> None:
        conn = bus_core.connect_db()
        try:
            my_pid = os.getpid()
            my_ppid = os.getppid()
            # Orphaned watcher (ppid=1) must be rejected and purged
            bus_core.register_watcher(conn, CID_A, my_pid, mode="inbox", ppid=1, replace_mode=True)
            self.assertEqual(bus_core.get_active_watchers(conn, CID_A), [])

            # Live parent watcher is accepted and supersedes previous pid for same mode
            bus_core.register_watcher(conn, CID_A, my_pid, mode="inbox", ppid=my_ppid, replace_mode=True)
            active = bus_core.get_active_watchers(conn, CID_A)
            self.assertEqual(len(active), 1)
            self.assertEqual(active[0]["pid"], my_pid)
            self.assertTrue(bus_core.is_watcher_registered(conn, CID_A, my_pid))

            bus_core.register_watcher(conn, CID_A, my_pid + 99999, mode="inbox", ppid=my_ppid, replace_mode=True)
            self.assertFalse(bus_core.is_watcher_registered(conn, CID_A, my_pid))
        finally:
            conn.close()

    def test_pre_invocation_hook_fallback_delivery(self) -> None:
        sent = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_B,
                "subject": "Fallback check",
                "message": "Deliver via hook when router offline.",
                "delivery_mode": "inbox",
            },
        )
        res = session_hook.handle(
            {
                "hookEventName": "PreInvocation",
                "conversationId": CID_B,
                "invocationNum": 1,
                "workspacePaths": ["/tmp/demo"],
                "cwd": "/tmp/demo",
                "lastUserInput": "hello",
            }
        )
        steps = res.get("injectSteps", [])
        self.assertTrue(steps)
        injected_text = steps[0]["systemMessage"]["systemMessage"]
        self.assertIn(sent["msg_id"], injected_text)
        self.assertIn("Deliver via hook when router offline.", injected_text)

    def test_wait_inbox_cli_receives_message(self) -> None:
        sent = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_B,
                "subject": "Watcher wakeup",
                "message": "Wake up via background watcher!",
                "delivery_mode": "inbox",
            },
        )
        env = dict(os.environ, SESSION_BUS_DATA_DIR=self._tmp.name)
        proc = subprocess.run(
            [
                sys.executable,
                str(PLUGIN_ROOT / "bin" / "wait_inbox.py"),
                CID_B,
                "--timeout",
                "3",
                "--poll-interval",
                "0.2",
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn(sent["msg_id"], proc.stdout)
        self.assertIn("Wake up via background watcher!", proc.stdout)

    def test_sqlite_lock_contention_retry_and_busy_timeout(self) -> None:
        import sqlite3
        import threading
        import time

        conn = bus_core.connect_db()
        try:
            timeout_ms = conn.execute("PRAGMA busy_timeout").fetchone()[0]
            user_ver = conn.execute("PRAGMA user_version").fetchone()[0]
            self.assertGreaterEqual(timeout_ms, 10000)
            self.assertEqual(user_ver, bus_core.CURRENT_SCHEMA_VERSION)
        finally:
            conn.close()

        # Simulate a transient SQLite OperationalError: database is locked on a connection
        # with a tiny busy_timeout so retry logic in register_watcher must recover cleanly.
        db_path = bus_core.get_db_path()
        locked = threading.Event()
        released = threading.Event()

        def hold_write_lock() -> None:
            blocker = sqlite3.connect(str(db_path), isolation_level=None, timeout=5.0)
            try:
                blocker.execute("BEGIN IMMEDIATE")
                locked.set()
                time.sleep(0.25)
                blocker.execute("COMMIT")
            finally:
                blocker.close()
                released.set()

        t = threading.Thread(target=hold_write_lock, daemon=True)
        t.start()
        self.assertTrue(locked.wait(timeout=3.0))

        contender = bus_core.connect_db()
        try:
            contender.execute("PRAGMA busy_timeout=50")
            bus_core.register_watcher(contender, CID_A, os.getpid(), mode="inbox", ppid=os.getppid(), replace_mode=True)
            self.assertTrue(bus_core.is_watcher_registered(contender, CID_A, os.getpid()))
        finally:
            contender.close()
            t.join(timeout=3.0)
            self.assertTrue(released.is_set())

    def test_model_alias_resolution(self) -> None:
        self.assertEqual(bus_core.resolve_model_alias("opus"), "claude-opus-5-6-high")
        self.assertEqual(bus_core.resolve_model_alias("opus-5.6"), "claude-opus-5-6-high")
        self.assertEqual(bus_core.resolve_model_alias("opus-5-6"), "claude-opus-5-6-high")
        self.assertEqual(bus_core.resolve_model_alias("claude-opus-5.6"), "claude-opus-5-6-high")
        self.assertEqual(bus_core.resolve_model_alias("claude-opus-5-6"), "claude-opus-5-6-high")
        self.assertEqual(bus_core.resolve_model_alias("opus-5.6-xhigh"), "claude-opus-5-6-xhigh")
        self.assertEqual(bus_core.resolve_model_alias("opus-5.6-medium"), "claude-opus-5-6-medium")
        self.assertEqual(bus_core.resolve_model_alias("opus-5.6-low"), "claude-opus-5-6-low")
        self.assertEqual(bus_core.resolve_model_alias("claude-opus-5-6-high"), "claude-opus-5-6-high")
        self.assertEqual(bus_core.resolve_model_alias("opus-5.5"), "claude-opus-5-5-high")
        self.assertEqual(bus_core.resolve_model_alias("claude-opus-5.5"), "claude-opus-5-5-high")
        self.assertEqual(bus_core.resolve_model_alias("opus-5.5-medium"), "claude-opus-5-5-medium")
        self.assertEqual(bus_core.resolve_model_alias("opus-5.5-low"), "claude-opus-5-5-low")
        self.assertEqual(bus_core.resolve_model_alias("sonnet-5.5"), "claude-sonnet-5-5-high")
        self.assertEqual(bus_core.resolve_model_alias("claude-opus-5-5-high"), "claude-opus-5-5-high")
        self.assertEqual(bus_core.resolve_model_alias("flash"), "flash")
        self.assertEqual(bus_core.resolve_model_alias(""), "flash")

    def test_transcript_error_and_quota_surfacing_in_get_session(self) -> None:
        import json
        from unittest.mock import patch

        brain_dir = Path(self._tmp.name) / "brain"
        tpath = brain_dir / CID_B / ".system_generated" / "logs" / "transcript.jsonl"
        tpath.parent.mkdir(parents=True, exist_ok=True)
        steps = [
            {"step_index": 0, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "<USER_REQUEST>Draft intro</USER_REQUEST>", "created_at": "2026-11-30T00:00:00Z"},
            {"step_index": 1, "type": "ERROR_MESSAGE", "source": "SYSTEM", "status": "DONE", "error": "API error (429): RESOURCE_EXHAUSTED weekly quota exceeded", "created_at": "2026-11-30T00:00:01Z"},
            {"step_index": 2, "type": "PLANNER_RESPONSE", "source": "MODEL", "status": "ERROR", "model": "claude-opus-5-5-high", "error": "Model quota limit reached", "created_at": "2026-11-30T00:00:02Z"},
        ]
        tpath.write_text("\n".join(json.dumps(s) for s in steps) + "\n", encoding="utf-8")

        with patch.object(bus_core, "BRAIN_DIR", brain_dir), patch.object(
            bus_core, "call_conversation_service_detailed", return_value=({"state": {"runState": "RUN_STATE_IDLE"}}, None)
        ):
            res = bus_mcp.handle_tool("get_session", {"target": CID_B, "tail_messages": 5})
            self.assertEqual(res["run_state"], "RUN_STATE_IDLE")
            self.assertEqual(res["model"], "claude-opus-5-5-high")
            self.assertFalse(res["has_assistant_reply"])
            self.assertTrue(res["trailing_error"])
            self.assertTrue(res["quota_exhausted"])
            self.assertTrue(res["fallback_recommended"])
            self.assertIn("quota", res["last_error"].lower())
            roles = [m["role"] for m in res["recent_messages"]]
            self.assertIn("error", roles)

            # Once a subsequent successful assistant step arrives, trailing_error clears.
            with tpath.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"step_index": 3, "type": "PLANNER_RESPONSE", "source": "MODEL", "status": "DONE", "model": "claude-opus-5-5-high", "content": "Finished draft.", "created_at": "2026-11-30T00:00:10Z"}) + "\n")
            res2 = bus_mcp.handle_tool("get_session", {"target": CID_B, "tail_messages": 5})
            self.assertTrue(res2["has_assistant_reply"])
            self.assertFalse(res2["trailing_error"])
            self.assertFalse(res2["quota_exhausted"])
            self.assertFalse(res2["fallback_recommended"])

    def test_start_session_surfaces_http_quota_error_without_queueing(self) -> None:
        from unittest.mock import patch

        fake_err = {
            "transport_error": False,
            "http_status": 429,
            "code": "resource_exhausted",
            "message": "Weekly quota exhausted for claude-opus-5-5-high",
            "quota_exhausted": True,
        }
        with patch.object(bus_core, "call_conversation_service_detailed", return_value=(None, fake_err)):
            res = bus_mcp.handle_tool(
                "start_session",
                {"project_id": "proj-1", "title": "Opus handoff", "model": "opus-5.5", "prompt": "Draft abstract"},
            )
            self.assertFalse(res["created"])
            self.assertFalse(res["queued"])
            self.assertEqual(res["resolved_model"], "claude-opus-5-5-high")
            self.assertEqual(res["http_status"], 429)
            self.assertTrue(res["quota_exhausted"])
            self.assertTrue(res["fallback_recommended"])
            self.assertIn("quota", res["error"].lower())

    def test_midrun_incomplete_stop_and_expanded_quota_regex(self) -> None:
        import json
        from unittest.mock import patch

        for phrase in (
            "You've hit your limit for Claude Opus 5.5",
            "Usage limit reached. Please try again later.",
            "Weekly limit exceeded for this account",
            "Limit reached on model endpoint",
            "RESOURCE_EXHAUSTED: 429",
        ):
            self.assertTrue(bus_core.is_quota_or_capacity_error(phrase), f"Missed quota phrase: {phrase}")

        brain_dir = Path(self._tmp.name) / "brain"
        tpath = brain_dir / CID_C / ".system_generated" / "logs" / "transcript.jsonl"
        tpath.parent.mkdir(parents=True, exist_ok=True)
        # Earlier clean assistant reply exists, then mid-run stops on GENERIC tool result without ERROR_MESSAGE.
        steps = [
            {"step_index": 0, "type": "USER_INPUT", "source": "USER_EXPLICIT", "status": "DONE", "content": "<USER_REQUEST>Polish intro and method</USER_REQUEST>", "created_at": "2026-11-30T00:00:00Z"},
            {"step_index": 1, "type": "PLANNER_RESPONSE", "source": "MODEL", "status": "DONE", "model": "claude-opus-5-5-high", "content": "Finished intro, moving to method.", "created_at": "2026-11-30T00:00:05Z"},
            {"step_index": 2, "type": "PLANNER_RESPONSE", "source": "MODEL", "status": "DONE", "model": "claude-opus-5-5-high", "content": "Reading method.tex", "tool_calls": [{"name": "read_file"}], "created_at": "2026-11-30T00:00:08Z"},
            {"step_index": 3, "type": "GENERIC", "source": "MODEL", "status": "DONE", "content": "Created At: 2026-11-30T00:00:08Z\nOK", "created_at": "2026-11-30T00:00:09Z"},
        ]
        tpath.write_text("\n".join(json.dumps(s) for s in steps) + "\n", encoding="utf-8")

        with patch.object(bus_core, "BRAIN_DIR", brain_dir), patch.object(
            bus_core, "call_conversation_service_detailed", return_value=({"state": {"runState": "RUN_STATE_IDLE"}}, None)
        ):
            res = bus_mcp.handle_tool("get_session", {"target": CID_C, "tail_messages": 5})
            self.assertTrue(res["has_assistant_reply"])
            self.assertFalse(res["trailing_error"])
            self.assertFalse(res["quota_exhausted"])
            self.assertTrue(res["incomplete_stop"])
            self.assertTrue(res["fallback_recommended"])
            self.assertEqual(res["last_meaningful_step_type"], "GENERIC")

        # While still RUN_STATE_RUNNING, incomplete_stop must be False.
        with patch.object(bus_core, "BRAIN_DIR", brain_dir), patch.object(
            bus_core, "call_conversation_service_detailed", return_value=({"state": {"runState": "RUN_STATE_RUNNING"}}, None)
        ):
            res_running = bus_mcp.handle_tool("get_session", {"target": CID_C, "tail_messages": 5})
            self.assertFalse(res_running["incomplete_stop"])
            self.assertFalse(res_running["fallback_recommended"])

        # Stopping on PLANNER_RESPONSE with tool_calls while IDLE is also incomplete_stop=True.
        tpath.write_text("\n".join(json.dumps(s) for s in steps[:3]) + "\n", encoding="utf-8")
        with patch.object(bus_core, "BRAIN_DIR", brain_dir), patch.object(
            bus_core, "call_conversation_service_detailed", return_value=({"state": {"runState": "RUN_STATE_IDLE"}}, None)
        ):
            res_tc = bus_mcp.handle_tool("get_session", {"target": CID_C, "tail_messages": 5})
            self.assertTrue(res_tc["incomplete_stop"])
            self.assertTrue(res_tc["fallback_recommended"])

        # Ending on clean text-only PLANNER_RESPONSE (+ optional CHECKPOINT) while IDLE is incomplete_stop=False.
        steps_done = steps + [
            {"step_index": 4, "type": "PLANNER_RESPONSE", "source": "MODEL", "status": "DONE", "model": "claude-opus-5-5-high", "content": "All edits complete.", "created_at": "2026-11-30T00:00:20Z"},
            {"step_index": 5, "type": "CHECKPOINT", "source": "SYSTEM", "status": "DONE", "content": "compact", "created_at": "2026-11-30T00:00:21Z"},
        ]
        tpath.write_text("\n".join(json.dumps(s) for s in steps_done) + "\n", encoding="utf-8")
        with patch.object(bus_core, "BRAIN_DIR", brain_dir), patch.object(
            bus_core, "call_conversation_service_detailed", return_value=({"state": {"runState": "RUN_STATE_IDLE"}}, None)
        ):
            res_done = bus_mcp.handle_tool("get_session", {"target": CID_C, "tail_messages": 5})
            self.assertFalse(res_done["incomplete_stop"])
            self.assertFalse(res_done["fallback_recommended"])

    def test_supervised_child_fast_router_callbacks_and_suppression(self) -> None:
        from datetime import datetime, timedelta, timezone
        import json
        from unittest.mock import patch

        brain_dir = Path(self._tmp.name) / "brain"

        # 1) start_session registers supervision when parent_conversation_id is passed.
        with patch.object(
            bus_core,
            "call_conversation_service_detailed",
            return_value=({"conversation": {"id": CID_B, "title": "Opus Worker"}}, None),
        ):
            started = bus_mcp.handle_tool(
                "start_session",
                {
                    "project_id": "proj-1",
                    "title": "Opus Worker",
                    "model": "opus-5.5",
                    "prompt": "Polish method section",
                    "parent_conversation_id": CID_A,
                    "notify_parent_on_stop": True,
                    "supervise_ttl_minutes": 60,
                },
            )
            self.assertTrue(started["created"])
            self.assertTrue(started["supervised"])
            self.assertEqual(started["parent_conversation_id"], CID_A)

        # Mid-run silent incomplete stop: requires >= 10s sustained idle before alerting parent once.
        tpath_b = brain_dir / CID_B / ".system_generated" / "logs" / "transcript.jsonl"
        tpath_b.parent.mkdir(parents=True, exist_ok=True)
        tpath_b.write_text(
            "\n".join(
                [
                    json.dumps({"step_index": 0, "type": "PLANNER_RESPONSE", "source": "MODEL", "status": "DONE", "model": "claude-opus-5-5-high", "content": "Part 1 done."}),
                    json.dumps({"step_index": 1, "type": "GENERIC", "source": "MODEL", "status": "DONE", "content": "Created At: now\nOK"}),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        t0 = datetime.now(timezone.utc)
        conn = bus_core.connect_db()
        try:
            with patch.object(bus_core, "BRAIN_DIR", brain_dir), patch.object(
                bus_core,
                "call_conversation_service_detailed",
                return_value=({"state": {"runState": "RUN_STATE_IDLE"}, "annotations": {"title": "Opus Worker"}}, None),
            ):
                # First observation records idle_since, no alert yet.
                self.assertEqual(bus_router.process_supervised_children(conn, idle_grace_seconds=10.0, now_dt=t0), 0)
                # 5s later: still in grace window.
                self.assertEqual(
                    bus_router.process_supervised_children(conn, idle_grace_seconds=10.0, now_dt=t0 + timedelta(seconds=5)),
                    0,
                )
                # 11s later: triggers ONE high-priority alert to CID_A.
                self.assertEqual(
                    bus_router.process_supervised_children(conn, idle_grace_seconds=10.0, now_dt=t0 + timedelta(seconds=11)),
                    1,
                )
                # Subsequent pass must NOT duplicate alert.
                self.assertEqual(
                    bus_router.process_supervised_children(conn, idle_grace_seconds=10.0, now_dt=t0 + timedelta(seconds=20)),
                    0,
                )

            inbox_a = bus_mcp.handle_tool("check_inbox", {"conversation_id": CID_A})
            self.assertEqual(inbox_a["count"], 1)
            alert_msg = inbox_a["messages"][0]
            self.assertEqual(alert_msg["priority"], "high")
            self.assertEqual(alert_msg["expect_reply"], 0)
            self.assertIn("incomplete_stop: True", alert_msg["body"])
            self.assertIn(CID_B, alert_msg["body"])

            # 2) Immediate alert on quota_exhausted without waiting 10s.
            bus_core.register_supervised_child(conn, CID_C, CID_A, model="claude-opus-5-5-high", title="Opus Quota")
            tpath_c = brain_dir / CID_C / ".system_generated" / "logs" / "transcript.jsonl"
            tpath_c.parent.mkdir(parents=True, exist_ok=True)
            tpath_c.write_text(
                json.dumps({"step_index": 0, "type": "ERROR_MESSAGE", "source": "SYSTEM", "status": "DONE", "error": "You've hit your limit. Try again later."})
                + "\n",
                encoding="utf-8",
            )
            with patch.object(bus_core, "BRAIN_DIR", brain_dir), patch.object(
                bus_core,
                "call_conversation_service_detailed",
                return_value=({"state": {"runState": "RUN_STATE_IDLE"}}, None),
            ):
                self.assertEqual(bus_router.process_supervised_children(conn, idle_grace_seconds=10.0, now_dt=t0), 1)

            inbox_a2 = bus_mcp.handle_tool("check_inbox", {"conversation_id": CID_A})
            self.assertEqual(inbox_a2["count"], 2)
            self.assertIn("quota_exhausted: True", inbox_a2["messages"][1]["body"])

            # 3) Normal completion: if child already messaged parent, close silently with zero alert.
            bus_core.register_supervised_child(conn, CID_D, CID_A, model="claude-opus-5-5-high", title="Opus Good")
            bus_mcp.handle_tool(
                "send_session_message",
                {"from_conversation_id": CID_D, "to": CID_A, "message": "Draft finished and saved."},
            )
            with patch.object(bus_core, "BRAIN_DIR", brain_dir), patch.object(
                bus_core,
                "call_conversation_service_detailed",
                return_value=({"state": {"runState": "RUN_STATE_IDLE"}}, None),
            ):
                self.assertEqual(bus_router.process_supervised_children(conn, idle_grace_seconds=10.0, now_dt=t0), 0)
            row_d = conn.execute("SELECT notified, resolution FROM supervised_children WHERE child_conversation_id = ?", (CID_D,)).fetchone()
            self.assertEqual(row_d["notified"], 1)
            self.assertEqual(row_d["resolution"], "child_reported")

            # 4) TTL expiry auto-cleans rows.
            cleaned = bus_core.cleanup_expired_supervised_children(
                conn, now_iso=(t0 + timedelta(minutes=120)).strftime("%Y-%m-%dT%H:%M:%SZ")
            )
            self.assertGreaterEqual(cleaned, 3)
            remaining = conn.execute("SELECT COUNT(*) FROM supervised_children").fetchone()[0]
            self.assertEqual(remaining, 0)
        finally:
            conn.close()

    def test_stalled_running_pseudo_running_hang_detection(self) -> None:
        from datetime import datetime, timedelta, timezone
        import json
        from unittest.mock import patch

        brain_dir = Path(self._tmp.name) / "brain"
        t0 = datetime(2026, 11, 29, 19, 14, 38, tzinfo=timezone.utc)
        ts_iso = t0.strftime("%Y-%m-%dT%H:%M:%SZ")
        ts_epoch = t0.timestamp()

        # Case 1: Real 5h-limit freeze: GENERIC DONE + RUN_STATE_RUNNING + frozen >= 240s.
        tpath_c = brain_dir / CID_C / ".system_generated" / "logs" / "transcript.jsonl"
        tpath_c.parent.mkdir(parents=True, exist_ok=True)
        tpath_c.write_text(
            "\n".join(
                [
                    json.dumps({"step_index": 0, "type": "PLANNER_RESPONSE", "source": "MODEL", "status": "DONE", "model": "claude-opus-5-5-high", "content": "Working..."}),
                    json.dumps({"step_index": 1, "type": "GENERIC", "source": "MODEL", "status": "DONE", "content": "Created At: now\nOK", "created_at": ts_iso}),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        os.utime(tpath_c, (ts_epoch, ts_epoch))

        with patch.object(bus_core, "BRAIN_DIR", brain_dir):
            health_c = bus_core.inspect_transcript_health(CID_C)
            # At +120s: not stalled yet (normal slow thinking window).
            stalled_early, age_early = bus_core.compute_stalled_running(
                health_c, "RUN_STATE_RUNNING", threshold_seconds=240.0, now_dt=t0 + timedelta(seconds=120)
            )
            self.assertFalse(stalled_early)
            self.assertEqual(age_early, 120.0)

            # At +260s: stalled_running=True!
            stalled_late, age_late = bus_core.compute_stalled_running(
                health_c, "RUN_STATE_RUNNING", threshold_seconds=240.0, now_dt=t0 + timedelta(seconds=260)
            )
            self.assertTrue(stalled_late)
            self.assertEqual(age_late, 260.0)

            # Case 2: Legit long-running tool (GENERIC status=RUNNING) must NOT false-alarm even at +600s!
            tpath_d = brain_dir / CID_D / ".system_generated" / "logs" / "transcript.jsonl"
            tpath_d.parent.mkdir(parents=True, exist_ok=True)
            tpath_d.write_text(
                json.dumps({"step_index": 0, "type": "GENERIC", "source": "MODEL", "status": "RUNNING", "content": "Created At: now", "created_at": ts_iso})
                + "\n",
                encoding="utf-8",
            )
            os.utime(tpath_d, (ts_epoch, ts_epoch))
            health_d = bus_core.inspect_transcript_health(CID_D)
            stalled_tool, _ = bus_core.compute_stalled_running(
                health_d, "RUN_STATE_RUNNING", threshold_seconds=240.0, now_dt=t0 + timedelta(seconds=600)
            )
            self.assertFalse(stalled_tool)

            # Case 3: Router process_supervised_children fires one high-priority alert for stalled_running.
            conn = bus_core.connect_db()
            try:
                bus_core.register_supervised_child(
                    conn, CID_C, CID_A, model="claude-opus-5-5-high", title="Opus 5h Freeze", created_at=ts_iso
                )
                with patch.object(
                    bus_core,
                    "call_conversation_service_detailed",
                    return_value=({"state": {"runState": "RUN_STATE_RUNNING"}}, None),
                ):
                    self.assertEqual(
                        bus_router.process_supervised_children(
                            conn, stalled_running_seconds=240.0, now_dt=t0 + timedelta(seconds=100)
                        ),
                        0,
                    )
                    self.assertEqual(
                        bus_router.process_supervised_children(
                            conn, stalled_running_seconds=240.0, now_dt=t0 + timedelta(seconds=250)
                        ),
                        1,
                    )
                    # Must not duplicate on next pass.
                    self.assertEqual(
                        bus_router.process_supervised_children(
                            conn, stalled_running_seconds=240.0, now_dt=t0 + timedelta(seconds=300)
                        ),
                        0,
                    )
                inbox_a = bus_mcp.handle_tool("check_inbox", {"conversation_id": CID_A})
                self.assertEqual(inbox_a["count"], 1)
                self.assertIn("trigger_reason: stalled_running", inbox_a["messages"][0]["body"])
                self.assertIn("stalled_running: True", inbox_a["messages"][0]["body"])
            finally:
                conn.close()

    def test_agentapi_cmd_resolution_and_delivery_warning(self) -> None:
        from unittest.mock import patch

        fake_ls = Path(self._tmp.name) / "language_server"
        fake_ls.write_text("#!/bin/sh\n", encoding="utf-8")
        with patch.dict(os.environ, {"ANTIGRAVITY_AGENTAPI_EXE": str(fake_ls)}):
            self.assertEqual(bus_router.find_agentapi_cmd(), [str(fake_ls), "agentapi"])

        fake_wrapper = Path(self._tmp.name) / "agentapi"
        fake_wrapper.write_text("#!/bin/sh\n", encoding="utf-8")
        with patch.dict(os.environ, {"ANTIGRAVITY_AGENTAPI_EXE": str(fake_wrapper)}):
            self.assertEqual(bus_router.find_agentapi_cmd(), [str(fake_wrapper)])

        # When target has no watcher and router push is not ready, send_session_message surfaces delivery_warning.
        res = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_B,
                "message": "Wake paused target",
                "delivery_mode": "push",
            },
        )
        self.assertFalse(res["target_listening"])
        self.assertFalse(res["push_ready"])
        self.assertIn("PreInvocation hook", res.get("delivery_warning", ""))

    def test_fallback_auto_arm_scoped_to_active_waiters_and_hubs_mode_opt_in(self) -> None:
        # In default fallback mode when router push is unavailable:
        # 1) Ordinary idle project session CID_D must NOT be asked to arm wait_inbox.py.
        idle_res = session_hook.handle(
            {
                "hookEventName": "PreInvocation",
                "conversationId": CID_D,
                "invocationNum": 0,
                "cwd": "/tmp/ordinary",
                "lastUserInput": "work on ordinary task",
            }
        )
        self.assertEqual(idle_res, {})

        # 2) Registered idle hub (CID_B) must ALSO stay silent in fallback mode (zero restart storms);
        #    explicit `hubs` mode opts back into persistent hub listeners with IsDaemon: true.
        bus_mcp.handle_tool("register_alias", {"alias": "docs", "conversation_id": CID_B, "description": "Hub"})
        hub_fallback_res = session_hook.handle(
            {
                "hookEventName": "PreInvocation",
                "conversationId": CID_B,
                "invocationNum": 0,
                "cwd": "/tmp/hub",
                "lastUserInput": "standby",
            }
        )
        self.assertEqual(hub_fallback_res, {})

        bus_mcp.handle_tool("configure_bus", {"auto_listen_mode": "hubs"})
        hub_res = session_hook.handle(
            {
                "hookEventName": "PreInvocation",
                "conversationId": CID_B,
                "invocationNum": 0,
                "cwd": "/tmp/hub",
                "lastUserInput": "standby",
            }
        )
        hub_text = hub_res["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("[SESSION-BUS AUTO-START]", hub_text)
        self.assertIn("IsDaemon: true", hub_text)
        self.assertNotIn("IsDaemon: false", hub_text)
        bus_mcp.handle_tool("configure_bus", {"auto_listen_mode": "fallback"})

        # 3) Ordinary session CID_A sending expect_reply=True IS prompted mid-turn (invocationNum=3)
        #    with IsDaemon: true; once answered, it stops being prompted while idle.
        sent = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_B,
                "message": "Need quick answer",
                "expect_reply": True,
            },
        )
        waiter_res = session_hook.handle(
            {
                "hookEventName": "PreInvocation",
                "conversationId": CID_A,
                "invocationNum": 3,
                "cwd": "/tmp/caller",
                "lastUserInput": "ask docs",
            }
        )
        waiter_text = waiter_res["injectSteps"][0]["systemMessage"]["systemMessage"]
        self.assertIn("[SESSION-BUS AUTO-START]", waiter_text)
        self.assertIn("IsDaemon: true", waiter_text)

        bus_mcp.handle_tool(
            "reply_message",
            {
                "in_reply_to": sent["msg_id"],
                "from_conversation_id": CID_B,
                "message": "Here is your answer",
                "expect_reply": False,
            },
        )
        conn = bus_core.connect_db()
        try:
            self.assertFalse(bus_core.has_active_wait_need(conn, CID_A))
            # 4) Ordinary session CID_C supervising an active child IS prompted mid-turn.
            bus_core.register_supervised_child(conn, CID_D, CID_C, model="claude-opus-5-5-high", title="Child")
            self.assertTrue(bus_core.has_active_wait_need(conn, CID_C))
        finally:
            conn.close()

        sup_res = session_hook.handle(
            {
                "hookEventName": "PreInvocation",
                "conversationId": CID_C,
                "invocationNum": 2,
                "cwd": "/tmp/parent",
                "lastUserInput": "spawn child",
            }
        )
        self.assertIn("IsDaemon: true", sup_res["injectSteps"][0]["systemMessage"]["systemMessage"])

    def test_v029_watcher_self_guard_ttl_and_stuck_urgent_notifier(self) -> None:
        from datetime import datetime, timedelta, timezone

        bus_mcp.handle_tool("register_alias", {"alias": "hub-docs", "conversation_id": CID_B, "description": "Hub"})
        bus_mcp.handle_tool("configure_bus", {"auto_listen_mode": "hubs"})

        conn = bus_core.connect_db()
        try:
            # 1) Policy matrix in hubs mode: hub is persistent, idle ordinary session is rejected, active waiter gets 1800s TTL.
            hub_pol = bus_core.evaluate_watcher_policy(conn, CID_B)
            self.assertTrue(hub_pol["allowed"])
            self.assertTrue(hub_pol["persistent"])
            self.assertEqual(hub_pol["effective_timeout"], 0.0)

            idle_pol = bus_core.evaluate_watcher_policy(conn, CID_D)
            self.assertFalse(idle_pol["allowed"])
            self.assertEqual(idle_pol["reason"], "idle_session_in_hubs_mode")
        finally:
            conn.close()

        # 2) Subprocess test: ordinary idle session trying to launch wait_inbox.py exits synchronously (<2s) without lingering.
        wait_script = str(PLUGIN_ROOT / "bin" / "wait_inbox.py")
        env = dict(os.environ, SESSION_BUS_DATA_DIR=self._tmp.name)
        proc_idle = subprocess.run(
            [sys.executable, wait_script, CID_D],
            capture_output=True,
            text=True,
            timeout=5,
            env=env,
        )
        self.assertEqual(proc_idle.returncode, 0)
        self.assertIn("Persistent background watcher disabled", proc_idle.stdout)

        # 3) If ordinary session DOES have a pending unread message, wait_inbox.py still claims it before exiting.
        bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_D,
                "subject": "Urgent question",
                "message": "Need your quick check",
                "expect_reply": True,
            },
        )
        # Before claiming, CID_A has active wait need -> gets bounded 1800s ephemeral policy!
        conn = bus_core.connect_db()
        try:
            waiter_pol = bus_core.evaluate_watcher_policy(conn, CID_A)
            self.assertTrue(waiter_pol["allowed"])
            self.assertFalse(waiter_pol["persistent"])
            self.assertEqual(waiter_pol["effective_timeout"], bus_core.DEFAULT_EPHEMERAL_WATCHER_TIMEOUT_SECONDS)

            # 4) Stuck urgent notifier: silent at +2s, fires once at +8s, never duplicates, ignores expect_reply=0.
            bus_router.NOTIFIED_STUCK_MSG_IDS.clear()
            fired: list[tuple[str, str, str]] = []

            def _fake_notify(title: str, subtitle: str, body: str) -> bool:
                fired.append((title, subtitle, body))
                return True

            now_dt = datetime.now(timezone.utc)
            self.assertEqual(
                bus_router.notify_stuck_urgent_messages(conn, now_dt=now_dt + timedelta(seconds=2), notifier=_fake_notify),
                0,
            )
            self.assertEqual(
                bus_router.notify_stuck_urgent_messages(conn, now_dt=now_dt + timedelta(seconds=8), notifier=_fake_notify),
                1,
            )
            self.assertEqual(
                bus_router.notify_stuck_urgent_messages(conn, now_dt=now_dt + timedelta(seconds=30), notifier=_fake_notify),
                0,
            )
            self.assertEqual(len(fired), 1)
            self.assertIn("Urgent question", fired[0][2])
        finally:
            conn.close()

        # Now CID_D claims the message cleanly via wait_inbox.py even in hubs mode!
        proc_claim = subprocess.run(
            [sys.executable, wait_script, CID_D],
            capture_output=True,
            text=True,
            timeout=5,
            env=env,
        )
        self.assertEqual(proc_claim.returncode, 0)
        self.assertIn("Need your quick check", proc_claim.stdout)

    def test_v030_per_session_listen_policy_override_and_live_sleep_exit(self) -> None:
        # 1) Per-session override beats global mode in both directions
        bus_mcp.handle_tool("register_alias", {"alias": "hub-main", "conversation_id": CID_B, "description": "Hub"})
        bus_mcp.handle_tool("configure_bus", {"auto_listen_mode": "hubs"})

        # Pin ordinary session CID_D -> must arm even in hubs mode!
        pinned = bus_mcp.handle_tool("set_session_listen", {"target": CID_D, "policy": "always"})
        self.assertEqual(pinned["listen_policy"], "always")
        self.assertEqual(pinned["effective_mode"], "always")
        hook_d = session_hook.handle(
            {
                "hookEventName": "PreInvocation",
                "conversationId": CID_D,
                "invocationNum": 2,
                "cwd": "/tmp/pinned",
                "lastUserInput": "keep alive",
            }
        )
        self.assertIn("[SESSION-BUS AUTO-START]", hook_d["injectSteps"][0]["systemMessage"]["systemMessage"])

        # Put registered hub CID_B to sleep -> overrides hubs & all modes!
        asleep = bus_mcp.handle_tool("set_session_listen", {"target": "hub-main", "policy": "sleep"})
        self.assertEqual(asleep["listen_policy"], "sleep")
        self.assertEqual(asleep["effective_mode"], "sleep")
        hook_b = session_hook.handle(
            {
                "hookEventName": "PreInvocation",
                "conversationId": CID_B,
                "invocationNum": 0,
                "cwd": "/tmp/hub",
                "lastUserInput": "sleep now",
            }
        )
        self.assertEqual(hook_b, {})

        # 2) Live wait_inbox.py exits within ~2.5s when user flips pinned -> sleep!
        wait_script = str(PLUGIN_ROOT / "bin" / "wait_inbox.py")
        env = dict(os.environ, SESSION_BUS_DATA_DIR=self._tmp.name)
        proc = subprocess.Popen(
            [sys.executable, wait_script, CID_D, "--poll-interval", "0.2"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        try:
            import time as _time
            _time.sleep(0.5)
            self.assertIsNone(proc.poll(), "Pinned session watcher should stay alive")
            bus_mcp.handle_tool("set_session_listen", {"target": CID_D, "policy": "sleep"})
            out, _ = proc.communicate(timeout=6)
            self.assertEqual(proc.returncode, 0)
            self.assertIn("SLEEP mode", out)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

    def test_v031_sleep_wake_wall_clock_jump_does_not_evict_live_watchers(self) -> None:
        conn = bus_core.connect_db()
        try:
            my_pid = os.getpid()
            my_ppid = os.getppid()
            bus_core.register_watcher(conn, CID_A, my_pid, mode="inbox", ppid=my_ppid, replace_mode=True)
            # Simulate a 20-minute macOS lid-sleep wall-clock jump (stale heartbeat timestamp while pid & ppid are alive).
            conn.execute(
                "UPDATE watchers SET last_heartbeat_at = '2026-01-01T00:00:00Z' WHERE conversation_id = ? AND pid = ?",
                (CID_A, my_pid),
            )
            conn.commit()

            active = bus_core.get_active_watchers(conn, CID_A)
            self.assertEqual(len(active), 1, "Live watcher with alive ppid must survive sleep/wake wall-clock jump")
            self.assertEqual(active[0]["pid"], my_pid)
            self.assertFalse(bus_core.is_watcher_superseded(conn, CID_A, my_pid, "inbox"))

            # Dead ppid must STILL be evicted cleanly as an orphan!
            conn.execute(
                "UPDATE watchers SET ppid = 999999 WHERE conversation_id = ? AND pid = ?",
                (CID_A, my_pid),
            )
            conn.commit()
            self.assertEqual(bus_core.get_active_watchers(conn, CID_A), [])
        finally:
            conn.close()

    def test_v040_batch_broadcast_receipts_and_single_consolidated_summary(self) -> None:
        from datetime import datetime, timedelta, timezone

        # Seed healthy router so push_ready=True
        conn = bus_core.connect_db()
        try:
            bus_router.update_heartbeat(conn, bus_core.utc_now_iso(), "/bin/echo", "", 0, 0, clear_error=True)
        finally:
            conn.close()

        # Broadcast to 3 targets (plus self, which must be skipped cleanly)
        res = bus_mcp.handle_tool(
            "broadcast_message",
            {
                "from_conversation_id": CID_A,
                "targets": [CID_B, CID_C, CID_D, CID_A],
                "subject": "Roll out v2 API",
                "message": "Please migrate endpoints to /v2 and verify tests.",
                "require_receipt": True,
                "notify_on_complete": True,
                "timeout_minutes": 30,
                "wait_delivery_seconds": 0,
            },
        )
        batch_id = res["batch_id"]
        self.assertEqual(res["status"], "active")
        self.assertEqual(res["counts"]["total"], 3)
        self.assertEqual(len(res["resolution_errors"]), 1)
        self.assertEqual(res["resolution_errors"][0]["error"], "skipped_self")

        msg_by_cid = {it["target_conversation_id"]: it["msg_id"] for it in res["items"]}

        # Simulate Router having pushed all 3 messages
        t0 = datetime.now(timezone.utc)
        t0_iso = t0.strftime("%Y-%m-%dT%H:%M:%SZ")
        conn = bus_core.connect_db()
        try:
            for mid in msg_by_cid.values():
                conn.execute(
                    "UPDATE messages SET status='pushed', delivery_method='agentapi_push', delivered_at=? WHERE msg_id=?",
                    (t0_iso, mid),
                )
            conn.commit()
        finally:
            conn.close()

        # Target B finishes and calls ack_message(note=...)
        ack_b = bus_mcp.handle_tool(
            "ack_message",
            {"msg_id": msg_by_cid[CID_B], "note": "Migrated routes.py to /v2; 12/12 tests pass."},
        )
        self.assertEqual(ack_b["batch_id"], batch_id)
        self.assertIn("routes.py", ack_b["note"])

        # Target C finishes and calls reply_message(..., expect_reply=False) -> MUST be aggregated, NOT queued as wake!
        rep_c = bus_mcp.handle_tool(
            "reply_message",
            {
                "in_reply_to": msg_by_cid[CID_C],
                "from_conversation_id": CID_C,
                "message": "Updated client.py to /v2 and ran pytest.",
                "expect_reply": False,
            },
        )
        self.assertEqual(rep_c["status"], "inbox_only")
        self.assertEqual(rep_c["aggregated_into_batch"], batch_id)
        self.assertTrue(rep_c["read_at"], "Aggregated batch reply must be pre-marked read so sender is not woken")

        # Mid-flight status check (0 wakes) -> 2 completed, 1 pending
        mid_snap = bus_mcp.handle_tool("get_batch_status", {"batch_id": batch_id})
        self.assertEqual(mid_snap["counts"]["completed"], 2)
        self.assertEqual(mid_snap["counts"]["pending"], 1)

        # Target D runs and finishes WITHOUT calling ack_message -> Router captures completed_no_ack after 10s grace
        state_d = {"runState": "RUN_STATE_RUNNING"}
        health_d = {
            "exists": True,
            "step_count_tail": 2,
            "has_assistant_reply": True,
            "last_meaningful_clean_assistant": True,
            "last_step_at": (t0 + timedelta(seconds=2)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "last_error_at": "",
            "last_error": "",
            "trailing_error": False,
            "quota_exhausted": False,
            "last_meaningful_type": "PLANNER_RESPONSE",
            "last_meaningful_status": "DONE",
        }
        conn = bus_core.connect_db()
        try:
            # Tick 1: D is RUNNING -> batch stays active
            self.assertEqual(
                bus_router.process_active_batches(
                    conn,
                    now_dt=t0 + timedelta(seconds=3),
                    get_conv_fn=lambda cid: {"state": state_d} if cid == CID_D else {"state": {"runState": "RUN_STATE_IDLE"}},
                    inspect_fn=lambda cid: health_d,
                    read_tail_fn=lambda cid, tail_messages=4: [{"role": "assistant", "text": "Done switching D to /v2."}],
                ),
                0,
            )
            # Tick 2: D transitions to IDLE -> starts 10s grace window, still not finalized
            state_d["runState"] = "RUN_STATE_IDLE"
            self.assertEqual(
                bus_router.process_active_batches(
                    conn,
                    now_dt=t0 + timedelta(seconds=8),
                    get_conv_fn=lambda cid: {"state": state_d},
                    inspect_fn=lambda cid: health_d,
                    read_tail_fn=lambda cid, tail_messages=4: [{"role": "assistant", "text": "Done switching D to /v2."}],
                ),
                0,
            )
            # Tick 3: After 10s idle grace -> D closes as completed_no_ack and batch finalizes with ONE summary!
            self.assertEqual(
                bus_router.process_active_batches(
                    conn,
                    now_dt=t0 + timedelta(seconds=20),
                    get_conv_fn=lambda cid: {"state": state_d},
                    inspect_fn=lambda cid: health_d,
                    read_tail_fn=lambda cid, tail_messages=4: [{"role": "assistant", "text": "Done switching D to /v2."}],
                ),
                1,
            )
            # Tick 4: Idempotent (0 additional summaries)
            self.assertEqual(bus_router.process_active_batches(conn, now_dt=t0 + timedelta(seconds=30)), 0)

            # Verify sender CID_A received EXACTLY ONE queued wakeup message: the [Batch Report]!
            wakes = conn.execute(
                "SELECT * FROM messages WHERE to_conversation_id = ? AND status != 'inbox_only'",
                (CID_A,),
            ).fetchall()
            self.assertEqual(len(wakes), 1)
            summary_msg = dict(wakes[0])
            self.assertEqual(summary_msg["from_conversation_id"], bus_core.SYSTEM_ROUTER_SENDER_ID)
            self.assertIn("[Batch Report]", summary_msg["subject"])
            self.assertIn("3/3 done", summary_msg["subject"])
            self.assertIn("routes.py", summary_msg["body"])
            self.assertIn("client.py", summary_msg["body"])
            self.assertIn("Done switching D to /v2.", summary_msg["body"])
            self.assertIn("completed_no_ack", summary_msg["body"])
        finally:
            conn.close()

        final_snap = bus_mcp.handle_tool("get_batch_status", {"batch_id": batch_id})
        self.assertEqual(final_snap["status"], "completed")
        self.assertEqual(final_snap["counts"]["completed"], 3)
        self.assertEqual(final_snap["counts"]["acked"], 1)
        self.assertEqual(final_snap["counts"]["replied"], 1)
        self.assertEqual(final_snap["counts"]["completed_no_ack"], 1)

    def test_v040_batch_blocking_question_wakes_immediately_and_long_running_extends_timeout(self) -> None:
        from datetime import datetime, timedelta, timezone

        conn = bus_core.connect_db()
        try:
            bus_router.update_heartbeat(conn, bus_core.utc_now_iso(), "/bin/echo", "", 0, 0, clear_error=True)
        finally:
            conn.close()

        res = bus_mcp.handle_tool(
            "broadcast_message",
            {
                "from_conversation_id": CID_A,
                "targets": [CID_B, CID_C],
                "subject": "Long migration",
                "message": "Run full migration suite.",
                "timeout_minutes": 1,
                "wait_delivery_seconds": 0,
            },
        )
        batch_id = res["batch_id"]
        msg_by_cid = {it["target_conversation_id"]: it["msg_id"] for it in res["items"]}

        t0 = datetime.now(timezone.utc)
        t0_iso = t0.strftime("%Y-%m-%dT%H:%M:%SZ")
        conn = bus_core.connect_db()
        try:
            for mid in msg_by_cid.values():
                conn.execute(
                    "UPDATE messages SET status='pushed', delivery_method='agentapi_push', delivered_at=? WHERE msg_id=?",
                    (t0_iso, mid),
                )
            conn.commit()
        finally:
            conn.close()

        # Target B asks a blocking clarifying question (expect_reply=True) -> MUST wake CID_A immediately!
        q_res = bus_mcp.handle_tool(
            "reply_message",
            {
                "in_reply_to": msg_by_cid[CID_B],
                "from_conversation_id": CID_B,
                "message": "Should we drop legacy columns or keep them nullable?",
                "expect_reply": True,
            },
        )
        self.assertEqual(q_res["status"], "queued", "Blocking question must wake sender immediately")
        self.assertNotIn("aggregated_into_batch", q_res)

        snap_q = bus_mcp.handle_tool("get_batch_status", {"batch_id": batch_id})
        item_b = [it for it in snap_q["items"] if it["target_conversation_id"] == CID_B][0]
        self.assertEqual(item_b["item_status"], "needs_clarification")

        # While B sits IDLE waiting for sender's answer and C is actively RUNNING past 1-minute timeout,
        # Router must NOT prematurely mark B as completed_no_ack and must NOT prematurely time out C!
        idle_health = {
            "exists": True,
            "step_count_tail": 1,
            "has_assistant_reply": True,
            "last_meaningful_clean_assistant": True,
            "last_step_at": (t0 - timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "last_error_at": "",
            "last_error": "",
            "trailing_error": False,
            "quota_exhausted": False,
            "last_meaningful_type": "TOOL_CALL",
            "last_meaningful_status": "RUNNING",
        }
        conn = bus_core.connect_db()
        try:
            # At +90s (past 60s timeout_minutes=1), C is still RUN_STATE_RUNNING -> grace extended!
            self.assertEqual(
                bus_router.process_active_batches(
                    conn,
                    now_dt=t0 + timedelta(seconds=90),
                    get_conv_fn=lambda cid: {"state": {"runState": "RUN_STATE_RUNNING" if cid == CID_C else "RUN_STATE_IDLE"}},
                    inspect_fn=lambda cid: idle_health,
                ),
                0,
            )
            # Confirm B is STILL needs_clarification (not auto-closed!)
            snap_90 = bus_core.get_batch_snapshot(conn, batch_id, include_live_state=False)
            b_90 = [it for it in snap_90["items"] if it["target_conversation_id"] == CID_B][0]
            c_90 = [it for it in snap_90["items"] if it["target_conversation_id"] == CID_C][0]
            self.assertEqual(b_90["item_status"], "needs_clarification")
            self.assertEqual(c_90["item_status"], "running")

            # Now B gets its answer and explicitly acks
            bus_core.ack_message_record(conn, msg_by_cid[CID_B], note="Kept legacy columns nullable; migration passed.")
            # At +2000s (past hard cap max(2*60, 60+1800) = 1860s), C finally times out cleanly
            self.assertEqual(
                bus_router.process_active_batches(
                    conn,
                    now_dt=t0 + timedelta(seconds=2000),
                    get_conv_fn=lambda cid: {"state": {"runState": "RUN_STATE_RUNNING" if cid == CID_C else "RUN_STATE_IDLE"}},
                    inspect_fn=lambda cid: idle_health,
                ),
                1,
            )
            snap_end = bus_core.get_batch_snapshot(conn, batch_id, include_live_state=False)
            self.assertEqual(snap_end["status"], "timed_out")
            self.assertEqual(snap_end["counts"]["completed"], 1)
            self.assertEqual(snap_end["counts"]["timed_out"], 1)
        finally:
            conn.close()

    def test_v040_startup_health_probe_clears_stale_error_and_ack_secret_blocker(self) -> None:
        # 1) Startup agentapi probe succeeds with /bin/echo and clears stale rc=-9
        ok, err = bus_router.probe_agentapi_health(["/bin/echo"])
        self.assertTrue(ok)
        self.assertEqual(err, "")

        bad_ok, bad_err = bus_router.probe_agentapi_health([])
        self.assertFalse(bad_ok)
        self.assertIn("not found", bad_err)

        conn = bus_core.connect_db()
        try:
            bus_router.update_heartbeat(conn, bus_core.utc_now_iso(), "/bin/echo", "rc=-9 stale", 0, 1, clear_error=False)
            self.assertFalse(bus_core.router_push_ready(conn))
            bus_router.update_heartbeat(conn, bus_core.utc_now_iso(), "/bin/echo", "", 0, 0, clear_error=True)
            self.assertTrue(bus_core.router_push_ready(conn))
        finally:
            conn.close()

        # 2) ack_message blocks secrets inside note
        sent = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_B,
                "subject": "Check config",
                "message": "Please inspect config.",
                "expect_reply": False,
            },
        )
        with self.assertRaises(ValueError):
            bus_mcp.handle_tool(
                "ack_message",
                {"msg_id": sent["msg_id"], "note": "Used key sk-proj-abcdefghijklmnopqrstuvwxyz123456"},
            )

        # 3) Prompt instructions reflect human-like clarifying questions & batch ack notes
        normal_prompt = bus_core.format_cross_session_prompt(sent)
        self.assertIn("genuine blocking question", normal_prompt)
        self.assertIn("empty courtesy/acknowledgment-only reply", normal_prompt)

        batch_msg = dict(sent, batch_id="bat_1234567890")
        batch_prompt = bus_core.format_cross_session_prompt(batch_msg)
        self.assertIn("Batch: bat_1234567890", batch_prompt)
        self.assertIn("ack_message", batch_prompt)

        router_msg = dict(sent, from_conversation_id=bus_core.SYSTEM_ROUTER_SENDER_ID)
        router_prompt = bus_core.format_cross_session_prompt(router_msg)
        self.assertIn("Do NOT call `reply_message` to `session-bus-router`", router_prompt)

    def test_v040_schema_migration_from_v4_database(self) -> None:
        import sqlite3

        legacy_dir = tempfile.TemporaryDirectory()
        old_env = os.environ.get("SESSION_BUS_DATA_DIR")
        try:
            os.environ["SESSION_BUS_DATA_DIR"] = legacy_dir.name
            db_path = Path(legacy_dir.name) / "bus.sqlite"
            raw = sqlite3.connect(str(db_path))
            raw.executescript(
                """
                CREATE TABLE messages (
                    msg_id TEXT PRIMARY KEY,
                    thread_id TEXT NOT NULL,
                    in_reply_to TEXT DEFAULT '',
                    from_conversation_id TEXT NOT NULL,
                    from_title TEXT DEFAULT '',
                    to_conversation_id TEXT NOT NULL,
                    to_title TEXT DEFAULT '',
                    subject TEXT DEFAULT '',
                    body TEXT NOT NULL,
                    expect_reply INTEGER DEFAULT 0,
                    hop_count INTEGER DEFAULT 0,
                    max_hops INTEGER DEFAULT 2,
                    priority TEXT DEFAULT 'normal',
                    delivery_mode TEXT DEFAULT 'auto',
                    idempotency_key TEXT DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'queued',
                    delivery_method TEXT DEFAULT '',
                    delivery_attempts INTEGER DEFAULT 0,
                    last_error TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    delivered_at TEXT DEFAULT '',
                    read_at TEXT DEFAULT ''
                );
                PRAGMA user_version=4;
                """
            )
            raw.commit()
            raw.close()

            bus_core._INITIALIZED_DB_PATHS.discard(str(db_path.resolve()))
            conn = bus_core.connect_db()
            try:
                ver = conn.execute("PRAGMA user_version").fetchone()[0]
                self.assertEqual(ver, bus_core.CURRENT_SCHEMA_VERSION)
                cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()}
                self.assertIn("ack_note", cols)
                self.assertIn("batch_id", cols)
                tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                self.assertIn("batches", tables)
                self.assertIn("batch_items", tables)
                self.assertEqual(bus_core.list_active_batches(conn), [])
            finally:
                conn.close()
        finally:
            if old_env is None:
                os.environ.pop("SESSION_BUS_DATA_DIR", None)
            else:
                os.environ["SESSION_BUS_DATA_DIR"] = old_env
            legacy_dir.cleanup()

    def test_v041_ask_project_session_never_spawns_bus_helper_on_asleep_target(self) -> None:
        conn = bus_core.connect_db()
        try:
            # Seed session title + degraded router (push_ready=False)
            conn.execute(
                "INSERT OR REPLACE INTO sessions (conversation_id, title, project_id, updated_at, last_seen_at) VALUES (?, ?, ?, ?, ?)",
                (CID_B, "Org AI Research", "proj-org", bus_core.utc_now_iso(), bus_core.utc_now_iso()),
            )
            bus_router.update_heartbeat(conn, bus_core.utc_now_iso(), "/bin/echo", "rc=-9 degraded", 0, 1, clear_error=False)
            conn.commit()
        finally:
            conn.close()

        # 1) Asleep target + degraded agentapi + even force_spawn_helper=True -> MUST NOT spawn Bus Helper!
        res = bus_mcp.handle_tool(
            "ask_project_session",
            {
                "from_conversation_id": CID_A,
                "target": CID_B,
                "subject": "Deck 2 review",
                "question": "Please review Slide 5 from your full project context.",
                "force_spawn_helper": True,
            },
        )
        self.assertEqual(res["mode"], "queued_target_asleep")
        self.assertTrue(res["target_asleep"])
        self.assertFalse(res["helper_spawned"])
        self.assertEqual(res["target_link"], f"[Org AI Research](conversation://{CID_B})")
        self.assertEqual(res["status"], "queued")

        conn = bus_core.connect_db()
        try:
            # Zero new_conversation / [Bus Helper] commands queued!
            cmd_cnt = conn.execute("SELECT COUNT(*) FROM commands").fetchone()[0]
            self.assertEqual(cmd_cnt, 0)
            msg = conn.execute("SELECT * FROM messages WHERE msg_id = ?", (res["msg_id"],)).fetchone()
            self.assertEqual(msg["to_conversation_id"], CID_B)
            self.assertEqual(msg["delivery_mode"], "auto")
            self.assertEqual(msg["expect_reply"], 1)
            self.assertEqual(msg["read_at"], "")

            # 2) Once native agentapi recovers (push_ready=True), ask_project_session uses direct_agentapi_push (0 clicks!)
            bus_router.update_heartbeat(conn, bus_core.utc_now_iso(), "/bin/echo", "", 1, 0, clear_error=True)
        finally:
            conn.close()

        res_push = bus_mcp.handle_tool(
            "ask_project_session",
            {
                "from_conversation_id": CID_A,
                "target": CID_B,
                "subject": "Follow-up after fix",
                "question": "Second check once agentapi is healthy.",
            },
        )
        self.assertEqual(res_push["mode"], "direct_agentapi_push")
        self.assertFalse(res_push["target_asleep"])
        self.assertFalse(res_push["helper_spawned"])

    def test_v042_requeue_recent_rc9_expect_reply_on_agentapi_recovery(self) -> None:
        from datetime import datetime, timedelta, timezone

        now_dt = datetime.now(timezone.utc)
        recent_iso = (now_dt - timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ")
        old_iso = (now_dt - timedelta(hours=12)).strftime("%Y-%m-%dT%H:%M:%SZ")

        # 1) Recent unread/undelivered expect_reply=1 rc=-9 -> MUST re-queue
        m_recover = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_B,
                "subject": "Recent question",
                "message": "Please answer once agentapi recovers.",
                "expect_reply": True,
            },
        )["msg_id"]
        # 2) Old (>6h) expect_reply=1 rc=-9 -> must NOT re-queue (anti-reboot-storm)
        m_old = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_C,
                "subject": "Old question",
                "message": "Stale question from yesterday.",
                "expect_reply": True,
            },
        )["msg_id"]
        # 3) Recent one-way expect_reply=0 rc=-9 -> must NOT re-queue (anti-reboot-storm)
        m_oneway = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_A,
                "to": CID_D,
                "subject": "One-way FYI",
                "message": "Passive update.",
                "expect_reply": False,
            },
        )["msg_id"]
        # 4) Recent expect_reply=1 with non-rc=-9 error -> must NOT re-queue
        m_other_err = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_B,
                "to": CID_C,
                "subject": "Bad target",
                "message": "Non rc=-9 error.",
                "expect_reply": True,
            },
        )["msg_id"]
        # 5) Recent expect_reply=1 rc=-9 that already got a reply -> must NOT re-queue
        m_replied = bus_mcp.handle_tool(
            "send_session_message",
            {
                "from_conversation_id": CID_B,
                "to": CID_D,
                "subject": "Already answered",
                "message": "Already answered before reboot.",
                "expect_reply": True,
            },
        )["msg_id"]

        conn = bus_core.connect_db()
        try:
            conn.execute(
                "UPDATE messages SET status='push_failed', last_error='rc=-9 (macOS SIGKILL)', created_at=? WHERE msg_id=?",
                (recent_iso, m_recover),
            )
            conn.execute(
                "UPDATE messages SET status='push_failed', last_error='rc=-9 (macOS SIGKILL)', created_at=? WHERE msg_id=?",
                (old_iso, m_old),
            )
            conn.execute(
                "UPDATE messages SET status='push_failed', last_error='agentapi rc=-9 cooldown', created_at=? WHERE msg_id=?",
                (recent_iso, m_oneway),
            )
            conn.execute(
                "UPDATE messages SET status='push_failed', last_error='rc=1 invalid target', created_at=? WHERE msg_id=?",
                (recent_iso, m_other_err),
            )
            conn.execute(
                "UPDATE messages SET status='push_failed', last_error='rc=-9 (macOS SIGKILL)', created_at=? WHERE msg_id=?",
                (recent_iso, m_replied),
            )
            # Simulate an already-recorded reply (even if read_at stayed empty)
            conn.execute(
                """
                INSERT INTO messages (
                    msg_id, thread_id, in_reply_to, from_conversation_id, to_conversation_id,
                    body, expect_reply, status, created_at, updated_at
                ) VALUES ('msg_rep_dummy', 'thr_x', ?, ?, ?, 'done', 0, 'delivered_hook', ?, ?)
                """,
                (m_replied, CID_D, CID_B, recent_iso, recent_iso),
            )
            conn.commit()

            requeued = bus_router.requeue_rc9_push_failed(conn, now_dt=now_dt)
            self.assertEqual(requeued, [m_recover])

            rows = {
                r["msg_id"]: (r["status"], r["last_error"])
                for r in conn.execute("SELECT msg_id, status, last_error FROM messages").fetchall()
            }
            self.assertEqual(rows[m_recover], ("queued", ""))
            self.assertEqual(rows[m_old][0], "push_failed")
            self.assertEqual(rows[m_oneway][0], "push_failed")
            self.assertEqual(rows[m_other_err][0], "push_failed")
            self.assertEqual(rows[m_replied][0], "push_failed")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
