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

import bus_core  # noqa: E402
import bus_mcp  # noqa: E402
import session_hook  # noqa: E402

CID_A = "11111111-1111-4111-8111-111111111111"
CID_B = "22222222-2222-4222-8222-222222222222"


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


if __name__ == "__main__":
    unittest.main()
