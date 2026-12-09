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

            # 4) Stuck urgent notifier: silent at +10s, fires once at +45s, never duplicates, ignores expect_reply=0.
            bus_router.NOTIFIED_STUCK_MSG_IDS.clear()
            fired: list[tuple[str, str, str]] = []

            def _fake_notify(title: str, subtitle: str, body: str) -> bool:
                fired.append((title, subtitle, body))
                return True

            now_dt = datetime.now(timezone.utc)
            self.assertEqual(
                bus_router.notify_stuck_urgent_messages(conn, now_dt=now_dt + timedelta(seconds=10), notifier=_fake_notify),
                0,
            )
            self.assertEqual(
                bus_router.notify_stuck_urgent_messages(conn, now_dt=now_dt + timedelta(seconds=45), notifier=_fake_notify),
                1,
            )
            self.assertEqual(
                bus_router.notify_stuck_urgent_messages(conn, now_dt=now_dt + timedelta(seconds=90), notifier=_fake_notify),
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

    def test_v030_per_session_listen_policy_override_ui_bridge_and_live_sleep_exit(self) -> None:
        import cdp_ui

        # 1) Trusted-Types safety & script assembly
        script = cdp_ui.build_injected_script()
        self.assertNotIn("innerHTML", script)
        self.assertIn("__agySessionBusBridge", script)
        self.assertIn("0.3.1", script)

        # 2) Per-session override beats global mode in both directions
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

        # 3) UI bridge toggle_session flips sleep <-> always cleanly
        t1 = cdp_ui.dispatch_bridge_action("toggle_session", {"conversationId": CID_B, "activeConversationId": CID_B})
        self.assertTrue(t1["ok"])
        self.assertEqual(t1["state"]["effective_mode"], "always")
        self.assertEqual(t1["overview"]["current"]["effective_mode"], "always")

        t2 = cdp_ui.dispatch_bridge_action("toggle_session", {"conversationId": CID_B, "activeConversationId": CID_B})
        self.assertTrue(t2["ok"])
        self.assertEqual(t2["state"]["effective_mode"], "sleep")

        # 4) Live wait_inbox.py exits within ~2.5s when user flips pinned -> sleep!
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


if __name__ == "__main__":
    unittest.main()
