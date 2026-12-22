#!/usr/bin/env python3
"""Zero-dependency JSON-RPC 2.0 stdio MCP server for session-bus."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import time
import uuid

PLUGIN_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLUGIN_ROOT / "lib"))

import bus_core  # noqa: E402


TOOLS = [
    {
        "name": "bus_status",
        "description": (
            "Inspect session-bus health: auto_listen_mode, active instant watchers, "
            "Sidecar router heartbeat, registered aliases, and recent message delivery statuses."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "recent_limit": {"type": "integer", "minimum": 1, "maximum": 30, "default": 10},
            },
        },
    },
    {
        "name": "configure_bus",
        "description": (
            "Configure session-bus listener fallback behavior. "
            "auto_listen_mode: 'fallback' (default: rely on native Sidecar agentapi direct wakeup with zero idle watchers; "
            "if Sidecar/agentapi is unavailable, auto-arm wait_inbox.py as IsDaemon=true ONLY for registered hub aliases "
            "and conversations actively awaiting a reply or supervised child alert — never idle project chats), "
            "'all' (always auto-arm wait_inbox.py as IsDaemon=true in top-level sessions), 'hubs', or 'off'."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "auto_listen_mode": {"type": "string", "enum": ["fallback", "all", "hubs", "off"]},
            },
            "required": ["auto_listen_mode"],
        },
    },
    {
        "name": "list_sessions",
        "description": (
            "List Antigravity conversations across ALL projects with their conversation_id, "
            "title, aliases, project_id, workspace path, listening status, run_state, and summary."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "query": {"type": "string", "description": "Optional substring filter on title, alias, cwd, summary, or ID."},
                "project_id": {"type": "string", "description": "Optional projectId filter."},
                "include_archived": {"type": "boolean", "default": False},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 25},
            },
        },
    },
    {
        "name": "register_alias",
        "description": (
            "Bind a short memorable alias (e.g. 'ops', 'docs', 'plugins') to a conversation_id "
            "so any conversation in any project can address it by alias."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "alias": {"type": "string", "minLength": 1, "maxLength": 64},
                "conversation_id": {"type": "string", "minLength": 8},
                "description": {"type": "string", "default": ""},
            },
            "required": ["alias", "conversation_id"],
        },
    },
    {
        "name": "get_session",
        "description": (
            "Inspect a target conversation (by UUID, alias, or unambiguous title): metadata, "
            "live run_state, model, health diagnostics (incomplete_stop, trailing_error, quota_exhausted, "
            "fallback_recommended), and recent user/assistant/error messages from its transcript."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "target": {"type": "string", "description": "conversation_id, alias, or unambiguous title."},
                "tail_messages": {"type": "integer", "minimum": 0, "maximum": 30, "default": 10},
            },
            "required": ["target"],
        },
    },
    {
        "name": "send_session_message",
        "description": (
            "Send a cross-project message to another existing Antigravity conversation. "
            "Wakes listening targets in ~0.5s via background watcher, attempts Sidecar push when available, "
            "and always falls back to PreInvocation hook injection."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "from_conversation_id": {
                    "type": "string",
                    "description": "Your own Conversation ID (from <user_information>).",
                },
                "to": {
                    "type": "string",
                    "description": "Target conversation_id, alias (e.g. 'ops', 'docs', 'plugins'), or unambiguous title.",
                },
                "message": {"type": "string", "minLength": 1},
                "subject": {"type": "string", "default": ""},
                "expect_reply": {
                    "type": "boolean",
                    "default": False,
                    "description": "Set true when asking a question and expecting the target to call reply_message.",
                },
                "max_hops": {"type": "integer", "minimum": 0, "maximum": 4, "default": 2},
                "priority": {"type": "string", "enum": ["low", "normal", "high"], "default": "normal"},
                "delivery_mode": {
                    "type": "string",
                    "enum": ["auto", "push", "inbox"],
                    "default": "auto",
                    "description": "'auto': instant watcher / Sidecar push + hook fallback; 'inbox': passive mailbox only.",
                },
                "idempotency_key": {"type": "string", "default": ""},
            },
            "required": ["from_conversation_id", "to", "message"],
        },
    },
    {
        "name": "reply_message",
        "description": (
            "Reply to a received cross-session message by msg_id. Automatically routes back "
            "to the original sender with thread continuity and anti-loop hop tracking."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "in_reply_to": {"type": "string", "description": "Original msg_id being answered."},
                "from_conversation_id": {"type": "string", "description": "Your own Conversation ID."},
                "message": {"type": "string", "minLength": 1},
                "expect_reply": {"type": "boolean", "default": False},
            },
            "required": ["in_reply_to", "from_conversation_id", "message"],
        },
    },
    {
        "name": "check_inbox",
        "description": "Read messages addressed to a conversation (defaults to unread/pending messages).",
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "conversation_id": {"type": "string", "description": "Target conversation_id or alias."},
                "include_read": {"type": "boolean", "default": False},
                "limit": {"type": "integer", "minimum": 1, "maximum": 50, "default": 20},
            },
            "required": ["conversation_id"],
        },
    },
    {
        "name": "ack_message",
        "description": (
            "Mark a cross-session message as read/handled, optionally attaching a concise 1-line "
            "receipt note (used by batch broadcasts so the Router can aggregate all completions "
            "into a single summary for the sender)."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "msg_id": {"type": "string", "minLength": 1},
                "note": {
                    "type": "string",
                    "default": "",
                    "maxLength": 500,
                    "description": "Optional concise 1-line outcome/receipt summary (no secrets).",
                },
            },
            "required": ["msg_id"],
        },
    },
    {
        "name": "broadcast_message",
        "description": (
            "Dispatch one task or update to multiple target conversations at once with two-phase verification: "
            "(1) waits briefly (default 5s) to return immediate delivery/wake status for every target, and "
            "(2) when require_receipt=True, the Router silently collects all completion receipts in the background "
            "(0 extra sender tokens) and wakes the sender ONCE with a single consolidated verification report "
            "once all targets finish (or timeout). Targets with blocking questions can still reply immediately."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "from_conversation_id": {
                    "type": "string",
                    "description": "Your own Conversation ID (from <user_information>).",
                },
                "targets": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1},
                    "minItems": 1,
                    "maxItems": 30,
                    "description": "List of target conversation UUIDs, aliases, or unambiguous titles.",
                },
                "message": {"type": "string", "minLength": 1},
                "subject": {"type": "string", "default": ""},
                "delivery_mode": {
                    "type": "string",
                    "enum": ["auto", "push", "inbox"],
                    "default": "auto",
                    "description": "'auto': wake targets via native agentapi push; 'inbox': passive mailbox only (no wake).",
                },
                "require_receipt": {
                    "type": "boolean",
                    "default": True,
                    "description": "Track every target's completion and send ONE aggregated summary report when all finish.",
                },
                "notify_on_complete": {
                    "type": "boolean",
                    "default": True,
                    "description": "Push the single consolidated summary back to sender when batch completes (default true).",
                },
                "timeout_minutes": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 180,
                    "default": 30,
                    "description": "Completion timeout in minutes (auto-extends while any target is actively RUNNING).",
                },
                "wait_delivery_seconds": {
                    "type": "number",
                    "minimum": 0,
                    "maximum": 15,
                    "default": 5,
                    "description": "Phase-1 seconds to wait for Router delivery confirmation before returning.",
                },
                "priority": {"type": "string", "enum": ["low", "normal", "high"], "default": "normal"},
            },
            "required": ["from_conversation_id", "targets", "message"],
        },
    },
    {
        "name": "get_batch_status",
        "description": (
            "Zero-wake progress check for a batch created by broadcast_message: shows which targets "
            "received the message, which are currently RUNNING, which finished (with 1-line receipts), "
            "and whether any failed or timed out."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "batch_id": {"type": "string", "minLength": 1},
            },
            "required": ["batch_id"],
        },
    },
    {
        "name": "wait_for_reply",
        "description": (
            "Wait up to 20 seconds for a reply to msg_id and report delivery status of msg_id. "
            "If the target is still working, end your turn and let your background watcher wake you when the reply arrives."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "msg_id": {"type": "string", "minLength": 1},
                "timeout_seconds": {"type": "number", "minimum": 0, "maximum": 20, "default": 15},
            },
            "required": ["msg_id"],
        },
    },
    {
        "name": "start_session",
        "description": (
            "Create a brand-new Antigravity conversation in a specified project with an initial prompt. "
            "Uses ConversationService directly if available, otherwise delegates to the Sidecar. "
            "Optionally pass parent_conversation_id so the Session Bus Router monitors the child and "
            "pushes a fast one-time alert to the parent if the child hits a quota/API error or stops "
            "without reporting back."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "project_id": {"type": "string", "default": ""},
                "title": {"type": "string", "default": ""},
                "prompt": {"type": "string", "minLength": 1},
                "tags": {"type": "array", "items": {"type": "string"}, "default": []},
                "model": {
                    "type": "string",
                    "default": "flash",
                    "description": (
                        "Model tier ('flash', 'pro'), exact Antigravity model ID "
                        "(e.g. 'claude-opus-5-5-high', 'claude-opus-5-5-medium', 'claude-opus-5-5-low', "
                        "'claude-sonnet-5-5-high', 'gemini-4-neon-high'), or shorthand alias "
                        "('opus-5.5' / 'claude-opus-5.5' -> 'claude-opus-5-5-high', "
                        "'opus-5.5-medium', 'opus-5.5-low', 'sonnet-5.5')."
                    ),
                },
                "parent_conversation_id": {
                    "type": "string",
                    "default": "",
                    "description": (
                        "Optional parent conversation_id (or alias) to receive a fast one-time Router alert "
                        "if this child hits a quota/API error or exits RUN_STATE_RUNNING without messaging the parent."
                    ),
                },
                "notify_parent_on_stop": {
                    "type": "boolean",
                    "default": True,
                    "description": "When parent_conversation_id is set, enable fast Router stop/error alert to parent (default true).",
                },
                "supervise_ttl_minutes": {
                    "type": "integer",
                    "minimum": 5,
                    "maximum": 360,
                    "default": 60,
                    "description": "Auto-expiry TTL in minutes for child-stop supervision (default 60).",
                },
            },
            "required": ["prompt"],
        },
    },
    {
        "name": "ask_project_session",
        "description": (
            "Ask a question about another project's conversation and guarantee an active answer "
            "even if the target conversation is asleep and not listening yet. "
            "If the target is actively listening (wait_inbox.py), delivers directly to it (~0.5s); "
            "otherwise spawns a lightweight cross-project helper inside the target's projectId "
            "that reads the target conversation's transcript + workspace files and calls reply_message back."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "from_conversation_id": {"type": "string", "description": "Your own Conversation ID."},
                "target": {"type": "string", "description": "Target conversation_id, alias, or unambiguous title."},
                "question": {"type": "string", "minLength": 1},
                "subject": {"type": "string", "default": ""},
                "model": {
                    "type": "string",
                    "default": "flash",
                    "description": (
                        "Model tier ('flash', 'pro'), exact Antigravity model ID "
                        "(e.g. 'claude-opus-5-5-high', 'claude-opus-5-5-medium', 'claude-opus-5-5-low', "
                        "'claude-sonnet-5-5-high', 'gemini-4-neon-high'), or shorthand alias "
                        "('opus-5.5' / 'claude-opus-5.5' -> 'claude-opus-5-5-high', "
                        "'opus-5.5-medium', 'opus-5.5-low', 'sonnet-5.5')."
                    ),
                },
                "force_spawn_helper": {
                    "type": "boolean",
                    "default": False,
                    "description": "Always spawn a helper in the target project even if target is listening.",
                },
            },
            "required": ["from_conversation_id", "target", "question"],
        },
    },
    {
        "name": "set_session_listen",
        "description": (
            "Set per-session Session Bus listening policy for any conversation: "
            "'always' (pinned persistent listener), 'sleep' (never arm background watcher; "
            "PreInvocation hook only), or 'default' (inherit global auto_listen_mode)."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "target": {
                    "type": "string",
                    "minLength": 1,
                    "description": "Conversation UUID, alias, or unambiguous title.",
                },
                "policy": {
                    "type": "string",
                    "enum": ["always", "sleep", "default"],
                    "description": "'always' = persistent listening, 'sleep' = asleep/hook-only, 'default' = follow global mode.",
                },
            },
            "required": ["target", "policy"],
        },
    },
]


def handle_tool(name: str, args: dict) -> dict:
    conn = bus_core.connect_db()
    try:
        if name == "bus_status":
            recent_limit = int(args.get("recent_limit", 10))
            counts = {
                row["status"]: row["cnt"]
                for row in conn.execute("SELECT status, COUNT(*) AS cnt FROM messages GROUP BY status")
            }
            recent = [
                {
                    "msg_id": r["msg_id"],
                    "from": r["from_title"] or r["from_conversation_id"],
                    "to": r["to_title"] or r["to_conversation_id"],
                    "status": r["status"],
                    "delivery_method": r["delivery_method"],
                    "attempts": r["delivery_attempts"],
                    "last_error": r["last_error"],
                    "created_at": r["created_at"],
                    "delivered_at": r["delivered_at"],
                }
                for r in conn.execute(
                    "SELECT * FROM messages ORDER BY created_at DESC LIMIT ?", (recent_limit,)
                )
            ]
            aliases = [
                dict(r) for r in conn.execute("SELECT alias, conversation_id, description FROM aliases ORDER BY alias")
            ]
            return {
                "db_path": str(bus_core.get_db_path()),
                "auto_listen_mode": bus_core.get_setting(conn, "auto_listen_mode", "all"),
                "mcp_has_ls_api": bus_core.ls_api_available(),
                "router": bus_core.get_router_health(conn),
                "active_watchers": bus_core.get_active_watchers(conn),
                "active_batches": len(bus_core.list_active_batches(conn)),
                "supervised_children_active": len(bus_core.list_active_supervised_children(conn)),
                "message_counts": counts,
                "aliases": aliases,
                "recent_messages": recent,
            }

        if name == "configure_bus":
            mode = args["auto_listen_mode"]
            bus_core.set_setting(conn, "auto_listen_mode", mode)
            return {"auto_listen_mode": mode}

        if name == "set_session_listen":
            raw_target = str(args["target"]).strip()
            if bus_core.UUID_RE.match(raw_target):
                cid = raw_target
            else:
                cid, _ = bus_core.resolve_target(conn, raw_target)
            return bus_core.set_session_listen_policy(conn, cid, args["policy"])

        if name == "list_sessions":
            sessions = bus_core.list_all_sessions(
                conn,
                query=args.get("query", ""),
                project_id=args.get("project_id", ""),
                include_archived=bool(args.get("include_archived", False)),
                limit=int(args.get("limit", 25)),
            )
            return {"count": len(sessions), "sessions": sessions}

        if name == "register_alias":
            alias = args["alias"].strip().lower()
            cid = args["conversation_id"].strip()
            if not bus_core.UUID_RE.match(cid):
                raise ValueError(f"conversation_id must be a valid UUID, got: {cid!r}")
            now = bus_core.utc_now_iso()
            conn.execute(
                """
                INSERT INTO aliases (alias, conversation_id, description, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(alias) DO UPDATE SET
                    conversation_id = excluded.conversation_id,
                    description = excluded.description,
                    updated_at = excluded.updated_at
                """,
                (alias, cid, args.get("description", ""), now),
            )
            conn.commit()
            return {"alias": alias, "conversation_id": cid, "updated_at": now}

        if name == "get_session":
            cid, title = bus_core.resolve_target(conn, args["target"])
            bus_core.sync_live_conversations(conn)
            live_conv, _ = bus_core.call_conversation_service_detailed(
                "GetConversation", {"conversationId": cid}, timeout=3.0
            )
            row = conn.execute("SELECT * FROM sessions WHERE conversation_id = ?", (cid,)).fetchone()
            _, aliases_by_cid = bus_core.get_aliases_map(conn)
            tail_n = int(args.get("tail_messages", 10))
            tail = bus_core.read_transcript_tail(cid, tail_messages=tail_n) if tail_n > 0 else []
            health = bus_core.inspect_transcript_health(cid)
            live_state = (live_conv.get("state") if isinstance(live_conv, dict) else None) or {}
            live_meta = (live_conv.get("metadata") if isinstance(live_conv, dict) else None) or {}
            live_ann = (live_conv.get("annotations") if isinstance(live_conv, dict) else None) or {}
            run_state = str(live_state.get("runState") or (row["run_state"] if row else "") or "")
            updated_at = str(live_state.get("updateTime") or (row["updated_at"] if row else "") or health["last_step_at"] or "")
            is_idle_or_stopped = bool(run_state) and run_state != "RUN_STATE_RUNNING"
            incomplete_stop = bus_core.compute_incomplete_stop(health, run_state)
            stalled_running, stalled_seconds = bus_core.compute_stalled_running(health, run_state)
            fallback_recommended = bool(
                health["quota_exhausted"]
                or health["trailing_error"]
                or incomplete_stop
                or stalled_running
                or (is_idle_or_stopped and not health["has_assistant_reply"])
            )
            return {
                "conversation_id": cid,
                "title": str(live_ann.get("title") or (row["title"] if row and row["title"] else title)),
                "aliases": aliases_by_cid.get(cid, []),
                "project_id": str(live_meta.get("projectId") or (row["project_id"] if row else "")),
                "cwd": row["cwd"] if row else "",
                "run_state": run_state,
                "model": health["last_model"],
                "has_assistant_reply": health["has_assistant_reply"],
                "last_step_type": health["last_step_type"],
                "last_step_status": health["last_step_status"],
                "last_step_at": health["last_step_at"],
                "transcript_mtime_at": health["transcript_mtime_at"],
                "last_meaningful_step_type": health["last_meaningful_type"],
                "last_meaningful_step_status": health["last_meaningful_status"],
                "last_error": health["last_error"],
                "last_error_at": health["last_error_at"],
                "trailing_error": health["trailing_error"],
                "quota_exhausted": health["quota_exhausted"],
                "incomplete_stop": incomplete_stop,
                "stalled_running": stalled_running,
                "stalled_seconds": stalled_seconds,
                "fallback_recommended": fallback_recommended,
                "listening": bool(bus_core.get_active_watchers(conn, cid)),
                "listen_policy": bus_core.get_session_listen_policy(conn, cid) or "default",
                "effective_listen_mode": bus_core.resolve_effective_listen_mode(
                    bus_core.get_setting(conn, "auto_listen_mode", "fallback"),
                    bus_core.get_session_listen_policy(conn, cid),
                    bool(aliases_by_cid.get(cid, [])),
                ),
                "updated_at": updated_at,
                "recent_messages": tail,
            }

        if name == "send_session_message":
            return bus_core.enqueue_message(
                conn,
                from_conversation_id=args["from_conversation_id"],
                to=args["to"],
                message=args["message"],
                subject=args.get("subject", ""),
                expect_reply=bool(args.get("expect_reply", False)),
                max_hops=int(args.get("max_hops", 2)),
                priority=args.get("priority", "normal"),
                delivery_mode=args.get("delivery_mode", "auto"),
                idempotency_key=args.get("idempotency_key", ""),
            )

        if name == "reply_message":
            orig = conn.execute(
                "SELECT * FROM messages WHERE msg_id = ?", (args["in_reply_to"],)
            ).fetchone()
            if not orig:
                raise ValueError(f"Unknown in_reply_to msg_id: {args['in_reply_to']!r}")
            orig_dict = dict(orig)
            expect_reply_flag = bool(args.get("expect_reply", False))
            now = bus_core.utc_now_iso()
            conn.execute(
                "UPDATE messages SET read_at = COALESCE(NULLIF(read_at,''), ?), updated_at = ? WHERE msg_id = ?",
                (now, now, orig_dict["msg_id"]),
            )
            conn.commit()
            aggregated = bus_core.record_batch_reply_receipt(
                conn, orig_dict, args["message"], expect_reply_flag
            )
            res = bus_core.enqueue_message(
                conn,
                from_conversation_id=args["from_conversation_id"],
                to=orig_dict["from_conversation_id"],
                message=args["message"],
                subject=f"Re: {orig_dict['subject']}" if orig_dict["subject"] else "",
                expect_reply=expect_reply_flag,
                max_hops=int(orig_dict["max_hops"]),
                delivery_mode="inbox" if aggregated else "auto",
                in_reply_to=orig_dict["msg_id"],
                thread_id=orig_dict["thread_id"],
                hop_count=int(orig_dict["hop_count"]) + 1,
            )
            if aggregated:
                conn.execute(
                    "UPDATE messages SET read_at = ?, updated_at = ? WHERE msg_id = ?",
                    (now, now, res["msg_id"]),
                )
                conn.commit()
                res["read_at"] = now
                res["aggregated_into_batch"] = orig_dict.get("batch_id", "")
                res["note"] = (
                    "Completion reply recorded in batch receipt ledger; Router will deliver one "
                    "consolidated summary to the sender when all batch targets finish."
                )
            return res

        if name == "check_inbox":
            cid, _ = bus_core.resolve_target(conn, args["conversation_id"])
            include_read = bool(args.get("include_read", False))
            limit = int(args.get("limit", 20))
            if include_read:
                rows = conn.execute(
                    "SELECT * FROM messages WHERE to_conversation_id = ? ORDER BY created_at DESC LIMIT ?",
                    (cid, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT * FROM messages
                    WHERE to_conversation_id = ? AND (read_at = '' OR read_at IS NULL)
                    ORDER BY created_at ASC LIMIT ?
                    """,
                    (cid, limit),
                ).fetchall()
            return {"conversation_id": cid, "count": len(rows), "messages": [dict(r) for r in rows]}

        if name == "ack_message":
            return bus_core.ack_message_record(
                conn,
                msg_id=args["msg_id"],
                note=str(args.get("note") or ""),
            )

        if name == "broadcast_message":
            created = bus_core.create_batch_broadcast(
                conn,
                from_conversation_id=args["from_conversation_id"],
                targets=list(args["targets"]),
                message=args["message"],
                subject=args.get("subject", ""),
                delivery_mode=args.get("delivery_mode", "auto"),
                require_receipt=bool(args.get("require_receipt", True)),
                notify_on_complete=bool(args.get("notify_on_complete", True)),
                timeout_minutes=int(args.get("timeout_minutes", bus_core.DEFAULT_BATCH_TIMEOUT_MINUTES)),
                priority=args.get("priority", "normal"),
            )
            batch_id = created["batch_id"]
            wait_s = max(0.0, min(15.0, float(args.get("wait_delivery_seconds", 5.0))))
            if wait_s > 0 and args.get("delivery_mode", "auto") != "inbox":
                deadline = time.monotonic() + wait_s
                while time.monotonic() < deadline:
                    snap = bus_core.get_batch_snapshot(conn, batch_id, include_live_state=False)
                    if all(
                        it["delivery_status"] not in ("queued", "queued_watcher")
                        for it in snap["items"]
                    ):
                        break
                    time.sleep(0.35)
            snap = bus_core.get_batch_snapshot(conn, batch_id, include_live_state=True)
            snap["resolution_errors"] = created["resolution_errors"]
            snap["router"] = bus_core.get_router_health(conn)
            c = snap["counts"]
            if snap["require_receipt"]:
                snap["hint"] = (
                    f"Phase-1 delivery check: {c['delivered']}/{c['total']} delivered "
                    f"({c['running']} currently RUNNING, {c['completed']} already completed, {c['failed']} failed). "
                    f"Router is collecting receipts silently in the background and will wake this session ONCE "
                    f"with a consolidated report when all targets finish (call get_batch_status({batch_id!r}) anytime "
                    f"for zero-wake live progress)."
                )
            else:
                snap["hint"] = (
                    f"Dispatched to {c['total']} targets ({c['delivered']} delivered). Receipt aggregation disabled."
                )
            return snap

        if name == "get_batch_status":
            snap = bus_core.get_batch_snapshot(conn, args["batch_id"], include_live_state=True)
            snap["router"] = bus_core.get_router_health(conn)
            return snap

        if name == "wait_for_reply":
            msg_id = args["msg_id"]
            timeout = max(0.0, min(20.0, float(args.get("timeout_seconds", 15.0))))
            deadline = time.monotonic() + timeout
            while True:
                orig = conn.execute("SELECT * FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
                if not orig:
                    raise ValueError(f"Unknown msg_id: {msg_id!r}")
                replies = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM messages WHERE in_reply_to = ? ORDER BY created_at ASC",
                        (msg_id,),
                    ).fetchall()
                ]
                if replies:
                    return {
                        "replied": True,
                        "original_status": orig["status"],
                        "replies": replies,
                    }
                if time.monotonic() >= deadline:
                    return {
                        "replied": False,
                        "original_status": orig["status"],
                        "delivery_method": orig["delivery_method"],
                        "last_error": orig["last_error"],
                        "router": bus_core.get_router_health(conn),
                    }
                time.sleep(0.5)

        if name == "start_session":
            secret_hit = bus_core.detect_secret(args["prompt"])
            if secret_hit:
                raise ValueError(f"Blocked: prompt appears to contain credential ({secret_hit}).")
            parent_raw = str(args.get("parent_conversation_id") or "").strip()
            notify_parent = bool(args.get("notify_parent_on_stop", True))
            ttl_minutes = int(args.get("supervise_ttl_minutes", bus_core.DEFAULT_SUPERVISE_TTL_MINUTES))
            parent_cid = ""
            if parent_raw:
                parent_cid, _ = bus_core.resolve_target(conn, parent_raw)
            resolved_model = bus_core.resolve_model_alias(args.get("model", "flash"))
            payload = {
                "title": args.get("title", ""),
                "model": resolved_model,
                "tags": args.get("tags", []),
                "prompt": [{"text": args["prompt"]}],
            }
            if args.get("project_id"):
                payload["projectId"] = args["project_id"]
            started_iso = bus_core.utc_now_iso()
            resp, cs_err = bus_core.call_conversation_service_detailed("CreateConversation", payload, timeout=8.0)
            if resp and "conversation" in resp:
                bus_core.sync_live_conversations(conn)
                child_cid = str((resp.get("conversation") or {}).get("id") or "")
                supervised_rec = None
                if parent_cid and notify_parent and child_cid:
                    supervised_rec = bus_core.register_supervised_child(
                        conn,
                        child_conversation_id=child_cid,
                        parent_conversation_id=parent_cid,
                        model=resolved_model,
                        title=args.get("title", ""),
                        ttl_minutes=ttl_minutes,
                        created_at=started_iso,
                    )
                out = {
                    "created": True,
                    "via": "conversation_service",
                    "resolved_model": resolved_model,
                    "supervised": bool(supervised_rec),
                    "conversation": resp["conversation"],
                }
                if supervised_rec:
                    out["parent_conversation_id"] = parent_cid
                    out["supervise_expires_at"] = supervised_rec["expires_at"]
                return out
            if cs_err and not cs_err.get("transport_error"):
                return {
                    "created": False,
                    "queued": False,
                    "via": "conversation_service",
                    "resolved_model": resolved_model,
                    "http_status": cs_err.get("http_status", 0),
                    "error_code": cs_err.get("code", ""),
                    "error": cs_err.get("message", ""),
                    "quota_exhausted": bool(cs_err.get("quota_exhausted")),
                    "fallback_recommended": True,
                }
            cmd_id = "cmd_" + uuid.uuid4().hex[:12]
            now = bus_core.utc_now_iso()
            queued_args = dict(args)
            queued_args["model"] = resolved_model
            if parent_cid:
                queued_args["parent_conversation_id"] = parent_cid
                queued_args["notify_parent_on_stop"] = notify_parent
                queued_args["supervise_ttl_minutes"] = ttl_minutes
                queued_args["registered_at"] = started_iso
            conn.execute(
                """
                INSERT INTO commands (cmd_id, cmd_type, payload_json, status, created_at, updated_at)
                VALUES (?, 'new_conversation', ?, 'queued', ?, ?)
                """,
                (cmd_id, json.dumps(queued_args, ensure_ascii=False), now, now),
            )
            conn.commit()
            return {
                "created": False,
                "queued": True,
                "cmd_id": cmd_id,
                "via": "sidecar_queue",
                "supervised": bool(parent_cid and notify_parent),
                "router": bus_core.get_router_health(conn),
            }

        if name == "ask_project_session":
            secret_hit = bus_core.detect_secret(args["question"]) or bus_core.detect_secret(args.get("subject", ""))
            if secret_hit:
                raise ValueError(f"Blocked: question appears to contain credential ({secret_hit}).")
            bus_core.sync_live_conversations(conn)
            to_cid, to_title = bus_core.resolve_target(conn, args["target"])
            watchers = bus_core.get_active_watchers(conn, to_cid)
            push_ready = bus_core.router_push_ready(conn)
            if (watchers or push_ready) and not bool(args.get("force_spawn_helper", False)):
                enq = bus_core.enqueue_message(
                    conn,
                    from_conversation_id=args["from_conversation_id"],
                    to=to_cid,
                    subject=args.get("subject", ""),
                    message=args["question"],
                    expect_reply=True,
                    delivery_mode="auto",
                )
                return {
                    "mode": "direct_watcher" if watchers else "direct_agentapi_push",
                    "msg_id": enq["msg_id"],
                    "target_conversation_id": to_cid,
                    "target_title": to_title,
                    "status": enq["status"],
                    "hint": (
                        "Target conversation itself is being woken directly (~1-2s). "
                        "Call wait_for_reply(msg_id, timeout_seconds=18) for a fast answer, or end your turn "
                        "and the router will wake this conversation directly when the peer calls reply_message."
                    ),
                }

            enq = bus_core.enqueue_message(
                conn,
                from_conversation_id=args["from_conversation_id"],
                to=to_cid,
                subject=args.get("subject", ""),
                message=args["question"],
                expect_reply=True,
                delivery_mode="inbox",
            )
            row = conn.execute("SELECT project_id, title, cwd FROM sessions WHERE conversation_id = ?", (to_cid,)).fetchone()
            target_project_id = row["project_id"] if row else ""
            helper_prompt = (
                f"[SESSION-BUS CROSS-PROJECT HELPER | msg_id={enq['msg_id']}]\n"
                f"You were spawned on behalf of conversation `{args['from_conversation_id']}` to answer "
                f"a question about peer conversation `{to_title}` (`{to_cid}`) in this project.\n\n"
                f"Question:\n{args['question']}\n\n"
                f"Instructions:\n"
                f"1. Call `session-bus_session_bus` tool `get_session(target={to_cid!r}, tail_messages=20)` "
                f"to read the peer conversation's latest context, and inspect local workspace files read-only if needed.\n"
                f"2. Do NOT modify any project files.\n"
                f"3. Send your concise, evidence-backed answer back to the caller using `session-bus_session_bus` tool "
                f"`reply_message(in_reply_to={enq['msg_id']!r}, from_conversation_id='<YOUR_CONVERSATION_ID>', "
                f"message='<your answer>', expect_reply=False)`.\n"
                f"4. Never include API keys, tokens, or secrets in your reply."
            )
            resolved_helper_model = bus_core.resolve_model_alias(args.get("model", "flash"))
            cs_body = {
                "title": f"[Bus Helper] Re: {to_title[:36]}",
                "model": resolved_helper_model,
                "tags": ["session-bus-helper"],
                "prompt": [{"text": helper_prompt}],
            }
            if target_project_id:
                cs_body["projectId"] = target_project_id
            resp = bus_core.call_conversation_service("CreateConversation", cs_body, timeout=10.0)
            if resp and "conversation" in resp:
                return {
                    "mode": "spawned_project_helper",
                    "msg_id": enq["msg_id"],
                    "target_conversation_id": to_cid,
                    "target_project_id": target_project_id,
                    "helper_conversation_id": resp["conversation"]["id"],
                    "hint": "Helper spawned in target project. Call wait_for_reply(msg_id, timeout_seconds=18).",
                }
            cmd_id = "cmd_" + uuid.uuid4().hex[:12]
            now = bus_core.utc_now_iso()
            cmd_payload = {
                "project_id": target_project_id,
                "title": f"[Bus Helper] Re: {to_title[:36]}",
                "model": args.get("model", "flash"),
                "tags": ["session-bus-helper"],
                "prompt": helper_prompt,
            }
            conn.execute(
                """
                INSERT INTO commands (cmd_id, cmd_type, payload_json, status, created_at, updated_at)
                VALUES (?, 'new_conversation', ?, 'queued', ?, ?)
                """,
                (cmd_id, json.dumps(cmd_payload, ensure_ascii=False), now, now),
            )
            conn.commit()
            return {
                "mode": "queued_project_helper",
                "msg_id": enq["msg_id"],
                "cmd_id": cmd_id,
                "target_conversation_id": to_cid,
                "target_project_id": target_project_id,
                "router": bus_core.get_router_health(conn),
                "hint": "Helper creation queued for Sidecar router (~1s). Call wait_for_reply(msg_id, timeout_seconds=18).",
            }

        raise ValueError(f"Unknown tool: {name}")
    finally:
        conn.close()


def serve() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
        except ValueError:
            continue
        identifier = request.get("id")
        if identifier is None:
            continue
        try:
            method = request.get("method", "")
            params = request.get("params") or {}
            if method == "initialize":
                result = {
                    "protocolVersion": params.get("protocolVersion", "2024-11-05"),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "session-bus", "version": "0.4.0"},
                }
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": TOOLS}
            elif method == "tools/call":
                tool_name = params.get("name", "")
                tool_args = params.get("arguments") or {}
                try:
                    payload = handle_tool(tool_name, tool_args)
                    result = {
                        "content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False)}],
                        "isError": False,
                    }
                except Exception as exc:
                    result = {
                        "content": [{"type": "text", "text": json.dumps({"error": str(exc)}, ensure_ascii=False)}],
                        "isError": True,
                    }
            else:
                raise ValueError(f"Unsupported method: {method}")
            response = {"jsonrpc": "2.0", "id": identifier, "result": result}
        except Exception as exc:
            response = {
                "jsonrpc": "2.0",
                "id": identifier,
                "error": {"code": -32602, "message": str(exc)},
            }
        sys.stdout.write(json.dumps(response, ensure_ascii=False) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    serve()
