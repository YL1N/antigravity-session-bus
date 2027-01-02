---
name: session-bus
description: >-
  Cross-project conversation communication over the local session-bus plugin:
  discover sessions across workspaces, inspect peer transcripts, register role
  aliases, and directly wake or ask questions to any existing conversation in
  any project via Sidecar agentapi push.
---

# Session Bus Usage Guide

Use the MCP server `session-bus_session_bus`. The `Session Bus Router` Sidecar starts automatically with Antigravity and directly wakes target conversations across all projects via `agentapi send-message` (no per-session background listener needed when healthy; `bin/wait_inbox.py` and `PreInvocation` hook act as automatic fallback).

## 1. Register Role Aliases (Optional)

Bind memorable aliases to long-running hub or workspace conversations:

```text
register_alias(alias="docs", conversation_id="<your Conversation ID>", description="Shared documentation hub")
```

Send proactively from any project:

```text
send_session_message(
  from_conversation_id="<your Conversation ID>",
  to="docs",
  subject="API schema changed",
  message="...",
  expect_reply=False
)
```

## 2. Ask Another Project's Conversation a Question Mid-Task

1. `list_sessions(query="<project or topic>")` -> find target `conversation_id`.
2. Optional fast read (0 turns on target): `get_session(target="<id>", tail_messages=15)`.
3. Direct cross-project Q&A (always routes to the **real** target conversation — never spawns a `[Bus Helper]` imposter):
   `ask_project_session(from_conversation_id="<your Conversation ID>", target="<id or alias>", question="<clear question>")`
4. Collect answer:
   - If `mode` is `"direct_agentapi_push"` or `"direct_watcher"`, call `wait_for_reply(msg_id="<msg_id>", timeout_seconds=18)` for a fast reply; if the peer takes longer, end your turn and the Sidecar will wake this conversation when the peer calls `reply_message`.
   - If `mode` is `"queued_target_asleep"` (`agentapi` degraded and target currently asleep), show the user the returned clickable `target_link` (`conversation://<id>`) so they can wake the real conversation once to answer with its full context.

## 3. Broadcast a Task to Multiple Sessions & Collect One Consolidated Report (`broadcast_message`)

When assigning an update or task to multiple project conversations at once (up to 30 targets):

```text
broadcast_message(
  from_conversation_id="<your Conversation ID>",
  targets=["proj-a", "proj-b", "<uuid-3>"],
  subject="Apply updated config",
  message="Please update config.yaml and run tests.",
  require_receipt=True,
  timeout_minutes=30,
  wait_delivery_seconds=5
)
```

- **Phase 1 (~3–5s, same turn, 0 extra quota)**: Returns per-target delivery status and live `RUN_STATE_RUNNING` confirmation immediately.
- **Zero-wake live progress**: Call `get_batch_status(batch_id="bat_...")` anytime to check `completed / running / failed / pending` counts and receipt notes without waking any target session.
- **Phase 2 (single consolidated wake)**: Targets finish and call `ack_message(msg_id, note="Updated config.yaml; tests pass")` (even if a target forgets to call `ack_message` or replies with `expect_reply=False`, the Router captures completion or transcript/error state automatically, extending grace while targets remain `RUN_STATE_RUNNING`). Only blocking clarifying questions (`reply_message(..., expect_reply=True)`) wake the sender immediately; otherwise the Router wakes the sender **once** with a single `[Batch Report]` verification summary.

## 4. Spawn a Clean Session on a Specific Model (`start_session`)

Use `start_session(project_id=..., title=..., model=..., prompt=...)` to launch a brand-new, zero-history conversation in any project (runs as the default agent at standard quota billing):

- Accepts built-in tiers (`flash`, `pro`), exact Antigravity model IDs (e.g. `claude-opus-5-6-high`, `claude-opus-5-6-xhigh`, `claude-opus-5-6-medium`, `claude-opus-5-6-low`, `claude-opus-5-5-high`, `claude-sonnet-5-5-high`, `gemini-4-neon-high`), or convenient shorthand aliases (`opus` / `opus-5.6` / `claude-opus-5.6` → `claude-opus-5-6-high`, `opus-5.6-xhigh`, `opus-5.6-medium`, `opus-5.6-low`, `opus-5.5`, `sonnet-5.5`).
- **Safe fallback & fast parent callback (`v0.2.5+`)**:
  - Pass `parent_conversation_id="<your Conversation ID>"` (and optional `notify_parent_on_stop=True`, `supervise_ttl_minutes=60`) to `start_session` so the `Session Bus Router` monitors the child every ~5s: if the child messages the parent, supervision closes cleanly; if the child hits a quota/API error (`quota_exhausted` / `trailing_error`), stays idle/stopped for `>= 10s` without messaging the parent (including mid-run `incomplete_stop`), or freezes in pseudo-`RUN_STATE_RUNNING` waiting for the next model turn with no transcript progress for `>= 240s` (`stalled_running`, e.g. 5-hour limit without `ERROR_MESSAGE`), the Router pushes a one-time high-priority `[Child Stop Alert]` to the parent.
  - Pair `start_session` with a bounded watchdog timer as secondary backup, and inspect `start_session` (`created`, `quota_exhausted`, `fallback_recommended`, `error`, `supervised`) and `get_session(target=<cid>, tail_messages=5)` (`run_state`, `has_assistant_reply`, `incomplete_stop`, `stalled_running`, `stalled_seconds`, `last_error`, `trailing_error`, `quota_exhausted`, `fallback_recommended`, plus `role="error"` transcript items). If quota is exhausted or the spawned session hits `incomplete_stop` / `stalled_running` / fails / idles without producing artifacts, immediately recover partial on-disk outputs and fall back to your primary workflow instead of waiting or retrying in a loop.

## 5. Status & Fallback Controls

- Call `bus_status()` to inspect Sidecar router health, `auto_listen_mode` (default `fallback`; `hubs` keeps registered hubs listening if `agentapi` ever degrades), `active_batches`, aliases, active watchers (normally `0` when native `agentapi` push is healthy), and recent delivery statuses.
- Use `set_session_listen(target="<cid or alias>", policy="always" | "sleep" | "default")` if you ever need to override per-session fallback listener behavior.
