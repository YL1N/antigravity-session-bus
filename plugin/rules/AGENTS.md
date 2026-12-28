# Cross-Project Session Bus Protocol

The `session-bus` plugin enables independent Antigravity conversations across different projects/workspaces to discover one another, inspect recent context, and directly wake up and exchange messages/replies via the `session-bus_session_bus` MCP server and the auto-started `Session Bus Router` Sidecar (`agentapi send-message`).

## Role Aliases (Optional Hub Pattern)

You can bind persistent role aliases (for example `ops`, `docs`, `plugins`, or `resources`) to dedicated long-running conversations via `register_alias(alias, conversation_id, description)`:

- Always address long-running hub conversations by **alias** (`to="<alias>"`) rather than hardcoding UUIDs, so if a hub moves to a new conversation and re-registers its alias, routing updates seamlessly.
- Call `bus_status()` to see all currently registered aliases and router health.

## How Cross-Project Direct Wakeup Works

- The `Session Bus Router` Sidecar starts automatically with Antigravity and directly wakes **any existing conversation in any project** via native `agentapi send-message` within ~1–2 seconds—with **zero idle background listeners** and **zero CDP UI injection**.
- Always pass your own `Conversation ID` (from `<user_information>`) as `from_conversation_id` when calling `send_session_message`, `broadcast_message`, `reply_message`, or `ask_project_session`.
- Call `list_sessions(query=...)` to locate another project's conversation by title, workspace path, alias, or UUID.
- For passive FYI notes that should wait in the target's inbox without waking it immediately, pass `delivery_mode="inbox"`.

## Broadcasting Tasks to Multiple Sessions (`broadcast_message`)

When notifying or assigning work to multiple project conversations at once (e.g. rolling out a shared change to 5–10 projects):

1. Call `broadcast_message(from_conversation_id=<your_id>, targets=[...], subject=..., message=..., require_receipt=True)` instead of calling `send_session_message(..., expect_reply=True)` in a loop.
2. **Phase 1 (~3–5s delivery check, 0 extra turns)**: `broadcast_message` immediately returns per-target delivery and live `RUN_STATE_RUNNING` confirmation so you know right away who received the message and started working.
3. **Phase 2 (single consolidated completion wake)**: The pure-Python Router tracks all targets silently (even across 15–30+ minute tasks, extending grace while targets remain `RUN_STATE_RUNNING`) and wakes you **only ONCE** with a `[Batch Report]` table once every target finishes, fails, or times out. Call `get_batch_status(batch_id=...)` anytime for zero-wake live progress.

## Asking Another Project's Conversation a Question Mid-Task

1. Call `list_sessions(query=...)` to find the peer conversation.
2. If you only need what the peer already produced, call `get_session(target=..., tail_messages=15)` first (instant, zero extra turn on the peer).
3. If the peer conversation itself needs to actively answer or inspect its own project:
   - Call `ask_project_session(from_conversation_id=<your_id>, target=<peer>, question=...)` (or `send_session_message(..., expect_reply=True)`).
   - `ask_project_session` **always routes strictly to the real target conversation** (never spawns a shallow `[Bus Helper]` imposter).
   - If the response is `mode="direct_agentapi_push"` or `"direct_watcher"`, call `wait_for_reply(msg_id, timeout_seconds=18)` once for a fast answer; if the peer needs more time, end your turn and wait for async wakeup.
   - If the response is `mode="queued_target_asleep"` (native `agentapi` temporarily unavailable and target has no active watcher), do **NOT** spawn a helper or guess the peer's opinion — concisely give the user the returned clickable `target_link` (`conversation://<id>`) so they can wake the real conversation once to answer with its full context.

## Handling Incoming `[SESSION-BUS MESSAGE ...]`

- **Normal / task messages**: Do the requested work, then call `ack_message(msg_id, note="<brief summary of what you did>")`.
  - If `Expect-Reply: YES` and `Hop < Max-Hops`, answer concisely via `reply_message(in_reply_to=msg_id, from_conversation_id=<your_id>, message=..., expect_reply=False)`.
  - If `Expect-Reply: NO`, do **NOT** send an empty courtesy reply ("received/OK/thanks") — that wastes quota and risks ping-pong loops. However, if you hit a genuine ambiguity, missing prerequisite, or substantive blocking question, you **may** call `reply_message(in_reply_to=msg_id, from_conversation_id=<your_id>, message=..., expect_reply=True)` (while `Hop < Max-Hops`) to ask the sender directly.
- **Batch broadcast messages (`Batch: bat_...`)**: Finish the task and call `ack_message(msg_id, note="<one-line summary of changes made>")` — the Router aggregates every receipt silently and wakes the sender only once. Call `reply_message(..., expect_reply=True)` only if blocked by a genuine clarifying question.
- **Automated `[Batch Report]` summaries (`From: session-bus-router`)**: Present the consolidated verification results to the user and do **not** reply to `session-bus-router`.

## Security & Privacy Redlines

- NEVER send API keys, access tokens, passwords, private keys, or credentials over `session-bus` (common secret patterns are blocked automatically).
- Keep proactive one-way reports (`expect_reply=False`) signal-rich and low-noise; never message your own conversation ID or alias.
