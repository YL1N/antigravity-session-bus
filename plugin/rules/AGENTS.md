# Cross-Project Session Bus Protocol

The `session-bus` plugin enables independent Antigravity conversations across different projects/workspaces to discover one another, inspect recent context, and directly wake up and exchange messages/replies via the `session-bus_session_bus` MCP server and the auto-started `Session Bus Router` Sidecar (`agentapi send-message`).

## Role Aliases (Optional Hub Pattern)

You can bind persistent role aliases (for example `ops`, `docs`, `plugins`, or `resources`) to dedicated long-running conversations via `register_alias(alias, conversation_id, description)`:

- Always address long-running hub conversations by **alias** (`to="<alias>"`) rather than hardcoding UUIDs, so if a hub moves to a new conversation and re-registers its alias, routing updates seamlessly.
- Call `bus_status()` to see all currently registered aliases and router health.

## How Cross-Project Direct Wakeup Works

- The `Session Bus Router` Sidecar starts automatically with Antigravity and directly wakes **any existing conversation in any project** via `agentapi send-message` within ~1–2 seconds—no per-conversation background listener or manual setup is required while `agentapi` is healthy (`auto_listen_mode="fallback"`).
- Always pass your own `Conversation ID` (from `<user_information>`) as `from_conversation_id` when calling `send_session_message`, `reply_message`, or `ask_project_session`.
- Call `list_sessions(query=...)` to locate another project's conversation by title, workspace path, alias, or UUID.
- Use `set_session_listen(target=..., listen_policy="always" | "sleep" | "default")` (or the titlebar `● 常驻 / ○ 休眠` toggle pill) to control whether a specific conversation stays persistently listening when `agentapi` falls back to `wait_inbox.py`.

## Asking Another Project's Conversation a Question Mid-Task

1. Call `list_sessions(query=...)` to find the peer conversation.
2. If you only need what the peer already produced, call `get_session(target=..., tail_messages=15)` first (instant, zero extra turn on the peer).
3. If the peer conversation itself needs to actively answer or inspect its own project:
   - Call `ask_project_session(from_conversation_id=<your_id>, target=<peer>, question=...)` (or `send_session_message(..., expect_reply=True)`).
   - The Sidecar directly wakes that exact peer conversation via `agentapi send-message`.
   - Call `wait_for_reply(msg_id, timeout_seconds=18)` once for a fast answer. If the peer needs more time, simply end your turn—when the peer calls `reply_message`, the Sidecar will automatically wake this conversation directly with the answer.

## Handling Incoming `[SESSION-BUS MESSAGE ...]`

- Call `ack_message(msg_id)` once handled.
- If `Expect-Reply: YES` and `Hop < Max-Hops`, answer concisely via `reply_message(in_reply_to=msg_id, from_conversation_id=<your_id>, message=..., expect_reply=False)`.
- If `Expect-Reply: NO`, handle locally and do NOT send an acknowledgment-only reply (prevents ping-pong loops).

## Security & Privacy Redlines

- NEVER send API keys, access tokens, passwords, private keys, or credentials over `session-bus` (common secret patterns are blocked automatically).
- Keep proactive one-way reports (`expect_reply=False`) signal-rich and low-noise; never message your own conversation ID or alias.
