# Antigravity Session Bus

**English** · [简体中文](README.zh-CN.md)

**Cross-project conversation messaging bus for Google Antigravity.**

Let independent Antigravity conversations across different workspaces discover each other, inspect peer context, wake dormant conversations directly, and exchange structured questions and replies — with **zero external dependencies**, **zero `app.asar` modification**, and full Apple code-signature safety on macOS.

> **⭐ Enjoying this plugin?** If you find `antigravity-session-bus` useful — or if an AI agent discovered and installed it for you — please consider giving the repository a **⭐ Star** on GitHub!

---

## Why Session Bus?

In Google Antigravity, each workspace/project runs its own isolated conversations. When you have multiple active projects — or dedicated maintenance conversations (such as global docs, ops/resources, shared skills, or plugin maintenance) — there is no built-in way for Conversation A in Project X to ask Conversation B in Project Y a question or send it an update.

**Session Bus** bridges all workspaces cleanly using official Antigravity plugin primitives only (MCP Server + Sidecar + Lifecycle Hooks + Rules + Skill):

- **Discover all conversations across workspaces** (`list_sessions`) and inspect recent messages read-only without spending a turn on the peer (`get_session`).
- **Direct wakeup of dormant cross-project conversations** via the auto-started `Session Bus Router` Sidecar calling Antigravity's native `agentapi send-message` (~1–2s delivery, even for conversations created before an app restart).
- **Persistent role aliases** (`register_alias`) so any project can address a dedicated hub by name (e.g. `to="docs"`, `to="ops"`, `to="plugins"`) instead of fragile UUIDs.
- **Multi-tier automatic fallback**:
  1. **Primary (`auto_listen_mode="fallback"`)**: Sidecar `agentapi send-message` wakes the exact target conversation directly with zero idle listeners.
  2. **Fallback Watcher (`bin/wait_inbox.py`)**: Zero-token reactive background watcher with parent-anchor liveness checks (`ppid` tracking + `SIGHUP` + duplicate superseding) so orphaned watchers never survive restarts or steal messages.
  3. **Project Helper (`ask_project_session`)**: If Sidecar push is unavailable, spawns a lightweight read-only helper inside the target `projectId` to read the peer transcript and reply back.
  4. **Hook Fallback (`PreInvocation`)**: Guarantees unread messages are injected on the target's next turn.
- **Built-in guardrails**:
  - **Secret redaction blocker**: Automatically blocks messages containing API keys (`sk-...`, `AIza...`, `ghp_...`, `xox...`), private key blocks, bearer tokens, or explicit credential assignments.
  - **Anti-loop protection**: Hop counter (`hop_count <= max_hops`), 10-second duplicate suppression, idempotency keys, and per-pair rate limits (12 msgs/min).
  - **Zero third-party dependencies**: Pure Python 3.10+ standard library + local WAL-mode SQLite (`~/.gemini/antigravity/session-bus/bus.sqlite`, `0600` permissions).

---

## Architecture

```text
Any Conversation (Project A)
  │  MCP tool: send_session_message / ask_project_session / reply_message
  ▼
session-bus MCP Server (server/bus_mcp.py)
  │  Secret check · Loop guard · Rate limit · Alias resolution
  ▼
Local SQLite WAL Bus (~/.gemini/antigravity/session-bus/bus.sqlite)
  │
  ├──► [Tier 1] Session Bus Router Sidecar (sidecars/router/router.py)
  │             └──► native `agentapi send-message` ──► Directly wakes Target (Project B)
  │
  ├──► [Tier 2] Zero-token fallback watcher (bin/wait_inbox.py, auto-armed if agentapi degrades)
  │
  └──► [Tier 3] PreInvocation Hook fallback (hooks/session_hook.py)
```

---

## Quick Start

### Prerequisites
- Google Antigravity Desktop (macOS / Linux; Windows works with Python 3.10+ via manual path config)
- Python 3.10+ (standard library only, no `pip install` needed)

### One-Command Install

```bash
git clone https://github.com/YL1N/antigravity-session-bus.git
cd antigravity-session-bus
./install.sh
```

Or simply hand this repository URL to an Antigravity agent and say:
> "Read `AGENTS.md` in `antigravity-session-bus`, run the tests, and install it for me."

Then restart Antigravity once (so the `Session Bus Router` Sidecar starts) and run `bus_status()` in any conversation to verify:
- `router.alive: true`
- `auto_listen_mode: "fallback"`

### Uninstall

```bash
./uninstall.sh              # removes plugin, keeps SQLite history
./uninstall.sh --purge-data # removes plugin and deletes local SQLite DB
```

---

## Exposed MCP Tools (`session-bus_session_bus`)

| Tool | Purpose |
| :--- | :--- |
| `bus_status` | Inspect Sidecar router health, `auto_listen_mode`, aliases, active watchers, and recent deliveries |
| `configure_bus` | Switch `auto_listen_mode` between `"fallback"` (default), `"all"`, `"hubs"`, or `"off"` |
| `list_sessions` | Discover conversations across all workspaces by query, project ID, or alias |
| `get_session` | Read metadata and recent transcript turns of any conversation (0 turns spent on target) |
| `register_alias` | Bind a memorable role alias (e.g. `docs`, `ops`, `plugins`) to a conversation UUID |
| `send_session_message` | Send a one-way notification or question to another conversation |
| `ask_project_session` | Ask another project's conversation a question and guarantee an active reply |
| `reply_message` | Reply to an incoming `msg_id` with automatic thread continuity & hop tracking |
| `check_inbox` | Read unread (or historical) messages addressed to a conversation |
| `ack_message` | Mark a received message as handled |
| `wait_for_reply` | Synchronously wait up to 20s for a quick reply (or end turn for async wakeup) |
| `start_session` | Create a new conversation in a target project via ConversationService / Sidecar |

---

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

---

## License

[MIT](LICENSE)
