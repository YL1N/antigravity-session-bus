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
- **Per-session `Always / Sleep` (`● 常驻 / ○ 休眠`) Toggle UI & `set_session_listen` (`v0.3.0`)**:
  - Zero-dependency built-in CDP UI running inside the `Session Bus Router` Sidecar (Trusted-Types safe, 0 extra processes, 0 `innerHTML`, 0 `app.asar` changes): renders a native-styled **`● 常驻` / `○ 休眠`** pill in each conversation's titlebar (left-click toggles the current conversation, right-click opens an all-session toggle & unread overview popover) plus a toggle entry in the left sidebar conversation `⋮` / right-click menu.
  - Per-session `listen_policy` (`"always"` / `"sleep"` / `"default"`) takes highest precedence over global `auto_listen_mode` and can also be updated programmatically via `set_session_listen`.
- **Multi-tier automatic fallback, zero idle spam & sleep/wake resilience (`v0.2.7–v0.3.1`)**:
  1. **Primary (`auto_listen_mode="fallback"`)**: Sidecar `agentapi send-message` wakes the exact target conversation directly with zero idle listeners (`ANTIGRAVITY_AGENTAPI_EXE` aligned, with upfront `push_ready` / `delivery_warning` reporting if `agentapi` is unavailable).
  2. **Scoped Daemon Watcher (`bin/wait_inbox.py`)**: When `agentapi` is unavailable, automatically arms `wait_inbox.py` as `IsDaemon: true` (preventing 30-minute idle non-daemon wakeup spam) strictly scoped by policy (`fallback`: active Q&A / supervised waiters only; `hubs`: registered hubs + active waiters; or per-session `always`/`sleep` override). Includes startup policy self-guard, bounded `1800s` ephemeral TTL, macOS lid-sleep/wake wall-clock jump immunity (`v0.3.1`), urgent stuck-reply macOS notification (`v0.2.9`), and parent-anchor liveness checks (`ppid` tracking + `SIGHUP` + duplicate superseding).
  3. **Project Helper (`ask_project_session`)**: If Sidecar push is unavailable, spawns a lightweight read-only helper inside the target `projectId` to read the peer transcript and reply back.
  4. **Hook Fallback (`PreInvocation`)**: Guarantees unread messages are injected on the target's next turn.
- **Supervised child sessions & health diagnostics (`v0.2.4–v0.2.5`)**:
  - `start_session` supports exact model IDs / shorthand tiers plus optional `parent_conversation_id` supervision so the Router pushes a fast one-time alert to the parent if a child hits a quota/API error, stops mid-run (`incomplete_stop`), or freezes in pseudo-`RUN_STATE_RUNNING` (`stalled_running`) without reporting back.
  - `get_session` surfaces transcript health flags (`incomplete_stop`, `stalled_running`, `trailing_error`, `quota_exhausted`, `fallback_recommended`) without burning a turn on the peer.
- **Built-in guardrails**:
  - **Secret redaction blocker**: Automatically blocks messages containing API keys (`sk-...`, `AIza...`, `ghp_...`, `xox...`), private key blocks, bearer tokens, or explicit credential assignments.
  - **Anti-loop & SQLite contention hardening**: Hop counter (`hop_count <= max_hops`), 10-second duplicate suppression, idempotency keys, per-pair rate limits (12 msgs/min), and WAL-mode SQLite with `busy_timeout` + exponential retry backoff (`~/.gemini/antigravity/session-bus/bus.sqlite`, `0600` permissions).
  - **Zero third-party dependencies**: Pure Python 3.10+ standard library.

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
| `configure_bus` | Switch global `auto_listen_mode` between `"fallback"` (default), `"hubs"`, `"all"`, or `"off"` |
| `set_session_listen` | Override a specific conversation's `listen_policy` (`"always"`, `"sleep"`, or `"default"`) |
| `list_sessions` | Discover conversations across all workspaces by query, project ID, or alias |
| `get_session` | Read metadata, live health flags (`incomplete_stop`, `stalled_running`, `quota_exhausted`), and recent transcript turns (0 turns spent on target) |
| `register_alias` | Bind a memorable role alias (e.g. `docs`, `ops`, `plugins`) to a conversation UUID |
| `send_session_message` | Send a one-way notification or question to another conversation |
| `ask_project_session` | Ask another project's conversation a question and guarantee an active reply |
| `reply_message` | Reply to an incoming `msg_id` with automatic thread continuity & hop tracking |
| `check_inbox` | Read unread (or historical) messages addressed to a conversation |
| `ack_message` | Mark a received message as handled |
| `wait_for_reply` | Synchronously wait up to 20s for a quick reply (or end turn for async wakeup) |
| `start_session` | Create a new conversation in a target project with optional `model` and `parent_conversation_id` fast stop/error supervision |

---

## Running Tests

```bash
python3 -m unittest discover -s tests -v
```

---

## Related Antigravity Plugins

- [`antigravity-inline-fork`](https://github.com/YL1N/antigravity-inline-fork) — Claude-Desktop-style inline Fork buttons in sidebar menu and every message bar
- [`antigravity-large-file-drop`](https://github.com/YL1N/antigravity-large-file-drop) — Claude-Code-style local file path reference cards for >10 MB files, folders, and Office/data binaries
- [`antigravity-effort-pill`](https://github.com/YL1N/antigravity-effort-pill) — Standalone native-styled Thinking Effort quick-switcher pill beside the Model Selector

## License

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

[MIT + NO CLAUDE (MITNC-1.0)](LICENSE)
