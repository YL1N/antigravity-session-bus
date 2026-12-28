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
- **Two-phase batch broadcast & single consolidated receipt report (`v0.4.0`)**:
  - `broadcast_message` dispatches a task or update to up to 30 cross-project conversations at once, waits ~3–5 seconds in-tool to return immediate Phase-1 delivery & `RUN_STATE_RUNNING` confirmation (0 extra turns), and lets the pure-Python `Session Bus Router` silently track every target to completion.
  - Targets record a one-line receipt via `ack_message(msg_id, note="...")` (and even if a target calls `reply_message(..., expect_reply=False)` or forgets to ack after finishing its turn, the Router aggregates its note/last reply snippet or error state automatically, extending the timeout window while targets remain actively `RUN_STATE_RUNNING`).
  - Blocking clarifying questions (`reply_message(..., expect_reply=True)`) wake the sender immediately; otherwise the Router wakes the sender **only ONCE** with a consolidated `[Batch Report]` verification summary. Call `get_batch_status(batch_id)` anytime for zero-wake live progress.
- **100% official plugin primitives — zero CDP injection & zero idle overhead (`v0.4.0`)**:
  - Removed the legacy `v0.3.x` CDP titlebar/sidebar UI injection once Antigravity's native `agentapi` push became reliable again: **zero DOM injection**, **zero idle `wait_inbox.py` processes** during normal operation, and a startup `agentapi --help` health probe that automatically clears stale errors.
  - Human-like reply guidance: targets execute tasks directly and may ask genuine clarifying questions via `reply_message`, while empty courtesy replies ("OK/received") are suppressed to protect quota; passive FYI notes use `delivery_mode="inbox"`.
- **Real conversation only — zero `[Bus Helper]` imposters (`v0.4.1`)**:
  - `ask_project_session` **always routes strictly to the real target conversation** so answers come from its full multi-turn context rather than a shallow newly-spawned `[Bus Helper]` clone.
  - When native `agentapi` push is healthy (or the target has an active watcher), the real conversation wakes automatically in ~1s (0 clicks). If `agentapi` temporarily degrades and the target is asleep, `ask_project_session` queues directly for the real target, fires a fast (~5s) macOS notification, and returns `mode="queued_target_asleep"` with a clickable `conversation://` link.
- **Automatic fallback resilience (`v0.2.7–v0.4.1`)**:
  1. **Primary (`auto_listen_mode="fallback"`)**: Sidecar `agentapi send-message` wakes the exact target conversation directly with zero idle listeners (`ANTIGRAVITY_AGENTAPI_EXE` aligned, startup health probe, and upfront `push_ready` / `delivery_warning` reporting).
  2. **Scoped Daemon Watcher (`bin/wait_inbox.py`)**: Only if `agentapi` ever degrades temporarily, falls back to `IsDaemon: true` scoped watchers (`fallback` / `hubs` / per-session `set_session_listen`), with startup policy self-guard, bounded `1800s` TTL, macOS lid-sleep/wake wall-clock jump immunity, fast (~5s) urgent stuck-reply macOS notification, and parent-anchor liveness checks.
  3. **Hook Fallback (`PreInvocation`)**: Guarantees unread messages are injected on the target's next turn.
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
| `send_session_message` | Send a one-way task/notification (`delivery_mode="auto"` to wake, `"inbox"` for passive FYI) or question |
| `broadcast_message` | Send one task/update to up to 30 sessions with ~3–5s Phase-1 delivery confirmation and a single consolidated `[Batch Report]` wakeup when all finish |
| `get_batch_status` | Inspect live per-target delivery, `RUN_STATE_RUNNING`, completion counts, and receipt notes for a batch (0 target wakes) |
| `ask_project_session` | Ask another project's actual conversation a question (never spawns `[Bus Helper]` imposters; returns clickable `conversation://` link if target is asleep during `agentapi` outage) |
| `reply_message` | Reply to an incoming `msg_id` with automatic thread continuity & hop tracking (aggregates non-blocking batch receipts silently) |
| `check_inbox` | Read unread (or historical) messages addressed to a conversation |
| `ack_message` | Mark a received message as handled with an optional one-line `note` recorded in batch verification reports |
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
