#!/usr/bin/env python3
"""Shared storage, discovery, formatting, and safety logic for session-bus."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import random
import re
import sqlite3
import time
import urllib.error
import urllib.request
import uuid

CURRENT_SCHEMA_VERSION = 5
DEFAULT_SUPERVISE_TTL_MINUTES = 60
DEFAULT_STALLED_RUNNING_SECONDS = 240.0
DEFAULT_EPHEMERAL_WATCHER_TIMEOUT_SECONDS = 1800.0
VALID_LISTEN_POLICIES = {"", "default", "always", "sleep"}
_INITIALIZED_DB_PATHS: set[str] = set()

DEFAULT_DATA_DIR = Path.home() / ".gemini" / "antigravity" / "session-bus"
BRAIN_DIR = Path.home() / ".gemini" / "antigravity" / "brain"
_HISTORY_ENV = os.environ.get("SESSION_BUS_HISTORY_MAP", "").strip()
NATIVE_HISTORY_PATH = Path(_HISTORY_ENV).expanduser() if _HISTORY_ENV else None

UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)

# Conservative secret patterns to prevent leaking credentials over the local bus.
SECRET_PATTERNS = [
    ("OpenAI/Anthropic-style key", re.compile(r"\bsk-(?:proj-|ant-|live-|test-)?[A-Za-z0-9_-]{20,}\b")),
    ("Google API key", re.compile(r"\bAIza[0-9A-Za-z_-]{30,}\b")),
    ("GitHub token", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b")),
    ("Slack token", re.compile(r"\bxox[baprs]-[0-9A-Za-z-]{16,}\b")),
    ("Private key block", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    ("Bearer token", re.compile(r"\bBearer\s+[A-Za-z0-9._-]{24,}\b")),
    (
        "Explicit credential assignment",
        re.compile(
            r"(?i)\b(?:api[_-]?key|secret[_-]?key|access[_-]?token|password|passwd)\s*[:=]\s*['\"]?[A-Za-z0-9._/+=-]{18,}['\"]?"
        ),
    ),
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso_utc(ts: str | None) -> datetime | None:
    if not ts or not isinstance(ts, str):
        return None
    try:
        return datetime.strptime(ts.strip(), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def get_data_dir() -> Path:
    override = os.environ.get("SESSION_BUS_DATA_DIR")
    path = Path(override).expanduser() if override else DEFAULT_DATA_DIR
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass
    return path


def get_db_path() -> Path:
    return get_data_dir() / "bus.sqlite"


def is_sqlite_lock_error(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def run_with_db_retry(
    conn: sqlite3.Connection | None,
    fn,
    *,
    max_attempts: int = 8,
    base_delay: float = 0.05,
    max_delay: float = 0.8,
):
    """Execute a SQLite operation with rollback + jittered backoff on transient lock contention."""
    last_exc: BaseException | None = None
    for attempt in range(max_attempts):
        try:
            return fn()
        except sqlite3.OperationalError as exc:
            if not is_sqlite_lock_error(exc) or attempt + 1 >= max_attempts:
                raise
            last_exc = exc
            if conn is not None:
                try:
                    if conn.in_transaction:
                        conn.rollback()
                except sqlite3.Error:
                    pass
            delay = min(max_delay, base_delay * (2**attempt)) * random.uniform(0.6, 1.4)
            time.sleep(delay)
    if last_exc is not None:
        raise last_exc


def connect_db() -> sqlite3.Connection:
    db_path = get_db_path()
    db_key = str(db_path.resolve())
    is_new = not db_path.exists()
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=15000")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    if is_new:
        try:
            os.chmod(db_path, 0o600)
        except OSError:
            pass
    if is_new or db_key not in _INITIALIZED_DB_PATHS:
        ver = int(run_with_db_retry(conn, lambda: conn.execute("PRAGMA user_version").fetchone()[0]))
        if ver < CURRENT_SCHEMA_VERSION:
            def _upgrade() -> None:
                conn.execute("PRAGMA journal_mode=WAL")
                _init_schema(conn)
                conn.execute(f"PRAGMA user_version={CURRENT_SCHEMA_VERSION}")
                conn.commit()
            run_with_db_retry(conn, _upgrade)
        _INITIALIZED_DB_PATHS.add(db_key)
    return conn


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS sessions (
            conversation_id TEXT PRIMARY KEY,
            title TEXT DEFAULT '',
            project_id TEXT DEFAULT '',
            workspace_paths TEXT DEFAULT '[]',
            cwd TEXT DEFAULT '',
            transcript_path TEXT DEFAULT '',
            run_state TEXT DEFAULT '',
            summary TEXT DEFAULT '',
            tags TEXT DEFAULT '[]',
            source TEXT DEFAULT '',
            updated_at TEXT DEFAULT '',
            last_seen_at TEXT DEFAULT '',
            listen_policy TEXT DEFAULT ''
        );

        CREATE TABLE IF NOT EXISTS aliases (
            alias TEXT PRIMARY KEY,
            conversation_id TEXT NOT NULL,
            description TEXT DEFAULT '',
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS messages (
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

        CREATE INDEX IF NOT EXISTS idx_messages_to_status
            ON messages (to_conversation_id, status, created_at);
        CREATE INDEX IF NOT EXISTS idx_messages_thread
            ON messages (thread_id, created_at);
        CREATE INDEX IF NOT EXISTS idx_messages_reply
            ON messages (in_reply_to, created_at);
        CREATE INDEX IF NOT EXISTS idx_messages_idem
            ON messages (idempotency_key);

        CREATE TABLE IF NOT EXISTS commands (
            cmd_id TEXT PRIMARY KEY,
            cmd_type TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            result_json TEXT DEFAULT '',
            last_error TEXT DEFAULT '',
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS router_status (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            pid INTEGER DEFAULT 0,
            started_at TEXT DEFAULT '',
            last_heartbeat_at TEXT DEFAULT '',
            agentapi_path TEXT DEFAULT '',
            has_ls_api INTEGER DEFAULT 0,
            ls_address TEXT DEFAULT '',
            last_error TEXT DEFAULT '',
            pushed_count INTEGER DEFAULT 0,
            failed_count INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS watchers (
            conversation_id TEXT NOT NULL,
            pid INTEGER NOT NULL,
            mode TEXT DEFAULT 'inbox',
            ppid INTEGER DEFAULT 0,
            started_at TEXT NOT NULL,
            last_heartbeat_at TEXT NOT NULL,
            PRIMARY KEY (conversation_id, pid)
        );

        CREATE TABLE IF NOT EXISTS bus_settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS auto_arm_state (
            conversation_id TEXT PRIMARY KEY,
            last_prompted_ts REAL NOT NULL
        );

        CREATE TABLE IF NOT EXISTS supervised_children (
            child_conversation_id TEXT PRIMARY KEY,
            parent_conversation_id TEXT NOT NULL,
            model TEXT DEFAULT '',
            title TEXT DEFAULT '',
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            idle_since TEXT DEFAULT '',
            notified INTEGER DEFAULT 0,
            resolution TEXT DEFAULT '',
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_supervised_active
            ON supervised_children (notified, expires_at);

        CREATE TABLE IF NOT EXISTS batches (
            batch_id TEXT PRIMARY KEY,
            from_conversation_id TEXT NOT NULL,
            from_title TEXT DEFAULT '',
            subject TEXT DEFAULT '',
            body TEXT NOT NULL,
            require_receipt INTEGER DEFAULT 1,
            notify_on_complete INTEGER DEFAULT 1,
            timeout_seconds INTEGER DEFAULT 1800,
            status TEXT NOT NULL DEFAULT 'active',
            summary_msg_id TEXT DEFAULT '',
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            completed_at TEXT DEFAULT '',
            updated_at TEXT NOT NULL
        );

        CREATE INDEX IF NOT EXISTS idx_batches_status
            ON batches (status, created_at);

        CREATE TABLE IF NOT EXISTS batch_items (
            batch_id TEXT NOT NULL,
            msg_id TEXT NOT NULL,
            to_conversation_id TEXT NOT NULL,
            to_title TEXT DEFAULT '',
            item_status TEXT NOT NULL DEFAULT 'pending',
            receipt_note TEXT DEFAULT '',
            seen_running INTEGER DEFAULT 0,
            idle_since TEXT DEFAULT '',
            updated_at TEXT NOT NULL,
            PRIMARY KEY (batch_id, msg_id)
        );

        CREATE INDEX IF NOT EXISTS idx_batch_items_msg
            ON batch_items (msg_id);
        """
    )
    # Lightweight schema migration for existing DBs
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(sessions)").fetchall()}
    if "parent_conversation_id" not in cols:
        conn.execute("ALTER TABLE sessions ADD COLUMN parent_conversation_id TEXT DEFAULT ''")
    if "listen_policy" not in cols:
        conn.execute("ALTER TABLE sessions ADD COLUMN listen_policy TEXT DEFAULT ''")
    mcols = {r["name"] for r in conn.execute("PRAGMA table_info(messages)").fetchall()}
    if "ack_note" not in mcols:
        conn.execute("ALTER TABLE messages ADD COLUMN ack_note TEXT DEFAULT ''")
    if "batch_id" not in mcols:
        conn.execute("ALTER TABLE messages ADD COLUMN batch_id TEXT DEFAULT ''")
    wcols = {r["name"] for r in conn.execute("PRAGMA table_info(watchers)").fetchall()}
    if "ppid" not in wcols:
        conn.execute("ALTER TABLE watchers ADD COLUMN ppid INTEGER DEFAULT 0")
    conn.execute(
        "INSERT OR IGNORE INTO bus_settings (key, value) VALUES ('auto_listen_mode', 'fallback')"
    )
    conn.commit()


def router_push_ready(conn: sqlite3.Connection) -> bool:
    """Return True if the Sidecar router is alive and agentapi push is healthy."""
    health = get_router_health(conn)
    if not health.get("alive"):
        return False
    if not health.get("agentapi_path"):
        return False
    last_err = health.get("last_error") or ""
    if "rc=-9" in last_err:
        return False
    return True


def get_setting(conn: sqlite3.Connection, key: str, default: str = "") -> str:
    row = conn.execute("SELECT value FROM bus_settings WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def set_setting(conn: sqlite3.Connection, key: str, value: str) -> None:
    def _op() -> None:
        conn.execute(
            "INSERT INTO bus_settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )
        conn.commit()

    run_with_db_retry(conn, _op)


def is_registered_hub(conn: sqlite3.Connection, conversation_id: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM aliases WHERE conversation_id = ? LIMIT 1", (conversation_id,)
    ).fetchone()
    return row is not None


def get_session_listen_policy(conn: sqlite3.Connection, conversation_id: str) -> str:
    """Return explicit per-session override: '' (default), 'always', or 'sleep'."""
    if not conversation_id:
        return ""
    row = run_with_db_retry(
        conn,
        lambda: conn.execute(
            "SELECT listen_policy FROM sessions WHERE conversation_id = ? LIMIT 1",
            (conversation_id,),
        ).fetchone(),
    )
    raw = (row["listen_policy"] or "").strip().lower() if row else ""
    return raw if raw in ("always", "sleep") else ""


def count_unread_messages_by_cid(conn: sqlite3.Connection) -> dict[str, int]:
    rows = run_with_db_retry(
        conn,
        lambda: conn.execute(
            """
            SELECT to_conversation_id, COUNT(*) AS cnt
            FROM messages
            WHERE status IN ('queued', 'queued_watcher', 'push_failed', 'inbox_only')
              AND (read_at = '' OR read_at IS NULL)
            GROUP BY to_conversation_id
            """
        ).fetchall(),
    )
    return {r["to_conversation_id"]: int(r["cnt"]) for r in rows}


def resolve_effective_listen_mode(
    mode: str, session_policy: str, is_hub: bool
) -> str:
    """Resolve effective steady-state listen mode ('always' or 'sleep') for UI & policy."""
    if session_policy == "always":
        return "always"
    if session_policy == "sleep":
        return "sleep"
    if mode == "all":
        return "always"
    if mode == "hubs" and is_hub:
        return "always"
    return "sleep"


def get_session_listen_state(conn: sqlite3.Connection, conversation_id: str) -> dict:
    mode = get_setting(conn, "auto_listen_mode", "fallback")
    push_ready = router_push_ready(conn)
    row = run_with_db_retry(
        conn,
        lambda: conn.execute(
            "SELECT title, project_id, listen_policy FROM sessions WHERE conversation_id = ? LIMIT 1",
            (conversation_id,),
        ).fetchone(),
    )
    _, aliases_by_cid = get_aliases_map(conn)
    aliases = aliases_by_cid.get(conversation_id, [])
    is_hub = bool(aliases)
    raw_policy = ((row["listen_policy"] or "").strip().lower() if row else "")
    session_policy = raw_policy if raw_policy in ("always", "sleep") else ""
    effective_mode = resolve_effective_listen_mode(mode, session_policy, is_hub)
    watchers = get_active_watchers(conn, conversation_id)
    unread_map = count_unread_messages_by_cid(conn)
    title = (row["title"] or "").strip() if row else ""
    if not title and aliases:
        title = aliases[0]
    return {
        "conversation_id": conversation_id,
        "title": title,
        "project_id": (row["project_id"] or "") if row else "",
        "aliases": aliases,
        "is_hub": is_hub,
        "listen_policy": session_policy or "default",
        "effective_mode": effective_mode,
        "listening": bool(watchers),
        "watcher_pids": [int(w["pid"]) for w in watchers],
        "unread_count": int(unread_map.get(conversation_id, 0)),
        "has_active_wait_need": has_active_wait_need(conn, conversation_id),
        "auto_listen_mode": mode,
        "push_ready": bool(push_ready),
    }


def set_session_listen_policy(
    conn: sqlite3.Connection, conversation_id: str, policy: str
) -> dict:
    clean_cid = (conversation_id or "").strip()
    if not clean_cid:
        raise ValueError("conversation_id is required")
    norm = (policy or "").strip().lower()
    if norm not in VALID_LISTEN_POLICIES:
        raise ValueError(f"Invalid listen policy {policy!r}; expected 'always', 'sleep', or 'default'.")
    stored = "" if norm in ("", "default") else norm
    now = utc_now_iso()

    def _op() -> None:
        conn.execute(
            """
            INSERT INTO sessions (conversation_id, listen_policy, source, updated_at, last_seen_at)
            VALUES (?, ?, 'policy_toggle', ?, ?)
            ON CONFLICT(conversation_id) DO UPDATE SET
                listen_policy = excluded.listen_policy,
                last_seen_at = excluded.last_seen_at
            """,
            (clean_cid, stored, now, now),
        )
        if stored == "always":
            conn.execute("DELETE FROM auto_arm_state WHERE conversation_id = ?", (clean_cid,))
        conn.commit()

    run_with_db_retry(conn, _op)
    return get_session_listen_state(conn, clean_cid)


def list_ui_session_states(
    conn: sqlite3.Connection, active_cid: str = "", limit: int = 18
) -> dict:
    """Return compact per-session listen states for the Antigravity UI toggle & popover."""
    mode = get_setting(conn, "auto_listen_mode", "fallback")
    push_ready = router_push_ready(conn)
    _, aliases_by_cid = get_aliases_map(conn)
    watchers = get_active_watchers(conn)
    watchers_by_cid: dict[str, list[int]] = {}
    for w in watchers:
        watchers_by_cid.setdefault(w["conversation_id"], []).append(int(w["pid"]))
    unread_map = count_unread_messages_by_cid(conn)

    rows = run_with_db_retry(
        conn,
        lambda: conn.execute(
            """
            SELECT conversation_id, title, project_id, listen_policy, parent_conversation_id,
                   COALESCE(NULLIF(updated_at, ''), last_seen_at) AS sort_ts
            FROM sessions
            ORDER BY sort_ts DESC
            LIMIT 200
            """
        ).fetchall(),
    )
    items_by_cid: dict[str, dict] = {}
    for r in rows:
        cid = r["conversation_id"]
        if r["parent_conversation_id"]:
            continue
        title = (r["title"] or "").strip()
        if title.startswith("[Bus Helper]") or title.startswith("[session-bus"):
            continue
        aliases = aliases_by_cid.get(cid, [])
        is_hub = bool(aliases)
        raw_p = (r["listen_policy"] or "").strip().lower()
        sp = raw_p if raw_p in ("always", "sleep") else ""
        eff = resolve_effective_listen_mode(mode, sp, is_hub)
        pids = watchers_by_cid.get(cid, [])
        items_by_cid[cid] = {
            "conversation_id": cid,
            "title": title or (aliases[0] if aliases else cid[:8]),
            "project_id": r["project_id"] or "",
            "aliases": aliases,
            "is_hub": is_hub,
            "listen_policy": sp or "default",
            "effective_mode": eff,
            "listening": bool(pids),
            "watcher_pids": pids,
            "unread_count": int(unread_map.get(cid, 0)),
            "sort_ts": r["sort_ts"] or "",
        }

    # Ensure every registered hub, unread target, active watcher, and active_cid is represented.
    must_include = set(aliases_by_cid.keys()) | set(unread_map.keys()) | set(watchers_by_cid.keys())
    if active_cid:
        must_include.add(active_cid)
    for cid in must_include:
        if cid not in items_by_cid:
            st = get_session_listen_state(conn, cid)
            st["title"] = st["title"] or cid[:8]
            st["sort_ts"] = ""
            items_by_cid[cid] = st

    def _rank(item: dict):
        return (
            1 if item["conversation_id"] == active_cid else 0,
            1 if item["unread_count"] > 0 else 0,
            1 if item["is_hub"] else 0,
            1 if item["effective_mode"] == "always" else 0,
            1 if item["listening"] else 0,
            item.get("sort_ts") or "",
        )

    ordered = sorted(items_by_cid.values(), key=_rank, reverse=True)[: max(5, min(limit, 40))]
    for it in ordered:
        it.pop("sort_ts", None)

    current = items_by_cid.get(active_cid) if active_cid else None
    if current:
        current = dict(current)
        current.pop("sort_ts", None)
        current["auto_listen_mode"] = mode
        current["push_ready"] = bool(push_ready)

    return {
        "ok": True,
        "auto_listen_mode": mode,
        "push_ready": bool(push_ready),
        "total_unread": sum(unread_map.values()),
        "current": current,
        "sessions": ordered,
    }


def has_active_wait_need(
    conn: sqlite3.Connection,
    conversation_id: str,
    pending_reply_window_minutes: int = 60,
) -> bool:
    """Return True if this conversation is actively awaiting a cross-project reply or supervised child alert."""
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    cutoff_iso = (now_dt - timedelta(minutes=max(1, pending_reply_window_minutes))).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    sup = conn.execute(
        """
        SELECT 1 FROM supervised_children
        WHERE parent_conversation_id = ?
          AND notified = 0
          AND expires_at > ?
        LIMIT 1
        """,
        (conversation_id, now_iso),
    ).fetchone()
    if sup is not None:
        return True

    pending_reply = conn.execute(
        """
        SELECT 1 FROM messages m
        WHERE m.from_conversation_id = ?
          AND m.expect_reply = 1
          AND m.created_at >= ?
          AND NOT EXISTS (
              SELECT 1 FROM messages r WHERE r.in_reply_to = m.msg_id
          )
        LIMIT 1
        """,
        (conversation_id, cutoff_iso),
    ).fetchone()
    return pending_reply is not None


def evaluate_watcher_policy(
    conn: sqlite3.Connection,
    conversation_id: str,
    explicit_timeout: float = 0.0,
    in_reply_to: str = "",
) -> dict:
    """Decide whether `wait_inbox.py` should stay running for `conversation_id` and its TTL.

    Per-session `listen_policy` takes highest priority:
    - `sleep`: never keep a background watcher alive (even for hubs or `all` mode).
    - `always`: stay persistently armed (when native push is unavailable), even in `hubs`/`fallback`/`off` mode.
    - `''` (default): inherit global `auto_listen_mode`:
      - `off`: never keep a background watcher alive.
      - `all`: persistent watcher allowed.
      - `hubs`: registered hub aliases stay persistently armed; ordinary sessions only while actively waiting (30m TTL).
      - `fallback`: no persistent idle watchers; only ephemeral active waiters (30m TTL).
    """
    mode = get_setting(conn, "auto_listen_mode", "fallback")
    timeout_val = max(0.0, float(explicit_timeout or 0.0))

    if in_reply_to:
        eff = timeout_val if timeout_val > 0 else DEFAULT_EPHEMERAL_WATCHER_TIMEOUT_SECONDS
        return {
            "allowed": True,
            "persistent": False,
            "effective_timeout": eff,
            "mode": mode,
            "reason": "explicit_reply_wait",
        }

    session_policy = get_session_listen_policy(conn, conversation_id)
    if session_policy == "sleep":
        return {
            "allowed": False,
            "persistent": False,
            "effective_timeout": 0.0,
            "mode": mode,
            "reason": "session_policy=sleep",
        }

    if session_policy == "always":
        if router_push_ready(conn):
            return {
                "allowed": False,
                "persistent": False,
                "effective_timeout": 0.0,
                "mode": mode,
                "reason": "native_push_ready",
            }
        return {
            "allowed": True,
            "persistent": True,
            "effective_timeout": timeout_val,
            "mode": mode,
            "reason": "session_policy=always",
        }

    if mode == "off":
        return {
            "allowed": False,
            "persistent": False,
            "effective_timeout": 0.0,
            "mode": mode,
            "reason": "auto_listen_mode=off",
        }

    if mode == "all":
        return {
            "allowed": True,
            "persistent": True,
            "effective_timeout": timeout_val,
            "mode": mode,
            "reason": "mode=all",
        }

    if router_push_ready(conn):
        return {
            "allowed": False,
            "persistent": False,
            "effective_timeout": 0.0,
            "mode": mode,
            "reason": "native_push_ready",
        }

    is_hub = is_registered_hub(conn, conversation_id)
    if mode == "hubs" and is_hub:
        return {
            "allowed": True,
            "persistent": True,
            "effective_timeout": timeout_val,
            "mode": mode,
            "reason": "registered_hub",
        }

    if has_active_wait_need(conn, conversation_id):
        eff = timeout_val if timeout_val > 0 else DEFAULT_EPHEMERAL_WATCHER_TIMEOUT_SECONDS
        return {
            "allowed": True,
            "persistent": False,
            "effective_timeout": eff,
            "mode": mode,
            "reason": "active_waiter",
        }

    return {
        "allowed": False,
        "persistent": False,
        "effective_timeout": 0.0,
        "mode": mode,
        "reason": f"idle_session_in_{mode}_mode",
    }


def should_prompt_auto_arm(
    conn: sqlite3.Connection,
    conversation_id: str,
    cooldown_seconds: float = 45.0,
    invocation_num: int = 0,
) -> bool:
    """Return True if this conversation should receive an auto-arm system instruction."""
    mode = get_setting(conn, "auto_listen_mode", "fallback")
    if get_active_watchers(conn, conversation_id):
        return False

    row = conn.execute(
        "SELECT title, tags, parent_conversation_id, listen_policy FROM sessions WHERE conversation_id = ?",
        (conversation_id,),
    ).fetchone()
    session_policy = ""
    if row:
        if row["parent_conversation_id"]:
            return False
        title = row["title"] or ""
        if title.startswith("[Bus Helper]") or title.startswith("[session-bus"):
            return False
        try:
            tags = json.loads(row["tags"] or "[]")
        except ValueError:
            tags = []
        if "session-bus-helper" in tags or "session-bus-test" in tags:
            return False
        raw_p = (row["listen_policy"] or "").strip().lower()
        if raw_p in ("always", "sleep"):
            session_policy = raw_p

    if session_policy == "sleep":
        return False

    if session_policy == "always":
        if router_push_ready(conn):
            return False
    else:
        if mode == "off":
            return False
        if mode in ("fallback", "hubs") and router_push_ready(conn):
            # Native Sidecar agentapi send-message wakes any conversation directly without idle watchers.
            return False

        is_hub = is_registered_hub(conn, conversation_id)
        active_waiter = has_active_wait_need(conn, conversation_id)

        if mode == "hubs":
            if not active_waiter and not is_hub:
                return False
        elif mode == "fallback":
            # When native agentapi push is unavailable, avoid arming persistent watchers on ANY
            # idle conversation (including maintenance hubs), because Antigravity wakes every
            # conversation that had an active background task on server restart / account switch.
            # Auto-arm ONLY ephemeral sessions actively awaiting a cross-project reply or
            # supervised child callback.
            if not active_waiter:
                return False
        else:
            # mode == 'all'
            if invocation_num > 1 and not active_waiter:
                return False

    now_ts = time.time()
    prev = conn.execute(
        "SELECT last_prompted_ts FROM auto_arm_state WHERE conversation_id = ?",
        (conversation_id,),
    ).fetchone()
    if prev and (now_ts - float(prev["last_prompted_ts"])) < cooldown_seconds:
        return False

    def _record_prompt() -> None:
        conn.execute(
            """
            INSERT INTO auto_arm_state (conversation_id, last_prompted_ts) VALUES (?, ?)
            ON CONFLICT(conversation_id) DO UPDATE SET last_prompted_ts = excluded.last_prompted_ts
            """,
            (conversation_id, now_ts),
        )
        conn.commit()

    run_with_db_retry(conn, _record_prompt)
    return True


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except PermissionError:
        return True
    except OSError:
        return False


def register_watcher(
    conn: sqlite3.Connection,
    conversation_id: str,
    pid: int,
    mode: str = "inbox",
    ppid: int = 0,
    replace_mode: bool = False,
) -> None:
    def _op() -> None:
        now = utc_now_iso()
        if replace_mode:
            conn.execute(
                "DELETE FROM watchers WHERE conversation_id = ? AND mode = ? AND pid != ?",
                (conversation_id, mode, pid),
            )
        conn.execute(
            """
            INSERT INTO watchers (conversation_id, pid, mode, ppid, started_at, last_heartbeat_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(conversation_id, pid) DO UPDATE SET
                mode = excluded.mode,
                ppid = CASE WHEN excluded.ppid > 0 THEN excluded.ppid ELSE watchers.ppid END,
                last_heartbeat_at = excluded.last_heartbeat_at
            """,
            (conversation_id, pid, mode, ppid, now, now),
        )
        conn.commit()

    run_with_db_retry(conn, _op)


def is_watcher_registered(conn: sqlite3.Connection, conversation_id: str, pid: int) -> bool:
    row = run_with_db_retry(
        conn,
        lambda: conn.execute(
            "SELECT 1 FROM watchers WHERE conversation_id = ? AND pid = ? LIMIT 1",
            (conversation_id, pid),
        ).fetchone(),
    )
    return row is not None


def is_watcher_superseded(
    conn: sqlite3.Connection, conversation_id: str, pid: int, mode: str = "inbox"
) -> bool:
    """Return True only if a different live watcher PID has taken over (conversation_id, mode)."""
    rows = run_with_db_retry(
        conn,
        lambda: conn.execute(
            "SELECT pid, ppid FROM watchers WHERE conversation_id = ? AND mode = ? AND pid != ?",
            (conversation_id, mode, pid),
        ).fetchall(),
    )
    for r in rows:
        other_pid = int(r["pid"])
        other_ppid = int(r["ppid"] or 0)
        parent_ok = (other_ppid == 0) or (other_ppid > 1 and _pid_alive(other_ppid))
        if _pid_alive(other_pid) and parent_ok:
            return True
    return False


def unregister_watcher(conn: sqlite3.Connection, conversation_id: str, pid: int) -> None:
    def _op() -> None:
        conn.execute(
            "DELETE FROM watchers WHERE conversation_id = ? AND pid = ?",
            (conversation_id, pid),
        )
        conn.commit()

    run_with_db_retry(conn, _op)


def get_active_watchers(conn: sqlite3.Connection, conversation_id: str = "") -> list[dict]:
    if conversation_id:
        rows = run_with_db_retry(
            conn,
            lambda: conn.execute(
                "SELECT * FROM watchers WHERE conversation_id = ?", (conversation_id,)
            ).fetchall(),
        )
    else:
        rows = run_with_db_retry(
            conn,
            lambda: conn.execute("SELECT * FROM watchers ORDER BY last_heartbeat_at DESC").fetchall(),
        )
    now_dt = datetime.now(timezone.utc)
    active = []
    stale = []
    for row in rows:
        d = dict(row)
        fresh = False
        try:
            dt = datetime.strptime(d["last_heartbeat_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            fresh = (now_dt - dt).total_seconds() <= 35.0
        except ValueError:
            pass
        pid = int(d["pid"])
        ppid = int(d.get("ppid") or 0)
        parent_ok = (ppid == 0) or (ppid > 1 and _pid_alive(ppid))
        # When both pid and ppid (>1) are tracked live OS processes, trust OS liveness over wall-clock
        # heartbeat age so macOS lid-sleep / wake cycles (>35s wall jump) never evict healthy watchers
        # and trigger false wakeups across all pinned conversations.
        liveness_ok = _pid_alive(pid) and parent_ok and (ppid > 1 or fresh)
        if liveness_ok:
            active.append(d)
        else:
            stale.append((d["conversation_id"], pid))
    if stale:
        def _cleanup() -> None:
            conn.executemany("DELETE FROM watchers WHERE conversation_id = ? AND pid = ?", stale)
            conn.commit()

        try:
            run_with_db_retry(conn, _cleanup, max_attempts=4)
        except sqlite3.OperationalError:
            pass
    return active


def detect_secret(text: str) -> str | None:
    if not text:
        return None
    for label, pattern in SECRET_PATTERNS:
        if pattern.search(text):
            return label
    return None


MODEL_ALIASES: dict[str, str] = {
    "opus": "claude-opus-5-6-high",
    "opus-5.6": "claude-opus-5-6-high",
    "opus-5-6": "claude-opus-5-6-high",
    "claude-opus-5.6": "claude-opus-5-6-high",
    "claude-opus-5-6": "claude-opus-5-6-high",
    "opus-5.6-xhigh": "claude-opus-5-6-xhigh",
    "opus-5-6-xhigh": "claude-opus-5-6-xhigh",
    "claude-opus-5.6-xhigh": "claude-opus-5-6-xhigh",
    "opus-5.6-high": "claude-opus-5-6-high",
    "claude-opus-5.6-high": "claude-opus-5-6-high",
    "opus-5.6-medium": "claude-opus-5-6-medium",
    "opus-5-6-medium": "claude-opus-5-6-medium",
    "claude-opus-5.6-medium": "claude-opus-5-6-medium",
    "opus-5.6-low": "claude-opus-5-6-low",
    "opus-5-6-low": "claude-opus-5-6-low",
    "claude-opus-5.6-low": "claude-opus-5-6-low",
    "opus-5.5": "claude-opus-5-5-high",
    "opus-5-5": "claude-opus-5-5-high",
    "claude-opus-5.5": "claude-opus-5-5-high",
    "claude-opus-5-5": "claude-opus-5-5-high",
    "opus-5.5-high": "claude-opus-5-5-high",
    "claude-opus-5.5-high": "claude-opus-5-5-high",
    "opus-5.5-medium": "claude-opus-5-5-medium",
    "opus-5-5-medium": "claude-opus-5-5-medium",
    "claude-opus-5.5-medium": "claude-opus-5-5-medium",
    "opus-5.5-low": "claude-opus-5-5-low",
    "opus-5-5-low": "claude-opus-5-5-low",
    "claude-opus-5.5-low": "claude-opus-5-5-low",
    "sonnet": "claude-sonnet-5-5-high",
    "sonnet-5.5": "claude-sonnet-5-5-high",
    "sonnet-5-5": "claude-sonnet-5-5-high",
    "claude-sonnet-5.5": "claude-sonnet-5-5-high",
    "claude-sonnet-5-5": "claude-sonnet-5-5-high",
    "sonnet-5.5-high": "claude-sonnet-5-5-high",
    "claude-sonnet-5.5-high": "claude-sonnet-5-5-high",
    "sonnet-5.5-medium": "claude-sonnet-5-5-medium",
    "claude-sonnet-5.5-medium": "claude-sonnet-5-5-medium",
    "sonnet-5.5-low": "claude-sonnet-5-5-low",
    "claude-sonnet-5.5-low": "claude-sonnet-5-5-low",
}


def resolve_model_alias(model: str | None, default: str = "flash") -> str:
    raw = (model or "").strip()
    if not raw:
        return default
    return MODEL_ALIASES.get(raw.lower(), raw)


def ls_api_available() -> bool:
    return bool(os.environ.get("ANTIGRAVITY_LS_ADDRESS") and os.environ.get("ANTIGRAVITY_CSRF_TOKEN"))


QUOTA_OR_CAPACITY_RE = re.compile(
    r"(quota|resource_exhausted|rate[\s_-]?limit|too many requests|\b429\b|capacity|exhausted|"
    r"overloaded|usage[\s_-]?limit|weekly[\s_-]?limit|daily[\s_-]?limit|hit your limit|"
    r"reached your limit|limit reached|limit exceeded|try again later|credit|no capacity|"
    r"model.*unavailable|unavailable)",
    re.IGNORECASE,
)


def is_quota_or_capacity_error(text: str, http_status: int = 0) -> bool:
    if http_status in (429, 503, 529):
        return True
    return bool(text and QUOTA_OR_CAPACITY_RE.search(text))


def call_conversation_service_detailed(
    method: str, body: dict, timeout: float = 4.0
) -> tuple[dict | None, dict | None]:
    """Call product.v1.ConversationService and return (response, error_detail).

    When the local service explicitly responds with an HTTP error (e.g. 429 quota
    exhausted or 400 invalid_argument), `error_detail["transport_error"]` is False
    so callers surface the error immediately instead of silently queuing retries.
    """
    address = os.environ.get("ANTIGRAVITY_LS_ADDRESS")
    csrf = os.environ.get("ANTIGRAVITY_CSRF_TOKEN")
    if not address or not csrf:
        return None, {
            "transport_error": True,
            "http_status": 0,
            "code": "ls_env_unavailable",
            "message": "ANTIGRAVITY_LS_ADDRESS / ANTIGRAVITY_CSRF_TOKEN not set in process env",
            "quota_exhausted": False,
        }
    url = f"http://{address}/product.v1.ConversationService/{method}"
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": csrf,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return (json.loads(raw) if raw.strip() else {}), None
    except urllib.error.HTTPError as exc:
        raw_err = ""
        try:
            raw_err = exc.read().decode("utf-8", errors="replace")
        except Exception:
            pass
        code = ""
        msg = raw_err.strip()
        try:
            parsed = json.loads(raw_err)
            if isinstance(parsed, dict):
                code = str(parsed.get("code") or "")
                msg = str(parsed.get("message") or msg)
        except ValueError:
            pass
        if not msg:
            msg = f"HTTP {exc.code} {exc.reason}"
        return None, {
            "transport_error": False,
            "http_status": int(exc.code or 0),
            "code": code or f"http_{exc.code}",
            "message": msg[:600],
            "quota_exhausted": is_quota_or_capacity_error(f"{code} {msg}", int(exc.code or 0)),
        }
    except (urllib.error.URLError, TimeoutError, ValueError, OSError) as exc:
        return None, {
            "transport_error": True,
            "http_status": 0,
            "code": type(exc).__name__,
            "message": str(exc)[:400],
            "quota_exhausted": False,
        }


def call_conversation_service(method: str, body: dict, timeout: float = 4.0) -> dict | None:
    resp, _ = call_conversation_service_detailed(method, body, timeout=timeout)
    return resp


def sync_live_conversations(conn: sqlite3.Connection, include_archived: bool = False, max_pages: int = 3) -> int:
    """Sync non-secret conversation metadata from ConversationService if available in env."""
    if not ls_api_available():
        return 0
    synced = 0
    page_token = ""
    now = utc_now_iso()
    for _ in range(max_pages):
        req_body: dict = {"pageSize": 100, "includeArchived": include_archived}
        if page_token:
            req_body["pageToken"] = page_token
        resp = call_conversation_service("ListConversations", req_body, timeout=3.0)
        if not resp or "conversations" not in resp:
            break
        batch = []
        for conv in resp.get("conversations", []):
            cid = conv.get("id")
            if not cid:
                continue
            meta = conv.get("metadata") or {}
            ann = conv.get("annotations") or {}
            state = conv.get("state") or {}
            title = (ann.get("title") or state.get("summary") or "").strip()
            tags = list(dict.fromkeys((meta.get("tags") or []) + (ann.get("tags") or [])))
            project_id = meta.get("projectId") or ""
            parent_cid = meta.get("parentConversationId") or ""
            run_state = state.get("runState") or ""
            summary = (state.get("summary") or "")[:300]
            updated_at = state.get("updateTime") or meta.get("createTime") or now
            transcript_guess = str(BRAIN_DIR / cid / ".system_generated" / "logs" / "transcript.jsonl")
            batch.append(
                (cid, title, project_id, parent_cid, transcript_guess, run_state, summary, json.dumps(tags, ensure_ascii=False), updated_at, now)
            )
        if batch:
            def _write_batch(rows=batch) -> None:
                conn.executemany(
                    """
                    INSERT INTO sessions (
                        conversation_id, title, project_id, parent_conversation_id, transcript_path,
                        run_state, summary, tags, source, updated_at, last_seen_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'conversation_service', ?, ?)
                    ON CONFLICT(conversation_id) DO UPDATE SET
                        title = CASE WHEN excluded.title != '' THEN excluded.title ELSE sessions.title END,
                        project_id = CASE WHEN excluded.project_id != '' THEN excluded.project_id ELSE sessions.project_id END,
                        parent_conversation_id = CASE WHEN excluded.parent_conversation_id != '' THEN excluded.parent_conversation_id ELSE sessions.parent_conversation_id END,
                        transcript_path = CASE WHEN sessions.transcript_path = '' THEN excluded.transcript_path ELSE sessions.transcript_path END,
                        run_state = excluded.run_state,
                        summary = CASE WHEN excluded.summary != '' THEN excluded.summary ELSE sessions.summary END,
                        tags = excluded.tags,
                        updated_at = excluded.updated_at,
                        last_seen_at = excluded.last_seen_at
                    """,
                    rows,
                )
                conn.commit()

            run_with_db_retry(conn, _write_batch)
            synced += len(batch)
        page_token = resp.get("nextPageToken") or ""
        if not page_token:
            break
    return synced


def upsert_hook_session(
    conn: sqlite3.Connection,
    conversation_id: str,
    workspace_paths: list[str] | None = None,
    cwd: str = "",
    transcript_path: str = "",
    project_id: str = "",
    last_user_input: str = "",
) -> None:
    if not conversation_id:
        return
    now = utc_now_iso()
    ws_json = json.dumps(workspace_paths or [], ensure_ascii=False)
    summary_hint = (last_user_input or "").strip().replace("\n", " ")[:200]
    def _op() -> None:
        conn.execute(
            """
            INSERT INTO sessions (
                conversation_id, project_id, workspace_paths, cwd,
                transcript_path, summary, source, updated_at, last_seen_at
            )
            VALUES (?, ?, ?, ?, ?, ?, 'hook', ?, ?)
            ON CONFLICT(conversation_id) DO UPDATE SET
                project_id = CASE WHEN excluded.project_id != '' THEN excluded.project_id ELSE sessions.project_id END,
                workspace_paths = CASE WHEN excluded.workspace_paths != '[]' THEN excluded.workspace_paths ELSE sessions.workspace_paths END,
                cwd = CASE WHEN excluded.cwd != '' THEN excluded.cwd ELSE sessions.cwd END,
                transcript_path = CASE WHEN excluded.transcript_path != '' THEN excluded.transcript_path ELSE sessions.transcript_path END,
                summary = CASE WHEN sessions.summary = '' AND excluded.summary != '' THEN excluded.summary ELSE sessions.summary END,
                last_seen_at = excluded.last_seen_at
            """,
            (conversation_id, project_id, ws_json, cwd, transcript_path, summary_hint, now, now),
        )
        conn.commit()

    run_with_db_retry(conn, _op)


def _load_native_history_map() -> dict[str, dict]:
    if NATIVE_HISTORY_PATH is None or not NATIVE_HISTORY_PATH.exists():
        return {}
    try:
        raw = json.loads(NATIVE_HISTORY_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    items = raw if isinstance(raw, list) else raw.get("conversations", raw.get("sessions", []))
    mapping: dict[str, dict] = {}
    if isinstance(items, dict):
        items = list(items.values())
    if not isinstance(items, list):
        return {}
    for entry in items:
        if not isinstance(entry, dict):
            continue
        cid = entry.get("nativeConversationId") or entry.get("conversationId") or entry.get("id")
        if cid:
            mapping[cid] = entry
    return mapping


def _extract_transcript_first_user(path: Path) -> str:
    try:
        with path.open("r", encoding="utf-8-sig", errors="replace") as f:
            for _ in range(15):
                line = f.readline()
                if not line:
                    break
                try:
                    step = json.loads(line)
                except ValueError:
                    continue
                if step.get("source") == "USER_EXPLICIT" or step.get("type") == "USER_INPUT":
                    content = step.get("content", "")
                    if isinstance(content, str):
                        m = re.search(r"<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>", content, re.S)
                        snippet = m.group(1) if m else content
                        return snippet.strip().replace("\n", " ")[:180]
    except OSError:
        pass
    return ""


def get_aliases_map(conn: sqlite3.Connection) -> tuple[dict[str, dict], dict[str, list[str]]]:
    by_alias: dict[str, dict] = {}
    by_cid: dict[str, list[str]] = {}
    for row in conn.execute("SELECT alias, conversation_id, description, updated_at FROM aliases ORDER BY alias"):
        d = dict(row)
        by_alias[d["alias"].lower()] = d
        by_cid.setdefault(d["conversation_id"], []).append(d["alias"])
    return by_alias, by_cid


def list_all_sessions(
    conn: sqlite3.Connection,
    query: str = "",
    project_id: str = "",
    include_archived: bool = False,
    limit: int = 30,
) -> list[dict]:
    sync_live_conversations(conn, include_archived=include_archived)
    _, aliases_by_cid = get_aliases_map(conn)
    native_map = _load_native_history_map()

    merged: dict[str, dict] = {}
    for row in conn.execute("SELECT * FROM sessions ORDER BY COALESCE(NULLIF(updated_at,''), last_seen_at) DESC"):
        cid = row["conversation_id"]
        try:
            ws = json.loads(row["workspace_paths"] or "[]")
        except ValueError:
            ws = []
        try:
            tags = json.loads(row["tags"] or "[]")
        except ValueError:
            tags = []
        merged[cid] = {
            "conversation_id": cid,
            "title": row["title"] or "",
            "aliases": aliases_by_cid.get(cid, []),
            "project_id": row["project_id"] or "",
            "workspace_paths": ws,
            "cwd": row["cwd"] or "",
            "run_state": row["run_state"] or "",
            "summary": row["summary"] or "",
            "tags": tags,
            "updated_at": row["updated_at"] or row["last_seen_at"] or "",
            "source": row["source"] or "db",
        }

    # Supplement with local brain transcripts not yet in DB (bounded to recent 80).
    if BRAIN_DIR.exists():
        candidates = []
        try:
            for child in BRAIN_DIR.iterdir():
                if not child.is_dir() or not UUID_RE.match(child.name):
                    continue
                tpath = child / ".system_generated" / "logs" / "transcript.jsonl"
                if tpath.exists():
                    try:
                        mtime = tpath.stat().st_mtime
                    except OSError:
                        continue
                    candidates.append((mtime, child.name, tpath))
        except OSError:
            pass
        candidates.sort(reverse=True)
        for mtime, cid, tpath in candidates[:80]:
            nh = native_map.get(cid, {})
            if cid in merged:
                if not merged[cid]["title"] and nh.get("title"):
                    merged[cid]["title"] = nh["title"]
                if not merged[cid]["cwd"] and nh.get("cwd"):
                    merged[cid]["cwd"] = nh["cwd"]
                continue
            ts = datetime.fromtimestamp(mtime, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            title = nh.get("title") or ""
            summary = _extract_transcript_first_user(tpath)
            merged[cid] = {
                "conversation_id": cid,
                "title": title or summary[:80],
                "aliases": aliases_by_cid.get(cid, []),
                "project_id": "",
                "workspace_paths": [nh["cwd"]] if nh.get("cwd") else [],
                "cwd": nh.get("cwd") or "",
                "run_state": "",
                "summary": summary,
                "tags": [],
                "updated_at": ts,
                "source": "transcript_scan",
            }

    active_watchers = get_active_watchers(conn)
    watching_cids = {w["conversation_id"] for w in active_watchers}
    mode = get_setting(conn, "auto_listen_mode", "fallback")
    policy_rows = {
        r["conversation_id"]: ((r["listen_policy"] or "").strip().lower())
        for r in conn.execute("SELECT conversation_id, listen_policy FROM sessions WHERE listen_policy != ''")
    }

    results = list(merged.values())
    for r in results:
        cid = r["conversation_id"]
        sp = policy_rows.get(cid, "")
        sp = sp if sp in ("always", "sleep") else ""
        r["listening"] = cid in watching_cids
        r["listen_policy"] = sp or "default"
        r["effective_listen_mode"] = resolve_effective_listen_mode(mode, sp, bool(r["aliases"]))
    if project_id:
        results = [r for r in results if r["project_id"] == project_id]
    if query:
        q = query.lower().strip()
        filtered = []
        for r in results:
            haystack = " ".join(
                [
                    r["conversation_id"],
                    r["title"],
                    " ".join(r["aliases"]),
                    r["project_id"],
                    r["cwd"],
                    " ".join(r["workspace_paths"]),
                    r["summary"],
                    " ".join(r["tags"]),
                ]
            ).lower()
            if q in haystack:
                filtered.append(r)
        results = filtered

    results.sort(key=lambda r: (bool(r["aliases"]), r["updated_at"]), reverse=True)
    return results[: max(1, min(limit, 100))]


def resolve_target(conn: sqlite3.Connection, target: str) -> tuple[str, str]:
    """Resolve alias, UUID, or unambiguous title fragment -> (conversation_id, display_title)."""
    raw = (target or "").strip()
    if not raw:
        raise ValueError("target ('to') cannot be empty")
    by_alias, _ = get_aliases_map(conn)
    if raw.lower() in by_alias:
        cid = by_alias[raw.lower()]["conversation_id"]
        row = conn.execute("SELECT title FROM sessions WHERE conversation_id = ?", (cid,)).fetchone()
        return cid, (row["title"] if row and row["title"] else raw)
    if UUID_RE.match(raw):
        row = conn.execute("SELECT title FROM sessions WHERE conversation_id = ?", (raw,)).fetchone()
        return raw, (row["title"] if row and row["title"] else raw)
    matches = list_all_sessions(conn, query=raw, limit=10)
    exact = [m for m in matches if m["title"].lower() == raw.lower()]
    if len(exact) == 1:
        return exact[0]["conversation_id"], exact[0]["title"]
    if len(matches) == 1:
        return matches[0]["conversation_id"], matches[0]["title"] or matches[0]["conversation_id"]
    if not matches:
        raise ValueError(
            f"No conversation found matching {raw!r}. Call list_sessions first or pass a conversation UUID."
        )
    options = [f"{m['title'] or '(untitled)'} ({m['conversation_id']})" for m in matches[:5]]
    raise ValueError(
        f"Ambiguous target {raw!r} matched {len(matches)} conversations: {', '.join(options)}. "
        "Please pass the exact conversation_id or register an alias."
    )


def _read_transcript_steps(conversation_id: str, max_bytes: int = 4 * 1024 * 1024) -> tuple[bool, list[dict]]:
    tpath = BRAIN_DIR / conversation_id / ".system_generated" / "logs" / "transcript.jsonl"
    if not tpath.exists():
        return False, []
    try:
        with tpath.open("rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - max_bytes))
            raw = f.read().decode("utf-8-sig", errors="replace")
    except OSError:
        return False, []
    steps: list[dict] = []
    for line in raw.splitlines():
        if not line.strip():
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if isinstance(obj, dict):
            steps.append(obj)
    return True, steps


def _extract_step_error_text(step: dict) -> str:
    err = step.get("error")
    if isinstance(err, dict):
        err = err.get("message") or json.dumps(err, ensure_ascii=False)
    err_s = str(err or "").strip()
    if err_s:
        return err_s
    for k in ("error_message", "errorMessage"):
        v = str(step.get(k) or "").strip()
        if v:
            return v
    return ""


def read_transcript_tail(conversation_id: str, tail_messages: int = 12, max_chars_each: int = 1500) -> list[dict]:
    """Read recent user, assistant, and error messages from Antigravity transcript.jsonl."""
    exists, steps = _read_transcript_steps(conversation_id)
    if not exists:
        return []
    messages = []
    for step in steps:
        source = str(step.get("source", "") or "")
        stype = str(step.get("type", "") or "")
        status = str(step.get("status", "") or "")
        err_text = _extract_step_error_text(step)
        role = ""
        text = ""
        if stype == "ERROR_MESSAGE" or "ERROR_MESSAGE" in stype:
            role = "error"
            text = err_text or str(step.get("content") or "").strip() or f"[{stype}] status={status}"
        elif status in ("ERROR", "FAILED", "CANCELLED") and (
            stype in ("PLANNER_RESPONSE", "ERROR_MESSAGE") or (err_text and stype != "GENERIC")
        ):
            role = "error"
            prefix = f"[{stype} {status}]"
            if step.get("model"):
                prefix += f" ({step.get('model')})"
            body_part = err_text or str(step.get("content") or "").strip()
            text = f"{prefix} {body_part}".strip()
        elif source == "USER_EXPLICIT" or stype in ("USER_INPUT", "user"):
            role = "user"
            content = step.get("content", "")
            if isinstance(content, str):
                m = re.search(r"<USER_REQUEST>\s*(.*?)\s*</USER_REQUEST>", content, re.S)
                text = m.group(1).strip() if m else content.strip()
        elif source == "MODEL" and stype in ("PLANNER_RESPONSE", "GENERIC"):
            if step.get("tool_calls") or step.get("toolCalls"):
                continue
            content = step.get("content", "")
            if isinstance(content, str) and content.strip():
                if stype == "GENERIC" and content.startswith("Created At:"):
                    continue
                role = "assistant"
                text = content.strip()
        elif stype == "assistant":
            blocks = step.get("message", {}).get("content", [])
            parts = [b.get("text", "") for b in blocks if isinstance(b, dict) and b.get("type") == "text"]
            joined = "\n".join(p for p in parts if p).strip()
            if joined:
                role = "assistant"
                text = joined
        if role and text:
            if len(text) > max_chars_each:
                text = text[:max_chars_each] + "\n...[truncated]"
            entry = {
                "step_index": step.get("step_index"),
                "role": role,
                "created_at": step.get("created_at", ""),
                "text": text,
            }
            if role == "error":
                entry["type"] = stype
                entry["status"] = status
                if step.get("model"):
                    entry["model"] = str(step.get("model"))
            messages.append(entry)
    return messages[-max(1, min(tail_messages, 50)) :]


def _is_clean_assistant_final_step(step: dict) -> bool:
    """Return True only when a transcript step is a completed, text-only assistant reply."""
    source = str(step.get("source", "") or "")
    stype = str(step.get("type", "") or "")
    status = str(step.get("status", "") or "")
    if status in ("ERROR", "FAILED", "CANCELLED", "INVALID", "RUNNING", "PENDING"):
        return False
    if _extract_step_error_text(step):
        return False
    if source == "MODEL" and stype == "PLANNER_RESPONSE":
        if step.get("tool_calls") or step.get("toolCalls"):
            return False
        content = step.get("content", "")
        return isinstance(content, str) and bool(content.strip())
    if stype == "assistant":
        blocks = step.get("message", {}).get("content", [])
        if any(isinstance(b, dict) and b.get("type") == "tool_use" for b in blocks):
            return False
        parts = [b.get("text", "") for b in blocks if isinstance(b, dict) and b.get("type") == "text"]
        return any(isinstance(p, str) and p.strip() for p in parts)
    return False


def compute_incomplete_stop(health: dict, run_state: str) -> bool:
    """Return True when a conversation is idle/stopped without ending on a clean text-only assistant reply."""
    is_idle_or_stopped = bool(run_state) and run_state != "RUN_STATE_RUNNING"
    if not is_idle_or_stopped:
        return False
    if not health.get("exists") or int(health.get("step_count_tail") or 0) == 0:
        return True
    if health.get("trailing_error") or health.get("quota_exhausted"):
        return True
    return not bool(health.get("last_meaningful_clean_assistant"))


def compute_stalled_running(
    health: dict,
    run_state: str,
    *,
    threshold_seconds: float = DEFAULT_STALLED_RUNNING_SECONDS,
    now_dt: datetime | None = None,
    created_at: str = "",
) -> tuple[bool, float | None]:
    """Detect pseudo-RUN_STATE_RUNNING hangs (e.g. Claude 5h limit with no ERROR_MESSAGE).

    Returns (is_stalled, frozen_seconds). Fires only when run_state == 'RUN_STATE_RUNNING'
    and the runtime is waiting on the next model turn (last meaningful step is already DONE
    on GENERIC/TOOL_RESULT/USER_INPUT/SYSTEM_MESSAGE, or 0 steps since created_at), so
    genuinely long-running tool calls (status='RUNNING') are never false-flagged.
    """
    if run_state != "RUN_STATE_RUNNING":
        return False, None
    cur_dt = now_dt or datetime.now(timezone.utc)
    valid_dts = [
        dt
        for dt in (
            parse_iso_utc(health.get("last_step_at")),
            parse_iso_utc(health.get("transcript_mtime_at")),
        )
        if dt is not None
    ]
    if not valid_dts:
        created_dt = parse_iso_utc(created_at)
        if created_dt is None:
            return False, None
        ref_dt = created_dt
        waiting_on_model = True
    else:
        ref_dt = max(valid_dts)
        m_type = str(health.get("last_meaningful_type") or health.get("last_step_type") or "")
        m_status = str(health.get("last_meaningful_status") or health.get("last_step_status") or "")
        waiting_on_model = (
            (m_status == "DONE" and m_type in ("GENERIC", "TOOL_RESULT", "USER_INPUT", "SYSTEM_MESSAGE"))
            or m_status in ("ERROR", "FAILED", "CANCELLED", "INVALID")
        )
    age = round(max(0.0, (cur_dt - ref_dt).total_seconds()), 1)
    if not waiting_on_model:
        return False, age
    return (age >= float(threshold_seconds)), age


def _get_transcript_mtime_iso(conversation_id: str) -> str:
    tpath = BRAIN_DIR / conversation_id / ".system_generated" / "logs" / "transcript.jsonl"
    try:
        st = tpath.stat()
        return datetime.fromtimestamp(st.st_mtime, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except OSError:
        return ""


def inspect_transcript_health(conversation_id: str) -> dict:
    """Inspect recent transcript steps for model identity, completion, and quota/API errors."""
    exists, steps = _read_transcript_steps(conversation_id)
    mtime_iso = _get_transcript_mtime_iso(conversation_id) if exists else ""
    if not exists or not steps:
        return {
            "exists": exists,
            "step_count_tail": 0,
            "last_step_type": "",
            "last_step_status": "",
            "last_step_at": "",
            "transcript_mtime_at": mtime_iso,
            "last_meaningful_type": "",
            "last_meaningful_status": "",
            "last_meaningful_has_tool_calls": False,
            "last_meaningful_clean_assistant": False,
            "last_model": "",
            "has_assistant_reply": False,
            "last_assistant_text": "",
            "last_error": "",
            "last_error_at": "",
            "last_error_step_index": None,
            "trailing_error": False,
            "quota_exhausted": False,
        }

    last_model = ""
    has_assistant_reply = False
    last_assistant_text = ""
    last_error = ""
    last_error_at = ""
    last_error_step_index = None
    trailing_error = False
    trailing_quota = False
    last_meaningful_step = None

    for step in steps:
        source = str(step.get("source", "") or "")
        stype = str(step.get("type", "") or "")
        status = str(step.get("status", "") or "")
        if stype != "CHECKPOINT":
            last_meaningful_step = step
        if isinstance(step.get("model"), str) and step["model"].strip():
            last_model = step["model"].strip()
        err_text = _extract_step_error_text(step)
        is_fatal_err = (
            stype == "ERROR_MESSAGE"
            or "ERROR_MESSAGE" in stype
            or (status in ("ERROR", "FAILED", "CANCELLED") and stype in ("PLANNER_RESPONSE", "ERROR_MESSAGE"))
        )
        if is_fatal_err:
            last_error = (err_text or str(step.get("content") or "").strip() or f"{stype} {status}")[:600]
            last_error_at = str(step.get("created_at", "") or "")
            last_error_step_index = step.get("step_index")
            trailing_error = True
            if is_quota_or_capacity_error(last_error):
                trailing_quota = True
            continue
        if (
            (source == "MODEL" and stype == "PLANNER_RESPONSE" and status not in ("ERROR", "FAILED", "CANCELLED"))
            or stype == "assistant"
        ):
            content = step.get("content", "")
            has_text = isinstance(content, str) and bool(content.strip())
            has_tools = bool(step.get("tool_calls") or step.get("toolCalls"))
            if has_text or has_tools or stype == "assistant":
                has_assistant_reply = True
                trailing_error = False
                trailing_quota = False
                if _is_clean_assistant_final_step(step):
                    if stype == "assistant":
                        blocks = step.get("message", {}).get("content", [])
                        parts = [b.get("text", "") for b in blocks if isinstance(b, dict) and b.get("type") == "text"]
                        last_assistant_text = "\n".join(p for p in parts if p).strip()[:240]
                    elif isinstance(content, str):
                        last_assistant_text = content.strip()[:240]

    last_step = steps[-1]
    meaningful = last_meaningful_step or last_step
    return {
        "exists": True,
        "step_count_tail": len(steps),
        "last_step_type": str(last_step.get("type", "") or ""),
        "last_step_status": str(last_step.get("status", "") or ""),
        "last_step_at": str(last_step.get("created_at", "") or ""),
        "transcript_mtime_at": mtime_iso,
        "last_meaningful_type": str(meaningful.get("type", "") or ""),
        "last_meaningful_status": str(meaningful.get("status", "") or ""),
        "last_meaningful_has_tool_calls": bool(meaningful.get("tool_calls") or meaningful.get("toolCalls")),
        "last_meaningful_clean_assistant": _is_clean_assistant_final_step(meaningful),
        "last_model": last_model,
        "has_assistant_reply": has_assistant_reply,
        "last_assistant_text": last_assistant_text,
        "last_error": last_error,
        "last_error_at": last_error_at,
        "last_error_step_index": last_error_step_index,
        "trailing_error": trailing_error,
        "quota_exhausted": trailing_quota,
    }


def register_supervised_child(
    conn: sqlite3.Connection,
    child_conversation_id: str,
    parent_conversation_id: str,
    model: str = "",
    title: str = "",
    ttl_minutes: int = DEFAULT_SUPERVISE_TTL_MINUTES,
    created_at: str = "",
) -> dict:
    """Register a child->parent supervision record for fast Router stop/error callbacks."""
    child_cid = (child_conversation_id or "").strip()
    if not UUID_RE.match(child_cid):
        raise ValueError(f"child_conversation_id must be a valid UUID, got: {child_cid!r}")
    parent_cid, _ = resolve_target(conn, parent_conversation_id)
    if parent_cid == child_cid:
        raise ValueError("parent_conversation_id cannot equal child_conversation_id.")
    ttl = max(5, min(int(ttl_minutes or DEFAULT_SUPERVISE_TTL_MINUTES), 360))
    now_dt = datetime.now(timezone.utc)
    now = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    created = created_at or now
    expires = (now_dt + timedelta(minutes=ttl)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _op() -> None:
        conn.execute(
            """
            INSERT INTO supervised_children (
                child_conversation_id, parent_conversation_id, model, title,
                created_at, expires_at, idle_since, notified, resolution, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, '', 0, '', ?)
            ON CONFLICT(child_conversation_id) DO UPDATE SET
                parent_conversation_id = excluded.parent_conversation_id,
                model = excluded.model,
                title = excluded.title,
                created_at = excluded.created_at,
                expires_at = excluded.expires_at,
                idle_since = '',
                notified = 0,
                resolution = '',
                updated_at = excluded.updated_at
            """,
            (child_cid, parent_cid, (model or "").strip(), (title or "").strip()[:200], created, expires, now),
        )
        conn.commit()

    run_with_db_retry(conn, _op)
    row = conn.execute(
        "SELECT * FROM supervised_children WHERE child_conversation_id = ?",
        (child_cid,),
    ).fetchone()
    return dict(row) if row else {
        "child_conversation_id": child_cid,
        "parent_conversation_id": parent_cid,
        "created_at": created,
        "expires_at": expires,
        "notified": 0,
    }


def cleanup_expired_supervised_children(conn: sqlite3.Connection, now_iso: str = "") -> int:
    cutoff = now_iso or utc_now_iso()

    def _op() -> int:
        cur = conn.execute("DELETE FROM supervised_children WHERE expires_at <= ?", (cutoff,))
        conn.commit()
        return int(cur.rowcount or 0)

    return int(run_with_db_retry(conn, _op))


def list_active_supervised_children(conn: sqlite3.Connection, now_iso: str = "") -> list[dict]:
    cutoff = now_iso or utc_now_iso()
    rows = run_with_db_retry(
        conn,
        lambda: conn.execute(
            """
            SELECT * FROM supervised_children
            WHERE notified = 0 AND expires_at > ?
            ORDER BY created_at ASC
            """,
            (cutoff,),
        ).fetchall(),
    )
    return [dict(r) for r in rows]


def has_child_messaged_parent(
    conn: sqlite3.Connection,
    child_conversation_id: str,
    parent_conversation_id: str,
    since_iso: str = "",
) -> bool:
    row = run_with_db_retry(
        conn,
        lambda: conn.execute(
            """
            SELECT 1 FROM messages
            WHERE from_conversation_id = ?
              AND to_conversation_id = ?
              AND created_at >= ?
              AND COALESCE(idempotency_key, '') NOT LIKE 'child-stop:%'
            LIMIT 1
            """,
            (child_conversation_id, parent_conversation_id, since_iso or ""),
        ).fetchone(),
    )
    return row is not None


def update_supervised_child(
    conn: sqlite3.Connection,
    child_conversation_id: str,
    *,
    idle_since: str | None = None,
    notified: int | None = None,
    resolution: str | None = None,
) -> None:
    sets: list[str] = []
    params: list = []
    if idle_since is not None:
        sets.append("idle_since = ?")
        params.append(idle_since)
    if notified is not None:
        sets.append("notified = ?")
        params.append(int(notified))
    if resolution is not None:
        sets.append("resolution = ?")
        params.append(resolution[:120])
    if not sets:
        return
    sets.append("updated_at = ?")
    params.append(utc_now_iso())
    params.append(child_conversation_id)
    sql = f"UPDATE supervised_children SET {', '.join(sets)} WHERE child_conversation_id = ?"

    def _op() -> None:
        conn.execute(sql, params)
        conn.commit()

    run_with_db_retry(conn, _op)


SYSTEM_ROUTER_SENDER_ID = "session-bus-router"
DEFAULT_BATCH_TIMEOUT_MINUTES = 30
BATCH_TERMINAL_STATUSES = {"acked", "replied", "completed_no_ack", "failed", "timed_out"}


def format_cross_session_prompt(msg: dict) -> str:
    """Format a pushed cross-session message safely (never starts with '-')."""
    from_cid = msg["from_conversation_id"]
    sender_label = msg["from_title"] or ("Session Bus Router" if from_cid == SYSTEM_ROUTER_SENDER_ID else from_cid)
    expect_reply = bool(msg["expect_reply"])
    hop = int(msg["hop_count"])
    max_hops = int(msg["max_hops"])
    batch_id = str(msg.get("batch_id") or "").strip()
    lines = [
        f"[SESSION-BUS MESSAGE | msg_id={msg['msg_id']} | thread_id={msg['thread_id']}]",
        f"From: {sender_label} (conversation_id: {from_cid})",
    ]
    if msg.get("in_reply_to"):
        lines.append(f"In-Reply-To: {msg['in_reply_to']}")
    if batch_id:
        lines.append(f"Batch: {batch_id} (Receipt-Aggregation: ON — Router consolidates all receipts into 1 report for sender)")
    if msg.get("subject"):
        lines.append(f"Subject: {msg['subject']}")
    lines.append(
        f"Expect-Reply: {'YES' if expect_reply else 'NO'} | Hop: {hop}/{max_hops} | Sent-At: {msg['created_at']}"
    )
    lines.append("")
    lines.append(msg["body"])
    lines.append("")
    lines.append("--- Session-Bus Handling Instructions ---")
    if from_cid == SYSTEM_ROUTER_SENDER_ID:
        lines.append(
            f"1. Mark handled via `ack_message(msg_id={msg['msg_id']!r})` and present this consolidated report to the user."
        )
        lines.append("2. Do NOT call `reply_message` to `session-bus-router`.")
    elif batch_id:
        lines.append(
            f"1. Carry out the requested work locally. Once done (or if blocked), record your receipt via "
            f"`ack_message(msg_id={msg['msg_id']!r}, note='<1-line concise summary of what you adjusted or why blocked>')`. "
            "The Router will silently collect all receipts and wake the sender ONCE with a consolidated summary."
        )
        lines.append(
            f"2. Do NOT send a courtesy/completion-only `reply_message` (use `ack_message(..., note=...)` instead). "
            f"ONLY call `reply_message(in_reply_to={msg['msg_id']!r}, from_conversation_id='<YOUR_CONVERSATION_ID>', "
            f"message='<your blocking question>', expect_reply=True)` if you have a genuine blocking question or ambiguity "
            "that needs the sender's immediate answer before proceeding."
        )
    elif expect_reply and hop < max_hops:
        lines.append(
            f"1. Mark handled via `ack_message(msg_id={msg['msg_id']!r}, note='<optional 1-line summary>')`."
        )
        lines.append(
            f"2. Reply back to the sender using `reply_message(in_reply_to={msg['msg_id']!r}, "
            f"from_conversation_id='<YOUR_CONVERSATION_ID>', message='<your concise answer>', expect_reply=False)`."
        )
    else:
        lines.append(
            f"1. Carry out the request locally and mark handled via `ack_message(msg_id={msg['msg_id']!r}, note='<optional 1-line outcome>')`."
        )
        if hop < max_hops:
            lines.append(
                f"2. Do NOT send an empty courtesy/acknowledgment-only reply (e.g. 'received/OK'). "
                f"However, if you have a genuine blocking question, ambiguity, or substantive finding the sender needs, "
                f"you MAY call `reply_message(in_reply_to={msg['msg_id']!r}, from_conversation_id='<YOUR_CONVERSATION_ID>', "
                f"message='<your question or update>', expect_reply=True)`."
            )
        else:
            lines.append(
                "2. Hop limit reached — handle locally and do NOT send an automatic reply back."
            )
    lines.append("3. Never send API keys, passwords, or secrets over session-bus.")
    return "\n".join(lines)


def get_router_health(conn: sqlite3.Connection) -> dict:
    row = run_with_db_retry(
        conn,
        lambda: conn.execute("SELECT * FROM router_status WHERE id = 1").fetchone(),
    )
    if not row:
        return {
            "alive": False,
            "reason": "Sidecar router has never started yet. Enable 'Session Bus Router' in Antigravity.",
        }
    info = dict(row)
    alive = False
    age_seconds = None
    if info.get("last_heartbeat_at"):
        try:
            dt = datetime.strptime(info["last_heartbeat_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            age_seconds = round((datetime.now(timezone.utc) - dt).total_seconds(), 1)
            alive = age_seconds <= 20.0
        except ValueError:
            pass
    info["alive"] = alive
    info["heartbeat_age_seconds"] = age_seconds
    return info


def enqueue_message(
    conn: sqlite3.Connection,
    from_conversation_id: str,
    to: str,
    message: str,
    subject: str = "",
    expect_reply: bool = False,
    max_hops: int = 2,
    priority: str = "normal",
    delivery_mode: str = "auto",
    idempotency_key: str = "",
    in_reply_to: str = "",
    thread_id: str = "",
    hop_count: int = 0,
    batch_id: str = "",
) -> dict:
    if not from_conversation_id or not from_conversation_id.strip():
        raise ValueError("from_conversation_id is required (pass your own Conversation ID).")
    if not message or not message.strip():
        raise ValueError("message body cannot be empty.")
    secret_hit = detect_secret(message) or detect_secret(subject)
    if secret_hit:
        raise ValueError(
            f"Blocked: message appears to contain sensitive credential ({secret_hit}). "
            "Never send API keys, tokens, or passwords through session-bus."
        )

    delivery_mode = delivery_mode if delivery_mode in {"auto", "push", "inbox"} else "auto"
    priority = priority if priority in {"low", "normal", "high"} else "normal"
    max_hops = max(0, min(int(max_hops), 4))
    if hop_count > max_hops:
        raise ValueError(
            f"Loop guard: hop_count ({hop_count}) exceeds max_hops ({max_hops}). "
            "Stop replying automatically to prevent an infinite ping-pong loop."
        )

    to_cid, to_title = resolve_target(conn, to)
    if to_cid == from_conversation_id:
        raise ValueError("Cannot send a cross-session message to the same conversation.")

    # Idempotency check
    if idempotency_key:
        existing = conn.execute(
            "SELECT * FROM messages WHERE idempotency_key = ? LIMIT 1",
            (idempotency_key,),
        ).fetchone()
        if existing:
            return {"deduplicated": True, **dict(existing)}

    # Simple 10-second duplicate suppression
    recent = conn.execute(
        """
        SELECT * FROM messages
        WHERE from_conversation_id = ? AND to_conversation_id = ? AND body = ?
        ORDER BY created_at DESC LIMIT 1
        """,
        (from_conversation_id, to_cid, message),
    ).fetchone()
    if recent:
        try:
            dt = datetime.strptime(recent["created_at"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            if (datetime.now(timezone.utc) - dt).total_seconds() <= 10.0:
                return {"deduplicated": True, **dict(recent)}
        except ValueError:
            pass

    # Rate limit: max 12 messages per 60s between the same pair
    cutoff = datetime.fromtimestamp(time.time() - 60, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    count_row = conn.execute(
        """
        SELECT COUNT(*) AS cnt FROM messages
        WHERE from_conversation_id = ? AND to_conversation_id = ? AND created_at >= ?
        """,
        (from_conversation_id, to_cid, cutoff),
    ).fetchone()
    if count_row and count_row["cnt"] >= 12:
        raise ValueError("Rate limit exceeded: >12 messages/min between the same conversation pair.")

    if from_conversation_id == SYSTEM_ROUTER_SENDER_ID:
        from_title = "Session Bus Router"
    else:
        from_row = conn.execute(
            "SELECT title FROM sessions WHERE conversation_id = ?", (from_conversation_id,)
        ).fetchone()
        from_title = from_row["title"] if from_row and from_row["title"] else ""

    now = utc_now_iso()
    msg_id = "msg_" + uuid.uuid4().hex[:12]
    tid = thread_id or ("thr_" + uuid.uuid4().hex[:10])
    push_ready = router_push_ready(conn)
    target_listening = bool(get_active_watchers(conn, to_cid))
    if delivery_mode == "inbox":
        initial_status = "inbox_only"
    elif delivery_mode == "push" or push_ready:
        initial_status = "queued"
    elif target_listening:
        initial_status = "queued_watcher"
    else:
        initial_status = "queued"

    def _insert_msg() -> None:
        conn.execute(
            """
            INSERT INTO messages (
                msg_id, thread_id, in_reply_to, from_conversation_id, from_title,
                to_conversation_id, to_title, subject, body, expect_reply,
                hop_count, max_hops, priority, delivery_mode, idempotency_key,
                batch_id, status, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                msg_id,
                tid,
                in_reply_to,
                from_conversation_id,
                from_title,
                to_cid,
                to_title,
                subject,
                message,
                1 if expect_reply else 0,
                hop_count,
                max_hops,
                priority,
                delivery_mode,
                idempotency_key,
                batch_id,
                initial_status,
                now,
                now,
            ),
        )
        conn.commit()

    run_with_db_retry(conn, _insert_msg)
    row = conn.execute("SELECT * FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
    result = dict(row)
    result["target_listening"] = bool(target_listening)
    result["push_ready"] = bool(push_ready)
    result["router_health"] = get_router_health(conn)
    if delivery_mode in ("auto", "push") and not target_listening and not push_ready:
        router_err = str((result["router_health"] or {}).get("last_error") or "").strip()
        reason = f" ({router_err})" if router_err else ""
        target_label = result.get("to_title") or to_cid[:8]
        result["target_link"] = f"[{target_label}](conversation://{to_cid})"
        result["delivery_warning"] = (
            f"Target conversation '{target_label}' has no active watcher (currently asleep) and native agentapi push is "
            f"currently unavailable{reason}. Message is safely queued for the real target conversation and will be "
            "delivered automatically once agentapi recovers or via PreInvocation hook on the target's next turn. "
            f"If an immediate reply from the real conversation is needed, share [{target_label}](conversation://{to_cid}) "
            "with the user to wake it once (never spawn a fake [Bus Helper] conversation)."
        )
    return result


def ack_message_record(conn: sqlite3.Connection, msg_id: str, note: str = "") -> dict:
    clean_note = str(note or "").strip()[:500]
    if clean_note:
        secret_hit = detect_secret(clean_note)
        if secret_hit:
            raise ValueError(
                f"Blocked: ack note appears to contain sensitive credential ({secret_hit}). "
                "Never send API keys, tokens, or passwords through session-bus."
            )
    now = utc_now_iso()

    def _op() -> tuple[int, str]:
        row = conn.execute("SELECT msg_id, batch_id FROM messages WHERE msg_id = ?", (msg_id,)).fetchone()
        if not row:
            return 0, ""
        conn.execute(
            "UPDATE messages SET read_at = ?, ack_note = ?, updated_at = ? WHERE msg_id = ?",
            (now, clean_note, now, msg_id),
        )
        bid = str(row["batch_id"] or "").strip()
        if bid:
            conn.execute(
                """
                UPDATE batch_items
                SET item_status = 'acked',
                    receipt_note = CASE WHEN ? != '' THEN ? ELSE COALESCE(NULLIF(receipt_note, ''), 'Acknowledged') END,
                    updated_at = ?
                WHERE batch_id = ? AND msg_id = ?
                """,
                (clean_note, clean_note, now, bid, msg_id),
            )
        conn.commit()
        return 1, bid

    updated, batch_id = run_with_db_retry(conn, _op)
    if updated == 0:
        raise ValueError(f"Unknown msg_id: {msg_id!r}")
    out = {"msg_id": msg_id, "read_at": now}
    if clean_note:
        out["note"] = clean_note
    if batch_id:
        out["batch_id"] = batch_id
    return out


def record_batch_reply_receipt(
    conn: sqlite3.Connection, orig_msg: dict, reply_body: str, expect_reply: bool
) -> bool:
    """Record a reply against an active batch item.

    Returns True if this reply is a completion receipt (`expect_reply=False`) for
    an active `notify_on_complete=1` batch and should be aggregated into the
    single batch summary rather than waking the sender immediately.
    Blocking clarifying questions (`expect_reply=True`) always return False so
    they wake the sender right away.
    """
    batch_id = str(orig_msg.get("batch_id") or "").strip()
    if not batch_id:
        return False
    batch = conn.execute("SELECT * FROM batches WHERE batch_id = ?", (batch_id,)).fetchone()
    if not batch:
        return False
    snippet = " ".join(str(reply_body or "").strip().split())[:300]
    now = utc_now_iso()
    if not expect_reply:
        def _op() -> None:
            conn.execute(
                """
                UPDATE batch_items
                SET item_status = 'replied',
                    receipt_note = ?,
                    updated_at = ?
                WHERE batch_id = ? AND msg_id = ?
                """,
                (snippet or "Replied", now, batch_id, orig_msg["msg_id"]),
            )
            conn.commit()

        run_with_db_retry(conn, _op)
        return batch["status"] == "active" and bool(batch["notify_on_complete"])
    # Blocking clarifying question (`expect_reply=True`): keep item open (`needs_clarification`)
    # and reset seen_running/idle_since so Router won't prematurely close it while waiting on sender.
    if batch["status"] == "active":
        q_note = f"Question: {snippet}" if snippet else "Asked a clarifying question"

        def _op_q() -> None:
            conn.execute(
                """
                UPDATE batch_items
                SET item_status = 'needs_clarification',
                    receipt_note = ?,
                    seen_running = 0,
                    idle_since = '',
                    updated_at = ?
                WHERE batch_id = ? AND msg_id = ?
                """,
                (q_note[:500], now, batch_id, orig_msg["msg_id"]),
            )
            conn.commit()

        run_with_db_retry(conn, _op_q)
    return False


def create_batch_broadcast(
    conn: sqlite3.Connection,
    from_conversation_id: str,
    targets: list[str],
    message: str,
    subject: str = "",
    delivery_mode: str = "auto",
    require_receipt: bool = True,
    notify_on_complete: bool = True,
    timeout_minutes: int = DEFAULT_BATCH_TIMEOUT_MINUTES,
    max_hops: int = 2,
    priority: str = "normal",
) -> dict:
    if not from_conversation_id or not from_conversation_id.strip():
        raise ValueError("from_conversation_id is required (pass your own Conversation ID).")
    if not isinstance(targets, list) or not targets:
        raise ValueError("targets must be a non-empty list of conversation IDs, aliases, or titles.")
    if len(targets) > 30:
        raise ValueError("targets supports at most 30 conversations per batch.")
    if not message or not message.strip():
        raise ValueError("message body cannot be empty.")
    secret_hit = detect_secret(message) or detect_secret(subject)
    if secret_hit:
        raise ValueError(
            f"Blocked: message appears to contain sensitive credential ({secret_hit}). "
            "Never send API keys, tokens, or passwords through session-bus."
        )

    delivery_mode = delivery_mode if delivery_mode in {"auto", "push", "inbox"} else "auto"
    timeout_min = max(1, min(int(timeout_minutes), 180))
    timeout_sec = timeout_min * 60
    # Passive inbox-only deliveries do not wake targets, so disable active receipt chasing by default.
    eff_require_receipt = bool(require_receipt) and delivery_mode != "inbox"
    eff_notify_complete = bool(notify_on_complete) and eff_require_receipt

    resolved: list[tuple[str, str]] = []
    seen_cids: set[str] = set()
    resolution_errors: list[dict] = []
    for raw in targets:
        raw_str = str(raw or "").strip()
        if not raw_str:
            continue
        try:
            cid, title = resolve_target(conn, raw_str)
        except Exception as exc:
            resolution_errors.append({"target": raw_str, "error": str(exc)})
            continue
        if cid == from_conversation_id:
            resolution_errors.append({"target": raw_str, "error": "skipped_self"})
            continue
        if cid in seen_cids:
            continue
        seen_cids.add(cid)
        resolved.append((cid, title))

    if not resolved:
        raise ValueError(f"No valid target conversations resolved: {resolution_errors}")

    from_row = conn.execute(
        "SELECT title FROM sessions WHERE conversation_id = ?", (from_conversation_id,)
    ).fetchone()
    from_title = from_row["title"] if from_row and from_row["title"] else ""

    now_dt = datetime.now(timezone.utc)
    now = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    expires_at = datetime.fromtimestamp(now_dt.timestamp() + timeout_sec, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    batch_id = "bat_" + uuid.uuid4().hex[:10]
    batch_status = "active" if eff_require_receipt else "completed"

    def _insert_batch() -> None:
        conn.execute(
            """
            INSERT INTO batches (
                batch_id, from_conversation_id, from_title, subject, body,
                require_receipt, notify_on_complete, timeout_seconds, status,
                created_at, expires_at, completed_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch_id,
                from_conversation_id,
                from_title,
                subject,
                message,
                1 if eff_require_receipt else 0,
                1 if eff_notify_complete else 0,
                timeout_sec,
                batch_status,
                now,
                expires_at,
                "" if eff_require_receipt else now,
                now,
            ),
        )
        conn.commit()

    run_with_db_retry(conn, _insert_batch)

    dispatched: list[dict] = []
    for cid, title in resolved:
        enq = enqueue_message(
            conn,
            from_conversation_id=from_conversation_id,
            to=cid,
            message=message,
            subject=subject,
            expect_reply=False,
            max_hops=max_hops,
            priority=priority,
            delivery_mode=delivery_mode,
            batch_id=batch_id if eff_require_receipt else "",
        )
        item_init = "pending" if eff_require_receipt else ("inbox_only" if delivery_mode == "inbox" else "delivered")

        def _insert_item(m_id=enq["msg_id"], t_cid=cid, t_title=title, st=item_init) -> None:
            conn.execute(
                """
                INSERT OR REPLACE INTO batch_items (
                    batch_id, msg_id, to_conversation_id, to_title,
                    item_status, receipt_note, seen_running, idle_since, updated_at
                )
                VALUES (?, ?, ?, ?, ?, '', 0, '', ?)
                """,
                (batch_id, m_id, t_cid, t_title, st, now),
            )
            conn.commit()

        run_with_db_retry(conn, _insert_item)
        dispatched.append(enq)

    return {
        "batch_id": batch_id,
        "status": batch_status,
        "require_receipt": eff_require_receipt,
        "notify_on_complete": eff_notify_complete,
        "timeout_seconds": timeout_sec,
        "expires_at": expires_at,
        "dispatched": dispatched,
        "resolution_errors": resolution_errors,
    }


def list_active_batches(conn: sqlite3.Connection) -> list[dict]:
    rows = run_with_db_retry(
        conn,
        lambda: conn.execute(
            "SELECT * FROM batches WHERE status = 'active' AND require_receipt = 1 ORDER BY created_at ASC"
        ).fetchall(),
    )
    return [dict(r) for r in rows]


def update_batch_item(
    conn: sqlite3.Connection,
    batch_id: str,
    msg_id: str,
    *,
    item_status: str | None = None,
    receipt_note: str | None = None,
    seen_running: int | None = None,
    idle_since: str | None = None,
) -> None:
    sets: list[str] = []
    params: list = []
    if item_status is not None:
        sets.append("item_status = ?")
        params.append(item_status)
    if receipt_note is not None:
        sets.append("receipt_note = ?")
        params.append(str(receipt_note)[:500])
    if seen_running is not None:
        sets.append("seen_running = ?")
        params.append(int(seen_running))
    if idle_since is not None:
        sets.append("idle_since = ?")
        params.append(idle_since)
    if not sets:
        return
    sets.append("updated_at = ?")
    params.append(utc_now_iso())
    params.extend([batch_id, msg_id])
    sql = f"UPDATE batch_items SET {', '.join(sets)} WHERE batch_id = ? AND msg_id = ?"

    def _op() -> None:
        conn.execute(sql, params)
        conn.commit()

    run_with_db_retry(conn, _op)


def finalize_batch(
    conn: sqlite3.Connection,
    batch_id: str,
    status: str,
    summary_msg_id: str = "",
) -> None:
    now = utc_now_iso()

    def _op() -> None:
        conn.execute(
            """
            UPDATE batches
            SET status = ?,
                summary_msg_id = CASE WHEN ? != '' THEN ? ELSE summary_msg_id END,
                completed_at = COALESCE(NULLIF(completed_at, ''), ?),
                updated_at = ?
            WHERE batch_id = ?
            """,
            (status, summary_msg_id, summary_msg_id, now, now, batch_id),
        )
        conn.commit()

    run_with_db_retry(conn, _op)


def get_batch_snapshot(
    conn: sqlite3.Connection,
    batch_id: str,
    *,
    include_live_state: bool = True,
) -> dict:
    batch_row = conn.execute("SELECT * FROM batches WHERE batch_id = ?", (batch_id,)).fetchone()
    if not batch_row:
        raise ValueError(f"Unknown batch_id: {batch_id!r}")
    batch = dict(batch_row)
    rows = conn.execute(
        """
        SELECT bi.batch_id, bi.msg_id, bi.to_conversation_id, bi.to_title,
               bi.item_status, bi.receipt_note, bi.seen_running, bi.idle_since,
               m.status AS msg_status, m.delivery_method, m.delivered_at,
               m.read_at, m.ack_note, m.last_error,
               s.run_state AS cached_run_state, s.title AS session_title
        FROM batch_items bi
        LEFT JOIN messages m ON m.msg_id = bi.msg_id
        LEFT JOIN sessions s ON s.conversation_id = bi.to_conversation_id
        WHERE bi.batch_id = ?
        ORDER BY bi.rowid ASC
        """,
        (batch_id,),
    ).fetchall()

    items: list[dict] = []
    counts = {
        "total": 0,
        "delivered": 0,
        "running": 0,
        "completed": 0,
        "acked": 0,
        "replied": 0,
        "completed_no_ack": 0,
        "failed": 0,
        "timed_out": 0,
        "pending": 0,
    }
    can_live = include_live_state and ls_api_available()
    for r in rows:
        d = dict(r)
        cid = d["to_conversation_id"]
        title = d["session_title"] or d["to_title"] or cid[:8]
        msg_status = d["msg_status"] or ""
        item_status = d["item_status"] or "pending"
        receipt_note = d["receipt_note"] or d["ack_note"] or ""
        run_state = d["cached_run_state"] or ""

        if can_live and item_status not in BATCH_TERMINAL_STATUSES:
            live = call_conversation_service("GetConversation", {"conversationId": cid}, timeout=2.0)
            if isinstance(live, dict):
                run_state = str((live.get("state") or {}).get("runState") or run_state)

        # Reflect live delivery / ack state even before Router's next 5s tick
        if d["read_at"] and item_status not in ("acked", "replied", "needs_clarification"):
            item_status = "acked"
            receipt_note = receipt_note or "Acknowledged"
        elif item_status == "pending" and msg_status in ("pushed", "delivered_watcher", "delivered_hook"):
            item_status = "running" if run_state == "RUN_STATE_RUNNING" else "delivered"
        elif item_status == "delivered" and run_state == "RUN_STATE_RUNNING":
            item_status = "running"

        is_delivered = msg_status in ("pushed", "delivered_watcher", "delivered_hook") or item_status in (
            "delivered", "running", "acked", "replied", "completed_no_ack"
        )
        counts["total"] += 1
        if is_delivered:
            counts["delivered"] += 1
        if item_status == "running" or (run_state == "RUN_STATE_RUNNING" and item_status not in BATCH_TERMINAL_STATUSES):
            counts["running"] += 1
        if item_status in ("acked", "replied", "completed_no_ack"):
            counts["completed"] += 1
            counts[item_status] += 1
        elif item_status == "failed":
            counts["failed"] += 1
        elif item_status == "timed_out":
            counts["timed_out"] += 1
        else:
            counts["pending"] += 1

        items.append(
            {
                "msg_id": d["msg_id"],
                "target_conversation_id": cid,
                "target_title": title,
                "delivery_status": msg_status,
                "delivery_method": d["delivery_method"] or "",
                "delivered_at": d["delivered_at"] or "",
                "run_state": run_state,
                "item_status": item_status,
                "receipt_note": receipt_note,
                "last_error": d["last_error"] or "",
            }
        )

    return {
        "batch_id": batch["batch_id"],
        "from_conversation_id": batch["from_conversation_id"],
        "subject": batch["subject"],
        "status": batch["status"],
        "require_receipt": bool(batch["require_receipt"]),
        "notify_on_complete": bool(batch["notify_on_complete"]),
        "timeout_seconds": int(batch["timeout_seconds"]),
        "created_at": batch["created_at"],
        "expires_at": batch["expires_at"],
        "completed_at": batch["completed_at"],
        "summary_msg_id": batch["summary_msg_id"],
        "counts": counts,
        "items": items,
    }


def format_batch_summary_body(snapshot: dict) -> str:
    """Render a compact, scannable consolidated verification report for the sender."""
    counts = snapshot["counts"]
    total = counts["total"]
    done = counts["completed"]
    failed = counts["failed"]
    timed_out = counts["timed_out"]
    subj = snapshot.get("subject") or snapshot["batch_id"]
    header = (
        f"Batch `{snapshot['batch_id']}` ({subj}) finished with status `{snapshot['status']}`: "
        f"{done}/{total} completed, {failed} failed, {timed_out} timed out."
    )
    icon_map = {
        "acked": "✅",
        "replied": "✅",
        "completed_no_ack": "☑️",
        "failed": "❌",
        "timed_out": "⏳",
    }
    lines = [header, ""]
    for it in snapshot["items"]:
        st = it["item_status"]
        icon = icon_map.get(st, "•")
        title = it["target_title"]
        short_id = it["target_conversation_id"][:8]
        detail = it["receipt_note"] or it["last_error"] or it["delivery_status"] or st
        lines.append(f"- {icon} **{title}** (`{short_id}`) — `{st}`: {detail}")
    return "\n".join(lines)
