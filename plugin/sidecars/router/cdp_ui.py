#!/usr/bin/env python3
"""Zero-dependency loopback CDP UI bridge for Session Bus per-session 常驻/休眠 toggles.

Runs as a lightweight daemon thread inside `router.py` (zero extra processes, zero npm/pip
dependencies, pure Python 3 stdlib RFC 6455 loopback WebSocket client).
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request

PLUGIN_ROOT = Path(__file__).resolve().parents[2]
if str(PLUGIN_ROOT / "lib") not in sys.path:
    sys.path.insert(0, str(PLUGIN_ROOT / "lib"))

import bus_core  # noqa: E402

BINDING_NAME = "__agySessionBusBridge"
UI_VERSION = "0.3.0"
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
SCRIPT_PATH = Path(__file__).resolve().parent / "ui_injected.js"


def build_injected_script(version: str = UI_VERSION, binding_name: str = BINDING_NAME) -> str:
    raw = SCRIPT_PATH.read_text(encoding="utf-8")
    return raw.replace("__AGY_SB_BINDING__", json.dumps(binding_name)).replace(
        "__AGY_SB_VERSION__", json.dumps(version)
    )


def discover_cdp_ports() -> list[int]:
    ports: list[int] = []

    def _add(p: int) -> None:
        if 1024 <= p <= 65535 and p not in ports:
            ports.append(p)

    # 1. Inspect running Electron/Antigravity processes for --remote-debugging-port=NNNNN
    try:
        out = subprocess.check_output(["ps", "-ax", "-o", "command="], text=True, timeout=2.0)
        for m in re.finditer(r"--remote-debugging-port=(\d+)", out):
            _add(int(m.group(1)))
    except Exception:
        pass

    # 2. Check DevToolsActivePort file if present
    for candidate in (
        Path.home() / "Library" / "Application Support" / "Antigravity" / "DevToolsActivePort",
        Path.home() / ".config" / "Antigravity" / "DevToolsActivePort",
    ):
        try:
            if candidate.exists():
                first = candidate.read_text(encoding="utf-8", errors="ignore").splitlines()[0].strip()
                if first.isdigit():
                    _add(int(first))
        except Exception:
            pass

    for fallback in (9222, 9229):
        _add(fallback)
    return ports


def is_workbench_page(page: dict) -> bool:
    if page.get("type") != "page" or not page.get("webSocketDebuggerUrl"):
        return False
    url = str(page.get("url") or "")
    return bool(re.match(r"^https?://(?:127\.0\.0\.1|localhost):\d+/", url))


class LoopbackWebSocket:
    """Minimal RFC 6455 client strictly for 127.0.0.1 CDP endpoints."""

    def __init__(self, ws_url: str, timeout: float = 5.0) -> None:
        u = urllib.parse.urlsplit(ws_url)
        if u.hostname not in ("127.0.0.1", "localhost", "::1"):
            raise ValueError(f"Refusing non-loopback CDP host: {u.hostname!r}")
        port = u.port or 80
        path = u.path + (f"?{u.query}" if u.query else "")
        self._sock = socket.create_connection((u.hostname, port), timeout=timeout)
        self._sock.settimeout(timeout)
        self._send_lock = threading.Lock()
        self._buf = bytearray()

        key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {u.hostname}:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        ).encode("ascii")
        self._sock.sendall(req)

        # Read HTTP handshake response header
        while b"\r\n\r\n" not in self._buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise ConnectionError("EOF during WebSocket handshake")
            self._buf.extend(chunk)
            if len(self._buf) > 65536:
                raise ConnectionError("Oversized WebSocket handshake header")

        hdr_end = self._buf.index(b"\r\n\r\n")
        header_bytes = bytes(self._buf[:hdr_end])
        del self._buf[: hdr_end + 4]

        first_line = header_bytes.split(b"\r\n", 1)[0].decode("latin1", errors="replace")
        if " 101 " not in first_line:
            raise ConnectionError(f"WebSocket upgrade rejected: {first_line}")
        expected_accept = base64.b64encode(hashlib.sha1((key + WS_GUID).encode("ascii")).digest()).decode("ascii")
        if expected_accept.encode("ascii") not in header_bytes:
            raise ConnectionError("Invalid Sec-WebSocket-Accept in handshake")
        # Switch to short polling timeout for clean shutdown responsiveness
        self._sock.settimeout(1.0)

    def _recv_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self._sock.recv(max(4096, n - len(self._buf)))
            if not chunk:
                raise ConnectionError("WebSocket closed by peer")
            self._buf.extend(chunk)
        out = bytes(self._buf[:n])
        del self._buf[:n]
        return out

    def _send_frame(self, opcode: int, data: bytes) -> None:
        mask = os.urandom(4)
        length = len(data)
        header = bytearray([0x80 | (opcode & 0x0F)])
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        header.extend(mask)
        masked = bytes(b ^ mask[i & 3] for i, b in enumerate(data))
        with self._send_lock:
            self._sock.sendall(bytes(header) + masked)

    def send_text(self, text: str) -> None:
        self._send_frame(0x1, text.encode("utf-8"))

    def recv_text(self) -> str | None:
        """Return next text message, None on read timeout, or raise ConnectionError on close."""
        fragments: list[bytes] = []
        while True:
            try:
                head = self._recv_exact(2)
            except socket.timeout:
                if fragments:
                    continue
                return None
            b1, b2 = head[0], head[1]
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            plen = b2 & 0x7F
            if plen == 126:
                plen = struct.unpack("!H", self._recv_exact(2))[0]
            elif plen == 127:
                plen = struct.unpack("!Q", self._recv_exact(8))[0]
            mask_key = self._recv_exact(4) if masked else b""
            payload = self._recv_exact(plen) if plen else b""
            if masked:
                payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))

            if opcode == 0x8:  # CLOSE
                raise ConnectionError("WebSocket close frame received")
            if opcode == 0x9:  # PING
                try:
                    self._send_frame(0xA, payload)
                except Exception:
                    pass
                continue
            if opcode == 0xA:  # PONG
                continue
            if opcode in (0x1, 0x2, 0x0):
                fragments.append(payload)
                if fin:
                    return b"".join(fragments).decode("utf-8", errors="replace")

    def close(self) -> None:
        try:
            self._sock.close()
        except Exception:
            pass


def dispatch_bridge_action(action: str, payload: dict) -> dict:
    """Handle a UI bridge RPC call cleanly against bus.sqlite."""
    conn = bus_core.run_with_db_retry(None, bus_core.connect_db)
    try:
        if action == "get_state":
            active_cid = str(payload.get("conversationId") or "").strip()
            return bus_core.list_ui_session_states(conn, active_cid=active_cid)

        if action == "toggle_session":
            cid = str(payload.get("conversationId") or "").strip()
            active_cid = str(payload.get("activeConversationId") or cid).strip()
            if not cid:
                return {"ok": False, "error": "conversationId is required"}
            cur = bus_core.get_session_listen_state(conn, cid)
            new_policy = "sleep" if cur["effective_mode"] == "always" else "always"
            updated = bus_core.set_session_listen_policy(conn, cid, new_policy)
            overview = bus_core.list_ui_session_states(conn, active_cid=active_cid)
            return {"ok": True, "state": updated, "overview": overview}

        if action == "set_policy":
            cid = str(payload.get("conversationId") or "").strip()
            active_cid = str(payload.get("activeConversationId") or cid).strip()
            policy = str(payload.get("policy") or "").strip()
            if not cid:
                return {"ok": False, "error": "conversationId is required"}
            updated = bus_core.set_session_listen_policy(conn, cid, policy)
            overview = bus_core.list_ui_session_states(conn, active_cid=active_cid)
            return {"ok": True, "state": updated, "overview": overview}

        return {"ok": False, "error": f"Unknown action: {action}"}
    except Exception as exc:
        return {"ok": False, "error": str(exc)[:240]}
    finally:
        try:
            conn.close()
        except Exception:
            pass


class CdpUiBridge:
    """Background daemon that attaches to all Antigravity workbench windows over loopback CDP."""

    def __init__(self, log_fn=None, poll_interval: float = 4.0) -> None:
        self._log = log_fn or (lambda msg: None)
        self._poll_interval = poll_interval
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._attached: dict[str, LoopbackWebSocket] = {}
        self._thread: threading.Thread | None = None
        self._script = build_injected_script()

    def start(self) -> None:
        if os.environ.get("SESSION_BUS_DISABLE_UI") == "1":
            return
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._discover_loop, name="session-bus-cdp-ui", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        with self._lock:
            sockets = list(self._attached.values())
            self._attached.clear()
        for ws in sockets:
            ws.close()

    def _discover_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self._scan_once()
            except Exception as exc:
                self._log(f"CDP UI scan error: {exc}")
            self._stop_event.wait(self._poll_interval)

    def _scan_once(self) -> None:
        for port in discover_cdp_ports():
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/json/list", timeout=1.2) as resp:
                    pages = json.loads(resp.read().decode("utf-8", errors="replace"))
            except Exception:
                continue
            if not isinstance(pages, list):
                continue
            for page in pages:
                if not is_workbench_page(page):
                    continue
                ws_url = str(page["webSocketDebuggerUrl"])
                with self._lock:
                    if ws_url in self._attached:
                        continue
                t = threading.Thread(
                    target=self._run_page_session,
                    args=(ws_url, str(page.get("title") or "")),
                    daemon=True,
                )
                t.start()

    def _run_page_session(self, ws_url: str, title: str) -> None:
        ws = None
        cmd_id = 0

        def _send_cdp(method: str, params: dict | None = None) -> None:
            nonlocal cmd_id
            cmd_id += 1
            msg = {"id": cmd_id, "method": method}
            if params is not None:
                msg["params"] = params
            ws.send_text(json.dumps(msg, ensure_ascii=False))

        try:
            ws = LoopbackWebSocket(ws_url, timeout=4.0)
            with self._lock:
                if self._stop_event.is_set() or ws_url in self._attached:
                    ws.close()
                    return
                self._attached[ws_url] = ws

            _send_cdp("Runtime.enable")
            _send_cdp("Page.enable")
            _send_cdp("Runtime.addBinding", {"name": BINDING_NAME})
            _send_cdp("Runtime.evaluate", {"expression": self._script, "awaitPromise": False})
            self._log(f"CDP UI attached ({UI_VERSION}) -> {title[:60]}")

            while not self._stop_event.is_set():
                raw = ws.recv_text()
                if raw is None:
                    continue
                try:
                    evt = json.loads(raw)
                except ValueError:
                    continue
                method = evt.get("method")
                if method == "Page.loadEventFired":
                    _send_cdp("Runtime.addBinding", {"name": BINDING_NAME})
                    _send_cdp("Runtime.evaluate", {"expression": self._script, "awaitPromise": False})
                    continue
                if method == "Runtime.bindingCalled":
                    params = evt.get("params") or {}
                    if params.get("name") != BINDING_NAME:
                        continue
                    try:
                        req = json.loads(params.get("payload") or "{}")
                    except ValueError:
                        continue
                    req_id = str(req.get("reqId") or "")
                    action = str(req.get("action") or "")
                    req_payload = req.get("payload") if isinstance(req.get("payload"), dict) else {}
                    res = dispatch_bridge_action(action, req_payload)
                    resolve_expr = (
                        f"window.__agySessionBusResolve && "
                        f"window.__agySessionBusResolve({json.dumps(req_id)}, {json.dumps(res, ensure_ascii=False)})"
                    )
                    _send_cdp("Runtime.evaluate", {"expression": resolve_expr, "awaitPromise": False})
        except Exception:
            pass
        finally:
            with self._lock:
                if self._attached.get(ws_url) is ws:
                    self._attached.pop(ws_url, None)
            if ws is not None:
                ws.close()
