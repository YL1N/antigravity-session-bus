#!/usr/bin/env bash
set -euo pipefail

# Antigravity Session Bus installer (macOS / Linux)
# Installs the zero-dependency Python plugin into ~/.gemini/config/plugins/session-bus
# without modifying Antigravity.app or app.asar.

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRC_DIR="$REPO_DIR/plugin"
TARGET_DIR="${SESSION_BUS_PLUGIN_DIR:-$HOME/.gemini/config/plugins/session-bus}"
PYTHON_BIN="${SESSION_BUS_PYTHON:-$(command -v python3 || true)}"
KEEP_RULES=0

for arg in "$@"; do
  case "$arg" in
    --keep-rules) KEEP_RULES=1 ;;
    --python=*) PYTHON_BIN="${arg#*=}" ;;
    --target=*) TARGET_DIR="${arg#*=}" ;;
    -h|--help)
      echo "Usage: ./install.sh [--python=/path/to/python3] [--target=/path/to/plugin] [--keep-rules]"
      exit 0
      ;;
  esac
done

if [ -z "$PYTHON_BIN" ] || [ ! -x "$PYTHON_BIN" ]; then
  echo "Error: python3 (>= 3.10) not found. Pass --python=/path/to/python3." >&2
  exit 1
fi

"$PYTHON_BIN" -c 'import sys; assert sys.version_info >= (3, 10), f"Python 3.10+ required, got {sys.version}"'

echo "Installing Antigravity Session Bus -> $TARGET_DIR"
echo "Using Python: $PYTHON_BIN"

mkdir -p "$TARGET_DIR"

# Preserve existing customized rules/AGENTS.md when --keep-rules is passed
SAVED_RULES=""
if [ "$KEEP_RULES" -eq 1 ] && [ -f "$TARGET_DIR/rules/AGENTS.md" ]; then
  SAVED_RULES="$(mktemp)"
  cp "$TARGET_DIR/rules/AGENTS.md" "$SAVED_RULES"
fi

# Copy plugin tree cleanly
for sub in bin hooks lib server sidecars skills rules; do
  rm -rf "$TARGET_DIR/$sub"
  cp -R "$SRC_DIR/$sub" "$TARGET_DIR/$sub"
done
cp "$SRC_DIR/plugin.json" "$TARGET_DIR/plugin.json"

if [ -n "$SAVED_RULES" ] && [ -f "$SAVED_RULES" ]; then
  cp "$SAVED_RULES" "$TARGET_DIR/rules/AGENTS.md"
  rm -f "$SAVED_RULES"
  echo "Preserved existing rules/AGENTS.md (--keep-rules)"
fi

# Render mcp_config.json, hooks.json, and sidecar.json with resolved absolute paths
"$PYTHON_BIN" - "$TARGET_DIR" "$PYTHON_BIN" << 'PY'
import json, pathlib, sys
target = pathlib.Path(sys.argv[1]).resolve()
pybin = str(pathlib.Path(sys.argv[2]).resolve())

mcp_cfg = {
    "mcpServers": {
        "session_bus": {
            "command": pybin,
            "args": [str(target / "server" / "bus_mcp.py")],
        }
    }
}
(target / "mcp_config.json").write_text(json.dumps(mcp_cfg, indent=2) + "\n", encoding="utf-8")

hooks_cfg = {
    "session-bus-registry-and-inbox": {
        "SessionStart": [
            {"type": "command", "command": f'"{pybin}" hooks/session_hook.py', "timeout": 5}
        ],
        "PreInvocation": [
            {"type": "command", "command": f'"{pybin}" hooks/session_hook.py', "timeout": 5}
        ],
    }
}
(target / "hooks.json").write_text(json.dumps(hooks_cfg, indent=2) + "\n", encoding="utf-8")

sidecar_cfg = {
    "display_name": "Session Bus Router",
    "description": "Watches the local session-bus queue and proactively delivers cross-project messages to target Antigravity conversations via agentapi send-message.",
    "command": pybin,
    "args": ["router.py"],
    "restart_policy": "always",
}
(target / "sidecars" / "router" / "sidecar.json").write_text(
    json.dumps(sidecar_cfg, indent=2) + "\n", encoding="utf-8"
)
PY

chmod +x \
  "$TARGET_DIR/bin/wait_inbox.py" \
  "$TARGET_DIR/hooks/session_hook.py" \
  "$TARGET_DIR/server/bus_mcp.py" \
  "$TARGET_DIR/sidecars/router/router.py"

"$PYTHON_BIN" -m py_compile \
  "$TARGET_DIR/lib/bus_core.py" \
  "$TARGET_DIR/bin/wait_inbox.py" \
  "$TARGET_DIR/hooks/session_hook.py" \
  "$TARGET_DIR/server/bus_mcp.py" \
  "$TARGET_DIR/sidecars/router/router.py"

echo ""
echo "Installed successfully to: $TARGET_DIR"
echo "Next step: restart Antigravity (or enable 'Session Bus Router' in Plugins Manager) and ask any conversation to run bus_status()."
