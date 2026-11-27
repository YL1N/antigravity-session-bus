#!/usr/bin/env bash
set -euo pipefail

TARGET_DIR="${SESSION_BUS_PLUGIN_DIR:-$HOME/.gemini/config/plugins/session-bus}"
DATA_DIR="${SESSION_BUS_DATA_DIR:-$HOME/.gemini/antigravity/session-bus}"
PURGE_DATA=0

for arg in "$@"; do
  case "$arg" in
    --purge-data) PURGE_DATA=1 ;;
    --target=*) TARGET_DIR="${arg#*=}" ;;
    -h|--help)
      echo "Usage: ./uninstall.sh [--purge-data] [--target=/path/to/plugin]"
      exit 0
      ;;
  esac
done

if [ -d "$TARGET_DIR" ]; then
  rm -rf "$TARGET_DIR"
  echo "Removed plugin directory: $TARGET_DIR"
else
  echo "Plugin directory not found: $TARGET_DIR"
fi

if [ "$PURGE_DATA" -eq 1 ] && [ -d "$DATA_DIR" ]; then
  rm -rf "$DATA_DIR"
  echo "Purged SQLite bus data: $DATA_DIR"
else
  echo "Kept local message history at: $DATA_DIR (pass --purge-data to remove)"
fi
