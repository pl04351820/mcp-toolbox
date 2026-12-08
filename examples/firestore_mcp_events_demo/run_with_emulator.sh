#!/usr/bin/env bash
# Starts MCP Toolbox against the active Firestore Emulator (launched by
# `firebase emulators:exec`) and runs the 5-flow Phase 1 SEP-3415 demo.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TOOLBOX_BIN="${TOOLBOX_BIN:-/tmp/mcp-toolbox-events}"
PORT="${TOOLBOX_PORT:-5055}"

export FIRESTORE_EMULATOR_HOST="${FIRESTORE_EMULATOR_HOST:-127.0.0.1:8080}"
export FIRESTORE_PROJECT="demo-mcp-events"
export FIRESTORE_DATABASE="(default)"

"${TOOLBOX_BIN}" \
  --config "${SCRIPT_DIR}/tools.yaml" \
  --port "${PORT}" \
  --disable-reload \
  --disable-version-check \
  > /tmp/mcp-toolbox-events-demo.log 2>&1 &
TB_PID=$!

cleanup() {
  if kill -0 "${TB_PID}" 2>/dev/null; then
    kill "${TB_PID}" 2>/dev/null || true
    wait "${TB_PID}" 2>/dev/null || true
  fi
}
trap cleanup EXIT

for _ in $(seq 1 50); do
  if curl --noproxy 127.0.0.1,localhost -fsS "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done

if ! curl --noproxy 127.0.0.1,localhost -fsS "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
  echo "MCP Toolbox failed to start; log:" >&2
  cat /tmp/mcp-toolbox-events-demo.log >&2
  exit 1
fi

python3 "${SCRIPT_DIR}/run_demo.py" \
  --url "http://127.0.0.1:${PORT}" \
  --toolbox-bin "${TOOLBOX_BIN}" \
  --tools-file "${SCRIPT_DIR}/tools.yaml"
