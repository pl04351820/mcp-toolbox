#!/usr/bin/env bash
# Trigger a Firestore write through MCP Toolbox using a single curl request.
#
# Usage:
#   ./trigger_event.sh stream [stream_id] [event_type] [note]
#   ./trigger_event.sh order  [sku]       [status]     [amount_usd]
set -euo pipefail

TOOLBOX_URL="${TOOLBOX_URL:-http://127.0.0.1:5055}"
MODE="${1:-stream}"

pretty_print() {
  python3 -c '
import json, sys
resp = json.load(sys.stdin)
content = resp.get("result", {}).get("content", [])
if content and isinstance(content[0].get("text"), str):
    try:
        print(json.dumps(json.loads(content[0]["text"]), indent=2))
        sys.exit(0)
    except Exception:
        pass
print(json.dumps(resp, indent=2))
'
}

if [[ "${MODE}" == "stream" ]]; then
  STREAM_ID="${2:-task-42}"
  EVENT_TYPE="${3:-approval.granted}"
  NOTE="${4:-LGTM, deploy canary to us-central1}"
  ACTOR="${ACTOR:-demo-user}"
  STATE_STATUS="APPROVED"
  if [[ "${EVENT_TYPE}" == *pause* || "${EVENT_TYPE}" == *halt* ]]; then
    STATE_STATUS="PAUSED"
  fi

  PAYLOAD="$(python3 - "${STREAM_ID}" "${EVENT_TYPE}" "${ACTOR}" "${NOTE}" "${STATE_STATUS}" <<'PY'
import json, sys
stream_id, event_type, actor, note, state_status = sys.argv[1:6]
print(json.dumps({
    "jsonrpc": "2.0",
    "id": "curl-stream-1",
    "method": "tools/call",
    "params": {
        "_meta": {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientInfo": {"name": "curl-trigger", "version": "1.0"},
            "io.modelcontextprotocol/clientCapabilities": {"extensions": {"io.modelcontextprotocol/events": {}}},
        },
        "name": "append_task_event",
        "arguments": {
            "stream_id": stream_id,
            "event_type": event_type,
            "actor": actor,
            "payload": {"note": note},
            "state_doc_id": stream_id,
            "state_patch": {"status": state_status, "approved_by": actor},
        },
    },
}))
PY
)"

  curl -sS -X POST "${TOOLBOX_URL}/mcp" \
    -H "Content-Type: application/json" \
    -H "MCP-Protocol-Version: 2026-07-28" \
    -H "Mcp-Method: tools/call" \
    -H "Mcp-Name: append_task_event" \
    --data-raw "${PAYLOAD}" | pretty_print
elif [[ "${MODE}" == "order" ]]; then
  SKU="${2:-gpu-h200-cluster}"
  STATUS="${3:-ESCALATED}"
  AMOUNT="${4:-24000}"

  PAYLOAD="$(python3 - "${SKU}" "${STATUS}" "${AMOUNT}" <<'PY'
import json, sys
sku, status_val, amount_str = sys.argv[1:4]
print(json.dumps({
    "jsonrpc": "2.0",
    "id": "curl-order-1",
    "method": "tools/call",
    "params": {
        "_meta": {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientInfo": {"name": "curl-trigger", "version": "1.0"},
            "io.modelcontextprotocol/clientCapabilities": {"extensions": {"io.modelcontextprotocol/events": {}}},
        },
        "name": "add_document",
        "arguments": {
            "collectionPath": "orders",
            "documentData": {
                "sku": {"stringValue": sku},
                "status": {"stringValue": status_val},
                "amountUsd": {"integerValue": int(amount_str)},
            },
        },
    },
}))
PY
)"

  curl -sS -X POST "${TOOLBOX_URL}/mcp" \
    -H "Content-Type: application/json" \
    -H "MCP-Protocol-Version: 2026-07-28" \
    -H "Mcp-Method: tools/call" \
    -H "Mcp-Name: add_document" \
    --data-raw "${PAYLOAD}" | pretty_print
else
  echo "Usage: $0 [stream|order] ..." >&2
  exit 1
fi
