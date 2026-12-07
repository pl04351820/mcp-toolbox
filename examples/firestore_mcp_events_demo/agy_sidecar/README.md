# AGY / Jetski Sidecar for Firestore MCP Events (SEP-3415)

Bridges live Firestore events pushed by MCP Toolbox (`events/stream` SSE over Firestore Watch) directly into Jetski via `agentapi`.

## Quick Demo (Terminal or Managed Jetski Sidecar)

### 1. Start MCP Toolbox

**Option A — Real Cloud Firestore:**
```bash
unset FIRESTORE_EMULATOR_HOST
FIRESTORE_PROJECT=<your-gcp-project> FIRESTORE_DATABASE=<your-database-id> \
go run . \
  --config examples/firestore_mcp_events_demo/tools.yaml \
  --port 5055 --disable-reload
```

**Option B — Local Firestore Emulator (zero GCP credentials):**
```bash
firebase emulators:start --only firestore --project demo-mcp-events \
  --config examples/firestore_mcp_events_demo/firebase.json
```
Then in another terminal:
```bash
FIRESTORE_EMULATOR_HOST=127.0.0.1:8080 FIRESTORE_PROJECT=demo-mcp-events FIRESTORE_DATABASE='(default)' \
go run . \
  --config examples/firestore_mcp_events_demo/tools.yaml \
  --port 5055 --disable-reload
```

### 2. Start the Watcher (Standalone or Installed as a Jetski Sidecar)

Standalone in a terminal (streams the woken Jetski agent's reply live):
```bash
python3 examples/firestore_mcp_events_demo/agy_sidecar/watcher.py \
  --event-name agent_task_events \
  --stream-id task-42 \
  --stream-reply
```

Or install as a managed Jetski Sidecar:
```bash
mkdir -p ~/.gemini/config/sidecars/firestore-events
cp examples/firestore_mcp_events_demo/agy_sidecar/{sidecar.json,watcher.py} \
   ~/.gemini/config/sidecars/firestore-events/
```

### 3. Send a Single `curl` Request to Wake Jetski

```bash
# Durable Stream + atomic state commit -> wakes agent_task_events Watch doorbell
bash examples/firestore_mcp_events_demo/agy_sidecar/trigger_event.sh stream task-42 approval.granted "LGTM, ship canary"

# Raw document write -> wakes order_updates collection Watch
bash examples/firestore_mcp_events_demo/agy_sidecar/trigger_event.sh order gpu-h200-cluster ESCALATED 24000
```
