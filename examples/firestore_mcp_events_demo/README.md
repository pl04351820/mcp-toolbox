# Firestore MCP Events (SEP-3415) Demo on MCP Toolbox

Demonstrates the full SEP-3415 (`io.modelcontextprotocol/events`) surface backed by Firestore Watch and Firestore Durable Streams:

1. **`server/discover` & `events/list`**: Declares `agent_task_events` (`firestore-stream-event`, replayable) and `order_updates` (`firestore-document-event`, live Watch).
2. **`events/stream` (Live Push)**: Opens a Streamable HTTP SSE stream backed by a Firestore Watch doorbell + atomic `firestore-stream-append` transaction (state doc + immutable event + doorbell commit in one transaction).
3. **`events/poll` (Cursor / Replay + `truncated: true`)**: Replays missed events in strict monotonic order after offline disconnect and signals `truncated: true` when a cursor predates `min_retained_event_id`.
4. **`events/subscribe` & `events/unsubscribe` (Standard Webhooks + Eventarc)**: Runs the SSRF verification challenge, signs deliveries with HMAC-SHA256 (`webhook-id`, `webhook-timestamp`, `webhook-signature`, `X-MCP-Subscription-Id`), persists metadata in `_mcp_event_subscriptions`, and accepts Eventarc Firestore CloudEvents at `POST /events/eventarc`.
5. **Claude Code Channels (`--stdio`)**: Streams `notifications/claude/channel` over stdio when `claude/channel` capability is advertised.

## Option A: Run Locally with Firestore Emulator (Zero GCP Credentials)

One-command end-to-end run (if your default `java` is JDK 25+/27, point `JAVA_HOME` / `PATH` to JDK 21):
```bash
go build -o /tmp/mcp-toolbox-events .
REPO="$(pwd)"
cd /tmp
JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 PATH=/usr/lib/jvm/java-21-openjdk-amd64/bin:$PATH \
firebase emulators:exec --only firestore --project demo-mcp-events \
  --config "$REPO/examples/firestore_mcp_events_demo/firebase.json" \
  "bash $REPO/examples/firestore_mcp_events_demo/run_with_emulator.sh"
```

Or run in separate terminals:

Terminal 1 — start Firestore Emulator:
```bash
cd examples/firestore_mcp_events_demo
firebase emulators:start --only firestore --project demo-mcp-events
```

Terminal 2 — build and start MCP Toolbox:
```bash
go build -o /tmp/mcp-toolbox-events .
FIRESTORE_EMULATOR_HOST=127.0.0.1:8080 \
FIRESTORE_PROJECT=demo-mcp-events \
FIRESTORE_DATABASE="(default)" \
/tmp/mcp-toolbox-events --config examples/firestore_mcp_events_demo/tools.yaml --port 5055 --disable-reload
```

Terminal 3 — run the end-to-end demo script:
```bash
FIRESTORE_EMULATOR_HOST=127.0.0.1:8080 \
FIRESTORE_PROJECT=demo-mcp-events \
FIRESTORE_DATABASE="(default)" \
python3 examples/firestore_mcp_events_demo/run_demo.py \
  --url http://127.0.0.1:5055 \
  --toolbox-bin /tmp/mcp-toolbox-events
```

## Option B: Run Against Real Cloud Firestore

```bash
go build -o /tmp/mcp-toolbox-events .
unset FIRESTORE_EMULATOR_HOST
FIRESTORE_PROJECT=my-project \
FIRESTORE_DATABASE=my-database \
/tmp/mcp-toolbox-events --config examples/firestore_mcp_events_demo/tools.yaml --port 5055 --disable-reload
```

Then run `run_demo.py` in another terminal with the same `FIRESTORE_PROJECT` and `FIRESTORE_DATABASE` env vars.
