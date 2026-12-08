# Firestore MCP Events (SEP-3415) Demo on MCP Toolbox

Demonstrates the Phase 1 SEP-3415 (`io.modelcontextprotocol/events`) push and poll surface backed by Firestore Watch and Firestore event-log subcollections:

1. **`server/discover` & `events/list`**: Declares `agent_task_events` (`firestore-stream-event`, replayable) and `order_updates` (`firestore-document-event`, live Watch).
2. **`events/stream` (Live Push) + `firestore-stream-append`**: Opens a Streamable HTTP SSE stream backed by a Firestore Watch doorbell and atomically commits event + doorbell + optional state document in one Firestore transaction (with optional `idempotency_key` deduplication). Note that Phase 1 serializes appends per stream through the doorbell document, targeting low-rate wakeups and step transitions until Phase 2 moves onto native Durable Streams.
3. **`events/poll` (Cursor / Replay + `truncated: true`)**: Replays missed events strictly after a cursor and signals `truncated: true` when a cursor predates `min_retained_event_id` (resuming from `min_retained_event_id` inclusive).
4. **Live Document Watch**: Streams `added`/`modified`/`removed` changes from a Firestore collection (`orders`).
5. **Claude Code Channels (`--stdio`)**: Streams `notifications/claude/channel` over stdio when `claude/channel` experimental capability is advertised, and supports cancelling stdio streams via `events/unsubscribe`.

> **Future work (Webhooks / Eventarc):** `events/subscribe` webhook delivery is intentionally deferred from Phase 1. Waking hosted agents requires delivery to public HTTPS webhooks; today Eventarc Standard delivers Firestore events to Cloud Run, GKE, Workflows, or internal VPC HTTP endpoints (not arbitrary public HTTPS webhooks), and Eventarc Advanced does not yet accept Firestore as a direct source.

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
