#!/usr/bin/env python3
"""End-to-end live demo for Firestore MCP Events (SEP-3415) on MCP Toolbox.

Exercises all 6 flows using only Python 3 standard library:
  1. Discovery: server/discover + events/list (io.modelcontextprotocol/events)
  2. Live Push: events/stream over Streamable HTTP SSE via Firestore Watch doorbell
     + atomic state & event commit via firestore-stream-append
  3. Offline Catch-Up: events/poll(cursor) replay + retention truncation (truncated: true)
  4. Sleeping Agent Wakeup: events/subscribe (SSRF challenge + Standard Webhooks HMAC-SHA256)
     + Firestore subscription persistence + Eventarc CloudEvent ingress + events/unsubscribe
  5. Live Document Watch: events/stream on firestore-document-event (orders collection)
  6. Claude Code Channels: stdio transport streaming notifications/claude/channel
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import queue
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid

PROTOCOL_VERSION = "2026-07-28"
EVENTS_EXT_URI = "io.modelcontextprotocol/events"


def make_meta(client_name: str = "demo-agent", claude_channel: bool = False) -> dict:
    caps: dict = {
        "extensions": {
            EVENTS_EXT_URI: {},
        }
    }
    if claude_channel:
        caps["experimental"] = {"claude/channel": {}}
    return {
        "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
        "io.modelcontextprotocol/clientInfo": {"name": client_name, "version": "0.1.0"},
        "io.modelcontextprotocol/clientCapabilities": caps,
    }


def mcp_call(base_url: str, method: str, params: dict | None = None, mcp_name: str = "") -> dict:
    req_params = dict(params or {})
    req_params.setdefault("_meta", make_meta())
    payload = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4())[:8],
        "method": method,
        "params": req_params,
    }
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        f"{base_url}/mcp",
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "MCP-Protocol-Version": PROTOCOL_VERSION,
            "Mcp-Method": method,
            "Mcp-Name": mcp_name,
        },
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read().decode("utf-8")
        data = json.loads(raw)
        if "error" in data:
            raise RuntimeError(f"MCP error for {method}: {data['error']}")
        return data["result"]


def verify_standard_webhook_signature(secret: str, msg_id: str, ts: str, body: bytes, header_sig: str) -> bool:
    if secret.startswith("whsec_"):
        key = base64.b64decode(secret[len("whsec_"):])
    else:
        key = secret.encode("utf-8")
    signed = f"{msg_id}.{ts}.".encode("utf-8") + body
    expected = "v1," + base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest()).decode("ascii")
    return hmac.compare_digest(expected, header_sig)


def open_sse_stream(
    host: str,
    port: int,
    event_name: str,
    arguments: dict | None = None,
    cursor: str = "",
    max_events: int = 1,
) -> tuple[threading.Event, queue.Queue, threading.Thread]:
    ready = threading.Event()
    out_q: queue.Queue = queue.Queue()

    def _worker() -> None:
        conn = http.client.HTTPConnection(host, port, timeout=20)
        params: dict = {
            "_meta": make_meta("agent-b-subscriber"),
            "name": event_name,
            "maxEvents": max_events,
        }
        if arguments:
            params["arguments"] = arguments
        if cursor:
            params["cursor"] = cursor
        body = json.dumps({
            "jsonrpc": "2.0",
            "id": "stream-1",
            "method": "events/stream",
            "params": params,
        }).encode("utf-8")
        conn.request(
            "POST",
            "/mcp",
            body=body,
            headers={
                "Content-Type": "application/json",
                "Accept": "text/event-stream",
                "MCP-Protocol-Version": PROTOCOL_VERSION,
                "Mcp-Method": "events/stream",
                "Mcp-Name": event_name,
            },
        )
        resp = conn.getresponse()
        if resp.status != 200:
            out_q.put(("error", f"HTTP {resp.status}: {resp.read().decode()}"))
            ready.set()
            return
        while True:
            raw_line = resp.readline()
            if not raw_line:
                break
            line = raw_line.decode("utf-8").strip()
            if line.startswith(": events-stream-open"):
                ready.set()
            elif line.startswith("data: "):
                recv_ts = time.perf_counter()
                out_q.put(("event", (recv_ts, json.loads(line[len("data: "):]))))
        conn.close()

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    return ready, out_q, t


def run_flow_1_discovery(base_url: str) -> None:
    print("\n=== Flow 1: Discovery (server/discover + events/list) ===")
    disc = mcp_call(base_url, "server/discover")
    exts = disc["capabilities"]["extensions"]
    assert EVENTS_EXT_URI in exts, f"Missing {EVENTS_EXT_URI} in {exts}"
    print(f"  [OK] server/discover advertises {EVENTS_EXT_URI}")

    listed = mcp_call(base_url, "events/list")
    names = [e["name"] for e in listed["events"]]
    for evt in listed["events"]:
        print(
            f"  [OK] event={evt['name']} supportsReplay={evt['supportsReplay']} "
            f"deliveryModes={evt['deliveryModes']}"
        )
    assert "agent_task_events" in names and "order_updates" in names


def run_flow_2_watch_stream(base_url: str, host: str, port: int, stream_id: str) -> str:
    print("\n=== Flow 2: Live Push (events/stream via Firestore Watch Doorbell) ===")
    ready, out_q, t = open_sse_stream(
        host, port, "agent_task_events", arguments={"stream_id": stream_id}, max_events=1
    )
    assert ready.wait(timeout=5), "SSE stream did not open in time"
    # Small settle delay so Firestore Watch snapshot stream is established.
    time.sleep(0.25)

    t0 = time.perf_counter()
    append_res = mcp_call(
        base_url,
        "tools/call",
        params={
            "name": "append_task_event",
            "arguments": {
                "stream_id": stream_id,
                "event_type": "plan.created",
                "actor": "planner-agent",
                "payload": {"summary": "Migrate billing worker", "steps": 3},
                "state_doc_id": stream_id,
                "state_patch": {"status": "PLANNED", "owner": "planner-agent"},
            },
        },
        mcp_name="append_task_event",
    )
    append_out = json.loads(append_res["content"][0]["text"])
    assert append_out["stateUpdated"] is True
    cursor1 = append_out["cursor"]

    kind, item = out_q.get(timeout=8)
    assert kind == "event", f"Stream error: {item}"
    recv_ts, notif = item
    latency_ms = (recv_ts - t0) * 1000.0
    t.join(timeout=3)

    assert notif["method"] == "notifications/events/occurrence"
    occ = notif["params"]
    assert occ["cursor"] == cursor1
    assert occ["data"]["event_type"] == "plan.created"
    print(
        f"  [OK] Agent A appended {cursor1} (+ atomic state doc) -> "
        f"Agent B pushed via Firestore Watch in {latency_ms:.1f} ms (0 polling)"
    )

    # Verify atomic state document committed in the exact same Firestore transaction.
    doc_res = mcp_call(
        base_url,
        "tools/call",
        params={"name": "get_documents", "arguments": {"documentPaths": [f"tasks/{stream_id}"]}},
        mcp_name="get_documents",
    )
    doc_out = json.loads(doc_res["content"][0]["text"])
    assert doc_out["exists"] is True and doc_out["data"]["status"] == "PLANNED"
    assert doc_out["data"]["last_event_id"] == cursor1
    print(f"  [OK] Atomic state doc tasks/{stream_id} verified: status=PLANNED, last_event_id={cursor1}")
    return cursor1


def run_flow_3_poll_and_truncation(base_url: str, stream_id: str, cursor1: str) -> str:
    print("\n=== Flow 3: Offline Catch-Up (events/poll + cursor replay + truncated: true) ===")
    emitted = []
    for ev_type, step in [("step.started", 1), ("step.completed", 2), ("approval.requested", 3)]:
        res = mcp_call(
            base_url,
            "tools/call",
            params={
                "name": "append_task_event",
                "arguments": {
                    "stream_id": stream_id,
                    "event_type": ev_type,
                    "actor": "worker-agent",
                    "payload": {"step": step},
                },
            },
            mcp_name="append_task_event",
        )
        emitted.append(json.loads(res["content"][0]["text"])["cursor"])

    polled = mcp_call(
        base_url,
        "events/poll",
        params={"name": "agent_task_events", "arguments": {"stream_id": stream_id}, "cursor": cursor1},
        mcp_name="agent_task_events",
    )
    got_cursors = [e["cursor"] for e in polled["events"]]
    assert got_cursors == emitted, f"Expected {emitted}, got {got_cursors}"
    assert polled["truncated"] is False
    print(
        f"  [OK] Offline agent polled from {cursor1} -> caught up {len(got_cursors)} events "
        f"({got_cursors[0]}..{got_cursors[-1]}), truncated=False"
    )

    # Simulate retention compaction advancing min_retained_event_id past cursor1.
    mcp_call(
        base_url,
        "tools/call",
        params={
            "name": "update_document",
            "arguments": {
                "documentPath": f"agent_streams/{stream_id}",
                "documentData": {
                    "min_retained_event_id": {"stringValue": emitted[-1]},
                },
                "updateMask": ["min_retained_event_id"],
            },
        },
        mcp_name="update_document",
    )
    stale_poll = mcp_call(
        base_url,
        "events/poll",
        params={"name": "agent_task_events", "arguments": {"stream_id": stream_id}, "cursor": cursor1},
        mcp_name="agent_task_events",
    )
    assert stale_poll["truncated"] is True
    print(
        f"  [OK] Expired cursor {cursor1} (compaction floor={emitted[-1]}) -> "
        f"truncated=True signaled cleanly"
    )
    return emitted[-1]


def run_flow_4_webhook_and_eventarc(base_url: str, stream_id: str, latest_cursor: str) -> None:
    print("\n=== Flow 4: Sleeping Agent Webhook (Standard Webhooks HMAC + Eventarc Ingress) ===")
    secret = "whsec_" + base64.b64encode(b"firestore-mcp-events-demo-secret").decode("ascii")
    received_q: queue.Queue = queue.Queue()
    challenge_verified = threading.Event()

    class WebhookHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            msg_id = self.headers.get("webhook-id", "")
            ts = self.headers.get("webhook-timestamp", "")
            sig = self.headers.get("webhook-signature", "")
            if not verify_standard_webhook_signature(secret, msg_id, ts, raw, sig):
                self.send_response(401)
                self.end_headers()
                return
            body = json.loads(raw.decode("utf-8"))
            if body.get("type") == "challenge":
                challenge_verified.set()
                resp_bytes = json.dumps({"challenge": body["challenge"]}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(resp_bytes)
                return
            received_q.put((time.perf_counter(), self.headers.get("X-MCP-Subscription-Id", ""), body))
            self.send_response(200)
            self.end_headers()

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), WebhookHandler)
    wh_port = httpd.server_address[1]
    srv_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    srv_thread.start()

    try:
        sub = mcp_call(
            base_url,
            "events/subscribe",
            params={
                "name": "agent_task_events",
                "arguments": {"stream_id": stream_id},
                "webhookUrl": f"http://127.0.0.1:{wh_port}/webhook",
                "signingSecret": secret,
                "ttlMs": 120000,
                "cursor": latest_cursor,
            },
            mcp_name="agent_task_events",
        )
        assert challenge_verified.is_set(), "SSRF challenge was not received/verified"
        sub_id = sub["subscriptionId"]
        print(f"  [OK] SSRF challenge + HMAC-SHA256 verified -> subscriptionId={sub_id}")

        # Verify subscription metadata persisted durably in Firestore _mcp_event_subscriptions.
        sub_doc = mcp_call(
            base_url,
            "tools/call",
            params={"name": "get_documents", "arguments": {"documentPaths": [f"_mcp_event_subscriptions/{sub_id}"]}},
            mcp_name="get_documents",
        )
        sub_doc_out = json.loads(sub_doc["content"][0]["text"])
        assert sub_doc_out["exists"] is True
        print(f"  [OK] Subscription persisted in Firestore _mcp_event_subscriptions/{sub_id}")

        time.sleep(0.25)
        t0 = time.perf_counter()
        mcp_call(
            base_url,
            "tools/call",
            params={
                "name": "append_task_event",
                "arguments": {
                    "stream_id": stream_id,
                    "event_type": "approval.granted",
                    "actor": "human-reviewer",
                    "payload": {"approved": True, "comment": "LGTM, ship it"},
                },
            },
            mcp_name="append_task_event",
        )
        recv_ts, hdr_sub_id, wh_body = received_q.get(timeout=8)
        assert hdr_sub_id == sub_id
        assert wh_body["params"]["data"]["event_type"] == "approval.granted"
        print(
            f"  [OK] Signed Standard Webhook woke sleeping agent in {(recv_ts - t0) * 1000:.1f} ms "
            f"(X-MCP-Subscription-Id={hdr_sub_id}, event=approval.granted)"
        )

        # Also test Eventarc CloudEvent ingress route (/events/eventarc).
        ce_req = urllib.request.Request(
            f"{base_url}/events/eventarc",
            data=json.dumps({
                "id": "ce-firestore-001",
                "type": "google.cloud.firestore.document.v1.written",
                "document": f"agent_streams/{stream_id}",
                "eventName": "agent_task_events",
            }).encode("utf-8"),
            method="POST",
            headers={
                "Content-Type": "application/json",
                "ce-id": "ce-firestore-001",
                "ce-type": "google.cloud.firestore.document.v1.written",
                "ce-document": f"agent_streams/{stream_id}",
            },
        )
        with urllib.request.urlopen(ce_req, timeout=10) as resp:
            ce_res = json.loads(resp.read().decode("utf-8"))
            assert ce_res["delivered"] >= 1
        _, _, ce_body = received_q.get(timeout=5)
        assert ce_body["params"]["data"]["source"] == "eventarc"
        print("  [OK] Eventarc CloudEvent ingress (/events/eventarc) fanned out signed webhook")

        unsub = mcp_call(
            base_url,
            "events/unsubscribe",
            params={"subscriptionId": sub_id},
            mcp_name=sub_id,
        )
        assert unsub["unsubscribed"] is True
        print(f"  [OK] events/unsubscribe cleaned up {sub_id}")
    finally:
        httpd.shutdown()


def run_flow_5_document_watch(base_url: str, host: str, port: int) -> None:
    print("\n=== Flow 5: Live Document Watch (firestore-document-event on orders) ===")
    ready, out_q, t = open_sse_stream(host, port, "order_updates", max_events=1)
    assert ready.wait(timeout=5), "order_updates SSE stream did not open"
    time.sleep(0.25)

    t0 = time.perf_counter()
    mcp_call(
        base_url,
        "tools/call",
        params={
            "name": "add_document",
            "arguments": {
                "collectionPath": "orders",
                "documentData": {
                    "sku": {"stringValue": "gpu-h200"},
                    "status": {"stringValue": "PENDING_APPROVAL"},
                    "amountUsd": {"integerValue": 12500},
                },
            },
        },
        mcp_name="add_document",
    )
    kind, item = out_q.get(timeout=8)
    assert kind == "event", f"Stream error: {item}"
    recv_ts, notif = item
    t.join(timeout=3)
    occ = notif["params"]
    assert occ["data"]["changeType"] == "added"
    assert occ["data"]["document"]["sku"] == "gpu-h200"
    print(
        f"  [OK] Firestore collection Watch pushed order_updates (changeType=added, sku=gpu-h200) "
        f"in {(recv_ts - t0) * 1000:.1f} ms"
    )


def run_flow_6_stdio_claude_channel(toolbox_bin: str, tools_file: str, stream_id: str) -> None:
    print("\n=== Flow 6: Claude Code Channels (stdio notifications/claude/channel) ===")
    proc = subprocess.Popen(
        [toolbox_bin, "--stdio", "--config", tools_file, "--disable-reload", "--disable-version-check"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )
    assert proc.stdin is not None and proc.stdout is not None
    try:
        def send(obj: dict) -> None:
            proc.stdin.write(json.dumps(obj) + "\n")
            proc.stdin.flush()

        # 1. Start events/stream with claude/channel experimental capability advertised.
        send({
            "jsonrpc": "2.0",
            "id": "ch-1",
            "method": "events/stream",
            "params": {
                "_meta": make_meta("claude-code", claude_channel=True),
                "name": "agent_task_events",
                "arguments": {"stream_id": stream_id},
                "maxEvents": 1,
            },
        })
        stream_ack = json.loads(proc.stdout.readline())
        assert stream_ack["result"]["status"] == "streaming"
        assert stream_ack["result"]["channelMode"] is True
        time.sleep(0.25)

        # 2. Append an event over the same stdio pipe; verify notifications/claude/channel arrives.
        send({
            "jsonrpc": "2.0",
            "id": "ch-2",
            "method": "tools/call",
            "params": {
                "_meta": make_meta("claude-code", claude_channel=True),
                "name": "append_task_event",
                "arguments": {
                    "stream_id": stream_id,
                    "event_type": "ci.failed",
                    "actor": "github-actions",
                    "payload": {"pr": 842, "test": "TestStreamReplay"},
                },
            },
        })

        got_channel_notif = None
        got_tool_resp = False
        deadline = time.time() + 8
        while time.time() < deadline and (got_channel_notif is None or not got_tool_resp):
            line = proc.stdout.readline()
            if not line:
                break
            msg = json.loads(line)
            if msg.get("method") == "notifications/claude/channel":
                got_channel_notif = msg
            elif msg.get("id") == "ch-2":
                got_tool_resp = True

        assert got_channel_notif is not None, "Did not receive notifications/claude/channel"
        print(f"  [OK] Received stdio {got_channel_notif['method']}:")
        print(f"       content = {got_channel_notif['params']['content']}")
        print(f"       meta    = {got_channel_notif['params']['meta']}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()


def main() -> int:
    parser = argparse.ArgumentParser(description="Firestore MCP Events (SEP-3415) Live Demo")
    parser.add_argument("--url", default="http://127.0.0.1:5055", help="Running MCP Toolbox HTTP URL")
    parser.add_argument("--toolbox-bin", default="", help="Path to toolbox binary for Flow 6 stdio channel test")
    parser.add_argument(
        "--tools-file",
        default=os.path.join(os.path.dirname(__file__), "tools.yaml"),
        help="Path to tools.yaml",
    )
    args = parser.parse_args()

    parsed = urllib.parse.urlparse(args.url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 5055
    stream_id = f"task-demo-{uuid.uuid4().hex[:6]}"

    print(f"Target MCP Toolbox: {args.url}")
    print(f"Demo stream_id:     {stream_id}")

    run_flow_1_discovery(args.url)
    cursor1 = run_flow_2_watch_stream(args.url, host, port, stream_id)
    latest_cursor = run_flow_3_poll_and_truncation(args.url, stream_id, cursor1)
    run_flow_4_webhook_and_eventarc(args.url, stream_id, latest_cursor)
    run_flow_5_document_watch(args.url, host, port)

    if args.toolbox_bin:
        run_flow_6_stdio_claude_channel(args.toolbox_bin, args.tools_file, f"{stream_id}-ch")

    print("\nALL SEP-3415 FIRESTORE MCP EVENTS DEMO FLOWS PASSED!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
