// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	firestoreapi "cloud.google.com/go/firestore"
	"github.com/googleapis/mcp-toolbox/internal/events"
	_ "github.com/googleapis/mcp-toolbox/internal/events/firestore"
	"github.com/googleapis/mcp-toolbox/internal/group"
	"github.com/googleapis/mcp-toolbox/internal/log"
	"github.com/googleapis/mcp-toolbox/internal/server/mcp/jsonrpc"
	v20260728 "github.com/googleapis/mcp-toolbox/internal/server/mcp/v20260728"
	"github.com/googleapis/mcp-toolbox/internal/server/primitives"
	"github.com/googleapis/mcp-toolbox/internal/sources"
	"github.com/googleapis/mcp-toolbox/internal/telemetry"
	"github.com/googleapis/mcp-toolbox/internal/testutils"
	"github.com/googleapis/mcp-toolbox/internal/util"
	"github.com/googleapis/mcp-toolbox/internal/util/parameters"
)

type stubServerEvent struct {
	name          string
	occurrences   []events.Occurrence
	streamErr     error
	blockUntilCtx bool
	mu            sync.Mutex
	lastCursor    string
	cancelled     chan struct{}
}

func (e *stubServerEvent) Name() string                      { return e.name }
func (e *stubServerEvent) EventType() string                 { return "firestore-stream-event" }
func (e *stubServerEvent) SourceName() string                { return "my-firestore" }
func (e *stubServerEvent) Parameters() parameters.Parameters { return nil }
func (e *stubServerEvent) Manifest() events.Manifest {
	return events.Manifest{
		Name:           e.name,
		Description:    "Stub event",
		DeliveryModes:  []string{events.DeliveryModeStream, events.DeliveryModePoll, events.DeliveryModeChannel},
		SupportsReplay: true,
	}
}
func (e *stubServerEvent) ValidateArgs(args map[string]any) (map[string]any, error) {
	if args == nil || args["stream_id"] == "" || args["stream_id"] == nil {
		return nil, events.InvalidArgsError("missing required argument 'stream_id'")
	}
	return args, nil
}
func (e *stubServerEvent) Poll(_ context.Context, _ map[string]any, _ string, _ int) (events.PollResult, error) {
	return events.PollResult{Events: e.occurrences}, nil
}
func (e *stubServerEvent) Stream(ctx context.Context, _ map[string]any, cursor string, emit func(events.Occurrence) error) error {
	e.mu.Lock()
	e.lastCursor = cursor
	e.mu.Unlock()
	for _, occ := range e.occurrences {
		if err := emit(occ); err != nil {
			return err
		}
	}
	if e.streamErr != nil {
		return e.streamErr
	}
	if e.blockUntilCtx {
		<-ctx.Done()
		if e.cancelled != nil {
			close(e.cancelled)
		}
		return ctx.Err()
	}
	return nil
}

func makeEventsClientMeta(withEventsExt, withClaudeChannel bool) map[string]any {
	exts := map[string]any{}
	if withEventsExt {
		exts[v20260728.EventsExtensionURI] = map[string]any{}
	}
	caps := map[string]any{"extensions": exts}
	if withClaudeChannel {
		caps["experimental"] = map[string]any{"claude/channel": map[string]any{}}
	}
	return map[string]any{
		"io.modelcontextprotocol/protocolVersion":    protocolVersion20260728,
		"io.modelcontextprotocol/clientInfo":         map[string]any{"name": "test-client", "version": "1.0"},
		"io.modelcontextprotocol/clientCapabilities": caps,
	}
}

func withEvents(eventsMap map[string]events.Event) func(*Server) {
	return func(s *Server) {
		s.PrimitiveMgr.SetEvents(eventsMap)
	}
}

func TestHandleHTTPStreamEvents(t *testing.T) {
	stub := &stubServerEvent{
		name: "agent_task_events",
		occurrences: []events.Occurrence{
			{
				EventID:   "evt_0000000000000001",
				Name:      "agent_task_events",
				Timestamp: "2026-12-07T17:00:00Z",
				Data:      map[string]any{"event_type": "step.started"},
				Cursor:    "evt_0000000000000001",
			},
			{
				EventID:   "evt_0000000000000002",
				Name:      "agent_task_events",
				Timestamp: "2026-12-07T17:00:01Z",
				Data:      map[string]any{"event_type": "step.done"},
				Cursor:    "evt_0000000000000002",
			},
		},
	}
	errStub := &stubServerEvent{
		name:      "failing_events",
		streamErr: errors.New("watch failed"),
	}

	mockTools := []testutils.MockTool{testutils.MockTool1, testutils.MockTool2}
	toolsMap, promptsMap, resourcesMap, resourceTemplatesMap, groups := testutils.SetUpPrimitives(t, mockTools, nil, nil, nil)
	r, shutdown := setUpServer(t, "mcp", toolsMap, promptsMap, resourcesMap, resourceTemplatesMap, groups,
		withEnableDraftSpecs(),
		withEvents(map[string]events.Event{
			"agent_task_events": stub,
			"failing_events":    errStub,
		}),
	)
	defer shutdown()
	ts := runServer(r, false)
	defer ts.Close()

	baseHeaders := map[string]string{
		"MCP-Protocol-Version": protocolVersion20260728,
		"Mcp-Method":           v20260728.EVENTS_STREAM,
		"Mcp-Name":             "agent_task_events",
	}

	t.Run("unknown toolset returns JSON-RPC error without SSE upgrade", func(t *testing.T) {
		body, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      "bad-group",
			"method":  v20260728.EVENTS_STREAM,
			"params": map[string]any{
				"_meta":     makeEventsClientMeta(true, false),
				"name":      "agent_task_events",
				"arguments": map[string]any{"stream_id": "task-1"},
			},
		})
		resp, respBody, err := runRequest(ts, http.MethodPost, "/nonexistent_group", bytes.NewBuffer(body), baseHeaders)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("expected application/json, got %q", ct)
		}
		var rpcErr jsonrpc.JSONRPCError
		if err := json.Unmarshal(respBody, &rpcErr); err != nil {
			t.Fatalf("unmarshal error response: %v (body=%s)", err, respBody)
		}
		if rpcErr.Error.Code != jsonrpc.INVALID_REQUEST {
			t.Fatalf("expected INVALID_REQUEST, got %+v", rpcErr.Error)
		}
	})

	t.Run("invalid arguments return INVALID_PARAMS without SSE upgrade", func(t *testing.T) {
		body, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      "bad-args",
			"method":  v20260728.EVENTS_STREAM,
			"params": map[string]any{
				"_meta": makeEventsClientMeta(true, false),
				"name":  "agent_task_events",
			},
		})
		resp, respBody, err := runRequest(ts, http.MethodPost, "/", bytes.NewBuffer(body), baseHeaders)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("expected application/json before SSE upgrade, got %q", ct)
		}
		var rpcErr jsonrpc.JSONRPCError
		if err := json.Unmarshal(respBody, &rpcErr); err != nil {
			t.Fatalf("unmarshal error response: %v (body=%s)", err, respBody)
		}
		if rpcErr.Error.Code != jsonrpc.INVALID_PARAMS {
			t.Fatalf("expected INVALID_PARAMS (-32602), got %+v", rpcErr.Error)
		}
	})

	t.Run("valid stream sends SSE events, respects maxEvents and Last-Event-ID", func(t *testing.T) {
		body, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      "ok-stream",
			"method":  v20260728.EVENTS_STREAM,
			"params": map[string]any{
				"_meta":     makeEventsClientMeta(true, false),
				"name":      "agent_task_events",
				"arguments": map[string]any{"stream_id": "task-1"},
				"maxEvents": 1,
			},
		})
		headers := map[string]string{
			"MCP-Protocol-Version": protocolVersion20260728,
			"Mcp-Method":           v20260728.EVENTS_STREAM,
			"Mcp-Name":             "agent_task_events",
			"Last-Event-ID":        "evt_0000000000000000",
		}
		resp, respBody, err := runRequest(ts, http.MethodPost, "/", bytes.NewBuffer(body), headers)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected HTTP 200, got %d", resp.StatusCode)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
			t.Fatalf("expected text/event-stream, got %q", ct)
		}
		text := string(respBody)
		if !strings.Contains(text, ": events-stream-open event=agent_task_events") {
			t.Fatalf("missing initial SSE open comment: %s", text)
		}
		if !strings.Contains(text, "id: evt_0000000000000001") {
			t.Fatalf("missing first occurrence cursor id: %s", text)
		}
		if !strings.Contains(text, v20260728.NOTIFICATION_EVENTS_OCCURRENCE) {
			t.Fatalf("missing occurrence notification method: %s", text)
		}
		if strings.Contains(text, "evt_0000000000000002") {
			t.Fatalf("maxEvents=1 should have stopped before second event: %s", text)
		}
		stub.mu.Lock()
		gotCursor := stub.lastCursor
		stub.mu.Unlock()
		if gotCursor != "evt_0000000000000000" {
			t.Fatalf("expected Last-Event-ID cursor fallback, got %q", gotCursor)
		}
	})

	t.Run("stream error emits SSE error frame", func(t *testing.T) {
		body, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      "err-stream",
			"method":  v20260728.EVENTS_STREAM,
			"params": map[string]any{
				"_meta":     makeEventsClientMeta(true, false),
				"name":      "failing_events",
				"arguments": map[string]any{"stream_id": "task-1"},
			},
		})
		headers := map[string]string{
			"MCP-Protocol-Version": protocolVersion20260728,
			"Mcp-Method":           v20260728.EVENTS_STREAM,
			"Mcp-Name":             "failing_events",
		}
		resp, respBody, err := runRequest(ts, http.MethodPost, "/", bytes.NewBuffer(body), headers)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected HTTP 200 SSE stream, got %d", resp.StatusCode)
		}
		text := string(respBody)
		if !strings.Contains(text, "event: error\n") || !strings.Contains(text, "watch failed") {
			t.Fatalf("expected SSE error frame with watch failed, got: %s", text)
		}
	})

	t.Run("non-2026-07-28 protocol falls through to processMcpMessage", func(t *testing.T) {
		body, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      "old-proto",
			"method":  v20260728.EVENTS_STREAM,
			"params":  map[string]any{"name": "agent_task_events"},
		})
		headers := map[string]string{
			"MCP-Protocol-Version": protocolVersion20251125,
		}
		resp, respBody, err := runRequest(ts, http.MethodPost, "/", bytes.NewBuffer(body), headers)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.Contains(ct, "application/json") {
			t.Fatalf("expected application/json fallthrough, got %q", ct)
		}
		var rpcErr jsonrpc.JSONRPCError
		if err := json.Unmarshal(respBody, &rpcErr); err != nil {
			t.Fatalf("unmarshal error: %v (body=%s)", err, respBody)
		}
		if rpcErr.Error.Code != jsonrpc.METHOD_NOT_FOUND {
			t.Fatalf("expected METHOD_NOT_FOUND on older protocol, got %+v", rpcErr.Error)
		}
	})
}

func TestStdioSessionEventsStreamAndUnsubscribe(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger, err := log.NewStdLogger(io.Discard, io.Discard, "info")
	if err != nil {
		t.Fatalf("logger init failed: %v", err)
	}
	inst, err := telemetry.CreateTelemetryInstrumentation(testutils.MockVersionString)
	if err != nil {
		t.Fatalf("instrumentation init failed: %v", err)
	}

	stub := &stubServerEvent{
		name: "agent_task_events",
		occurrences: []events.Occurrence{
			{
				EventID:   "evt_0000000000000001",
				Name:      "agent_task_events",
				Timestamp: "2026-12-07T17:00:00Z",
				Data:      map[string]any{"event_type": "approval.requested"},
				Cursor:    "evt_0000000000000001",
			},
		},
		blockUntilCtx: true,
		cancelled:     make(chan struct{}),
	}

	pm := primitives.NewPrimitiveManager(nil, nil, nil, nil, nil, nil, nil, map[string]group.Group{"": {}})
	pm.SetEvents(map[string]events.Event{"agent_task_events": stub})

	srv := &Server{
		version:          testutils.MockVersionString,
		logger:           logger,
		instrumentation:  inst,
		PrimitiveMgr:     pm,
		enableDraftSpecs: true,
	}

	pr, pw := io.Pipe()
	defer pr.Close()
	defer pw.Close()

	sess := NewStdioSession(srv, strings.NewReader(""), pw)

	// 1. Missing required argument is rejected upfront without spawning a stream.
	badStreamReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "stdio-bad",
		"method":  v20260728.EVENTS_STREAM,
		"params": map[string]any{
			"_meta": makeEventsClientMeta(true, true),
			"name":  "agent_task_events",
		},
	})
	handled, res := sess.maybeHandleStdioEvents(ctx, ctx, badStreamReq, protocolVersion20260728)
	if !handled {
		t.Fatal("expected maybeHandleStdioEvents to handle events/stream")
	}
	if rpcErr, ok := res.(jsonrpc.JSONRPCError); !ok || rpcErr.Error.Code != jsonrpc.INVALID_PARAMS {
		t.Fatalf("expected INVALID_PARAMS, got %#v", res)
	}

	// 2. Valid stream with claude/channel emits notifications/claude/channel.
	streamReq, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "stdio-ok",
		"method":  v20260728.EVENTS_STREAM,
		"params": map[string]any{
			"_meta":     makeEventsClientMeta(true, true),
			"name":      "agent_task_events",
			"arguments": map[string]any{"stream_id": "task-42"},
		},
	})
	handled, res = sess.maybeHandleStdioEvents(ctx, ctx, streamReq, protocolVersion20260728)
	if !handled {
		t.Fatal("expected handled=true")
	}
	rpcResp, ok := res.(jsonrpc.JSONRPCResponse)
	if !ok {
		t.Fatalf("expected JSONRPCResponse, got %#v", res)
	}
	resMap := rpcResp.Result.(map[string]any)
	streamID, _ := resMap["streamId"].(string)
	if streamID == "" || resMap["status"] != "streaming" || resMap["channelMode"] != true {
		t.Fatalf("unexpected stdio stream ack: %+v", resMap)
	}

	// Read the pushed channel notification from the pipe.
	lineCh := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(pr).ReadString('\n')
		lineCh <- line
	}()
	select {
	case line := <-lineCh:
		var notif map[string]any
		if err := json.Unmarshal([]byte(line), &notif); err != nil {
			t.Fatalf("unmarshal pushed notification: %v", err)
		}
		if notif["method"] != v20260728.NOTIFICATION_CLAUDE_CHANNEL {
			t.Fatalf("expected %s notification, got %+v", v20260728.NOTIFICATION_CLAUDE_CHANNEL, notif)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for pushed channel notification")
	}

	// 3. events/unsubscribe rejects missing events extension.
	unsubNoExt, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "stdio-unsub-bad",
		"method":  v20260728.EVENTS_UNSUBSCRIBE,
		"params": map[string]any{
			"_meta":          makeEventsClientMeta(false, false),
			"subscriptionId": streamID,
		},
	})
	handled, res = sess.maybeHandleStdioEvents(ctx, ctx, unsubNoExt, protocolVersion20260728)
	if !handled {
		t.Fatal("expected handled=true for events/unsubscribe")
	}
	if rpcErr, ok := res.(jsonrpc.JSONRPCError); !ok || rpcErr.Error.Code != jsonrpc.MISSING_REQUIRED_CLIENT_CAPABILITY {
		t.Fatalf("expected MISSING_REQUIRED_CLIENT_CAPABILITY, got %#v", res)
	}

	// 4. events/unsubscribe with valid extension cancels active stream and returns _meta.
	unsubOK, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      "stdio-unsub-ok",
		"method":  v20260728.EVENTS_UNSUBSCRIBE,
		"params": map[string]any{
			"_meta":          makeEventsClientMeta(true, false),
			"subscriptionId": streamID,
		},
	})
	handled, res = sess.maybeHandleStdioEvents(ctx, ctx, unsubOK, protocolVersion20260728)
	if !handled {
		t.Fatal("expected handled=true")
	}
	unsubResp := res.(jsonrpc.JSONRPCResponse).Result.(v20260728.UnsubscribeEventsResult)
	if !unsubResp.Unsubscribed || len(unsubResp.Meta) == 0 {
		t.Fatalf("expected Unsubscribed=true with _meta, got %+v", unsubResp)
	}
	select {
	case <-stub.cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected active stream context to be cancelled on unsubscribe")
	}
}

type fakeFirestoreInitSource struct{}

func (fakeFirestoreInitSource) SourceType() string                   { return "firestore" }
func (fakeFirestoreInitSource) ToConfig() sources.SourceConfig       { return nil }
func (fakeFirestoreInitSource) IsReadOnly() bool                     { return false }
func (fakeFirestoreInitSource) FirestoreClient() *firestoreapi.Client { return nil }

func TestUnmarshalEventConfigsAndInitializeEvents(t *testing.T) {
	ctx := context.Background()
	logger, _ := log.NewStdLogger(io.Discard, io.Discard, "info")
	ctx = util.WithLogger(ctx, logger)

	validYAML := []byte(`---
kind: event
name: agent_task_events
type: firestore-stream-event
source: my-firestore
description: Durable task stream
streamCollection: agent_streams
---
kind: event
name: order_updates
type: firestore-document-event
source: my-firestore
description: Order status updates
collectionPath: orders
`)
	cfgs, err := UnmarshalEventConfigs(ctx, validYAML)
	if err != nil {
		t.Fatalf("UnmarshalEventConfigs failed: %v", err)
	}
	if len(cfgs) != 2 {
		t.Fatalf("expected 2 event configs, got %d", len(cfgs))
	}

	// InitializeEvents succeeds with matching Firestore source.
	evts, err := InitializeEvents(ctx, ServerConfig{EventConfigs: cfgs}, map[string]sources.Source{
		"my-firestore": fakeFirestoreInitSource{},
	})
	if err != nil {
		t.Fatalf("InitializeEvents failed: %v", err)
	}
	if len(evts) != 2 {
		t.Fatalf("expected 2 initialized events, got %d", len(evts))
	}

	// InitializeEvents fails when referenced source is missing.
	if _, err := InitializeEvents(ctx, ServerConfig{EventConfigs: cfgs}, map[string]sources.Source{}); err == nil {
		t.Fatal("expected error when event references unknown source")
	}

	// Duplicate event name fails.
	dupYAML := []byte(`---
kind: event
name: dup_evt
type: firestore-stream-event
source: my-firestore
streamCollection: streams
---
kind: event
name: dup_evt
type: firestore-stream-event
source: my-firestore
streamCollection: streams
`)
	if _, err := UnmarshalEventConfigs(ctx, dupYAML); err == nil {
		t.Fatal("expected error for duplicate event name")
	}

	// Missing event name fails.
	noNameYAML := []byte(`kind: event
type: firestore-stream-event
source: my-firestore
streamCollection: streams
`)
	if _, err := UnmarshalEventConfigs(ctx, noNameYAML); err == nil {
		t.Fatal("expected error for event missing name")
	}
}
