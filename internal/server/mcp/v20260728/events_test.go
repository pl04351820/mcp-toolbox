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

package v20260728

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/googleapis/mcp-toolbox/internal/events"
	"github.com/googleapis/mcp-toolbox/internal/group"
	"github.com/googleapis/mcp-toolbox/internal/log"
	"github.com/googleapis/mcp-toolbox/internal/server/mcp/jsonrpc"
	"github.com/googleapis/mcp-toolbox/internal/server/primitives"
	"github.com/googleapis/mcp-toolbox/internal/util"
	"github.com/googleapis/mcp-toolbox/internal/util/parameters"
)

type stubEvent struct {
	name      string
	pollRes   events.PollResult
	pollErr   error
	streamErr error
}

func (s *stubEvent) Name() string                      { return s.name }
func (s *stubEvent) EventType() string                 { return "firestore-stream-event" }
func (s *stubEvent) SourceName() string                { return "my-firestore" }
func (s *stubEvent) Parameters() parameters.Parameters { return nil }
func (s *stubEvent) Manifest() events.Manifest {
	return events.Manifest{
		Name:           s.name,
		Description:    "Durable stream events for agents",
		DeliveryModes:  []string{events.DeliveryModeStream, events.DeliveryModePoll, events.DeliveryModeWebhook},
		SupportsReplay: true,
	}
}
func (s *stubEvent) Poll(_ context.Context, _ map[string]any, _ string, _ int) (events.PollResult, error) {
	return s.pollRes, s.pollErr
}
func (s *stubEvent) Stream(ctx context.Context, _ map[string]any, _ string, _ func(events.Occurrence) error) error {
	<-ctx.Done()
	return s.streamErr
}

func testEventsContext(t *testing.T) context.Context {
	t.Helper()
	logger, err := log.NewStdLogger(nil, nil, "info")
	if err != nil {
		t.Fatalf("failed to create logger: %v", err)
	}
	ctx := util.WithLogger(context.Background(), logger)
	ctx = util.WithToolboxVersionKey(ctx, fakeVersionString)
	ctx = util.WithEnableDraftSpecs(ctx, true)
	return ctx
}

func makeEventsHeader(method, name string) http.Header {
	h := make(http.Header)
	h.Set("MCP-Protocol-Version", PROTOCOL_VERSION)
	h.Set("Mcp-Method", method)
	h.Set("Mcp-Name", name)
	return h
}

func makeEventsMeta(withEventsExt bool, withClaudeChannel bool) map[string]any {
	exts := map[string]any{}
	if withEventsExt {
		exts[EventsExtensionURI] = map[string]any{}
	}
	caps := map[string]any{
		"extensions": exts,
	}
	if withClaudeChannel {
		caps["experimental"] = map[string]any{
			"claude/channel": map[string]any{},
		}
	}
	return map[string]any{
		"io.modelcontextprotocol/protocolVersion":    PROTOCOL_VERSION,
		"io.modelcontextprotocol/clientInfo":         map[string]any{"name": "test-agent", "version": "1.0"},
		"io.modelcontextprotocol/clientCapabilities": caps,
	}
}

func TestEventsListPollSubscribeUnsubscribe(t *testing.T) {
	origExts := ServerExtensions
	t.Cleanup(func() { ServerExtensions = origExts })
	Initialize(nil)

	ctx := testEventsContext(t)
	pm := primitives.NewPrimitiveManager(nil, nil, nil, nil, nil, nil, nil, map[string]group.Group{"": {}})
	subMgr := events.NewSubscriptionManager(nil, nil)
	t.Cleanup(subMgr.Close)

	stub := &stubEvent{
		name: "agent_task_events",
		pollRes: events.PollResult{
			Events: []events.Occurrence{
				{
					EventID:   "evt_00000002",
					Name:      "agent_task_events",
					Timestamp: "2026-12-07T17:00:00Z",
					Data:      map[string]any{"event_type": "step.done"},
					Cursor:    "evt_00000002",
				},
			},
			NextCursor: "evt_00000002",
			Truncated:  true,
		},
	}
	pm.SetEvents(map[string]events.Event{"agent_task_events": stub}, subMgr)
	g := mustGroup(t, pm)

	// 1. events/list fails when client omits io.modelcontextprotocol/events extension.
	noExtBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  EVENTS_LIST,
		"params":  map[string]any{"_meta": makeEventsMeta(false, false)},
	})
	resp, err := ProcessMethod(ctx, 1, EVENTS_LIST, g, pm, noExtBody, makeEventsHeader(EVENTS_LIST, ""))
	if err == nil {
		t.Fatal("expected error when client does not declare events extension")
	}
	rpcErr, ok := resp.(jsonrpc.JSONRPCError)
	if !ok || rpcErr.Error.Code != jsonrpc.MISSING_REQUIRED_CLIENT_CAPABILITY {
		t.Fatalf("expected MISSING_REQUIRED_CLIENT_CAPABILITY, got %#v", resp)
	}

	// 2. events/list succeeds and returns declared event manifest.
	listBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  EVENTS_LIST,
		"params":  map[string]any{"_meta": makeEventsMeta(true, false)},
	})
	resp, err = ProcessMethod(ctx, 2, EVENTS_LIST, g, pm, listBody, makeEventsHeader(EVENTS_LIST, ""))
	if err != nil {
		t.Fatalf("events/list failed: %v", err)
	}
	listResp := resp.(jsonrpc.JSONRPCResponse).Result.(ListEventsResult)
	if len(listResp.Events) != 1 || listResp.Events[0].Name != "agent_task_events" || !listResp.Events[0].SupportsReplay {
		t.Fatalf("unexpected events/list result: %+v", listResp.Events)
	}

	// 3. events/poll returns occurrence, nextCursor, and truncated flag.
	pollBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  EVENTS_POLL,
		"params": map[string]any{
			"_meta":     makeEventsMeta(true, false),
			"name":      "agent_task_events",
			"arguments": map[string]any{"stream_id": "task-42"},
			"cursor":    "evt_00000000",
			"limit":     10,
		},
	})
	resp, err = ProcessMethod(ctx, 3, EVENTS_POLL, g, pm, pollBody, makeEventsHeader(EVENTS_POLL, "agent_task_events"))
	if err != nil {
		t.Fatalf("events/poll failed: %v", err)
	}
	pollResp := resp.(jsonrpc.JSONRPCResponse).Result.(PollEventsResult)
	if len(pollResp.Events) != 1 || pollResp.NextCursor != "evt_00000002" || !pollResp.Truncated {
		t.Fatalf("unexpected events/poll result: %+v", pollResp)
	}

	// 4. events/subscribe + events/unsubscribe end-to-end with challenge webhook.
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["type"] == "challenge" {
			_ = json.NewEncoder(w).Encode(map[string]any{"challenge": body["challenge"]})
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer webhookSrv.Close()

	subBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  EVENTS_SUBSCRIBE,
		"params": map[string]any{
			"_meta":         makeEventsMeta(true, false),
			"name":          "agent_task_events",
			"arguments":     map[string]any{"stream_id": "task-42"},
			"webhookUrl":    webhookSrv.URL,
			"signingSecret": "whsec_dGVzdHNlY3JldA==",
			"ttlMs":         60000,
		},
	})
	resp, err = ProcessMethod(ctx, 4, EVENTS_SUBSCRIBE, g, pm, subBody, makeEventsHeader(EVENTS_SUBSCRIBE, "agent_task_events"))
	if err != nil {
		t.Fatalf("events/subscribe failed: %v", err)
	}
	subResp := resp.(jsonrpc.JSONRPCResponse).Result.(SubscribeEventsResult)
	if subResp.SubscriptionID == "" {
		t.Fatal("expected non-empty subscriptionId")
	}

	unsubBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  EVENTS_UNSUBSCRIBE,
		"params": map[string]any{
			"_meta":          makeEventsMeta(true, false),
			"subscriptionId": subResp.SubscriptionID,
		},
	})
	resp, err = ProcessMethod(ctx, 5, EVENTS_UNSUBSCRIBE, g, pm, unsubBody, makeEventsHeader(EVENTS_UNSUBSCRIBE, subResp.SubscriptionID))
	if err != nil {
		t.Fatalf("events/unsubscribe failed: %v", err)
	}
	unsubResp := resp.(jsonrpc.JSONRPCResponse).Result.(UnsubscribeEventsResult)
	if !unsubResp.Unsubscribed {
		t.Fatal("expected unsubscribed=true")
	}

	// 5. ValidateStreamRequest detects Claude Code Channel experimental capability.
	streamBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  EVENTS_STREAM,
		"params": map[string]any{
			"_meta":     makeEventsMeta(true, true),
			"name":      "agent_task_events",
			"arguments": map[string]any{"stream_id": "task-42"},
		},
	})
	validated, _, err := ValidateStreamRequest(ctx, 6, pm, streamBody, nil)
	if err != nil {
		t.Fatalf("ValidateStreamRequest failed: %v", err)
	}
	if !validated.ChannelMode {
		t.Fatal("expected ChannelMode=true when claude/channel capability is advertised")
	}
}
