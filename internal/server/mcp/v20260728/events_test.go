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
	"errors"
	"net/http"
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
	validate  func(map[string]any) (map[string]any, error)
}

func (s *stubEvent) Name() string                      { return s.name }
func (s *stubEvent) EventType() string                 { return "firestore-stream-event" }
func (s *stubEvent) SourceName() string                { return "my-firestore" }
func (s *stubEvent) Parameters() parameters.Parameters { return nil }
func (s *stubEvent) ValidateArgs(args map[string]any) (map[string]any, error) {
	if s.validate != nil {
		return s.validate(args)
	}
	if args == nil || args["stream_id"] == "" || args["stream_id"] == nil {
		return nil, events.InvalidArgsError("missing required argument 'stream_id'")
	}
	return args, nil
}
func (s *stubEvent) Manifest() events.Manifest {
	return events.Manifest{
		Name:           s.name,
		Description:    "Durable stream events for agents",
		DeliveryModes:  []string{events.DeliveryModeStream, events.DeliveryModePoll, events.DeliveryModeChannel},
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

func TestEventsListPollAndStreamValidation(t *testing.T) {
	origExts := ServerExtensions
	t.Cleanup(func() { ServerExtensions = origExts })
	Initialize(nil)

	ctx := testEventsContext(t)
	pm := primitives.NewPrimitiveManager(nil, nil, nil, nil, nil, nil, nil, map[string]group.Group{"": {}})

	stub := &stubEvent{
		name: "agent_task_events",
		pollRes: events.PollResult{
			Events: []events.Occurrence{
				{
					EventID:   "evt_0000000000000002",
					Name:      "agent_task_events",
					Timestamp: "2026-12-07T17:00:00Z",
					Data:      map[string]any{"event_type": "step.done"},
					Cursor:    "evt_0000000000000002",
				},
			},
			NextCursor: "evt_0000000000000002",
			Truncated:  true,
		},
	}
	pm.SetEvents(map[string]events.Event{"agent_task_events": stub})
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

	// 2. events/list succeeds and returns declared event manifest without webhook mode.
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
			"cursor":    "evt_0000000000000000",
			"limit":     10,
		},
	})
	resp, err = ProcessMethod(ctx, 3, EVENTS_POLL, g, pm, pollBody, makeEventsHeader(EVENTS_POLL, "agent_task_events"))
	if err != nil {
		t.Fatalf("events/poll failed: %v", err)
	}
	pollResp := resp.(jsonrpc.JSONRPCResponse).Result.(PollEventsResult)
	if len(pollResp.Events) != 1 || pollResp.NextCursor != "evt_0000000000000002" || !pollResp.Truncated {
		t.Fatalf("unexpected events/poll result: %+v", pollResp)
	}

	// 4. events/poll maps missing/invalid arguments to INVALID_PARAMS (-32602).
	badArgsPoll, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  EVENTS_POLL,
		"params": map[string]any{
			"_meta": makeEventsMeta(true, false),
			"name":  "agent_task_events",
		},
	})
	resp, err = ProcessMethod(ctx, 4, EVENTS_POLL, g, pm, badArgsPoll, makeEventsHeader(EVENTS_POLL, "agent_task_events"))
	if err == nil {
		t.Fatal("expected error for missing stream_id")
	}
	if rpcErr, ok := resp.(jsonrpc.JSONRPCError); !ok || rpcErr.Error.Code != jsonrpc.INVALID_PARAMS {
		t.Fatalf("expected INVALID_PARAMS (-32602), got %#v", resp)
	}

	// 5. events/poll maps backend Firestore failures to INTERNAL_ERROR (-32603).
	stub.pollErr = errors.New("firestore unavailable")
	resp, err = ProcessMethod(ctx, 5, EVENTS_POLL, g, pm, pollBody, makeEventsHeader(EVENTS_POLL, "agent_task_events"))
	stub.pollErr = nil
	if err == nil {
		t.Fatal("expected backend error from events/poll")
	}
	if rpcErr, ok := resp.(jsonrpc.JSONRPCError); !ok || rpcErr.Error.Code != jsonrpc.INTERNAL_ERROR {
		t.Fatalf("expected INTERNAL_ERROR (-32603), got %#v", resp)
	}

	// 6. events/subscribe returns METHOD_NOT_FOUND in Phase 1 (webhooks deferred to future work).
	subBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "events/subscribe",
		"params":  map[string]any{"_meta": makeEventsMeta(true, false)},
	})
	resp, err = ProcessMethod(ctx, 6, "events/subscribe", g, pm, subBody, makeEventsHeader("events/subscribe", ""))
	if err == nil {
		t.Fatal("expected METHOD_NOT_FOUND for events/subscribe")
	}
	if rpcErr, ok := resp.(jsonrpc.JSONRPCError); !ok || rpcErr.Error.Code != jsonrpc.METHOD_NOT_FOUND {
		t.Fatalf("expected METHOD_NOT_FOUND (-32601), got %#v", resp)
	}

	// 7. ValidateStreamRequest rejects invalid event arguments upfront before opening a stream.
	badStreamBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  EVENTS_STREAM,
		"params": map[string]any{
			"_meta": makeEventsMeta(true, true),
			"name":  "agent_task_events",
		},
	})
	_, errResp, err := ValidateStreamRequest(ctx, 7, pm, badStreamBody, nil)
	if err == nil {
		t.Fatal("expected ValidateStreamRequest to reject missing stream_id")
	}
	if rpcErr, ok := errResp.(jsonrpc.JSONRPCError); !ok || rpcErr.Error.Code != jsonrpc.INVALID_PARAMS {
		t.Fatalf("expected INVALID_PARAMS, got %#v", errResp)
	}

	// 8. ValidateStreamRequest detects Claude Code Channel experimental capability.
	streamBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      8,
		"method":  EVENTS_STREAM,
		"params": map[string]any{
			"_meta":     makeEventsMeta(true, true),
			"name":      "agent_task_events",
			"arguments": map[string]any{"stream_id": "task-42"},
		},
	})
	validated, _, err := ValidateStreamRequest(ctx, 8, pm, streamBody, nil)
	if err != nil {
		t.Fatalf("ValidateStreamRequest failed: %v", err)
	}
	if !validated.ChannelMode {
		t.Fatal("expected ChannelMode=true when claude/channel capability is advertised")
	}

	// 9. ValidateUnsubscribeRequest enforces extension and non-empty subscriptionId.
	unsubNoExt, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      9,
		"method":  EVENTS_UNSUBSCRIBE,
		"params": map[string]any{
			"_meta":          makeEventsMeta(false, false),
			"subscriptionId": "stream_123",
		},
	})
	_, errResp, err = ValidateUnsubscribeRequest(ctx, 9, unsubNoExt, nil)
	if err == nil {
		t.Fatal("expected error when events/unsubscribe omits extension")
	}
	if rpcErr, ok := errResp.(jsonrpc.JSONRPCError); !ok || rpcErr.Error.Code != jsonrpc.MISSING_REQUIRED_CLIENT_CAPABILITY {
		t.Fatalf("expected MISSING_REQUIRED_CLIENT_CAPABILITY, got %#v", errResp)
	}

	unsubOK, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      10,
		"method":  EVENTS_UNSUBSCRIBE,
		"params": map[string]any{
			"_meta":          makeEventsMeta(true, false),
			"subscriptionId": "stream_123",
		},
	})
	validatedUnsub, _, err := ValidateUnsubscribeRequest(ctx, 10, unsubOK, nil)
	if err != nil {
		t.Fatalf("ValidateUnsubscribeRequest failed: %v", err)
	}
	if validatedUnsub.SubscriptionID != "stream_123" || len(validatedUnsub.ResultMeta) == 0 {
		t.Fatalf("unexpected validated unsubscribe: %+v", validatedUnsub)
	}
}
