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
	"fmt"
	"net/http"

	"github.com/googleapis/mcp-toolbox/internal/events"
	"github.com/googleapis/mcp-toolbox/internal/group"
	"github.com/googleapis/mcp-toolbox/internal/server/mcp/jsonrpc"
	"github.com/googleapis/mcp-toolbox/internal/server/primitives"
	"github.com/googleapis/mcp-toolbox/internal/util"
)

// ValidatedStreamRequest holds validated parameters for an events/stream call.
type ValidatedStreamRequest struct {
	Event       events.Event
	Arguments   map[string]any
	Cursor      string
	MaxEvents   int
	ChannelMode bool
	ResultMeta  map[string]any
}

// ValidatedUnsubscribeRequest holds validated parameters for cancelling a stdio stream.
type ValidatedUnsubscribeRequest struct {
	SubscriptionID string
	ResultMeta     map[string]any
}

// ValidateStreamRequest validates an incoming SEP-3415 events/stream request
// (including protocol metadata, extension negotiation, event lookup, and event
// parameter validation) before any HTTP SSE header or stdio ack is flushed.
func ValidateStreamRequest(ctx context.Context, id jsonrpc.RequestId, primitiveMgr *primitives.PrimitiveManager, body []byte, header http.Header) (*ValidatedStreamRequest, any, error) {
	var req StreamEventsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		err = fmt.Errorf("invalid mcp events/stream request: %w", err)
		return nil, jsonrpc.NewError(id, jsonrpc.INVALID_REQUEST, err.Error(), nil), err
	}
	validateHeaderErr, err := validateHeader(id, header, EVENTS_STREAM, req.Params.Name)
	if err != nil {
		return nil, validateHeaderErr, err
	}
	validateErr, err := validateMetadata(id, req.Params.RequestParams, header == nil)
	if err != nil {
		return nil, validateErr, err
	}
	if header == nil && req.Params.Meta.ProtocolVersion != PROTOCOL_VERSION {
		err := fmt.Errorf("_meta error: unsupported protocol version %q", req.Params.Meta.ProtocolVersion)
		return nil, jsonrpc.NewError(id, jsonrpc.UNSUPPORTED_PROTOCOL_VERSION, err.Error(), nil), err
	}
	extErr, err := validateExtension(id, req.Params.RequestParams, EVENTS_STREAM, EventsExtensionURI)
	if err != nil {
		return nil, extErr, err
	}

	evt, ok := primitiveMgr.GetEvent(req.Params.Name)
	if !ok {
		err := fmt.Errorf("unknown event: %q", req.Params.Name)
		return nil, jsonrpc.NewError(id, jsonrpc.INVALID_PARAMS, err.Error(), nil), err
	}

	parsedArgs, err := evt.ValidateArgs(req.Params.Arguments)
	if err != nil {
		return nil, jsonrpc.NewError(id, jsonrpc.INVALID_PARAMS, err.Error(), nil), err
	}

	channelMode := req.Params.ChannelMode
	if !channelMode && req.Params.Meta != nil && req.Params.Meta.MetaClientCapabilities != nil {
		if _, hasClaudeChannel := req.Params.Meta.MetaClientCapabilities.Experimental["claude/channel"]; hasClaudeChannel {
			channelMode = true
		}
	}

	meta, err := getResultMetadata(ctx, nil)
	if err != nil {
		return nil, jsonrpc.NewError(id, jsonrpc.INTERNAL_ERROR, err.Error(), nil), err
	}

	return &ValidatedStreamRequest{
		Event:       evt,
		Arguments:   parsedArgs,
		Cursor:      req.Params.Cursor,
		MaxEvents:   req.Params.MaxEvents,
		ChannelMode: channelMode,
		ResultMeta:  meta,
	}, nil, nil
}

// ValidateUnsubscribeRequest validates a stdio events/unsubscribe request.
func ValidateUnsubscribeRequest(ctx context.Context, id jsonrpc.RequestId, body []byte, header http.Header) (*ValidatedUnsubscribeRequest, any, error) {
	var req UnsubscribeEventsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		err = fmt.Errorf("invalid mcp events/unsubscribe request: %w", err)
		return nil, jsonrpc.NewError(id, jsonrpc.INVALID_REQUEST, err.Error(), nil), err
	}
	validateHeaderErr, err := validateHeader(id, header, EVENTS_UNSUBSCRIBE, req.Params.SubscriptionID)
	if err != nil {
		return nil, validateHeaderErr, err
	}
	validateErr, err := validateMetadata(id, req.Params.RequestParams, header == nil)
	if err != nil {
		return nil, validateErr, err
	}
	if header == nil && req.Params.Meta.ProtocolVersion != PROTOCOL_VERSION {
		err := fmt.Errorf("_meta error: unsupported protocol version %q", req.Params.Meta.ProtocolVersion)
		return nil, jsonrpc.NewError(id, jsonrpc.UNSUPPORTED_PROTOCOL_VERSION, err.Error(), nil), err
	}
	extErr, err := validateExtension(id, req.Params.RequestParams, EVENTS_UNSUBSCRIBE, EventsExtensionURI)
	if err != nil {
		return nil, extErr, err
	}
	if req.Params.SubscriptionID == "" {
		err := fmt.Errorf("missing required parameter 'subscriptionId'")
		return nil, jsonrpc.NewError(id, jsonrpc.INVALID_PARAMS, err.Error(), nil), err
	}
	meta, err := getResultMetadata(ctx, nil)
	if err != nil {
		return nil, jsonrpc.NewError(id, jsonrpc.INTERNAL_ERROR, err.Error(), nil), err
	}
	return &ValidatedUnsubscribeRequest{
		SubscriptionID: req.Params.SubscriptionID,
		ResultMeta:     meta,
	}, nil, nil
}

// eventsListHandler serves SEP-3415 events/list.
func eventsListHandler(ctx context.Context, id jsonrpc.RequestId, primitiveMgr *primitives.PrimitiveManager, g group.Group, body []byte, header http.Header) (any, error) {
	logger, err := util.LoggerFromContext(ctx)
	if err != nil {
		return jsonrpc.NewError(id, jsonrpc.INTERNAL_ERROR, err.Error(), nil), err
	}
	logger.DebugContext(ctx, "handling events/list request")

	var req ListEventsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		err = fmt.Errorf("invalid mcp events/list request: %w", err)
		return jsonrpc.NewError(id, jsonrpc.INVALID_REQUEST, err.Error(), nil), err
	}
	validateHeaderErr, err := validateHeader(id, header, EVENTS_LIST, "")
	if err != nil {
		return validateHeaderErr, err
	}
	validateErr, err := validateMetadata(id, req.Params, header == nil)
	if err != nil {
		return validateErr, err
	}
	extErr, err := validateExtension(id, req.Params, EVENTS_LIST, EventsExtensionURI)
	if err != nil {
		return extErr, err
	}

	evts := primitiveMgr.EventsList()
	descriptors := make([]EventDescriptor, 0, len(evts))
	for _, evt := range evts {
		m := evt.Manifest()
		descriptors = append(descriptors, EventDescriptor{
			Name:           m.Name,
			Description:    m.Description,
			InputSchema:    m.InputSchema,
			DeliveryModes:  m.DeliveryModes,
			SupportsReplay: m.SupportsReplay,
			Annotations:    m.Annotations,
		})
	}

	meta, err := getResultMetadata(ctx, nil)
	if err != nil {
		return jsonrpc.NewError(id, jsonrpc.INTERNAL_ERROR, err.Error(), nil), err
	}

	return jsonrpc.JSONRPCResponse{
		Jsonrpc: jsonrpc.JSONRPC_VERSION,
		Id:      id,
		Result: ListEventsResult{
			Result: Result{
				ResultType: resultTypeComplete,
				Result:     jsonrpc.Result{Meta: meta},
			},
			CacheableResult: CacheableResult{
				TtlMs:      g.GetTTLMs(),
				CacheScope: cacheScope(g.GetCacheScope()),
			},
			Events: descriptors,
		},
	}, nil
}

// eventsPollHandler serves SEP-3415 events/poll with cursor replay and truncation signaling.
func eventsPollHandler(ctx context.Context, id jsonrpc.RequestId, primitiveMgr *primitives.PrimitiveManager, body []byte, header http.Header) (any, error) {
	logger, err := util.LoggerFromContext(ctx)
	if err != nil {
		return jsonrpc.NewError(id, jsonrpc.INTERNAL_ERROR, err.Error(), nil), err
	}
	logger.DebugContext(ctx, "handling events/poll request")

	var req PollEventsRequest
	if err := json.Unmarshal(body, &req); err != nil {
		err = fmt.Errorf("invalid mcp events/poll request: %w", err)
		return jsonrpc.NewError(id, jsonrpc.INVALID_REQUEST, err.Error(), nil), err
	}
	validateHeaderErr, err := validateHeader(id, header, EVENTS_POLL, req.Params.Name)
	if err != nil {
		return validateHeaderErr, err
	}
	validateErr, err := validateMetadata(id, req.Params.RequestParams, header == nil)
	if err != nil {
		return validateErr, err
	}
	extErr, err := validateExtension(id, req.Params.RequestParams, EVENTS_POLL, EventsExtensionURI)
	if err != nil {
		return extErr, err
	}

	evt, ok := primitiveMgr.GetEvent(req.Params.Name)
	if !ok {
		err := fmt.Errorf("unknown event: %q", req.Params.Name)
		return jsonrpc.NewError(id, jsonrpc.INVALID_PARAMS, err.Error(), nil), err
	}

	parsedArgs, err := evt.ValidateArgs(req.Params.Arguments)
	if err != nil {
		return jsonrpc.NewError(id, jsonrpc.INVALID_PARAMS, err.Error(), nil), err
	}

	pollRes, err := evt.Poll(ctx, parsedArgs, req.Params.Cursor, req.Params.Limit)
	if err != nil {
		if errors.Is(err, events.ErrInvalidArgs) {
			return jsonrpc.NewError(id, jsonrpc.INVALID_PARAMS, err.Error(), nil), err
		}
		return jsonrpc.NewError(id, jsonrpc.INTERNAL_ERROR, err.Error(), nil), err
	}

	occurrences := make([]EventOccurrence, 0, len(pollRes.Events))
	for _, occ := range pollRes.Events {
		occurrences = append(occurrences, EventOccurrence{
			EventID:   occ.EventID,
			Name:      occ.Name,
			Timestamp: occ.Timestamp,
			Data:      occ.Data,
			Cursor:    occ.Cursor,
		})
	}

	meta, err := getResultMetadata(ctx, nil)
	if err != nil {
		return jsonrpc.NewError(id, jsonrpc.INTERNAL_ERROR, err.Error(), nil), err
	}

	return jsonrpc.JSONRPCResponse{
		Jsonrpc: jsonrpc.JSONRPC_VERSION,
		Id:      id,
		Result: PollEventsResult{
			Result: Result{
				ResultType: resultTypeComplete,
				Result:     jsonrpc.Result{Meta: meta},
			},
			Events:     occurrences,
			NextCursor: pollRes.NextCursor,
			Truncated:  pollRes.Truncated,
		},
	}, nil
}
