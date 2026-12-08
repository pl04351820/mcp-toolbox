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

package firestorestreamappend

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	firestoreapi "cloud.google.com/go/firestore"
	yaml "github.com/goccy/go-yaml"
	"github.com/googleapis/mcp-toolbox/internal/sources"
	"github.com/googleapis/mcp-toolbox/internal/tools"
	"github.com/googleapis/mcp-toolbox/internal/util"
	"github.com/googleapis/mcp-toolbox/internal/util/parameters"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	resourceType = "firestore-stream-append"

	streamIDKey       = "stream_id"
	eventTypeKey      = "event_type"
	actorKey          = "actor"
	payloadKey        = "payload"
	stateDocIDKey     = "state_doc_id"
	statePatchKey     = "state_patch"
	idempotencyKeyKey = "idempotency_key"
)

func init() {
	if !tools.Register(resourceType, newConfig) {
		panic(fmt.Sprintf("tool type %q already registered", resourceType))
	}
}

func newConfig(ctx context.Context, name string, decoder *yaml.Decoder) (tools.ToolConfig, error) {
	actual := Config{ConfigBase: tools.ConfigBase{Name: name}}
	if err := decoder.DecodeContext(ctx, &actual); err != nil {
		return nil, err
	}
	return actual, nil
}

type compatibleSource interface {
	FirestoreClient() *firestoreapi.Client
}

// Config configures the firestore-stream-append tool.
//
// Phase 1 note: each append runs a read-modify-write transaction on the stream's
// single doorbell document to allocate a gap-free monotonic sequence number. This
// fits low-rate wakeup and step-transition events; concurrent writers to the same
// stream contend on that document until Phase 2 moves onto native Durable Streams.
type Config struct {
	tools.ConfigBase   `yaml:",inline"`
	Type               string `yaml:"type" validate:"required"`
	Source             string `yaml:"source" validate:"required"`
	StreamCollection   string `yaml:"streamCollection" validate:"required"`
	DoorbellCollection string `yaml:"doorbellCollection"`
	StateCollection    string `yaml:"stateCollection"`
}

var _ tools.ToolConfig = Config{}

func (cfg Config) ToolConfigType() string {
	return resourceType
}

func (cfg Config) GetSourceName() string {
	return cfg.Source
}

func (cfg Config) Initialize(context.Context) (tools.Tool, error) {
	if cfg.Description == "" {
		return nil, fmt.Errorf("description is required for tool %q", cfg.Name)
	}
	if cfg.StreamCollection == "" {
		return nil, fmt.Errorf("streamCollection is required for tool %q", cfg.Name)
	}

	params := parameters.Parameters{
		parameters.NewStringParameter(streamIDKey, "Identifier of the Firestore durable stream (e.g., 'task-42')."),
		parameters.NewStringParameter(eventTypeKey, "Semantic event type (e.g., 'plan.created', 'approval.granted', 'task.completed')."),
		parameters.NewStringParameter(actorKey, "Agent or user identity emitting the event.", parameters.WithStringDefault("agent")),
		parameters.NewMapParameter(payloadKey, "Event payload JSON object.", "", parameters.WithMapRequired(false)),
		parameters.NewStringParameter(stateDocIDKey, "Optional document ID in stateCollection to update atomically in the same Firestore transaction.", parameters.WithStringRequired(false)),
		parameters.NewMapParameter(statePatchKey, "Optional fields to merge into stateCollection/{state_doc_id} atomically with the stream append.", "", parameters.WithMapRequired(false)),
		parameters.NewStringParameter(idempotencyKeyKey, "Optional client-supplied idempotency key so retries after timeouts return the original event instead of appending a duplicate.", parameters.WithStringRequired(false)),
	}

	return Tool{
		BaseTool: tools.NewBaseTool(
			cfg,
			tools.GetAnnotationsOrDefault(cfg.Annotations, tools.NewDestructiveAnnotations),
			tools.Manifest{Description: cfg.Description, Parameters: params.Manifest(), AuthRequired: cfg.AuthRequired},
			params,
		),
	}, nil
}

var _ tools.Tool = Tool{}

type Tool struct {
	tools.BaseTool[Config]
}

func (t Tool) ToConfig() tools.ToolConfig {
	return t.Cfg
}

func (t Tool) ValidateSource(source sources.Source) error {
	if _, ok := source.(compatibleSource); !ok {
		return fmt.Errorf("invalid source for %q tool: source %q is not a compatible Firestore type", t.Cfg.Type, t.Cfg.Source)
	}
	return nil
}

func validateSegment(seg string) error {
	if seg == "" || strings.Contains(seg, "/") || seg == "." || seg == ".." {
		return fmt.Errorf("invalid document ID %q", seg)
	}
	return nil
}

// FormatEventID produces a fixed-width, lexicographically sortable event ID for
// sequence numbers up to 10^16 - 1.
func FormatEventID(seq int64) string {
	return fmt.Sprintf("evt_%016d", seq)
}

func int64Field(data map[string]any, key string) int64 {
	switch v := data[key].(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	default:
		return 0
	}
}

func (t Tool) Invoke(ctx context.Context, s sources.Source, params parameters.ParamValues, _ tools.AccessToken) (any, util.ToolboxError) {
	src, ok := s.(compatibleSource)
	if !ok {
		return nil, util.NewClientServerError("source used is not compatible with the tool", http.StatusInternalServerError, nil)
	}

	mapParams := params.AsMap()
	streamID, _ := mapParams[streamIDKey].(string)
	if err := validateSegment(streamID); err != nil {
		return nil, util.NewAgentError(fmt.Sprintf("invalid %q parameter: %v", streamIDKey, err), err)
	}
	eventType, _ := mapParams[eventTypeKey].(string)
	if eventType == "" {
		return nil, util.NewAgentError(fmt.Sprintf("invalid or missing %q parameter", eventTypeKey), nil)
	}
	actor, _ := mapParams[actorKey].(string)
	if actor == "" {
		actor = "agent"
	}
	payload, _ := mapParams[payloadKey].(map[string]any)
	if payload == nil {
		payload = map[string]any{}
	}
	stateDocID, _ := mapParams[stateDocIDKey].(string)
	if stateDocID != "" {
		if err := validateSegment(stateDocID); err != nil {
			return nil, util.NewAgentError(fmt.Sprintf("invalid %q parameter: %v", stateDocIDKey, err), err)
		}
	}
	statePatch, _ := mapParams[statePatchKey].(map[string]any)

	idempotencyKey, _ := mapParams[idempotencyKeyKey].(string)
	if idempotencyKey != "" {
		if err := validateSegment(idempotencyKey); err != nil {
			return nil, util.NewAgentError(fmt.Sprintf("invalid %q parameter: %v", idempotencyKeyKey, err), err)
		}
	}

	doorbellColl := t.Cfg.DoorbellCollection
	if doorbellColl == "" {
		doorbellColl = t.Cfg.StreamCollection
	}

	client := src.FirestoreClient()
	streamDoc := client.Collection(t.Cfg.StreamCollection).Doc(streamID)
	doorbellRef := client.Collection(doorbellColl).Doc(streamID)
	eventsColl := streamDoc.Collection("events")
	idempotencyColl := streamDoc.Collection("idempotency")

	var (
		seq          int64
		eventID      string
		ts           string
		outEventType string
		outActor     string
		stateUpdated bool
		deduplicated bool
	)

	err := client.RunTransaction(ctx, func(_ context.Context, tx *firestoreapi.Transaction) error {
		deduplicated = false
		stateUpdated = false
		outEventType = eventType
		outActor = actor

		// Check idempotency record inside the transaction before mutating state so
		// retried requests return the original event without incrementing seq.
		if idempotencyKey != "" {
			idemSnap, err := tx.Get(idempotencyColl.Doc(idempotencyKey))
			if err != nil {
				if status.Code(err) != codes.NotFound {
					return err
				}
			} else if idemSnap.Exists() {
				data := idemSnap.Data()
				eventID, _ = data["event_id"].(string)
				seq = int64Field(data, "seq")
				ts, _ = data["timestamp"].(string)
				if prevType, ok := data["event_type"].(string); ok && prevType != "" {
					outEventType = prevType
				}
				if prevActor, ok := data["actor"].(string); ok && prevActor != "" {
					outActor = prevActor
				}
				stateUpdated, _ = data["state_updated"].(bool)
				deduplicated = true
				return nil
			}
		}

		var lastSeq int64
		var minRetained string

		snap, err := tx.Get(doorbellRef)
		if err != nil {
			if status.Code(err) != codes.NotFound {
				return err
			}
		} else if snap.Exists() {
			data := snap.Data()
			lastSeq = int64Field(data, "last_seq")
			minRetained, _ = data["min_retained_event_id"].(string)
		}

		seq = lastSeq + 1
		eventID = FormatEventID(seq)
		now := time.Now().UTC()
		ts = now.Format(time.RFC3339Nano)
		if minRetained == "" {
			minRetained = eventID
		}

		eventDoc := map[string]any{
			"event_id":   eventID,
			"seq":        seq,
			"stream_id":  streamID,
			"event_type": eventType,
			"actor":      actor,
			"payload":    payload,
			"timestamp":  ts,
		}
		if idempotencyKey != "" {
			eventDoc["idempotency_key"] = idempotencyKey
		}
		if err := tx.Set(eventsColl.Doc(eventID), eventDoc); err != nil {
			return err
		}

		doorbellUpdate := map[string]any{
			"stream_id":             streamID,
			"last_seq":              seq,
			"last_event_id":         eventID,
			"min_retained_event_id": minRetained,
			"updated_at":            now,
		}
		if err := tx.Set(doorbellRef, doorbellUpdate, firestoreapi.MergeAll); err != nil {
			return err
		}

		if t.Cfg.StateCollection != "" && stateDocID != "" && len(statePatch) > 0 {
			patchCopy := make(map[string]any, len(statePatch)+2)
			for k, v := range statePatch {
				patchCopy[k] = v
			}
			patchCopy["last_event_id"] = eventID
			patchCopy["updated_at"] = now
			stateRef := client.Collection(t.Cfg.StateCollection).Doc(stateDocID)
			if err := tx.Set(stateRef, patchCopy, firestoreapi.MergeAll); err != nil {
				return err
			}
			stateUpdated = true
		}

		if idempotencyKey != "" {
			idemDoc := map[string]any{
				"idempotency_key": idempotencyKey,
				"event_id":        eventID,
				"seq":             seq,
				"event_type":      eventType,
				"actor":           actor,
				"timestamp":       ts,
				"state_updated":   stateUpdated,
				"created_at":      now,
			}
			if err := tx.Set(idempotencyColl.Doc(idempotencyKey), idemDoc); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		return nil, util.ProcessGcpError(err)
	}

	return map[string]any{
		"streamId":     streamID,
		"eventId":      eventID,
		"seq":          seq,
		"cursor":       eventID,
		"eventType":    outEventType,
		"actor":        outActor,
		"timestamp":    ts,
		"stateUpdated": stateUpdated,
		"deduplicated": deduplicated,
	}, nil
}
