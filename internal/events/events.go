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

package events

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/goccy/go-yaml"
	"github.com/googleapis/mcp-toolbox/internal/sources"
	"github.com/googleapis/mcp-toolbox/internal/util/parameters"
)

// Delivery modes supported by Phase 1 of the SEP-3415 MCP Events extension.
// Webhook delivery (events/subscribe) is intentionally deferred to future work.
const (
	DeliveryModeStream  = "stream"
	DeliveryModePoll    = "poll"
	DeliveryModeChannel = "channel"
)

// ErrInvalidArgs marks caller argument validation failures so RPC handlers can
// map them to JSON-RPC INVALID_PARAMS (-32602) instead of INTERNAL_ERROR (-32603).
var ErrInvalidArgs = errors.New("invalid event arguments")

// InvalidArgsError wraps a validation error with ErrInvalidArgs.
func InvalidArgsError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidArgs, fmt.Sprintf(format, args...))
}

// Occurrence represents a single event occurrence per SEP-3415.
type Occurrence struct {
	EventID   string         `json:"eventId"`
	Name      string         `json:"name"`
	Timestamp string         `json:"timestamp"`
	Data      map[string]any `json:"data"`
	Cursor    string         `json:"cursor,omitempty"`
}

// PollResult is the payload returned by Event.Poll per SEP-3415.
type PollResult struct {
	Events     []Occurrence `json:"events"`
	NextCursor string       `json:"nextCursor,omitempty"`
	Truncated  bool         `json:"truncated"`
}

// Manifest describes a declared event source exposed via events/list.
type Manifest struct {
	Name           string         `json:"name"`
	Description    string         `json:"description,omitempty"`
	InputSchema    map[string]any `json:"inputSchema,omitempty"`
	DeliveryModes  []string       `json:"deliveryModes,omitempty"`
	SupportsReplay bool           `json:"supportsReplay"`
	Annotations    map[string]any `json:"annotations,omitempty"`
}

// EventConfigFactory decodes a typed event configuration from YAML.
type EventConfigFactory func(ctx context.Context, name string, decoder *yaml.Decoder) (EventConfig, error)

var (
	registryMu    sync.RWMutex
	eventRegistry = make(map[string]EventConfigFactory)
)

// Register registers a new event type with its YAML factory.
func Register(eventType string, factory EventConfigFactory) bool {
	registryMu.Lock()
	defer registryMu.Unlock()
	if _, exists := eventRegistry[eventType]; exists {
		return false
	}
	eventRegistry[eventType] = factory
	return true
}

// DecodeConfig decodes an event configuration using the registered factory.
func DecodeConfig(ctx context.Context, eventType string, name string, decoder *yaml.Decoder) (EventConfig, error) {
	registryMu.RLock()
	factory, found := eventRegistry[eventType]
	registryMu.RUnlock()
	if !found {
		return nil, fmt.Errorf("unknown event type: %q", eventType)
	}
	cfg, err := factory(ctx, name, decoder)
	if err != nil {
		return nil, fmt.Errorf("unable to parse event %q as %q: %w", name, eventType, err)
	}
	return cfg, nil
}

// EventConfig defines the YAML configuration interface for a declarative event source.
type EventConfig interface {
	EventConfigType() string
	GetSourceName() string
	Initialize(ctx context.Context, s sources.Source) (Event, error)
}

// Event defines a runtime event source supporting SEP-3415 push (events/stream)
// and cursor replay (events/poll).
type Event interface {
	Name() string
	EventType() string
	SourceName() string
	Manifest() Manifest
	Parameters() parameters.Parameters
	ValidateArgs(args map[string]any) (map[string]any, error)
	Poll(ctx context.Context, args map[string]any, cursor string, limit int) (PollResult, error)
	Stream(ctx context.Context, args map[string]any, cursor string, emit func(Occurrence) error) error
}

// BuildInputSchema converts Toolbox parameter definitions into a JSON Schema object.
func BuildInputSchema(params parameters.Parameters) map[string]any {
	properties := make(map[string]any)
	required := make([]string, 0)
	for _, p := range params {
		if p == nil {
			continue
		}
		manifest, _ := p.McpManifest()
		if manifest.Default == nil && p.GetDefault() != nil {
			manifest.Default = p.GetDefault()
		}
		properties[p.GetName()] = manifest
		if parameters.CheckParamRequired(p.GetRequired(), p.GetDefault()) {
			required = append(required, p.GetName())
		}
	}
	schema := map[string]any{
		"type":       "object",
		"properties": properties,
	}
	if len(required) > 0 {
		schema["required"] = required
	}
	return schema
}
