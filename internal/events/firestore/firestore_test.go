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

package firestore

import (
	"context"
	"errors"
	"slices"
	"testing"

	firestoreapi "cloud.google.com/go/firestore"
	"github.com/googleapis/mcp-toolbox/internal/events"
	"github.com/googleapis/mcp-toolbox/internal/sources"
	"github.com/googleapis/mcp-toolbox/internal/util/parameters"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeFirestoreSource struct{}

func (fakeFirestoreSource) SourceType() string                   { return "firestore" }
func (fakeFirestoreSource) ToConfig() sources.SourceConfig       { return nil }
func (fakeFirestoreSource) IsReadOnly() bool                     { return false }
func (fakeFirestoreSource) FirestoreClient() *firestoreapi.Client { return nil }

type nonFirestoreSource struct{}

func (nonFirestoreSource) SourceType() string             { return "postgres" }
func (nonFirestoreSource) ToConfig() sources.SourceConfig { return nil }
func (nonFirestoreSource) IsReadOnly() bool               { return false }

func TestStreamEventInitializeAndValidateArgs(t *testing.T) {
	ctx := context.Background()

	// Rejects non-Firestore source.
	badCfg := StreamEventConfig{
		Name:             "agent_events",
		Type:             StreamEventType,
		Source:           "pg",
		StreamCollection: "agent_streams",
	}
	if _, err := badCfg.Initialize(ctx, nonFirestoreSource{}); err == nil {
		t.Fatal("expected error for non-Firestore source")
	}

	// Rejects missing streamCollection.
	noCollCfg := StreamEventConfig{
		Name:   "agent_events",
		Type:   StreamEventType,
		Source: "fs",
	}
	if _, err := noCollCfg.Initialize(ctx, fakeFirestoreSource{}); err == nil {
		t.Fatal("expected error for missing streamCollection")
	}

	// Valid config applies defaults and excludes webhook delivery mode in Phase 1.
	cfg := StreamEventConfig{
		Name:             "agent_events",
		Type:             StreamEventType,
		Source:           "fs",
		Description:      "Agent stream events",
		StreamCollection: "agent_streams",
	}
	evt, err := cfg.Initialize(ctx, fakeFirestoreSource{})
	if err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	m := evt.Manifest()
	if !m.SupportsReplay {
		t.Fatal("expected SupportsReplay=true")
	}
	if slices.Contains(m.DeliveryModes, "webhook") {
		t.Fatalf("webhook delivery should not be advertised in Phase 1: %v", m.DeliveryModes)
	}

	// ValidateArgs checks required stream_id and rejects traversal segments.
	if _, err := evt.ValidateArgs(nil); !errors.Is(err, events.ErrInvalidArgs) {
		t.Fatalf("expected ErrInvalidArgs for nil args, got %v", err)
	}
	for _, badID := range []string{"", "a/b", ".", ".."} {
		if _, err := evt.ValidateArgs(map[string]any{"stream_id": badID}); !errors.Is(err, events.ErrInvalidArgs) {
			t.Fatalf("expected ErrInvalidArgs for stream_id=%q, got %v", badID, err)
		}
	}
	parsed, err := evt.ValidateArgs(map[string]any{"stream_id": "task-42"})
	if err != nil || parsed["stream_id"] != "task-42" {
		t.Fatalf("unexpected ValidateArgs result: %v, err=%v", parsed, err)
	}

	// Configured parameter default is applied by ValidateArgs.
	defaultCfg := StreamEventConfig{
		Name:             "agent_events_default",
		Type:             StreamEventType,
		Source:           "fs",
		StreamCollection: "agent_streams",
		Parameters: parameters.Parameters{
			parameters.NewStringParameter("stream_id", "Stream ID", parameters.WithStringDefault("default-stream")),
		},
	}
	defaultEvt, err := defaultCfg.Initialize(ctx, fakeFirestoreSource{})
	if err != nil {
		t.Fatalf("Initialize with default param failed: %v", err)
	}
	parsed, err = defaultEvt.ValidateArgs(nil)
	if err != nil || parsed["stream_id"] != "default-stream" {
		t.Fatalf("expected default stream_id to be populated, got %v, err=%v", parsed, err)
	}
}

func TestResolvePollLowerBound(t *testing.T) {
	tests := []struct {
		name        string
		cursor      string
		minRetained string
		wantBound   string
		wantIncl    bool
		wantTrunc   bool
	}{
		{
			name:        "empty cursor starts from beginning",
			cursor:      "",
			minRetained: "evt_0000000000000005",
			wantBound:   "",
			wantIncl:    false,
			wantTrunc:   false,
		},
		{
			name:        "cursor within retention window uses strict >",
			cursor:      "evt_0000000000000005",
			minRetained: "evt_0000000000000005",
			wantBound:   "evt_0000000000000005",
			wantIncl:    false,
			wantTrunc:   false,
		},
		{
			name:        "cursor predating retention floor truncates and starts >= minRetained",
			cursor:      "evt_0000000000000001",
			minRetained: "evt_0000000000000010",
			wantBound:   "evt_0000000000000010",
			wantIncl:    true,
			wantTrunc:   true,
		},
		{
			name:        "empty minRetained uses strict > cursor",
			cursor:      "evt_0000000000000003",
			minRetained: "",
			wantBound:   "evt_0000000000000003",
			wantIncl:    false,
			wantTrunc:   false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bound, incl, trunc := resolvePollLowerBound(tc.cursor, tc.minRetained)
			if bound != tc.wantBound || incl != tc.wantIncl || trunc != tc.wantTrunc {
				t.Fatalf("resolvePollLowerBound(%q, %q) = (%q, %v, %v), want (%q, %v, %v)",
					tc.cursor, tc.minRetained, bound, incl, trunc, tc.wantBound, tc.wantIncl, tc.wantTrunc)
			}
		})
	}
}

func TestDocumentEventInitializeAndSubstitutePath(t *testing.T) {
	ctx := context.Background()

	// Rejects specifying neither path.
	if _, err := (DocumentEventConfig{Name: "e", Type: DocumentEventType, Source: "fs"}).Initialize(ctx, fakeFirestoreSource{}); err == nil {
		t.Fatal("expected error when neither collectionPath nor documentPath is set")
	}

	// Rejects specifying both paths.
	if _, err := (DocumentEventConfig{
		Name:           "e",
		Type:           DocumentEventType,
		Source:         "fs",
		CollectionPath: "orders",
		DocumentPath:   "orders/1",
	}).Initialize(ctx, fakeFirestoreSource{}); err == nil {
		t.Fatal("expected error when both collectionPath and documentPath are set")
	}

	// Single-pass substitutePath ignores unused args and does not re-expand substituted values.
	got, err := substitutePath("tenants/{tenant}/orders/{order}", map[string]any{
		"tenant": "{order}",
		"order":  "ord-9",
		"unused": "../ignored",
	})
	if err != nil {
		t.Fatalf("substitutePath failed: %v", err)
	}
	if got != "tenants/{order}/orders/ord-9" {
		t.Fatalf("substitutePath re-expanded placeholder unexpectedly: got %q", got)
	}

	// Rejects missing placeholder and traversal segments.
	if _, err := substitutePath("orders/{id}", map[string]any{}); !errors.Is(err, events.ErrInvalidArgs) {
		t.Fatalf("expected ErrInvalidArgs for missing placeholder, got %v", err)
	}
	if _, err := substitutePath("orders/{id}", map[string]any{"id": "../secret"}); !errors.Is(err, events.ErrInvalidArgs) {
		t.Fatalf("expected ErrInvalidArgs for traversal segment, got %v", err)
	}
	if _, err := substitutePath("orders/{unclosed", map[string]any{}); !errors.Is(err, events.ErrInvalidArgs) {
		t.Fatalf("expected ErrInvalidArgs for malformed placeholder, got %v", err)
	}

	// ValidateArgs uses configured defaults.
	evt, err := (DocumentEventConfig{
		Name:         "order_doc",
		Type:         DocumentEventType,
		Source:       "fs",
		DocumentPath: "orders/{order_id}",
		Parameters: parameters.Parameters{
			parameters.NewStringParameter("order_id", "Order ID", parameters.WithStringDefault("order-1")),
		},
	}).Initialize(ctx, fakeFirestoreSource{})
	if err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	parsed, err := evt.ValidateArgs(nil)
	if err != nil || parsed["order_id"] != "order-1" {
		t.Fatalf("expected default order_id, got %v, err=%v", parsed, err)
	}
}

func TestIsTransientWatchError(t *testing.T) {
	if !isTransientWatchError(status.Error(codes.Unavailable, "reset")) {
		t.Fatal("Unavailable should be transient")
	}
	if !isTransientWatchError(status.Error(codes.DeadlineExceeded, "timeout")) {
		t.Fatal("DeadlineExceeded should be transient")
	}
	if isTransientWatchError(status.Error(codes.PermissionDenied, "denied")) {
		t.Fatal("PermissionDenied should not be transient")
	}
}
