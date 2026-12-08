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
	"testing"

	firestoreapi "cloud.google.com/go/firestore"
	"github.com/googleapis/mcp-toolbox/internal/sources"
	"github.com/googleapis/mcp-toolbox/internal/util/parameters"
)

type fakeFirestoreSource struct{}

func (fakeFirestoreSource) SourceType() string                   { return "firestore" }
func (fakeFirestoreSource) ToConfig() sources.SourceConfig       { return nil }
func (fakeFirestoreSource) IsReadOnly() bool                     { return false }
func (fakeFirestoreSource) FirestoreClient() *firestoreapi.Client { return nil }

type badSource struct{}

func (badSource) SourceType() string             { return "postgres" }
func (badSource) ToConfig() sources.SourceConfig { return nil }
func (badSource) IsReadOnly() bool               { return false }

func TestConfigInitializeAndValidation(t *testing.T) {
	ctx := context.Background()

	if _, err := (Config{Type: resourceType, Source: "fs", StreamCollection: "streams"}).Initialize(ctx); err == nil {
		t.Fatal("expected error for missing description")
	}
	if _, err := (Config{Type: resourceType, Source: "fs"}).Initialize(ctx); err == nil {
		t.Fatal("expected error for missing description/streamCollection")
	}

	cfg := Config{
		Type:             resourceType,
		Source:           "fs",
		StreamCollection: "agent_streams",
	}
	cfg.Name = "append_task_event"
	cfg.Description = "Append event"

	tool, err := cfg.Initialize(ctx)
	if err != nil {
		t.Fatalf("Initialize failed: %v", err)
	}
	if err := tool.ValidateSource(badSource{}); err == nil {
		t.Fatal("expected ValidateSource to reject non-Firestore source")
	}
	if err := tool.ValidateSource(fakeFirestoreSource{}); err != nil {
		t.Fatalf("ValidateSource failed for Firestore source: %v", err)
	}

	// Verify idempotency_key is declared in the parameter manifest.
	manifest, err := tool.Manifest(fakeFirestoreSource{})
	if err != nil {
		t.Fatalf("Manifest failed: %v", err)
	}
	foundIdem := false
	for _, p := range manifest.Parameters {
		if p.Name == idempotencyKeyKey {
			foundIdem = true
			break
		}
	}
	if !foundIdem {
		t.Fatalf("expected %q in tool manifest parameters", idempotencyKeyKey)
	}

	// Invoke rejects invalid document segments before touching Firestore client.
	badInputs := []parameters.ParamValues{
		{{Name: streamIDKey, Value: "../escape"}, {Name: eventTypeKey, Value: "step.done"}},
		{{Name: streamIDKey, Value: "task-1"}, {Name: eventTypeKey, Value: ""}},
		{{Name: streamIDKey, Value: "task-1"}, {Name: eventTypeKey, Value: "step.done"}, {Name: stateDocIDKey, Value: "a/b"}},
		{{Name: streamIDKey, Value: "task-1"}, {Name: eventTypeKey, Value: "step.done"}, {Name: idempotencyKeyKey, Value: ".."}},
	}
	for i, pv := range badInputs {
		if _, err := tool.Invoke(ctx, fakeFirestoreSource{}, pv, ""); err == nil {
			t.Fatalf("case %d: expected agent validation error", i)
		}
	}
}

func TestFormatEventIDLexicographicOrder(t *testing.T) {
	ids := []string{
		FormatEventID(1),
		FormatEventID(99_999_999),
		FormatEventID(100_000_000),
		FormatEventID(1_000_000_000),
	}
	for i := 1; i < len(ids); i++ {
		if !(ids[i-1] < ids[i]) {
			t.Fatalf("expected %q < %q for monotonic lexicographic order", ids[i-1], ids[i])
		}
	}
}
