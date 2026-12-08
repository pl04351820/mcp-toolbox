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

package internal

import (
	"context"
	"strings"
	"testing"

	_ "github.com/googleapis/mcp-toolbox/internal/events/firestore"
	_ "github.com/googleapis/mcp-toolbox/internal/sources/firestore"
)

func TestParseConfigWithNestedEvents(t *testing.T) {
	ctx := context.Background()
	raw := []byte(`sources:
  my-firestore:
    kind: firestore
    project: my-project
    database: my-database

events:
  agent_task_events:
    kind: firestore-stream-event
    source: my-firestore
    description: Durable task stream events
    streamCollection: agent_streams
  order_changes:
    kind: firestore-document-event
    source: my-firestore
    description: Order document changes
    collectionPath: orders
`)
	parser := &ConfigParser{}
	cfg, err := parser.ParseConfig(ctx, raw)
	if err != nil {
		t.Fatalf("ParseConfig failed: %v", err)
	}
	if len(cfg.Events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(cfg.Events))
	}
	if _, ok := cfg.Events["agent_task_events"]; !ok {
		t.Fatal("missing agent_task_events in parsed config")
	}
	if _, ok := cfg.Events["order_changes"]; !ok {
		t.Fatal("missing order_changes in parsed config")
	}
}

func TestMergeConfigsEvents(t *testing.T) {
	ctx := context.Background()
	parser := &ConfigParser{}

	cfgA, err := parser.ParseConfig(ctx, []byte(`events:
  stream_a:
    kind: firestore-stream-event
    source: my-firestore
    streamCollection: streams_a
`))
	if err != nil {
		t.Fatalf("ParseConfig A failed: %v", err)
	}

	cfgB, err := parser.ParseConfig(ctx, []byte(`events:
  stream_b:
    kind: firestore-stream-event
    source: my-firestore
    streamCollection: streams_b
`))
	if err != nil {
		t.Fatalf("ParseConfig B failed: %v", err)
	}

	merged, err := mergeConfigs(cfgA, cfgB)
	if err != nil {
		t.Fatalf("mergeConfigs failed: %v", err)
	}
	if len(merged.Events) != 2 {
		t.Fatalf("expected 2 merged events, got %d", len(merged.Events))
	}

	// Duplicate event name across files fails with conflict.
	_, err = mergeConfigs(cfgA, cfgA)
	if err == nil || !strings.Contains(err.Error(), "event 'stream_a'") {
		t.Fatalf("expected conflict error for duplicate event, got: %v", err)
	}
}
