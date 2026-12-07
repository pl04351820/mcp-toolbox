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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/googleapis/mcp-toolbox/internal/util/parameters"
)

type fakeEvent struct {
	name string
	ch   chan Occurrence
}

func (f *fakeEvent) Name() string                      { return f.name }
func (f *fakeEvent) EventType() string                 { return "fake-event" }
func (f *fakeEvent) SourceName() string                { return "fake-src" }
func (f *fakeEvent) Parameters() parameters.Parameters { return nil }
func (f *fakeEvent) Manifest() Manifest {
	return Manifest{
		Name:           f.name,
		Description:    "Fake event for tests",
		DeliveryModes:  []string{DeliveryModeStream, DeliveryModePoll, DeliveryModeWebhook},
		SupportsReplay: true,
	}
}
func (f *fakeEvent) Poll(_ context.Context, _ map[string]any, cursor string, _ int) (PollResult, error) {
	return PollResult{Events: []Occurrence{}, NextCursor: cursor}, nil
}
func (f *fakeEvent) Stream(ctx context.Context, _ map[string]any, _ string, emit func(Occurrence) error) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case occ := <-f.ch:
			if err := emit(occ); err != nil {
				return err
			}
		}
	}
}

func TestStandardWebhookSubscribeDeliverAndUnsubscribe(t *testing.T) {
	rawSecret := []byte("super-secret-signing-key-32bytes")
	secret := "whsec_" + base64.StdEncoding.EncodeToString(rawSecret)

	var (
		mu         sync.Mutex
		deliveries []map[string]any
		subIDs     []string
		delivered  = make(chan struct{}, 2)
	)

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		msgID := r.Header.Get("webhook-id")
		ts := r.Header.Get("webhook-timestamp")
		sig := r.Header.Get("webhook-signature")
		wantSig := ComputeStandardWebhookSignature(secret, msgID, ts, body)
		if sig != wantSig {
			t.Errorf("signature mismatch: got %q, want %q", sig, wantSig)
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}

		var payload map[string]any
		if err := json.Unmarshal(body, &payload); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		if payload["type"] == "challenge" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"challenge": payload["challenge"]})
			return
		}

		mu.Lock()
		deliveries = append(deliveries, payload)
		subIDs = append(subIDs, r.Header.Get("X-MCP-Subscription-Id"))
		mu.Unlock()
		delivered <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	evt := &fakeEvent{name: "agent_task_events", ch: make(chan Occurrence, 4)}
	mgr := NewSubscriptionManager(nil, nil)
	defer mgr.Close()

	res, err := mgr.Subscribe(context.Background(), evt, SubscribeRequest{
		EventName:     "agent_task_events",
		Arguments:     map[string]any{"stream_id": "task-1"},
		WebhookURL:    receiver.URL,
		SigningSecret: secret,
		TTLMs:         60000,
	})
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	if res.SubscriptionID == "" || res.RefreshBefore == "" {
		t.Fatalf("expected non-empty subscriptionId and refreshBefore, got %+v", res)
	}

	evt.ch <- Occurrence{
		EventID:   "evt_00000001",
		Name:      "agent_task_events",
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Data:      map[string]any{"event_type": "approval.granted"},
		Cursor:    "evt_00000001",
	}

	select {
	case <-delivered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for webhook delivery")
	}

	mu.Lock()
	if len(deliveries) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(deliveries))
	}
	if subIDs[0] != res.SubscriptionID {
		t.Fatalf("X-MCP-Subscription-Id = %q, want %q", subIDs[0], res.SubscriptionID)
	}
	mu.Unlock()

	// Verify Eventarc CloudEvent ingress also fans out to active subscribers.
	ceBody := []byte(`{"id":"ce-123","type":"google.cloud.firestore.document.v1.written","document":"agent_streams/task-1","eventName":"agent_task_events"}`)
	ceReq := httptest.NewRequest(http.MethodPost, "/events/eventarc", bytes.NewReader(ceBody))
	ceReq.Header.Set("ce-id", "ce-123")
	ceReq.Header.Set("ce-type", "google.cloud.firestore.document.v1.written")
	ceRec := httptest.NewRecorder()
	mgr.HandleEventarcCloudEvent(ceRec, ceReq)
	if ceRec.Code != http.StatusOK {
		t.Fatalf("HandleEventarcCloudEvent status = %d, want 200", ceRec.Code)
	}
	select {
	case <-delivered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Eventarc webhook fanout")
	}

	if !mgr.Unsubscribe(context.Background(), res.SubscriptionID) {
		t.Fatal("expected Unsubscribe to return true")
	}
	if mgr.ActiveCount() != 0 {
		t.Fatalf("expected 0 active subscriptions, got %d", mgr.ActiveCount())
	}
}

func TestWebhookChallengeRejectedOnMismatch(t *testing.T) {
	badReceiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"challenge":"wrong-nonce"}`))
	}))
	defer badReceiver.Close()

	evt := &fakeEvent{name: "agent_task_events", ch: make(chan Occurrence, 1)}
	mgr := NewSubscriptionManager(nil, nil)
	defer mgr.Close()

	_, err := mgr.Subscribe(context.Background(), evt, SubscribeRequest{
		EventName:     "agent_task_events",
		WebhookURL:    badReceiver.URL,
		SigningSecret: "secret-123",
	})
	if err == nil {
		t.Fatal("expected Subscribe to fail on challenge mismatch")
	}
}
