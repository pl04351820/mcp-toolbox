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
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/googleapis/mcp-toolbox/internal/log"
)

const (
	defaultSubscriptionTTL = time.Hour
	maxSubscriptionTTL     = 24 * time.Hour
	challengeTimeout       = 10 * time.Second
	deliveryTimeout        = 10 * time.Second
	maxDeliveryAttempts    = 3
)

// SubscriptionRecord stores durable metadata for a webhook subscription.
type SubscriptionRecord struct {
	SubscriptionID string         `json:"subscriptionId"`
	EventName      string         `json:"name"`
	Arguments      map[string]any `json:"arguments,omitempty"`
	WebhookURL     string         `json:"webhookUrl"`
	Cursor         string         `json:"cursor,omitempty"`
	RefreshBefore  string         `json:"refreshBefore"`
	ExpiresAt      time.Time      `json:"expiresAt"`
	CreatedAt      time.Time      `json:"createdAt"`
}

// SubscriptionStore optionally persists subscription records (for example, in Firestore).
type SubscriptionStore interface {
	SaveSubscription(ctx context.Context, rec SubscriptionRecord) error
	UpdateCursor(ctx context.Context, subscriptionID string, cursor string) error
	DeleteSubscription(ctx context.Context, subscriptionID string) error
}

// SubscribeRequest represents parameters for SEP-3415 events/subscribe.
type SubscribeRequest struct {
	EventName     string
	Arguments     map[string]any
	WebhookURL    string
	SigningSecret string
	TTLMs         int64
	Cursor        string
}

// SubscribeResult represents the response payload for SEP-3415 events/subscribe.
type SubscribeResult struct {
	SubscriptionID string `json:"subscriptionId"`
	RefreshBefore  string `json:"refreshBefore"`
	Cursor         string `json:"cursor,omitempty"`
}

type activeSubscription struct {
	record        SubscriptionRecord
	signingSecret string
	cancel        context.CancelFunc
	mu            sync.Mutex
}

// SubscriptionManager manages active SEP-3415 webhook subscriptions and Eventarc ingress.
type SubscriptionManager struct {
	mu         sync.RWMutex
	subs       map[string]*activeSubscription
	store      SubscriptionStore
	httpClient *http.Client
	logger     log.Logger
}

// NewSubscriptionManager creates a manager backed by an optional durable SubscriptionStore.
func NewSubscriptionManager(store SubscriptionStore, logger log.Logger) *SubscriptionManager {
	return &SubscriptionManager{
		subs:  make(map[string]*activeSubscription),
		store: store,
		httpClient: &http.Client{
			Timeout: deliveryTimeout,
		},
		logger: logger,
	}
}

// ComputeStandardWebhookSignature computes a Standard Webhooks v1 HMAC-SHA256 signature.
// Signing format: v1,<base64(HMAC-SHA256(secretKey, msgID + "." + timestamp + "." + payload))>.
func ComputeStandardWebhookSignature(secret, msgID, timestamp string, payload []byte) string {
	key := decodeSigningSecret(secret)
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(msgID))
	mac.Write([]byte("."))
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(payload)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func decodeSigningSecret(secret string) []byte {
	if strings.HasPrefix(secret, "whsec_") {
		if decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_")); err == nil && len(decoded) > 0 {
			return decoded
		}
	}
	return []byte(secret)
}

func validateWebhookURL(rawURL string) error {
	if rawURL == "" {
		return fmt.Errorf("webhookUrl is required")
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid webhookUrl: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("webhookUrl must use http or https scheme")
	}
	if u.Host == "" {
		return fmt.Errorf("webhookUrl must include a host")
	}
	return nil
}

// Subscribe verifies webhook ownership via an SSRF challenge handshake, persists metadata,
// and starts a background Watch-backed dispatcher that signs deliveries with Standard Webhooks.
func (m *SubscriptionManager) Subscribe(ctx context.Context, evt Event, req SubscribeRequest) (SubscribeResult, error) {
	if evt == nil {
		return SubscribeResult{}, fmt.Errorf("event cannot be nil")
	}
	if err := validateWebhookURL(req.WebhookURL); err != nil {
		return SubscribeResult{}, err
	}
	if req.SigningSecret == "" {
		return SubscribeResult{}, fmt.Errorf("signingSecret is required")
	}

	if err := m.runChallengeHandshake(ctx, req.WebhookURL, req.SigningSecret, req.EventName); err != nil {
		return SubscribeResult{}, fmt.Errorf("webhook verification challenge failed: %w", err)
	}

	ttl := defaultSubscriptionTTL
	if req.TTLMs > 0 {
		ttl = time.Duration(req.TTLMs) * time.Millisecond
		if ttl > maxSubscriptionTTL {
			ttl = maxSubscriptionTTL
		}
	}
	now := time.Now().UTC()
	expiresAt := now.Add(ttl)
	refreshBefore := now.Add(time.Duration(float64(ttl) * 0.8)).Format(time.RFC3339)

	subID := "sub_" + strings.ReplaceAll(uuid.New().String(), "-", "")[:16]
	rec := SubscriptionRecord{
		SubscriptionID: subID,
		EventName:      evt.Name(),
		Arguments:      req.Arguments,
		WebhookURL:     req.WebhookURL,
		Cursor:         req.Cursor,
		RefreshBefore:  refreshBefore,
		ExpiresAt:      expiresAt,
		CreatedAt:      now,
	}

	if m.store != nil {
		if err := m.store.SaveSubscription(ctx, rec); err != nil && m.logger != nil {
			m.logger.WarnContext(ctx, fmt.Sprintf("failed to persist subscription %s: %v", subID, err))
		}
	}

	subCtx, cancel := context.WithDeadline(context.Background(), expiresAt)
	sub := &activeSubscription{
		record:        rec,
		signingSecret: req.SigningSecret,
		cancel:        cancel,
	}

	m.mu.Lock()
	m.subs[subID] = sub
	m.mu.Unlock()

	go m.runDispatcher(subCtx, evt, sub)

	return SubscribeResult{
		SubscriptionID: subID,
		RefreshBefore:  refreshBefore,
		Cursor:         req.Cursor,
	}, nil
}

func (m *SubscriptionManager) runChallengeHandshake(ctx context.Context, webhookURL, secret, eventName string) error {
	nonceBytes := make([]byte, 16)
	if _, err := rand.Read(nonceBytes); err != nil {
		return fmt.Errorf("failed to generate challenge nonce: %w", err)
	}
	challenge := "mcp_challenge_" + hex.EncodeToString(nonceBytes)

	payload, err := json.Marshal(map[string]any{
		"type":      "challenge",
		"challenge": challenge,
		"event":     eventName,
	})
	if err != nil {
		return err
	}

	reqCtx, cancel := context.WithTimeout(ctx, challengeTimeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, webhookURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	msgID := "msg_" + strings.ReplaceAll(uuid.New().String(), "-", "")[:16]
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	sig := ComputeStandardWebhookSignature(secret, msgID, ts, payload)

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("webhook-id", msgID)
	httpReq.Header.Set("webhook-timestamp", ts)
	httpReq.Header.Set("webhook-signature", sig)

	resp, err := m.httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("POST challenge to %s failed: %w", webhookURL, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return fmt.Errorf("failed to read challenge response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("webhook returned HTTP %d during challenge: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}

	var parsed struct {
		Challenge string `json:"challenge"`
	}
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return fmt.Errorf("invalid challenge JSON response: %w", err)
	}
	if parsed.Challenge != challenge {
		return fmt.Errorf("challenge response mismatch")
	}
	return nil
}

func (m *SubscriptionManager) runDispatcher(ctx context.Context, evt Event, sub *activeSubscription) {
	defer func() {
		sub.cancel()
		m.mu.Lock()
		delete(m.subs, sub.record.SubscriptionID)
		m.mu.Unlock()
	}()

	err := evt.Stream(ctx, sub.record.Arguments, sub.record.Cursor, func(occ Occurrence) error {
		if err := m.deliverOccurrence(ctx, sub, occ); err != nil {
			if m.logger != nil {
				m.logger.WarnContext(ctx, fmt.Sprintf("webhook delivery failed for subscription %s event %s: %v", sub.record.SubscriptionID, occ.EventID, err))
			}
			// Continue streaming subsequent events on transient receiver failure.
			return nil
		}
		sub.mu.Lock()
		sub.record.Cursor = occ.Cursor
		sub.mu.Unlock()
		if m.store != nil && occ.Cursor != "" {
			_ = m.store.UpdateCursor(ctx, sub.record.SubscriptionID, occ.Cursor)
		}
		return nil
	})
	if err != nil && ctx.Err() == nil && m.logger != nil {
		m.logger.WarnContext(ctx, fmt.Sprintf("event stream stopped for subscription %s: %v", sub.record.SubscriptionID, err))
	}
}

func (m *SubscriptionManager) deliverOccurrence(ctx context.Context, sub *activeSubscription, occ Occurrence) error {
	envelope := map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/events/occurrence",
		"params":  occ,
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		return err
	}

	msgID := "msg_" + occ.EventID
	var lastErr error
	for attempt := 0; attempt < maxDeliveryAttempts; attempt++ {
		if attempt > 0 {
			backoff := time.Duration(100*(1<<attempt)) * time.Millisecond
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
		}

		reqCtx, cancel := context.WithTimeout(ctx, deliveryTimeout)
		httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, sub.record.WebhookURL, bytes.NewReader(payload))
		if err != nil {
			cancel()
			return err
		}
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		sig := ComputeStandardWebhookSignature(sub.signingSecret, msgID, ts, payload)
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("webhook-id", msgID)
		httpReq.Header.Set("webhook-timestamp", ts)
		httpReq.Header.Set("webhook-signature", sig)
		httpReq.Header.Set("X-MCP-Subscription-Id", sub.record.SubscriptionID)

		resp, err := m.httpClient.Do(httpReq)
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}
		lastErr = fmt.Errorf("receiver returned HTTP %d", resp.StatusCode)
	}
	return lastErr
}

// Unsubscribe stops an active webhook subscription and deletes its durable record.
func (m *SubscriptionManager) Unsubscribe(ctx context.Context, subscriptionID string) bool {
	m.mu.Lock()
	sub, exists := m.subs[subscriptionID]
	if exists {
		delete(m.subs, subscriptionID)
	}
	m.mu.Unlock()

	if !exists {
		return false
	}
	sub.cancel()
	if m.store != nil {
		_ = m.store.DeleteSubscription(ctx, subscriptionID)
	}
	return true
}

// ActiveCount returns the number of active webhook subscriptions.
func (m *SubscriptionManager) ActiveCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.subs)
}

// Close cancels all active background webhook dispatchers.
func (m *SubscriptionManager) Close() {
	m.mu.Lock()
	subs := make([]*activeSubscription, 0, len(m.subs))
	for id, sub := range m.subs {
		subs = append(subs, sub)
		delete(m.subs, id)
	}
	m.mu.Unlock()

	for _, sub := range subs {
		sub.cancel()
	}
}

// HandleEventarcCloudEvent accepts Google Cloud Eventarc Firestore CloudEvents
// (google.cloud.firestore.document.v1.written) and forwards matching events to active
// webhook subscribers. This enables scale-to-zero Cloud Run deployments where Eventarc
// delivers Firestore mutations instead of holding long-lived gRPC Watch streams.
func (m *SubscriptionManager) HandleEventarcCloudEvent(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		http.Error(w, "invalid JSON payload", http.StatusBadRequest)
		return
	}

	ceID := r.Header.Get("ce-id")
	if ceID == "" {
		if v, ok := payload["id"].(string); ok && v != "" {
			ceID = v
		} else {
			ceID = "ce_" + strings.ReplaceAll(uuid.New().String(), "-", "")[:12]
		}
	}
	ceType := r.Header.Get("ce-type")
	if ceType == "" {
		ceType, _ = payload["type"].(string)
	}
	ceDocument := r.Header.Get("ce-document")
	if ceDocument == "" {
		ceDocument, _ = payload["document"].(string)
	}
	eventName, _ := payload["eventName"].(string)

	m.mu.RLock()
	targets := make([]*activeSubscription, 0, len(m.subs))
	for _, sub := range m.subs {
		if eventName == "" || sub.record.EventName == eventName {
			targets = append(targets, sub)
		}
	}
	m.mu.RUnlock()

	delivered := 0
	for _, sub := range targets {
		occ := Occurrence{
			EventID:   ceID,
			Name:      sub.record.EventName,
			Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
			Cursor:    ceID,
			Data: map[string]any{
				"source":     "eventarc",
				"ceType":     ceType,
				"document":   ceDocument,
				"cloudEvent": payload,
			},
		}
		if err := m.deliverOccurrence(r.Context(), sub, occ); err == nil {
			delivered++
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":    "accepted",
		"ceId":      ceID,
		"delivered": delivered,
	})
}
