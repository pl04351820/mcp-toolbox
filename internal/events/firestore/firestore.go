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
	"fmt"
	"strings"
	"time"

	firestoreapi "cloud.google.com/go/firestore"
	"github.com/goccy/go-yaml"
	"github.com/googleapis/mcp-toolbox/internal/events"
	"github.com/googleapis/mcp-toolbox/internal/sources"
	fssrc "github.com/googleapis/mcp-toolbox/internal/sources/firestore"
	"github.com/googleapis/mcp-toolbox/internal/util/parameters"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	StreamEventType   = "firestore-stream-event"
	DocumentEventType = "firestore-document-event"

	defaultPollLimit      = 100
	defaultRetentionHours = 168
)

func init() {
	if !events.Register(StreamEventType, newStreamEventConfig) {
		panic(fmt.Sprintf("event type %q already registered", StreamEventType))
	}
	if !events.Register(DocumentEventType, newDocumentEventConfig) {
		panic(fmt.Sprintf("event type %q already registered", DocumentEventType))
	}
}

type compatibleSource interface {
	FirestoreClient() *firestoreapi.Client
}

// StreamEventConfig configures a Durable Stream MCP event backed by a Firestore event
// log subcollection ({streamCollection}/{stream_id}/events/{event_id}) and a doorbell
// head document ({doorbellCollection}/{stream_id}).
type StreamEventConfig struct {
	Name               string                `yaml:"name" validate:"required"`
	Type               string                `yaml:"type" validate:"required"`
	Source             string                `yaml:"source" validate:"required"`
	Description        string                `yaml:"description"`
	StreamCollection   string                `yaml:"streamCollection" validate:"required"`
	DoorbellCollection string                `yaml:"doorbellCollection"`
	RetentionHours     int                   `yaml:"retentionHours"`
	Parameters         parameters.Parameters `yaml:"parameters"`
}

var _ events.EventConfig = StreamEventConfig{}

func newStreamEventConfig(ctx context.Context, name string, decoder *yaml.Decoder) (events.EventConfig, error) {
	actual := StreamEventConfig{Name: name}
	if err := decoder.DecodeContext(ctx, &actual); err != nil {
		return nil, err
	}
	return actual, nil
}

func (c StreamEventConfig) EventConfigType() string {
	return StreamEventType
}

func (c StreamEventConfig) GetSourceName() string {
	return c.Source
}

func (c StreamEventConfig) Initialize(_ context.Context, s sources.Source) (events.Event, error) {
	fsSource, ok := s.(compatibleSource)
	if !ok {
		return nil, fmt.Errorf("invalid source for %q event: source %q is not a Firestore source", c.Type, c.Source)
	}
	if c.StreamCollection == "" {
		return nil, fmt.Errorf("streamCollection is required for event %q", c.Name)
	}
	doorbellColl := c.DoorbellCollection
	if doorbellColl == "" {
		doorbellColl = c.StreamCollection
	}
	retentionHours := c.RetentionHours
	if retentionHours <= 0 {
		retentionHours = defaultRetentionHours
	}
	params := c.Parameters
	if len(params) == 0 {
		params = parameters.Parameters{
			parameters.NewStringParameter("stream_id", "Identifier of the Firestore durable stream (e.g., task-42)"),
		}
	}
	return &StreamEvent{
		cfg:                c,
		client:             fsSource.FirestoreClient(),
		doorbellCollection: doorbellColl,
		retentionHours:     retentionHours,
		params:             params,
	}, nil
}

// StreamEvent implements events.Event using a Firestore Watch doorbell paired with
// monotonic delta reads from the immutable event subcollection.
type StreamEvent struct {
	cfg                StreamEventConfig
	client             *firestoreapi.Client
	doorbellCollection string
	retentionHours     int
	params             parameters.Parameters
}

var _ events.Event = (*StreamEvent)(nil)

func (e *StreamEvent) Name() string                      { return e.cfg.Name }
func (e *StreamEvent) EventType() string                 { return StreamEventType }
func (e *StreamEvent) SourceName() string                { return e.cfg.Source }
func (e *StreamEvent) Parameters() parameters.Parameters { return e.params }

func (e *StreamEvent) Manifest() events.Manifest {
	return events.Manifest{
		Name:           e.cfg.Name,
		Description:    e.cfg.Description,
		InputSchema:    events.BuildInputSchema(e.params),
		DeliveryModes:  []string{events.DeliveryModeStream, events.DeliveryModePoll, events.DeliveryModeWebhook, events.DeliveryModeChannel},
		SupportsReplay: true,
		Annotations: map[string]any{
			"firestore.streamCollection":   e.cfg.StreamCollection,
			"firestore.doorbellCollection": e.doorbellCollection,
			"firestore.retentionHours":     e.retentionHours,
		},
	}
}

func validateDocSegment(seg string) error {
	if seg == "" || strings.Contains(seg, "/") || seg == "." || seg == ".." {
		return fmt.Errorf("invalid Firestore document ID %q", seg)
	}
	return nil
}

func resolveStreamID(args map[string]any) (string, error) {
	if args == nil {
		return "", fmt.Errorf("missing required argument 'stream_id'")
	}
	raw, ok := args["stream_id"]
	if !ok {
		return "", fmt.Errorf("missing required argument 'stream_id'")
	}
	streamID, ok := raw.(string)
	if !ok || streamID == "" {
		return "", fmt.Errorf("argument 'stream_id' must be a non-empty string")
	}
	if err := validateDocSegment(streamID); err != nil {
		return "", err
	}
	return streamID, nil
}

func (e *StreamEvent) doorbellRef(streamID string) *firestoreapi.DocumentRef {
	return e.client.Collection(e.doorbellCollection).Doc(streamID)
}

func (e *StreamEvent) eventsCollection(streamID string) *firestoreapi.CollectionRef {
	return e.client.Collection(e.cfg.StreamCollection).Doc(streamID).Collection("events")
}

// Poll returns ordered events strictly after cursor. If cursor predates the stream's
// min_retained_event_id floor, Truncated is set to true and retained events are returned.
func (e *StreamEvent) Poll(ctx context.Context, args map[string]any, cursor string, limit int) (events.PollResult, error) {
	streamID, err := resolveStreamID(args)
	if err != nil {
		return events.PollResult{}, err
	}
	if limit <= 0 {
		limit = defaultPollLimit
	}

	truncated := false
	doorbellSnap, err := e.doorbellRef(streamID).Get(ctx)
	if err != nil {
		if status.Code(err) != codes.NotFound {
			return events.PollResult{}, fmt.Errorf("failed to read stream doorbell %q: %w", streamID, err)
		}
	} else if doorbellSnap.Exists() && cursor != "" {
		if minRetained, ok := doorbellSnap.Data()["min_retained_event_id"].(string); ok && minRetained != "" && cursor < minRetained {
			truncated = true
		}
	}

	q := e.eventsCollection(streamID).OrderBy("event_id", firestoreapi.Asc)
	if cursor != "" && !truncated {
		q = q.Where("event_id", ">", cursor)
	}
	q = q.Limit(limit)

	docs, err := q.Documents(ctx).GetAll()
	if err != nil {
		return events.PollResult{}, fmt.Errorf("failed to query stream events for %q: %w", streamID, err)
	}

	occurrences := make([]events.Occurrence, 0, len(docs))
	nextCursor := cursor
	for _, doc := range docs {
		occ := docToStreamOccurrence(e.cfg.Name, streamID, doc)
		occurrences = append(occurrences, occ)
		nextCursor = occ.Cursor
	}

	return events.PollResult{
		Events:     occurrences,
		NextCursor: nextCursor,
		Truncated:  truncated,
	}, nil
}

// Stream catches up from cursor (when provided), then attaches a real Firestore Watch
// listener on the doorbell document and reads only new delta events on each wakeup.
func (e *StreamEvent) Stream(ctx context.Context, args map[string]any, cursor string, emit func(events.Occurrence) error) error {
	streamID, err := resolveStreamID(args)
	if err != nil {
		return err
	}

	lastCursor := cursor

	if lastCursor != "" {
		// Replay all events strictly after the client's resume cursor first.
		for {
			res, err := e.Poll(ctx, args, lastCursor, defaultPollLimit)
			if err != nil {
				return err
			}
			for _, occ := range res.Events {
				if err := emit(occ); err != nil {
					return err
				}
				lastCursor = occ.Cursor
			}
			if len(res.Events) < defaultPollLimit {
				break
			}
		}
	} else {
		// No cursor supplied: start tailing from the current doorbell head so existing
		// historical events are not replayed unexpectedly.
		if snap, err := e.doorbellRef(streamID).Get(ctx); err == nil && snap.Exists() {
			if headID, ok := snap.Data()["last_event_id"].(string); ok {
				lastCursor = headID
			}
		}
	}

	// Open real Firestore Watch on the doorbell document. Even if multiple writes coalesce
	// into a single Watch snapshot, we perform a monotonic delta read on events > lastCursor.
	snapIter := e.doorbellRef(streamID).Snapshots(ctx)
	defer snapIter.Stop()

	for {
		snap, err := snapIter.Next()
		if err != nil {
			if ctx.Err() != nil || err == iterator.Done || status.Code(err) == codes.Canceled {
				return nil
			}
			return fmt.Errorf("firestore watch on doorbell %q failed: %w", streamID, err)
		}
		if !snap.Exists() {
			continue
		}
		headID, _ := snap.Data()["last_event_id"].(string)
		if headID == "" || (lastCursor != "" && headID <= lastCursor) {
			continue
		}

		for {
			res, err := e.Poll(ctx, args, lastCursor, defaultPollLimit)
			if err != nil {
				return err
			}
			for _, occ := range res.Events {
				if err := emit(occ); err != nil {
					return err
				}
				lastCursor = occ.Cursor
			}
			if len(res.Events) < defaultPollLimit || lastCursor >= headID {
				break
			}
		}
	}
}

func docToStreamOccurrence(eventName, streamID string, doc *firestoreapi.DocumentSnapshot) events.Occurrence {
	raw := fssrc.FirestoreValueToJSON(doc.Data())
	dataMap, _ := raw.(map[string]any)
	if dataMap == nil {
		dataMap = make(map[string]any)
	}
	eventID, _ := dataMap["event_id"].(string)
	if eventID == "" {
		eventID = doc.Ref.ID
	}
	ts, _ := dataMap["timestamp"].(string)
	if ts == "" {
		if !doc.CreateTime.IsZero() {
			ts = doc.CreateTime.UTC().Format(time.RFC3339Nano)
		} else {
			ts = time.Now().UTC().Format(time.RFC3339Nano)
		}
	}
	dataMap["stream_id"] = streamID
	return events.Occurrence{
		EventID:   eventID,
		Name:      eventName,
		Timestamp: ts,
		Data:      dataMap,
		Cursor:    eventID,
	}
}

// DocumentEventConfig configures a live Firestore document or collection Watch event.
type DocumentEventConfig struct {
	Name           string                `yaml:"name" validate:"required"`
	Type           string                `yaml:"type" validate:"required"`
	Source         string                `yaml:"source" validate:"required"`
	Description    string                `yaml:"description"`
	CollectionPath string                `yaml:"collectionPath"`
	DocumentPath   string                `yaml:"documentPath"`
	Parameters     parameters.Parameters `yaml:"parameters"`
}

var _ events.EventConfig = DocumentEventConfig{}

func newDocumentEventConfig(ctx context.Context, name string, decoder *yaml.Decoder) (events.EventConfig, error) {
	actual := DocumentEventConfig{Name: name}
	if err := decoder.DecodeContext(ctx, &actual); err != nil {
		return nil, err
	}
	return actual, nil
}

func (c DocumentEventConfig) EventConfigType() string {
	return DocumentEventType
}

func (c DocumentEventConfig) GetSourceName() string {
	return c.Source
}

func (c DocumentEventConfig) Initialize(_ context.Context, s sources.Source) (events.Event, error) {
	fsSource, ok := s.(compatibleSource)
	if !ok {
		return nil, fmt.Errorf("invalid source for %q event: source %q is not a Firestore source", c.Type, c.Source)
	}
	if c.CollectionPath == "" && c.DocumentPath == "" {
		return nil, fmt.Errorf("either collectionPath or documentPath is required for event %q", c.Name)
	}
	return &DocumentEvent{
		cfg:    c,
		client: fsSource.FirestoreClient(),
	}, nil
}

// DocumentEvent implements live Firestore Watch over a collection or single document.
type DocumentEvent struct {
	cfg    DocumentEventConfig
	client *firestoreapi.Client
}

var _ events.Event = (*DocumentEvent)(nil)

func (e *DocumentEvent) Name() string                      { return e.cfg.Name }
func (e *DocumentEvent) EventType() string                 { return DocumentEventType }
func (e *DocumentEvent) SourceName() string                { return e.cfg.Source }
func (e *DocumentEvent) Parameters() parameters.Parameters { return e.cfg.Parameters }

func (e *DocumentEvent) Manifest() events.Manifest {
	ann := map[string]any{}
	if e.cfg.CollectionPath != "" {
		ann["firestore.collectionPath"] = e.cfg.CollectionPath
	}
	if e.cfg.DocumentPath != "" {
		ann["firestore.documentPath"] = e.cfg.DocumentPath
	}
	return events.Manifest{
		Name:           e.cfg.Name,
		Description:    e.cfg.Description,
		InputSchema:    events.BuildInputSchema(e.cfg.Parameters),
		DeliveryModes:  []string{events.DeliveryModeStream, events.DeliveryModePoll, events.DeliveryModeWebhook, events.DeliveryModeChannel},
		SupportsReplay: false,
		Annotations:    ann,
	}
}

func substitutePath(template string, args map[string]any) (string, error) {
	out := template
	for k, v := range args {
		s := fmt.Sprintf("%v", v)
		if err := validateDocSegment(s); err != nil {
			return "", fmt.Errorf("invalid path argument %q: %w", k, err)
		}
		out = strings.ReplaceAll(out, "{"+k+"}", s)
	}
	if strings.Contains(out, "{") || strings.Contains(out, "}") {
		return "", fmt.Errorf("unresolved template placeholder in Firestore path %q", out)
	}
	return out, nil
}

// Poll returns current document snapshots. Because raw documents do not preserve an
// immutable history log, supplying a non-empty cursor signals truncated=true.
func (e *DocumentEvent) Poll(ctx context.Context, args map[string]any, cursor string, limit int) (events.PollResult, error) {
	if limit <= 0 {
		limit = defaultPollLimit
	}
	truncated := cursor != ""

	if e.cfg.DocumentPath != "" {
		docPath, err := substitutePath(e.cfg.DocumentPath, args)
		if err != nil {
			return events.PollResult{}, err
		}
		snap, err := e.client.Doc(docPath).Get(ctx)
		if err != nil {
			if status.Code(err) == codes.NotFound {
				return events.PollResult{Events: []events.Occurrence{}, NextCursor: cursor, Truncated: truncated}, nil
			}
			return events.PollResult{}, err
		}
		occ := docSnapshotToOccurrence(e.cfg.Name, "snapshot", snap)
		return events.PollResult{
			Events:     []events.Occurrence{occ},
			NextCursor: occ.Cursor,
			Truncated:  truncated,
		}, nil
	}

	collPath, err := substitutePath(e.cfg.CollectionPath, args)
	if err != nil {
		return events.PollResult{}, err
	}
	docs, err := e.client.Collection(collPath).Limit(limit).Documents(ctx).GetAll()
	if err != nil {
		return events.PollResult{}, fmt.Errorf("failed to poll collection %q: %w", collPath, err)
	}
	occurrences := make([]events.Occurrence, 0, len(docs))
	nextCursor := cursor
	for _, doc := range docs {
		occ := docSnapshotToOccurrence(e.cfg.Name, "snapshot", doc)
		occurrences = append(occurrences, occ)
		nextCursor = occ.Cursor
	}
	return events.PollResult{
		Events:     occurrences,
		NextCursor: nextCursor,
		Truncated:  truncated,
	}, nil
}

// Stream opens a live Firestore Watch stream on the configured collection or document.
func (e *DocumentEvent) Stream(ctx context.Context, args map[string]any, _ string, emit func(events.Occurrence) error) error {
	if e.cfg.DocumentPath != "" {
		docPath, err := substitutePath(e.cfg.DocumentPath, args)
		if err != nil {
			return err
		}
		snapIter := e.client.Doc(docPath).Snapshots(ctx)
		defer snapIter.Stop()
		first := true
		for {
			snap, err := snapIter.Next()
			if err != nil {
				if ctx.Err() != nil || err == iterator.Done || status.Code(err) == codes.Canceled {
					return nil
				}
				return fmt.Errorf("firestore watch on document %q failed: %w", docPath, err)
			}
			if first {
				first = false
				continue
			}
			changeType := "modified"
			if !snap.Exists() {
				changeType = "removed"
			}
			if err := emit(docSnapshotToOccurrence(e.cfg.Name, changeType, snap)); err != nil {
				return err
			}
		}
	}

	collPath, err := substitutePath(e.cfg.CollectionPath, args)
	if err != nil {
		return err
	}
	snapIter := e.client.Collection(collPath).Snapshots(ctx)
	defer snapIter.Stop()
	first := true
	for {
		qSnap, err := snapIter.Next()
		if err != nil {
			if ctx.Err() != nil || err == iterator.Done || status.Code(err) == codes.Canceled {
				return nil
			}
			return fmt.Errorf("firestore watch on collection %q failed: %w", collPath, err)
		}
		if first {
			first = false
			continue
		}
		for _, ch := range qSnap.Changes {
			var changeType string
			switch ch.Kind {
			case firestoreapi.DocumentAdded:
				changeType = "added"
			case firestoreapi.DocumentModified:
				changeType = "modified"
			case firestoreapi.DocumentRemoved:
				changeType = "removed"
			default:
				changeType = "changed"
			}
			if err := emit(docSnapshotToOccurrence(e.cfg.Name, changeType, ch.Doc)); err != nil {
				return err
			}
		}
	}
}

func docSnapshotToOccurrence(eventName, changeType string, snap *firestoreapi.DocumentSnapshot) events.Occurrence {
	ts := snap.UpdateTime
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	tsStr := ts.UTC().Format(time.RFC3339Nano)
	var docData any
	if snap.Exists() {
		docData = fssrc.FirestoreValueToJSON(snap.Data())
	}
	return events.Occurrence{
		EventID:   fmt.Sprintf("%s@%d", snap.Ref.ID, ts.UnixNano()),
		Name:      eventName,
		Timestamp: tsStr,
		Cursor:    tsStr,
		Data: map[string]any{
			"changeType":   changeType,
			"documentId":   snap.Ref.ID,
			"documentPath": snap.Ref.Path,
			"exists":       snap.Exists(),
			"document":     docData,
		},
	}
}

// SubscriptionStore persists MCP webhook subscriptions in a Firestore collection.
type SubscriptionStore struct {
	client     *firestoreapi.Client
	collection string
}

var _ events.SubscriptionStore = (*SubscriptionStore)(nil)

// NewSubscriptionStore creates a Firestore-backed subscription metadata store.
func NewSubscriptionStore(client *firestoreapi.Client, collection string) *SubscriptionStore {
	if collection == "" {
		collection = "_mcp_event_subscriptions"
	}
	return &SubscriptionStore{client: client, collection: collection}
}

func (s *SubscriptionStore) SaveSubscription(ctx context.Context, rec events.SubscriptionRecord) error {
	_, err := s.client.Collection(s.collection).Doc(rec.SubscriptionID).Set(ctx, map[string]any{
		"subscription_id": rec.SubscriptionID,
		"event_name":      rec.EventName,
		"arguments":       rec.Arguments,
		"webhook_url":     rec.WebhookURL,
		"cursor":          rec.Cursor,
		"refresh_before":  rec.RefreshBefore,
		"expires_at":      rec.ExpiresAt,
		"created_at":      rec.CreatedAt,
	})
	return err
}

func (s *SubscriptionStore) UpdateCursor(ctx context.Context, subscriptionID, cursor string) error {
	_, err := s.client.Collection(s.collection).Doc(subscriptionID).Set(ctx, map[string]any{
		"cursor":     cursor,
		"updated_at": time.Now().UTC(),
	}, firestoreapi.MergeAll)
	return err
}

func (s *SubscriptionStore) DeleteSubscription(ctx context.Context, subscriptionID string) error {
	_, err := s.client.Collection(s.collection).Doc(subscriptionID).Delete(ctx)
	return err
}
