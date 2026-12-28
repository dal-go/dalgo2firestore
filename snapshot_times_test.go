package dalgo2firestore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	dalrecord "github.com/dal-go/record"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGetWithSnapshotTimes(t *testing.T) {
	client := &firestore.Client{}
	db := NewDatabase("snapshot-times", client)
	key := dalrecord.NewKeyWithID("c", "fixture")
	payload := &batchErrorCounter{}
	record := dalrecord.NewRecordWithData(key, payload)
	updateTime := time.Date(2026, 11, 5, 6, 7, 8, 9000, time.FixedZone("test offset", 3600))
	readTime := updateTime.Add(time.Second)
	snapshot := batchErrorSnapshot(client, "fixture", false)
	snapshot.UpdateTime, snapshot.ReadTime = updateTime, readTime

	originalGet := getByDocRef
	t.Cleanup(func() { getByDocRef = originalGet })
	reads := 0
	var readErr error
	var cancelAfterRead context.CancelFunc
	getByDocRef = func(_ context.Context, ref *firestore.DocumentRef) (*firestore.DocumentSnapshot, error) {
		reads++
		if ref.ID != "fixture" {
			t.Fatalf("unexpected document reference: %v", ref)
		}
		if cancelAfterRead != nil {
			cancelAfterRead()
		}
		return snapshot, readErr
	}

	ctx := t.Context()
	times, err := GetWithSnapshotTimes(ctx, db, record)
	if err != nil || times.UpdateTime != updateTime.UTC() || times.ReadTime != readTime.UTC() {
		t.Fatalf("GetWithSnapshotTimes returned %+v, %v", times, err)
	}
	if reads != 1 || payload.Count != 7 || payload.Owner != "fixture-owner" {
		t.Fatalf("want one read of the fixture, got %d reads and %+v", reads, payload)
	}
	if err := db.Get(ctx, record); err != nil || reads != 2 || payload.Count != 7 {
		t.Fatalf("ordinary Get returned %d reads, %+v, %v", reads, payload, err)
	}

	readErr = status.Error(codes.NotFound, "fixture missing")
	if times, err := GetWithSnapshotTimes(ctx, db, record); times != (SnapshotTimes{}) || !dalrecord.IsNotFound(err) || record.Exists() {
		t.Fatalf("missing Get returned %+v, %v", times, err)
	}
	readErr = nil
	malformed := batchErrorSnapshot(client, "fixture", true)
	malformed.UpdateTime, malformed.ReadTime = updateTime, readTime
	saved := snapshot
	snapshot = malformed
	if times, err := GetWithSnapshotTimes(ctx, db, record); times != (SnapshotTimes{}) || err == nil || !errors.Is(err, record.Error()) {
		t.Fatalf("decoding failure returned %+v, %v", times, err)
	}

	for _, missing := range []*firestore.DocumentSnapshot{{ReadTime: readTime}, nil} {
		snapshot = missing
		if times, err := GetWithSnapshotTimes(ctx, db, record); times != (SnapshotTimes{}) || !dalrecord.IsNotFound(err) || record.Exists() {
			t.Fatalf("missing snapshot with no transport error returned %+v, %v", times, err)
		}
	}
	snapshot = batchErrorSnapshot(client, "fixture", false)
	if times, err := GetWithSnapshotTimes(ctx, db, record); times != (SnapshotTimes{}) || err == nil {
		t.Fatalf("snapshot without timestamps returned %+v, %v", times, err)
	}
	snapshot = saved
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	beforeCanceledRead := reads
	if times, err := GetWithSnapshotTimes(canceled, db, record); times != (SnapshotTimes{}) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Get returned %+v, %v", times, err)
	}
	if reads != beforeCanceledRead {
		t.Fatal("an already canceled Get reached Firestore")
	}

	canceledDuringRead, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	cancelAfterRead = cancel
	if times, err := GetWithSnapshotTimes(canceledDuringRead, db, record); times != (SnapshotTimes{}) || !errors.Is(err, context.Canceled) || !errors.Is(record.Error(), context.Canceled) {
		t.Fatalf("Get canceled during read returned %+v, %v", times, err)
	}
	cancelAfterRead = nil
	if times, err := GetWithSnapshotTimes(ctx, db, record); times.UpdateTime != updateTime.UTC() || times.ReadTime != readTime.UTC() || err != nil || payload.Count != 7 {
		t.Fatalf("Get after failures returned %+v, %+v, %v", times, payload, err)
	}
}

func TestPointGetDebugOutputOmitsKeyAndError(t *testing.T) {
	const privateKey = "fixture-private-key"
	const privateError = "fixture-private-error"
	client := &firestore.Client{}
	db := NewDatabase("debug-fixture", client)
	record := dalrecord.NewRecordWithData(dalrecord.NewKeyWithID("c", privateKey), &batchErrorCounter{})
	snapshot := batchErrorSnapshot(client, privateKey, false)
	origGet, origDebug := getByDocRef, Debugf
	t.Cleanup(func() { getByDocRef, Debugf = origGet, origDebug })

	var messages []string
	Debugf = func(_ context.Context, format string, args ...any) {
		messages = append(messages, fmt.Sprintf(format, args...))
	}
	var readErr error
	getByDocRef = func(context.Context, *firestore.DocumentRef) (*firestore.DocumentSnapshot, error) {
		return snapshot, readErr
	}
	if err := db.Get(t.Context(), record); err != nil {
		t.Fatal(err)
	}
	readErr = status.Error(codes.PermissionDenied, privateError)
	if err := db.Get(t.Context(), record); !errors.Is(err, readErr) {
		t.Fatalf("unexpected Get error: %v", err)
	}
	if len(messages) != 2 || !strings.HasSuffix(messages[0], "success: true") || !strings.HasSuffix(messages[1], "success: false") {
		t.Fatalf("unexpected point Get debug messages: %q", messages)
	}
	for _, message := range messages {
		if strings.Contains(message, privateKey) || strings.Contains(message, privateError) {
			t.Fatalf("point Get debug output contains private information: %q", message)
		}
	}
}
