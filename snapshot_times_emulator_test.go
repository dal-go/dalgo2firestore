package dalgo2firestore_test

import (
	"context"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo2firestore"
	dalrecord "github.com/dal-go/record"
)

func TestGetWithSnapshotTimesEmulator(t *testing.T) {
	host := os.Getenv("FIRESTORE_EMULATOR_HOST")
	if host == "" {
		t.Skip("requires a disposable Firestore emulator")
	}
	address, _, err := net.SplitHostPort(host)
	if err != nil || address != "127.0.0.1" {
		t.Fatal("requires a loopback Firestore emulator at 127.0.0.1")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := firestore.NewClient(ctx, "demo-dalgo-snapshot")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	doc := client.Collection("snapshotTimes").NewDoc()
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := doc.Delete(cleanup); err != nil {
			t.Error(err)
		}
	})
	db := dalgo2firestore.NewDatabase("snapshot-times", client)
	key := dalrecord.NewKeyWithID("snapshotTimes", doc.ID)
	type item struct{ Count int64 }
	payload := &item{}
	record := dalrecord.NewRecordWithData(key, payload)
	put := func(count any) time.Time {
		t.Helper()
		result, err := doc.Set(ctx, map[string]any{"Count": count})
		if err != nil {
			t.Fatal(err)
		}
		return result.UpdateTime
	}
	check := func(ctx context.Context, getter dal.Getter, count int64, updateTime time.Time) {
		t.Helper()
		times, err := dalgo2firestore.GetWithSnapshotTimes(ctx, getter, record)
		if err != nil || payload.Count != count || !times.UpdateTime.Equal(updateTime) || times.ReadTime.Before(times.UpdateTime) || times.UpdateTime.Location() != time.UTC || times.ReadTime.Location() != time.UTC {
			t.Fatalf("Get Count=%d, times=%+v, err=%v. Want Count=%d, UpdateTime=%v and subsequent UTC ReadTime", payload.Count, times, err, count, updateTime)
		}
	}
	first := put(int64(1))
	check(ctx, db, 1, first)
	second := put(int64(2))
	if !second.After(first) {
		t.Fatalf("expected the new document version to have a later update time: %v then %v", first, second)
	}
	check(ctx, db, 2, second)
	if err := db.RunReadonlyTransaction(ctx, func(ctx context.Context, tx dal.ReadTransaction) error {
		check(ctx, tx, 2, second)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if times, err := dalgo2firestore.GetWithSnapshotTimes(canceled, tx, record); times != (dalgo2firestore.SnapshotTimes{}) || !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled transaction Get returned %+v, %v", times, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	abort := errors.New("test abort")
	if err := db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error {
		check(ctx, tx, 2, second)
		writeRecord := dalrecord.NewRecordWithData(key, &item{Count: 3})
		if err := tx.Set(ctx, writeRecord); err != nil {
			return err
		}
		// Firestore rejects new reads after a write was queued in the transaction.
		if times, err := dalgo2firestore.GetWithSnapshotTimes(ctx, tx, record); times != (dalgo2firestore.SnapshotTimes{}) || err == nil {
			t.Fatalf("transaction Get after write returned %+v, %v", times, err)
		}
		return abort
	}); !errors.Is(err, abort) {
		t.Fatalf("transaction returned %v, want %v", err, abort)
	}
	check(ctx, db, 2, second)

	put("invalid")
	if times, err := dalgo2firestore.GetWithSnapshotTimes(ctx, db, record); times != (dalgo2firestore.SnapshotTimes{}) || err == nil {
		t.Fatalf("Get of incompatible data returned %+v, %v", times, err)
	}
	if _, err := doc.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if times, err := dalgo2firestore.GetWithSnapshotTimes(ctx, db, record); times != (dalgo2firestore.SnapshotTimes{}) || !dalrecord.IsNotFound(err) {
		t.Fatalf("Get of missing document returned %+v, %v", times, err)
	}
	if err := db.RunReadonlyTransaction(ctx, func(ctx context.Context, tx dal.ReadTransaction) error {
		if times, err := dalgo2firestore.GetWithSnapshotTimes(ctx, tx, record); times != (dalgo2firestore.SnapshotTimes{}) || !dalrecord.IsNotFound(err) {
			t.Fatalf("transaction Get of missing document returned %+v, %v", times, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
