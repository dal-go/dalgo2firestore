package dalgo2firestore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"cloud.google.com/go/firestore"
	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/record"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTransactionDebugOmitsMissingKeyAndCallbackError(t *testing.T) {
	const privateKey = "fixture-private-tx-document"
	const privatePath = "fixture-private-tx-parent"
	ctx := t.Context()
	db := NewDatabase("debug-fixture", &firestore.Client{})
	rec := record.NewRecordWithData(record.NewKeyWithID(privatePath, privateKey), map[string]any{})
	logs := captureDebugLogs(t, privateKey, privatePath)
	origRun, origGet := runFirestoreTransaction, getInFirestoreTransaction
	t.Cleanup(func() { runFirestoreTransaction, getInFirestoreTransaction = origRun, origGet })
	runFirestoreTransaction = func(_ *firestore.Client, ctx context.Context, f func(context.Context, *firestore.Transaction) error, _ ...firestore.TransactionOption) error {
		return f(ctx, nil)
	}
	notFound := status.Error(codes.NotFound, privatePath+"/"+privateKey)
	getInFirestoreTransaction = func(*firestore.Transaction, *firestore.DocumentRef) (*firestore.DocumentSnapshot, error) {
		return nil, notFound
	}
	read := func(ctx context.Context, getter dal.Getter) error {
		_, err := GetWithSnapshotTimes(ctx, getter, rec)
		return err
	}
	for _, mode := range []struct {
		operation string
		run       func() error
	}{
		{"RunReadonlyTransaction", func() error {
			return db.RunReadonlyTransaction(ctx, func(ctx context.Context, tx dal.ReadTransaction) error { return read(ctx, tx) })
		}},
		{"RunReadwriteTransaction", func() error {
			return db.RunReadwriteTransaction(ctx, func(ctx context.Context, tx dal.ReadwriteTransaction) error { return read(ctx, tx) })
		}},
	} {
		err := mode.run()
		var missing dal.ErrNotFoundByKey
		if !record.IsNotFound(err) || !errors.As(err, &missing) || missing.Key() != rec.Key() || !strings.Contains(missing.Cause().Error(), notFound.Error()) {
			t.Fatalf("%s changed the returned error: %v", mode.operation, err)
		}
		if rec.Exists() {
			t.Fatalf("%s changed the record's missing state", mode.operation)
		}
	}
	for _, want := range []string{"getAndUnmarshal", "RunReadonlyTransaction", "getAndUnmarshal", "RunReadwriteTransaction"} {
		checkDebugLog(t, logs, want, false)
	}
}

func TestWriteAndBatchDebugOmitsKeysAndErrors(t *testing.T) {
	const privateKey = "fixture-private-batch-document"
	const privatePath = "fixture-private-batch-parent"
	const privateMessage = "fixture-private-backend-error"
	reported := errors.New(privateMessage)
	logs := captureDebugLogs(t, privateKey, privatePath, privateMessage)
	installDebugFixtures(t, reported)
	ctx := t.Context()
	db := database{client: &firestore.Client{}}
	tx := transaction{db: db}
	key := record.NewKeyWithID(privatePath, privateKey)
	rec := record.NewRecordWithData(key, map[string]any{})
	keys := []*record.Key{key}
	records := []record.Record{rec}

	for _, test := range []struct {
		operation string
		run       func() error
	}{
		{"db.Insert", func() error { return db.Insert(ctx, rec) }},
		{"db.Set", func() error { return db.Set(ctx, rec) }},
		{"db.Delete", func() error { return db.Delete(ctx, key) }},
		{"db.InsertMulti(count=1)", func() error { return db.InsertMulti(ctx, records) }},
		{"db.SetMulti(count=1)", func() error { return db.SetMulti(ctx, records) }},
		{"db.DeleteMulti(count=1)", func() error { return db.DeleteMulti(ctx, keys) }},
		{"db.GetMulti(count=1)", func() error { return db.GetMulti(ctx, records) }},
		{"tx.Insert", func() error { return tx.Insert(ctx, rec) }},
		{"tx.Set", func() error { return tx.Set(ctx, rec) }},
		{"tx.Delete", func() error { return tx.Delete(ctx, key) }},
		{"tx.InsertMulti(count=1)", func() error { return tx.InsertMulti(ctx, records) }},
		{"tx.SetMulti(count=1)", func() error { return tx.SetMulti(ctx, records) }},
		{"tx.GetMulti(count=1)", func() error { return tx.GetMulti(ctx, records) }},
	} {
		if err := test.run(); !errors.Is(err, reported) {
			t.Fatalf("%s changed the returned error: %v", test.operation, err)
		}
		checkDebugLog(t, logs, test.operation, false)
	}
	// DeleteMulti historically returns nil while logging the failed operation.
	if err := tx.DeleteMulti(ctx, keys); err != nil {
		t.Fatal(err)
	}
	checkDebugLog(t, logs, "tx.DeleteMulti(count=1)", false)
}

func captureDebugLogs(t *testing.T, sentinels ...string) *[]string {
	t.Helper()
	var logs []string
	orig := Debugf
	t.Cleanup(func() { Debugf = orig })
	Debugf = func(_ context.Context, format string, args ...any) {
		message := fmt.Sprintf(format, args...)
		for _, sentinel := range sentinels {
			if strings.Contains(message, sentinel) {
				t.Errorf("debug output contains a private fixture value: %q", message)
			}
		}
		logs = append(logs, message)
	}
	return &logs
}

func checkDebugLog(t *testing.T, logs *[]string, operation string, success bool) {
	t.Helper()
	if len(*logs) == 0 {
		t.Fatalf("no debug message for %s", operation)
	}
	message := (*logs)[0]
	*logs = (*logs)[1:]
	if !strings.HasPrefix(message, operation+" completed in ") || !strings.HasSuffix(message, fmt.Sprintf("success: %t", success)) {
		t.Fatalf("unexpected debug message for %s: %q", operation, message)
	}
}

func installDebugFixtures(t *testing.T, failure error) {
	t.Helper()
	origCreate, origSet, origDelete := createNonTransactional, setFirestore, deleteByDocRef
	origBulk, origGetAll := newBulkWriter, getAllFirestore
	origTxCreate, origTxSet, origTxDelete, origTxGetAll := createInFirestoreTransaction, setInFirestoreTransaction, deleteInFirestoreTransaction, getAllInFirestoreTransaction
	t.Cleanup(func() {
		createNonTransactional, setFirestore, deleteByDocRef = origCreate, origSet, origDelete
		newBulkWriter, getAllFirestore = origBulk, origGetAll
		createInFirestoreTransaction, setInFirestoreTransaction = origTxCreate, origTxSet
		deleteInFirestoreTransaction, getAllInFirestoreTransaction = origTxDelete, origTxGetAll
	})
	failWrite := func(context.Context, *firestore.DocumentRef, any) (*firestore.WriteResult, error) {
		return nil, failure
	}
	createNonTransactional, setFirestore = failWrite, failWrite
	deleteByDocRef = func(context.Context, *firestore.DocumentRef) (*firestore.WriteResult, error) { return nil, failure }
	newBulkWriter = func(context.Context, database) bulkWriter { return mockBulkWriter{setErr: failure, deleteErr: failure} }
	getAllFirestore = func(context.Context, *firestore.Client, []*firestore.DocumentRef) ([]*firestore.DocumentSnapshot, error) {
		return nil, failure
	}
	failTxWrite := func(*firestore.Transaction, *firestore.DocumentRef, any) error { return failure }
	createInFirestoreTransaction, setInFirestoreTransaction = failTxWrite, failTxWrite
	deleteInFirestoreTransaction = func(*firestore.Transaction, *firestore.DocumentRef) error { return failure }
	getAllInFirestoreTransaction = func(*firestore.Transaction, []*firestore.DocumentRef) ([]*firestore.DocumentSnapshot, error) {
		return nil, failure
	}
}
