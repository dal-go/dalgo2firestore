package dalgo2firestore

import (
	"context"
	"errors"
	"fmt"

	"cloud.google.com/go/firestore"
	"github.com/dal-go/dalgo/dal"
	dalrecord "github.com/dal-go/record"
)

var runFirestoreTransaction = func(client *firestore.Client, ctx context.Context, f func(context.Context, *firestore.Transaction) error, opts ...firestore.TransactionOption) error {
	return client.RunTransaction(ctx, f, opts...)
}

func (db database) RunReadonlyTransaction(ctx context.Context, f dal.ROTxWorker, options ...dal.TransactionOption) (err error) {
	started := debugStart()
	options = append(options, dal.TxWithReadonly())
	firestoreTxOptions := createFirestoreTransactionOptions(options)
	err = runFirestoreTransaction(db.client, ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		return f(ctx, transaction{db: db, tx: tx, QueryExecutor: db.transactionQueryExecutor(tx)})
	}, firestoreTxOptions...)
	logOperation(ctx, "RunReadonlyTransaction", started, err == nil)
	return
}

func (db database) RunReadwriteTransaction(ctx context.Context, f dal.RWTxWorker, options ...dal.TransactionOption) (err error) {
	started := debugStart()
	firestoreTxOptions := createFirestoreTransactionOptions(options)
	err = runFirestoreTransaction(db.client, ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		return f(ctx, transaction{db: db, tx: tx, QueryExecutor: db.transactionQueryExecutor(tx)})
	}, firestoreTxOptions...)
	// A transactional write is BUFFERED: firestore.Transaction.Create queues the
	// write and returns nil, so a duplicate key is not reported by tx.Insert at
	// all — the AlreadyExists status surfaces here, out of the commit performed
	// by RunTransaction. Classifying only inside insert() therefore misses every
	// transactional insert, which is exactly what the shared dalgo conformance
	// check caught: its duplicate-insert case runs inside a transaction.
	if isAlreadyExists(err) {
		err = fmt.Errorf("%w: %w", dalrecord.ErrRecordExists, err)
	}
	logOperation(ctx, "RunReadwriteTransaction", started, err == nil)
	return err
}

// transactionQueryExecutor retains the SDK transaction for every query read.
// Reusing db.QueryExecutor would run queries outside the transaction snapshot
// and omit both its transaction selector and SDK read-after-write protection.
func (db database) transactionQueryExecutor(tx *firestore.Transaction) dal.QueryExecutor {
	return queryExecutor{getRecordsReader: func(ctx context.Context, query dal.Query) (dal.RecordsReader, error) {
		return newFirestoreReader(ctx, db.client, query, tx)
	}}
}

func createFirestoreTransactionOptions(opts []dal.TransactionOption) (options []firestore.TransactionOption) {
	to := dal.NewTransactionOptions(opts...)
	if to.IsReadonly() {
		options = append(options, firestore.ReadOnly)
	}
	if attempts := to.Attempts(); attempts > 0 {
		options = append(options, firestore.MaxAttempts(attempts))
	}
	return
}

var _ dal.Transaction = (*transaction)(nil)
var _ dal.ReadwriteTransaction = (*transaction)(nil)

type transaction struct {
	db      database
	tx      *firestore.Transaction
	options dal.TransactionOptions
	dal.QueryExecutor
}

// setInFirestoreTransaction is a seam for tests. Transaction.Set only queues a
// write locally; the enclosing Client.RunTransaction performs the commit and
// reports any commit error to its caller.
var setInFirestoreTransaction = func(tx *firestore.Transaction, doc *firestore.DocumentRef, data interface{}) error {
	return tx.Set(doc, data)
}

var createInFirestoreTransaction = func(tx *firestore.Transaction, docRef *firestore.DocumentRef, data interface{}) error {
	return tx.Create(docRef, data)
}

var deleteInFirestoreTransaction = func(tx *firestore.Transaction, docRef *firestore.DocumentRef) error {
	return tx.Delete(docRef)
}

var getInFirestoreTransaction = func(tx *firestore.Transaction, docRef *firestore.DocumentRef) (*firestore.DocumentSnapshot, error) {
	return tx.Get(docRef)
}

var getAllInFirestoreTransaction = func(tx *firestore.Transaction, docRefs []*firestore.DocumentRef) ([]*firestore.DocumentSnapshot, error) {
	return tx.GetAll(docRefs)
}

var updateInFirestoreTransaction = func(tx *firestore.Transaction, docRef *firestore.DocumentRef, updates []firestore.Update, preconditions ...firestore.Precondition) error {
	return tx.Update(docRef, updates, preconditions...)
}

func (tx transaction) ID() string {
	return ""
}

func (tx transaction) Options() dal.TransactionOptions {
	return tx.options
}

func (tx transaction) Insert(ctx context.Context, record dalrecord.Record, opts ...dal.InsertOption) (err error) {
	started := debugStart()
	options := dal.NewInsertOptions(opts...)
	if options.IDGenerator() == nil {
		// Preserve historical transactional behavior: an incomplete key always gets
		// Firestore's native client-side auto-generated ID, even without
		// dal.WithAdapterGeneratedID. The ID is assigned to the dalgo key BEFORE
		// writing so the key reflects the stored document, and the write itself
		// goes through tx.tx.Create so it stays part of the transaction
		// (the previous CollectionRef.Add wrote outside the transaction).
		if key := record.Key(); key.ID == nil || key.ID == "" {
			key.ID = keyToCollectionRef(key, tx.db.client).NewDoc().ID
		}
	}
	err = insertWithOptions(ctx, tx.db, record, tx.create, options)
	logOperation(ctx, "tx.Insert", started, err == nil)
	return
}

// create adapts firestore.Transaction.Create to the createFunc signature.
// Transactional writes return no per-write result.
func (tx transaction) create(_ context.Context, docRef *firestore.DocumentRef, data interface{}) (*firestore.WriteResult, error) {
	return nil, createInFirestoreTransaction(tx.tx, docRef, data)
}

func (tx transaction) Upsert(ctx context.Context, record dalrecord.Record) error {
	return tx.Set(ctx, record)
}

func (tx transaction) getByDocRef(_ context.Context, dr *firestore.DocumentRef) (*firestore.DocumentSnapshot, error) {
	return getInFirestoreTransaction(tx.tx, dr)
}

func (tx transaction) Get(ctx context.Context, record dalrecord.Record) error {
	return getAndUnmarshal(ctx, record, tx.db.client, tx.getByDocRef)
}

func (tx transaction) Exists(ctx context.Context, key *dalrecord.Key) (exists bool, err error) {
	return existsByKey(ctx, key, tx.db.client, tx.getByDocRef)
}

func (tx transaction) Set(ctx context.Context, record dalrecord.Record) (err error) {
	started := debugStart()
	key := record.Key()
	dr := keyToDocRef(key, tx.db.client)
	record.SetError(nil) // Mark record as not having an error so record.Data()
	// does not panic on a freshly built (NewRecordWithData) record whose error
	// is still nil. Mirrors SetMulti below and the insert() path; without it
	// Set panics with "an attempt to access record data before it was retrieved
	// from database and SetError(error) called".
	err = setInFirestoreTransaction(tx.tx, dr, record.Data())
	logOperation(ctx, "tx.Set", started, err == nil)
	return err
}

func (tx transaction) Delete(ctx context.Context, key *dalrecord.Key) (err error) {
	started := debugStart()
	dr := keyToDocRef(key, tx.db.client)
	err = deleteInFirestoreTransaction(tx.tx, dr)
	logOperation(ctx, "tx.Delete", started, err == nil)
	return
}

func (tx transaction) GetMulti(ctx context.Context, records []dalrecord.Record) error {
	return getMulti(ctx, records, "tx", tx.db.client,
		func(_ context.Context, drs []*firestore.DocumentRef) ([]*firestore.DocumentSnapshot, error) {
			return getAllInFirestoreTransaction(tx.tx, drs)
		},
	)
}

func getMulti(
	ctx context.Context,
	records []dalrecord.Record,
	caller string,
	client *firestore.Client,
	getAll func(ctx context.Context, drs []*firestore.DocumentRef) ([]*firestore.DocumentSnapshot, error),
) (err error) {
	started := debugStart()
	defer func() { logBatchOperation(ctx, caller+".GetMulti", len(records), started, err == nil) }()
	dr := make([]*firestore.DocumentRef, len(records))
	for i, r := range records {
		dr[i] = keyToDocRef(r.Key(), client)
	}

	var ds []*firestore.DocumentSnapshot
	if ds, err = getAll(ctx, dr); err != nil {
		return fmt.Errorf("failed to getFirestore %d records by keys: %w", len(records), err)
	}

	var errs []error
	for i, d := range ds {
		if err = docSnapshotToRecord(d, records[i], dataTo); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		err = fmt.Errorf(caller+".getMulti() failed to getFirestore %d out of %d records requested by keys: %w", len(errs), len(records), errors.Join(errs...))
	}

	return err
}

func (tx transaction) SetMulti(ctx context.Context, records []dalrecord.Record) (err error) {
	started := debugStart()
	for _, record := range records { // TODO: can we do this in parallel?
		doc := keyToDocRef(record.Key(), tx.db.client)
		record.SetError(nil) // Mark record as not having an error
		// Queue this write on the active Firestore transaction. Calling
		// DocumentRef.Set here would perform an independent write outside the
		// transaction, so an aborted transaction could be falsely reported as a
		// successful DAL transaction.
		err = setInFirestoreTransaction(tx.tx, doc, record.Data())
		if err != nil {
			record.SetError(err)
			break
		}
	}
	logBatchOperation(ctx, "tx.SetMulti", len(records), started, err == nil)
	return err
}

func (tx transaction) DeleteMulti(ctx context.Context, keys []*dalrecord.Key) (err error) {
	started := debugStart()
	for _, k := range keys {
		dr := keyToDocRef(k, tx.db.client)
		if err = deleteInFirestoreTransaction(tx.tx, dr); err != nil {
			err = fmt.Errorf("failed to deleteByDocRef record: %w", err)
			break
		}
	}
	logBatchOperation(ctx, "tx.DeleteMulti", len(keys), started, err == nil)
	return nil
}

func (tx transaction) InsertMulti(ctx context.Context, records []dalrecord.Record, opts ...dal.InsertOption) (err error) {
	started := debugStart()
	err = insertMulti(ctx, tx.db, records, tx.create, opts...)
	logBatchOperation(ctx, "tx.InsertMulti", len(records), started, err == nil)
	return
}
