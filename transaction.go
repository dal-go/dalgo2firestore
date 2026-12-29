package dalgo2firestore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"cloud.google.com/go/firestore"
	"github.com/dal-go/dalgo/dal"
	dalrecord "github.com/dal-go/record"
)

var runFirestoreTransaction = func(client *firestore.Client, ctx context.Context, f func(context.Context, *firestore.Transaction) error, opts ...firestore.TransactionOption) error {
	return client.RunTransaction(ctx, f, opts...)
}

func (db database) RunReadonlyTransaction(ctx context.Context, f dal.ROTxWorker, options ...dal.TransactionOption) (err error) {
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
	options = append(options, dal.TxWithReadonly())
	firestoreTxOptions := createFirestoreTransactionOptions(options)
	err = runFirestoreTransaction(db.client, ctx, func(ctx context.Context, tx *firestore.Transaction) error {
		return f(ctx, transaction{db: db, tx: tx, QueryExecutor: db.transactionQueryExecutor(tx)})
	}, firestoreTxOptions...)
	if Debugf != nil {
		Debugf(ctx, "RunReadonlyTransaction() completed in %v, err: %v", time.Since(started), err)
	}
	return
}

func (db database) RunReadwriteTransaction(ctx context.Context, f dal.RWTxWorker, options ...dal.TransactionOption) (err error) {
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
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
	if Debugf != nil {
		Debugf(ctx, "RunReadwriteTransaction() completed in %v, err: %v", time.Since(started), err)
	}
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
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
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
	if Debugf != nil {
		Debugf(ctx, "tx.Insert(%v) completed in %v, err: %v", record.Key(), time.Since(started), err)
	}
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
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
	key := record.Key()
	dr := keyToDocRef(key, tx.db.client)
	record.SetError(nil) // Mark record as not having an error so record.Data()
	// does not panic on a freshly built (NewRecordWithData) record whose error
	// is still nil. Mirrors SetMulti below and the insert() path; without it
	// Set panics with "an attempt to access record data before it was retrieved
	// from database and SetError(error) called".
	err = setInFirestoreTransaction(tx.tx, dr, record.Data())
	if Debugf != nil {
		Debugf(ctx, "tx.Set(%v) completed in %v, err: %v", key, time.Since(started), err)
	}
	return err
}

func (tx transaction) Delete(ctx context.Context, key *dalrecord.Key) (err error) {
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
	dr := keyToDocRef(key, tx.db.client)
	err = deleteInFirestoreTransaction(tx.tx, dr)
	if Debugf != nil {
		Debugf(ctx, "tx.Delete(%v) completed in %v, err: %v", key, time.Since(started), err)
	}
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
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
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

	logMultiRecords(ctx, caller+".GetMulti", records, started, err)

	return err

}

func (tx transaction) SetMulti(ctx context.Context, records []dalrecord.Record) (err error) {
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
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
	logMultiRecords(ctx, "tx.SetMulti", records, started, err)
	return err
}

func (tx transaction) DeleteMulti(ctx context.Context, keys []*dalrecord.Key) (err error) {
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
	for _, k := range keys {
		dr := keyToDocRef(k, tx.db.client)
		if err = deleteInFirestoreTransaction(tx.tx, dr); err != nil {
			err = fmt.Errorf("failed to deleteByDocRef record: %w", err)
			break
		}
	}
	logMultiKeys(ctx, "tx.DeleteMulti", keys, started, err)
	return err
}

func (tx transaction) InsertMulti(ctx context.Context, records []dalrecord.Record, opts ...dal.InsertOption) (err error) {
	var started time.Time
	if Debugf != nil {
		started = time.Now()
	}
	err = insertMulti(ctx, tx.db, records, tx.create, opts...)
	logMultiRecords(ctx, "tx.InsertMulti", records, started, err)
	return
}

