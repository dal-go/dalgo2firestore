package dalgo2firestore

import (
	"context"

	"cloud.google.com/go/firestore"
	"github.com/dal-go/dalgo/dal"
	dalrecord "github.com/dal-go/record"
)

// NewDatabase creates new instance of dalgo interface to Firestore
func NewDatabase(id string, client *firestore.Client) (db dal.DB) {
	if id == "" {
		panic("id is a required field, got empty string")
	}
	if client == nil {
		panic("client is a required field, got nil")
	}
	return dal.NewDB(&database{
		id:     id,
		client: client,
		QueryExecutor: queryExecutor{
			getRecordsReader: func(c context.Context, query dal.Query) (reader dal.RecordsReader, err error) {
				return newFirestoreReader(c, client, query)
			},
		},
	})
}

var _ dal.Backend = database{}
var _ dal.Backend = (*database)(nil)

// database implements dal.Database
type database struct {
	// ConcurrencyAvailable: Firestore is a server-side multi-tenant store that supports concurrent connections.
	dal.ConcurrencyAvailable
	id     string
	client *firestore.Client
	dal.QueryExecutor
}

func (db database) ID() string {
	return db.id
}

func (db database) Adapter() dal.Adapter {
	return dal.NewAdapter("firestore", "v1.9.0")
}

func (db database) Schema() dal.Schema {
	return nil
}

var _ dal.Backend = (*database)(nil)

func (db database) Upsert(ctx context.Context, record dalrecord.Record) error {
	return db.Set(ctx, record)
}

func (db database) Insert(ctx context.Context, record dalrecord.Record, opts ...dal.InsertOption) (err error) {
	started := debugStart()
	options := dal.NewInsertOptions(opts...)
	err = insertWithOptions(ctx, db, record, createNonTransactional, options)
	logOperation(ctx, "db.Insert", started, err == nil)
	return err
}

func (db database) InsertMulti(ctx context.Context, records []dalrecord.Record, opts ...dal.InsertOption) (err error) {
	started := debugStart()
	err = insertMulti(ctx, db, records, createNonTransactional, opts...)
	logBatchOperation(ctx, "db.InsertMulti", len(records), started, err == nil)
	return err
}
