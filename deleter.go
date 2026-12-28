package dalgo2firestore

import (
	"context"
	"github.com/dal-go/record"
)

//type deleter struct {
//	client      *firestore.Client
//	keyToDocRef keyToDocRefFunc
//	deleteByDocRef      func(ctx context.Context, docRef *firestore.DocumentRef) (_ *firestore.WriteResult, err error)
//	bulkWriter       func(ctx context.Context) *firestore.BulkWriter
//}

//func newDeleter(dtb database) deleter {
//	return deleter{
//		client:      dtb.client,
//		keyToDocRef: keyToDocRef,
//		deleteByDocRef:      deleteByDocRef,
//		bulkWriter: func(c context.Context) *firestore.BulkWriter {
//
//		},
//	}
//}

// Delete deletes a record from the database.
func (db database) Delete(ctx context.Context, key *record.Key) (err error) {
	started := debugStart()
	docRef := keyToDocRef(key, db.client)
	_, err = deleteByDocRef(ctx, docRef)
	logOperation(ctx, "db.Delete", started, err == nil)
	return err
}

// DeleteMulti deletes multiple records from the database.
func (db database) DeleteMulti(ctx context.Context, keys []*record.Key) (err error) {
	started := debugStart()
	batch := db.bulkWriter(ctx)
	for _, key := range keys {
		docRef := keyToDocRef(key, db.client)
		if _, err = batch.Delete(docRef); err != nil {
			break
		}
	}
	batch.End()
	logBatchOperation(ctx, "db.DeleteMulti", len(keys), started, err == nil)
	return err
}
