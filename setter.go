package dalgo2firestore

import (
	"context"
	"fmt"
	dalrecord "github.com/dal-go/record"
)

//type setter struct {
//	client      *firestore.Client
//	keyToDocRef keyToDocRefFunc
//	setFirestore         func(ctx context.Context, docRef *firestore.DocumentRef, data interface{}) (_ *firestore.WriteResult, err error)
//	bulkWriter       func(ctx context.Context) *firestore.BulkWriter
//}

//func newSetter(dtb database) setter {
//	return setter{
//		keyToDocRef: keyToDocRef,
//		setFirestore:         setFirestore,
//		bulkWriter: func(ctx context.Context) *firestore.BulkWriter {
//			return dtb.client.BulkWriter(ctx)
//		},
//	}
//}

func (db database) Set(ctx context.Context, record dalrecord.Record) (err error) {
	if record == nil {
		panic("record is a required parameter, got nil")
	}
	started := debugStart()
	defer func() { logOperation(ctx, "db.Set", started, err == nil) }()
	key := record.Key()
	docRef := keyToDocRef(key, db.client)
	if docRef == nil {
		return fmt.Errorf("keyToDocRef is nil for key=%v", key)
	}
	record.SetError(nil) // see transaction.Set: avoid record.Data() panic on a fresh record
	data := record.Data()
	_, err = setFirestore(ctx, docRef, data)
	return err
}

func (db database) SetMulti(ctx context.Context, records []dalrecord.Record) (err error) {
	started := debugStart()
	batch := db.bulkWriter(ctx)
	for _, record := range records {
		key := record.Key()
		docRef := keyToDocRef(key, db.client)
		record.SetError(nil) // see transaction.Set: avoid record.Data() panic on a fresh record
		data := record.Data()
		if _, err = batch.Set(docRef, data); err != nil {
			break
		}
	}
	batch.End()
	logBatchOperation(ctx, "db.SetMulti", len(records), started, err == nil)
	return err
}
