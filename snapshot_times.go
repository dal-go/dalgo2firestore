package dalgo2firestore

import (
	"context"
	"errors"
	"time"

	"github.com/dal-go/dalgo/dal"
	dalrecord "github.com/dal-go/record"
)

// SnapshotTimes contains the Firestore timestamps of a decoded document version.
type SnapshotTimes struct {
	// UpdateTime is when Firestore last changed the document.
	UpdateTime time.Time
	// ReadTime is when Firestore read the document snapshot.
	ReadTime time.Time
}

type snapshotReadRecord struct {
	dalrecord.Record
	times SnapshotTimes
}

// GetWithSnapshotTimes loads record with a Firestore-backed point Get and returns
// both UTC timestamps from the same snapshot used to decode its data. It supports
// the database and read-only or read-write transactions. It returns zero times
// on error, including when the getter does not return Firestore snapshot times.
// Pass the transaction callback's context when reading within a transaction.
func GetWithSnapshotTimes(ctx context.Context, getter dal.Getter, record dalrecord.Record) (SnapshotTimes, error) {
	if err := ctx.Err(); err != nil {
		record.SetError(err)
		return SnapshotTimes{}, err
	}
	read := &snapshotReadRecord{Record: record}
	if err := getter.Get(ctx, read); err != nil {
		return SnapshotTimes{}, err
	}
	if err := ctx.Err(); err != nil {
		record.SetError(err)
		return SnapshotTimes{}, err
	}
	if read.times.UpdateTime.IsZero() || read.times.ReadTime.IsZero() {
		err := errors.New("firestore: document snapshot times unavailable")
		record.SetError(err)
		return SnapshotTimes{}, err
	}
	return read.times, nil
}
