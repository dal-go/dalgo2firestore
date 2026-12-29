package dalgo2firestore

import (
	"context"
	"errors"
	"testing"

	"cloud.google.com/go/firestore"
	dalrecord "github.com/dal-go/record"
)

func TestTransactionDeleteMultiPropagatesErrors(t *testing.T) {
	originalKeyToDocRef := keyToDocRef
	originalDelete := deleteInFirestoreTransaction
	t.Cleanup(func() {
		keyToDocRef = originalKeyToDocRef
		deleteInFirestoreTransaction = originalDelete
	})

	deleteErr := errors.New("transaction delete failed")
	tests := []struct {
		name      string
		keys      int
		failAt    int
		wantError bool
		wantCalls int
	}{
		{name: "empty", keys: 0, failAt: -1, wantCalls: 0},
		{name: "success", keys: 2, failAt: -1, wantCalls: 2},
		{name: "first key fails", keys: 2, failAt: 0, wantError: true, wantCalls: 1},
		{name: "later key fails", keys: 3, failAt: 1, wantError: true, wantCalls: 2},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			keyToDocRef = func(_ *dalrecord.Key, _ *firestore.Client) *firestore.DocumentRef {
				return &firestore.DocumentRef{ID: "contact"}
			}
			calls := 0
			deleteInFirestoreTransaction = func(_ *firestore.Transaction, _ *firestore.DocumentRef) error {
				calls++
				if calls-1 == test.failAt {
					return deleteErr
				}
				return nil
			}

			keys := make([]*dalrecord.Key, test.keys)
			for i := range keys {
				keys[i] = dalrecord.NewKeyWithID("contacts", string(rune('a'+i)))
			}
			tx := transaction{db: database{client: &firestore.Client{}}}
			err := tx.DeleteMulti(context.Background(), keys)

			if test.wantError {
				if !errors.Is(err, deleteErr) {
					t.Fatalf("DeleteMulti() error = %v, want wrapped %v", err, deleteErr)
				}
			} else if err != nil {
				t.Fatalf("DeleteMulti() unexpected error = %v", err)
			}
			if calls != test.wantCalls {
				t.Fatalf("delete calls = %d, want %d", calls, test.wantCalls)
			}
		})
	}
}

