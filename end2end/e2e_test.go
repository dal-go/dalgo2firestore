package end2end

import (
	"testing"

	"github.com/dal-go/dalgo/end2end"
	"github.com/dal-go/dalgo2firestore"
)

func TestEndToEnd(t *testing.T) {
	client := newEmulatorClient(t)
	db := dalgo2firestore.NewDatabase("test-db", client)
	end2end.TestDalgoDB(t, db, nil, false)
}
