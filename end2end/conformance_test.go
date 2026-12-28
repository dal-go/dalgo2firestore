package end2end

import (
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo/dalgotest"
	"github.com/dal-go/dalgo2firestore"
)

// TestConformance runs the shared dalgotest suite against a live Firestore
// emulator, reusing the same emulator-lifecycle helpers as TestEndToEnd.
//
// This is the regression test for the finding that started this file: dalgo2fs
// validated on Insert but not on Set or Update/UpdateRecord (an adapter
// validating one write path and not another is exactly the drift the shared
// suite exists to catch). Insert's inline validation is gone now — the
// framework write pipeline behind dalgo2firestore.NewDatabase (dal.NewDB)
// enforces ValidatableRecord uniformly for every write, so this suite is the
// proof, not just a claim.
func TestConformance(t *testing.T) {
	client := newEmulatorClient(t)
	dalgotest.RunConformance(t, func(t *testing.T) (dal.DB, func()) {
		return dalgo2firestore.NewDatabase("conformance-db", client), nil
	})
}
