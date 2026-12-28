package ledger

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
)

// The late start of this directory has an identity that the directory does not
// have any more. The start is refused.
func TestALateStartOfAnotherIdentityIsRefused(t *testing.T) {
	store, d := objstore.NewMem(), &dir{}
	old, own := identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	w := &wire{Store: store, fate: firstItemFate(func() fate { return late })}
	if _, err := openLedger(t, w, d, old, "test://x"); err == nil {
		t.Fatal("Boot succeeded without an answer")
	}
	w.deliver(t, store)
	before := bytes.Clone(d.data)
	for _, url := range []string{"test://x", "test://y"} {
		l, err := openLedger(t, store, d, own, url)
		if _, ok := errors.AsType[*OtherBranchError](err); !ok || l.Booted() {
			t.Errorf("start with the URL %s = %T (%v), want *OtherBranchError", url, err, err)
		}
		if !sameRecord(d, before) {
			t.Error("the refused start changed the record")
		}
	}
}

// A running server sees a copy of its place for a moment. The copy has a Close,
// and then a newer history. The server goes on at its own place.
func TestALookAtACopyWithANewerHistoryKeepsTheRecord(t *testing.T) {
	own := identity(t, 1, 1, 1)
	x, d := serverAtX(t, own)
	s := &mount{Store: x}
	l, err := openLedger(t, s, d, own, "test://x")
	if err != nil {
		t.Fatal(err)
	}
	commit(t, l, 20)
	y := copyOf(t, x)
	closeLog(t, y, own)
	writeTakeover(t, y, own, identity(t, 1, 2, 2), 21)
	// RecordStore already holds the commit accepted at X in memory without a
	// second write, so snapshot RecordStore before the Look at the copy.
	beforeRec, err := l.records.Get()
	if err != nil {
		t.Fatal(err)
	}
	before, err := encodeRecord(beforeRec)
	if err != nil {
		t.Fatal(err)
	}
	s.Store = y
	if err := l.Look(t.Context()); !isSupersededErr(err) {
		t.Fatalf("Look at the copy = %T (%v), want *SupersededError", err, err)
	}
	assertOnlySupersededAdded(t, d, before, own, 2)
	if _, err := openLedger(t, x, d, own, "test://x"); err != nil {
		t.Fatalf("start at the own place = %v, want nil", err)
	}
	assertNoSupersededMark(t, d)
}
