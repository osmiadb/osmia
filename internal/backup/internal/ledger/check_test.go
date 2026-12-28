package ledger

import (
	"bytes"
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

func deleteCommit(t *testing.T, store objstore.Store, hist backupfmt.HistoryRef, seq backupfmt.CommitSeq) {
	t.Helper()
	key, err := backupfmt.CommitKey(storeDestID(t, store), hist, seq)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
}

// deleteHistories deletes everything under h/, as a delete of the whole place in
// the order of the names that stops before log/.
func deleteHistories(t *testing.T, store objstore.Store) {
	t.Helper()
	list, err := store.List(t.Context(), "h/")
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range list {
		if err := store.Delete(t.Context(), o.Key); err != nil {
			t.Fatal(err)
		}
	}
}

func closeBefore(t *testing.T, l *Ledger, seq backupfmt.CommitSeq, oldestTime backupfmt.UnixNanos) {
	t.Helper()
	p := backupfmt.Place{History: 1, Seq: seq}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: oldestTime}, 10); err != nil {
		t.Fatal(err)
	}
}

// TestCheckFindsADeleteThatLeftLog1: a delete of the whole place was interrupted
// and left log/1. The server goes on with new commits. Look and a new start find
// nothing wrong, and a restore finds no commit. Check reports it.
func TestCheckFindsADeleteThatLeftLog1(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commitWithBase(t, l, 10, 1)
	if err := l.Check(t.Context()); err != nil {
		t.Fatalf("Check before the delete = %v", err)
	}
	deleteHistories(t, store)
	commitWithBase(t, l, 20, 1)
	if err := readBackup(t, store); err == nil {
		t.Fatal("a read of the backup succeeded after the delete")
	}
	if err := l.Look(t.Context()); err != nil {
		t.Fatalf("Look = %T: %v", err, err)
	}
	l = mustOpen(t, store, d, own)
	if err := l.Check(t.Context()); !isLostErr(err) {
		t.Fatalf("Check = %T (%v), want *LostError", err, err)
	}
}

// ownTakeover returns a server whose history 2 began with a takeover of history
// 1 at commit 2. Both histories have a commit.
func ownTakeover(t *testing.T, store *objstore.Mem, floor opt.Val[backupfmt.Floor]) *Ledger {
	t.Helper()
	own, newer := identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	commit(t, mustOpen(t, store, &dir{}, own), 1)
	parent := backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()}
	cutOpt, err := ReadCommit(t.Context(), store, storeDestID(t, store), parent, 2)
	if err != nil {
		t.Fatal(err)
	}
	cut, _ := cutOpt.Get()
	start := backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 52), WrittenAt: 10, Identity: newer,
		Current: backupfmt.HistoryRef{Index: 2, ID: newer.HistoryID()},
		Cut:     opt.Some(backupfmt.Cut{History: parent, Seq: 2, CommitID: cut.ID, ToTime: 1}),
		Floor:   floor,
	}
	writeItem(t, store, 2, start)
	rec, err := encodeRecord(backupfmt.BackupRecord{Version: backupfmt.BackupRecordVersion, Takeover: backupfmt.TakeoverNone{}, Histories: []backupfmt.LocalHistory{{
		URL: "test://x",
		State: backupfmt.KnownLog{
			DestinationID: storeDestID(t, store),
			LastItem:      backupfmt.KnownItem{Index: 2, Item: start},
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return mustOpen(t, store, &dir{data: rec}, newer)
}

// TestCheckReadsTheCommitWhereAReaderBegins deletes each commit of a history.
// Check reports the one where a reader begins, and no other one.
func TestCheckReadsTheCommitWhereAReaderBegins(t *testing.T) {
	own, newer := identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	inHistory := func(index backupfmt.LogIndex, seq backupfmt.CommitSeq) backupfmt.Place {
		return backupfmt.Place{History: index, Seq: seq}
	}
	server := func(closed backupfmt.CommitSeq) func(*testing.T, *objstore.Mem) *Ledger {
		return func(t *testing.T, store *objstore.Mem) *Ledger {
			l := mustOpen(t, store, &dir{}, own)
			commitWithBase(t, l, 10, 2)
			if closed > 0 {
				closeBefore(t, l, closed, 9)
			}
			return l
		}
	}
	takeover := func(floor opt.Val[backupfmt.Floor]) func(*testing.T, *objstore.Mem) *Ledger {
		return func(t *testing.T, store *objstore.Mem) *Ledger { return ownTakeover(t, store, floor) }
	}
	floorAt := func(p backupfmt.Place) opt.Val[backupfmt.Floor] {
		return opt.Some(backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1})
	}
	for name, tc := range map[string]struct {
		open   func(*testing.T, *objstore.Mem) *Ledger
		begin  backupfmt.Place
		others []backupfmt.Place
	}{
		"no floor":                     {server(0), inHistory(1, 1), []backupfmt.Place{inHistory(1, 2)}},
		"a floor":                      {server(3), inHistory(1, 3), []backupfmt.Place{inHistory(1, 1), inHistory(1, 2)}},
		"a takeover without a floor":   {takeover(opt.None[backupfmt.Floor]()), inHistory(2, 1), []backupfmt.Place{inHistory(1, 1), inHistory(1, 2)}},
		"a takeover, floor in 1":       {takeover(floorAt(inHistory(1, 2))), inHistory(2, 1), []backupfmt.Place{inHistory(1, 1), inHistory(1, 2)}},
		"a takeover, history 1 closed": {takeover(floorAt(inHistory(2, 1))), inHistory(2, 1), []backupfmt.Place{inHistory(1, 1), inHistory(1, 2)}},
		"a takeover, and a Close after the cut": {func(t *testing.T, store *objstore.Mem) *Ledger {
			l := ownTakeover(t, store, opt.None[backupfmt.Floor]())
			if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: inHistory(1, 3), Oldest: inHistory(2, 1), OldestTime: 1}, 10); err != nil {
				t.Fatal(err)
			}
			return l
		}, inHistory(2, 1), []backupfmt.Place{inHistory(1, 1), inHistory(1, 2)}},
	} {
		t.Run(name, func(t *testing.T) {
			store := objstore.NewMem()
			l := tc.open(t, store)
			refs := map[backupfmt.LogIndex]backupfmt.HistoryRef{1: {Index: 1, ID: own.HistoryID()}, 2: {Index: 2, ID: newer.HistoryID()}}
			for _, p := range tc.others {
				deleteCommit(t, store, refs[p.History], p.Seq)
			}
			if err := l.Check(t.Context()); err != nil {
				t.Fatalf("Check without %v = %T (%v), want nil", tc.others, err, err)
			}
			deleteCommit(t, store, refs[tc.begin.History], tc.begin.Seq)
			if err := l.Check(t.Context()); !isLostErr(err) {
				t.Fatalf("Check without %v = %T (%v), want *LostError", tc.begin, err, err)
			}
		})
	}
}

// beforeRead runs hook before the first read of the object at key.
type beforeRead struct {
	objstore.Store
	key  backupfmt.ObjectKey
	hook func()
}

func (b *beforeRead) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if h := b.hook; h != nil && key == b.key {
		b.hook = nil
		h()
	}
	return b.Store.Get(ctx, key)
}

// checkedServer returns a server with commits 1 to 5, whose Check reads through
// b, and another writer from a copy of its directory. The two share the commits.
func checkedServer(t *testing.T, own ids.DatabaseHistory) (l, other *Ledger, d *dir, b *beforeRead) {
	t.Helper()
	store := objstore.NewMem()
	d = &dir{}
	b = &beforeRead{Store: store}
	l = mustOpen(t, b, d, own)
	commitWithBase(t, l, 10, 3)
	twin := *l
	twin.store, twin.records = store, NewRecordStore(&dir{data: bytes.Clone(d.data)})
	return l, &twin, d, b
}

// TestCheckFollowsAnotherWriterThatClosesAndDeletes: another writer closes and
// deletes while a Check runs. The commit that the Check wants is gone, and
// nothing is lost.
func TestCheckFollowsAnotherWriterThatClosesAndDeletes(t *testing.T) {
	own := identity(t, 1, 1, 1)
	l, other, d, b := checkedServer(t, own)
	hist, err := l.currentHistory()
	if err != nil {
		t.Fatal(err)
	}
	commitKey := func(seq backupfmt.CommitSeq) backupfmt.ObjectKey {
		key, err := backupfmt.CommitKey(storeDestID(t, b.Store), hist, seq)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	closed := []backupfmt.CommitSeq{}
	closes := func(seq backupfmt.CommitSeq) {
		closeBefore(t, other, seq, 9)
		deleteClosed(t, b.Store, other)
		closed = append(closed, seq)
	}
	// The second Close comes when the Check reads the place of the first one.
	b.key, b.hook = commitKey(1), func() {
		closes(3)
		b.key, b.hook = commitKey(3), func() { closes(4) }
	}
	before := bytes.Clone(d.data)
	if err := l.Check(t.Context()); err != nil {
		t.Fatalf("Check = %T (%v) after another writer closed the places before %v, want nil", err, err, closed)
	}
	if len(closed) != 2 {
		t.Fatalf("the other writer closed %v during the Check, want 2 closes", closed)
	}
	if !sameRecord(d, before) {
		t.Error("Check changed the record")
	}
}

// TestCheckReadsThePlaceOfTheLastItem: another writer closed, and the commit at
// its closed place is lost. Check says so after the next Look.
func TestCheckReadsThePlaceOfTheLastItem(t *testing.T) {
	own := identity(t, 1, 1, 1)
	l, other, _, b := checkedServer(t, own)
	closeBefore(t, other, 3, 9)
	hist, err := l.currentHistory()
	if err != nil {
		t.Fatal(err)
	}
	deleteCommit(t, b.Store, hist, 3)
	if err := l.Look(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.Check(t.Context()); !isLostErr(err) {
		t.Fatalf("Check = %T (%v), want *LostError", err, err)
	}
}

// TestCheckBeforeTheFirstCommit: log/1 is there, and the boot commit is late. A
// reader finds no commit, and nothing is lost.
func TestCheckBeforeTheFirstCommit(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l, err := openLedger(t, &held{Store: store, armed: true}, d, own, "test://x")
	if err == nil {
		t.Fatal("the boot commit got an answer")
	}
	if err := l.Check(t.Context()); err != nil {
		t.Fatalf("Check = %T (%v), want nil", err, err)
	}
}
