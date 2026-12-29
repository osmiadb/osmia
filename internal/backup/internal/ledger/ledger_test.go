package ledger

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// dir is a data directory. Copying its data slice simulates a restored copy.
type dir struct{ data []byte }

func (d *dir) Path() string { return "/data/backup-state" }

func (d *dir) Load() (opt.Val[[]byte], error) {
	if d.data == nil {
		return opt.None[[]byte](), nil
	}
	return opt.Some(d.data), nil
}

func (d *dir) Save(data []byte) error { d.data = data; return nil }
func (d *dir) Remove() error          { d.data = nil; return nil }

func dbID(t *testing.T, b byte) ids.DatabaseID {
	t.Helper()
	id, err := ids.DatabaseIDFromBytes([]byte{b, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, b})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func historyID(t *testing.T, b byte) ids.HistoryID {
	t.Helper()
	raw := make([]byte, ids.HistoryIDSize)
	raw[0] = b
	id, err := ids.HistoryIDFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func identity(t *testing.T, db byte, num ids.HistoryNumber, h byte) ids.DatabaseHistory {
	t.Helper()
	dh, err := ids.NewDatabaseHistory(dbID(t, db), num, historyID(t, h))
	if err != nil {
		t.Fatal(err)
	}
	return dh
}

func itemID(t *testing.T, b byte) backupfmt.ItemID {
	t.Helper()
	raw := make([]byte, backupfmt.ItemIDSize)
	raw[0] = b
	id, err := backupfmt.ItemIDFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

var now = time.Unix(1, 0)

// sentStarts is the store of every Ledger in these tests. It fails the test when
// a Ledger sends log item 1 with a create that can repeat, with an ID that is
// not in its record, or with an ID that any Ledger of any test sent before.
type sentStarts struct {
	objstore.Store
	t     *testing.T
	local Local
}

var sentStartIDs = map[backupfmt.ItemID]bool{}

func (s sentStarts) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if key == backupfmt.FirstItemKey() {
		s.t.Error("log item 1 went out with PutExclusive, which can send it again")
	}
	return s.Store.PutExclusive(ctx, key, data)
}

func (s sentStarts) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if key != backupfmt.FirstItemKey() {
		s.t.Errorf("%s went out with PutExclusiveOnce, which gives up at the first failure", key)
	}
	id := itemIn(s.t, data).ItemID()
	rec, err := loadRecord(s.local)
	if err != nil {
		s.t.Fatal(err)
	}
	if len(rec.Histories) == 0 {
		s.t.Errorf("log item 1 went out with the ID %s, and the record has no entry", id)
	} else if open, ok := rec.Histories[0].State.(backupfmt.OpenStart); !ok || !slices.Contains(open.SentItemIDs, id) {
		s.t.Errorf("log item 1 went out with the ID %s, and the record does not have it: %+v", id, rec.Histories[0].State)
	}
	if sentStartIDs[id] {
		s.t.Errorf("log item 1 went out twice with the ID %s", id)
	}
	sentStartIDs[id] = true
	return s.Store.PutExclusiveOnce(ctx, key, data)
}

// itemIn returns the log item in the bytes of an object.
func itemIn(t *testing.T, data []byte) backupfmt.Item {
	t.Helper()
	_, payload, err := backupfmt.DecodeEnvelope(data)
	if err != nil {
		t.Fatal(err)
	}
	it, err := backupfmt.DecodeLogItem(payload)
	if err != nil {
		t.Fatal(err)
	}
	return it
}

func newLedger(t *testing.T, store objstore.Store, local Local, url string) *Ledger {
	return New(sentStarts{store, t, local}, NewRecordStore(local), url)
}

func openLedger(t *testing.T, store objstore.Store, d *dir, own ids.DatabaseHistory, url string) (*Ledger, error) {
	t.Helper()
	l := newLedger(t, store, d, url)
	return l, l.Boot(t.Context(), own, now)
}

func mustOpen(t *testing.T, store objstore.Store, d *dir, own ids.DatabaseHistory) *Ledger {
	t.Helper()
	l, err := openLedger(t, store, d, own, "test://x")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func commit(t *testing.T, l *Ledger, cut backupfmt.UnixNanos) {
	t.Helper()
	if err := l.Commit(t.Context(), CommitInput{CutTime: cut}); err != nil {
		t.Fatal(err)
	}
}

func testBaseState(t *testing.T, l *Ledger, cut backupfmt.UnixNanos) backupfmt.BaseState {
	t.Helper()
	sum := sha256.Sum256([]byte("manifest"))
	mKey, err := l.NewFile("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	hist, err := l.currentHistory()
	if err != nil {
		t.Fatal(err)
	}
	return backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
		ShardID: "meta", CheckpointLSN: 1, CutTime: cut, Manifest: mKey,
		WalFrom: backupfmt.Place{History: hist.Index, Seq: 1}, TakenAt: cut,
	}}}
}

func storeDestID(t *testing.T, store objstore.Reader) backupfmt.DestinationID {
	t.Helper()
	firstOpt, err := ReadFirstItem(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	first, ok := firstOpt.Get()
	if !ok {
		t.Fatal("missing log item 1")
	}
	return backupfmt.DestinationIDOf(first.Item.ItemID())
}

func itemKeyFor(t *testing.T, store objstore.Reader, index backupfmt.LogIndex) backupfmt.ObjectKey {
	t.Helper()
	if index == 1 {
		return backupfmt.FirstItemKey()
	}
	key, err := backupfmt.ItemKey(index, storeDestID(t, store))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func writeItem(t *testing.T, store objstore.Store, index backupfmt.LogIndex, it backupfmt.Item) {
	t.Helper()
	payload, err := backupfmt.EncodeLogItem(it)
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(it.ItemIdentity().DatabaseID(), payload)
	if err != nil {
		t.Fatal(err)
	}
	key := itemKeyFor(t, store, index)
	if err := store.PutExclusive(t.Context(), key, env); err != nil {
		t.Fatal(err)
	}
}

// writeTakeover writes a takeover StartItem directly into store for testing
// without takeover write methods.
func writeTakeover(t *testing.T, store objstore.Store, own ids.DatabaseHistory, newOwn ids.DatabaseHistory, cutTime backupfmt.UnixNanos) {
	t.Helper()
	lastOpt, err := LastItem(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	last, ok := lastOpt.Get()
	if !ok {
		t.Fatal("missing last item")
	}
	idx := last.Index
	destID := storeDestID(t, store)
	parentHist := last.Item.ItemCurrent()
	end, err := lastOf(t.Context(), store, 0, func(n uint64) (backupfmt.ObjectKey, error) {
		return backupfmt.CommitKey(destID, parentHist, backupfmt.CommitSeq(n))
	})
	if err != nil || end == 0 {
		t.Fatalf("parent end = %d, %v", end, err)
	}
	parentCommitOpt, err := ReadCommit(t.Context(), store, destID, parentHist, backupfmt.CommitSeq(end))
	if err != nil {
		t.Fatal(err)
	}
	parentCommit, ok := parentCommitOpt.Get()
	if !ok {
		t.Fatal("missing parent commit")
	}
	nextIdx := idx + 1
	start := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID(t, byte(nextIdx+50)),
		WrittenAt: max(backupfmt.UnixNanos(now.UnixNano()), last.Item.ItemWrittenAt()),
		Identity:  newOwn,
		Current:   backupfmt.HistoryRef{Index: nextIdx, ID: newOwn.HistoryID()},
		Cut: opt.Some(backupfmt.Cut{
			History:  parentHist,
			Seq:      backupfmt.CommitSeq(end),
			CommitID: parentCommit.ID,
			ToTime:   cutTime,
		}),
	}
	if own.DatabaseID() != newOwn.DatabaseID() {
		t.Fatal("mismatched DB ID in writeTakeover")
	}
	writeItem(t, store, nextIdx, start)
}

func countObjects(t *testing.T, store objstore.Store) int {
	t.Helper()
	list, err := store.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	return len(list)
}

// held drops the answer to the next commit create and records its bytes so
// arrives can replay it later.
type held struct {
	objstore.Store
	armed bool
	key   backupfmt.ObjectKey
	data  []byte
}

func (h *held) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if obj, ok := backupfmt.ParseHistoryObject(key); ok {
		if _, isCommit := obj.(backupfmt.CommitObject); isCommit && h.armed {
			h.armed, h.key, h.data = false, key, data
			return errors.New("no answer")
		}
	}
	return h.Store.PutExclusive(ctx, key, data)
}

type heldItem struct {
	key  backupfmt.ObjectKey
	data []byte
}

// arrives replays held commit bytes right before the next PutExclusive to the
// same key.
type arrives struct {
	objstore.Store
	items []heldItem
}

func (a *arrives) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	for _, it := range a.items {
		if key == it.key {
			if err := a.Store.PutExclusive(ctx, key, it.data); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
				return err
			}
		}
	}
	return a.Store.PutExclusive(ctx, key, data)
}

// TestALateCommitCounts verifies a commit sent by an earlier process that
// arrives between reading the next number and writing the boot commit still
// counts, and the new boot commit follows it.
func TestALateCommitCounts(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	h := &held{Store: store}
	l := mustOpen(t, h, d, own)
	commit(t, l, 1)
	h.armed = true
	if err := l.Commit(t.Context(), CommitInput{CutTime: 7}); err == nil {
		t.Fatal("expected lost answer")
	}
	l = mustOpen(t, &arrives{Store: store, items: []heldItem{{key: h.key, data: h.data}}}, d, own)
	last, ok := l.Last().Get()
	made, hasMade := l.Made()
	boot, hasBoot := l.BootSeq()
	if !ok || !hasMade || !hasBoot || made != 4 || boot != 4 || last.Commit.CutTime != 7 {
		t.Fatalf("made=(%d,%t) boot=(%d,%t) last=%+v, want 4, 4, cut 7", made, hasMade, boot, hasBoot, last)
	}
	commit(t, l, 8)
}

// TestAServerThatDiesAgainAndAgainStarts verifies every commit ID sent for the
// same open commit number is retained across repeated restarts, so the earliest
// commit arriving late is still recognized and clears SentCommitIDs once accepted.
func TestAServerThatDiesAgainAndAgainStarts(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)

	var delayed []heldItem
	for range 4 {
		h := &held{Store: store, armed: true}
		if _, err := openLedger(t, h, d, own, "test://x"); err == nil {
			t.Fatal("expected lost answer on boot commit")
		}
		delayed = append(delayed, heldItem{key: h.key, data: h.data})
	}
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	if kl, ok := rec.Histories[0].State.(backupfmt.KnownLog); !ok || len(kl.SentCommitIDs) != 4 {
		t.Fatalf("retained sent commit IDs = %#v, want 4", rec.Histories[0].State)
	}
	// Deliver the very first delayed boot commit.
	l = mustOpen(t, &arrives{Store: store, items: delayed[:1]}, d, own)
	if made, hasMade := l.Made(); !hasMade || made != 4 {
		t.Fatalf("made=(%d,%t), want (4,true)", made, hasMade)
	}
	if boot, hasBoot := l.BootSeq(); !hasBoot || boot != 4 {
		t.Fatalf("boot=(%d,%t), want (4,true)", boot, hasBoot)
	}
	if kl, ok := l.knownLog(); !ok || len(kl.SentCommitIDs) != 0 {
		t.Fatalf("in-memory sent commit IDs after boot = %v, want empty", kl.SentCommitIDs)
	}
	commit(t, l, 2)
	rec, err = loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	// On disk, only the ID of commit 5 remains; none of the 4 delayed IDs remain.
	if kl, ok := rec.Histories[0].State.(backupfmt.KnownLog); !ok || len(kl.SentCommitIDs) != 1 {
		t.Fatalf("retained sent commit IDs on disk after commit = %#v, want 1", rec.Histories[0].State)
	}
	if kl, ok := l.knownLog(); !ok || len(kl.SentCommitIDs) != 0 {
		t.Fatalf("in-memory sent commit IDs after commit = %v, want empty", kl.SentCommitIDs)
	}
}

// TestADestinationOfAnotherWriterIsRefused checks every row of the error table
// (for both known and unknown URLs where applicable) and verifies refused
// starts write nothing and stay unready.
func TestADestinationOfAnotherWriterIsRefused(t *testing.T) {
	own := identity(t, 1, 1, 1)
	isOtherWriter := func(err error) bool { _, ok := errors.AsType[*OtherWriterError](err); return ok }
	isOtherBranch := func(err error) bool { _, ok := errors.AsType[*OtherBranchError](err); return ok }
	isForeign := func(err error) bool { _, ok := errors.AsType[*ForeignDatabaseError](err); return ok }
	isSuperseded := func(err error) bool { _, ok := errors.AsType[*SupersededError](err); return ok }
	isLost := func(err error) bool { _, ok := errors.AsType[*LostError](err); return ok }
	isOldFormat := func(err error) bool { _, ok := errors.AsType[*OldFormatError](err); return ok }

	for name, tc := range map[string]struct {
		change func(t *testing.T, store *objstore.Mem, d *dir) *objstore.Mem
		url    string
		own    ids.DatabaseHistory
		want   func(error) bool
	}{
		"a copy goes on": {func(t *testing.T, store *objstore.Mem, d *dir) *objstore.Mem {
			mustOpen(t, store, &dir{data: d.data}, own)
			return store
		}, "test://x", own, isOtherWriter},
		"a copy goes on and own commit is late": {func(t *testing.T, store *objstore.Mem, d *dir) *objstore.Mem {
			twin := &dir{data: d.data}
			h := &held{Store: store, armed: true}
			if _, err := openLedger(t, h, d, own, "test://x"); err == nil {
				t.Fatal("expected lost answer")
			}
			mustOpen(t, store, twin, own)
			return store
		}, "test://x", own, isOtherWriter},
		"the last commits are lost": {func(t *testing.T, store *objstore.Mem, _ *dir) *objstore.Mem {
			itOpt, err := LastItem(t.Context(), store)
			if err != nil {
				t.Fatal(err)
			}
			it, _ := itOpt.Get()
			hist := it.Item.ItemCurrent()
			destID := storeDestID(t, store)
			for seq := range uint64(3) {
				key, err := backupfmt.CommitKey(destID, hist, backupfmt.CommitSeq(seq+1))
				if err != nil {
					t.Fatal(err)
				}
				if err := store.Delete(t.Context(), key); err != nil {
					t.Fatal(err)
				}
			}
			return store
		}, "test://x", own, isLost},
		"the last commit was replaced": {func(t *testing.T, store *objstore.Mem, _ *dir) *objstore.Mem {
			itOpt, err := LastItem(t.Context(), store)
			if err != nil {
				t.Fatal(err)
			}
			it, _ := itOpt.Get()
			hist := it.Item.ItemCurrent()
			destID := storeDestID(t, store)
			key, err := backupfmt.CommitKey(destID, hist, 3)
			if err != nil {
				t.Fatal(err)
			}
			cOpt, err := ReadCommit(t.Context(), store, destID, hist, 3)
			if err != nil {
				t.Fatal(err)
			}
			c, _ := cOpt.Get()
			c.Commit.CutTime++
			payload, err := backupfmt.EncodeCommit(c.Commit)
			if err != nil {
				t.Fatal(err)
			}
			env, err := backupfmt.EncodeEnvelope(own.DatabaseID(), payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(t.Context(), key, env); err != nil {
				t.Fatal(err)
			}
			return store
		}, "test://x", own, isOtherWriter},
		"old format marker": {func(t *testing.T, _ *objstore.Mem, _ *dir) *objstore.Mem {
			s := objstore.NewMem()
			env, err := backupfmt.EncodeEnvelope(dbID(t, 1), []byte("old-marker"))
			if err != nil {
				t.Fatal(err)
			}
			if err := s.PutExclusive(t.Context(), backupfmt.MarkerKey(), env); err != nil {
				t.Fatal(err)
			}
			return s
		}, "test://old", own, isOldFormat},
		"another database at unknown url": {func(t *testing.T, _ *objstore.Mem, _ *dir) *objstore.Mem {
			s := objstore.NewMem()
			mustOpen(t, s, &dir{}, identity(t, 2, 1, 2))
			return s
		}, "test://y", own, isForeign},
		"another database replaces known url": {func(t *testing.T, _ *objstore.Mem, _ *dir) *objstore.Mem {
			s := objstore.NewMem()
			mustOpen(t, s, &dir{}, identity(t, 2, 1, 2))
			return s
		}, "test://x", own, isForeign},
		"another branch same number at unknown url": {func(t *testing.T, _ *objstore.Mem, _ *dir) *objstore.Mem {
			s := objstore.NewMem()
			mustOpen(t, s, &dir{}, identity(t, 1, 1, 9))
			return s
		}, "test://y", own, isOtherBranch},
		"another branch same number replaces known url": {func(t *testing.T, _ *objstore.Mem, _ *dir) *objstore.Mem {
			s := objstore.NewMem()
			mustOpen(t, s, &dir{}, identity(t, 1, 1, 9))
			return s
		}, "test://x", own, isOtherBranch},
		"older history number at unknown url": {func(t *testing.T, _ *objstore.Mem, _ *dir) *objstore.Mem {
			s := objstore.NewMem()
			mustOpen(t, s, &dir{}, identity(t, 1, 1, 9))
			return s
		}, "test://y", identity(t, 1, 2, 1), isOtherBranch},
		"older history number at known url": {func(t *testing.T, store *objstore.Mem, _ *dir) *objstore.Mem {
			return store
		}, "test://x", identity(t, 1, 2, 2), isOtherBranch},
		"another writer same identity at unknown url": {func(t *testing.T, _ *objstore.Mem, _ *dir) *objstore.Mem {
			s := objstore.NewMem()
			mustOpen(t, s, &dir{}, own)
			return s
		}, "test://y", own, isOtherWriter},
		"empty mount point": {func(*testing.T, *objstore.Mem, *dir) *objstore.Mem { return objstore.NewMem() }, "test://x", own, isLost},
		"missing log item 2 while log item 1 exists": {func(t *testing.T, store *objstore.Mem, d *dir) *objstore.Mem {
			l := newLedger(t, store, d, "test://x")
			if err := l.Boot(t.Context(), own, now); err != nil {
				t.Fatal(err)
			}
			fl := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: backupfmt.Place{History: 1, Seq: 1}, OldestTime: 1}
			if err := l.Close(t.Context(), now, fl, 10); err != nil {
				t.Fatal(err)
			}
			k := itemKeyFor(t, store, 2)
			if err := store.Delete(t.Context(), k); err != nil {
				t.Fatal(err)
			}
			return store
		}, "test://x", own, isLost},
		"missing log item 1 while log item 2 exists": {func(t *testing.T, store *objstore.Mem, d *dir) *objstore.Mem {
			l := newLedger(t, store, d, "test://x")
			if err := l.Boot(t.Context(), own, now); err != nil {
				t.Fatal(err)
			}
			fl := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: backupfmt.Place{History: 1, Seq: 1}, OldestTime: 1}
			if err := l.Close(t.Context(), now, fl, 10); err != nil {
				t.Fatal(err)
			}
			if err := store.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
				t.Fatal(err)
			}
			return store
		}, "test://x", own, isLost},
		"takeover at known url": {func(t *testing.T, store *objstore.Mem, _ *dir) *objstore.Mem {
			writeTakeover(t, store, own, identity(t, 1, 2, 2), 9)
			return store
		}, "test://x", own, isSuperseded},
		"takeover at unknown url reads last item": {func(t *testing.T, _ *objstore.Mem, _ *dir) *objstore.Mem {
			s := objstore.NewMem()
			otherOwn := identity(t, 1, 1, 9)
			mustOpen(t, s, &dir{}, otherOwn)
			writeTakeover(t, s, otherOwn, identity(t, 1, 2, 2), 9)
			return s
		}, "test://y", own, isSuperseded},
		"close at known url with larger number is superseded": {func(t *testing.T, store *objstore.Mem, _ *dir) *objstore.Mem {
			newOwn := identity(t, 1, 2, 2)
			writeItem(t, store, 2, backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 77), WrittenAt: 10,
				Identity: newOwn, Current: backupfmt.HistoryRef{Index: 1, ID: newOwn.HistoryID()},
				Floor:     backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: backupfmt.Place{History: 1, Seq: 1}, OldestTime: 1},
				Retention: 100,
			})
			return store
		}, "test://x", own, isSuperseded},
		"close at known url with other history same number is other branch": {func(t *testing.T, store *objstore.Mem, _ *dir) *objstore.Mem {
			newOwn := identity(t, 1, 1, 9)
			writeItem(t, store, 2, backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 78), WrittenAt: 10,
				Identity: newOwn, Current: backupfmt.HistoryRef{Index: 1, ID: newOwn.HistoryID()},
				Floor:     backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: backupfmt.Place{History: 1, Seq: 1}, OldestTime: 1},
				Retention: 100,
			})
			return store
		}, "test://x", own, isOtherBranch},
		"last commit closed by log floor": {func(t *testing.T, store *objstore.Mem, _ *dir) *objstore.Mem {
			place := backupfmt.Place{History: 1, Seq: 4}
			writeItem(t, store, 2, backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 79), WrittenAt: 10,
				Identity: own, Current: backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
				Floor:     backupfmt.Floor{Closed: place, Oldest: place, OldestTime: 4},
				Retention: 10,
			})
			return store
		}, "test://x", own, isOtherWriter},
	} {
		t.Run(name, func(t *testing.T) {
			store, d := objstore.NewMem(), &dir{}
			l := mustOpen(t, store, d, own)
			commit(t, l, 1)
			commit(t, l, 2)
			at := tc.change(t, store, d)
			// A probe of the refused start would make this object again.
			if err := at.Delete(t.Context(), backupfmt.CreateCheckKey()); err != nil {
				t.Fatal(err)
			}
			before, record := countObjects(t, at), bytes.Clone(d.data)
			l, err := openLedger(t, at, d, tc.own, tc.url)
			if err == nil || !tc.want(err) {
				t.Fatalf("start returned %T: %v", err, err)
			}
			if l.Ready() || l.Commit(t.Context(), CommitInput{CutTime: 9}) == nil {
				t.Error("refused ledger accepted a commit")
			}
			p := backupfmt.Place{History: 1, Seq: 1}
			if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); err == nil {
				t.Error("refused ledger accepted Close")
			}
			if after := countObjects(t, at); after != before {
				t.Errorf("refused start wrote %d objects", after-before)
			}
			if sup, ok := errors.AsType[*SupersededError](err); ok {
				assertOnlySupersededAdded(t, d, record, tc.own, sup.Found.Number())
			} else if !sameRecord(d, record) {
				t.Error("refused start changed the record")
			}
		})
	}
	t.Run("start after known item same number is superseded", func(t *testing.T) {
		store, d := objstore.NewMem(), &dir{}
		own2 := identity(t, 1, 2, 1)
		l := mustOpen(t, store, d, own2)
		writeTakeover(t, store, own2, identity(t, 1, 2, 9), 9)
		before := countObjects(t, store)
		if err := l.Look(t.Context()); !isSuperseded(err) {
			t.Fatalf("Look = %T (%v), want *SupersededError", err, err)
		}
		if after := countObjects(t, store); after != before {
			t.Errorf("Look wrote %d objects", after-before)
		}
		restarted, err := openLedger(t, store, d, own2, "test://x")
		if !isSuperseded(err) {
			t.Fatalf("start = %T (%v), want *SupersededError", err, err)
		}
		if restarted.Ready() || countObjects(t, store) != before {
			t.Errorf("refused restart ready=%t wrote=%d", restarted.Ready(), countObjects(t, store)-before)
		}
	})
}

// TestADestinationWithAnOlderHistoryIsRefused switches from A to B, records a
// takeover at B, and checks that going back to A is refused with
// *OtherBranchError without writing to A.
func TestADestinationWithAnOlderHistoryIsRefused(t *testing.T) {
	a, b, d := objstore.NewMem(), objstore.NewMem(), &dir{}
	own1 := identity(t, 1, 1, 1)
	own2 := identity(t, 1, 2, 2)
	commit(t, mustOpen(t, a, d, own1), 1)
	lb, err := openLedger(t, b, d, own1, "test://b")
	if err != nil {
		t.Fatal(err)
	}
	commit(t, lb, 2)
	writeTakeover(t, b, own1, own2, 2)
	before := countObjects(t, a)
	_, err = openLedger(t, a, d, own2, "test://x")
	if _, ok := errors.AsType[*OtherBranchError](err); !ok || countObjects(t, a) != before {
		t.Fatalf("start at older A = %T (%v), wrote %d objects; want *OtherBranchError and 0 writes", err, err, countObjects(t, a)-before)
	}
}

// TestSwitchDestinationsWithoutTakeover switches A -> B -> A without a takeover
// and confirms the directory continues in both.
func TestSwitchDestinationsWithoutTakeover(t *testing.T) {
	a, b, d, own := objstore.NewMem(), objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	la := mustOpen(t, a, d, own)
	commit(t, la, 1)
	lb, err := openLedger(t, b, d, own, "test://b")
	if err != nil {
		t.Fatal(err)
	}
	commit(t, lb, 2)
	la2, err := openLedger(t, a, d, own, "test://x")
	if err != nil {
		t.Fatalf("returning to A failed: %v", err)
	}
	commit(t, la2, 3)
	lb2, err := openLedger(t, b, d, own, "test://b")
	if err != nil {
		t.Fatalf("returning to B failed: %v", err)
	}
	commit(t, lb2, 4)
}

type noListStore struct {
	objstore.Store
	listed bool
}

func (n *noListStore) List(ctx context.Context, prefix string) ([]objstore.ObjectInfo, error) {
	n.listed = true
	return nil, errors.New("List must not be called")
}

func (n *noListStore) ListPage(ctx context.Context, prefix string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListPageResult, error) {
	n.listed = true
	return objstore.ListPageResult{}, errors.New("ListPage must not be called")
}

// TestOtherFilesAtNewDestinationDoNotStopIt verifies unrelated objects at a
// destination without log/1 or marker do not stop Boot and List is never called.
func TestOtherFilesAtNewDestinationDoNotStopIt(t *testing.T) {
	base := objstore.NewMem()
	otherDest := make([]byte, backupfmt.DestinationIDSize)
	otherDest[0] = 0x7f
	destID, err := backupfmt.DestinationIDFromBytes(otherDest)
	if err != nil {
		t.Fatal(err)
	}
	hidBytes := make([]byte, ids.HistoryIDSize)
	hidBytes[0] = 0x33
	hid, err := ids.HistoryIDFromBytes(hidBytes)
	if err != nil {
		t.Fatal(err)
	}
	unrelatedKey, err := backupfmt.CommitKey(destID, backupfmt.HistoryRef{Index: 1, ID: hid}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := base.PutExclusive(t.Context(), unrelatedKey, []byte("unrelated")); err != nil {
		t.Fatal(err)
	}
	wrapped := &noListStore{Store: base}
	l := mustOpen(t, wrapped, &dir{}, identity(t, 1, 1, 1))
	if wrapped.listed {
		t.Error("Boot called List on the destination")
	}
	commit(t, l, 1)
}

type overwriteStore struct{ objstore.Store }

func (o *overwriteStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return o.Put(ctx, key, data)
}

func (o *overwriteStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return o.Put(ctx, key, data)
}

// TestConditionalCreateUnsupportedRefused verifies rule 4 refuses a
// destination that ignores conditional create, including when it is our own.
func TestConditionalCreateUnsupportedRefused(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)
	_, err := openLedger(t, &overwriteStore{Store: store}, d, own, "test://x")
	if !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
		t.Fatalf("Boot on overwriting store = %v, want ErrConditionalCreateUnsupported", err)
	}
}

type beforePutItemStore struct {
	objstore.Store
	hook func(key backupfmt.ObjectKey)
}

func (b *beforePutItemStore) run(key backupfmt.ObjectKey) {
	if _, ok := backupfmt.ParseLogItemKey(key); ok && b.hook != nil {
		h := b.hook
		b.hook = nil
		h(key)
	}
}

func (b *beforePutItemStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	b.run(key)
	return b.Store.PutExclusive(ctx, key, data)
}

func (b *beforePutItemStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	b.run(key)
	return b.Store.PutExclusiveOnce(ctx, key, data)
}

// TestConcurrentCloseMonotonicAndRetention checks both orders of concurrent
// Close calls with different retention settings, partial overlap, OldestTime
// regression, and equal floors.
func TestConcurrentCloseMonotonicAndRetention(t *testing.T) {
	smallFloor := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 100}
	largeFloor := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 4}, Oldest: backupfmt.Place{History: 1, Seq: 5}, OldestTime: 200}
	const retSmall backupfmt.DurationNanos = 3600_000_000_000
	const retLarge backupfmt.DurationNanos = 7200_000_000_000

	t.Run("large_first_then_small", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		for i := range backupfmt.UnixNanos(4) {
			commit(t, l, i+1)
		}
		a := *l
		a.records = NewRecordStore(&dir{data: d.data})
		b := *l
		b.records = NewRecordStore(&dir{data: d.data})
		hooked := &beforePutItemStore{Store: store, hook: func(backupfmt.ObjectKey) {
			if err := b.Close(t.Context(), now.Add(time.Second), largeFloor, retLarge); err != nil {
				t.Errorf("b.Close: %v", err)
			}
		}}
		a.store = hooked
		if err := a.Close(t.Context(), now, smallFloor, retSmall); err != nil {
			t.Fatal(err)
		}
		itOpt, err := LastItem(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		known, _ := itOpt.Get()
		cl, ok := known.Item.(backupfmt.CloseItem)
		if !ok || known.Index != 2 || cl.Floor != largeFloor || cl.Retention != retLarge {
			t.Fatalf("log[%d] = %#v, want CloseItem with largeFloor and retLarge", known.Index, known.Item)
		}
	})

	t.Run("small_first_then_large", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		for i := range backupfmt.UnixNanos(4) {
			commit(t, l, i+1)
		}
		a := *l
		a.records = NewRecordStore(&dir{data: d.data})
		b := *l
		b.records = NewRecordStore(&dir{data: d.data})
		hooked := &beforePutItemStore{Store: store, hook: func(backupfmt.ObjectKey) {
			if err := a.Close(t.Context(), now, smallFloor, retSmall); err != nil {
				t.Errorf("a.Close: %v", err)
			}
		}}
		b.store = hooked
		if err := b.Close(t.Context(), now.Add(time.Second), largeFloor, retLarge); err != nil {
			t.Fatal(err)
		}
		itOpt, err := LastItem(t.Context(), store)
		if err != nil {
			t.Fatal(err)
		}
		known, _ := itOpt.Get()
		cl, ok := known.Item.(backupfmt.CloseItem)
		if !ok || known.Index != 3 || cl.Floor != largeFloor || cl.Retention != retLarge {
			t.Fatalf("log[%d] = %#v, want log[3] CloseItem with largeFloor and retLarge", known.Index, known.Item)
		}
	})

	t.Run("partial_overlap_and_regressions_write_nothing", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		for i := range backupfmt.UnixNanos(6) {
			commit(t, l, i+1)
		}
		base := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 4}, Oldest: backupfmt.Place{History: 1, Seq: 6}, OldestTime: 200}
		if err := l.Close(t.Context(), now, base, retLarge); err != nil {
			t.Fatal(err)
		}
		for name, fl := range map[string]backupfmt.Floor{
			"closed_back_oldest_ahead": {Closed: backupfmt.Place{History: 1, Seq: 3}, Oldest: backupfmt.Place{History: 1, Seq: 7}, OldestTime: 250},
			"closed_ahead_oldest_back": {Closed: backupfmt.Place{History: 1, Seq: 5}, Oldest: backupfmt.Place{History: 1, Seq: 5}, OldestTime: 250},
			"oldest_time_back":         {Closed: backupfmt.Place{History: 1, Seq: 5}, Oldest: backupfmt.Place{History: 1, Seq: 7}, OldestTime: 199},
			"equal_places":             {Closed: backupfmt.Place{History: 1, Seq: 4}, Oldest: backupfmt.Place{History: 1, Seq: 6}, OldestTime: 250},
		} {
			if err := l.Close(t.Context(), now, fl, retSmall); err != nil {
				t.Errorf("%s: unexpected error %v", name, err)
			}
			itOpt, err := LastItem(t.Context(), store)
			known, _ := itOpt.Get()
			if err != nil || known.Index != 2 {
				t.Errorf("%s: last index = %d (%v), want 2", name, known.Index, err)
			}
		}
		// Advancing Closed alone without regressing Oldest or OldestTime writes item 3.
		if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 5}, Oldest: backupfmt.Place{History: 1, Seq: 6}, OldestTime: 200}, retSmall); err != nil {
			t.Fatal(err)
		}
		itOpt, err := LastItem(t.Context(), store)
		known, _ := itOpt.Get()
		cl, ok := known.Item.(backupfmt.CloseItem)
		if err != nil || known.Index != 3 || !ok || cl.Retention != retSmall {
			t.Fatalf("after advancing closed: idx=%d item=%#v err=%v", known.Index, known.Item, err)
		}
	})
}

// TestSameContentGetsUniqueNames verifies NewFile and NewWAL return distinct
// names for identical content both within one process and across restarts, and
// refuse before Boot succeeds.
func TestSameContentGetsUniqueNames(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	sum := sha256.Sum256([]byte("same"))
	unbooted := newLedger(t, store, d, "test://x")
	if _, err := unbooted.NewFile("meta", sum); err == nil {
		t.Error("NewFile succeeded before Boot")
	}
	if _, err := unbooted.NewWAL(sum); err == nil {
		t.Error("NewWAL succeeded before Boot")
	}
	l1 := mustOpen(t, store, d, own)
	f1, err := l1.NewFile("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	f2, err := l1.NewFile("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	w1, err := l1.NewWAL(sum)
	if err != nil {
		t.Fatal(err)
	}
	if obj, ok := backupfmt.ParseHistoryObject(w1); !ok {
		t.Fatal("NewWAL returned non-history object key")
	} else if walObj, ok := obj.(backupfmt.WALObject); !ok || walObj.Seq != 2 {
		t.Fatalf("NewWAL object = %#v, want WALObject with Seq 2", obj)
	}
	w2, err := l1.NewWAL(sum)
	if err != nil {
		t.Fatal(err)
	}
	l2 := mustOpen(t, store, d, own)
	f3, err := l2.NewFile("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	w3, err := l2.NewWAL(sum)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[backupfmt.ObjectKey]bool{}
	for _, k := range []backupfmt.ObjectKey{f1, f2, f3, w1, w2, w3} {
		if seen[k] {
			t.Errorf("duplicate key generated: %q", k.String())
		}
		seen[k] = true
	}
}

func TestTheCutDoesNotGoBack(t *testing.T) {
	l := mustOpen(t, objstore.NewMem(), &dir{}, identity(t, 1, 1, 1))
	if err := l.Commit(t.Context(), CommitInput{CutTime: 5, Restorable: true, NewState: opt.Some(testBaseState(t, l, 5))}); err != nil {
		t.Fatal(err)
	}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 4, Restorable: true}); err == nil {
		t.Error("cut time went back")
	}
	// Equal cut while staying restorable is allowed.
	if err := l.Commit(t.Context(), CommitInput{CutTime: 5, Restorable: true}); err != nil {
		t.Errorf("equal cut while staying restorable failed: %v", err)
	}
	// Equal cut going non-restorable is allowed.
	if err := l.Commit(t.Context(), CommitInput{CutTime: 5, Restorable: false}); err != nil {
		t.Errorf("equal cut to non-restorable failed: %v", err)
	}
	// Equal cut becoming restorable again must fail.
	if err := l.Commit(t.Context(), CommitInput{CutTime: 5, Restorable: true}); err == nil {
		t.Error("equal cut becoming restorable succeeded, want error")
	}
	// Strictly later cut becoming restorable again succeeds.
	if err := l.Commit(t.Context(), CommitInput{CutTime: 6, Restorable: true}); err != nil {
		t.Errorf("later cut becoming restorable failed: %v", err)
	}
}

func TestLookProves(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)
	if p, ok := l.Proved(); !ok || p != 1 {
		t.Errorf("proved = (%d,%t) without Look, want (1,true)", p, ok)
	}
	if err := l.Look(t.Context()); err != nil {
		t.Fatalf("Look: %v", err)
	}
	if p, ok := l.Proved(); !ok || p != 2 {
		t.Errorf("proved = (%d,%t) after Look, want (2,true)", p, ok)
	}
	commit(t, l, 2)
	twin := newLedger(t, store, &dir{data: d.data}, "test://x")
	if err := twin.Boot(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	place := backupfmt.Place{History: 1, Seq: 4}
	if err := twin.Close(t.Context(), now, backupfmt.Floor{Closed: place, Oldest: place, OldestTime: 4}, 10); err != nil {
		t.Fatal(err)
	}
	err := l.Look(t.Context())
	if _, ok := errors.AsType[*OtherWriterError](err); !ok {
		t.Errorf("Look = %v, want *OtherWriterError", err)
	}
	if p, ok := l.Proved(); !ok || p != 2 {
		t.Errorf("proved = (%d,%t), want (2,true)", p, ok)
	}
}

func TestALostLogStopsTheProof(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)
	k := backupfmt.FirstItemKey()
	if err := store.Delete(t.Context(), k); err != nil {
		t.Fatal(err)
	}
	err := l.Look(t.Context())
	if _, ok := errors.AsType[*LostError](err); !ok {
		t.Errorf("Look = %v, want *LostError", err)
	}
	if p, ok := l.Proved(); !ok || p != 1 {
		t.Errorf("proved = (%d,%t), want (1,true)", p, ok)
	}
}

// TestTwoCopiesOfARunningMachineMakeOtherCommits verifies the per-commit
// 16-byte nonce prevents two copies with identical ProcessID from creating the
// same commit ID.
func TestTwoCopiesOfARunningMachineMakeOtherCommits(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	twin := *l
	twin.records = NewRecordStore(&dir{data: d.data})
	commit(t, l, 1)
	err := twin.Commit(t.Context(), CommitInput{CutTime: 1})
	if _, ok := errors.AsType[*OtherWriterError](err); !ok {
		t.Errorf("twin commit = %T (%v), want *OtherWriterError", err, err)
	}
}

func TestRecordBoundsToEightDestinations(t *testing.T) {
	d, own := &dir{}, identity(t, 1, 1, 1)
	for i := range 10 {
		s := objstore.NewMem()
		url := "test://dest-" + string(rune('a'+i))
		if _, err := openLedger(t, s, d, own, url); err != nil {
			t.Fatal(err)
		}
	}
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Histories) != maxHistories {
		t.Fatalf("record kept %d histories, want %d", len(rec.Histories), maxHistories)
	}
	if rec.Histories[0].URL != "test://dest-j" || rec.Histories[maxHistories-1].URL != "test://dest-c" {
		t.Fatalf("record URLs = first %q last %q, want dest-j .. dest-c", rec.Histories[0].URL, rec.Histories[maxHistories-1].URL)
	}
}

type phantomExistsStore struct {
	objstore.Store
	active bool
}

func (p *phantomExistsStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if p.active {
		if obj, ok := backupfmt.ParseHistoryObject(key); ok {
			if _, isCommit := obj.(backupfmt.CommitObject); isCommit {
				return objstore.ErrAlreadyExists
			}
		}
	}
	return p.Store.PutExclusive(ctx, key, data)
}

func TestSettleConflictOnFreeNameIsRetryable(t *testing.T) {
	t.Run("intact_log_keeps_sending_and_retries", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		phantom := &phantomExistsStore{Store: store, active: true}
		l.store = sentStarts{phantom, t, l.records.local}
		err := l.Commit(t.Context(), CommitInput{CutTime: 1})
		if err == nil {
			t.Fatal("expected retryable error on conflict")
		}
		if _, ok := errors.AsType[*LostError](err); ok {
			t.Fatalf("Commit with conflict on free name = %T (%v), want non-*LostError", err, err)
		}
		if !l.sending.IsSome() || l.Ready() {
			t.Fatal("expected unanswered send kept and ledger unready")
		}
		phantom.active = false
		if err := l.Settle(t.Context()); err != nil {
			t.Fatalf("Settle after conflict cleared: %v", err)
		}
		if !l.Ready() {
			t.Fatal("ledger not ready after Settle")
		}
		if made, ok := l.Made(); !ok || made != 2 {
			t.Fatalf("made = (%d,%t), want (2,true)", made, ok)
		}
	})

	t.Run("missing_log_during_conflict_is_lost", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		if err := store.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
			t.Fatal(err)
		}
		l.store = sentStarts{&phantomExistsStore{Store: store, active: true}, t, l.records.local}
		err := l.Commit(t.Context(), CommitInput{CutTime: 1})
		if _, ok := errors.AsType[*LostError](err); !ok {
			t.Fatalf("Commit with conflict and deleted log = %T (%v), want *LostError", err, err)
		}
	})
}

// answersConflict answers ErrConflict in the place of ErrAlreadyExists.
type answersConflict struct{ objstore.Store }

func (s answersConflict) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	err := s.Store.PutExclusive(ctx, key, data)
	if errors.Is(err, objstore.ErrAlreadyExists) {
		return objstore.ErrConflict
	}
	return err
}

// TestAConflictIsDecidedByTheObjectThatIsThere: a conflict does not say whether
// the object exists, so a commit and a Close read the name.
func TestAConflictIsDecidedByTheObjectThatIsThere(t *testing.T) {
	setup := func(t *testing.T) (*objstore.Mem, *Ledger, *Ledger) {
		store := objstore.NewMem()
		l := mustOpen(t, store, &dir{}, identity(t, 1, 1, 1))
		commit(t, l, 1)
		other := *l
		other.records = NewRecordStore(&dir{})
		l.store = sentStarts{answersConflict{store}, t, l.records.local}
		return store, l, &other
	}
	t.Run("a commit of another writer", func(t *testing.T) {
		_, l, other := setup(t)
		commit(t, other, 2)
		if err := l.Commit(t.Context(), CommitInput{CutTime: 2}); !isOtherWriterErr(err) {
			t.Fatalf("Commit = %T (%v), want *OtherWriterError", err, err)
		}
	})
	t.Run("the own commit", func(t *testing.T) {
		store, l, _ := setup(t)
		l.store = sentStarts{&wire{Store: answersConflict{store}, fate: func(backupfmt.ObjectKey) fate { return answerLost }}, t, l.records.local}
		if err := l.Commit(t.Context(), CommitInput{CutTime: 2}); err == nil {
			t.Fatal("the commit got an answer")
		}
		l.store = sentStarts{answersConflict{store}, t, l.records.local}
		if err := l.Settle(t.Context()); err != nil {
			t.Fatalf("Settle = %v", err)
		}
		if made, _ := l.Made(); made != 3 {
			t.Fatalf("made = %d, want 3", made)
		}
	})
	t.Run("a Close of another writer", func(t *testing.T) {
		_, l, other := setup(t)
		closeBefore(t, other, 1, 1)
		closeBefore(t, l, 2, 2)
		if known, _ := l.Item(); known.Index != 3 {
			t.Fatalf("the last item is %d, want 3", known.Index)
		}
	})
}

type recordCommitPuts struct {
	objstore.Store
	failRemaining int
	payloads      [][]byte
	ids           map[backupfmt.CommitID]bool
}

func (r *recordCommitPuts) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if obj, ok := backupfmt.ParseHistoryObject(key); ok {
		if _, isCommit := obj.(backupfmt.CommitObject); isCommit {
			_, payload, err := backupfmt.DecodeEnvelope(data)
			if err != nil {
				return err
			}
			r.payloads = append(r.payloads, bytes.Clone(payload))
			r.ids[backupfmt.CommitIDOf(payload)] = true
			if r.failRemaining > 0 {
				r.failRemaining--
				return errors.New("no answer")
			}
		}
	}
	return r.Store.PutExclusive(ctx, key, data)
}

func TestBootRetryResendsSameCommitBytes(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	recStore := &recordCommitPuts{Store: store, failRemaining: 10, ids: map[backupfmt.CommitID]bool{}}
	l := newLedger(t, recStore, d, "test://x")
	for range 10 {
		if err := l.Boot(t.Context(), own, now); err == nil {
			t.Fatal("expected error while commit unanswered")
		}
	}
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	kl, ok := rec.Histories[0].State.(backupfmt.KnownLog)
	if !ok || len(kl.SentCommitIDs) != 1 || len(recStore.ids) != 1 || len(recStore.payloads) != 10 {
		t.Fatalf("sent IDs=%#v unique=%d attempts=%d, want 1, 1, 10", rec.Histories[0].State, len(recStore.ids), len(recStore.payloads))
	}
	for i := 1; i < len(recStore.payloads); i++ {
		if !bytes.Equal(recStore.payloads[0], recStore.payloads[i]) {
			t.Fatalf("retry %d sent different commit bytes", i)
		}
	}
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatalf("Boot retry after store recovered: %v", err)
	}
	if !bytes.Equal(recStore.payloads[0], recStore.payloads[len(recStore.payloads)-1]) {
		t.Fatal("final Boot retry sent different commit bytes")
	}
	if !l.Ready() {
		t.Fatal("ledger not ready after Boot retry succeeded")
	}
}

func TestSettleResendsIdenticalBytesAfterFailure(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	recStore := &recordCommitPuts{Store: store, failRemaining: 1, ids: map[backupfmt.CommitID]bool{}}
	l.store = sentStarts{recStore, t, l.records.local}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 5}); err == nil {
		t.Fatal("expected unanswered commit error")
	}
	if l.Ready() {
		t.Fatal("ledger stayed ready after commit error")
	}
	if err := l.Settle(t.Context()); err != nil {
		t.Fatalf("Settle: %v", err)
	}
	if len(recStore.payloads) != 2 || len(recStore.ids) != 1 || !bytes.Equal(recStore.payloads[0], recStore.payloads[1]) {
		t.Fatalf("Settle sent %d payloads (%d unique), want 2 identical payloads", len(recStore.payloads), len(recStore.ids))
	}
	if !l.Ready() {
		t.Fatal("ledger not ready after Settle")
	}
}

func TestNewWALRequiresReadyAndCommitChecksWALPlace(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	h := &held{Store: store}
	l := mustOpen(t, h, d, own)
	sum := sha256.Sum256([]byte("wal"))
	h.armed = true
	if err := l.Commit(t.Context(), CommitInput{CutTime: 1}); err == nil {
		t.Fatal("expected lost answer")
	}
	if _, err := l.NewWAL(sum); err == nil {
		t.Fatal("NewWAL succeeded while a commit is unsettled")
	}
	if err := l.Settle(t.Context()); err != nil {
		t.Fatal(err)
	}
	known, ok := l.Item()
	if !ok {
		t.Fatal("missing known item")
	}
	destID, err := l.destinationID()
	if err != nil {
		t.Fatal(err)
	}
	otherDest := backupfmt.DestinationIDOf(itemID(t, 0xfe))
	if otherDest == destID {
		otherDest = backupfmt.DestinationIDOf(itemID(t, 0xfd))
	}
	hist := known.Item.ItemCurrent()
	wrongSeqKey, err := backupfmt.WALKey(destID, hist, 2, 1, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	wrongHistIdxKey, err := backupfmt.WALKey(destID, backupfmt.HistoryRef{Index: 2, ID: historyID(t, 2)}, 3, 1, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	wrongHistIDKey, err := backupfmt.WALKey(destID, backupfmt.HistoryRef{Index: hist.Index, ID: historyID(t, 9)}, 3, 1, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	wrongDestKey, err := backupfmt.WALKey(otherDest, hist, 3, 1, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	for name, key := range map[string]backupfmt.ObjectKey{
		"wrong_seq":            wrongSeqKey,
		"wrong_history_index":  wrongHistIdxKey,
		"wrong_history_id":     wrongHistIDKey,
		"wrong_destination_id": wrongDestKey,
	} {
		err := l.Commit(t.Context(), CommitInput{
			CutTime: 2,
			WAL:     []backupfmt.CommitWAL{{ShardID: "meta", FirstLSN: 1, LastLSN: 1, Payload: backupfmt.ObjectWAL{Key: key}}},
		})
		if err == nil {
			t.Errorf("Commit accepted ObjectWAL with %s (%q)", name, key.String())
		}
	}
	wrongBaseKey, err := backupfmt.FileKey(otherDest, hist, 1, "meta", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Commit(t.Context(), CommitInput{
		CutTime:    2,
		Restorable: true,
		NewState: opt.Some(backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
			ShardID: "meta", CheckpointLSN: 1, CutTime: 2, Manifest: wrongBaseKey,
			WalFrom: backupfmt.Place{History: hist.Index, Seq: 1}, TakenAt: 2,
		}}}),
	}); err == nil {
		t.Errorf("Commit accepted NewState manifest with wrong destination ID (%q)", wrongBaseKey.String())
	}
	goodKey, err := l.NewWAL(sum)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Commit(t.Context(), CommitInput{
		CutTime: 2,
		WAL:     []backupfmt.CommitWAL{{ShardID: "meta", FirstLSN: 1, LastLSN: 1, Payload: backupfmt.ObjectWAL{Key: goodKey}}},
	}); err != nil {
		t.Fatalf("Commit rejected matching ObjectWAL: %v", err)
	}
}

type conflictStore struct {
	objstore.Store
	items bool
	n     int
	limit int
}

var errConflictProbeGaveUp = errors.New("conflict probe gave up")

func (c *conflictStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if _, isItem := backupfmt.ParseLogItemKey(key); isItem && c.items {
		c.n++
		if c.n > c.limit {
			return errConflictProbeGaveUp
		}
		return objstore.ErrAlreadyExists
	}
	return c.Store.PutExclusive(ctx, key, data)
}

func (c *conflictStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return c.PutExclusive(ctx, key, data)
}

func TestCloseAndFollowDoNotSpinOnConflict(t *testing.T) {
	t.Run("close", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		c := &conflictStore{Store: store, items: true, limit: 100}
		l.store = sentStarts{c, t, l.records.local}
		p := backupfmt.Place{History: 1, Seq: 1}
		err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10)
		if err == nil || errors.Is(err, errConflictProbeGaveUp) || c.n != 1 {
			t.Fatalf("Close err=%v creates=%d, want retryable error after 1 create", err, c.n)
		}
	})

	t.Run("follow", func(t *testing.T) {
		c := &conflictStore{Store: objstore.NewMem(), items: true, limit: 100}
		_, err := openLedger(t, c, &dir{}, identity(t, 1, 1, 1), "test://x")
		if err == nil || errors.Is(err, errConflictProbeGaveUp) || c.n != 1 {
			t.Fatalf("follow err=%v creates=%d, want retryable error after 1 create", err, c.n)
		}
	})
}

// lateItemStore holds back each create of a log item and gives no answer to it.
type lateItemStore struct {
	objstore.Store
	key  backupfmt.ObjectKey
	data []byte
}

func (s *lateItemStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if _, isItem := backupfmt.ParseLogItemKey(key); !isItem {
		return s.Store.PutExclusive(ctx, key, data)
	}
	s.key, s.data = key, data
	return errors.New("no answer")
}

func (s *lateItemStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	return s.PutExclusive(ctx, key, data)
}

func TestPendingStartSurvivesDestinationSwitch(t *testing.T) {
	t.Run("landed", func(t *testing.T) {
		a, b, d, own := objstore.NewMem(), objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		h := &lateItemStore{Store: a}
		if _, err := openLedger(t, h, d, own, "test://a"); err == nil {
			t.Fatal("expected lost answer on start item")
		}
		if _, err := openLedger(t, b, d, own, "test://b"); err != nil {
			t.Fatal(err)
		}
		if err := a.PutExclusive(t.Context(), h.key, h.data); err != nil {
			t.Fatal(err)
		}
		la, err := openLedger(t, a, d, own, "test://a")
		if err != nil {
			t.Fatalf("returning to A after landed start failed: %v", err)
		}
		rec, err := loadRecord(d)
		if err != nil {
			t.Fatal(err)
		}
		if len(rec.Histories) != 2 || rec.Histories[0].URL != "test://a" || rec.Histories[1].URL != "test://b" {
			t.Fatalf("histories = %+v, want [test://a, test://b]", rec.Histories)
		}
		if !la.Ready() {
			t.Fatal("expected ledger ready at A")
		}
	})

	t.Run("unlanded", func(t *testing.T) {
		a, b, d, own := objstore.NewMem(), objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		h := &lateItemStore{Store: a}
		if _, err := openLedger(t, h, d, own, "test://a"); err == nil {
			t.Fatal("expected lost answer on start item")
		}
		recBefore, err := loadRecord(d)
		if err != nil {
			t.Fatal(err)
		}
		openA, ok := recBefore.Histories[0].State.(backupfmt.OpenStart)
		if !ok || len(openA.SentItemIDs) != 1 {
			t.Fatalf("open start for A = %+v (ok=%t), want 1 sent ID", openA, ok)
		}
		if _, err := openLedger(t, b, d, own, "test://b"); err != nil {
			t.Fatal(err)
		}
		la, err := openLedger(t, a, d, own, "test://a")
		if err != nil {
			t.Fatalf("returning to A after unlanded start failed: %v", err)
		}
		known, ok := la.Item()
		if !ok || known.Item.ItemID() == openA.SentItemIDs[0] || known.Item.ItemIdentity() != own {
			t.Fatalf("adopted item = %+v (ok=%t), want another ID than %v and the same identity", known, ok, openA.SentItemIDs[0])
		}
		rec, err := loadRecord(d)
		if err != nil {
			t.Fatal(err)
		}
		if len(rec.Histories) != 2 || rec.Histories[0].URL != "test://a" || rec.Histories[1].URL != "test://b" {
			t.Fatalf("histories = %+v, want [test://a, test://b]", rec.Histories)
		}
	})

	t.Run("identity_mismatch_refused", func(t *testing.T) {
		a, b, d, own1, own2 := objstore.NewMem(), objstore.NewMem(), &dir{}, identity(t, 1, 1, 1), identity(t, 1, 2, 2)
		h := &lateItemStore{Store: a}
		if _, err := openLedger(t, h, d, own1, "test://a"); err == nil {
			t.Fatal("expected lost answer on start item")
		}
		if _, err := openLedger(t, b, d, own2, "test://b"); err != nil {
			t.Fatal(err)
		}
		objects, record := countObjects(t, a), bytes.Clone(d.data)
		if _, err := openLedger(t, a, d, own2, "test://a"); err == nil {
			t.Fatal("expected error for the mismatched identity of the open start")
		} else if _, ok := errors.AsType[*OtherBranchError](err); !ok {
			t.Fatalf("err = %T (%v), want *OtherBranchError", err, err)
		}
		if n := countObjects(t, a); n != objects {
			t.Fatalf("refused start left %d objects, want %d", n, objects)
		}
		if !bytes.Equal(d.data, record) {
			t.Fatal("refused start changed the record")
		}
	})
}

func TestEmptyDestinationAtMovedURLIsLost(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	commit(t, mustOpen(t, store, d, own), 1)
	l, err := openLedger(t, store, d, own, "test://moved")
	if err != nil {
		t.Fatal(err)
	}
	commit(t, l, 2)
	empty := objstore.NewMem()
	_, err = openLedger(t, empty, d, own, "test://moved")
	if _, ok := errors.AsType[*LostError](err); !ok {
		t.Fatalf("empty destination at moved URL = %T (%v), want *LostError", err, err)
	}
	if n := countObjects(t, empty); n != 0 {
		t.Fatalf("refused start wrote %d objects", n)
	}
}

func TestCloseWrittenAtIsWriterClock(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	p := backupfmt.Place{History: 1, Seq: 1}
	if err := l.Close(t.Context(), time.Unix(0, 500), backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); err != nil {
		t.Fatal(err)
	}
	it, ok := l.Item()
	if !ok || it.Item.ItemWrittenAt() != 500 {
		t.Fatalf("WrittenAt = %d (ok=%t), want writer clock 500", it.Item.ItemWrittenAt(), ok)
	}
}

func TestGettersBeforeAndAfterBootCommitLook(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := newLedger(t, store, d, "test://x")
	if _, ok := l.Item(); ok {
		t.Error("Item() ok before Boot, want false")
	}
	if _, ok := l.Proved(); ok {
		t.Error("Proved() ok before Boot, want false")
	}
	if _, ok := l.Made(); ok {
		t.Error("Made() ok before Boot, want false")
	}
	if _, ok := l.BootSeq(); ok {
		t.Error("BootSeq() ok before Boot, want false")
	}
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	if it, ok := l.Item(); !ok || it.Index != 1 {
		t.Fatalf("Item() after Boot = (%+v,%t), want index 1", it, ok)
	}
	if p, ok := l.Proved(); !ok || p != 1 {
		t.Fatalf("Proved() after Boot = (%d,%t), want (1,true)", p, ok)
	}
	if m, ok := l.Made(); !ok || m != 1 {
		t.Fatalf("Made() after Boot = (%d,%t), want (1,true)", m, ok)
	}
	if b, ok := l.BootSeq(); !ok || b != 1 {
		t.Fatalf("BootSeq() after Boot = (%d,%t), want (1,true)", b, ok)
	}
	commit(t, l, 1)
	if m, ok := l.Made(); !ok || m != 2 {
		t.Fatalf("Made() after commit = (%d,%t), want (2,true)", m, ok)
	}
	if p, ok := l.Proved(); !ok || p != 1 {
		t.Fatalf("Proved() before Look = (%d,%t), want (1,true)", p, ok)
	}
	if err := l.Look(t.Context()); err != nil {
		t.Fatal(err)
	}
	if p, ok := l.Proved(); !ok || p != 2 {
		t.Fatalf("Proved() after Look = (%d,%t), want (2,true)", p, ok)
	}
}

type afterCommitPutHook struct {
	objstore.Store
	hook func()
}

func (a *afterCommitPutHook) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	err := a.Store.PutExclusive(ctx, key, data)
	if err == nil && a.hook != nil {
		if obj, ok := backupfmt.ParseHistoryObject(key); ok {
			if _, isCommit := obj.(backupfmt.CommitObject); isCommit {
				h := a.hook
				a.hook = nil
				h()
			}
		}
	}
	return err
}

func TestBootProvesThroughLook(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	hooked := &afterCommitPutHook{
		Store: store,
		hook: func() {
			p := backupfmt.Place{History: 1, Seq: 2}
			writeItem(t, store, 2, backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 81), WrittenAt: 10,
				Identity: own, Current: backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
				Floor: backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, Retention: 10,
			})
		},
	}
	l, err := openLedger(t, hooked, d, own, "test://x")
	if _, ok := errors.AsType[*OtherWriterError](err); !ok || l.Booted() {
		t.Fatalf("Boot with closed boot commit = %T (%v), booted=%t; want *OtherWriterError and false", err, err, l.Booted())
	}
}

func TestARetriedBootProvesThroughLook(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l, err := openLedger(t, &held{Store: store, armed: true}, d, own, "test://x")
	if err == nil {
		t.Fatal("expected lost answer on boot commit")
	}
	p := backupfmt.Place{History: 1, Seq: 2}
	writeItem(t, store, 2, backupfmt.CloseItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 82), WrittenAt: 10,
		Identity: own, Current: backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
		Floor: backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, Retention: 10,
	})
	// The retry resends the boot commit into the number that is now closed.
	err = l.Boot(t.Context(), own, now)
	if _, ok := errors.AsType[*OtherWriterError](err); !ok || l.Booted() {
		t.Fatalf("retried Boot with closed boot commit = %T (%v), booted=%t; want *OtherWriterError and false", err, err, l.Booted())
	}
}

func TestBootingAgainKeepsBootSeq(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)
	commit(t, l, 2)
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	if boot, ok := l.BootSeq(); !ok || boot != 1 {
		t.Fatalf("BootSeq() after second Boot = (%d,%t), want (1,true)", boot, ok)
	}
	file, err := l.NewFile("meta", [32]byte{})
	if err != nil {
		t.Fatal(err)
	}
	if obj, ok := backupfmt.ParseHistoryObject(file); !ok || obj.(backupfmt.FileObject).Boot != 1 {
		t.Fatalf("NewFile key = %v, want boot 1", file)
	}
	wal, err := l.NewWAL([32]byte{})
	if err != nil {
		t.Fatal(err)
	}
	if obj, ok := backupfmt.ParseHistoryObject(wal); !ok || obj.(backupfmt.WALObject).Boot != 1 {
		t.Fatalf("NewWAL key = %v, want boot 1", wal)
	}
	commit(t, l, 3)
	last, ok := l.Last().Get()
	if !ok || last.Commit.BootSeq != 1 {
		t.Fatalf("commit after second Boot = (%+v,%t), want BootSeq 1", last, ok)
	}
}

func TestAChangedLogItemStopsTheProof(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)
	k := backupfmt.FirstItemKey()
	replaced := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID(t, 99),
		WrittenAt: 1,
		Identity:  own,
		Current:   backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
	}
	payload, err := backupfmt.EncodeLogItem(replaced)
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(own.DatabaseID(), payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), k, env); err != nil {
		t.Fatal(err)
	}
	err = l.Look(t.Context())
	if _, ok := errors.AsType[*LostError](err); !ok {
		t.Fatalf("Look with replaced item ID = %T (%v), want *LostError", err, err)
	}
	if p, ok := l.Proved(); !ok || p != 1 {
		t.Fatalf("proved = (%d,%t), want (1,true)", p, ok)
	}
}

func TestFollowRefusesFloorMovingBack(t *testing.T) {
	base := backupfmt.Floor{
		Closed:     backupfmt.Place{History: 1, Seq: 4},
		Oldest:     backupfmt.Place{History: 1, Seq: 6},
		OldestTime: 200,
	}
	for name, bad := range map[string]backupfmt.Floor{
		"closed_back":      {Closed: backupfmt.Place{History: 1, Seq: 3}, Oldest: backupfmt.Place{History: 1, Seq: 6}, OldestTime: 200},
		"oldest_back":      {Closed: backupfmt.Place{History: 1, Seq: 4}, Oldest: backupfmt.Place{History: 1, Seq: 5}, OldestTime: 200},
		"oldest_time_back": {Closed: backupfmt.Place{History: 1, Seq: 4}, Oldest: backupfmt.Place{History: 1, Seq: 6}, OldestTime: 199},
	} {
		t.Run(name, func(t *testing.T) {
			store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
			l := mustOpen(t, store, d, own)
			for i := range backupfmt.UnixNanos(5) {
				commit(t, l, i+1)
			}
			if err := l.Close(t.Context(), now, base, 10); err != nil {
				t.Fatal(err)
			}
			writeItem(t, store, 3, backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 42), WrittenAt: 10,
				Identity: own, Current: backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
				Floor: bad, Retention: 10,
			})
			if err := l.follow(t.Context(), own); err == nil {
				t.Fatalf("follow accepted CloseItem moving %s back", name)
			}
			if it, ok := l.Item(); !ok || it.Index != 2 {
				t.Fatalf("known item after rejected close = (%+v,%t), want index 2", it, ok)
			}
		})
	}
}

func TestBasesCarriedAndLoadedAcrossRestart(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	sum := sha256.Sum256([]byte("manifest"))
	mKey, err := l.NewFile("meta", sum)
	if err != nil {
		t.Fatal(err)
	}
	st := backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
		ShardID: "meta", CheckpointLSN: 5, CutTime: 10, Manifest: mKey,
		LiveBytes: 12, WalFrom: backupfmt.Place{History: 1, Seq: 1}, TakenAt: 11,
	}}}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 10, Restorable: true, NewState: opt.Some(st)}); err != nil {
		t.Fatal(err)
	}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 12, Restorable: true}); err != nil {
		t.Fatal(err)
	}
	last, ok := l.Last().Get()
	if !ok {
		t.Fatal("missing last commit")
	}
	if ba, ok := last.Commit.Bases.(backupfmt.BasesAt); !ok || ba.Seq != 2 {
		t.Fatalf("commit 3 bases = %#v, want BasesAt{Seq: 2}", last.Commit.Bases)
	}
	if !reflect.DeepEqual(l.State(), st) {
		t.Fatalf("State() after commit 3 = %#v, want %#v", l.State(), st)
	}
	l2 := mustOpen(t, store, d, own)
	if !reflect.DeepEqual(l2.State(), st) {
		t.Fatalf("State() after restart = %#v, want %#v", l2.State(), st)
	}
}

func TestBootCommitPreservesEndsAndRestorable(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	ends := []backupfmt.ShardEnd{{ShardID: "meta", LSN: 9, WalBytesSinceBase: 42}}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 10, Restorable: true, Ends: ends, NewState: opt.Some(testBaseState(t, l, 10))}); err != nil {
		t.Fatal(err)
	}
	l2 := mustOpen(t, store, d, own)
	last, ok := l2.Last().Get()
	if !ok {
		t.Fatal("missing boot commit")
	}
	if !last.Commit.Restorable || !reflect.DeepEqual(last.Commit.Ends, ends) {
		t.Fatalf("boot commit Restorable=%t Ends=%+v, want true and %+v", last.Commit.Restorable, last.Commit.Ends, ends)
	}
}

func TestLastRestorableAndBootSeq(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	if err := l.Commit(t.Context(), CommitInput{CutTime: 10, Restorable: true, NewState: opt.Some(testBaseState(t, l, 10))}); err != nil {
		t.Fatal(err)
	}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 11, Restorable: false}); err != nil {
		t.Fatal(err)
	}
	c3, ok := l.Last().Get()
	if !ok {
		t.Fatal("missing commit 3")
	}
	wantLR := backupfmt.Place{History: 1, Seq: 2}
	if got, ok := c3.Commit.LastRestorable.Get(); !ok || got != wantLR {
		t.Fatalf("commit 3 LastRestorable = (%v,%t), want (%v,true)", got, ok, wantLR)
	}
	if c3.Commit.BootSeq != 1 {
		t.Fatalf("commit 3 BootSeq = %d, want 1", c3.Commit.BootSeq)
	}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 12, Restorable: false}); err != nil {
		t.Fatal(err)
	}
	c4, ok := l.Last().Get()
	if !ok {
		t.Fatal("missing commit 4")
	}
	if got, ok := c4.Commit.LastRestorable.Get(); !ok || got != wantLR {
		t.Fatalf("commit 4 LastRestorable = (%v,%t), want (%v,true)", got, ok, wantLR)
	}
	if c4.Commit.BootSeq != 1 {
		t.Fatalf("commit 4 BootSeq = %d, want 1", c4.Commit.BootSeq)
	}
}

func TestLastStripsInlineWALFrames(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	if err := l.Commit(t.Context(), CommitInput{
		CutTime: 5,
		WAL:     []backupfmt.CommitWAL{{ShardID: "meta", FirstLSN: 1, LastLSN: 2, Payload: backupfmt.InlineWAL{Frames: []byte("frames")}}},
	}); err != nil {
		t.Fatal(err)
	}
	last, ok := l.Last().Get()
	if !ok || len(last.Commit.WAL) != 1 {
		t.Fatalf("unexpected last commit: %+v", last)
	}
	if inl, ok := last.Commit.WAL[0].Payload.(backupfmt.InlineWAL); !ok || len(inl.Frames) != 0 {
		t.Fatalf("Last() inline WAL = %#v, want empty frames", last.Commit.WAL[0].Payload)
	}
	known, _ := l.Item()
	destID, err := l.destinationID()
	if err != nil {
		t.Fatal(err)
	}
	storedOpt, err := ReadCommit(t.Context(), store, destID, known.Item.ItemCurrent(), 2)
	if err != nil {
		t.Fatal(err)
	}
	stored, _ := storedOpt.Get()
	if inl, ok := stored.Commit.WAL[0].Payload.(backupfmt.InlineWAL); !ok || string(inl.Frames) != "frames" {
		t.Fatalf("stored inline WAL = %#v, want \"frames\"", stored.Commit.WAL[0].Payload)
	}
}

func TestCloseRefusesUnbootedAndFuturePlaces(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)
	unbooted := newLedger(t, store, d, "test://x")
	if _, err := unbooted.Load(); err != nil {
		t.Fatal(err)
	}
	before := countObjects(t, store)
	p1 := backupfmt.Place{History: 1, Seq: 1}
	if err := unbooted.Close(t.Context(), now, backupfmt.Floor{Closed: p1, Oldest: p1, OldestTime: 1}, 10); err == nil {
		t.Error("Close succeeded before Boot")
	}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 3}, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 3}, 10); err == nil {
		t.Error("Close succeeded with closed place after last made commit")
	}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p1, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 3}, 10); err == nil {
		t.Error("Close succeeded with oldest place after last made commit")
	}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: backupfmt.Place{History: 2, Seq: 1}, Oldest: backupfmt.Place{History: 2, Seq: 1}, OldestTime: 1}, 10); err == nil {
		t.Error("Close succeeded with history after current")
	}
	if after := countObjects(t, store); after != before {
		t.Fatalf("refused Close calls wrote %d objects", after-before)
	}
}

func TestEmptiedDestinationAndMissingStartAreLost(t *testing.T) {
	t.Run("emptied_before_close", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		commit(t, l, 1)
		if err := store.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
			t.Fatal(err)
		}
		beforeRec := bytes.Clone(d.data)
		p := backupfmt.Place{History: 1, Seq: 1}
		fl := backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}
		if err := l.Close(t.Context(), now, fl, 10); !isLostErr(err) {
			t.Fatalf("first Close = %T (%v), want *LostError", err, err)
		}
		if !bytes.Equal(d.data, beforeRec) {
			t.Fatal("first Close changed local record after *LostError")
		}
		if err := l.Close(t.Context(), now, fl, 10); !isLostErr(err) {
			t.Fatalf("second Close = %T (%v), want *LostError", err, err)
		}
		if !bytes.Equal(d.data, beforeRec) {
			t.Fatal("second Close changed local record after *LostError")
		}
		if err := l.Look(t.Context()); !isLostErr(err) {
			t.Fatalf("Look = %T (%v), want *LostError", err, err)
		}
		if _, err := openLedger(t, store, d, own, "test://x"); !isLostErr(err) {
			t.Fatalf("Boot = %T (%v), want *LostError", err, err)
		}
	})

	t.Run("missing_item_1_with_item_2", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		if err := l.Check(t.Context()); err != nil {
			t.Fatalf("Check on intact log/1: %v", err)
		}
		p := backupfmt.Place{History: 1, Seq: 1}
		fl := backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}
		if err := l.Close(t.Context(), now, fl, 10); err != nil {
			t.Fatal(err)
		}
		if err := l.Check(t.Context()); err != nil {
			t.Fatalf("Check on intact log/1 and log/2: %v", err)
		}
		if err := store.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
			t.Fatal(err)
		}
		if err := l.Check(t.Context()); !isLostErr(err) {
			t.Fatalf("Check with missing log/1 = %T (%v), want *LostError", err, err)
		}
		commit(t, l, 2)
		beforeRec := bytes.Clone(d.data)
		fl2 := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 2}, OldestTime: 2}
		if err := l.Close(t.Context(), now, fl2, 10); !isLostErr(err) {
			t.Fatalf("Close with missing log/1 = %T (%v), want *LostError", err, err)
		}
		if !bytes.Equal(d.data, beforeRec) {
			t.Fatal("Close changed local record when log/1 was missing")
		}
		if _, err := openLedger(t, store, d, own, "test://x"); !isLostErr(err) {
			t.Fatalf("Boot with missing log/1 = %T (%v), want *LostError", err, err)
		}
	})

	t.Run("replaced_known_item_2", func(t *testing.T) {
		store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
		l := mustOpen(t, store, d, own)
		commit(t, l, 1)
		p := backupfmt.Place{History: 1, Seq: 1}
		if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); err != nil {
			t.Fatal(err)
		}
		k2 := itemKeyFor(t, store, 2)
		repl := backupfmt.CloseItem{
			Version: backupfmt.LogItemVersion, ID: itemID(t, 97), WrittenAt: 10,
			Identity: own, Current: backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
			Floor: backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, Retention: 10,
		}
		payload, err := backupfmt.EncodeLogItem(repl)
		if err != nil {
			t.Fatal(err)
		}
		env, err := backupfmt.EncodeEnvelope(own.DatabaseID(), payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), k2, env); err != nil {
			t.Fatal(err)
		}
		if err := l.Check(t.Context()); !isLostErr(err) {
			t.Fatalf("Check with replaced log/2 = %T (%v), want *LostError", err, err)
		}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p2, Oldest: p2, OldestTime: 2}, 10); !isLostErr(err) {
			t.Fatalf("Close with replaced log/2 = %T (%v), want *LostError", err, err)
		}
	})

	t.Run("check_without_known_item_fails", func(t *testing.T) {
		if err := newLedger(t, objstore.NewMem(), &dir{}, "test://x").Check(t.Context()); err == nil {
			t.Error("Check succeeded with no known item")
		}
	})
}

func isLostErr(err error) bool {
	_, ok := errors.AsType[*LostError](err)
	return ok
}

type countingStore struct {
	objstore.Store
	reads  int
	writes int
}

func (c *countingStore) reset() { c.reads, c.writes = 0, 0 }

func (c *countingStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	c.reads++
	return c.Store.Get(ctx, key)
}

func (c *countingStore) GetRange(ctx context.Context, key backupfmt.ObjectKey, off, length int64) ([]byte, error) {
	c.reads++
	return c.Store.GetRange(ctx, key, off, length)
}

func (c *countingStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	c.writes++
	return c.Store.PutExclusive(ctx, key, data)
}

func (c *countingStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	c.writes++
	return c.Store.PutExclusiveOnce(ctx, key, data)
}

func (c *countingStore) Put(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	c.writes++
	return c.Store.Put(ctx, key, data)
}

func (c *countingStore) Delete(ctx context.Context, key backupfmt.ObjectKey) error {
	c.writes++
	return c.Store.Delete(ctx, key)
}

func TestRequestCounts(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	cs := &countingStore{Store: store}
	l := mustOpen(t, cs, d, own)
	if cs.reads != 7 || cs.writes != 4 {
		t.Fatalf("boot at a new destination: reads=%d writes=%d, want 7, 4", cs.reads, cs.writes)
	}
	st := testBaseState(t, l, 10)
	if err := l.Commit(t.Context(), CommitInput{CutTime: 10, Restorable: true, NewState: opt.Some(st)}); err != nil {
		t.Fatal(err)
	}
	cs.reset()
	if err := l.Commit(t.Context(), CommitInput{CutTime: 11, Restorable: true}); err != nil {
		t.Fatal(err)
	}
	if cs.reads != 0 || cs.writes != 1 {
		t.Fatalf("commit after bases: reads=%d writes=%d, want 0, 1", cs.reads, cs.writes)
	}
	cs.reset()
	if err := l.Look(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cs.reads != 2 || cs.writes != 0 {
		t.Fatalf("look: reads=%d writes=%d, want 2, 0", cs.reads, cs.writes)
	}
	cs.reset()
	if err := l.Check(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cs.reads != 2 || cs.writes != 0 {
		t.Fatalf("check with log/1: reads=%d writes=%d, want 2, 0", cs.reads, cs.writes)
	}
	cs.reset()
	l2, err := openLedger(t, cs, d, own, "test://x")
	if err != nil {
		t.Fatal(err)
	}
	if cs.reads != 8 || cs.writes != 2 {
		t.Fatalf("boot with log/1: reads=%d writes=%d, want 8, 2", cs.reads, cs.writes)
	}
	p := backupfmt.Place{History: 1, Seq: 1}
	if err := l2.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); err != nil {
		t.Fatal(err)
	}
	if err := l2.Commit(t.Context(), CommitInput{CutTime: 12, Restorable: true}); err != nil {
		t.Fatal(err)
	}
	cs.reset()
	if err := l2.Check(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cs.reads != 3 || cs.writes != 0 {
		t.Fatalf("check with log/2: reads=%d writes=%d, want 3, 0", cs.reads, cs.writes)
	}
	cs.reset()
	if _, err := openLedger(t, cs, d, own, "test://x"); err != nil {
		t.Fatal(err)
	}
	if cs.reads != 9 || cs.writes != 2 {
		t.Fatalf("boot with log/2: reads=%d writes=%d, want 9, 2", cs.reads, cs.writes)
	}
}

func TestPreFirstCommitCopyRefusedWithoutWrites(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := newLedger(t, store, d, "test://x")
	if _, err := l.Load(); err != nil {
		t.Fatal(err)
	}
	if err := l.choose(t.Context(), own); err != nil {
		t.Fatal(err)
	}
	if err := l.claim(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	preCopy := &dir{data: bytes.Clone(d.data)}
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	commit(t, l, 2)
	p := backupfmt.Place{History: 1, Seq: 2}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 2}, 10); err != nil {
		t.Fatal(err)
	}
	destID, err := l.destinationID()
	if err != nil {
		t.Fatal(err)
	}
	k1, err := backupfmt.CommitKey(destID, backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), k1); err != nil {
		t.Fatal(err)
	}
	before := countObjects(t, store)
	_, err = openLedger(t, store, preCopy, own, "test://x")
	if _, ok := errors.AsType[*OtherWriterError](err); !ok {
		t.Fatalf("pre-first-commit copy Boot = %T (%v), want *OtherWriterError", err, err)
	}
	if after := countObjects(t, store); after != before {
		t.Fatalf("refused pre-first-commit copy wrote %d objects", after-before)
	}
}

func TestRaceForEmptyDestination(t *testing.T) {
	t.Run("other_database", func(t *testing.T) {
		store := objstore.NewMem()
		ownA, ownB := identity(t, 1, 1, 1), identity(t, 2, 1, 2)
		hooked := &beforePutItemStore{Store: store, hook: func(backupfmt.ObjectKey) {
			mustOpen(t, store, &dir{}, ownB)
		}}
		la, err := openLedger(t, hooked, &dir{}, ownA, "test://x")
		if _, ok := errors.AsType[*ForeignDatabaseError](err); !ok || la.Ready() {
			t.Fatalf("losing server got %T (%v), ready=%t; want *ForeignDatabaseError and false", err, err, la.Ready())
		}
	})

	t.Run("same_database_other_branch", func(t *testing.T) {
		store := objstore.NewMem()
		ownA, ownB := identity(t, 1, 1, 1), identity(t, 1, 1, 2)
		hooked := &beforePutItemStore{Store: store, hook: func(backupfmt.ObjectKey) {
			mustOpen(t, store, &dir{}, ownB)
		}}
		la, err := openLedger(t, hooked, &dir{}, ownA, "test://x")
		if _, ok := errors.AsType[*OtherBranchError](err); !ok || la.Ready() {
			t.Fatalf("losing server got %T (%v), ready=%t; want *OtherBranchError and false", err, err, la.Ready())
		}
	})

	t.Run("same_database_same_identity", func(t *testing.T) {
		store := objstore.NewMem()
		own := identity(t, 1, 1, 1)
		hooked := &beforePutItemStore{Store: store, hook: func(backupfmt.ObjectKey) {
			mustOpen(t, store, &dir{}, own)
		}}
		la, err := openLedger(t, hooked, &dir{}, own, "test://x")
		if _, ok := errors.AsType[*OtherWriterError](err); !ok || la.Ready() {
			t.Fatalf("losing server got %T (%v), ready=%t; want *OtherWriterError and false", err, err, la.Ready())
		}
	})
}

func TestLedgerHistoryAfterClose(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	st := testBaseState(t, l, 10)
	if err := l.Commit(t.Context(), CommitInput{CutTime: 10, Restorable: true, NewState: opt.Some(st)}); err != nil {
		t.Fatal(err)
	}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 20, Restorable: true}); err != nil {
		t.Fatal(err)
	}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 30, Restorable: true}); err != nil {
		t.Fatal(err)
	}
	p2 := backupfmt.Place{History: 1, Seq: 2}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p2, Oldest: p2, OldestTime: 1}, 10); err != nil {
		t.Fatal(err)
	}
	h, err := l.History()
	if err != nil {
		t.Fatal(err)
	}
	if h.Index != 2 || h.Segments[0].First != 2 || h.Segments[0].End != 4 {
		t.Fatalf("History() = index %d range %d..%d, want index 2 range 2..4", h.Index, h.Segments[0].First, h.Segments[0].End)
	}
	head, err := h.Head(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var seqs []backupfmt.CommitSeq
	if err := h.Range(t.Context(), h.Segments[0].First, head, func(_ backupfmt.HistoryRef, c Commit) error {
		seqs = append(seqs, c.Commit.Place.Seq)
		return nil
	}); err != nil {
		t.Fatalf("Range: %v", err)
	}
	if !reflect.DeepEqual(seqs, []backupfmt.CommitSeq{2, 3, 4}) {
		t.Fatalf("Range seqs = %v, want [2 3 4]", seqs)
	}
}

func TestClosedPlaceItselfStaysOpen(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)
	p2 := backupfmt.Place{History: 1, Seq: 2}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p2, Oldest: p2, OldestTime: 2}, 10); err != nil {
		t.Fatal(err)
	}
	if err := l.Look(t.Context()); err != nil {
		t.Fatalf("Look at closed place itself failed: %v", err)
	}
	if p, ok := l.Proved(); !ok || p != 2 {
		t.Fatalf("Proved() = (%d,%t), want (2,true)", p, ok)
	}
	if _, err := openLedger(t, store, d, own, "test://x"); err != nil {
		t.Fatalf("restart with last commit at closed place failed: %v", err)
	}
}

func TestKnownDestinationClassifiedByLastItem(t *testing.T) {
	store, d := objstore.NewMem(), &dir{}
	own1 := identity(t, 1, 1, 1)
	own2 := identity(t, 1, 2, 2)
	own3 := identity(t, 1, 3, 3)
	l := mustOpen(t, store, d, own1)
	commit(t, l, 1)
	writeTakeover(t, store, own1, own2, 1)
	writeItem(t, store, 3, backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 88), WrittenAt: 20,
		Identity: own3, Current: backupfmt.HistoryRef{Index: 3, ID: own3.HistoryID()},
		Floor: opt.Some(backupfmt.Floor{
			Closed: backupfmt.Place{History: 3, Seq: 1}, Oldest: backupfmt.Place{History: 3, Seq: 1}, OldestTime: 1,
		}),
	})
	_, err := openLedger(t, store, d, own2, "test://x")
	sup, ok := errors.AsType[*SupersededError](err)
	if !ok || sup.Found != own3 {
		t.Fatalf("start = %T (%v), want *SupersededError with Found=%v", err, err, own3)
	}
}

func TestCloseMovingOnlyOldestIsWritten(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	for i := range backupfmt.UnixNanos(3) {
		commit(t, l, i+1)
	}
	fl1 := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 2}, OldestTime: 2}
	if err := l.Close(t.Context(), now, fl1, 10); err != nil {
		t.Fatal(err)
	}
	fl2 := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 2}, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 3}
	if err := l.Close(t.Context(), now, fl2, 10); err != nil {
		t.Fatal(err)
	}
	lastOpt, err := LastItem(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	last, ok := lastOpt.Get()
	cl, isClose := last.Item.(backupfmt.CloseItem)
	if !ok || !isClose || last.Index != 3 || cl.Floor != fl2 {
		t.Fatalf("last item = idx %d %#v, want index 3 with %+v", last.Index, last.Item, fl2)
	}
}

// mount is a mount point whose content can be replaced.
type mount struct {
	objstore.Store
	failCommit bool
}

func (m *mount) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if parsed, ok := backupfmt.ParseHistoryObject(key); ok && m.failCommit {
		if _, isCommit := parsed.(backupfmt.CommitObject); isCommit {
			return errDown
		}
	}
	return m.Store.PutExclusive(ctx, key, data)
}

var errDown = errors.New("down")

// failingSaveDir fails every save while down.
type failingSaveDir struct {
	*dir
	down bool
}

func (f *failingSaveDir) Save(data []byte) error {
	if f.down {
		return errDown
	}
	return f.dir.Save(data)
}

// twoDestinations returns two destinations of one database that share the
// history index and ID, and the record of the data directory with the second one
// active. The first one has more commits than the second one.
func twoDestinations(t *testing.T, own ids.DatabaseHistory) (long, short *objstore.Mem, d *dir) {
	t.Helper()
	long, short, d = objstore.NewMem(), objstore.NewMem(), &dir{}
	fill := func(store objstore.Store, url string, cut backupfmt.UnixNanos, more int) {
		l, err := openLedger(t, store, d, own, url)
		if err != nil {
			t.Fatal(err)
		}
		st := testBaseState(t, l, cut)
		if err := l.Commit(t.Context(), CommitInput{CutTime: cut, Restorable: true, NewState: opt.Some(st)}); err != nil {
			t.Fatal(err)
		}
		for range more {
			if err := l.Commit(t.Context(), CommitInput{CutTime: cut, Restorable: true}); err != nil {
				t.Fatal(err)
			}
		}
	}
	fill(long, "test://long", 10, 5)
	fill(short, "test://short", 100, 1)
	return long, short, d
}

// nameHead makes the record of store name its head: a session there ends with a
// commit that never arrives, so no commit there clears one that is unanswered
// at another destination.
func nameHead(t *testing.T, store objstore.Store, d *dir, own ids.DatabaseHistory, url string, cut backupfmt.UnixNanos) {
	t.Helper()
	m := &mount{Store: store}
	l, err := openLedger(t, m, d, own, url)
	if err != nil {
		t.Fatal(err)
	}
	m.failCommit = true
	if err := l.Commit(t.Context(), CommitInput{CutTime: cut, Restorable: true}); !errors.Is(err, errDown) {
		t.Fatalf("Commit = %v, want %v", err, errDown)
	}
}

func TestContentSwitchDropsDestinationState(t *testing.T) {
	own := identity(t, 1, 1, 1)

	t.Run("cached_bases", func(t *testing.T) {
		long, short, d := twoDestinations(t, own)
		m := &mount{Store: short}
		local := &failingSaveDir{dir: d, down: true}
		l := newLedger(t, m, local, "test://short")
		if err := l.Boot(t.Context(), own, now); !errors.Is(err, errDown) {
			t.Fatalf("Boot with failing save = %v, want %v", err, errDown)
		}
		m.Store, local.down = long, false
		if err := l.Boot(t.Context(), own, now); err != nil {
			t.Fatal(err)
		}
		if got := l.State().Bases[0].CutTime; got != 10 {
			t.Fatalf("State() has base cut %d, destination holds 10", got)
		}
	})

	t.Run("unanswered_commit", func(t *testing.T) {
		long, short, d := twoDestinations(t, own)
		nameHead(t, short, d, own, "test://short", 100)
		m := &mount{Store: long, failCommit: true}
		l := newLedger(t, m, d, "test://long")
		if err := l.Boot(t.Context(), own, now); !errors.Is(err, errDown) {
			t.Fatalf("Boot with failing commit = %v, want %v", err, errDown)
		}
		m.Store, m.failCommit = short, false
		if err := l.Boot(t.Context(), own, now); err != nil {
			t.Fatal(err)
		}
		if _, err := openLedger(t, short, d, own, "test://short"); err != nil {
			t.Fatalf("start on the switched destination: %v", err)
		}
	})

	t.Run("proof_probe_and_unanswered_commit", func(t *testing.T) {
		long, short, d := twoDestinations(t, own)
		nameHead(t, short, d, own, "test://short", 100)
		m := &mount{Store: long}
		l, err := openLedger(t, m, d, own, "test://long")
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := l.Proved(); !ok {
			t.Fatal("no proved commit before the switch")
		}
		m.failCommit = true
		if err := l.Commit(t.Context(), CommitInput{CutTime: 10, Restorable: true}); !errors.Is(err, errDown) {
			t.Fatalf("Commit = %v, want %v", err, errDown)
		}
		m.Store = &overwriteStore{Store: short}
		if err := l.Boot(t.Context(), own, now); !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
			t.Fatalf("Boot on overwriting store = %v, want ErrConditionalCreateUnsupported", err)
		}
		if seq, ok := l.Proved(); ok {
			t.Fatalf("Proved() = %d after the switch, want none", seq)
		}
		m.Store, m.failCommit = short, false
		if err := l.Boot(t.Context(), own, now); err != nil {
			t.Fatal(err)
		}
		if _, err := openLedger(t, short, d, own, "test://short"); err != nil {
			t.Fatalf("start on the switched destination: %v", err)
		}
	})
}

func TestSettleRefusesACommitOfAnotherNumber(t *testing.T) {
	store, own := objstore.NewMem(), identity(t, 1, 1, 1)
	l := mustOpen(t, store, &dir{}, own)
	last, ok := l.Last().Get()
	if !ok {
		t.Fatal("no boot commit")
	}
	payload, err := backupfmt.EncodeCommit(last.Commit)
	if err != nil {
		t.Fatal(err)
	}
	l.sending = opt.Some(payload)
	before := countObjects(t, store)
	if err := l.Settle(t.Context()); err == nil {
		t.Error("Settle wrote a commit under another number")
	}
	if got := countObjects(t, store); got != before {
		t.Errorf("Settle wrote %d objects", got-before)
	}
}

func TestCloseWritesNothingToASwappedDestination(t *testing.T) {
	own := identity(t, 1, 1, 1)
	long, short, d := twoDestinations(t, own)
	m := &mount{Store: long}
	l, err := openLedger(t, m, d, own, "test://long")
	if err != nil {
		t.Fatal(err)
	}
	made, ok := l.Made()
	if !ok {
		t.Fatal("no commit")
	}
	m.Store = short
	before := countObjects(t, short)
	p := backupfmt.Place{History: 1, Seq: made}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 10}, 10); !isLostErr(err) {
		t.Fatalf("Close = %T (%v), want *LostError", err, err)
	}
	if got := countObjects(t, short); got != before {
		t.Fatalf("Close wrote %d objects", got-before)
	}
	if _, err := openLedger(t, short, d, own, "test://short"); err != nil {
		t.Fatalf("start on the swapped destination: %v", err)
	}
}

// losesLog deletes the first log item at the next create of a log item, which
// then reports conflict or goes on.
type losesLog struct {
	objstore.Store
	armed    bool
	conflict bool
}

func (s *losesLog) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if !s.armed {
		return s.Store.PutExclusive(ctx, key, data)
	}
	s.armed = false
	first := backupfmt.FirstItemKey()
	if err := s.Delete(ctx, first); err != nil {
		return err
	}
	if s.conflict {
		return objstore.ErrAlreadyExists
	}
	return s.Store.PutExclusive(ctx, key, data)
}

func TestCloseReportsALossBetweenCheckAndCreate(t *testing.T) {
	for name, conflict := range map[string]bool{"created": false, "conflict": true} {
		t.Run(name, func(t *testing.T) {
			s := &losesLog{Store: objstore.NewMem(), conflict: conflict}
			l := mustOpen(t, s, &dir{}, identity(t, 1, 1, 1))
			s.armed = true
			p := backupfmt.Place{History: 1, Seq: 1}
			if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); !isLostErr(err) {
				t.Fatalf("Close = %T (%v), want *LostError", err, err)
			}
		})
	}
}

func TestRefusedRebootClearsBootedAndReady(t *testing.T) {
	s, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, s, d, own)
	commit(t, l, 10)
	if err := l.Commit(t.Context(), CommitInput{CutTime: 11, Restorable: true, NewState: opt.Some(testBaseState(t, l, 10))}); err != nil {
		t.Fatal(err)
	}
	sibling := mustOpen(t, s, &dir{data: bytes.Clone(d.data)}, own)
	if !sibling.Ready() {
		t.Fatal("sibling not ready")
	}
	if err := l.Boot(t.Context(), own, now); err == nil {
		t.Fatal("expected refusal on second Boot")
	}
	if l.Booted() || l.Ready() {
		t.Fatalf("after refused Boot: Booted=%t Ready=%t, want both false", l.Booted(), l.Ready())
	}
	before := countObjects(t, s)
	p := backupfmt.Place{History: 1, Seq: 3}
	f := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: p, OldestTime: 11}
	if err := l.Close(t.Context(), now, f, 10); err == nil {
		t.Fatal("Close succeeded after refused Boot")
	}
	if after := countObjects(t, s); after != before {
		t.Fatalf("Close after refused Boot wrote %d objects", after-before)
	}
}

func TestNoOpCloseWithMissingStartReturnsLost(t *testing.T) {
	s, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, s, d, own)
	commit(t, l, 10)
	if err := l.Commit(t.Context(), CommitInput{CutTime: 11, Restorable: true, NewState: opt.Some(testBaseState(t, l, 10))}); err != nil {
		t.Fatal(err)
	}
	f := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 11}
	if err := l.Close(t.Context(), now, f, 10); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(t.Context(), backupfmt.FirstItemKey()); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(t.Context(), now, f, 10); !isLostErr(err) {
		t.Fatalf("no-op Close with missing log/1 = %T (%v), want *LostError", err, err)
	}
	if err := l.Check(t.Context()); !isLostErr(err) {
		t.Fatalf("Check with missing log/1 = %T (%v), want *LostError", err, err)
	}
}

func TestLateCloseAfterEmptyDoesNotAffectNewDatabase(t *testing.T) {
	for _, afterNewStart := range []bool{false, true} {
		name := "before_new_log1"
		if afterNewStart {
			name = "after_new_log1"
		}
		t.Run(name, func(t *testing.T) {
			store := objstore.NewMem()
			ctx := t.Context()
			m := &beforePutItemStore{Store: store}
			own := identity(t, 1, 1, 1)
			l := mustOpen(t, m, &dir{}, own)
			commit(t, l, 10)
			st := testBaseState(t, l, 10)
			st.Bases[0].WalFrom = backupfmt.Place{History: 1, Seq: 2}
			if err := l.Commit(ctx, CommitInput{CutTime: 11, Restorable: true, NewState: opt.Some(st)}); err != nil {
				t.Fatal(err)
			}
			if err := l.Look(ctx); err != nil {
				t.Fatal(err)
			}
			other := identity(t, 2, 1, 2)
			d := &dir{}
			var next *Ledger
			emptyStore := func() {
				list, err := store.List(ctx, "")
				if err != nil {
					t.Fatal(err)
				}
				for _, o := range list {
					if err := store.Delete(ctx, o.Key); err != nil {
						t.Fatal(err)
					}
				}
			}
			m.hook = func(backupfmt.ObjectKey) {
				emptyStore()
				if afterNewStart {
					next = mustOpen(t, store, d, other)
				}
			}
			fl := backupfmt.Floor{Closed: st.Bases[0].WalFrom, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 11}
			if err := l.Close(ctx, now, fl, 10); !isLostErr(err) {
				t.Fatalf("late Close = %T (%v), want *LostError", err, err)
			}
			if !afterNewStart {
				next = mustOpen(t, store, d, other)
			}
			if err := next.Look(ctx); err != nil {
				t.Fatalf("new owner Look: %v", err)
			}
			commit(t, next, 20)
			restarted, err := openLedger(t, store, d, other, "test://x")
			if err != nil {
				t.Fatalf("new owner reboot failed: %v", err)
			}
			if err := restarted.Look(ctx); err != nil {
				t.Fatalf("restarted Look: %v", err)
			}
			h, err := ReadHistory(ctx, store)
			if err != nil {
				t.Fatalf("ReadHistory: %v", err)
			}
			if h.Item.ItemIdentity() != other || h.Index != 1 {
				t.Fatalf("ReadHistory saw index %d identity %v, want index 1 identity %v", h.Index, h.Item.ItemIdentity(), other)
			}
			if _, err := h.Head(ctx); err != nil {
				t.Fatalf("Head: %v", err)
			}
		})
	}
}

func TestOrphanCloseOnSwappedDestination(t *testing.T) {
	own := identity(t, 1, 1, 1)
	long, short, d := twoDestinations(t, own)
	m := &beforePutItemStore{Store: long}
	l, err := openLedger(t, m, d, own, "test://long")
	if err != nil {
		t.Fatal(err)
	}
	commit(t, l, 20)
	st := testBaseState(t, l, 20)
	st.Bases[0].WalFrom = backupfmt.Place{History: 1, Seq: 9}
	if err := l.Commit(t.Context(), CommitInput{CutTime: 21, Restorable: true, NewState: opt.Some(st)}); err != nil {
		t.Fatal(err)
	}
	if err := l.Look(t.Context()); err != nil {
		t.Fatal(err)
	}
	beforeShort, err := ReadHistory(t.Context(), short)
	if err != nil {
		t.Fatal(err)
	}
	m.hook = func(backupfmt.ObjectKey) { m.Store = short }
	fl := backupfmt.Floor{Closed: st.Bases[0].WalFrom, Oldest: backupfmt.Place{History: 1, Seq: 10}, OldestTime: 21}
	if err := l.Close(t.Context(), now, fl, 10); !isLostErr(err) {
		t.Fatalf("orphan Close = %T (%v), want *LostError", err, err)
	}
	afterShort, err := ReadHistory(t.Context(), short)
	if err != nil {
		t.Fatal(err)
	}
	if afterShort.Index != beforeShort.Index || afterShort.Segments[0] != beforeShort.Segments[0] {
		t.Fatalf("short history changed: got idx=%d seg=%+v, want idx=%d seg=%+v", afterShort.Index, afterShort.Segments[0], beforeShort.Index, beforeShort.Segments[0])
	}
	if _, err := openLedger(t, short, d, own, "test://short"); err != nil {
		t.Fatalf("short reboot failed: %v", err)
	}
}

func TestReplacedLog1WithMismatchedDestinationIDIsLost(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	p := backupfmt.Place{History: 1, Seq: 1}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); err != nil {
		t.Fatal(err)
	}
	repl := backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 95), WrittenAt: 1,
		Identity: own, Current: backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
	}
	payload, err := backupfmt.EncodeLogItem(repl)
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(own.DatabaseID(), payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), backupfmt.FirstItemKey(), env); err != nil {
		t.Fatal(err)
	}
	if err := l.Check(t.Context()); !isLostErr(err) {
		t.Fatalf("Check with mismatched log/1 ID = %T (%v), want *LostError", err, err)
	}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); !isLostErr(err) {
		t.Fatalf("Close with mismatched log/1 ID = %T (%v), want *LostError", err, err)
	}
	if _, err := openLedger(t, store, d, own, "test://x"); !isLostErr(err) {
		t.Fatalf("Boot with mismatched log/1 ID = %T (%v), want *LostError", err, err)
	}
}

func TestDeletePreviousGeneration(t *testing.T) {
	ctx := t.Context()
	s, own := objstore.NewMem(), identity(t, 1, 1, 1)
	l := mustOpen(t, s, &dir{}, own)
	oldDest, err := l.destinationID()
	if err != nil {
		t.Fatal(err)
	}
	hist, err := l.currentHistory()
	if err != nil {
		t.Fatal(err)
	}
	first, err := backupfmt.CommitKey(oldDest, hist, 1)
	if err != nil {
		t.Fatal(err)
	}
	commit(t, l, 10)
	st := testBaseState(t, l, 10)
	st.Bases[0].WalFrom = backupfmt.Place{History: 1, Seq: 2}
	if err := l.Commit(ctx, CommitInput{CutTime: 11, Restorable: true, NewState: opt.Some(st)}); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(ctx, now, backupfmt.Floor{Closed: st.Bases[0].WalFrom, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 11}, 10); err != nil {
		t.Fatal(err)
	}
	if err := l.Commit(ctx, CommitInput{CutTime: 12, Restorable: true}); err != nil {
		t.Fatal(err)
	}
	if err := l.Look(ctx); err != nil {
		t.Fatal(err)
	}
	objects, err := s.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range objects {
		if err := s.Delete(ctx, o.Key); err != nil {
			t.Fatal(err)
		}
	}
	newDir := &dir{}
	n, err := openLedger(t, s, newDir, own, "test://fresh")
	if err != nil {
		t.Fatal(err)
	}
	newDest, err := n.destinationID()
	if err != nil {
		t.Fatal(err)
	}
	if newDest == oldDest {
		t.Fatal("fresh destination reused old DestinationID")
	}
	commit(t, n, 20)
	newState := testBaseState(t, n, 20)
	if err := n.Commit(ctx, CommitInput{CutTime: 21, Restorable: true, NewState: opt.Some(newState)}); err != nil {
		t.Fatal(err)
	}
	if err := n.Close(ctx, now, backupfmt.Floor{Closed: newState.Bases[0].WalFrom, Oldest: backupfmt.Place{History: 1, Seq: 3}, OldestTime: 21}, 10); err != nil {
		t.Fatal(err)
	}
	before, err := ReadHistory(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	head, err := before.Head(ctx)
	if err != nil || !head.Commit.Commit.Restorable {
		t.Fatalf("no restorable head before late delete: %v", err)
	}
	if err := n.Look(ctx); err != nil {
		t.Fatal(err)
	}
	// Late delete of commit 1 from the previous generation arrives after the
	// new destination with the same database and history is already running.
	if err := s.Delete(ctx, first); err != nil {
		t.Fatal(err)
	}
	if _, err := openLedger(t, s, newDir, own, "test://fresh"); err != nil {
		t.Fatalf("old delete %q broke boot: %v", first.String(), err)
	}
	h, err := ReadHistory(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	head, err = h.Head(ctx)
	if err != nil {
		t.Fatalf("Head after old delete: %v", err)
	}
	if _, err := h.Find(ctx, backupfmt.Place{History: 1, Seq: 1}); err != nil {
		t.Fatalf("Find(1, 1) after old delete: %v", err)
	}
	if err := h.Range(ctx, h.Segments[0].First, head, func(backupfmt.HistoryRef, Commit) error { return nil }); err != nil {
		t.Fatalf("Range after old delete: %v", err)
	}
}

// failsAt answers errDown to each read of one of keys.
type failsAt struct {
	objstore.Store
	keys []backupfmt.ObjectKey
}

func (s failsAt) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if slices.Contains(s.keys, key) {
		return nil, errDown
	}
	return s.Store.Get(ctx, key)
}

func (s failsAt) GetRange(ctx context.Context, key backupfmt.ObjectKey, off, length int64) ([]byte, error) {
	if slices.Contains(s.keys, key) {
		return nil, errDown
	}
	return s.Store.GetRange(ctx, key, off, length)
}

func TestMissingKnownItemWithNewerStartAndAFailedReadIsSuperseded(t *testing.T) {
	own, newer := identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	x, d := objstore.NewMem(), &dir{}
	l := mustOpen(t, x, d, own)
	p := backupfmt.Place{History: 1, Seq: 1}
	if err := l.Close(t.Context(), now, backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); err != nil {
		t.Fatal(err)
	}
	// The other log has the newer start as log item 1, and no item 2 that can
	// be read, while this data directory knows an item 2.
	y := objstore.NewMem()
	mustOpen(t, y, &dir{}, newer)
	s := failsAt{y, []backupfmt.ObjectKey{itemKeyFor(t, y, 2)}}
	if _, err := openLedger(t, s, d, own, "test://x"); !isSupersededErr(err) {
		t.Fatalf("Boot = %T (%v), want *SupersededError", err, err)
	}
	if _, ok := New(s, NewRecordStore(d), "test://x").Superseded(own); !ok {
		t.Fatal("no superseded mark")
	}
}

// A start with the own number and another history ID is another branch, also
// when a later read fails.
func TestSameNumberStartWithAFailedReadIsNotSuperseded(t *testing.T) {
	first, own, branch := identity(t, 1, 1, 1), identity(t, 1, 2, 2), identity(t, 1, 2, 3)
	x, _ := serverAtX(t, first)
	writeTakeover(t, x, first, branch, 21)
	d := &dir{}
	s := failsAt{x, []backupfmt.ObjectKey{itemKeyFor(t, x, 3), itemKeyFor(t, x, 4)}}
	if _, err := openLedger(t, s, d, own, "test://x"); !isDownErr(err) {
		t.Fatalf("Boot = %T (%v), want errDown", err, err)
	}
	assertNoSupersededMark(t, d)
}

// CheckSuperseded must not report success when it could not read the log.
func TestCheckSupersededReportsAFailedRead(t *testing.T) {
	own := identity(t, 1, 1, 1)
	x, d := serverAtX(t, own)
	s := failsAt{x, []backupfmt.ObjectKey{backupfmt.FirstItemKey()}}
	l := New(s, NewRecordStore(d), "test://x")
	if err := l.CheckSuperseded(t.Context(), own); !isDownErr(err) {
		t.Fatalf("CheckSuperseded = %v, want errDown", err)
	}
	assertNoSupersededMark(t, d)
}
