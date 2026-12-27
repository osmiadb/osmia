package ledger

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// dir is a data directory. Copying its data slice simulates a restored copy.
type dir struct{ data []byte }

func (d *dir) Load() (opt.Val[[]byte], error) {
	if d.data == nil {
		return opt.None[[]byte](), nil
	}
	return opt.Some(d.data), nil
}

func (d *dir) Save(data []byte) error { d.data = data; return nil }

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

func openLedger(t *testing.T, store objstore.Store, d *dir, own ids.DatabaseHistory, url string) (*Ledger, error) {
	t.Helper()
	l := New(store, d, url)
	ok, err := l.Load()
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		if err := l.Begin(own, now); err != nil {
			t.Fatal(err)
		}
	}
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
	key, err := backupfmt.ItemKey(index)
	if err != nil {
		t.Fatal(err)
	}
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
	parentHist := last.Item.ItemCurrent()
	end, err := lastOf(t.Context(), store, 0, func(n uint64) (backupfmt.ObjectKey, error) {
		return backupfmt.CommitKey(parentHist, backupfmt.CommitSeq(n))
	})
	if err != nil || end == 0 {
		t.Fatalf("parent end = %d, %v", end, err)
	}
	parentCommitOpt, err := ReadCommit(t.Context(), store, parentHist, backupfmt.CommitSeq(end))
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
	if !ok || l.Made() != 4 || l.BootSeq() != 4 || last.Commit.CutTime != 7 {
		t.Fatalf("made=%d boot=%d last=%+v, want 4, 4, cut 7", l.Made(), l.BootSeq(), last)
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
	rec, err := LoadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(rec.Histories[0].SentCommitIDs); got != 4 {
		t.Fatalf("retained %d sent commit IDs, want 4", got)
	}
	// Deliver the very first delayed boot commit.
	l = mustOpen(t, &arrives{Store: store, items: delayed[:1]}, d, own)
	if l.Made() != 4 || l.BootSeq() != 4 {
		t.Fatalf("made=%d boot=%d, want 4, 4", l.Made(), l.BootSeq())
	}
	if cur, ok := l.cur(); !ok || len(cur.SentCommitIDs) != 0 {
		t.Fatalf("in-memory sent commit IDs after boot = %v, want empty", cur.SentCommitIDs)
	}
	commit(t, l, 2)
	rec, err = LoadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	// On disk, only the ID of commit 5 remains; none of the 4 delayed IDs remain.
	if got := len(rec.Histories[0].SentCommitIDs); got != 1 {
		t.Fatalf("retained %d sent commit IDs on disk after commit, want 1", got)
	}
	if cur, ok := l.cur(); !ok || len(cur.SentCommitIDs) != 0 {
		t.Fatalf("in-memory sent commit IDs after commit = %v, want empty", cur.SentCommitIDs)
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
			for seq := range uint64(3) {
				key, err := backupfmt.CommitKey(hist, backupfmt.CommitSeq(seq+1))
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
			key, err := backupfmt.CommitKey(hist, 3)
			if err != nil {
				t.Fatal(err)
			}
			cOpt, err := ReadCommit(t.Context(), store, hist, 3)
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
			payload, err := backupfmt.EncodeMarker(backupfmt.Marker{DatabaseID: dbID(t, 1), CreatedAt: 1})
			if err != nil {
				t.Fatal(err)
			}
			env, err := backupfmt.EncodeEnvelope(dbID(t, 1), payload)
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
			l := New(store, d, "test://x")
			if _, err := l.Load(); err != nil {
				t.Fatal(err)
			}
			fl := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: backupfmt.Place{History: 1, Seq: 1}, OldestTime: 1}
			if err := l.Close(t.Context(), now, fl, 10); err != nil {
				t.Fatal(err)
			}
			k, err := backupfmt.ItemKey(2)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Delete(t.Context(), k); err != nil {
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
	} {
		t.Run(name, func(t *testing.T) {
			store, d := objstore.NewMem(), &dir{}
			l := mustOpen(t, store, d, own)
			commit(t, l, 1)
			commit(t, l, 2)
			at := tc.change(t, store, d)
			before := countObjects(t, at)
			l, err := openLedger(t, at, d, tc.own, tc.url)
			if err == nil || !tc.want(err) {
				t.Fatalf("start returned %T: %v", err, err)
			}
			if l.Ready() || l.Commit(t.Context(), CommitInput{CutTime: 9}) == nil {
				t.Error("refused ledger accepted a commit")
			}
			if after := countObjects(t, at); after != before {
				t.Errorf("refused start wrote %d objects", after-before)
			}
		})
	}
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
	wid, err := backupfmt.ParseWriterID("node-1")
	if err != nil {
		t.Fatal(err)
	}
	wmKey, err := backupfmt.WatermarksKey(wid)
	if err != nil {
		t.Fatal(err)
	}
	if err := base.PutExclusive(t.Context(), wmKey, []byte("unrelated")); err != nil {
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

func (b *beforePutItemStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if _, ok := backupfmt.ItemIndex(key); ok && b.hook != nil {
		h := b.hook
		b.hook = nil
		h(key)
	}
	return b.Store.PutExclusive(ctx, key, data)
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
		mustOpen(t, store, d, own)
		a := New(store, &dir{data: d.data}, "test://x")
		b := New(store, &dir{data: d.data}, "test://x")
		if _, err := a.Load(); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Load(); err != nil {
			t.Fatal(err)
		}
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
		mustOpen(t, store, d, own)
		a := New(store, &dir{data: d.data}, "test://x")
		b := New(store, &dir{data: d.data}, "test://x")
		if _, err := a.Load(); err != nil {
			t.Fatal(err)
		}
		if _, err := b.Load(); err != nil {
			t.Fatal(err)
		}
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
		mustOpen(t, store, d, own)
		l := New(store, d, "test://x")
		if _, err := l.Load(); err != nil {
			t.Fatal(err)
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
	unbooted := New(store, d, "test://x")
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
	if err := l.Commit(t.Context(), CommitInput{CutTime: 5, Restorable: true}); err != nil {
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
	if l.Proved() != 1 {
		t.Errorf("proved = %d without Look, want 1", l.Proved())
	}
	if err := l.Look(t.Context()); err != nil || l.Proved() != 2 {
		t.Errorf("proved = %d (%v) after Look, want 2", l.Proved(), err)
	}
	commit(t, l, 2)
	twin := New(store, &dir{data: d.data}, "test://x")
	if _, err := twin.Load(); err != nil {
		t.Fatal(err)
	}
	place := backupfmt.Place{History: 1, Seq: 9}
	if err := twin.Close(t.Context(), now, backupfmt.Floor{Closed: place, Oldest: place, OldestTime: 9}, 10); err != nil {
		t.Fatal(err)
	}
	err := l.Look(t.Context())
	if _, ok := errors.AsType[*OtherWriterError](err); !ok || l.Proved() != 2 {
		t.Errorf("Look = %v, proved = %d; want *OtherWriterError and 2", err, l.Proved())
	}
}

func TestALostLogStopsTheProof(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	commit(t, l, 1)
	k, err := backupfmt.ItemKey(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), k); err != nil {
		t.Fatal(err)
	}
	err = l.Look(t.Context())
	if _, ok := errors.AsType[*LostError](err); !ok || l.Proved() != 1 {
		t.Errorf("Look = %v, proved = %d; want *LostError and 1", err, l.Proved())
	}
}

// TestTwoCopiesOfARunningMachineMakeOtherCommits verifies the per-commit
// 16-byte nonce prevents two copies with identical ProcessID from creating the
// same commit ID.
func TestTwoCopiesOfARunningMachineMakeOtherCommits(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	twin := *l
	twin.local = &dir{data: d.data}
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
	rec, err := LoadRecord(d)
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

type phantomExistsStore struct{ objstore.Store }

func (p *phantomExistsStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if obj, ok := backupfmt.ParseHistoryObject(key); ok {
		if _, isCommit := obj.(backupfmt.CommitObject); isCommit {
			return objstore.ErrAlreadyExists
		}
	}
	return p.Store.PutExclusive(ctx, key, data)
}

func TestSettleReturnsLostWhenExistingCommitIsUnreadable(t *testing.T) {
	store, d, own := objstore.NewMem(), &dir{}, identity(t, 1, 1, 1)
	l := mustOpen(t, store, d, own)
	l.store = &phantomExistsStore{Store: store}
	err := l.Commit(t.Context(), CommitInput{CutTime: 1})
	if _, ok := errors.AsType[*LostError](err); !ok {
		t.Fatalf("Commit with phantom ErrAlreadyExists = %T (%v), want *LostError", err, err)
	}
}
