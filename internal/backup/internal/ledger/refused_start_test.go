package ledger

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// copyOf returns a full copy of the place from.
func copyOf(t *testing.T, from *objstore.Mem) *objstore.Mem {
	t.Helper()
	list, err := from.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	to := objstore.NewMem()
	for _, o := range list {
		data, err := from.Get(t.Context(), o.Key)
		if err != nil {
			t.Fatal(err)
		}
		if err := to.PutExclusive(t.Context(), o.Key, data); err != nil {
			t.Fatal(err)
		}
	}
	return to
}

// serverAtX returns the place X with a log and commits 1 to 3, and the directory
// of the server that made them and stopped.
func serverAtX(t *testing.T, own ids.DatabaseHistory) (*objstore.Mem, *dir) {
	t.Helper()
	x, d := objstore.NewMem(), &dir{}
	commitWithBase(t, mustOpen(t, x, d, own), 10, 1)
	return x, d
}

// closeLog writes a Close of another writer for the history own at the end of
// the log. It closes commit 1.
func closeLog(t *testing.T, store objstore.Store, own ids.DatabaseHistory) {
	t.Helper()
	lastOpt, err := LastItem(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	last, _ := lastOpt.Get()
	p := backupfmt.Place{History: 1, Seq: 2}
	writeItem(t, store, last.Index+1, backupfmt.CloseItem{
		Version: backupfmt.LogItemVersion, ID: itemID(t, 33), WrittenAt: 10,
		Identity: own, Current: last.Item.ItemCurrent(),
		Floor: backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 9}, Retention: 10,
	})
}

// stopsAt is a store that ends the process when it reads the object at key.
type stopsAt struct {
	objstore.Store
	key backupfmt.ObjectKey
}

func (s stopsAt) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if key == s.key {
		return nil, errDown
	}
	return s.Store.Get(ctx, key)
}

func isSupersededErr(err error) bool  { _, ok := errors.AsType[*SupersededError](err); return ok }
func isOtherWriterErr(err error) bool { _, ok := errors.AsType[*OtherWriterError](err); return ok }
func isDownErr(err error) bool        { return errors.Is(err, errDown) }
func isUnsupportedErr(err error) bool {
	return errors.Is(err, objstore.ErrConditionalCreateUnsupported)
}
func sameRecord(d *dir, b []byte) bool { return bytes.Equal(d.data, b) }

func assertOnlySupersededAdded(t *testing.T, d *dir, before []byte, own ids.DatabaseHistory, by ids.HistoryNumber) {
	t.Helper()
	wantRec, err := loadRecord(&dir{data: before})
	if err != nil {
		t.Fatal(err)
	}
	wantRec.Superseded = opt.Some(backupfmt.SupersededMark{Identity: own, ByHistory: by})
	want, err := encodeRecord(wantRec)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(d.data, want) {
		gotRec, gerr := loadRecord(d)
		t.Errorf("record mismatch after superseded refusal (err=%v): got %+v, want %+v", gerr, gotRec, wantRec)
	}
}

func assertNoSupersededMark(t *testing.T, d *dir) {
	t.Helper()
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Superseded.IsSome() {
		t.Errorf("superseded mark still present: %+v", rec.Superseded)
	}
}

// TestARefusedStartKeepsTheRecord: the place Y is a full copy of X, and somebody
// goes on at Y. The server of X is started once with the URL of Y. The start is
// refused, or the process ends in the middle of it, and the record is the same
// as before. So the server goes on at X.
func TestARefusedStartKeepsTheRecord(t *testing.T) {
	own, newer := identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	for name, tc := range map[string]struct {
		// goesOn is what happens at Y. It returns the store of the start there.
		goesOn func(t *testing.T, y *objstore.Mem, d *dir) objstore.Store
		want   func(error) bool
	}{
		"a newer history": {func(t *testing.T, y *objstore.Mem, _ *dir) objstore.Store {
			writeTakeover(t, y, own, newer, 11)
			return y
		}, isSupersededErr},
		"a Close and a newer history": {func(t *testing.T, y *objstore.Mem, _ *dir) objstore.Store {
			closeLog(t, y, own)
			writeTakeover(t, y, own, newer, 11)
			return y
		}, isSupersededErr},
		"the process ends between the Close and the newer history": {func(t *testing.T, y *objstore.Mem, _ *dir) objstore.Store {
			closeLog(t, y, own)
			writeTakeover(t, y, own, newer, 11)
			return stopsAt{y, itemKeyFor(t, y, 3)}
		}, isDownErr},
		"a Close and a commit": {func(t *testing.T, y *objstore.Mem, d *dir) objstore.Store {
			mustOpen(t, y, &dir{data: bytes.Clone(d.data)}, own)
			closeLog(t, y, own)
			return y
		}, isOtherWriterErr},
		"a Close, and the place ignores the condition of a create": {func(t *testing.T, y *objstore.Mem, _ *dir) objstore.Store {
			closeLog(t, y, own)
			return &overwriteStore{Store: y}
		}, isUnsupportedErr},
	} {
		t.Run(name, func(t *testing.T) {
			x, d := serverAtX(t, own)
			y := copyOf(t, x)
			at := tc.goesOn(t, y, d)
			before := bytes.Clone(d.data)
			l, err := openLedger(t, at, d, own, "test://y")
			if !tc.want(err) || l.Booted() {
				t.Fatalf("the start at Y = %T (%v), booted=%t; want it refused", err, err, l.Booted())
			}
			if sup, ok := errors.AsType[*SupersededError](err); ok {
				assertOnlySupersededAdded(t, d, before, own, sup.Found.Number())
			} else if !sameRecord(d, before) {
				t.Error("the refused start changed the record")
			}
			l, err = openLedger(t, x, d, own, "test://x")
			if err != nil {
				t.Fatalf("the start at X = %T: %v", err, err)
			}
			assertNoSupersededMark(t, d)
			commit(t, l, 20)
			checkGoesOn(t, x, l, d, own)
		})
	}
}

// TestARefusedStartForgetsTheLateCommitThatItFound: a commit of the server had
// no answer. It arrived at Y, and another writer made the next one there. The
// start at Y finds the late commit, and is refused. At X the number is free.
func TestARefusedStartForgetsTheLateCommitThatItFound(t *testing.T) {
	for _, sameProcess := range []bool{false, true} {
		t.Run("same_process="+strconv.FormatBool(sameProcess), func(t *testing.T) {
			own := identity(t, 1, 1, 1)
			x, d := serverAtX(t, own)
			h := &held{Store: x, armed: true}
			if _, err := openLedger(t, h, d, own, "test://x"); err == nil {
				t.Fatal("the boot commit got an answer")
			}
			y := copyOf(t, x)
			if err := y.PutExclusive(t.Context(), h.key, h.data); err != nil {
				t.Fatal(err)
			}
			mustOpen(t, y, &dir{data: bytes.Clone(d.data)}, own)

			before := bytes.Clone(d.data)
			m := &mount{Store: y}
			l, err := openLedger(t, m, d, own, "test://x")
			if made, _ := l.Made(); !isOtherWriterErr(err) || made != 4 {
				t.Fatalf("the start at Y = %T (%v) after commit %d, want *OtherWriterError after commit 4", err, err, made)
			}
			if !sameRecord(d, before) {
				t.Error("the refused start changed the record")
			}
			m.Store = x
			if sameProcess {
				err = l.Boot(t.Context(), own, now)
			} else {
				l, err = openLedger(t, m, d, own, "test://x")
			}
			if err != nil {
				t.Fatalf("the start at X = %T: %v", err, err)
			}
			commit(t, l, 20)
			checkGoesOn(t, x, l, d, own)
		})
	}
}

// TestABootAfterARefusedOneBeginsAgain: the mount point of a server shows a copy
// for a while, where another writer closed and a newer history began. Boot is
// refused. Then the mount point shows the own place again, and the next Boot of
// the same process goes on there.
func TestABootAfterARefusedOneBeginsAgain(t *testing.T) {
	own := identity(t, 1, 1, 1)
	x, d := serverAtX(t, own)
	y := copyOf(t, x)
	closeLog(t, y, own)
	writeTakeover(t, y, own, identity(t, 1, 2, 2), 11)

	before := bytes.Clone(d.data)
	m := &mount{Store: y}
	l, err := openLedger(t, m, d, own, "test://x")
	if !isSupersededErr(err) {
		t.Fatalf("the start at the copy = %T (%v), want *SupersededError", err, err)
	}
	assertOnlySupersededAdded(t, d, before, own, 2)
	m.Store = x
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatalf("the next Boot = %T: %v", err, err)
	}
	assertNoSupersededMark(t, d)
	commit(t, l, 20)
	checkGoesOn(t, x, l, d, own)
}

// TestALookAfterARefusedStartKeepsTheRecord: a server that was refused at the
// copy Y goes on to look at the log there. It reads a Close, and then a newer
// history. The record stays as it was, so the server can start at X.
func TestALookAfterARefusedStartKeepsTheRecord(t *testing.T) {
	own := identity(t, 1, 1, 1)
	x, d := serverAtX(t, own)
	y := copyOf(t, x)
	mustOpen(t, y, &dir{data: bytes.Clone(d.data)}, own)

	before := bytes.Clone(d.data)
	l, err := openLedger(t, y, d, own, "test://y")
	if !isOtherWriterErr(err) {
		t.Fatalf("the start at Y = %T (%v), want *OtherWriterError", err, err)
	}
	closeLog(t, y, own)
	if err := l.Look(t.Context()); err != nil {
		t.Fatalf("Look = %T (%v), want nil", err, err)
	}
	if known, _ := l.Item(); known.Index != 2 {
		t.Fatalf("Look knows log item %d, want 2", known.Index)
	}
	writeTakeover(t, y, own, identity(t, 1, 2, 2), 11)
	if err := l.Look(t.Context()); !isSupersededErr(err) {
		t.Fatalf("Look = %T (%v), want *SupersededError", err, err)
	}
	assertOnlySupersededAdded(t, d, before, own, 2)
	l, err = openLedger(t, x, d, own, "test://x")
	if err != nil {
		t.Fatalf("the start at X = %T: %v", err, err)
	}
	assertNoSupersededMark(t, d)
	commit(t, l, 20)
	checkGoesOn(t, x, l, d, own)
}

// TestABootAgainKnowsTheCommitsOfThisProcess: the record on the disk holds the
// newest commit only as a sent ID, and the process knows that it was made. A
// Boot of this process reports the commit as lost, each time.
func TestABootAgainKnowsTheCommitsOfThisProcess(t *testing.T) {
	store, own := objstore.NewMem(), identity(t, 1, 1, 1)
	l := mustOpen(t, store, &dir{}, own)
	commit(t, l, 1)
	hist, err := l.currentHistory()
	if err != nil {
		t.Fatal(err)
	}
	key, err := backupfmt.CommitKey(storeDestID(t, store), hist, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := l.Boot(t.Context(), own, now); !isLostErr(err) {
			t.Fatalf("Boot = %T (%v), want *LostError", err, err)
		}
	}
}

// TestAnAcceptedStartAtACopyMovesTheRecord: only a Close came at the copy Y, so
// the start there is accepted. The record then has the URL and the Close of Y,
// and X, which does not have the Close, is refused.
func TestAnAcceptedStartAtACopyMovesTheRecord(t *testing.T) {
	own := identity(t, 1, 1, 1)
	x, d := serverAtX(t, own)
	y := copyOf(t, x)
	closeLog(t, y, own)
	l, err := openLedger(t, y, d, own, "test://y")
	if err != nil {
		t.Fatalf("the start at Y = %T: %v", err, err)
	}
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	kl, ok := rec.Histories[0].State.(backupfmt.KnownLog)
	if len(rec.Histories) != 1 || rec.Histories[0].URL != "test://y" || !ok || kl.LastItem.Index != 2 {
		t.Fatalf("the record has %d entries, the first one with the URL %s and state %#v; want 1, test://y, log item 2", len(rec.Histories), rec.Histories[0].URL, rec.Histories[0].State)
	}
	commit(t, l, 20)
	before := bytes.Clone(d.data)
	if _, err := openLedger(t, x, d, own, "test://x"); !isOtherWriterErr(err) {
		t.Fatalf("the start at X = %T (%v), want *OtherWriterError", err, err)
	}
	if !sameRecord(d, before) {
		t.Error("the refused start at X changed the record")
	}
	l, err = openLedger(t, y, d, own, "test://y")
	if err != nil {
		t.Fatalf("the next start at Y = %T: %v", err, err)
	}
	checkGoesOn(t, y, l, d, own)
}

// fullRecord returns a directory whose record has the most destinations that it
// can hold.
func fullRecord(t *testing.T, own ids.DatabaseHistory) *dir {
	t.Helper()
	d := &dir{}
	for i := range maxHistories {
		if _, err := openLedger(t, objstore.NewMem(), d, own, "test://other-"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	return d
}

// TestAFailedCheckKeepsTheRecord: the check whether a new destination refuses to
// create an object that exists does not pass. The record stays as it is, so it
// loses no other destination.
func TestAFailedCheckKeepsTheRecord(t *testing.T) {
	own := identity(t, 1, 1, 1)
	for name, broken := range map[string]func(*objstore.Mem) objstore.Store{
		"no answer": func(m *objstore.Mem) objstore.Store {
			return &wire{Store: m, fate: func(backupfmt.ObjectKey) fate { return late }}
		},
		"the condition is ignored": func(m *objstore.Mem) objstore.Store { return &overwriteStore{Store: m} },
	} {
		for from, d := range map[string]*dir{"empty": {}, "full": fullRecord(t, own)} {
			t.Run(name+"/"+from+" record", func(t *testing.T) {
				store, before := objstore.NewMem(), bytes.Clone(d.data)
				at := broken(store)
				for range 3 {
					l := newLedger(t, at, d, "test://x")
					for range 2 {
						if err := l.Boot(t.Context(), own, now); err == nil {
							t.Fatal("Boot succeeded")
						}
					}
				}
				if !sameRecord(d, before) {
					t.Error("starts whose check failed changed the record")
				}
			})
		}
	}
}

// TestTheEntryOfANewDestinationHasItsFirstID: nothing is saved before the check
// passed. The first record that has the new destination has the ID of its first
// create.
func TestTheEntryOfANewDestinationHasItsFirstID(t *testing.T) {
	d, own := &dir{}, identity(t, 1, 1, 1)
	checks, starts := 0, 0
	w := &wire{Store: objstore.NewMem(), fate: func(key backupfmt.ObjectKey) fate {
		switch key {
		case backupfmt.CreateCheckKey():
			checks++
			if d.data != nil {
				t.Error("the record was saved before the check passed")
			}
		case backupfmt.FirstItemKey():
			starts++
			if n := len(openStartOf(t, d).SentItemIDs); n != 1 {
				t.Errorf("the entry has %d IDs at the first create, want 1", n)
			}
		}
		return onTime
	}}
	if err := newLedger(t, w, d, "test://x").Boot(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	if checks != 2 || starts != 1 {
		t.Fatalf("%d creates of the check and %d of log item 1, want 2 and 1", checks, starts)
	}
}

type closeInterceptStore struct {
	objstore.Store
	target  backupfmt.ObjectKey
	before  func()
	after   func()
	applied bool
}

func (s *closeInterceptStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if !s.applied && key == s.target {
		s.applied = true
		if s.before != nil {
			s.before()
		}
		err := s.Store.PutExclusive(ctx, key, data)
		if s.after != nil {
			s.after()
		}
		return err
	}
	return s.Store.PutExclusive(ctx, key, data)
}

func TestClosePersistsSupersededMark(t *testing.T) {
	own, newer := identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	for name, beforeCreate := range map[string]bool{
		"after own create succeeds": false,
		"after refused create":      true,
	} {
		t.Run(name, func(t *testing.T) {
			store, d := serverAtX(t, own)
			intercept := &closeInterceptStore{Store: store}
			l, err := openLedger(t, intercept, d, own, "test://x")
			if err != nil {
				t.Fatal(err)
			}
			intercept.target = itemKeyFor(t, store, 2)
			if beforeCreate {
				intercept.before = func() { writeTakeover(t, store, own, newer, 21) }
			} else {
				intercept.after = func() { writeTakeover(t, store, own, newer, 21) }
			}
			beforeRec, err := l.records.Get()
			if err != nil {
				t.Fatal(err)
			}
			before, err := encodeRecord(beforeRec)
			if err != nil {
				t.Fatal(err)
			}
			p := backupfmt.Place{History: 1, Seq: 1}
			floor := backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}
			err = l.Close(t.Context(), now, floor, 10)
			if sup, ok := errors.AsType[*SupersededError](err); !ok || sup.Found != newer {
				t.Fatalf("Close = %T (%v), want *SupersededError(%v)", err, err, newer)
			}
			assertOnlySupersededAdded(t, d, before, own, newer.Number())
		})
	}
}

type failReadOnceStore struct {
	objstore.Store
	armed bool
	fired bool
}

func (s *failReadOnceStore) Get(ctx context.Context, key backupfmt.ObjectKey) ([]byte, error) {
	if s.armed && !s.fired {
		s.fired = true
		return nil, errDown
	}
	return s.Store.Get(ctx, key)
}

func (s *failReadOnceStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	err := s.Store.PutExclusive(ctx, key, data)
	if err == nil && isCommitObjectKey(key) {
		s.armed = true
	}
	return err
}

func isCommitObjectKey(key backupfmt.ObjectKey) bool {
	parsed, ok := backupfmt.ParseHistoryObject(key)
	if !ok {
		return false
	}
	_, isCommit := parsed.(backupfmt.CommitObject)
	return isCommit
}

func TestBootClearsSupersededMarkWhenRetryingAfterOwnBootCommit(t *testing.T) {
	own, newer := identity(t, 1, 1, 1), identity(t, 1, 2, 2)
	x, d := serverAtX(t, own)
	y := copyOf(t, x)
	writeTakeover(t, y, own, newer, 11)
	if _, err := openLedger(t, y, d, own, "test://y"); !isSupersededErr(err) {
		t.Fatalf("expected superseded refusal at copy")
	}

	z := objstore.NewMem()
	faulty := &failReadOnceStore{Store: z}
	l := newLedger(t, faulty, d, "test://z")
	if err := l.Boot(t.Context(), own, now); !errors.Is(err, errDown) {
		t.Fatalf("first Boot at Z = %T (%v), want errDown from look after boot commit", err, err)
	}
	if !faulty.fired {
		t.Fatal("look after boot commit did not fail")
	}
	rec, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Superseded.IsSome() {
		t.Fatal("superseded mark cleared before Boot succeeded")
	}
	bootID, hasBoot := l.boot.Get()
	if last, ok := l.last.Get(); !ok || !hasBoot || last.Commit.BootID != bootID {
		t.Fatalf("expected Boot to retain own boot commit for retry: last=%+v boot=%+v", last, l.boot)
	}
	// Retry on the same Ledger hits the last.Commit.BootID == bootID branch.
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatalf("retry Boot at Z = %v, want nil", err)
	}
	assertNoSupersededMark(t, d)
}
