package ledger

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

type countingDir struct {
	mu        sync.Mutex
	data      []byte
	loads     int
	saves     int
	removes   int
	loadErr   error
	saveErr   error
	removeErr error
}

func (d *countingDir) Path() string { return "/data/backup-state" }

func (d *countingDir) Load() (opt.Val[[]byte], error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.loads++
	if d.loadErr != nil {
		return opt.None[[]byte](), d.loadErr
	}
	if d.data == nil {
		return opt.None[[]byte](), nil
	}
	return opt.Some(bytes.Clone(d.data)), nil
}

func (d *countingDir) Save(data []byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.saveErr != nil {
		return d.saveErr
	}
	d.saves++
	d.data = bytes.Clone(data)
	return nil
}

func (d *countingDir) Remove() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.removeErr != nil {
		return d.removeErr
	}
	d.removes++
	d.data = nil
	return nil
}

func (d *countingDir) snapshot() (data []byte, loads, saves int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return bytes.Clone(d.data), d.loads, d.saves
}

func (d *countingDir) resetSaves() {
	d.mu.Lock()
	d.saves = 0
	d.mu.Unlock()
}

func (d *countingDir) setSaveErr(err error) {
	d.mu.Lock()
	d.saveErr = err
	d.mu.Unlock()
}

func testSource(t *testing.T, db, hist, commit byte) backupfmt.BackupSource {
	t.Helper()
	var cid backupfmt.CommitID
	raw := make([]byte, backupfmt.CommitIDSize)
	raw[0] = commit
	cid, err := backupfmt.CommitIDFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	ref := backupfmt.HistoryRef{Index: 1, ID: historyID(t, hist)}
	return backupfmt.BackupSource{
		DestinationID: backupfmt.DestinationIDOf(itemID(t, db)),
		DatabaseID:    dbID(t, db),
		Current:       ref,
		Cut: backupfmt.Cut{
			History:  ref,
			Seq:      1,
			CommitID: cid,
			ToTime:   42,
		},
	}
}

func testCommitID(t *testing.T, b byte) backupfmt.CommitID {
	t.Helper()
	raw := make([]byte, backupfmt.CommitIDSize)
	raw[0] = b
	id, err := backupfmt.CommitIDFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testSeedRecord(t *testing.T) backupfmt.BackupRecord {
	t.Helper()
	own := identity(t, 1, 1, 1)
	firstID := itemID(t, 1)
	first := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        firstID,
		WrittenAt: 10,
		Identity:  own,
		Current:   backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
	}
	return backupfmt.BackupRecord{
		Version:  backupfmt.BackupRecordVersion,
		Takeover: backupfmt.TakeoverNone{},
		Histories: []backupfmt.LocalHistory{
			{
				URL: "test://a",
				State: backupfmt.KnownLog{
					DestinationID: backupfmt.DestinationIDOf(firstID),
					LastItem:      backupfmt.KnownItem{Index: 1, Item: first},
					LastCommit:    opt.Some(backupfmt.CommitRef{Seq: 1, ID: testCommitID(t, 1)}),
					SentCommitIDs: []backupfmt.CommitID{testCommitID(t, 2)},
				},
			},
			{
				URL: "test://b",
				State: backupfmt.OpenStart{
					Identity:    own,
					SentItemIDs: []backupfmt.ItemID{itemID(t, 3)},
				},
			},
		},
	}
}

func TestRecordStoreWithoutStore(t *testing.T) {
	loadErr := errors.New("temporary read failure")
	d := &countingDir{loadErr: loadErr}
	rs := NewRecordStore(d)

	if _, err := rs.Get(); !errors.Is(err, loadErr) {
		t.Fatalf("first Get err = %v, want %v", err, loadErr)
	}
	d.mu.Lock()
	d.loadErr = nil
	d.mu.Unlock()

	rec, err := rs.Get()
	if err != nil {
		t.Fatalf("Get after clearing loadErr: %v", err)
	}
	if rec.Version != backupfmt.BackupRecordVersion || len(rec.Histories) != 0 || rec.Source.IsSome() {
		t.Fatalf("empty record = %+v, want version %d with no histories or source", rec, backupfmt.BackupRecordVersion)
	}

	src := testSource(t, 7, 1, 9)
	if err := rs.Update(func(r *backupfmt.BackupRecord) error {
		r.Source = opt.Some(src)
		return nil
	}); err != nil {
		t.Fatalf("Update source: %v", err)
	}
	if _, loads, saves := d.snapshot(); loads != 2 || saves != 1 {
		t.Fatalf("loads=%d saves=%d, want 2 loads (1 failed + 1 succeeded) and 1 save", loads, saves)
	}
	if _, err := rs.Get(); err != nil {
		t.Fatalf("second Get: %v", err)
	}
	if _, loads, _ := d.snapshot(); loads != 2 {
		t.Fatalf("loads after cached Get = %d, want 2", loads)
	}

	reloaded, err := NewRecordStore(d).Get()
	if err != nil {
		t.Fatalf("reloaded Get: %v", err)
	}
	if got, ok := reloaded.Source.Get(); !ok || got != src {
		t.Fatalf("reloaded source = (%+v, %t), want (%+v, true)", got, ok, src)
	}
}

type blockingCommitStore struct {
	objstore.Store
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func (s *blockingCommitStore) PutExclusive(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	s.mu.Lock()
	block := false
	if s.armed {
		if obj, ok := backupfmt.ParseHistoryObject(key); ok {
			if _, isCommit := obj.(backupfmt.CommitObject); isCommit {
				s.armed = false
				block = true
			}
		}
	}
	s.mu.Unlock()
	if block {
		close(s.entered)
		<-s.release
	}
	return s.Store.PutExclusive(ctx, key, data)
}

func TestRecordStoreConcurrentSourceDuringLedgerCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, d, own := objstore.NewMem(), &countingDir{}, identity(t, 1, 1, 1)
		rs := NewRecordStore(d)
		bs := &blockingCommitStore{
			Store:   store,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		l := New(sentStarts{bs, t, d}, rs, "test://x")
		if err := l.Boot(t.Context(), own, now); err != nil {
			t.Fatal(err)
		}

		bs.mu.Lock()
		bs.armed = true
		bs.mu.Unlock()

		commitErr := make(chan error, 1)
		go func() {
			commitErr <- l.Commit(t.Context(), CommitInput{CutTime: 2})
		}()

		<-bs.entered
		src := testSource(t, 1, 1, 5)
		if err := rs.Update(func(r *backupfmt.BackupRecord) error {
			r.Source = opt.Some(src)
			return nil
		}); err != nil {
			t.Fatalf("concurrent Source Update while Commit waited on destination: %v", err)
		}

		// Simulate a kill before PutExclusive returns: both Source and the sent
		// commit ID must already be durable in the file.
		raw, _, _ := d.snapshot()
		reloaded, err := NewRecordStore(&countingDir{data: raw}).Get()
		if err != nil {
			t.Fatalf("reload after concurrent update: %v", err)
		}
		if got, ok := reloaded.Source.Get(); !ok || got != src {
			t.Fatalf("reloaded source = (%+v, %t), want (%+v, true)", got, ok, src)
		}
		if len(reloaded.Histories) != 1 {
			t.Fatalf("reloaded histories len = %d, want 1", len(reloaded.Histories))
		}
		kl, ok := reloaded.Histories[0].State.(backupfmt.KnownLog)
		if !ok || len(kl.SentCommitIDs) != 1 {
			t.Fatalf("reloaded active state = %#v, want KnownLog with 1 sent commit ID", reloaded.Histories[0].State)
		}

		close(bs.release)
		if err := <-commitErr; err != nil {
			t.Fatalf("blocked Commit: %v", err)
		}

		// A subsequent commit saved by Ledger must not overwrite Source.
		if err := l.Commit(t.Context(), CommitInput{CutTime: 3}); err != nil {
			t.Fatalf("next Commit: %v", err)
		}
		raw, _, _ = d.snapshot()
		afterNext, err := NewRecordStore(&countingDir{data: raw}).Get()
		if err != nil {
			t.Fatalf("reload after next commit: %v", err)
		}
		if got, ok := afterNext.Source.Get(); !ok || got != src {
			t.Fatalf("source after next commit = (%+v, %t), want (%+v, true)", got, ok, src)
		}
		kl2, ok := afterNext.Histories[0].State.(backupfmt.KnownLog)
		if !ok || !kl2.LastCommit.IsSome() || len(kl2.SentCommitIDs) != 1 {
			t.Fatalf("active state after next commit = %#v, want KnownLog with LastCommit and 1 sent commit ID", afterNext.Histories[0].State)
		}
		if lc, _ := kl2.LastCommit.Get(); lc.Seq != 2 {
			t.Fatalf("LastCommit seq after next commit = %d, want 2", lc.Seq)
		}
	})
}

func TestRecordStoreConcurrentUpdatesForcedOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seed := testSeedRecord(t)
		raw, err := encodeRecord(seed)
		if err != nil {
			t.Fatal(err)
		}
		d := &countingDir{data: raw}
		rs := NewRecordStore(d)
		src := testSource(t, 1, 1, 8)

		enteredFirst := make(chan struct{})
		releaseFirst := make(chan struct{})
		errFirst := make(chan error, 1)
		errSecond := make(chan error, 1)

		go func() {
			errFirst <- rs.Update(func(r *backupfmt.BackupRecord) error {
				close(enteredFirst)
				<-releaseFirst
				r.Source = opt.Some(src)
				return nil
			})
		}()

		<-enteredFirst
		go func() {
			errSecond <- rs.Update(func(r *backupfmt.BackupRecord) error {
				r.Histories[0].URL = "test://a-updated"
				return nil
			})
		}()

		// Wait until the second Update is durably blocked on rs.mu.
		synctest.Wait()
		close(releaseFirst)

		if err := <-errFirst; err != nil {
			t.Fatalf("first Update: %v", err)
		}
		if err := <-errSecond; err != nil {
			t.Fatalf("second Update: %v", err)
		}

		finalRaw, loads, saves := d.snapshot()
		if loads != 1 || saves != 2 {
			t.Fatalf("loads=%d saves=%d, want 1 load and 2 saves", loads, saves)
		}
		reloaded, err := NewRecordStore(&countingDir{data: finalRaw}).Get()
		if err != nil {
			t.Fatalf("reload: %v", err)
		}
		if got, ok := reloaded.Source.Get(); !ok || got != src {
			t.Fatalf("reloaded source = (%+v, %t), want (%+v, true)", got, ok, src)
		}
		if reloaded.Histories[0].URL != "test://a-updated" {
			t.Fatalf("reloaded URL = %q, want %q", reloaded.Histories[0].URL, "test://a-updated")
		}
	})
}

func TestRecordStoreDeepCopyAndFailedUpdates(t *testing.T) {
	seed := testSeedRecord(t)
	mutateAll := func(t *testing.T, r *backupfmt.BackupRecord) {
		t.Helper()
		r.Source = opt.Some(testSource(t, 1, 1, 9))
		r.Histories[0].URL = "test://mutated"
		kl := r.Histories[0].State.(backupfmt.KnownLog)
		kl.SentCommitIDs[0] = testCommitID(t, 99)
		kl.SentCommitIDs = append(kl.SentCommitIDs, testCommitID(t, 100))
		r.Histories[0].State = kl
		os := r.Histories[1].State.(backupfmt.OpenStart)
		os.SentItemIDs[0] = itemID(t, 99)
		os.SentItemIDs = append(os.SentItemIDs, itemID(t, 100))
		r.Histories[1].State = os
		r.Histories = r.Histories[:1]
	}

	t.Run("callback_error_leaves_record_unchanged", func(t *testing.T) {
		raw, err := encodeRecord(seed)
		if err != nil {
			t.Fatal(err)
		}
		d := &countingDir{data: raw}
		rs := NewRecordStore(d)
		wantErr := errors.New("callback failed")
		if err := rs.Update(func(r *backupfmt.BackupRecord) error {
			mutateAll(t, r)
			return wantErr
		}); !errors.Is(err, wantErr) {
			t.Fatalf("Update err = %v, want %v", err, wantErr)
		}
		if _, _, saves := d.snapshot(); saves != 0 {
			t.Fatalf("saves = %d, want 0", saves)
		}
		got, err := rs.Get()
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, seed) {
			t.Fatalf("record after failed callback = %#v, want %#v", got, seed)
		}
	})

	t.Run("save_error_leaves_record_unchanged", func(t *testing.T) {
		raw, err := encodeRecord(seed)
		if err != nil {
			t.Fatal(err)
		}
		d := &countingDir{data: raw}
		rs := NewRecordStore(d)
		writeErr := errors.New("disk full")
		d.setSaveErr(writeErr)
		if err := rs.Update(func(r *backupfmt.BackupRecord) error {
			mutateAll(t, r)
			return nil
		}); !errors.Is(err, writeErr) {
			t.Fatalf("Update err = %v, want %v", err, writeErr)
		}
		got, err := rs.Get()
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, seed) {
			t.Fatalf("record after failed save = %#v, want %#v", got, seed)
		}
	})

	t.Run("encode_error_leaves_record_unchanged", func(t *testing.T) {
		raw, err := encodeRecord(seed)
		if err != nil {
			t.Fatal(err)
		}
		d := &countingDir{data: raw}
		rs := NewRecordStore(d)
		if err := rs.Update(func(r *backupfmt.BackupRecord) error {
			mutateAll(t, r)
			r.Version = 99
			return nil
		}); err == nil {
			t.Fatal("Update accepted invalid version")
		}
		if _, _, saves := d.snapshot(); saves != 0 {
			t.Fatalf("saves = %d, want 0", saves)
		}
		got, err := rs.Get()
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, seed) {
			t.Fatalf("record after encode error = %#v, want %#v", got, seed)
		}
	})

	t.Run("no_aliasing_on_get_or_update", func(t *testing.T) {
		raw, err := encodeRecord(seed)
		if err != nil {
			t.Fatal(err)
		}
		rs := NewRecordStore(&countingDir{data: raw})
		got, err := rs.Get()
		if err != nil {
			t.Fatal(err)
		}
		mutateAll(t, &got)
		again, err := rs.Get()
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(again, seed) {
			t.Fatalf("record mutated via Get copy = %#v, want %#v", again, seed)
		}

		extCommitIDs := []backupfmt.CommitID{testCommitID(t, 11)}
		extItemIDs := []backupfmt.ItemID{itemID(t, 12)}
		if err := rs.Update(func(r *backupfmt.BackupRecord) error {
			kl := r.Histories[0].State.(backupfmt.KnownLog)
			kl.SentCommitIDs = extCommitIDs
			r.Histories[0].State = kl
			os := r.Histories[1].State.(backupfmt.OpenStart)
			os.SentItemIDs = extItemIDs
			r.Histories[1].State = os
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		extCommitIDs[0] = testCommitID(t, 77)
		extItemIDs[0] = itemID(t, 77)
		after, err := rs.Get()
		if err != nil {
			t.Fatal(err)
		}
		kl := after.Histories[0].State.(backupfmt.KnownLog)
		os := after.Histories[1].State.(backupfmt.OpenStart)
		if kl.SentCommitIDs[0] != testCommitID(t, 11) || os.SentItemIDs[0] != itemID(t, 12) {
			t.Fatalf("owner aliased caller slice: commit=%s item=%s", kl.SentCommitIDs[0], os.SentItemIDs[0])
		}
	})
}

func TestCommitWithLookWritesRecordOnce(t *testing.T) {
	store, d, own := objstore.NewMem(), &countingDir{}, identity(t, 1, 1, 1)
	rs := NewRecordStore(d)
	l := New(sentStarts{store, t, d}, rs, "test://x")
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	d.resetSaves()

	commit(t, l, 2)
	if err := l.Look(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, _, saves := d.snapshot(); saves != 1 {
		t.Fatalf("commit + Look wrote backup-state %d times, want 1", saves)
	}

	onDisk, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	diskKL := onDisk.Histories[0].State.(backupfmt.KnownLog)
	if lc, ok := diskKL.LastCommit.Get(); !ok || lc.Seq != 1 || len(diskKL.SentCommitIDs) != 1 {
		t.Fatalf("on-disk state after commit+Look = %#v, want LastCommit seq 1 and 1 sent commit ID", diskKL)
	}

	inMem, err := rs.Get()
	if err != nil {
		t.Fatal(err)
	}
	memKL := inMem.Histories[0].State.(backupfmt.KnownLog)
	if lc, ok := memKL.LastCommit.Get(); !ok || lc.Seq != 2 || len(memKL.SentCommitIDs) != 0 {
		t.Fatalf("in-memory state after commit+Look = %#v, want LastCommit seq 2 and 0 sent commit IDs", memKL)
	}

	commit(t, l, 3)
	if err := l.Look(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, _, saves := d.snapshot(); saves != 2 {
		t.Fatalf("two commits + Looks wrote backup-state %d times, want 2", saves)
	}
	onDisk2, err := loadRecord(d)
	if err != nil {
		t.Fatal(err)
	}
	diskKL2 := onDisk2.Histories[0].State.(backupfmt.KnownLog)
	if lc, ok := diskKL2.LastCommit.Get(); !ok || lc.Seq != 2 || len(diskKL2.SentCommitIDs) != 1 {
		t.Fatalf("on-disk state after second commit+Look = %#v, want LastCommit seq 2 and 1 sent commit ID", diskKL2)
	}
}

func TestRefusedBootAfterLateCommitLeavesRecordStoreUntouched(t *testing.T) {
	store, d, own := objstore.NewMem(), &countingDir{}, identity(t, 1, 1, 1)
	l0 := New(sentStarts{store, t, d}, NewRecordStore(d), "test://x")
	if err := l0.Boot(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	h := &held{Store: store, armed: true}
	l1 := New(sentStarts{h, t, d}, NewRecordStore(d), "test://x")
	if err := l1.Boot(t.Context(), own, now); err == nil {
		t.Fatal("expected lost answer on commit")
	}
	// Commit 2 actually landed at the destination.
	if err := store.PutExclusive(t.Context(), h.key, h.data); err != nil {
		t.Fatal(err)
	}
	beforeRaw, _, _ := d.snapshot()
	d.resetSaves()
	rs := NewRecordStore(d)
	beforeRec, err := rs.Get()
	if err != nil {
		t.Fatal(err)
	}

	l2 := New(sentStarts{&overwriteStore{Store: store}, t, d}, rs, "test://x")
	if err := l2.Boot(t.Context(), own, now); !errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
		t.Fatalf("Boot = %v, want ErrConditionalCreateUnsupported", err)
	}
	afterRaw, _, saves := d.snapshot()
	if saves != 0 || !bytes.Equal(afterRaw, beforeRaw) {
		t.Fatalf("refused Boot wrote record: saves=%d changed=%t", saves, !bytes.Equal(afterRaw, beforeRaw))
	}
	afterRec, err := rs.Get()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(afterRec, beforeRec) {
		t.Fatalf("refused Boot mutated in-memory RecordStore: got %#v, want %#v", afterRec, beforeRec)
	}
}

func TestRecordStoreRefusesAnInvalidRecord(t *testing.T) {
	setState := func(st backupfmt.LocalHistoryState) func(*backupfmt.BackupRecord) {
		return func(rec *backupfmt.BackupRecord) { rec.Histories[0].State = st }
	}
	for name, spoil := range map[string]func(*backupfmt.BackupRecord){
		"nil last item": func(rec *backupfmt.BackupRecord) {
			kl := rec.Histories[0].State.(backupfmt.KnownLog)
			kl.LastItem.Item = nil
			rec.Histories[0].State = kl
		},
		"nil pointer last item": func(rec *backupfmt.BackupRecord) {
			kl := rec.Histories[0].State.(backupfmt.KnownLog)
			kl.LastItem.Item = (*backupfmt.StartItem)(nil)
			rec.Histories[0].State = kl
		},
		"nil state":             setState(nil),
		"nil pointer known log": setState((*backupfmt.KnownLog)(nil)),
	} {
		t.Run(name, func(t *testing.T) {
			d := &countingDir{}
			rs := NewRecordStore(d)
			seed := testSeedRecord(t)
			if err := rs.Update(func(rec *backupfmt.BackupRecord) error { *rec = seed; return nil }); err != nil {
				t.Fatal(err)
			}
			data, _, saves := d.snapshot()
			if err := rs.Update(func(rec *backupfmt.BackupRecord) error { spoil(rec); return nil }); err == nil {
				t.Fatal("Update took an invalid record")
			}
			got, err := rs.Get()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, testSeedRecord(t)) {
				t.Errorf("record changed: %+v", got)
			}
			if after, _, n := d.snapshot(); n != saves || !bytes.Equal(after, data) {
				t.Errorf("file changed: %d saves, want %d", n, saves)
			}
		})
	}
}

// secondBootLoses runs l.Boot again after the object at key is deleted.
func secondBootLoses(t *testing.T, store objstore.Store, l *Ledger, own ids.DatabaseHistory, key backupfmt.ObjectKey) {
	t.Helper()
	if err := store.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	err := l.Boot(t.Context(), own, now)
	if _, ok := errors.AsType[*LostError](err); !ok {
		t.Fatalf("Boot after deleting %s = %T (%v), want *LostError", key, err, err)
	}
}

func commitKeyFor(t *testing.T, l *Ledger, seq backupfmt.CommitSeq) backupfmt.ObjectKey {
	t.Helper()
	destID, err := l.destinationID()
	if err != nil {
		t.Fatal(err)
	}
	hist, err := l.currentHistory()
	if err != nil {
		t.Fatal(err)
	}
	key, err := backupfmt.CommitKey(destID, hist, seq)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestBootAgainFindsADeletedBootCommit(t *testing.T) {
	store, own := objstore.NewMem(), identity(t, 1, 1, 1)
	l := mustOpen(t, store, &dir{}, own)
	secondBootLoses(t, store, l, own, commitKeyFor(t, l, 1))
}

func TestBootAgainFindsADeletedCloseItemThatBootSaw(t *testing.T) {
	store, own := objstore.NewMem(), identity(t, 1, 1, 1)
	// The close item arrives after Boot followed the log, so only the look
	// after the boot commit sees it.
	hooked := &afterCommitPutHook{
		Store: store,
		hook: func() {
			p := backupfmt.Place{History: 1, Seq: 1}
			writeItem(t, store, 2, backupfmt.CloseItem{
				Version: backupfmt.LogItemVersion, ID: itemID(t, 81), WrittenAt: 10,
				Identity: own, Current: backupfmt.HistoryRef{Index: 1, ID: own.HistoryID()},
				Floor: backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, Retention: 10,
			})
		},
	}
	l := mustOpen(t, hooked, &dir{}, own)
	if item, ok := l.Item(); !ok || item.Index != 2 {
		t.Fatalf("Item = %+v, %t; want index 2", item, ok)
	}
	secondBootLoses(t, store, l, own, itemKeyFor(t, store, 2))
}

func TestBootAgainFindsADeletedCommitThatBootSettled(t *testing.T) {
	store, own := objstore.NewMem(), identity(t, 1, 1, 1)
	w := &wire{Store: store, fate: func(key backupfmt.ObjectKey) fate {
		if obj, ok := backupfmt.ParseHistoryObject(key); ok {
			if _, isCommit := obj.(backupfmt.CommitObject); isCommit {
				return late
			}
		}
		return onTime
	}}
	l, err := openLedger(t, w, &dir{}, own, "test://x")
	if err == nil {
		t.Fatal("Boot without an answer to the boot commit succeeded")
	}
	w.fate = func(backupfmt.ObjectKey) fate { return onTime }
	if err := l.Boot(t.Context(), own, now); err != nil {
		t.Fatal(err)
	}
	if last, ok := l.Last().Get(); !ok || last.Commit.Place.Seq != 1 {
		t.Fatalf("Last = %+v, %t; want the settled commit 1", last, ok)
	}
	secondBootLoses(t, store, l, own, commitKeyFor(t, l, 1))
}

func TestBootPublishesTheActiveEntryWithoutAWrite(t *testing.T) {
	d := &countingDir{}
	l := newLedger(t, objstore.NewMem(), d, "test://x")
	if err := l.Boot(t.Context(), identity(t, 1, 1, 1), now); err != nil {
		t.Fatal(err)
	}
	// One save for the ID of log item 1, and one for the ID of the boot commit.
	if _, _, saves := d.snapshot(); saves != 2 {
		t.Errorf("saves = %d, want 2", saves)
	}
	rec, err := l.records.Get()
	if err != nil {
		t.Fatal(err)
	}
	cur, ok := l.cur()
	if !ok || len(rec.Histories) != 1 || !reflect.DeepEqual(rec.Histories[0], cur) {
		t.Errorf("record = %+v, want the active entry %+v", rec.Histories, cur)
	}
	if kl, ok := l.knownLog(); !ok || !kl.LastCommit.IsSome() {
		t.Errorf("active entry has no last commit: %+v", kl)
	}
}

func TestAStartDoesNotTakeTheIDsOfAnotherURL(t *testing.T) {
	d, own := &countingDir{}, identity(t, 1, 1, 1)
	other := backupfmt.LocalHistory{
		URL:   "test://b",
		State: backupfmt.OpenStart{Identity: own, SentItemIDs: []backupfmt.ItemID{itemID(t, 3)}},
	}
	records := NewRecordStore(d)
	if err := records.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Histories = []backupfmt.LocalHistory{other}
		rec.Source = opt.Some(testSource(t, 1, 1, 1))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The create of log item 1 gets no answer and does not arrive, so the open
	// start stays.
	w := &wire{Store: objstore.NewMem(), fate: func(key backupfmt.ObjectKey) fate {
		if key == backupfmt.FirstItemKey() {
			return late
		}
		return onTime
	}}
	if err := New(w, records, "test://a").Boot(t.Context(), own, now); err == nil {
		t.Fatal("Boot without log item 1 succeeded")
	}
	rec, err := records.Get()
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.Histories) != 2 || !reflect.DeepEqual(rec.Histories[1], other) {
		t.Fatalf("record = %+v, want a new open start before %+v", rec.Histories, other)
	}
	if open, ok := rec.Histories[0].State.(backupfmt.OpenStart); !ok || len(open.SentItemIDs) != 1 {
		t.Errorf("open start = %+v, want one sent ID", rec.Histories[0].State)
	}
}

func TestAStartThatCannotSaveItsIDSendsNothing(t *testing.T) {
	saveErr := errors.New("disk full")
	d, store := &countingDir{saveErr: saveErr}, objstore.NewMem()
	l := newLedger(t, store, d, "test://x")
	if err := l.Boot(t.Context(), identity(t, 1, 1, 1), now); !errors.Is(err, saveErr) {
		t.Fatalf("Boot = %v, want %v", err, saveErr)
	}
	if _, err := store.Get(t.Context(), backupfmt.FirstItemKey()); !errors.Is(err, objstore.ErrNotFound) {
		t.Errorf("log item 1: %v, want not found", err)
	}
}

// wantCorruptRecord fails the test unless err is an error of corrupted data
// that names the record.
func wantCorruptRecord(t *testing.T, err error, path string) {
	t.Helper()
	if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), path) {
		t.Fatalf("error = %v, want corrupted data that names %s", err, path)
	}
}

func TestRecordStoreHasDestination(t *testing.T) {
	t.Run("missing file", func(t *testing.T) {
		has, err := NewRecordStore(&countingDir{}).HasDestination()
		if err != nil || has {
			t.Fatalf("HasDestination() = (%t, %v), want (false, nil)", has, err)
		}
	})

	t.Run("read failure propagates and is not cached", func(t *testing.T) {
		loadErr := errors.New("read failed")
		d := &countingDir{loadErr: loadErr}
		rs := NewRecordStore(d)
		has, err := rs.HasDestination()
		if has || !errors.Is(err, loadErr) {
			t.Fatalf("HasDestination() = (%t, %v), want (false, %v)", has, err, loadErr)
		}
		wantCorruptRecord(t, err, d.Path())
		d.mu.Lock()
		d.loadErr = nil
		d.mu.Unlock()
		if has, err := rs.HasDestination(); has || err != nil {
			t.Fatalf("HasDestination() after recovery = (%t, %v), want (false, nil)", has, err)
		}
	})

	t.Run("corrupt bytes", func(t *testing.T) {
		for name, raw := range map[string][]byte{
			"empty":   {},
			"garbage": []byte("corrupt-backup-state"),
		} {
			t.Run(name, func(t *testing.T) {
				d := &countingDir{data: raw}
				has, err := NewRecordStore(d).HasDestination()
				if has {
					t.Fatalf("HasDestination() = (%t, %v), want false", has, err)
				}
				wantCorruptRecord(t, err, d.Path())
			})
		}
	})

	t.Run("source only without destinations", func(t *testing.T) {
		rs := NewRecordStore(&countingDir{})
		if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
			rec.Source = opt.Some(testSource(t, 1, 1, 1))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		has, err := rs.HasDestination()
		if err != nil || has {
			t.Fatalf("HasDestination() = (%t, %v), want (false, nil)", has, err)
		}
	})

	t.Run("open start", func(t *testing.T) {
		rs := NewRecordStore(&countingDir{})
		own := identity(t, 1, 1, 1)
		if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
			rec.Histories = []backupfmt.LocalHistory{{
				URL:   "test://open",
				State: backupfmt.OpenStart{Identity: own, SentItemIDs: []backupfmt.ItemID{itemID(t, 1)}},
			}}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		has, err := rs.HasDestination()
		if err != nil || !has {
			t.Fatalf("HasDestination() = (%t, %v), want (true, nil)", has, err)
		}
	})

	t.Run("takeover without destination history", func(t *testing.T) {
		own := identity(t, 1, 2, 2)
		draft := backupfmt.TakeoverDraft{
			URL:           `file dir="/b"`,
			DestinationID: backupfmt.DestinationIDOf(itemID(t, 1)),
			LastItemIndex: 1,
			LastItemID:    itemID(t, 1),
			HistoryID:     own.HistoryID(),
		}
		for _, tc := range []struct {
			state backupfmt.TakeoverState
			want  bool
		}{
			{backupfmt.TakeoverNone{}, false},
			{backupfmt.TakeoverSending{Draft: draft}, false},
			{backupfmt.TakeoverAsked{Draft: draft}, false},
			{backupfmt.TakeoverWon{Draft: draft, Identity: own}, true},
		} {
			rs := NewRecordStore(&countingDir{})
			if err := rs.updateMemory(func(rec *backupfmt.BackupRecord) {
				rec.Takeover = tc.state
			}); err != nil {
				t.Fatal(err)
			}
			has, err := rs.HasDestination()
			if err != nil || has != tc.want {
				t.Fatalf("HasDestination() with %T = (%t, %v), want (%t, nil)", tc.state, has, err, tc.want)
			}
		}
	})

	t.Run("known log", func(t *testing.T) {
		rs := NewRecordStore(&countingDir{})
		seed := testSeedRecord(t)
		if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
			*rec = seed
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		has, err := rs.HasDestination()
		if err != nil || !has {
			t.Fatalf("HasDestination() = (%t, %v), want (true, nil)", has, err)
		}
	})
}

func TestRecordStoreRemoveOnEmptyAndOpenStartName(t *testing.T) {
	d := &countingDir{}
	rs := NewRecordStore(d)
	if has, err := rs.OpenStartName(); err != nil || has.IsSome() {
		t.Fatalf("empty OpenStartName = (%v, %v), want (false, nil)", has, err)
	}
	own := identity(t, 1, 1, 1)
	if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Histories = []backupfmt.LocalHistory{
			{URL: "test://a", State: backupfmt.OpenStart{Identity: own, SentItemIDs: []backupfmt.ItemID{itemID(t, 1)}}},
			{URL: "test://b", State: backupfmt.OpenStart{Identity: own, SentItemIDs: []backupfmt.ItemID{itemID(t, 2)}}},
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if has, err := rs.OpenStartName(); err != nil || !has.IsSome() {
		t.Fatalf("OpenStartName with two opens = (%v, %v), want (true, nil)", has, err)
	}
	// Removing one URL leaves the other open start on disk without calling Remove.
	if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Histories = withoutOpenStart(rec.Histories, "test://a")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if d.removes != 0 || d.data == nil {
		t.Fatalf("unexpected remove while url b remained: removes=%d data=%v", d.removes, d.data != nil)
	}
	// Removing the last open start calls Remove and clears the record.
	if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Histories = withoutOpenStart(rec.Histories, "test://b")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if d.removes != 1 || d.data != nil {
		t.Fatalf("after emptying record: removes=%d dataNil=%v, want 1 and true", d.removes, d.data == nil)
	}
	if has, err := rs.OpenStartName(); err != nil || has.IsSome() {
		t.Fatalf("OpenStartName after emptying = (%v, %v), want (false, nil)", has, err)
	}
}

func TestRecordStoreKeepsARecordOfOnlyATakeover(t *testing.T) {
	own := identity(t, 1, 2, 2)
	draft := backupfmt.TakeoverDraft{
		URL:           `file dir="/b"`,
		DestinationID: backupfmt.DestinationIDOf(itemID(t, 1)),
		LastItemIndex: 1,
		LastItemID:    itemID(t, 1),
		HistoryID:     own.HistoryID(),
		Summary: backupfmt.TakeoverSummary{
			DatabaseID:            own.DatabaseID(),
			PreviousHistoryNumber: 1,
			HistoryNumber:         own.Number(),
			HistoryID:             own.HistoryID(),
			SourceKind:            backupfmt.TakeoverSourceExisting,
			Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
		},
	}
	payload, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID(t, 2),
		WrittenAt: 10,
		Identity:  own,
		Current:   backupfmt.HistoryRef{Index: 2, ID: own.HistoryID()},
		Floor: opt.Some(backupfmt.Floor{
			Closed:     backupfmt.Place{History: 2, Seq: 1},
			Oldest:     backupfmt.Place{History: 2, Seq: 1},
			OldestTime: 10,
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	start, err := backupfmt.EncodeEnvelope(own.DatabaseID(), payload)
	if err != nil {
		t.Fatal(err)
	}
	for name, state := range map[string]backupfmt.TakeoverState{
		"sending": backupfmt.TakeoverSending{Draft: draft},
		"asked":   backupfmt.TakeoverAsked{Draft: draft, Commit1ID: testCommitID(t, 1), StartBytes: start},
		"won":     backupfmt.TakeoverWon{Draft: draft, Commit1ID: testCommitID(t, 1), StartBytes: start, Identity: own},
	} {
		t.Run(name, func(t *testing.T) {
			d := &countingDir{}
			if err := NewRecordStore(d).Update(func(rec *backupfmt.BackupRecord) error {
				rec.Takeover = state
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if _, _, saves := d.snapshot(); d.removes != 0 || saves < 1 {
				t.Fatalf("removes=%d saves=%d, want no remove and a save", d.removes, saves)
			}
			got, err := NewRecordStore(d).Get()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.Takeover, state) {
				t.Fatalf("reloaded takeover = %#v, want %#v", got.Takeover, state)
			}
		})
	}
}

func TestNamesEarlierDatabase(t *testing.T) {
	own := identity(t, 1, 2, 2)
	draft := backupfmt.TakeoverDraft{
		URL:           `file dir="/b"`,
		DestinationID: backupfmt.DestinationIDOf(itemID(t, 1)),
		LastItemIndex: 1,
		LastItemID:    itemID(t, 1),
		HistoryID:     own.HistoryID(),
	}
	open := backupfmt.LocalHistory{
		URL:   "test://open",
		State: backupfmt.OpenStart{Identity: own, SentItemIDs: []backupfmt.ItemID{itemID(t, 1)}},
	}
	for name, tc := range map[string]struct {
		rec  backupfmt.BackupRecord
		want bool
	}{
		"empty":   {backupfmt.BackupRecord{}, false},
		"open":    {backupfmt.BackupRecord{Histories: []backupfmt.LocalHistory{open}, Takeover: backupfmt.TakeoverNone{}}, false},
		"source":  {backupfmt.BackupRecord{Source: opt.Some(backupfmt.BackupSource{DatabaseID: own.DatabaseID()})}, true},
		"mark":    {backupfmt.BackupRecord{Superseded: opt.Some(backupfmt.SupersededMark{Identity: own})}, true},
		"sending": {backupfmt.BackupRecord{Takeover: backupfmt.TakeoverSending{Draft: draft}}, true},
		"asked":   {backupfmt.BackupRecord{Takeover: backupfmt.TakeoverAsked{Draft: draft}}, true},
		"won":     {backupfmt.BackupRecord{Takeover: backupfmt.TakeoverWon{Draft: draft, Identity: own}}, true},
	} {
		if got := namesEarlierDatabase(tc.rec); got != tc.want {
			t.Errorf("%s: namesEarlierDatabase = %t, want %t", name, got, tc.want)
		}
	}
}
