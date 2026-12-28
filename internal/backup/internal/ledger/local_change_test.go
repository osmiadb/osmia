package ledger

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

type blockingDir struct {
	countingDir
	armBlock bool
	entered  chan struct{}
	release  chan struct{}
}

func (d *blockingDir) Save(data []byte) error {
	d.mu.Lock()
	block := d.armBlock
	if block {
		d.armBlock = false
	}
	d.mu.Unlock()
	if block {
		close(d.entered)
		<-d.release
	}
	return d.countingDir.Save(data)
}

type blockingFirstItemStore struct {
	objstore.Store
	entered chan struct{}
	release chan struct{}
}

func (s *blockingFirstItemStore) PutExclusiveOnce(ctx context.Context, key backupfmt.ObjectKey, data []byte) error {
	if key == backupfmt.FirstItemKey() {
		close(s.entered)
		<-s.release
	}
	return s.Store.PutExclusiveOnce(ctx, key, data)
}

func TestRecordStoreMarkLocalChangeFastPathAndFirstTimeKept(t *testing.T) {
	// Absent BackupSource: no save ever happens, and subsequent calls do not reload.
	prodDir := &countingDir{}
	prodRS := NewRecordStore(prodDir)
	if err := prodRS.MarkLocalChange(time.Unix(0, 100)); err != nil {
		t.Fatalf("MarkLocalChange on production dir: %v", err)
	}
	if _, loads, saves := prodDir.snapshot(); loads != 1 || saves != 0 {
		t.Fatalf("prod loads=%d saves=%d, want 1 load and 0 saves", loads, saves)
	}
	if err := prodRS.MarkLocalChange(time.Unix(0, 200)); err != nil {
		t.Fatalf("second MarkLocalChange on production dir: %v", err)
	}
	if _, loads, saves := prodDir.snapshot(); loads != 1 || saves != 0 {
		t.Fatalf("prod after second call loads=%d saves=%d, want 1 load and 0 saves", loads, saves)
	}

	// Restored dir: first call writes once, second call keeps first timestamp with no extra save.
	restoredDir := &countingDir{}
	restoredRS := NewRecordStore(restoredDir)
	src := testSource(t, 1, 1, 1)
	if err := restoredRS.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Source = opt.Some(src)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	restoredDir.resetSaves()

	firstAt := time.Date(2026, 12, 28, 15, 2, 11, 480_000_000, time.UTC)
	secondAt := firstAt.Add(10 * time.Second)
	if err := restoredRS.MarkLocalChange(firstAt); err != nil {
		t.Fatalf("first MarkLocalChange: %v", err)
	}
	if err := restoredRS.MarkLocalChange(secondAt); err != nil {
		t.Fatalf("second MarkLocalChange: %v", err)
	}
	raw, _, saves := restoredDir.snapshot()
	if saves != 1 {
		t.Fatalf("saves = %d, want 1", saves)
	}
	reloaded, err := NewRecordStore(&countingDir{data: raw}).Get()
	if err != nil {
		t.Fatal(err)
	}
	gotSrc, ok := reloaded.Source.Get()
	if !ok {
		t.Fatal("reloaded Source missing")
	}
	gotMark, hasMark := gotSrc.FirstLocalChange.Get()
	if !hasMark || gotMark != backupfmt.UnixNanos(firstAt.UnixNano()) {
		t.Fatalf("FirstLocalChange = (%d, %t), want (%d, true)", gotMark, hasMark, firstAt.UnixNano())
	}
}

func TestRecordStoreMarkLocalChangeConcurrentBlocksUntilDurable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &blockingDir{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		rs := NewRecordStore(d)
		if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
			rec.Source = opt.Some(testSource(t, 1, 1, 1))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		d.resetSaves()
		d.mu.Lock()
		d.armBlock = true
		d.mu.Unlock()

		t1 := time.Date(2026, 12, 28, 15, 2, 11, 100_000_000, time.UTC)
		t2 := t1.Add(time.Second)
		done1 := make(chan error, 1)
		done2 := make(chan error, 1)
		go func() { done1 <- rs.MarkLocalChange(t1) }()
		<-d.entered
		go func() { done2 <- rs.MarkLocalChange(t2) }()
		synctest.Wait()

		// Neither caller may return while Save is held, and the fast path must not
		// be set before Save succeeds.
		select {
		case err := <-done1:
			t.Fatalf("first caller returned before Save finished: %v", err)
		default:
		}
		select {
		case err := <-done2:
			t.Fatalf("second caller returned before Save finished: %v", err)
		default:
		}
		if rs.markSettled.Load() {
			t.Fatal("markSettled became true before Save returned")
		}

		close(d.release)
		if err := <-done1; err != nil {
			t.Fatalf("first caller: %v", err)
		}
		if err := <-done2; err != nil {
			t.Fatalf("second caller: %v", err)
		}
		raw, _, saves := d.snapshot()
		if saves != 1 {
			t.Fatalf("saves = %d, want 1", saves)
		}
		reloaded, err := NewRecordStore(&countingDir{data: raw}).Get()
		if err != nil {
			t.Fatal(err)
		}
		gotSrc, _ := reloaded.Source.Get()
		if gotMark, ok := gotSrc.FirstLocalChange.Get(); !ok || gotMark != backupfmt.UnixNanos(t1.UnixNano()) {
			t.Fatalf("FirstLocalChange = (%d, %t), want t1 (%d)", gotMark, ok, t1.UnixNano())
		}
	})
}

func TestRecordStoreMarkLocalChangeSaveFailureDoesNotSetFastPath(t *testing.T) {
	d := &countingDir{}
	rs := NewRecordStore(d)
	if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Source = opt.Some(testSource(t, 1, 1, 1))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	writeErr := diskerr.WriteFailed(errors.New("enospc"))
	d.setSaveErr(writeErr)
	t1 := time.Date(2026, 12, 28, 15, 2, 11, 0, time.UTC)
	if err := rs.MarkLocalChange(t1); !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("MarkLocalChange err = %v, want ErrWriteFailed", err)
	}
	if rs.markSettled.Load() {
		t.Fatal("markSettled became true after failed Save")
	}
	d.setSaveErr(nil)
	if err := rs.MarkLocalChange(t1.Add(time.Second)); err != nil {
		t.Fatalf("retry MarkLocalChange: %v", err)
	}
	got, err := rs.Get()
	if err != nil {
		t.Fatal(err)
	}
	src, _ := got.Source.Get()
	if mark, ok := src.FirstLocalChange.Get(); !ok || mark != backupfmt.UnixNanos(t1.Add(time.Second).UnixNano()) {
		t.Fatalf("retried FirstLocalChange = (%d, %t), want %d", mark, ok, t1.Add(time.Second).UnixNano())
	}
}

func TestMarkLocalChangeWhileFirstContactWithNewDestHangs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := objstore.NewMem()
		d := &countingDir{}
		rs := NewRecordStore(d)
		src := testSource(t, 1, 1, 1)
		if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
			rec.Source = opt.Some(src)
			return nil
		}); err != nil {
			t.Fatal(err)
		}

		own := identity(t, 1, 1, 2)
		bs := &blockingFirstItemStore{
			Store:   store,
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		l := New(bs, rs, "test://new-empty")
		bootErr := make(chan error, 1)
		go func() {
			bootErr <- l.Boot(t.Context(), own, now)
		}()

		<-bs.entered
		changeAt := time.Date(2026, 12, 28, 15, 2, 11, 480_000_000, time.UTC)
		if err := rs.MarkLocalChange(changeAt); err != nil {
			t.Fatalf("MarkLocalChange while log/1 create hung: %v", err)
		}

		// Simulate kill before log/1 returns: both the mark and the sent ID must
		// be durable in backup-state.
		raw, _, _ := d.snapshot()
		reloaded, err := NewRecordStore(&countingDir{data: raw}).Get()
		if err != nil {
			t.Fatalf("reload after kill: %v", err)
		}
		gotSrc, ok := reloaded.Source.Get()
		if !ok {
			t.Fatal("Source missing after kill")
		}
		if mark, hasMark := gotSrc.FirstLocalChange.Get(); !hasMark || mark != backupfmt.UnixNanos(changeAt.UnixNano()) {
			t.Fatalf("FirstLocalChange = (%d, %t), want %d", mark, hasMark, changeAt.UnixNano())
		}
		if len(reloaded.Histories) != 1 {
			t.Fatalf("Histories len = %d, want 1", len(reloaded.Histories))
		}
		open, ok := reloaded.Histories[0].State.(backupfmt.OpenStart)
		if !ok || len(open.SentItemIDs) != 1 {
			t.Fatalf("OpenStart = %#v, want 1 sent item ID", reloaded.Histories[0].State)
		}

		// Once log/1 completes and Ledger.save runs, both Source and mark clear together.
		close(bs.release)
		if err := <-bootErr; err != nil {
			t.Fatalf("Boot: %v", err)
		}
		raw, _, _ = d.snapshot()
		afterBoot, err := NewRecordStore(&countingDir{data: raw}).Get()
		if err != nil {
			t.Fatal(err)
		}
		if afterBoot.Source.IsSome() {
			t.Fatalf("Source still present after own log/1 confirmed: %+v", afterBoot.Source)
		}
	})
}

func TestFinishTakeoverClearsSourceAndLocalChangeMark(t *testing.T) {
	d := &countingDir{}
	rs := NewRecordStore(d)
	own := identity(t, 1, 1, 1)
	next := identity(t, 1, 2, 2)
	src := testSource(t, 1, 1, 1)
	src.FirstLocalChange = opt.Some(backupfmt.UnixNanos(1798470131480000000))
	startPayload, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID(t, 2),
		WrittenAt: 20,
		Identity:  next,
		Current:   backupfmt.HistoryRef{Index: 2, ID: next.HistoryID()},
		Cut:       opt.Some(src.Cut),
	})
	if err != nil {
		t.Fatal(err)
	}
	startBytes, err := backupfmt.EncodeEnvelope(own.DatabaseID(), startPayload)
	if err != nil {
		t.Fatal(err)
	}
	draft := backupfmt.TakeoverDraft{
		URL:           "test://prod",
		DestinationID: src.DestinationID,
		LastItemIndex: 1,
		LastItemID:    itemID(t, 1),
		HistoryID:     next.HistoryID(),
		Summary: backupfmt.TakeoverSummary{
			DatabaseID:            own.DatabaseID(),
			PreviousHistoryNumber: ids.HistoryNumber(1),
			HistoryNumber:         ids.HistoryNumber(2),
			HistoryID:             next.HistoryID(),
			Parent:                backupfmt.TakeoverParentCut{HistoryNumber: 1, CutTime: src.Cut.ToTime, Restorable: true},
			SourceKind:            backupfmt.TakeoverSourceRestored,
			ShardCount:            1,
		},
	}
	if err := rs.Update(func(rec *backupfmt.BackupRecord) error {
		rec.Source = opt.Some(src)
		rec.Takeover = backupfmt.TakeoverWon{
			Draft:      draft,
			Commit1ID:  testCommitID(t, 2),
			StartBytes: startBytes,
			Identity:   next,
			Restored:   true,
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	d.resetSaves()

	if err := FinishTakeover(rs); err != nil {
		t.Fatalf("FinishTakeover: %v", err)
	}
	raw, _, saves := d.snapshot()
	if saves != 1 {
		t.Fatalf("FinishTakeover saves = %d, want 1", saves)
	}
	after, err := NewRecordStore(&countingDir{data: raw}).Get()
	if err != nil {
		t.Fatal(err)
	}
	if after.Source.IsSome() {
		t.Fatalf("Source still present after FinishTakeover: %+v", after.Source)
	}
}
