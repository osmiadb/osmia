package colbuild

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func openTestUptime(t *testing.T, clk clock.Clock) *uptime.Tracker {
	t.Helper()
	up, err := uptime.Open(vfs.NewMem(), "uptime-dir", clk, true)
	if err != nil {
		t.Fatal(err)
	}
	return up
}

type stepClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
}

func newStepClock(t time.Time) *stepClock { return &stepClock{now: t} }

func (c *stepClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *stepClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

func (c *stepClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	ch <- c.WallNow().Time().Add(d)
	return ch
}

func (c *stepClock) Advance(d time.Duration) (time.Time, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.elapsed += d
	return c.now, nil
}

func TestSyncAndCandidateOrderingAndUptimeAge(t *testing.T) {
	vc := newStepClock(time.Unix(1_700_000_000, 0).UTC())
	up := openTestUptime(t, vc)
	r := &Runner{clock: vc, uptime: up}

	var hLow, hHigh, hOld, hDel [sha256.Size]byte
	hLow[0], hHigh[0], hOld[0], hDel[0] = 1, 2, 3, 4

	markedLow := statemachine.ColumnarPart{
		Hash:             hLow,
		Meta:             &internalv1.ColumnarPartMeta{RowCount: 100, MarkedRows: 19},
		OldestMarkMicros: ids.EpochMicrosOf(vc.WallNow().Time()),
	}
	markedHigh := statemachine.ColumnarPart{
		Hash:             hHigh,
		Meta:             &internalv1.ColumnarPartMeta{RowCount: 100, MarkedRows: 20},
		OldestMarkMicros: ids.EpochMicrosOf(vc.WallNow().Time()),
	}
	markedOld := statemachine.ColumnarPart{
		Hash:             hOld,
		Meta:             &internalv1.ColumnarPartMeta{RowCount: 100, MarkedRows: 1},
		OldestMarkMicros: ids.EpochMicrosOf(vc.WallNow().Time()),
	}
	deleted := statemachine.ColumnarPart{
		Hash:             hDel,
		Meta:             &internalv1.ColumnarPartMeta{RowCount: 100, OldestDeletedAtMicros: 1},
		OldestMarkMicros: ids.EpochMicrosOf(vc.WallNow().Time()),
	}

	// First observation stamps hOld at uptime 0, then hLow at uptime 1s; neither is due yet.
	if p, ok := r.syncAndCandidate("shard_1", []statemachine.ColumnarPart{markedOld}); ok {
		t.Fatalf("syncAndCandidate picked %+v before ratio or uptime age threshold", p)
	}
	if _, err := vc.Advance(time.Second); err != nil {
		t.Fatal(err)
	}
	if p, ok := r.syncAndCandidate("shard_1", []statemachine.ColumnarPart{markedLow, markedOld}); ok {
		t.Fatalf("syncAndCandidate picked %+v before ratio or uptime age threshold", p)
	}
	if _, ok := up.Cpart("shard_1", uptime.PartDigest(hLow)); !ok {
		t.Fatal("missing uptime stamp for dirty part hLow")
	}
	if got, want := r.due, vc.MonoNow().Add(MarkRewriteAge-time.Second); got != want {
		t.Fatalf("r.due = %v, want %v", got, want)
	}
	// 20% ratio wins immediately (keep markedOld present so its uptime stamp survives).
	if p, ok := r.syncAndCandidate("shard_1", []statemachine.ColumnarPart{markedLow, markedHigh, markedOld}); !ok || p.Hash != hHigh {
		t.Fatalf("syncAndCandidate(markedHigh) = (%+v, %v), want hHigh", p, ok)
	}
	// Deleted part takes priority over dirty ratio.
	if p, ok := r.syncAndCandidate("shard_1", []statemachine.ColumnarPart{markedHigh, deleted, markedOld}); !ok || p.Hash != hDel {
		t.Fatalf("syncAndCandidate(deleted) = (%+v, %v), want hDel", p, ok)
	}
	// Advancing cumulative uptime to MarkRewriteAge-1s makes hOld due while hLow
	// (stamped 1s later) is still before its deadline.
	if _, err := vc.Advance(MarkRewriteAge - time.Second); err != nil {
		t.Fatal(err)
	}
	if p, ok := r.syncAndCandidate("shard_1", []statemachine.ColumnarPart{markedLow, markedOld}); !ok || p.Hash != hOld {
		t.Fatalf("syncAndCandidate(markedOld) = (%+v, %v), want hOld", p, ok)
	}
	// SyncUptime replaces shard stamps after InstallSnapshot and reports dirty/deleted parts.
	if !r.SyncUptime("shard_1", []statemachine.ColumnarPart{markedOld}) {
		t.Fatal("SyncUptime returned false for dirty part")
	}
	if _, ok := up.Cpart("shard_1", uptime.PartDigest(hLow)); ok {
		t.Fatal("SyncUptime kept stale stamp for hLow")
	}
	if st, ok := up.Cpart("shard_1", uptime.PartDigest(hOld)); !ok || st.MarkedAt != up.Now() {
		t.Fatalf("SyncUptime hOld stamp = (%+v, %v), want MarkedAt=%v", st, ok, up.Now())
	}
	clean := statemachine.ColumnarPart{Hash: hLow, Meta: &internalv1.ColumnarPartMeta{RowCount: 100}}
	if r.SyncUptime("shard_1", []statemachine.ColumnarPart{clean}) {
		t.Fatal("SyncUptime returned true for clean parts")
	}
	if _, ok := up.Cpart("shard_1", uptime.PartDigest(hOld)); ok {
		t.Fatal("SyncUptime kept stale stamp after installing clean snapshot")
	}
}

func TestHasRewriteRoom(t *testing.T) {
	const size = uint64(1024)
	need := size + uint64(columnar.FrameOverheadBytes)
	for _, tc := range []struct {
		name  string
		avail opt.Val[vfs.DiskBytes]
		want  bool
	}{
		{"none", opt.None[vfs.DiskBytes](), true},
		{"below_need", opt.Some(vfs.DiskBytes(need - 1)), false},
		{"at_need", opt.Some(vfs.DiskBytes(need)), true},
		{"above_need", opt.Some(vfs.DiskBytes(need + 1)), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &Runner{freeBytes: func() opt.Val[vfs.DiskBytes] { return tc.avail }}
			if got := r.hasRewriteRoom(size); got != tc.want {
				t.Fatalf("hasRewriteRoom(%d) = %v, want %v", size, got, tc.want)
			}
		})
	}
}

func TestIgnoreStale(t *testing.T) {
	if err := ignoreStale(statemachine.ErrProjectionStale); err != nil {
		t.Fatalf("ignoreStale(ErrProjectionStale) = %v, want nil", err)
	}
	other := errors.New("io failed")
	if !errors.Is(ignoreStale(other), other) {
		t.Fatalf("ignoreStale(other) = %v, want %v", ignoreStale(other), other)
	}
}

func TestAcquireShardSerializesTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		exec := background.New(background.Options{Clock: vc})
		defer func() {
			if err := exec.Close(); err != nil {
				t.Error(err)
			}
		}()
		pool := kv.NewPool(kv.PoolOptions{})
		defer func() {
			if err := pool.Close(); err != nil {
				t.Error(err)
			}
		}()
		r := New(Config{
			Clock:    vc,
			Executor: exec,
			Pool:     pool,
			Cache:    columnar.NewChunkCache(0),
			Uptime:   openTestUptime(t, vc),
			DataShards: []Shard{{
				ID:        "shard_1",
				Machine:   nil,
				LockApply: nil,
			}},
			AllMachines:   nil,
			DiskFull:      func() bool { return false },
			FreeBytes:     func() opt.Val[vfs.DiskBytes] { return opt.None[vfs.DiskBytes]() },
			WakeDisk:      func() {},
			Checkpoint:    func() error { return nil },
			SetDue:        func() {},
			StopOnFailure: func(error) {},
		})

		release1 := r.AcquireShard("shard_1")
		entered := make(chan struct{})
		w := testworkers.Start(1, func(int) error {
			release2 := r.AcquireShard("shard_1")
			close(entered)
			release2()
			return nil
		})
		synctest.Wait()
		select {
		case <-entered:
			release1()
			_ = w.Wait()
			t.Fatal("second AcquireShard did not block while first turn was held")
		default:
		}
		release1()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-entered:
		default:
			t.Fatal("second AcquireShard did not proceed after release")
		}
		// Non-data shards return a no-op release.
		r.AcquireShard("meta")()
	})
}

func TestAMarkThatComesDueDuringAPassKeepsTheTaskAwake(t *testing.T) {
	vc := clock.NewVirtual(clock.Real{})
	exec := background.New(background.Options{Clock: vc})
	defer func() {
		if err := exec.Close(); err != nil {
			t.Error(err)
		}
	}()
	pool := kv.NewPool(kv.PoolOptions{})
	defer func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	}()
	sm, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
		Tables: kv.Options{Clock: vc, Pool: pool, Executor: exec},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := sm.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	r := New(Config{
		Clock:    vc,
		Executor: exec,
		Pool:     pool,
		Cache:    columnar.NewChunkCache(0),
		Uptime:   openTestUptime(t, vc),
		DataShards: []Shard{{
			ID:      "global",
			Machine: sm,
			LockApply: func() func() {
				return func() {}
			},
		}},
		AllMachines:   []*statemachine.Machine{sm},
		DiskFull:      func() bool { return false },
		FreeBytes:     func() opt.Val[vfs.DiskBytes] { return opt.None[vfs.DiskBytes]() },
		WakeDisk:      func() {},
		Checkpoint:    func() error { return nil },
		SetDue:        func() {},
		StopOnFailure: func(error) {},
	})
	r.Start()
	defer func() {
		if cerr := r.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	r.inPass, r.busy, r.shard = true, false, 0
	r.armed.Store(false)
	r.due = vc.MonoNow()
	next, err := r.step(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if r.inPass || next != background.Now() {
		t.Fatalf("after a pass with a due mark Step returned %+v (inPass=%v), want Now() and inPass=false", next, r.inPass)
	}
}

type countingClock struct {
	base  clock.Clock
	onNow func()
}

func (c *countingClock) WallNow() clock.Wall { return c.base.WallNow() }

func (c *countingClock) MonoNow() clock.Mono {
	if c.onNow != nil {
		c.onNow()
	}
	return c.base.MonoNow()
}

func TestStampPendingAndPartsPreserveExistingAndUseLazyClock(t *testing.T) {
	start := time.Unix(1_700_000_000, 0).UTC()
	vc := newStepClock(start)
	var nowCalls int
	cc := &countingClock{base: vc, onNow: func() { nowCalls++ }}
	up := openTestUptime(t, cc)
	nowCalls = 0
	r := &Runner{clock: vc, uptime: up}

	var hClean, hDirty, hOther, hPart [sha256.Size]byte
	hClean[0], hDirty[0], hOther[0], hPart[0] = 1, 2, 3, 4
	up.SetCpart("shard_2", uptime.PartDigest(hOther), uptime.CpartStamp{MarkedAt: 5 * time.Second})

	clean := statemachine.ColumnarPart{Hash: hClean, Meta: &internalv1.ColumnarPartMeta{RowCount: 80}}
	if _, err := vc.Advance(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	if r.StampPending("shard_1", []statemachine.ColumnarPart{clean}) {
		t.Fatal("StampPending returned true for clean parts")
	}
	if nowCalls != 0 {
		t.Fatalf("clean StampPending called clock Now %d times, want 0", nowCalls)
	}
	if got := up.Cparts(); len(got) != 1 || got[0].Key.Shard != "shard_2" {
		t.Fatalf("clean StampPending modified stamps: %+v", got)
	}
	marked := statemachine.ColumnarPart{Hash: hDirty, Meta: &internalv1.ColumnarPartMeta{RowCount: 80, MarkedRows: 1}}
	if !r.StampPending("shard_1", []statemachine.ColumnarPart{clean, marked}) {
		t.Fatal("StampPending returned false for dirty part")
	}
	if nowCalls != 1 {
		t.Fatalf("first dirty StampPending called clock Now %d times, want 1", nowCalls)
	}
	st, ok := up.Cpart("shard_1", uptime.PartDigest(hDirty))
	if !ok || st.MarkedAt != 10*time.Second || st.DeletedAt.IsSome() {
		t.Fatalf("dirty stamp = (%+v, %v), want MarkedAt=10s without DeletedAt", st, ok)
	}
	// Repeating StampPending when all parts already have their stamps must not read the clock.
	if _, err := vc.Advance(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if !r.StampPending("shard_1", []statemachine.ColumnarPart{marked}) {
		t.Fatal("repeat StampPending returned false for dirty part")
	}
	if nowCalls != 1 {
		t.Fatalf("repeat dirty StampPending called clock Now %d times, want 1", nowCalls)
	}
	if _, err := vc.Advance(15 * time.Second); err != nil {
		t.Fatal(err)
	}
	deleted := statemachine.ColumnarPart{
		Hash: hDirty,
		Meta: &internalv1.ColumnarPartMeta{RowCount: 80, MarkedRows: 1, OldestDeletedAtMicros: 1},
	}
	if !r.StampPending("shard_1", []statemachine.ColumnarPart{deleted}) {
		t.Fatal("StampPending returned false for deleted part")
	}
	if nowCalls != 2 {
		t.Fatalf("deleted StampPending called clock Now %d times, want 2", nowCalls)
	}
	st, ok = up.Cpart("shard_1", uptime.PartDigest(hDirty))
	del, hasDel := st.DeletedAt.Get()
	if !ok || st.MarkedAt != 10*time.Second || !hasDel || del != 30*time.Second {
		t.Fatalf("deleted stamp = (%+v, %v), want MarkedAt=10s DeletedAt=30s", st, ok)
	}
	// Calling StampPending again later must preserve DeletedAt and avoid reading the clock.
	if _, err := vc.Advance(15 * time.Second); err != nil {
		t.Fatal(err)
	}
	if !r.StampPending("shard_1", []statemachine.ColumnarPart{deleted}) {
		t.Fatal("repeat deleted StampPending returned false")
	}
	if nowCalls != 2 {
		t.Fatalf("repeat deleted StampPending called clock Now %d times, want 2", nowCalls)
	}
	st, ok = up.Cpart("shard_1", uptime.PartDigest(hDirty))
	del, hasDel = st.DeletedAt.Get()
	if !ok || st.MarkedAt != 10*time.Second || !hasDel || del != 30*time.Second {
		t.Fatalf("repeat deleted stamp = (%+v, %v), want MarkedAt=10s DeletedAt=30s", st, ok)
	}

	// StampParts shares the same lazy clock and stamp-preservation rules.
	if r.StampParts("shard_1", nil) {
		t.Fatal("StampParts returned true for empty slice")
	}
	if nowCalls != 2 {
		t.Fatalf("empty StampParts called clock Now %d times, want 2", nowCalls)
	}
	if !r.StampParts("shard_1", []statemachine.ColumnarDirtyPart{{Hash: hPart, HasDeleted: false}}) {
		t.Fatal("StampParts returned false for dirty part")
	}
	if nowCalls != 3 {
		t.Fatalf("first StampParts called clock Now %d times, want 3", nowCalls)
	}
	if _, err := vc.Advance(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if !r.StampParts("shard_1", []statemachine.ColumnarDirtyPart{{Hash: hPart, HasDeleted: false}}) {
		t.Fatal("repeat dirty StampParts returned false")
	}
	if nowCalls != 3 {
		t.Fatalf("repeat dirty StampParts called clock Now %d times, want 3", nowCalls)
	}
	if !r.StampParts("shard_1", []statemachine.ColumnarDirtyPart{{Hash: hPart, HasDeleted: true}}) {
		t.Fatal("deleted StampParts returned false")
	}
	if nowCalls != 4 {
		t.Fatalf("deleted StampParts called clock Now %d times, want 4", nowCalls)
	}
	if _, err := vc.Advance(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	if !r.StampParts("shard_1", []statemachine.ColumnarDirtyPart{{Hash: hPart, HasDeleted: true}}) {
		t.Fatal("repeat deleted StampParts returned false")
	}
	if nowCalls != 4 {
		t.Fatalf("repeat deleted StampParts called clock Now %d times, want 4", nowCalls)
	}
	st, ok = up.Cpart("shard_1", uptime.PartDigest(hPart))
	del, hasDel = st.DeletedAt.Get()
	if !ok || st.MarkedAt != 45*time.Second || !hasDel || del != 50*time.Second {
		t.Fatalf("StampParts stamp = (%+v, %v), want MarkedAt=45s DeletedAt=50s", st, ok)
	}
	if _, ok := up.Cpart("shard_2", uptime.PartDigest(hOther)); !ok {
		t.Fatal("StampPending deleted unrelated shard stamp")
	}
}

func TestWorkHoldsApplyLockAcrossSyncAndCandidate(t *testing.T) {
	vc := clock.NewVirtual(clock.Real{})
	exec := background.New(background.Options{Clock: vc})
	defer func() {
		if err := exec.Close(); err != nil {
			t.Error(err)
		}
	}()
	pool := kv.NewPool(kv.PoolOptions{})
	defer func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	}()
	sm, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
		Tables: kv.Options{Clock: vc, Pool: pool, Executor: exec},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := sm.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	var held bool
	var totalNow, unlockedNow int
	cc := &countingClock{base: vc, onNow: func() {
		totalNow++
		if !held {
			unlockedNow++
		}
	}}
	up := openTestUptime(t, cc)
	totalNow, unlockedNow = 0, 0
	r := New(Config{
		Clock:    vc,
		Executor: exec,
		Pool:     pool,
		Cache:    columnar.NewChunkCache(0),
		Uptime:   up,
		DataShards: []Shard{{
			ID:      "global",
			Machine: sm,
			LockApply: func() func() {
				held = true
				return func() { held = false }
			},
		}},
		AllMachines:   []*statemachine.Machine{sm},
		DiskFull:      func() bool { return false },
		FreeBytes:     func() opt.Val[vfs.DiskBytes] { return opt.None[vfs.DiskBytes]() },
		WakeDisk:      func() {},
		Checkpoint:    func() error { return nil },
		SetDue:        func() {},
		StopOnFailure: func(error) {},
	})
	if _, _, _, err := r.work(t.Context(), r.dataShards[0]); err != nil {
		t.Fatal(err)
	}
	if totalNow == 0 {
		t.Fatal("work did not read uptime clock during syncAndCandidate")
	}
	if unlockedNow != 0 {
		t.Fatalf("work called uptime clock %d times without holding apply lock", unlockedNow)
	}
}

func TestEarlyWakeDoesNotBypassRoomRetryInterval(t *testing.T) {
	vc := clock.NewVirtual(clock.Real{})
	vc.Freeze()
	exec := background.New(background.Options{Clock: vc, Stepped: true})
	defer func() {
		if err := exec.Close(); err != nil {
			t.Error(err)
		}
	}()
	pool := kv.NewPool(kv.PoolOptions{})
	defer func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	}()
	sm, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
		Tables: kv.Options{Clock: vc, Pool: pool, Executor: exec},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := sm.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()
	var lockCalls atomic.Int64
	r := New(Config{
		Clock:    vc,
		Executor: exec,
		Pool:     pool,
		Cache:    columnar.NewChunkCache(0),
		Uptime:   openTestUptime(t, vc),
		DataShards: []Shard{{
			ID:      "global",
			Machine: sm,
			LockApply: func() func() {
				lockCalls.Add(1)
				return func() {}
			},
		}},
		AllMachines:   []*statemachine.Machine{sm},
		DiskFull:      func() bool { return false },
		FreeBytes:     func() opt.Val[vfs.DiskBytes] { return opt.None[vfs.DiskBytes]() },
		WakeDisk:      func() {},
		Checkpoint:    func() error { return nil },
		SetDue:        func() {},
		StopOnFailure: func(error) {},
	})
	r.Start()
	defer func() {
		if cerr := r.Close(); cerr != nil {
			t.Error(cerr)
		}
	}()

	start := vc.WallNow().Time()
	r.inPass, r.busy, r.retryRoom, r.shard = true, false, true, 0
	r.Wake()
	exec.RunUntilQuiet()
	if got := lockCalls.Load(); got != 1 {
		t.Fatalf("initial retry pass called LockApply %d times, want 1", got)
	}

	// An unrelated wake before RoomRetryInterval must not run work early.
	if _, err := vc.Advance(storagefixed.RoomRetryInterval - time.Millisecond); err != nil {
		t.Fatal(err)
	}
	lockCalls.Store(0)
	r.Wake()
	exec.RunUntilQuiet()
	if got := lockCalls.Load(); got != 0 {
		t.Fatalf("early wake before RoomRetryInterval called LockApply %d times, want 0", got)
	}
	if _, next := exec.Quiet(); !next.Equal(start.Add(storagefixed.RoomRetryInterval)) {
		t.Fatalf("after early wake next deadline = %v, want %v", next, start.Add(storagefixed.RoomRetryInterval))
	}

	// Once RoomRetryInterval elapses, the pass runs and resumes the normal pass interval.
	if _, err := vc.Advance(time.Millisecond); err != nil {
		t.Fatal(err)
	}
	exec.RunUntilQuiet()
	if got := lockCalls.Load(); got != 1 {
		t.Fatalf("pass at RoomRetryInterval called LockApply %d times, want 1", got)
	}
	wantNextPass := start.Add(storagefixed.RoomRetryInterval).Add(r.passInterval)
	if _, err := vc.Advance(time.Millisecond); err != nil {
		t.Fatal(err)
	}
	lockCalls.Store(0)
	r.Wake()
	exec.RunUntilQuiet()
	if got := lockCalls.Load(); got != 0 {
		t.Fatalf("wake just after completed retry pass called LockApply %d times, want 0", got)
	}
	if _, next := exec.Quiet(); !next.Equal(wantNextPass) {
		t.Fatalf("after completed retry pass next deadline = %v, want %v", next, wantNextPass)
	}
}

// TestRoomRetryRunsWhileTheClockStands checks that the room retry is paced by
// elapsed time: a clock that stands still neither holds it nor ends it early.
func TestRoomRetryRunsWhileTheClockStands(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vc := clock.NewVirtual(clock.Real{})
		vc.Freeze()
		exec := background.New(background.Options{Clock: vc})
		defer func() {
			if err := exec.Close(); err != nil {
				t.Error(err)
			}
		}()
		pool := kv.NewPool(kv.PoolOptions{})
		defer func() {
			if err := pool.Close(); err != nil {
				t.Error(err)
			}
		}()
		sm, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
			Tables: kv.Options{Clock: vc, Pool: pool, Executor: exec},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := sm.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		var lockCalls atomic.Int64
		r := New(Config{
			Clock:    vc,
			Executor: exec,
			Pool:     pool,
			Cache:    columnar.NewChunkCache(0),
			Uptime:   openTestUptime(t, vc),
			DataShards: []Shard{{
				ID:      "global",
				Machine: sm,
				LockApply: func() func() {
					lockCalls.Add(1)
					return func() {}
				},
			}},
			AllMachines:   []*statemachine.Machine{sm},
			DiskFull:      func() bool { return false },
			FreeBytes:     func() opt.Val[vfs.DiskBytes] { return opt.None[vfs.DiskBytes]() },
			WakeDisk:      func() {},
			Checkpoint:    func() error { return nil },
			SetDue:        func() {},
			StopOnFailure: func(err error) { t.Error(err) },
		})
		r.Start()
		defer func() {
			if cerr := r.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()

		// End a pass that found no room.
		r.inPass, r.busy, r.retryRoom, r.shard = true, false, true, 0
		r.Wake()
		synctest.Wait()
		lockCalls.Store(0)

		<-clock.NewElapsedTimer(storagefixed.RoomRetryInterval - time.Millisecond).C()
		r.Wake()
		synctest.Wait()
		if got := lockCalls.Load(); got != 0 {
			t.Fatalf("wake before RoomRetryInterval called LockApply %d times, want 0", got)
		}

		<-clock.NewElapsedTimer(time.Millisecond).C()
		synctest.Wait()
		if got := lockCalls.Load(); got != 1 {
			t.Fatalf("after RoomRetryInterval with a stopped clock LockApply was called %d times, want 1", got)
		}
	})
}

func TestPassIntervalAndDueUseMonoClock(t *testing.T) {
	start := time.Unix(1_700_000_000, 0).UTC()
	vc := newStepClock(start)
	up := openTestUptime(t, vc)
	r := &Runner{clock: vc, uptime: up, passInterval: PassInterval}

	var hMark [sha256.Size]byte
	hMark[0] = 0x11
	r.syncAndCandidate("shard_1", []statemachine.ColumnarPart{{
		Hash: hMark,
		Meta: &internalv1.ColumnarPartMeta{RowCount: 100, MarkedRows: 1},
	}})
	wantDue := vc.MonoNow().Add(MarkRewriteAge)
	if r.due != wantDue {
		t.Fatalf("r.due = %v, want %v", r.due, wantDue)
	}
	// Jumping wall clock forward 100 hours must not move r.due or end passInterval.
	vc.mu.Lock()
	vc.now = vc.now.Add(100 * time.Hour)
	vc.mu.Unlock()
	r.lastPass = vc.MonoNow()
	next, err := r.step(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if next != background.After(PassInterval) {
		t.Fatalf("step after +100h wall jump returned %+v, want After(%s)", next, PassInterval)
	}
	if r.due != wantDue {
		t.Fatalf("r.due changed after wall jump: got %v, want %v", r.due, wantDue)
	}
}

func TestFrozenVirtualDoesNotSpinNearMonoDeadline(t *testing.T) {
	for _, short := range []time.Duration{time.Second, time.Millisecond, time.Microsecond} {
		t.Run(short.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := clock.NewVirtual(clock.Real{})
				v.Freeze()
				ex := background.New(background.Options{Clock: v})
				pool := kv.NewPool(kv.PoolOptions{})
				sm, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
					Tables: kv.Options{Clock: v, Pool: pool, Executor: ex},
				})
				if err != nil {
					_ = pool.Close()
					_ = ex.Close()
					t.Fatal(err)
				}
				r := New(Config{
					Clock:         v,
					Executor:      ex,
					Pool:          pool,
					Cache:         columnar.NewChunkCache(0),
					Uptime:        openTestUptime(t, v),
					DataShards:    []Shard{{ID: "global", Machine: sm, LockApply: func() func() { return func() {} }}},
					AllMachines:   []*statemachine.Machine{sm},
					DiskFull:      func() bool { return false },
					FreeBytes:     func() opt.Val[vfs.DiskBytes] { return opt.None[vfs.DiskBytes]() },
					WakeDisk:      func() {},
					Checkpoint:    func() error { return nil },
					SetDue:        func() {},
					StopOnFailure: func(err error) { t.Error(err) },
				})
				r.passInterval = PassInterval
				initLastPass := v.MonoNow()
				r.lastPass = initLastPass
				r.turn = pool.Turn(func() {})
				if _, err := v.Advance(PassInterval - short); err != nil {
					t.Fatal(err)
				}
				var steps atomic.Int64
				task := ex.Register("probe", background.Maintenance, func(ctx context.Context) (background.Next, error) {
					steps.Add(1)
					return r.step(ctx)
				}, func(err error) { t.Error(err) })
				t.Cleanup(func() {
					_ = task.Close()
					r.turn.Leave()
					if cerr := sm.Close(); cerr != nil {
						t.Error(cerr)
					}
					if cerr := pool.Close(); cerr != nil {
						t.Error(cerr)
					}
					if cerr := ex.Close(); cerr != nil {
						t.Error(cerr)
					}
				})
				task.Wake()
				synctest.Wait()
				<-clock.NewElapsedTimer(100 * time.Millisecond).C()
				synctest.Wait()
				got := steps.Load()
				if got > 20 {
					t.Fatalf("frozen %s before due ran %d steps in 100ms, want <= 20", short, got)
				}
				if short >= 100*time.Millisecond && got != 1 {
					t.Fatalf("frozen %s before due ran %d steps in 100ms, want 1", short, got)
				}
				if r.lastPass != initLastPass {
					t.Fatalf("pass ran while frozen %s before due: lastPass=%v, init=%v", short, r.lastPass, initLastPass)
				}
				if _, err := v.Advance(short); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if r.lastPass != v.MonoNow() {
					t.Fatalf("after Advance(%s), lastPass=%v, want %v", short, r.lastPass, v.MonoNow())
				}
				if short >= 100*time.Millisecond && steps.Load() != 2 {
					t.Fatalf("after Advance(%s), steps = %d, want 2", short, steps.Load())
				}
			})
		})
	}
}

func TestStepReturnsUntilDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := background.New(background.Options{Clock: v, Stepped: true})
		pool := kv.NewPool(kv.PoolOptions{})
		r := New(Config{
			Clock:         v,
			Executor:      ex,
			Pool:          pool,
			Cache:         columnar.NewChunkCache(0),
			Uptime:        openTestUptime(t, v),
			DataShards:    nil,
			AllMachines:   nil,
			DiskFull:      func() bool { return false },
			FreeBytes:     func() opt.Val[vfs.DiskBytes] { return opt.None[vfs.DiskBytes]() },
			WakeDisk:      func() {},
			Checkpoint:    func() error { return nil },
			SetDue:        func() {},
			StopOnFailure: func(err error) { t.Error(err) },
		})
		r.turn = pool.Turn(func() {})
		other := pool.Turn(func() {})
		t.Cleanup(func() {
			r.turn.Leave()
			other.Leave()
			if err := pool.Close(); err != nil {
				t.Error(err)
			}
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})

		if _, err := v.Advance(3 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		wantRetry := ex.Elapsed() + storagefixed.RoomRetryInterval
		r.retryUntil = opt.Some(wantRetry)
		if _, err := v.Advance(time.Millisecond); err != nil {
			t.Fatal(err)
		}
		next, err := r.step(t.Context())
		if err != nil {
			t.Fatalf("retryUntil step: %v", err)
		}
		if next != background.Until(wantRetry) {
			t.Fatalf("retryUntil step() = %+v, want Until(%s)", next, wantRetry)
		}

		r.retryUntil = opt.None[time.Duration]()
		r.lastPass = clock.Mono{}
		now := ex.Elapsed()
		ok, _ := other.Claim(now)
		if !ok {
			t.Fatal("other.Claim failed on idle pool")
		}
		other.Done(now, 1<<20)
		// Claim once while paced to learn the exact pool pace deadline.
		ok, wantOpt := r.turn.Claim(now)
		wantTurn, has := wantOpt.Get()
		if ok || !has {
			t.Fatalf("probe r.turn.Claim = (%t, %v), want (false, Some)", ok, wantOpt)
		}
		stepAdv := (wantTurn - now) / 4
		if stepAdv <= 0 {
			t.Fatalf("pool pace duration %s is too short", wantTurn-now)
		}
		if _, err := v.Advance(stepAdv); err != nil {
			t.Fatal(err)
		}
		next, err = r.step(t.Context())
		if err != nil {
			t.Fatalf("paced turn step: %v", err)
		}
		if next != background.Until(wantTurn) {
			t.Fatalf("paced turn step() = %+v, want Until(%s)", next, wantTurn)
		}
	})
}
