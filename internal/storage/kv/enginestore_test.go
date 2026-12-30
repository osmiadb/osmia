package kv_test

// The tests of the background work of the store on the storage engine. The
// stores run on an executor of backgroundtest, on a Virtual clock that
// stands until the test moves it through the deadlines of the background
// work. They run in bubbles of testing/synctest, so that the time that the
// free mode of the executor waits for is virtual too.

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// spaceFS is a vfs.FS whose disk has the free space that the test sets.
type spaceFS struct {
	vfstest.HookFS
	mu    sync.Mutex
	avail uint64
}

func newSpaceFS(avail uint64) *spaceFS {
	s := &spaceFS{avail: avail}
	s.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnStatfs: s.statfs}
	return s
}

func (s *spaceFS) statfs(vfs.FS, string) (vfs.DiskSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return vfs.DiskSpace{Total: 1 << 40, Avail: s.avail}, nil
}

func (s *spaceFS) set(avail uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.avail = avail
}

// ownerFixed returns the fixed values of the tests of the background work:
// small data files, a merge of level 0 at two runs, and a background speed
// of 1 MiB/s.
func ownerFixed() base.Fixed {
	f := base.LoadFixed(0)
	f.DataFileSizeTarget = 1 << 10
	f.DataBlockSizeTarget = 256
	f.BackgroundSpeed = 1 << 20
	f.MemtableSize = 64 << 10
	return f
}

// openOwned opens the store on the storage engine on fsys with the fixed
// values f, as openOn does, and closes it at the end of the test unless the
// test closed it.
func openOwned(t *testing.T, fsys vfs.FS, f base.Fixed, onBroken func(error)) (*kv.EngineStore, *background.Executor, *clock.Virtual) {
	t.Helper()
	s, ex, v := openOn(t, fsys, f, onBroken)
	t.Cleanup(func() {
		if err := s.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
			t.Errorf("Close: %v", err)
		}
	})
	return s, ex, v
}

// openOwnedBroken opens the store as openOwned does, and closes it at the
// end of the test, when the test did not close it: a test that breaks the
// store expects any error of that Close.
func openOwnedBroken(t *testing.T, fsys vfs.FS, f base.Fixed, onBroken func(error)) (*kv.EngineStore, *background.Executor, *clock.Virtual) {
	t.Helper()
	s, ex, v := openOn(t, fsys, f, onBroken)
	t.Cleanup(func() { _ = s.Close() })
	return s, ex, v
}

// openOn opens the store in the directory "kv" on fsys with the fixed values
// f, on a Virtual clock that stands, and on an executor of backgroundtest on
// that clock. It returns the store, the executor, and the clock.
func openOn(t *testing.T, fsys vfs.FS, f base.Fixed, onBroken func(error)) (*kv.EngineStore, *background.Executor, *clock.Virtual) {
	t.Helper()
	v := clock.NewVirtual(clock.Real{})
	start := v.Freeze().Now.Time()
	ex := backgroundtest.New(t, v)
	tl := kv.LiveTimeline{
		ID:  kv.TimelineID{1},
		Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
	}
	s, err := kv.OpenWith(fsys, "kv", kv.Options{OnBroken: onBroken, Clock: v, Timeline: tl, Group: keyspace.Group, Executor: ex}, &f)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s, ex, v
}

// stats returns the numbers of the metrics of s.
func stats(t *testing.T, s *kv.EngineStore) kv.EngineStats {
	t.Helper()
	st, err := s.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	return st
}

// writeKeys writes n keys from the number first, each in a batch with an
// applied record, with a value of 40 bytes.
func writeKeys(t *testing.T, s kv.Store, first, n int) {
	t.Helper()
	for i := first; i < first+n; i++ {
		var b kv.Batch
		b.Set(fmt.Appendf(nil, "key %05d", i), bytes.Repeat([]byte{'v'}, 40))
		b.SetApplied(fmt.Appendf(nil, "batch %d", i))
		write(t, s, &b)
	}
}

// TestTheStoreWaitsBetweenBackgroundStepsAtTheBackgroundSpeed flushes two
// runs of level 0. The merge of level 0 that follows is not urgent, so the
// task waits for the bytes of the second flush divided by the background
// speed, and then merges. A Write that freezes no memtable does
// not end the wait. A Flush during the wait runs at once.
func TestTheStoreWaitsBetweenBackgroundStepsAtTheBackgroundSpeed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		s, ex, v := openOwned(t, vfs.NewMem(), f, nil)
		writeKeys(t, s, 0, 100)
		flush(t, s)
		writeKeys(t, s, 50, 100)
		ex.RunUntilQuiet()
		before := stats(t, s).StepBytes[0]
		flush(t, s)
		// The stage counts the bytes of the flush after Flush returned, and
		// the task then waits.
		ex.RunUntilQuiet()
		start := v.WallNow().Time()
		written := stats(t, s).StepBytes[0] - before
		pace := time.Duration(written) * time.Second / time.Duration(f.BackgroundSpeed)
		if st := stats(t, s); st.Level0Runs != 2 || pace <= 2*time.Millisecond {
			t.Fatalf("after the second flush, Stats = %+v, and the wait is %s: want two runs, and a wait of more than 2 ms", st, pace)
		}
		writeKeys(t, s, 1000, 1)
		backgroundtest.RunFor(t, ex, v, pace-time.Millisecond)
		if got := stats(t, s).Level0Runs; got != 2 {
			t.Fatalf("%s after the flush, before the end of the wait of %s, level 0 has %d runs, want the two runs that wait for their merge", v.WallNow().Time().Sub(start), pace, got)
		}
		writeKeys(t, s, 2000, 1)
		// A Flush that waited for a timer would take time of the bubble.
		at := clock.Real{}.WallNow().Time()
		flush(t, s)
		if d := (clock.Real{}).WallNow().Time().Sub(at); d != 0 {
			t.Fatalf("a Flush during the wait took %s, want no time", d)
		}
		backgroundtest.RunFor(t, ex, v, 2*time.Millisecond)
		if got := stats(t, s).Level0Runs; got != 0 {
			t.Fatalf("after the end of the wait, level 0 has %d runs, want none after the merge", got)
		}
		if got := stats(t, s).StepBytes[1]; got == 0 {
			t.Fatal("the merge of level 0 wrote no bytes")
		}
	})
}

// TestTheStoreRunsTheRewriteAtItsTime deletes a range that narrows a data
// file, between small writes. The deletion waits in the active memtable with
// the writes, while the background work runs, until Freeze, which the owner
// calls at its checkpoint. The flush then stamps the file with the time of
// the Write of the deletion, not of the flush: the age of the oldest
// deletion counts from the Write. The rewrite of the file runs when the
// time of the deletion is RewriteStartAge old, and not before, with no
// other call.
func TestTheStoreRunsTheRewriteAtItsTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		// The run of the small writes stays in level 0, so that no merge
		// takes the narrowed file before its time.
		f.Level0MergeRuns = 3
		s, ex, v := openOwned(t, vfs.NewMem(), f, nil)
		writeKeys(t, s, 0, 100)
		flush(t, s)
		writeKeys(t, s, 200, 1)
		var b kv.Batch
		b.DeleteRange([]byte("key 00010"), []byte("key 00012"))
		write(t, s, &b)
		writeKeys(t, s, 201, 1)
		const wait = 10 * time.Minute
		backgroundtest.RunFor(t, ex, v, wait)
		if st := stats(t, s); st.DeletedDataFiles != 0 || st.WriteBufferRangeDeletions != 1 || st.Level0Runs != 1 {
			t.Fatalf("before the freeze, Stats = %+v, want the deletion in the active memtable, and no flush", st)
		}
		if err := s.Freeze(); err != nil {
			t.Fatalf("Freeze: %v", err)
		}
		ex.RunUntilQuiet()
		if st := stats(t, s); st.DeletedDataFiles != 1 || st.WriteBufferRangeDeletions != 0 || st.DeletedDataOldestAge != wait {
			t.Fatalf("after the flush of the deletion, Stats = %+v, want one file that waits for its rewrite, with the age %v of the Write", st, wait)
		}
		backgroundtest.RunFor(t, ex, v, f.RewriteStartAge-wait-time.Second)
		if st := stats(t, s); st.DeletedDataFiles != 1 || st.DeletedDataOldestAge != f.RewriteStartAge-time.Second {
			t.Fatalf("before the time of the rewrite, Stats = %+v, want the file that waits", st)
		}
		// In the free mode of the executor, the rewrite also waits for the
		// rest of the pace of the flush, on the monotonic clock of the
		// bubble, which does not move with the virtual clock.
		backgroundtest.RunFor(t, ex, v, time.Minute)
		if st := stats(t, s); st.DeletedDataFiles != 0 || st.StepBytes[3] == 0 {
			t.Fatalf("at the time of the rewrite, Stats = %+v, want the file rewritten", st)
		}
	})
}

type wallJumpClock struct {
	*clock.Virtual
	wallOffset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.wallOffset.Load()))
}

func TestEngineStoreStatsNonLiveIgnoresWallJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.Level0MergeRuns = 3
		mem := vfs.NewMem()
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}
		s, err := kv.OpenWith(mem, "kv", kv.Options{Clock: v, Timeline: tl, Group: keyspace.Group, Executor: ex}, &f)
		if err != nil {
			t.Fatal(err)
		}
		writeKeys(t, s, 0, 100)
		flush(t, s)
		writeKeys(t, s, 200, 1)
		var b kv.Batch
		b.DeleteRange([]byte("key 00010"), []byte("key 00012"))
		write(t, s, &b)
		writeKeys(t, s, 201, 1)
		flush(t, s)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}

		clk := &wallJumpClock{Virtual: v}
		is, err := kv.OpenWith(mem, "kv", kv.Options{Clock: clk, Timeline: kv.InspectMode{}, Group: keyspace.Group, Executor: ex}, &f)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = is.Close() }()

		clk.wallOffset.Store(-int64(time.Hour))
		if _, err := v.Advance(15 * time.Minute); err != nil {
			t.Fatal(err)
		}
		if st := stats(t, is); st.DeletedDataFiles != 1 || st.DeletedDataOldestAge != 15*time.Minute {
			t.Fatalf("after -1h wall jump and +15m mono, Stats = %+v, want DeletedDataFiles=1 DeletedDataOldestAge=15m", st)
		}
		clk.wallOffset.Store(int64(time.Hour))
		if st := stats(t, is); st.DeletedDataFiles != 1 || st.DeletedDataOldestAge != 15*time.Minute {
			t.Fatalf("after +1h wall jump, Stats = %+v, want DeletedDataFiles=1 DeletedDataOldestAge=15m", st)
		}
	})
}

// TestTheStoreStartsAStepWhenTheSpaceComesBack freezes a memtable on a disk
// with no free space. The stage does not start the flush, and the store
// does not break. When the space comes back, the stage starts the flush
// after the time of its next look, which the task keeps, with no other
// call. The Close of a View makes the stage look at once.
func TestTheStoreStartsAStepWhenTheSpaceComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newSpaceFS(0)
		s, ex, v := openOwned(t, fsys, ownerFixed(), nil)
		writeKeys(t, s, 0, 10)
		if err := s.Freeze(); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		durable := func() []byte {
			t.Helper()
			rec, err := s.DurableApplied()
			if err != nil {
				t.Fatalf("DurableApplied: %v", err)
			}
			return rec
		}
		if rec := durable(); rec != nil {
			t.Fatalf("with no free space, the durable applied record is %q, want none", rec)
		}
		fsys.set(1 << 40)
		backgroundtest.RunFor(t, ex, v, time.Second-time.Millisecond)
		if rec := durable(); rec != nil {
			t.Fatalf("before the next look at the free space, the durable applied record is %q, want none", rec)
		}
		backgroundtest.RunFor(t, ex, v, time.Millisecond)
		if rec := durable(); string(rec) != "batch 9" {
			t.Fatalf("after the space came back, the durable applied record is %q, want \"batch 9\"", rec)
		}

		fsys.set(0)
		writeKeys(t, s, 10, 1)
		if err := s.Freeze(); err != nil {
			t.Fatal(err)
		}
		held := view(t, s)
		ex.RunUntilQuiet()
		fsys.set(1 << 40)
		if err := held.Close(); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if rec := durable(); string(rec) != "batch 10" {
			t.Fatalf("after the Close of a View with the space back, the durable applied record is %q, want \"batch 10\"", rec)
		}
	})
}

// TestAWriteDoesNotBlockWhenFlushHasNoRoom fills the active memtable while a
// frozen memtable waits for a flush that has no room. The next Write returns
// immediately and defers freezing until space comes back and the flush ends.
func TestAWriteDoesNotBlockWhenFlushHasNoRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newSpaceFS(0)
		f := ownerFixed()
		f.MemtableSize = 16 << 10
		s, ex, v := openOwned(t, fsys, f, nil)
		i := 0
		for stats(t, s).WriteBufferBytes < 2*f.MemtableSize {
			writeKeys(t, s, i, 1)
			i++
		}
		var b kv.Batch
		b.Set([]byte("last"), nil)
		if err := s.Write(&b); err != nil {
			t.Fatal(err)
		}
		fsys.set(1 << 40)
		backgroundtest.RunFor(t, ex, v, 500*time.Millisecond)
		if val, ok, err := s.Get([]byte("last")); err != nil || !ok || len(val) != 0 {
			t.Fatalf("Get(last) = (%q, %t, %v), want empty value present", val, ok, err)
		}
	})
}

// TestTheCacheIsAQuarterOfTheMemoryBudget opens the store with a memory
// budget in its options. The cache of blocks takes a quarter of it.
func TestTheCacheIsAQuarterOfTheMemoryBudget(t *testing.T) {
	s, err := kv.Open(vfs.NewMem(), "kv", kv.Options{Clock: clock.Real{}, Group: keyspace.Group, MemoryBudget: 4 << 30, Executor: backgroundtest.New(t, clock.Real{})})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	if got := s.Fixed().BlockCacheSize; got != 1<<30 {
		t.Fatalf("the cache of blocks with a memory budget of 4 GiB is %d bytes, want 1 GiB", got)
	}
}

// TestOpenNeedsAClockAndGroups opens the store with no clock, and with no
// function for the groups. Each open fails.
func TestOpenNeedsAClockAndGroups(t *testing.T) {
	for _, o := range []kv.Options{{Group: keyspace.Group}, {Clock: clock.Real{}}} {
		if s, err := kv.Open(vfs.NewMem(), "kv", o); err == nil {
			t.Errorf("Open with the options %+v succeeded, want an error", o)
			if cerr := s.Close(); cerr != nil {
				t.Error(cerr)
			}
		}
	}
}

// TestTheStatsOfTheStoreCountItsFiles checks the numbers of the metrics of
// the store against its directory after flushes and a merge.
func TestTheStatsOfTheStoreCountItsFiles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := vfs.NewMem()
		s, ex, v := openOwned(t, fsys, ownerFixed(), nil)
		writeKeys(t, s, 0, 100)
		flush(t, s)
		writeKeys(t, s, 50, 100)
		flush(t, s)
		backgroundtest.RunFor(t, ex, v, time.Minute)
		names, err := fsys.List("kv")
		if err != nil {
			t.Fatal(err)
		}
		data, manifests := 0, 0
		var manifestSize, largestData int64
		for _, n := range names {
			switch {
			case bytes.HasSuffix([]byte(n), []byte(".data")):
				data++
				info, err := fsys.Stat("kv/" + n)
				if err != nil {
					t.Fatal(err)
				}
				largestData = max(largestData, info.Size())
			case bytes.HasSuffix([]byte(n), []byte(".manifest")):
				manifests++
				info, err := fsys.Stat("kv/" + n)
				if err != nil {
					t.Fatal(err)
				}
				manifestSize = info.Size()
			}
		}
		st := stats(t, s)
		if st.DataFiles != data || st.ValueFiles != 0 || manifests != 1 || int64(st.ManifestBytes) != manifestSize ||
			st.StepBytes[0] == 0 || st.StepBytes[1] == 0 || st.Level0Runs != 0 || st.MergePendingBytes != 0 {
			t.Fatalf("Stats = %+v, and the directory has %d data files and %d manifests of %d bytes", st, data, manifests, manifestSize)
		}
		if got := s.StepBytesMax(); got < largestData {
			t.Fatalf("StepBytesMax = %d, want at least the %d bytes of the largest data file, which its rewrite may write", got, largestData)
		}
	})
}

// The stage of the flushes runs a pass only after a wake. A memtable
// freezes only in a call that wakes the stage, so a store that opens holds
// no work for it, and its executor is quiet at once. A pass that no wake
// asked for would report work while it runs. The function of the test holds
// each pass, so that such a pass would stay in flight while the test reads
// Quiet.
func TestTheStageOfTheFlushesRunsNoPassBeforeAWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := backgroundtest.New(t, v)
		var passes atomic.Int64
		hold := make(chan struct{})
		release := sync.OnceFunc(func() { close(hold) })
		o := kv.WithFlushPass(kv.Options{Clock: v, Group: keyspace.Group, Executor: ex}, func() {
			passes.Add(1)
			<-hold
		})
		s, err := kv.Open(vfs.NewMem(), "kv", o)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
		t.Cleanup(release)
		synctest.Wait()
		if n := passes.Load(); n != 0 {
			t.Errorf("the stage of the flushes ran %d passes before a wake, want 0", n)
		}
		if quiet, _ := ex.Quiet(); !quiet {
			t.Fatal("Quiet() = false after the Open of a store with no work")
		}

		release()
		writeKeys(t, s, 0, 1)
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		ex.RunUntilQuiet()
		if passes.Load() == 0 {
			t.Fatal("the stage of the flushes ran no pass after the wake of a Flush")
		}
	})
}

// The stage of the flushes wakes the task of the store before it reports
// that it caught up, so that a wait for a quiet executor that the end of a
// pass lets return finds the work that the flush left for the task. The
// function of the test holds the stage after it reported that it caught
// up: a wake after that point would not reach the task before the wait
// returns.
func TestTheStageOfTheFlushesWakesTheTaskBeforeItCatchesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		ex := backgroundtest.New(t, v)
		hold := make(chan struct{})
		release := sync.OnceFunc(func() { close(hold) })
		o := kv.WithFlushPassEnd(kv.Options{Clock: v, Group: keyspace.Group, Executor: ex}, func() { <-hold })
		s, err := kv.Open(vfs.NewMem(), "kv", o)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
		t.Cleanup(release)
		ex.RunUntilQuiet()

		writeKeys(t, s, 0, 1)
		if err := s.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if n := ex.RunUntilQuiet()["kv store kv"]; n == 0 {
			t.Errorf("after the pass of a Flush, the task of the store ran no step")
		}
	})
}

// TestTheBackgroundWorkKeepsNoBlockInTheCache writes keys with large values,
// which go into a value file, and writes each key again with a small value:
// two runs of level 0. A View scans a quarter of the keys, which fills a
// part of the cache of blocks. Then the background work of the Store merges
// level 0, which reads each data file, and rewrites the value file, whose
// values the merge dropped: the rewrite looks up each key of the file in the
// new data files. The steps keep no block, so the cache drops no block, and
// a second scan of the View reads each block from the cache.
func TestTheBackgroundWorkKeepsNoBlockInTheCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.LargeValueThreshold = 64
		f.ValueSplitMin = 256
		f.ValueChunkSize = 64
		f.ValueFileSizeTarget = 1 << 20
		f.BlockCacheSize = 32 << 10
		f.MemtableSize = 1 << 20
		f.Level0MergeRuns = 2
		pool := kv.NewPoolWith(f)
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}
		s, err := kv.OpenWith(vfs.NewMem(), "kv", kv.Options{Clock: v, Timeline: tl, Group: func([]byte) int { return 0 }, Executor: ex, Pool: pool}, &f)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
		const keys = 400
		for _, value := range [][]byte{bytes.Repeat([]byte{'L'}, 100), bytes.Repeat([]byte{'s'}, 40)} {
			for i := range keys {
				var b kv.Batch
				b.Set(fmt.Appendf(nil, "key %05d", i), value)
				write(t, s, &b)
			}
			flush(t, s)
		}
		if st := stats(t, s); st.Level0Runs != 2 || st.ValueFiles == 0 {
			t.Fatalf("after the writes, Stats = %+v, want two runs of level 0 and a value file", st)
		}
		r := view(t, s)
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Errorf("Close of the View: %v", err)
			}
		})
		lower, upper := []byte("key 00000"), fmt.Appendf(nil, "key %05d", keys/4)
		scanned := func() int {
			t.Helper()
			n := 0
			if err := r.Scan(lower, upper, func(_, _ []byte) error {
				n++
				return nil
			}); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			return n
		}
		if n := scanned(); n != keys/4 {
			t.Fatalf("the scan read %d keys, want %d", n, keys/4)
		}
		before := pool.Stats()
		if before.BlockMisses == 0 || before.CacheBytes == 0 {
			t.Fatalf("after the scan, the pool has %+v, want blocks in the cache", before)
		}
		backgroundtest.RunFor(t, ex, v, time.Hour)
		st := stats(t, s)
		if st.StepBytes[1] == 0 || st.ValueFiles != 0 || st.Level0Runs != 0 {
			t.Fatalf("after the background work, Stats = %+v, want the merge of level 0 and the rewrite of the value file", st)
		}
		after := pool.Stats()
		if after.BlockDrops != before.BlockDrops || after.BlockMisses != before.BlockMisses || after.BlockHits != before.BlockHits {
			t.Fatalf("the background work changed the cache of blocks from %+v to %+v, want no drop, no miss, and no hit", before, after)
		}
		scanned()
		if again := pool.Stats(); again.BlockMisses != before.BlockMisses || again.BlockDrops != before.BlockDrops {
			t.Fatalf("the second scan changed the cache of blocks from %+v to %+v, want each block from the cache", before, again)
		}
	})
}

// TestNoRoomFlushFallbackRetryPacing verifies that when both the chosen
// level-0 merge and the fallback flush lack disk room (0 B free), retries
// over 5 s of virtual time are paced by storagefixed.RoomRetryInterval with
// at most 6 attempts and at most 2 free-space reads per attempt (<= 12 total).
func TestNoRoomFlushFallbackRetryPacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		var reads atomic.Int64
		orig := fsys.OnStatfs
		fsys.OnStatfs = func(base vfs.FS, path string) (vfs.DiskSpace, error) {
			reads.Add(1)
			return orig(base, path)
		}
		var attempts atomic.Int64
		f := ownerFixed()
		f.Level0RunsMax = 4
		f.Level0MergeRuns = 4
		v := clock.NewVirtual(clock.Real{})
		start := v.Freeze().Now.Time()
		ex := backgroundtest.New(t, v)
		tl := kv.LiveTimeline{
			ID:  kv.TimelineID{1},
			Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
		}
		o := kv.WithFlushPass(kv.Options{Clock: v, Timeline: tl, Group: keyspace.Group, Executor: ex}, func() {
			attempts.Add(1)
		})
		s, err := kv.OpenWith(fsys, "kv", o, &f)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
				t.Errorf("Close: %v", err)
			}
		})

		for r := range 4 {
			writeKeys(t, s, r*10, 5)
			flush(t, s)
		}
		if got := stats(t, s).Level0Runs; got != 4 {
			t.Fatalf("setup left %d level-0 runs, want 4", got)
		}

		fsys.set(0)
		attempts.Store(0)
		reads.Store(0)
		writeKeys(t, s, 500, 1)
		if err := s.Freeze(); err != nil {
			t.Fatalf("Freeze: %v", err)
		}
		ex.RunUntilQuiet()
		initAttempts := attempts.Load()
		initReads := reads.Load()
		if initAttempts != 1 || initReads == 0 || initReads > 2 {
			t.Fatalf("initial NoRoom pass made %d attempts and %d reads, want 1 attempt and 1..2 reads", initAttempts, initReads)
		}

		// Confirm no retry fires halfway through RoomRetryInterval.
		half := storagefixed.RoomRetryInterval / 2
		if _, err := v.Advance(half); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if attempts.Load() != initAttempts || reads.Load() != initReads {
			t.Fatalf("retried before RoomRetryInterval elapsed: attempts=%d reads=%d, want %d and %d",
				attempts.Load(), reads.Load(), initAttempts, initReads)
		}

		// Advance the rest of the first second, then 4 more full seconds (5 s total).
		step := storagefixed.RoomRetryInterval - half
		for tick := 1; tick <= 5; tick++ {
			prevAttempts, prevReads := attempts.Load(), reads.Load()
			if _, err := v.Advance(step); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			step = storagefixed.RoomRetryInterval
			if da := attempts.Load() - prevAttempts; da > 1 {
				t.Fatalf("tick %d made %d attempts, want <= 1", tick, da)
			}
			if dr := reads.Load() - prevReads; dr > 2 {
				t.Fatalf("tick %d made %d free-space reads, want <= 2", tick, dr)
			}
		}
		totalAttempts := attempts.Load()
		totalReads := reads.Load()
		if totalAttempts == 0 || totalAttempts > 6 || totalReads == 0 || totalReads > 12 {
			t.Fatalf("over 5 s at 0 B free: attempts=%d (want 1..6), reads=%d (want 1..12)", totalAttempts, totalReads)
		}

		// Restoring space lets the frozen memtable flush on the next retry.
		fsys.set(1 << 40)
		if _, err := v.Advance(storagefixed.RoomRetryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		rec, err := s.DurableApplied()
		if err != nil || string(rec) != "batch 500" {
			t.Fatalf("after space returned, DurableApplied = (%q, %v), want %q", rec, err, "batch 500")
		}
	})
}

// stageValueBacklog opens a store on the Pool pool, on a disk that holds its
// flushes and merges but not the rewrite of its one value file, which has
// 1 KiB live and 6 MiB dead with a backlog slack of 4 MiB. It returns when
// the next step of the storage engine is that rewrite, no frozen memtable
// waits, and each pace of the setup ended. The function pass runs at the
// start of each pass of the stage of the flushes.
func stageValueBacklog(t *testing.T, pool *kv.Pool, f base.Fixed, pass func(*kv.EngineStore)) (*kv.EngineStore, *spaceFS, *background.Executor, *clock.Virtual) {
	t.Helper()
	fsys := newSpaceFS(1 << 40)
	v := clock.NewVirtual(clock.Real{})
	start := v.Freeze().Now.Time()
	ex := backgroundtest.New(t, v)
	tl := kv.LiveTimeline{
		ID:  kv.TimelineID{1},
		Now: func() time.Duration { return max(0, v.WallNow().Time().Sub(start)) },
	}
	var s *kv.EngineStore
	o := kv.WithFlushPass(kv.Options{Clock: v, Timeline: tl, Group: keyspace.Group, Executor: ex, Pool: pool}, func() { pass(s) })
	s, err := kv.OpenWith(fsys, "kv", o, &f)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	set := func(key string, value []byte) {
		t.Helper()
		var b kv.Batch
		b.Set([]byte(key), value)
		write(t, s, &b)
	}
	var b kv.Batch
	b.Set([]byte("k/0000"), bytes.Repeat([]byte("l"), 1<<10))
	b.Set([]byte("k/0001"), bytes.Repeat([]byte("d"), 6<<20))
	write(t, s, &b)
	flush(t, s)
	for _, key := range []string{"k/0001", "c/0000", "c/0001"} {
		set(key, []byte("x"))
		flush(t, s)
	}
	// The fifth flush waits for the merge of the four runs, which leaves the
	// 6 MiB dead.
	fsys.set(2 << 20)
	set("c/0002", []byte("x"))
	if err := s.Freeze(); err != nil {
		t.Fatal(err)
	}
	backgroundtest.RunFor(t, ex, v, time.Minute)
	if st := stats(t, s); s.Unflushed() || st.ValueFiles != 1 || st.ValueGarbageBytes != 6<<20 {
		t.Fatalf("setup Stats = %+v, unflushed %t, want one value file with 6 MiB dead", st, s.Unflushed())
	}
	return s, fsys, ex, v
}

// TestTheStorePacesTheRewriteOfAValueBacklog verifies the pace of the rewrite
// of a value file that the backlog of dead value bytes asks for. With no
// frozen memtable it is not urgent: it waits for the pace of the Pool, and
// the Pool takes the pace of its bytes. While a frozen memtable waits, it
// runs with no wait, and the Pool takes the pace of its bytes too.
func TestTheStorePacesTheRewriteOfAValueBacklog(t *testing.T) {
	fixed := func() base.Fixed {
		f := pacedFixed()
		f.LargeValueThreshold = 256
		f.ValueSplitMin = 1 << 10
		f.ValueFileSizeTarget = 512 << 10 // 8 * 512 KiB = 4 MiB backlog slack
		f.Level0MergeRuns = 2
		f.Level0RunsMax = 4
		f.MemtableSize = 8 << 20
		return f
	}
	// The Pool owes a pace of 10 seconds, at 1 MiB/s.
	const owed = 10 * time.Second
	// claim returns the wait deadline that the Pool asks of a step that is not urgent.
	claim := func(pool *kv.Pool, ex *background.Executor) (bool, opt.Val[time.Duration]) {
		turn := pool.Turn(func() {})
		defer turn.Leave()
		return turn.Claim(ex.Elapsed())
	}
	t.Run("unfrozen", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := fixed()
			pool := newPool(t, f)
			s, fsys, ex, v := stageValueBacklog(t, pool, f, func(*kv.EngineStore) {})
			if p, err := kv.NextPlan(s); err != nil || p.Frozen || p.Urgent {
				t.Fatalf("Plan = (%+v, %v), want a step that is not urgent", p, err)
			}
			// The rewrite renames its new value file into place. The time of that
			// call is the time of the step on the clock of the paces.
			var ranAt atomic.Int64
			fsys.OnRename = func(base vfs.FS, oldname, newname string) error {
				if strings.HasSuffix(newname, ".value") {
					ranAt.Store(int64(ex.Elapsed()))
				}
				return base.Rename(oldname, newname)
			}
			due := ex.Elapsed() + owed
			kv.ChargePool(pool, ex.Elapsed(), 10<<20)
			fsys.set(1 << 40)
			backgroundtest.RunFor(t, ex, v, owed)
			if got := stats(t, s).ValueGarbageBytes; got != 0 {
				t.Fatalf("at the end of the pace of the Pool, ValueGarbageBytes = %d, want the file rewritten", got)
			}
			if at := time.Duration(ranAt.Load()); at < due {
				t.Fatalf("the rewrite ran at %s, want not before %s, the end of the pace of the Pool", at, due)
			}
			if ok, waitUntil := claim(pool, ex); ok {
				t.Fatalf("after the rewrite, Claim = (%t, %+v), want a wait for the pace of its bytes", ok, waitUntil)
			} else if at, has := waitUntil.Get(); !has || at <= ex.Elapsed() {
				t.Fatalf("after the rewrite, Claim = (%t, %+v), want a wait past %s", ok, waitUntil, ex.Elapsed())
			}
		})
	})
	t.Run("frozen", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			f := fixed()
			pool := newPool(t, f)
			var plans []bool
			record := false
			s, fsys, ex, _ := stageValueBacklog(t, pool, f, func(s *kv.EngineStore) {
				if !record {
					return
				}
				p, err := kv.NextPlan(s)
				if err != nil {
					t.Errorf("Plan: %v", err)
				}
				plans = append(plans, p.Frozen && p.Urgent)
			})
			due := ex.Elapsed() + owed
			kv.ChargePool(pool, ex.Elapsed(), 10<<20)
			fsys.set(1 << 40)
			record = true
			var b kv.Batch
			b.Set([]byte("c/0003"), []byte("x"))
			write(t, s, &b)
			if err := s.Freeze(); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if len(plans) == 0 || !plans[0] {
				t.Fatalf("the passes of the stage saw the plans %v, want an urgent plan of a frozen memtable", plans)
			}
			if st := stats(t, s); st.ValueGarbageBytes != 0 || s.Unflushed() {
				t.Fatalf("with a pace of the Pool that runs, Stats = %+v, unflushed %t, want the rewrite and the flush with no wait", st, s.Unflushed())
			}
			if ok, waitUntil := claim(pool, ex); ok {
				t.Fatalf("after the rewrite, Claim = (%t, %+v), want a wait past %s, the end of the pace owed before it", ok, waitUntil, due)
			} else if at, has := waitUntil.Get(); !has || at <= due {
				t.Fatalf("after the rewrite, Claim = (%t, %+v), want a wait past %s, the end of the pace owed before it", ok, waitUntil, due)
			}
		})
	})
}
