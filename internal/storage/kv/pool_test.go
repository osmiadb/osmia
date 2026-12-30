package kv_test

import (
	"bytes"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// countingFS tracks real open .data and .val file descriptors on a vfs.FS.
type countingFS struct {
	vfstest.HookFS
	openCount atomic.Int64
}

func newCountingFS() *countingFS {
	c := &countingFS{}
	c.HookFS = vfstest.HookFS{Base: vfs.NewMem(), OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
		f, err := base.Open(name)
		if err != nil {
			return nil, err
		}
		if !strings.HasSuffix(name, ".data") && !strings.HasSuffix(name, ".val") {
			return f, nil
		}
		c.openCount.Add(1)
		var closed atomic.Bool
		return &vfstest.HookFile{Base: f, OnClose: func(base vfs.File) error {
			if closed.CompareAndSwap(false, true) {
				c.openCount.Add(-1)
			}
			return base.Close()
		}}, nil
	}}
	return c
}

// failTmpFS returns a vfs.FS whose Create of a file of a temporary directory
// fails while fail is true.
func failTmpFS(fail *atomic.Bool) vfs.FS {
	return &vfstest.HookFS{Base: vfs.NewMem(), OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
		if fail.Load() && strings.Contains(name, "/tmp/") {
			return nil, syscall.EIO
		}
		return base.Create(name)
	}}
}

func poolTestFixed() base.Fixed {
	f := base.LoadFixed(0)
	f.DataFileSizeTarget = 512
	f.DataBlockSizeTarget = 128
	f.MemtableSize = 32 << 10
	f.BlockCacheSize = 8 << 10
	f.OpenFilesMax = 4
	f.PinnedMemtableMemoryMax = 16 << 10
	f.BackgroundSpeed = 1 << 20
	return f
}

// sharedExecutor returns an executor of backgroundtest for the stores of one
// Pool, which measure their paces on its readings, and the Virtual clock of
// the executor and of the stores, which stands until the test moves it. It
// closes the executor at the end of the test, after the stores that the test
// opens after the call.
func sharedExecutor(t *testing.T) (*background.Executor, *clock.Virtual) {
	t.Helper()
	v := clock.NewVirtual(clock.Real{})
	v.Freeze()
	return backgroundtest.New(t, v), v
}

// freeExecutorOn returns an executor in the free mode on the clock c, as the
// server makes, for the tests of the free mode, which measures a pace on
// the monotonic clock of the operating system and not on c. It closes the
// executor at the end of the test.
func freeExecutorOn(t *testing.T, c clock.Clock) *background.Executor {
	t.Helper()
	ex := background.New(background.Options{Clock: c})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Errorf("close the executor: %v", err)
		}
	})
	return ex
}

// openPooled opens the store in dir on fsys with the fixed values f, on the
// Pool, and on the executor ex and its clock c, and closes it at the end of
// the test.
func openPooled(t *testing.T, fsys vfs.FS, dir string, pool *kv.Pool, ex *background.Executor, c clock.Clock, f *base.Fixed, onBroken func(error)) *kv.EngineStore {
	t.Helper()
	s, err := kv.OpenWith(fsys, dir, kv.Options{
		OnBroken: onBroken,
		Clock:    c,
		Group:    keyspace.Group,
		Pool:     pool,
		Executor: ex,
	}, f)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
			t.Errorf("Close(%s): %v", dir, err)
		}
	})
	return s
}

func TestPoolBoundsResourcesAcrossTenConcurrentStores(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const numStores = 10
		f := poolTestFixed()
		pool := kv.NewPoolWith(f)
		ex, v := sharedExecutor(t)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})

		fses := make([]*countingFS, numStores)
		stores := make([]*kv.EngineStore, numStores)
		for i := range numStores {
			fses[i] = newCountingFS()
			stores[i] = openPooled(t, fses[i], fmt.Sprintf("s%d", i), pool, ex, v, &f, nil)
		}

		totalVFSOpen := func() int64 {
			var n int64
			for _, fs := range fses {
				n += fs.openCount.Load()
			}
			return n
		}

		// Populate each store with multiple flushed L0 data files and hold one View
		// on each store while readers and writers run concurrently.
		var viewsMu sync.Mutex
		views := make([]kv.View, numStores)
		err := testworkers.Start(numStores, func(i int) error {
			s := stores[i]
			for round := range 4 {
				var b kv.Batch
				for k := range 15 {
					key := fmt.Appendf(nil, "s%02d-r%02d-k%02d", i, round, k)
					val := bytes.Repeat([]byte{byte('a' + (i+round+k)%26)}, 60)
					b.Set(key, val)
				}
				if err := s.Write(&b); err != nil {
					return err
				}
				if round == 0 {
					v, err := s.View()
					if err != nil {
						return err
					}
					viewsMu.Lock()
					views[i] = v
					viewsMu.Unlock()
				}
				if err := s.Flush(); err != nil {
					return err
				}
				for k := range 15 {
					key := fmt.Appendf(nil, "s%02d-r%02d-k%02d", i, round, k)
					if _, ok, err := s.Get(key); err != nil || !ok {
						return fmt.Errorf("store %d Get(%q) = %t, %w", i, key, ok, err)
					}
				}
				if got := pool.CacheBytes(); got > f.BlockCacheSize {
					return fmt.Errorf("CacheBytes = %d > limit %d", got, f.BlockCacheSize)
				}
			}
			return nil
		}).Wait()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			for _, v := range views {
				if v != nil {
					_ = v.Close()
				}
			}
		})
		// Let every stage finish post-switch movePinned() and settle.
		ex.RunUntilQuiet()

		ps := pool.Stats()
		if ps.CacheBytes <= 0 || ps.CacheBytes > f.BlockCacheSize {
			t.Fatalf("CacheBytes = %d, want (0, %d]", ps.CacheBytes, f.BlockCacheSize)
		}
		if ps.OpenFiles == 0 || ps.OpenFiles > int(f.OpenFilesMax) {
			t.Fatalf("OpenFiles = %d, want (0, %d]", ps.OpenFiles, f.OpenFilesMax)
		}
		if int64(ps.OpenFiles) != totalVFSOpen() {
			t.Fatalf("Pool.OpenFiles = %d, VFS open = %d", ps.OpenFiles, totalVFSOpen())
		}
		if ps.PinnedMemoryBytes > f.PinnedMemtableMemoryMax {
			t.Fatalf("PinnedMemoryBytes = %d > limit %d", ps.PinnedMemoryBytes, f.PinnedMemtableMemoryMax)
		}

		var sumOpen int
		var sumPinned int64
		for i, s := range stores {
			st := stats(t, s)
			sumOpen += st.OpenFiles
			sumPinned += st.PinnedMemoryBytes
			if st.CacheBytes != ps.CacheBytes {
				t.Fatalf("store %d CacheBytes = %d, want shared %d", i, st.CacheBytes, ps.CacheBytes)
			}
		}
		if sumOpen != ps.OpenFiles {
			t.Fatalf("sum(store OpenFiles) = %d, Pool.OpenFiles = %d", sumOpen, ps.OpenFiles)
		}
		if sumPinned != ps.PinnedMemoryBytes {
			t.Fatalf("sum(store PinnedMemoryBytes) = %d, Pool.PinnedMemoryBytes = %d", sumPinned, ps.PinnedMemoryBytes)
		}

		// Closing half the stores releases their descriptors and pinned-memory
		// accounting without affecting the remaining stores.
		for i := range numStores / 2 {
			if err := stores[i].Close(); err != nil {
				t.Fatalf("close store %d: %v", i, err)
			}
		}
		ex.RunUntilQuiet()
		for i := numStores / 2; i < numStores; i++ {
			key := fmt.Appendf(nil, "s%02d-r03-k00", i)
			if _, ok, err := stores[i].Get(key); err != nil || !ok {
				t.Fatalf("remaining store %d Get(%q) = %t, %v", i, key, ok, err)
			}
		}
		sumOpen = 0
		sumPinned = 0
		for i := numStores / 2; i < numStores; i++ {
			st := stats(t, stores[i])
			sumOpen += st.OpenFiles
			sumPinned += st.PinnedMemoryBytes
		}
		if got := pool.OpenFiles(); got != sumOpen || int64(got) != totalVFSOpen() {
			t.Fatalf("after half closed: Pool.OpenFiles = %d, sum = %d, VFS = %d", got, sumOpen, totalVFSOpen())
		}
		if got := pool.PinnedMemoryBytes(); got != sumPinned {
			t.Fatalf("after half closed: Pool.PinnedMemoryBytes = %d, sum = %d", got, sumPinned)
		}

		for i := numStores / 2; i < numStores; i++ {
			if err := stores[i].Close(); err != nil {
				t.Fatalf("close store %d: %v", i, err)
			}
		}
		ex.RunUntilQuiet()
		if got := pool.OpenFiles(); got != 0 || totalVFSOpen() != 0 {
			t.Fatalf("after all closed: Pool.OpenFiles = %d, VFS = %d, want 0", got, totalVFSOpen())
		}
		if got := pool.PinnedMemoryBytes(); got != 0 {
			t.Fatalf("after all closed: Pool.PinnedMemoryBytes = %d, want 0", got)
		}
	})
}

func TestPoolBackgroundPacingAcrossTenStoresInSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const numStores = 10
		f := ownerFixed()
		f.BackgroundSpeed = 1 << 20
		pool := kv.NewPoolWith(f)
		ex, v := sharedExecutor(t)
		t.Cleanup(func() {
			if err := pool.Close(); err != nil {
				t.Errorf("Pool.Close: %v", err)
			}
		})

		stores := make([]*kv.EngineStore, numStores)
		for i := range numStores {
			stores[i] = openPooled(t, vfs.NewMem(), fmt.Sprintf("s%d", i), pool, ex, v, &f, nil)
		}

		// First flush leaves 1 L0 run per store (below Level0MergeRuns=2).
		for _, s := range stores {
			writeKeys(t, s, 0, 100)
			flush(t, s)
		}
		ex.RunUntilQuiet()

		// Second flush queues a non-urgent L0 merge on every store.
		var maxSinglePace time.Duration
		for _, s := range stores {
			before := stats(t, s).StepBytes[0]
			writeKeys(t, s, 50, 100)
			flush(t, s)
			ex.RunUntilQuiet()
			written := stats(t, s).StepBytes[0] - before
			if d := time.Duration(written) * time.Second / time.Duration(f.BackgroundSpeed); d > maxSinglePace {
				maxSinglePace = d
			}
		}

		// Advance just past one store's single flush pace. With a per-store pacer,
		// all 10 stores would merge concurrently right away; with the shared Pool
		// pacer, combined non-urgent steps serialize at 1x BackgroundSpeed so most
		// stores still have 2 L0 runs.
		backgroundtest.RunFor(t, ex, v, maxSinglePace+time.Millisecond)
		unmerged := 0
		var urgentStore *kv.EngineStore
		for _, s := range stores {
			if stats(t, s).Level0Runs == 2 {
				unmerged++
				if urgentStore == nil {
					urgentStore = s
				}
			}
		}
		if unmerged < numStores/2 {
			t.Fatalf("after %s, only %d/%d stores still wait for paced merge; expected shared Pool throttling", maxSinglePace+time.Millisecond, unmerged, numStores)
		}

		// An urgent Flush on a paced store must not wait for the shared background pacer.
		// A Flush that waited for a timer would take time of the bubble.
		writeKeys(t, urgentStore, 2000, 1)
		at := clock.Real{}.WallNow().Time()
		flush(t, urgentStore)
		if d := (clock.Real{}).WallNow().Time().Sub(at); d != 0 {
			t.Fatalf("urgent Flush during shared pool pace waited %s, want 0", d)
		}

		// Once enough virtual time elapses for combined bytes at BackgroundSpeed,
		// all 10 stores finish their L0 merges.
		backgroundtest.RunFor(t, ex, v, 5*time.Second)
		for i, s := range stores {
			st := stats(t, s)
			if st.Level0Runs != 0 || st.StepBytes[1] == 0 {
				t.Fatalf("store %d did not finish merge after pacing window: Stats = %+v", i, st)
			}
		}
	})
}

func writeBatchKeys(t *testing.T, s *kv.EngineStore, prefix string, round int) map[string]string {
	t.Helper()
	var b kv.Batch
	want := map[string]string{}
	for k := range 20 {
		key := fmt.Sprintf("%s-k%03d", prefix, k)
		val := fmt.Sprintf("%s-r%d-v%d", prefix, round, k)
		b.Set([]byte(key), []byte(val))
		want[key] = val
	}
	write(t, s, &b)
	return want
}

func checkViewValues(t *testing.T, v kv.View, want map[string]string) {
	t.Helper()
	for k, wv := range want {
		got, ok, err := v.Get([]byte(k))
		if err != nil {
			t.Fatalf("View.Get(%q): %v", k, err)
		}
		if !ok || string(got) != wv {
			t.Fatalf("View.Get(%q) = %q (%t), want %q", k, got, ok, wv)
		}
	}
}

func measurePinnedMemtableSize(t *testing.T, f base.Fixed) int64 {
	t.Helper()
	f.PinnedMemtableMemoryMax = 1 << 30
	pool := kv.NewPoolWith(f)
	ex, clk := sharedExecutor(t)
	s := openPooled(t, vfs.NewMem(), "measure", pool, ex, clk, &f, nil)
	writeBatchKeys(t, s, "s", 0)
	v := view(t, s)
	flush(t, s)
	size := stats(t, s).PinnedMemoryBytes
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	if size <= 0 {
		t.Fatalf("measured pinned memtable size = %d, want > 0", size)
	}
	return size
}

func tempNames(t *testing.T, fsys vfs.FS, dir string) []string {
	t.Helper()
	p := path.Join(dir, "tmp")
	if _, err := fsys.Stat(p); err != nil {
		return nil
	}
	names, err := fsys.List(p)
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func TestPoolCrossStoreOldestPinnedMemtableSpillAndFaultIsolation(t *testing.T) {
	baseFixed := poolTestFixed()
	memSize := measurePinnedMemtableSize(t, baseFixed)
	baseFixed.PinnedMemtableMemoryMax = 2 * memSize

	t.Run("oldest pinned memtable spills to owning store tmp", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := kv.NewPoolWith(baseFixed)
			ex, clk := sharedExecutor(t)
			t.Cleanup(func() { _ = pool.Close() })

			fs0, fs1, fs2 := vfs.NewMem(), vfs.NewMem(), vfs.NewMem()
			s0 := openPooled(t, fs0, "s0", pool, ex, clk, &baseFixed, nil)
			s1 := openPooled(t, fs1, "s1", pool, ex, clk, &baseFixed, nil)
			s2 := openPooled(t, fs2, "s2", pool, ex, clk, &baseFixed, nil)

			want0 := writeBatchKeys(t, s0, "s0", 0)
			v0 := view(t, s0)
			flush(t, s0)
			ex.RunUntilQuiet()

			want1 := writeBatchKeys(t, s1, "s1", 0)
			v1 := view(t, s1)
			flush(t, s1)
			ex.RunUntilQuiet()

			if got := pool.PinnedMemoryBytes(); got != 2*memSize {
				t.Fatalf("after 2 pins: Pool.PinnedMemoryBytes = %d, want %d", got, 2*memSize)
			}
			if names := tempNames(t, fs0, "s0"); len(names) != 0 {
				t.Fatalf("before spill: s0/tmp = %v, want empty", names)
			}

			// Pinning a third memtable on s2 exceeds 2*memSize and must spill s0's
			// oldest pinned memtable to s0/tmp only.
			want2 := writeBatchKeys(t, s2, "s2", 0)
			v2 := view(t, s2)
			flush(t, s2)
			ex.RunUntilQuiet()

			if got := pool.PinnedMemoryBytes(); got != 2*memSize {
				t.Fatalf("after spill: Pool.PinnedMemoryBytes = %d, want %d", got, 2*memSize)
			}
			if names := tempNames(t, fs0, "s0"); len(names) != 1 {
				t.Fatalf("after spill: s0/tmp = %v, want 1 spilled file", names)
			}
			if len(tempNames(t, fs1, "s1")) != 0 || len(tempNames(t, fs2, "s2")) != 0 {
				t.Fatalf("after spill: s1/tmp=%v s2/tmp=%v, want empty", tempNames(t, fs1, "s1"), tempNames(t, fs2, "s2"))
			}
			st0, st1, st2 := stats(t, s0), stats(t, s1), stats(t, s2)
			if st0.PinnedMemoryBytes != 0 || st0.PinnedDiskBytes == 0 {
				t.Fatalf("s0 stats = %+v, want memory=0 disk>0", st0)
			}
			if st1.PinnedMemoryBytes != memSize || st2.PinnedMemoryBytes != memSize {
				t.Fatalf("s1=%d s2=%d pinned memory, want %d each", st1.PinnedMemoryBytes, st2.PinnedMemoryBytes, memSize)
			}

			// Overwrite keys in all three stores and verify SE-2 snapshot isolation.
			writeBatchKeys(t, s0, "s0", 1)
			writeBatchKeys(t, s1, "s1", 1)
			writeBatchKeys(t, s2, "s2", 1)
			flush(t, s0)
			flush(t, s1)
			flush(t, s2)
			ex.RunUntilQuiet()

			checkViewValues(t, v0, want0)
			checkViewValues(t, v1, want1)
			checkViewValues(t, v2, want2)

			for _, v := range []kv.View{v0, v1, v2} {
				if err := v.Close(); err != nil {
					t.Fatal(err)
				}
			}
			ex.RunUntilQuiet()
			if got := pool.PinnedMemoryBytes(); got != 0 {
				t.Fatalf("after releasing views: Pool.PinnedMemoryBytes = %d, want 0", got)
			}
			if names := tempNames(t, fs0, "s0"); len(names) != 0 {
				t.Fatalf("after releasing views: s0/tmp = %v, want empty", names)
			}
		})
	})

	t.Run("disk fault spilling one store tmp does not break sibling stores", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := kv.NewPoolWith(baseFixed)
			ex, clk := sharedExecutor(t)
			t.Cleanup(func() { _ = pool.Close() })

			var failTmp atomic.Bool
			badFS := failTmpFS(&failTmp)
			var badBroken brokenLog
			sBad := openPooled(t, badFS, "bad", pool, ex, clk, &baseFixed, badBroken.on)
			sGood1 := openPooled(t, vfs.NewMem(), "g1", pool, ex, clk, &baseFixed, nil)
			sGood2 := openPooled(t, vfs.NewMem(), "g2", pool, ex, clk, &baseFixed, nil)

			writeBatchKeys(t, sBad, "bad", 0)
			vBad := view(t, sBad)
			flush(t, sBad)
			ex.RunUntilQuiet()

			want1 := writeBatchKeys(t, sGood1, "g1", 0)
			vGood1 := view(t, sGood1)
			flush(t, sGood1)
			ex.RunUntilQuiet()

			// Fault writes to sBad/tmp/, then trigger a cross-store spill from sGood2.
			failTmp.Store(true)
			want2 := writeBatchKeys(t, sGood2, "g2", 0)
			vGood2 := view(t, sGood2)
			flush(t, sGood2)
			ex.RunUntilQuiet()

			badErrs := badBroken.all()
			if len(badErrs) != 1 || !errors.Is(badErrs[0], diskerr.ErrWriteFailed) || !errors.Is(badErrs[0], syscall.EIO) || sBad.Broken() == nil {
				t.Fatalf("sBad break = %v (broken=%v), want ErrWriteFailed+EIO once", badErrs, sBad.Broken())
			}
			if sGood1.Broken() != nil || sGood2.Broken() != nil {
				t.Fatalf("sibling store broke on sBad spill failure: g1=%v g2=%v", sGood1.Broken(), sGood2.Broken())
			}
			checkViewValues(t, vGood1, want1)
			checkViewValues(t, vGood2, want2)
			writeBatchKeys(t, sGood2, "g2", 1)
			flush(t, sGood2)
			ex.RunUntilQuiet()

			_ = vBad.Close()
			if err := vGood1.Close(); err != nil {
				t.Fatal(err)
			}
			if err := vGood2.Close(); err != nil {
				t.Fatal(err)
			}
			if err := sBad.Close(); !errors.Is(err, diskerr.ErrWriteFailed) {
				t.Fatalf("sBad.Close = %v, want ErrWriteFailed", err)
			}
			ex.RunUntilQuiet()
			if got := pool.PinnedMemoryBytes(); got != 0 {
				t.Fatalf("after closing stores and views: Pool.PinnedMemoryBytes = %d, want 0", got)
			}
		})
	})
}

func dataFileNames(t *testing.T, fsys vfs.FS, dir string) []string {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, n := range names {
		if strings.HasSuffix(n, ".data") {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out
}

func copyDirFiles(t *testing.T, srcFS vfs.FS, srcDir string, dstFS vfs.FS, dstDir string) {
	t.Helper()
	if err := dstFS.Mkdir(dstDir); err != nil {
		t.Fatal(err)
	}
	names, err := srcFS.List(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		info, err := srcFS.Stat(path.Join(srcDir, n))
		if err != nil {
			t.Fatal(err)
		}
		if info.IsDir() || strings.EqualFold(n, "lock") {
			continue
		}
		src, err := srcFS.Open(path.Join(srcDir, n))
		if err != nil {
			t.Fatal(err)
		}
		data := make([]byte, info.Size())
		if info.Size() > 0 {
			if _, err := src.ReadAt(data, 0); err != nil {
				t.Fatal(err)
			}
		}
		if err := src.Close(); err != nil {
			t.Fatal(err)
		}
		dst, err := dstFS.Create(path.Join(dstDir, n))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := dst.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := dst.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPoolBlockCacheIsolatesIdenticalFilesAcrossStores(t *testing.T) {
	f := poolTestFixed()
	f.BlockCacheSize = 1 << 20

	// Build a clean flushed store directory and clone its exact files into a
	// second store directory so both hold identical .data SHA-256 filenames.
	mem1, mem2 := vfs.NewMem(), vfs.NewMem()
	ex, v := sharedExecutor(t)
	seed := openPooled(t, mem1, "s1", nil, ex, v, &f, nil)
	var b kv.Batch
	for i := range 20 {
		b.Set(fmt.Appendf(nil, "k%03d", i), fmt.Appendf(nil, "value-%03d", i))
	}
	write(t, seed, &b)
	flush(t, seed)
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	copyDirFiles(t, mem1, "s1", mem2, "s2")

	files1 := dataFileNames(t, mem1, "s1")
	files2 := dataFileNames(t, mem2, "s2")
	if len(files1) == 0 || !slices.Equal(files1, files2) {
		t.Fatalf("stores hold %v and %v, want identical non-empty .data files", files1, files2)
	}

	// Corrupt the first data block of s2's .data file(s) before opening on the
	// shared Pool so s2 has no blocks cached prior to the corruption.
	for _, n := range files2 {
		rw, err := mem2.OpenReadWrite(path.Join("s2", n))
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 1)
		if _, err := rw.ReadAt(buf, 10); err != nil {
			t.Fatal(err)
		}
		buf[0] ^= 0xff
		if _, err := rw.WriteAt(buf, 10); err != nil {
			t.Fatal(err)
		}
		if err := rw.Close(); err != nil {
			t.Fatal(err)
		}
	}

	pool := kv.NewPoolWith(f)
	t.Cleanup(func() { _ = pool.Close() })
	s1 := openPooled(t, mem1, "s1", pool, ex, v, &f, nil)
	var b2Broken brokenLog
	s2 := openPooled(t, mem2, "s2", pool, ex, v, &f, b2Broken.on)

	// Populate the shared block cache with all blocks via s1.
	if err := s1.Scan(nil, nil, func(_, _ []byte) error { return nil }); err != nil {
		t.Fatalf("s1.Scan: %v", err)
	}
	if pool.CacheBytes() == 0 {
		t.Fatal("shared block cache holds 0 bytes after s1.Scan")
	}

	// Reading s2 must not hit s1's cached block; it must detect corruption (SE-6).
	if err := s2.Scan(nil, nil, func(_, _ []byte) error { return nil }); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("s2.Scan on corrupted file = %v, want ErrDataCorrupted (cache must isolate stores)", err)
	}
	ex.RunUntilQuiet()
	if errs := b2Broken.all(); len(errs) != 1 || !errors.Is(errs[0], diskerr.ErrDataCorrupted) || s2.Broken() == nil {
		t.Fatalf("s2 OnBroken = %v (broken=%v), want ErrDataCorrupted once", errs, s2.Broken())
	}

	// s1 stays healthy and continues to return clean values.
	if s1.Broken() != nil {
		t.Fatal("s1 broke after s2 corruption")
	}
	val, ok, err := s1.Get([]byte("k005"))
	if err != nil || !ok || string(val) != "value-005" {
		t.Fatalf("s1.Get after s2 corruption = %q, %t, %v", val, ok, err)
	}
	if err := s2.Close(); !errors.Is(err, diskerr.ErrDataCorrupted) {
		t.Fatalf("s2.Close = %v, want ErrDataCorrupted", err)
	}
}

func TestPoolOptionsAndClosedPool(t *testing.T) {
	pool := kv.NewPool(kv.PoolOptions{MemoryBudget: 4 << 30})
	ex, v := sharedExecutor(t)
	s1 := openPooled(t, vfs.NewMem(), "s1", pool, ex, v, nil, nil)
	if got := s1.Fixed().BlockCacheSize; got != 1<<30 {
		t.Fatalf("BlockCacheSize = %d, want 1 GiB", got)
	}

	// Per-store LSM structural limits remain independent on the same Pool.
	fCustom := base.LoadFixed(0)
	fCustom.MemtableSize = 128 << 10
	fCustom.Level0RunsMax = 12
	fCustom.BlockCacheSize = 1 << 20 // overridden by Pool
	s2 := openPooled(t, vfs.NewMem(), "s2", pool, ex, v, &fCustom, nil)
	if s2.Fixed().MemtableSize != 128<<10 || s2.Fixed().Level0RunsMax != 12 {
		t.Fatalf("s2 structural limits = %+v, want MemtableSize=128KiB Level0RunsMax=12", s2.Fixed())
	}
	if s2.Fixed().BlockCacheSize != 1<<30 {
		t.Fatalf("s2.Fixed().BlockCacheSize = %d, want Pool's 1 GiB", s2.Fixed().BlockCacheSize)
	}

	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	// Idempotent Pool.Close.
	if err := pool.Close(); err != nil {
		t.Fatalf("second Pool.Close = %v, want nil", err)
	}

	if s3, err := kv.Open(vfs.NewMem(), "s3", kv.Options{
		Clock: clock.Real{},
		Group: keyspace.Group,
		Pool:  pool,
	}); err == nil {
		_ = s3.Close()
		t.Fatal("Open with closed Pool succeeded, want error")
	}
}
