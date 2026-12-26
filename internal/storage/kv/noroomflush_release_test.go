//go:build !osmiatest && !race

package kv_test

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// enforcingSpaceFS enforces real syscall.ENOSPC on file writes that exceed its
// remaining free space when enforce is on. Removed files are not credited back
// so concurrent free space stays pinned at the test budget.
type enforcingSpaceFS struct {
	vfstest.HookFS
	mu      sync.Mutex
	avail   uint64
	enforce bool
}

func newEnforcingSpaceFS(avail uint64) *enforcingSpaceFS {
	s := &enforcingSpaceFS{avail: avail}
	s.HookFS = vfstest.HookFS{
		Base:     vfs.NewMem(),
		OnStatfs: s.statfs,
		OnCreate: s.create,
	}
	return s
}

func (s *enforcingSpaceFS) statfs(vfs.FS, string) (vfs.DiskSpace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return vfs.DiskSpace{Total: 1 << 40, Avail: s.avail}, nil
}

func (s *enforcingSpaceFS) create(base vfs.FS, name string) (vfs.File, error) {
	f, err := base.Create(name)
	if err != nil {
		return nil, err
	}
	return &vfstest.HookFile{
		Base: f,
		OnWrite: func(bf vfs.File, p []byte) (int, error) {
			s.mu.Lock()
			if s.enforce && uint64(len(p)) > s.avail {
				s.mu.Unlock()
				return 0, syscall.ENOSPC
			}
			enforce := s.enforce
			s.mu.Unlock()
			n, err := bf.Write(p)
			if enforce && n > 0 {
				s.mu.Lock()
				s.avail -= min(s.avail, uint64(n))
				s.mu.Unlock()
			}
			return n, err
		},
	}, nil
}

func (s *enforcingSpaceFS) set(avail uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.avail = avail
}

func (s *enforcingSpaceFS) setEnforce(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.enforce = on
}

func kvValueDiskBytes(t *testing.T, fsys vfs.FS, dir string) uint64 {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	var total uint64
	for _, name := range names {
		if !strings.HasSuffix(name, ".value") {
			continue
		}
		fi, err := fsys.Stat(dir + "/" + name)
		if err != nil {
			t.Fatal(err)
		}
		total += uint64(fi.Size())
	}
	return total
}

func stageFourLargeRuns(t *testing.T, s *kv.EngineStore, keysA, keysB, inlineSize, bigKeysA, bigKeysB, bigSize int) {
	t.Helper()
	inlinePayload := bytes.Repeat([]byte("r"), inlineSize)
	bigPayload := bytes.Repeat([]byte("v"), bigSize)
	for r := range 4 {
		b := &kv.Batch{}
		for i := range keysA {
			b.Set(fmt.Appendf(nil, "a/%04d/r%d", i, r), inlinePayload)
		}
		for i := range bigKeysA {
			b.Set(fmt.Appendf(nil, "a/v/%03d/r%d", i, r), bigPayload)
		}
		for i := range keysB {
			b.Set(fmt.Appendf(nil, "b/%04d/r%d", i, r), inlinePayload)
		}
		for i := range bigKeysB {
			b.Set(fmt.Appendf(nil, "b/v/%03d/r%d", i, r), bigPayload)
		}
		if err := s.Write(b); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
	}
}

func awaitDiskBytesZero(t *testing.T, fsys vfs.FS, advance func(time.Duration), runQuiet func(), limit time.Duration) time.Duration {
	t.Helper()
	var elapsed time.Duration
	for elapsed < limit {
		runQuiet()
		if disk := kvDiskBytes(t, fsys, "kv"); disk == 0 {
			return elapsed
		}
		advance(time.Second)
		elapsed += time.Second
	}
	runQuiet()
	if disk := kvDiskBytes(t, fsys, "kv"); disk != 0 {
		t.Fatalf("after %s, disk still holds %d bytes, want 0", limit, disk)
	}
	return elapsed
}

// TestNoRoomFlushReclaimsRangeDeletion stages 4 level-0 runs (~489 MiB) at
// product thresholds and verifies that a frozen memtable holding a full range
// deletion reclaims all data and value files to 0 B within 1 virtual minute at
// 12 MiB and 24 MiB free space, including across store close/reopen
// mid-reclaim.
func TestNoRoomFlushReclaimsRangeDeletion(t *testing.T) {
	const (
		keysA      = 3500
		keysB      = 3500
		inlineSize = 16000 // < 16 KiB LargeValueThreshold (inline in .data)
		bigKeysA   = 32
		bigKeysB   = 32
		bigSize    = 256 << 10
	)
	for _, tc := range []struct {
		name   string
		free   uint64
		reopen bool
	}{
		{name: "12 MiB free full reclaim", free: 12 << 20, reopen: false},
		{name: "24 MiB free reopen mid-reclaim", free: 24 << 20, reopen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				fsys := newSpaceFS(1 << 40)
				f := base.LoadFixed(0)
				s, ex, v := openOwned(t, fsys, f, nil)
				stageFourLargeRuns(t, s, keysA, keysB, inlineSize, bigKeysA, bigKeysB, bigSize)
				if st := stats(t, s); st.Level0Runs != 4 || st.ValueFiles == 0 {
					t.Fatalf("setup stats = %+v, want 4 level-0 runs and value files", st)
				}
				startDisk := kvDiskBytes(t, fsys, "kv")
				if startDisk < 480<<20 {
					t.Fatalf("setup disk = %d bytes, want >= %d", startDisk, uint64(480<<20))
				}

				fsys.set(tc.free)
				if !tc.reopen {
					b := &kv.Batch{}
					b.DeleteRange([]byte("a/"), []byte("c/"))
					if err := s.Write(b); err != nil {
						t.Fatal(err)
					}
					if err := s.Freeze(); err != nil {
						t.Fatal(err)
					}
					elapsed := awaitDiskBytesZero(t, fsys, func(d time.Duration) {
						if _, err := v.Advance(d); err != nil {
							t.Fatal(err)
						}
					}, func() { ex.RunUntilQuiet() }, time.Minute)
					if got := stats(t, s).StepBytes[1]; got != 0 {
						t.Fatalf("expected no level-0 merge under %d B free, got %d bytes", tc.free, got)
					}
					t.Logf("reclaimed to 0 B in %s", elapsed)
					return
				}

				// First range deletion removes prefix "a/" (~half), keeping 4
				// narrowed runs (~232 MiB) still too large for mergeLevel0.
				b1 := &kv.Batch{}
				b1.DeleteRange([]byte("a/"), []byte("b/"))
				if err := s.Write(b1); err != nil {
					t.Fatal(err)
				}
				if err := s.Freeze(); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				midDisk := kvDiskBytes(t, fsys, "kv")
				if midDisk >= startDisk || midDisk < 200<<20 || midDisk >= 350<<20 {
					t.Fatalf("mid-reclaim disk = %d bytes (start=%d), want between 200 MiB and 350 MiB", midDisk, startDisk)
				}
				if st := stats(t, s); st.Level0Runs != 4 || st.StepBytes[1] != 0 {
					t.Fatalf("mid-reclaim stats = %+v, want Level0Runs=4 and no level-0 merge", st)
				}
				if err := s.Close(); err != nil {
					t.Fatalf("Close mid-reclaim: %v", err)
				}

				s2, ex2, v2 := openOwned(t, fsys, f, nil)
				if st := stats(t, s2); st.Level0Runs != 4 {
					t.Fatalf("after reopen, level-0 runs = %d, want 4", st.Level0Runs)
				}
				b2 := &kv.Batch{}
				b2.DeleteRange([]byte("a/"), []byte("c/"))
				if err := s2.Write(b2); err != nil {
					t.Fatal(err)
				}
				if err := s2.Freeze(); err != nil {
					t.Fatal(err)
				}
				elapsed := awaitDiskBytesZero(t, fsys, func(d time.Duration) {
					if _, err := v2.Advance(d); err != nil {
						t.Fatal(err)
					}
				}, func() { ex2.RunUntilQuiet() }, time.Minute)
				if got := stats(t, s2).StepBytes[1]; got != 0 {
					t.Fatalf("expected no level-0 merge after reopen under %d B free, got %d bytes", tc.free, got)
				}
				t.Logf("reclaimed after reopen to 0 B in %s", elapsed)
			})
		})
	}
}

// TestDeadValueFilesReclaimedWithManifestFreeSpace verifies at product
// thresholds that 256 MiB of unreferenced value files are kept without error
// at 0 B free (real ENOSPC enforcement) and deleted with only 4 KiB free both
// when level 0 has fewer than 2 runs (RowValue) and at 20 h with 2 level-0 runs
// when RowUrgent selects value files stamped by a range deletion.
func TestDeadValueFilesReclaimedWithManifestFreeSpace(t *testing.T) {
	const (
		numKeys      = 1024
		valueSize    = 256 << 10
		manifestFree = 4 << 10
	)
	payload := bytes.Repeat([]byte("d"), valueSize)

	t.Run("fewer than 2 level-0 runs", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fsys := newEnforcingSpaceFS(1 << 40)
			f := base.LoadFixed(0)
			var broken atomic.Pointer[error]
			s, ex, v := openOwned(t, fsys, f, func(err error) { broken.Store(&err) })

			b1 := &kv.Batch{}
			for i := range numKeys {
				b1.Set(fmt.Appendf(nil, "a/%04d", i), payload)
			}
			if err := s.Write(b1); err != nil {
				t.Fatal(err)
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			b2 := &kv.Batch{}
			for i := range numKeys {
				b2.Set(fmt.Appendf(nil, "a/%04d", i), []byte("x"))
			}
			if err := s.Write(b2); err != nil {
				t.Fatal(err)
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			// Advance in 100 ms steps until mergeLevel0 drops L0 to 0 while
			// its post-step pace keeps the 4 dead value files on disk.
			merged := false
			for range 100 {
				ex.RunUntilQuiet()
				if st := stats(t, s); st.Level0Runs == 0 {
					merged = true
					break
				}
				if _, err := v.Advance(100 * time.Millisecond); err != nil {
					t.Fatal(err)
				}
			}
			if !merged {
				t.Fatalf("mergeLevel0 did not run; stats=%+v", stats(t, s))
			}
			if st := stats(t, s); st.Level0Runs >= 2 || st.ValueFiles == 0 {
				t.Fatalf("before free-space check, stats = %+v, want Level0Runs < 2 and dead value files", st)
			}
			if got := kvValueDiskBytes(t, fsys, "kv"); got < 256<<20 {
				t.Fatalf("before free-space check, value bytes = %d, want >= %d", got, uint64(256<<20))
			}

			// At 0 B free with real ENOSPC enforcement, no manifest switch runs and the engine stays healthy.
			fsys.setEnforce(true)
			fsys.set(0)
			backgroundtest.RunFor(t, ex, v, time.Minute)
			if err := s.Broken(); err != nil || broken.Load() != nil {
				t.Fatalf("at 0 B free, store broke: s.Broken=%v callback=%v", err, broken.Load())
			}
			if st := stats(t, s); st.ValueFiles != 4 {
				t.Fatalf("at 0 B free, ValueFiles = %d, want 4", st.ValueFiles)
			}

			// With only 4 KiB free (manifest size, far below 256 MiB), all 4 dead value files are reclaimed.
			fsys.set(manifestFree)
			backgroundtest.RunFor(t, ex, v, time.Minute)
			if err := s.Broken(); err != nil || broken.Load() != nil {
				t.Fatalf("at 4 KiB free, store broke: s.Broken=%v callback=%v", err, broken.Load())
			}
			if got := kvValueDiskBytes(t, fsys, "kv"); got != 0 {
				t.Fatalf("after 1 m at 4 KiB free, value bytes = %d, want 0 (stats=%+v)", got, stats(t, s))
			}
			if st := stats(t, s); st.ValueFiles != 0 {
				t.Fatalf("after 1 m at 4 KiB free, ValueFiles = %d, want 0", st.ValueFiles)
			}
		})
	})

	t.Run("20h RowUrgent with 2 level-0 runs", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			fsys := newEnforcingSpaceFS(1 << 40)
			f := base.LoadFixed(0)
			var broken atomic.Pointer[error]
			s, ex, v := openOwned(t, fsys, f, func(err error) { broken.Store(&err) })

			b1 := &kv.Batch{}
			for i := range numKeys {
				b1.Set(fmt.Appendf(nil, "a/%04d", i), payload)
			}
			if err := s.Write(b1); err != nil {
				t.Fatal(err)
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			// Overwrite every key so 0 values remain live, and partially touch
			// each 64 MiB value file with a 1-key range deletion so all 4
			// value files carry RangeDeleted after mergeLevel0 rewrites the
			// data file cleanly.
			b2 := &kv.Batch{}
			for _, start := range []int{0, 256, 512, 768} {
				b2.DeleteRange(fmt.Appendf(nil, "a/%04d", start), fmt.Appendf(nil, "a/%04d", start+1))
			}
			for i := range numKeys {
				b2.Set(fmt.Appendf(nil, "a/%04d", i), []byte("x"))
			}
			if err := s.Write(b2); err != nil {
				t.Fatal(err)
			}
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
			merged := false
			for range 100 {
				ex.RunUntilQuiet()
				if st := stats(t, s); st.Level0Runs == 0 {
					merged = true
					break
				}
				if _, err := v.Advance(100 * time.Millisecond); err != nil {
					t.Fatal(err)
				}
			}
			if !merged {
				t.Fatalf("mergeLevel0 did not run; stats=%+v", stats(t, s))
			}
			// Stage 2 unrelated runs so RowMergeLevel0 sits ahead of RowValue.
			for i := range 2 {
				b := &kv.Batch{}
				b.Set(fmt.Appendf(nil, "z/%d", i), []byte("keep"))
				if err := s.Write(b); err != nil {
					t.Fatal(err)
				}
				if err := s.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			fsys.setEnforce(true)
			fsys.set(0)
			st := stats(t, s)
			if st.Level0Runs != 2 || st.ValueFiles != 4 || st.DeletedDataFiles != 4 {
				t.Fatalf("before 20h urgent check, stats = %+v, want Level0Runs=2 ValueFiles=4 DeletedDataFiles=4", st)
			}
			if got := kvValueDiskBytes(t, fsys, "kv"); got < 256<<20 {
				t.Fatalf("before 20h urgent check, value bytes = %d, want >= %d", got, uint64(256<<20))
			}

			// At 0 B free with real ENOSPC enforcement, RowUrgent reports NoRoom cleanly without breaking the store.
			backgroundtest.RunFor(t, ex, v, f.RewriteUrgentAge+time.Minute)
			if err := s.Broken(); err != nil || broken.Load() != nil {
				t.Fatalf("at 20h with 0 B free, store broke: s.Broken=%v callback=%v", err, broken.Load())
			}
			if st := stats(t, s); st.ValueFiles != 4 {
				t.Fatalf("at 20h with 0 B free, ValueFiles = %d, want 4", st.ValueFiles)
			}

			// With only 4 KiB free, all 4 urgent dead value files are reclaimed.
			fsys.set(manifestFree)
			backgroundtest.RunFor(t, ex, v, time.Minute)
			if err := s.Broken(); err != nil || broken.Load() != nil {
				t.Fatalf("at 20h with 4 KiB free, store broke: s.Broken=%v callback=%v", err, broken.Load())
			}
			if got := kvValueDiskBytes(t, fsys, "kv"); got != 0 {
				t.Fatalf("at 20h with 4 KiB free, value bytes = %d, want 0 (stats=%+v)", got, stats(t, s))
			}
			st = stats(t, s)
			if st.ValueFiles != 0 || st.Level0Runs != 2 {
				t.Fatalf("at 20h with 4 KiB free, stats = %+v, want ValueFiles=0 Level0Runs=2", st)
			}
		})
	})
}

// TestNoRoomFlushRecoveryMergesLevel0Back verifies that after fallback flushes
// push level 0 past Level0RunsMax (4) under low free space, restoring free
// space merges level 0 back to <= Level0RunsMax runs and lowers StepBytesMax.
func TestNoRoomFlushRecoveryMergesLevel0Back(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		f := base.LoadFixed(0)
		s, ex, v := openOwned(t, fsys, f, nil)
		stageFourLargeRuns(t, s, 1000, 0, 16000, 0, 0, 0)
		if st := stats(t, s); st.Level0Runs != 4 {
			t.Fatalf("setup left %d level-0 runs, want 4", st.Level0Runs)
		}

		// Each run is ~16 MB inline (~61 MiB total), so mergeLevel0 lacks
		// room at 24 MiB free while small fallback flushes fit.
		fsys.set(24 << 20)
		for i := range 2 {
			b := &kv.Batch{}
			b.Set(fmt.Appendf(nil, "extra/%d", i), []byte("v"))
			if err := s.Write(b); err != nil {
				t.Fatal(err)
			}
			if err := s.Freeze(); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		if st := stats(t, s); st.Level0Runs != 6 || st.StepBytes[1] != 0 {
			t.Fatalf("after 2 fallback flushes, stats = %+v, want Level0Runs=6 and no level-0 merge", st)
		}
		fsys.set(1 << 40)
		backgroundtest.RunFor(t, ex, v, time.Minute)
		st := stats(t, s)
		if st.Level0Runs > int(f.Level0RunsMax) || st.StepBytes[1] == 0 {
			t.Fatalf("after free space returned, stats = %+v, want Level0Runs <= %d and level-0 merge bytes > 0", st, f.Level0RunsMax)
		}
	})
}
