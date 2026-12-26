package kv_test

import (
	"bytes"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// TestDenseLevel0NoRoomDoesNotSpin verifies Guard 1: with 1 level-0 run of
// delete marks over a lower level, 0 B free space, and the virtual clock
// standing, RunUntilQuiet finishes after <= 2 free-space reads, performs at
// most 1 extra read per RoomRetryInterval, and completes the merge within 1 s
// once free space returns with no other store call.
func TestDenseLevel0NoRoomDoesNotSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		var reads atomic.Int64
		orig := fsys.OnStatfs
		fsys.OnStatfs = func(base vfs.FS, path string) (vfs.DiskSpace, error) {
			reads.Add(1)
			return orig(base, path)
		}

		f := base.LoadFixed(0)
		f.MemtableSize = 1 << 30
		f.DataFileSizeTarget = 16 << 20
		f.Level0RunsMax = 4
		f.Level0MergeRuns = 2
		f.BackgroundSpeed = 32 << 20

		s, ex, v := openOwned(t, fsys, f, nil)

		// Write 100 rows of 8 KiB (~800 KiB), flush twice or write 2 batches to
		// push them into level 6 via Level0MergeRuns = 2.
		payload := bytes.Repeat([]byte("v"), 8192)
		b := &kv.Batch{}
		for i := range 100 {
			b.Set(fmt.Appendf(nil, "k%04d", i), payload)
		}
		if err := s.Write(b); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		b2 := &kv.Batch{}
		b2.Set([]byte("z-keep"), []byte("ok"))
		if err := s.Write(b2); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		backgroundtest.RunFor(t, ex, v, time.Second)
		if st, err := s.Stats(); err != nil || st.Level0Runs != 0 {
			t.Fatalf("expected setup merge to clear L0, Stats = (%+v, %v)", st, err)
		}

		// Now write 1 level-0 run of delete marks hiding all 100 rows, while
		// disk has 0 B free space.
		delBatch := &kv.Batch{}
		for i := range 100 {
			delBatch.Delete(fmt.Appendf(nil, "k%04d", i))
		}
		if err := s.Write(delBatch); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		if st, err := s.Stats(); err != nil || st.Level0Runs != 1 {
			t.Fatalf("expected exactly 1 L0 run before no-room check, Stats = (%+v, %v)", st, err)
		}
		fsys.set(0)
		reads.Store(0)
		// Advance past the flush pace so the task reaches the dense step.
		if _, err := v.Advance(storagefixed.RoomRetryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		initialReads := reads.Load()
		if initialReads > 2 {
			t.Fatalf("RunUntilQuiet with 0 B free space made %d free-space reads, want <= 2", initialReads)
		}

		// Two RoomRetryInterval ticks: at most 1 extra read per interval.
		for tick := 1; tick <= 2; tick++ {
			before := reads.Load()
			if _, err := v.Advance(storagefixed.RoomRetryInterval); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if delta := reads.Load() - before; delta > 1 {
				t.Fatalf("tick %d made %d free-space reads, want <= 1", tick, delta)
			}
		}

		// Restore free space and advance by 1 s with no other call on the store.
		fsys.set(1 << 40)
		if _, err := v.Advance(storagefixed.RoomRetryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if st, err := s.Stats(); err != nil || st.Level0Runs != 0 {
			t.Fatalf("after free space returned, Stats = (%+v, %v), want Level0Runs=0 (dense merge should have run)", st, err)
		}
		if _, found, err := s.Get([]byte("k0000")); err != nil || found {
			t.Fatalf("Get(k0000) = (%t, %v), want (false, nil)", found, err)
		}
	})
}

// TestDenseSmallThresholdStepChoice checks that dense level-0 reclamation runs
// on small test thresholds as well (verifying step choice, not byte ratio).
func TestDenseSmallThresholdStepChoice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := ownerFixed()
		f.Level0MergeRuns = 2
		f.Level0RunsMax = 4
		s, ex, v := openOwned(t, newSpaceFS(1<<40), f, nil)

		payload := bytes.Repeat([]byte("p"), 1024)
		b := &kv.Batch{}
		for i := range 20 {
			b.Set(fmt.Appendf(nil, "k%03d", i), payload)
		}
		if err := s.Write(b); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		b2 := &kv.Batch{}
		b2.Set([]byte("z"), []byte("1"))
		if err := s.Write(b2); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		backgroundtest.RunFor(t, ex, v, time.Second)
		if st, err := s.Stats(); err != nil || st.Level0Runs != 0 {
			t.Fatalf("expected setup merge to clear L0, Stats = (%+v, %v)", st, err)
		}

		delBatch := &kv.Batch{}
		for i := range 20 {
			delBatch.Delete(fmt.Appendf(nil, "k%03d", i))
		}
		if err := s.Write(delBatch); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		backgroundtest.RunFor(t, ex, v, time.Second)
		if st, err := s.Stats(); err != nil || st.Level0Runs != 0 {
			t.Fatalf("expected dense level-0 merge to clear L0, Stats = (%+v, %v)", st, err)
		}
		if _, found, err := s.Get([]byte("k000")); err != nil || found {
			t.Fatalf("Get(k000) = (%t, %v), want (false, nil)", found, err)
		}
	})
}
