package kv_test

import (
	"bytes"
	"maps"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// TestValueBacklogZeroFreeRunUntilQuietNoSpin verifies that with a partly-live
// value file under half referenced, dead value bytes above referenced +
// 8*ValueFileSizeTarget, no frozen memtable, and 0 B free space, RunUntilQuiet
// stops after at most 2 free-space reads without breaking the store.
func TestValueBacklogZeroFreeRunUntilQuietNoSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newSpaceFS(1 << 40)
		var statfsReads int
		orig := fsys.OnStatfs
		fsys.OnStatfs = func(base vfs.FS, path string) (vfs.DiskSpace, error) {
			statfsReads++
			return orig(base, path)
		}
		f := base.LoadFixed(0)
		f.LargeValueThreshold = 256
		f.ValueSplitMin = 1 << 10
		f.ValueFileSizeTarget = 512 << 10 // 8 * 512 KiB = 4 MiB backlog slack
		f.Level0MergeRuns = 2
		f.Level0RunsMax = 4
		f.MemtableSize = 8 << 20
		s, ex, _ := openOwned(t, fsys, f, nil)

		// Write vf1 with 1 live key ("k/0000", 1 KiB) and 1 large overwritten key
		// ("k/0001", 4 MiB) in one value file (more than 4 MiB, above the 2 MiB of
		// free space below).
		liveVal := bytes.Repeat([]byte("a"), 1024)
		deadVal1 := bytes.Repeat([]byte("d"), 4<<20)
		deadVal2 := bytes.Repeat([]byte("e"), 2<<20)
		b1 := &kv.Batch{}
		b1.Set([]byte("k/0000"), liveVal)
		b1.Set([]byte("k/0001"), deadVal1)
		if err := s.Write(b1); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		// Write vf2 (2 MiB dead) so unref exceeds ref + 4 MiB once merged.
		b2 := &kv.Batch{}
		b2.Set([]byte("b/0000"), deadVal2)
		if err := s.Write(b2); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		// Overwrite k/0001 and b/0000 inline (L0 = 3).
		b3 := &kv.Batch{}
		b3.Set([]byte("k/0001"), []byte("x"))
		b3.Set([]byte("b/0000"), []byte("x"))
		if err := s.Write(b3); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		// Add a 4th tiny run so the next flush triggers RowMergeLevel0 (small),
		// pushing unref > ref + 4 MiB, while 2 MiB free blocks RowValueBacklog
		// on vf1 (more than 4 MiB) so RowValueBacklog gives way to the tiny flush.
		b4 := &kv.Batch{}
		b4.Set([]byte("c/0000"), []byte("1"))
		if err := s.Write(b4); err != nil {
			t.Fatal(err)
		}
		if err := s.Flush(); err != nil {
			t.Fatal(err)
		}
		fsys.set(2 << 20)
		b5 := &kv.Batch{}
		b5.Set([]byte("c/0001"), []byte("2"))
		if err := s.Write(b5); err != nil {
			t.Fatal(err)
		}
		if err := s.Freeze(); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if s.Unflushed() {
			t.Fatal("b5 did not flush past RowValueBacklog NoRoom")
		}
		before := stats(t, s)
		if before.ValueGarbageBytes <= 4<<20+1024 {
			t.Fatalf("setup ValueGarbageBytes = %d, want > %d", before.ValueGarbageBytes, 4<<20+1024)
		}
		if before.ValueFiles != 2 {
			t.Fatalf("setup ValueFiles = %d, want 2", before.ValueFiles)
		}
		fsys.set(0)
		statfsReads = 0
		ex.RunUntilQuiet()
		if statfsReads > 2 {
			t.Fatalf("RunUntilQuiet made %d free-space reads at 0 B free, want <= 2", statfsReads)
		}
		if err := s.Broken(); err != nil {
			t.Fatalf("store broke at 0 B free: %v", err)
		}
		after := stats(t, s)
		if after.ValueFiles != before.ValueFiles {
			t.Fatalf("ValueFiles changed from %d to %d at 0 B free", before.ValueFiles, after.ValueFiles)
		}
		// Verify k/0000 is still intact (vf1 was partly live).
		got, ok, err := s.Get([]byte("k/0000"))
		if err != nil || !ok || !bytes.Equal(got, liveVal) {
			t.Fatalf("Get(k/0000) = (%d bytes, %t, %v), want live payload", len(got), ok, err)
		}
	})
}

// TestValueBacklogCloseFlushesWithoutOptionalRows verifies that Close of a
// store with a partly-live value file that RowValueBacklog chooses, and a
// waiting batch, on a disk whose free space holds the flush but not the
// rewrite of that file, returns nil and keeps the batch.
func TestValueBacklogCloseFlushesWithoutOptionalRows(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newEnforcingSpaceFS(1 << 40)
		f := base.LoadFixed(0)
		f.LargeValueThreshold = 256
		f.ValueSplitMin = 1 << 10
		f.ValueFileSizeTarget = 512 << 10 // 8 * 512 KiB = 4 MiB backlog slack
		// The merge of level 0 waits for a fifth run, so no step before Close
		// rewrites a value file.
		f.Level0MergeRuns = 2
		f.Level0RunsMax = 4
		f.MemtableSize = 8 << 20
		s, ex, _ := openOwnedBroken(t, fsys, f, nil)
		write := func(sets map[string][]byte) {
			t.Helper()
			b := &kv.Batch{}
			for _, k := range slices.Sorted(maps.Keys(sets)) {
				b.Set([]byte(k), sets[k])
			}
			if err := s.Write(b); err != nil {
				t.Fatal(err)
			}
		}
		flushed := func(sets map[string][]byte) {
			t.Helper()
			write(sets)
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		// vf1 holds 400 KiB live and 6 MiB that the third flush overwrites.
		live := bytes.Repeat([]byte("a"), 400<<10)
		flushed(map[string][]byte{"k/0000": live, "k/0001": bytes.Repeat([]byte("d"), 6<<20)})
		flushed(map[string][]byte{"b/0000": bytes.Repeat([]byte("e"), 2<<20)})
		flushed(map[string][]byte{"k/0001": []byte("x"), "b/0000": []byte("x")})
		flushed(map[string][]byte{"c/0000": []byte("1")})
		// The flush of the fifth run runs, and the rewrite of vf1 does not fit.
		fsys.set(2 << 20)
		write(map[string][]byte{"c/0001": []byte("2")})
		if err := s.Freeze(); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if s.Unflushed() {
			t.Fatal("the fifth flush did not run")
		}
		if st := stats(t, s); st.ValueFiles != 2 || st.ValueGarbageBytes <= 4<<20+400<<10 {
			t.Fatalf("setup Stats = %+v, want 2 value files and a backlog", st)
		}
		write(map[string][]byte{"c/0002": []byte("3")})
		// The free space holds the flush, and not the 400 KiB that the
		// rewrite copies.
		fsys.set(300 << 10)
		fsys.setEnforce(true)
		if err := s.Close(); err != nil {
			t.Fatalf("Close = %v, want nil: the flush fits", err)
		}
		fsys.setEnforce(false)
		reopened, _, _ := openOwned(t, fsys, f, nil)
		for k, want := range map[string][]byte{"c/0002": []byte("3"), "k/0000": live} {
			if got, ok, err := reopened.Get([]byte(k)); err != nil || !ok || !bytes.Equal(got, want) {
				t.Fatalf("Get(%s) after reopen = (%d bytes, %t, %v), want %d bytes", k, len(got), ok, err, len(want))
			}
		}
	})
}
