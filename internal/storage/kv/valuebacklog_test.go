package kv_test

import (
	"bytes"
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
		// ("k/0001", 4 MiB) in one value file (> 2 MiB free space below).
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
		// Write vf2 (70 KiB dead) so unref exceeds ref + 64 KiB once merged.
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
		// pushing unref > ref + 64 KiB, while 16 KiB free blocks RowValueBacklog
		// on vf1 (~32 KiB) so RowValueBacklog gives way to the tiny flush.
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
