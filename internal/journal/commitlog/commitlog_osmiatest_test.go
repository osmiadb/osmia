//go:build osmiatest

package commitlog

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestSegmentRotationScenePort(t *testing.T) {
	before := testport.SceneCount("wal_segment_started")
	c := mustOpen(t, vfs.NewMem(), Options{SegmentSize: 120})
	s := mustShard(t, c, "shard_0")
	for i := 1; i <= 10; i++ {
		appendCommitted(t, s, payload("shard_0", i))
	}
	after := testport.SceneCount("wal_segment_started")
	if after <= before {
		t.Fatalf("wal_segment_started count did not increase: before=%d after=%d", before, after)
	}
}

func TestCommitWithoutFsyncDefectPort(t *testing.T) {
	testport.SetDefect("commit_without_fsync", true)
	defer testport.SetDefect("commit_without_fsync", false)

	rec := vfs.NewRecording(vfs.NewMem())
	c := mustOpen(t, rec, Options{})
	s := mustShard(t, c, "shard_0")
	appendCommitted(t, s, payload("shard_0", 1))
	mustClose(t, c)

	// A LoseUnsynced crash before the last frame's sync loses committed data
	// when commit_without_fsync skips fsync.
	disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	c2 := mustOpen(t, disk, Options{})
	s2 := mustShard(t, c2, "shard_0")
	if got := s2.CommittedLSN(); got != 0 {
		t.Fatalf("with commit_without_fsync, expected LoseUnsynced crash to drop entry, got CommittedLSN=%d", got)
	}
}

func TestIgnoreFailedFsyncDefectPort(t *testing.T) {
	testport.SetDefect("ignore_failed_fsync", true)
	defer testport.SetDefect("ignore_failed_fsync", false)

	f := &faults{}
	c := mustOpen(t, hookFS(vfs.NewMem(), f.hook), Options{})
	s := mustShard(t, c, "shard_0")
	appendCommitted(t, s, payload("shard_0", 1))
	f.arm(opSync, isSegment)
	appendCommitted(t, s, payload("shard_0", 2))
	if got := s.CommittedLSN(); got != 2 {
		t.Fatalf("with ignore_failed_fsync, CommittedLSN = %d, want 2", got)
	}
}

func TestDropsSecondShardDefectPort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		testport.SetDefect("commitlog_drops_second_shard", true)
		defer testport.SetDefect("commitlog_drops_second_shard", false)

		gates := newSyncGates(1)
		mem := vfs.NewMem()
		c := mustOpen(t, hookFS(mem, gates.hook), Options{})
		gates.freeAtEnd(t)
		s0 := mustShard(t, c, "meta")
		s1 := mustShard(t, c, "shard_0")
		appendCommitted(t, s0, payload("meta", 1))
		appendCommitted(t, s1, payload("shard_0", 1))

		gates.arm()
		mustAppend(t, s0, payload("meta", 2))
		<-gates.entered[0]

		// Queue entries for both shards in the same group frame.
		mustAppend(t, s0, payload("meta", 3))
		mustAppend(t, s1, payload("shard_0", 2))
		gates.free(0)

		if err := s0.WaitCommitted(t.Context(), at(3)); err != nil {
			t.Fatal(err)
		}
		if err := s1.WaitCommitted(t.Context(), at(2)); err != nil {
			t.Fatal(err)
		}
		mustClose(t, c)

		// After restart, shard_0's entry 2 was dropped from the frame despite
		// WaitCommitted having returned nil.
		c2 := mustOpen(t, mem, Options{})
		s1Re := mustShard(t, c2, "shard_0")
		if got := s1Re.CommittedLSN(); got != 1 {
			t.Fatalf("with commitlog_drops_second_shard, shard_0 CommittedLSN after restart = %d, want 1", got)
		}
	})
}

// TestOpenWritesAgainAFrameWhoseSyncFailed fails the sync of a frame. The
// operating system then keeps the frame in memory, and takes it as written.
// Open reads the frame and gives it as committed, so a loss of power after
// that must not take it away.
func TestOpenWritesAgainAFrameWhoseSyncFailed(t *testing.T) {
	first := vfs.NewRecording(vfs.NewMem())
	fail := false
	c := mustOpen(t, hookFS(first, func(op, path string) error {
		if !fail || op != opSync {
			return nil
		}
		// The writer keeps the file open under the name that it made it with.
		if err := first.FailSync(strings.TrimSuffix(path, tmpSuffix)); err != nil {
			return err
		}
		return errInjected
	}), Options{})
	s := mustShard(t, c, "shard_0")
	appendCommitted(t, s, payload("shard_0", 1))
	fail = true
	lsn := mustAppend(t, s, payload("shard_0", 2))
	if err := s.WaitCommitted(t.Context(), at(lsn)); err == nil {
		t.Fatal("WaitCommitted returned no error after the sync failed")
	}

	rec, err := first.At(len(first.Ops()))
	if err != nil {
		t.Fatal(err)
	}
	c = mustOpen(t, rec, Options{})
	s = mustShard(t, c, "shard_0")
	if got := s.CommittedLSN(); got != 2 {
		t.Fatalf("CommittedLSN after Open = %d, want 2", got)
	}
	atOnce, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	checkCollected(t, collect(t, mustShard(t, mustOpen(t, atOnce, Options{}), "shard_0"), 0), 0, payloads("shard_0", 1, 2))
	appendCommitted(t, s, payload("shard_0", 3))
	mustClose(t, c)

	disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	c = mustOpen(t, disk, Options{})
	checkCollected(t, collect(t, mustShard(t, c, "shard_0"), 0), 0, payloads("shard_0", 1, 3))
}

// TestOpenAndSeedSyncParentForNonCanonicalDirSpellings verifies that Open and
// Seed clean dir before syncing its parent so trailing-slash and trailing-dot
// spellings make /srv/wal and its committed entries durable across power loss.
func TestOpenAndSeedSyncParentForNonCanonicalDirSpellings(t *testing.T) {
	spellings := []struct {
		name string
		dir  string
	}{
		{name: "clean", dir: "/srv/wal"},
		{name: "trailing_slash", dir: "/srv/wal/"},
		{name: "trailing_dot", dir: "/srv/wal/."},
	}
	for _, existing := range []bool{false, true} {
		mode := "fresh"
		if existing {
			mode = "unsynced_existing"
		}
		for _, sp := range spellings {
			t.Run("open/"+mode+"/"+sp.name, func(t *testing.T) {
				start := vfs.NewMem()
				if err := start.Mkdir("/srv"); err != nil {
					t.Fatal(err)
				}
				rec := vfs.NewRecording(start)
				if existing {
					if err := rec.Mkdir("/srv/wal"); err != nil {
						t.Fatal(err)
					}
				}
				c, err := Open(rec, sp.dir, Options{Gate: gate.New(gate.Config{})})
				if err != nil {
					t.Fatalf("Open(%q): %v", sp.dir, err)
				}
				s := mustShard(t, c, "shard_0")
				appendCommitted(t, s, payload("shard_0", 1))
				mustClose(t, c)

				disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := disk.Stat("/srv/wal"); err != nil {
					t.Fatalf("after power loss, /srv/wal: %v", err)
				}
				c2, err := Open(disk, sp.dir, Options{Gate: gate.New(gate.Config{})})
				if err != nil {
					t.Fatalf("reopen(%q): %v", sp.dir, err)
				}
				defer mustClose(t, c2)
				checkCollected(t, collect(t, mustShard(t, c2, "shard_0"), 0), 0, payloads("shard_0", 1, 1))
			})
		}
	}
	t.Run("seed/unsynced_existing/trailing_slash", func(t *testing.T) {
		start := vfs.NewMem()
		if err := start.Mkdir("/srv"); err != nil {
			t.Fatal(err)
		}
		rec := vfs.NewRecording(start)
		if err := rec.Mkdir("/srv/wal"); err != nil {
			t.Fatal(err)
		}
		if err := Seed(rec, "/srv/wal/", []SeedShard{{ShardID: "shard_0", AppliedLSN: 3}}); err != nil {
			t.Fatalf("Seed(/srv/wal/): %v", err)
		}
		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := disk.Stat("/srv/wal"); err != nil {
			t.Fatalf("after power loss, /srv/wal: %v", err)
		}
		c, err := Open(disk, "/srv/wal/", Options{Gate: gate.New(gate.Config{})})
		if err != nil {
			t.Fatalf("Open after Seed: %v", err)
		}
		defer mustClose(t, c)
		if got := mustShard(t, c, "shard_0").CommittedLSN(); got != 3 {
			t.Fatalf("CommittedLSN = %d, want 3", got)
		}
	})
	t.Run("makeDir/skips_parent_sync_at_root_and_dot", func(t *testing.T) {
		for _, rootDir := range []string{"/", "."} {
			mem := vfs.NewMem()
			fsys := hookFS(mem, func(op, path string) error {
				if op == opSyncDir {
					return errInjected
				}
				return nil
			})
			if err := makeDir(fsys, rootDir); err != nil {
				t.Fatalf("makeDir(%q) = %v, want nil without syncing itself", rootDir, err)
			}
		}
	})
}

func TestSecondSegmentBetweenCutAndCheckpointedCrashRecovery(t *testing.T) {
	t.Run("full_segment", func(t *testing.T) {
		rec := vfs.NewRecording(vfs.NewMem())
		c := mustOpen(t, rec, Options{SegmentSize: 1})
		s0 := mustShard(t, c, "shard_0")
		appendCommitted(t, s0, payload("s0", 1))
		if err := c.Cut(); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		// Fill the post-cut segment and force a second new segment before Checkpointed.
		appendCommitted(t, s0, payload("s0", 2))
		appendCommitted(t, s0, payload("s0", 3))
		wantPending := c.PendingBytes() - int64(len(sealOneEntryFrame(1, 1, payload("s0", 1))))
		if err := s0.Checkpointed(1); err != nil {
			t.Fatalf("Checkpointed(1): %v", err)
		}
		if got := c.PendingBytes(); got != wantPending {
			t.Fatalf("PendingBytes before crash = %d, want %d", got, wantPending)
		}
		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatalf("Crash: %v", err)
		}
		_ = c.Close()

		re := mustOpen(t, disk, Options{SegmentSize: 1})
		defer mustClose(t, re)
		if got := re.PendingBytes(); got != wantPending {
			t.Fatalf("PendingBytes after crash = %d, want %d", got, wantPending)
		}
		rs0 := mustShard(t, re, "shard_0")
		if got := rs0.CommittedLSN(); got != 3 {
			t.Fatalf("s0 CommittedLSN after crash = %d, want 3", got)
		}
		if _, err := tryCollect(t, rs0, 0); !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("s0 Run from 0 (< checkpoint 1) = %v, want ErrDataCorrupted", err)
		}
		checkCollected(t, collect(t, rs0, 1), 1, payloads("s0", 2, 3))
	})

	t.Run("new_shard", func(t *testing.T) {
		rec := vfs.NewRecording(vfs.NewMem())
		c := mustOpen(t, rec, Options{SegmentSize: 1 << 20})
		s0 := mustShard(t, c, "shard_0")
		appendCommitted(t, s0, payload("s0", 1))
		if err := c.Cut(); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		// Introduce a new shard after Cut so a second segment starts before Checkpointed.
		s1 := mustShard(t, c, "shard_1")
		appendCommitted(t, s1, payload("s1", 1))
		wantPending := int64(len(sealOneEntryFrame(2, 1, payload("s1", 1))))
		if err := s0.Checkpointed(1); err != nil {
			t.Fatalf("Checkpointed(1): %v", err)
		}
		if got := c.PendingBytes(); got != wantPending {
			t.Fatalf("PendingBytes before crash = %d, want %d", got, wantPending)
		}
		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatalf("Crash: %v", err)
		}
		_ = c.Close()

		re := mustOpen(t, disk, Options{SegmentSize: 1 << 20})
		defer mustClose(t, re)
		if got := re.PendingBytes(); got != wantPending {
			t.Fatalf("PendingBytes after crash = %d, want %d", got, wantPending)
		}
		rs0 := mustShard(t, re, "shard_0")
		rs1 := mustShard(t, re, "shard_1")
		if rs0.CommittedLSN() != 1 || rs1.CommittedLSN() != 1 {
			t.Fatalf("CommittedLSN after crash = (s0:%d s1:%d), want (1 1)", rs0.CommittedLSN(), rs1.CommittedLSN())
		}
		if _, err := tryCollect(t, rs0, 0); !errors.Is(err, journal.ErrDataCorrupted) {
			t.Fatalf("s0 Run from 0 (< checkpoint 1) = %v, want ErrDataCorrupted", err)
		}
		checkCollected(t, collect(t, rs1, 0), 0, payloads("s1", 1, 1))
	})
}
