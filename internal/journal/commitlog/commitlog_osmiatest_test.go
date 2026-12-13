//go:build osmiatest

package commitlog

import (
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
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
	c := mustOpen(t, &hookFS{FS: vfs.NewMem(), hook: f.hook}, Options{})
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
		c := mustOpen(t, &hookFS{FS: mem, hook: gates.hook}, Options{})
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
