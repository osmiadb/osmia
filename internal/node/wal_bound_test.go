package node

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

func TestWALRecoveryAfterFlushWithoutCheckpointedZeroWrites(t *testing.T) {
	h, _, _ := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	vc := clock.NewVirtual(clock.Real{})
	vc.Freeze()
	opts := Options{FS: vfs.OS{}, Dir: dir, Clock: vc, Stop: h.Stop, SegmentSize: 1}

	n, err := Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("Open 1: %v", err)
	}
	entries, _ := sizedEntries(t, 10)
	applyEach(t, n, entries)
	before := walFiles(t, filepath.Join(dir, WALDir))
	if len(before) < 2 {
		t.Fatalf("expected >= 2 WAL segments before crash, got %v", before)
	}
	// Simulate Window 1 crash: flush State Machine directly without calling
	// ShardLog.Checkpointed, then close without checkpointing the WAL.
	fl, err := n.global.machine.Freeze()
	if err != nil {
		t.Fatalf("Freeze global machine: %v", err)
	}
	if err := fl.Wait(); err != nil {
		t.Fatalf("Wait global flush: %v", err)
	}
	if err := n.Close(t.Context(), false); err != nil {
		t.Fatalf("Close(false): %v", err)
	}

	// Reopen with zero new writes: startup recovery checkpoint must report the
	// flushed CheckpointLSN to the Journal and reclaim old WAL segments.
	n, err = Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("Open 2: %v", err)
	}
	n.o.Executor.RunUntilQuiet()
	if got := n.cluster.PendingBytes(); got != 0 {
		t.Fatalf("after zero-write startup recovery, PendingBytes = %d, want 0", got)
	}
	after := walFiles(t, filepath.Join(dir, WALDir))
	if len(after) == 0 || after[0] <= before[0] {
		t.Fatalf("expected WAL segments reclaimed after zero-write recovery, before=%v after=%v", before, after)
	}
	if err := n.Close(t.Context(), false); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
}

func TestWALBoundAcrossShortCrashLoopsCrossingOneHour(t *testing.T) {
	h, _, _ := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	vc := clock.NewVirtual(clock.Real{})
	vc.Freeze()
	opts := Options{FS: vfs.OS{}, Dir: dir, Clock: vc, Stop: h.Stop, SegmentSize: 1}

	n, err := Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("Open initial: %v", err)
	}
	entries, _ := sizedEntries(t, 10)
	applyEach(t, n, entries)
	before := walFiles(t, filepath.Join(dir, WALDir))
	if len(before) < 2 {
		t.Fatalf("expected >= 2 WAL segments, got %v", before)
	}
	if err := n.Close(t.Context(), false); err != nil {
		t.Fatalf("Close initial: %v", err)
	}

	// Four restarts of 20m each, under checkpointTime and over 1h together,
	// with zero post-restart writes.
	const uptime = checkpointTime - 5*time.Minute
	for i := range 4 {
		n, err = Open(withExecutor(t, opts))
		if err != nil {
			t.Fatalf("Open restart %d: %v", i, err)
		}
		if _, err := vc.Advance(uptime); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()
		if got := n.uptime.Now(); got < time.Duration(i+1)*uptime {
			t.Fatalf("restart %d: cumulative uptime = %s, want >= %s", i, got, time.Duration(i+1)*uptime)
		}
		if got := n.cluster.PendingBytes(); got != 0 {
			t.Fatalf("restart %d: PendingBytes = %d, want 0", i, got)
		}
		if err := n.Close(t.Context(), false); err != nil {
			t.Fatalf("Close restart %d: %v", i, err)
		}
	}
	after := walFiles(t, filepath.Join(dir, WALDir))
	if len(after) == 0 || after[0] <= before[0] {
		t.Fatalf("expected WAL segments reclaimed within 1h crash loops: before=%v after=%v", before, after)
	}
}
