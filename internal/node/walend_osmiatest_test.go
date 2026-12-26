//go:build osmiatest

package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// stopBackground stops the runs of the Journals of n, and closes the
// checkpoint task, the steps of the Columnar Store, and the periodic tasks,
// as Close does before its checkpoint, so that only the test calls the State
// Machines.
func stopBackground(t *testing.T, n *Node) {
	t.Helper()
	for _, sh := range n.shards {
		if err := sh.run.stage.Stop(); !errors.Is(err, context.Canceled) {
			t.Fatalf("the journal of shard %q stopped with %v, want %v", sh.id, err, context.Canceled)
		}
	}
	if err := errors.Join(n.checkpointer.Close(), n.columnar.Close(), n.diskMon.Close(), n.histPool.Close(), n.uptime.Close(), n.tokenUsage.Close()); err != nil {
		t.Fatal(err)
	}
}

// closeStopped closes the parts of a node whose run loops the test stopped,
// as Close does after it stopped them.
func closeStopped(t *testing.T, n *Node) {
	t.Helper()
	for _, sh := range n.shards {
		if err := sh.log.Close(); err != nil {
			t.Errorf("close shard %q journal: %v", sh.id, err)
		}
	}
	if err := n.cluster.Close(); err != nil {
		t.Errorf("close the CommitLog: %v", err)
	}
	for _, sh := range n.shards {
		if err := sh.machine.Close(); err != nil {
			t.Errorf("close shard %q state machine: %v", sh.id, err)
		}
	}
	if err := n.ref.Close(); err != nil {
		t.Errorf("close the projection of the SHARED tables: %v", err)
	}
	if err := n.pool.Close(); err != nil {
		t.Errorf("close the KV pool: %v", err)
	}
}

// TestAStartOnAStatePastTheEndOfTheWALStopsWithDataCorrupted commits two
// entries that the WAL syncs, and two more that the defect of the test-only
// build commits without a sync, applies them, and makes the Table / State
// layer durable. A crash then loses the last two entries of the WAL, and
// keeps the state that holds them. The WAL can never give those entries
// again, so the start fails with data_corrupted.
func TestAStartOnAStatePastTheEndOfTheWALStopsWithDataCorrupted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, _, _ := testHalter()
		rec := vfs.NewRecording(vfs.NewMem())
		n, err := Open(withExecutor(t, Options{FS: rec, Dir: "data", Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		stopBackground(t, n)
		t.Cleanup(func() { testport.SetDefect("commit_without_fsync", false) })
		entries, _ := sizedEntries(t, 4)
		for i, data := range entries {
			testport.SetDefect("commit_without_fsync", i >= 2)
			ticket := journaltest.MustAppend(t, t.Context(), n.global.log, data)
			if err := n.global.log.WaitCommitted(t.Context(), ticket); err != nil {
				t.Fatal(err)
			}
		}
		testport.SetDefect("commit_without_fsync", false)
		if err := n.applyCommitted(); err != nil {
			t.Fatalf("apply the committed entries: %v", err)
		}
		tables, _ := n.global.machine.Layers()
		if err := tables.Flush(); err != nil {
			t.Fatal(err)
		}
		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		closeStopped(t, n)

		n, err = Open(Options{FS: disk, Dir: "data", Clock: clock.Real{}, Stop: h.Stop})
		if err == nil {
			closeErr := n.Close(context.Background(), false)
			t.Fatalf("the start on a state past the end of the WAL succeeded (close: %v), want data_corrupted", closeErr)
		}
		if !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("the start on a state past the end of the WAL = %v, want data_corrupted", err)
		}
	})
}
