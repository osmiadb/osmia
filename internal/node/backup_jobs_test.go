package node

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The pre-start fixup writes the paused PendingDDL on Meta only, so Lead must
// bring it to every Data Shard before a backfill can run there.
func TestLeadSyncsThePausedPendingDDLOfTheFixupToDataShards(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, p := openRefNode(t, dir, 0)
	mustRun(t, p, tenant.Key{}, "CREATE TABLE jobs_t (id INT64, k INT64, PRIMARY KEY (id))")
	// The job must stay RUNNING with its PendingDDL until the backup.
	pauseBackgroundTasks(n.o.Executor)
	res, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
		SQL: "START JOB ALTER TABLE jobs_t ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := ids.ParseJobID(res.JobID)
	if err != nil {
		t.Fatal(err)
	}
	coord := queryprocessor.NewJobCoordinator(p)
	jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = (%v, %v), want 1", jobs, err)
	}
	tableID := jobs[0].Spec.TableID
	oldStopSeq := jobs[0].Record.StopSeq
	promoted, err := coord.PromoteDDLJob(t.Context(), jobID, tableID, catalog.StageDeleteOnly)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), promoted.CatalogVersion); err != nil {
		t.Fatal(err)
	}
	assertDataShardPendingDDL(t, n, tableID, jobID, false, oldStopSeq)
	shardIDs := nodeBackupHost{n}.ShardIDs()
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// A restored staging directory has no WAL and no reference KV Store.
	for _, name := range []string{WALDir, RefKVDir} {
		if err := vfs.RemoveAll(vfs.OS{}, filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	newID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000601")
	if err != nil {
		t.Fatal(err)
	}
	newHistID, err := ids.ParseHistoryID("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	newHistory, err := ids.NewDatabaseHistory(newID, 1, newHistID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backup.ApplyPreStartFixup(vfs.OS{}, dir, shardIDs, newHistory, backup.FixupRestore{PausedAt: ids.EpochMicrosOf((clock.Real{}).WallNow().Time())}, clock.Real{}); err != nil {
		t.Fatalf("ApplyPreStartFixup: %v", err)
	}

	h, _, codes := testHalter()
	n, err = Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := n.Close(context.Background(), true); err != nil {
			t.Errorf("Close: %v", err)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected halt codes: %v", *codes)
		}
	}()
	// The fixup wrote Meta only.
	assertDataShardPendingDDL(t, n, tableID, jobID, false, oldStopSeq)
	if _, err := n.Lead(t.Context()); err != nil {
		t.Fatalf("Lead: %v", err)
	}
	assertDataShardPendingDDL(t, n, tableID, jobID, true, oldStopSeq+1)
}

// assertDataShardPendingDDL reads the descriptor of tableID from the State
// Machine of every Data Shard and checks the PendingDDL header of jobID.
func assertDataShardPendingDDL(t *testing.T, n *Node, tableID ids.ObjectID, jobID ids.JobID, paused bool, stopSeq uint64) {
	t.Helper()
	if len(n.dataShards) == 0 {
		t.Fatal("the node has no data shard")
	}
	for _, sh := range n.dataShards {
		v, err := sh.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		desc, found, derr := catalog.Get(v.Get).Descriptor(tableID)
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
		if derr != nil || !found {
			t.Fatalf("shard %q: descriptor %d: found=%v err=%v", sh.id, tableID, found, derr)
		}
		tbl, ok := desc.(*catalog.Table)
		if !ok || len(tbl.PendingDDL) != 1 {
			t.Fatalf("shard %q: descriptor %d = %#v, want a table with one pending DDL", sh.id, tableID, desc)
		}
		h := tbl.PendingDDL[0].DDLHeader()
		if h.JobID != jobID || h.Paused != paused || h.StopSeq != stopSeq {
			t.Fatalf("shard %q: pending DDL = %+v, want job %s paused=%v stop_seq=%d", sh.id, h, jobID, paused, stopSeq)
		}
	}
}
