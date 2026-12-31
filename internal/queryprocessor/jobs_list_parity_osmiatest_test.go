//go:build osmiatest

package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestListShardPendingDDLRespectsStopFenceDefectToggleOnWarmProjection(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE pd (id INT64, k INT64, PRIMARY KEY (id))"))
	sj, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE pd ADD INDEX (k)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("StartJob ADD INDEX: %v", err)
	}
	jid := parseJobIDTest(t, sj.JobID)
	tblID := tableIDOf(t, l, "pd")
	coord := NewJobCoordinator(l)
	if _, err := coord.PromoteDDLJob(t.Context(), jid, tblID, catalog.StageDeleteOnly); err != nil {
		t.Fatalf("PromoteDDLJob: %v", err)
	}

	// Warm projection with unpaused StageWriteOnly entry.
	tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 || tasks[0].JobID != jid {
		t.Fatalf("initial ListShardPendingDDL = (%+v, %v), want 1 task for %s", tasks, err, jid)
	}

	// Pause the pending DDL entry via PAUSE JOB.
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatalf("ControlJob PAUSE JOB: %v", err)
	}

	// With defect off, paused entry is retained in the projection but filtered out at listing time.
	tasks, err = coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 0 {
		t.Fatalf("paused ListShardPendingDDL (defect off) = (%+v, %v), want 0 tasks", tasks, err)
	}

	// Toggle defect on without mutating the catalog: listing must immediately expose the paused entry.
	testport.SetDefect(testport.DefectJobChunkIgnoresStopFence, true)
	t.Cleanup(func() { testport.SetDefect(testport.DefectJobChunkIgnoresStopFence, false) })
	tasks, err = coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 || tasks[0].JobID != jid || !tasks[0].Expected.Paused {
		t.Fatalf("paused ListShardPendingDDL (defect on) = (%+v, %v), want 1 paused task for %s", tasks, err, jid)
	}

	// Toggle defect off again: listing must hide the paused entry immediately.
	testport.SetDefect(testport.DefectJobChunkIgnoresStopFence, false)
	tasks, err = coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 0 {
		t.Fatalf("paused ListShardPendingDDL (defect restored off) = (%+v, %v), want 0 tasks", tasks, err)
	}
}
