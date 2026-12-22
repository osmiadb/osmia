//go:build osmiatest

package harness

import (
	"errors"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// runDefectScript executes reqs on a child server process configured with
// defects, returning the recorded ops, global commits, shard map, and merged
// final state.
func runDefectScript(t *testing.T, reqs []workload.TxOp, defects []string) ([]history.Op, []history.Commit, map[logentry.LSN]ids.ShardID, history.Model) {
	t.Helper()
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	keep := filepath.Join(dir, removedWALDir)
	if err := os.MkdirAll(keep, 0o755); err != nil {
		t.Fatal(err)
	}
	spec := serverSpec{
		Args:            serverArgs(dataDir),
		KeepWAL:         keep,
		SmallThresholds: true,
		Defects:         defects,
	}
	p, err := startServer(Context(t), dir, "life-0.spec.json", spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	var loadErr error
	if p.addr != "" {
		loadErr = sendAll(Context(t), p.addr, history.EntryGRPC, authIdentity{}, 0, 0, reqs, rec)
	}
	stop, _, stopErr := endServer(p, dir, 0, syscall.SIGTERM)
	if err := errors.Join(loadErr, stopErr); err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("the server stopped by itself: %v", vs)
	}
	ops, err := history.Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), keep, filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, shardOf, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	_, byShard, err := openStopAll(dataDir, mr.byShard)
	if err != nil {
		t.Fatal(err)
	}
	layers, mergeVs := check.MergeShardLayers(byShard)
	if len(mergeVs) > 0 {
		t.Fatalf("mergeShardLayers: %v", mergeVs)
	}
	return ops, globalCommits, shardOf, layers
}

// TestDefectShard0SharedOCCBypassed verifies that when Shard 0 CommitHistory
// OCC is bypassed (via the seeded defect commit_without_conflict_check), a
// tenanted interactive Transaction that reads a SHARED table before a Shard 0
// update and writes a tenanted row after a Data Shard barrier commits
// erroneously, and CheckTransactions catches it as a TX-3 violation. Without
// the defect, the Transaction fails with TX_CONFLICT and zero violations.
func TestDefectShard0SharedOCCBypassed(t *testing.T) {
	buildScript := func() []workload.TxOp {
		i, s := history.Int64Value, history.StringValue
		step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }

		// While the interactive tenanted Transaction T holds its snapshot
		// (having read sh_cfg k=0 -> v=10), between + betweenMore run:
		// 1. Shard 0 UPDATE sh_cfg SET v = 20 WHERE k = 0 (completes first)
		// 2. Data Shard barrier write on tenant "ta" starting strictly after
		//    the Shard 0 update ended, advancing maxSharedLSN past Shard 0's commit.
		updOnShard0 := workload.ExecuteTxOp("",
			step("UPDATE sh_cfg SET v = $p1, tag = $p2, w = $p3 WHERE k = $p4", i(20), s("v2"), s("s0"), i(0)),
			workload.MarkerStep(3),
		)
		updOnShard0.MinLatestCatalog = true
		barrier := workload.ExecuteTxOp("ta",
			step("INSERT INTO tn_sh_out (k, cfg_k, seen_v, w) VALUES ($p1, $p2, $p3, $p4)", i(99), i(0), i(20), s("barrier")),
			workload.MarkerStepIn("ta", 4),
		)
		barrier.MinLatestCatalog = true

		straddle := workload.BetweenTxOp("ta",
			[]history.Step{step("SELECT k, v, tag FROM sh_cfg WHERE k = $p1", i(0))},
			workload.NewBetweenPlain(updOnShard0, barrier),
			func(res []history.StepResult) ([]history.Step, bool) {
				seenV := i(0)
				if len(res) > 0 && len(res[0].Rows) > 0 && len(res[0].Rows[0]) >= 2 && res[0].Rows[0][1].Int64 != nil {
					seenV = i(*res[0].Rows[0][1].Int64)
				}
				return []history.Step{
					step("INSERT INTO tn_sh_out (k, cfg_k, seen_v, w) VALUES ($p1, $p2, $p3, $p4)", i(1), i(0), seenV, s("stale")),
					workload.MarkerStepIn("ta", 5),
				}, false
			},
		)
		straddle.MinLatestCatalog = true

		ddlOp := workload.ExecuteTxOp("",
			history.Step{SQL: workload.CreateTenantType},
			history.Step{SQL: workload.CreateMarkerTable},
			history.Step{SQL: workload.CreateTenantMarkerTable},
			history.Step{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, tag STRING, w STRING, PRIMARY KEY (k)) SHARED"},
			history.Step{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, cfg_k INT64, seen_v INT64, w STRING, PRIMARY KEY (k)) TENANT KEY (g)"},
		)
		exDDL, _ := ddlOp.ExecuteTx()
		exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
		ddlOp.Body = exDDL
		seed := workload.ExecuteTxOp("",
			step("INSERT INTO sh_cfg (k, v, tag, w) VALUES ($p1, $p2, $p3, $p4)", i(0), i(10), s("v1"), s("setup")),
			workload.MarkerStep(2),
		)
		seed.MinLatestCatalog = true
		return []workload.TxOp{
			ddlOp,
			seed,
			straddle,
		}
	}

	t.Run("healthy_server_conflicts", func(t *testing.T) {
		ops, commits, shardOf, layers := runDefectScript(t, buildScript(), nil)
		// Find the straddle op (reads sh_cfg and writes tn_sh_out k=1).
		var straddleOp history.Op
		found := false
		for _, op := range ops {
			if op.Request != nil && op.Request.Method() == history.MethodTransaction && op.Request.Tenant == opt.Some("ta") && check.OpReadsTable(op, "sh_cfg") {
				straddleOp, found = op, true
				break
			}
		}
		if !found {
			t.Fatalf("straddle op not found in %d ops", len(ops))
		}
		if straddleOp.Outcome != history.Fail || straddleOp.Reason != reasons.TxConflict.Reason() {
			t.Fatalf("healthy server straddle ended with %s (%q), want Fail TX_CONFLICT", straddleOp.Outcome, straddleOp.Reason)
		}
		c, err := check.TransactionsOnShards(ops, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Violations()) > 0 {
			t.Fatalf("healthy server violations: %v", c.Violations())
		}
		if vs := check.CheckState(layers, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
			t.Fatalf("healthy server CheckState violations: %v", vs)
		}
	})

	t.Run("defect_bypassed_occ_caught", func(t *testing.T) {
		ops, commits, shardOf, _ := runDefectScript(t, buildScript(), []string{"commit_without_conflict_check"})
		c, err := check.TransactionsOnShards(ops, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 violation when Shard 0 SHARED OCC is bypassed, got %v", c.Violations())
		}
	})
}

// TestDefectCompositeLinkDeleteCheckBypassed verifies that when composite LINK
// delete OCC conflict checking is bypassed (via commit_without_conflict_check),
// a parent DELETE overlapping a concurrent child INSERT both commit, leaving a
// dangling composite LINK, and CheckTransactions reports TX-3 while CheckState
// reports TX-5. Without the defect, the parent DELETE fails with TX_CONFLICT
// and zero violations.
func TestDefectCompositeLinkDeleteCheckBypassed(t *testing.T) {
	buildScript := func() []workload.TxOp {
		i, s := history.Int64Value, history.StringValue
		step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }

		// Concurrent child INSERT into cc referencing composite parent (1, 2)
		// runs while the parent DELETE interactive Transaction holds its snapshot.
		insertChild := workload.ExecuteTxOp("ta",
			step("INSERT INTO cc (id, a, b, w) VALUES ($p1, $p2, $p3, $p4)", i(10), i(1), i(2), s("child")),
			workload.MarkerStepIn("ta", 3),
		)
		insertChild.MinLatestCatalog = true
		deleteParent := workload.BetweenTxOp("ta",
			[]history.Step{step("DELETE FROM cp WHERE a = $p1 AND b = $p2", i(1), i(2))},
			workload.NewBetweenPlain(insertChild),
			func([]history.StepResult) ([]history.Step, bool) {
				return []history.Step{workload.MarkerStepIn("ta", 4)}, false
			},
		)
		deleteParent.MinLatestCatalog = true

		ddlOp := workload.ExecuteTxOp("",
			history.Step{SQL: workload.CreateTenantType},
			history.Step{SQL: workload.CreateMarkerTable},
			history.Step{SQL: workload.CreateTenantMarkerTable},
			history.Step{SQL: "CREATE TABLE cp (g h_tenant, a INT64, b INT64, w STRING, PRIMARY KEY (a, b)) TENANT KEY (g)"},
			history.Step{SQL: "CREATE TABLE cc (g h_tenant, id INT64, a Nullable(INT64), b Nullable(INT64), w STRING, PRIMARY KEY (id), LINK l1 (a, b) TO cp ENFORCED, INDEX (a), INDEX (b)) TENANT KEY (g)"},
		)
		exDDL, _ := ddlOp.ExecuteTx()
		exDDL.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
		ddlOp.Body = exDDL
		seed := workload.ExecuteTxOp("ta",
			step("INSERT INTO cp (a, b, w) VALUES ($p1, $p2, $p3)", i(1), i(2), s("parent")),
			workload.MarkerStepIn("ta", 2),
		)
		seed.MinLatestCatalog = true
		return []workload.TxOp{
			ddlOp,
			seed,
			deleteParent,
		}
	}

	t.Run("healthy_server_conflicts", func(t *testing.T) {
		ops, commits, shardOf, layers := runDefectScript(t, buildScript(), nil)
		var delOp history.Op
		found := false
		for _, op := range ops {
			if op.Request != nil && op.Request.Method() == history.MethodTransaction && op.Request.Tenant == opt.Some("ta") {
				delOp, found = op, true
				break
			}
		}
		if !found {
			t.Fatalf("delete parent op not found in %d ops", len(ops))
		}
		if delOp.Outcome != history.Fail || delOp.Reason != reasons.TxConflict.Reason() {
			t.Fatalf("healthy server delete ended with %s (%q), want Fail TX_CONFLICT", delOp.Outcome, delOp.Reason)
		}
		c, err := check.TransactionsOnShards(ops, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Violations()) > 0 {
			t.Fatalf("healthy server violations: %v", c.Violations())
		}
		if vs := check.CheckState(layers, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
			t.Fatalf("healthy server CheckState violations: %v", vs)
		}
	})

	t.Run("defect_bypassed_delete_check_caught", func(t *testing.T) {
		ops, commits, shardOf, layers := runDefectScript(t, buildScript(), []string{"commit_without_conflict_check"})
		c, err := check.TransactionsOnShards(ops, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 violation when composite LINK delete check is bypassed, got %v", c.Violations())
		}
		stateVs := check.CheckState(layers, sqlmodel.DefaultTenantLayout())
		if !slices.ContainsFunc(stateVs, func(v history.Violation) bool { return v.Invariant == "TX-5" }) {
			t.Fatalf("expected TX-5 dangling composite LINK violation in CheckState, got %v", stateVs)
		}
	})
}
