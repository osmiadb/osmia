//go:build osmiatest

package harness

import (
	"context"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func (e *jobEnv) waitInt64AtLeast(ctx context.Context, sqlText string, want int64) error {
	var last int64
	for range jobPollTries {
		got, err := e.querySingleInt64(ctx, sqlText)
		if err != nil {
			return err
		}
		last = got
		if got >= want {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, jobPollInterval).C()
	}
	return fmt.Errorf("query %q stayed at %d, want >= %d", sqlText, last, want)
}

func sameShardOrderedTenants() (first, second string) {
	sm := shardmap.Default()
	tt := ids.TenantTypeID(sqlmodel.TenantType)
	byShard := map[ids.ShardID][]struct {
		id     string
		bucket uint16
	}{}
	for i := range 200 {
		id := fmt.Sprintf("tn-%03d", i)
		sid := sm.ShardForTenant(tt, id)
		if sid == shardmap.GlobalID || sid == shardmap.MetaID {
			continue
		}
		b := keyspace.ForTenant(tt, id).Bucket()
		list := append(byShard[sid], struct {
			id     string
			bucket uint16
		}{id: id, bucket: b})
		byShard[sid] = list
		if len(list) >= 2 {
			a, c := list[0], list[1]
			if a.bucket < c.bucket || (a.bucket == c.bucket && a.id < c.id) {
				return a.id, c.id
			}
			return c.id, a.id
		}
	}
	panic("no two tenants mapped to the same tenant shard")
}

// 1. DefectDMLChunkDropLastRow -> jobcheck JB-2 (omitted PUT) with > 512 B column.
func TestRunFaultsDMLJobDropLastRow(t *testing.T) {
	checkDefect(t, testport.DefectDMLChunkDropLastRow, ofViolation("JB-2", "omitted PUT"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJobScenario(ctx, root, s, defects, func(ctx context.Context, e *jobEnv) error {
			if err := e.execCatalogSteps(ctx, workload.DMLJobCreateSteps()); err != nil {
				return err
			}
			if err := e.execTxSteps(ctx, workload.DMLJobSetupSteps()); err != nil {
				return err
			}
			spec := workload.PlanDMLJobOp(workload.DMLJobOpGlobalUpdate, workload.DMLJobConfig{})
			jid, err := e.startDMLJob(ctx, "", spec.SQL, dmlParamsProto(spec.Params))
			if err != nil {
				return err
			}
			return e.waitDMLJobState(ctx, "", jid, "SUCCEEDED")
		})
	})
}

// 2. DefectDMLChunkSkipCursorAdvance -> jobcheck JB-2 (cursor stall).
func TestRunFaultsDMLJobSkipCursorAdvance(t *testing.T) {
	checkDefect(t, testport.DefectDMLChunkSkipCursorAdvance, ofViolation("JB-2", "did not advance cursor strictly"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJobScenario(ctx, root, s, defects, func(ctx context.Context, e *jobEnv) error {
			if err := e.execCatalog(ctx, "CREATE TABLE dml_stall (id INT64, n INT64, PRIMARY KEY (id))"); err != nil {
				return err
			}
			if err := e.execTxSQL(ctx, "INSERT INTO dml_stall (id, n) VALUES (1, 0), (2, 0), (3, 0), (4, 0), (5, 0)"); err != nil {
				return err
			}
			jid, err := e.startDMLJob(ctx, "", "START JOB UPDATE dml_stall SET n = n + 1", nil)
			if err != nil {
				return err
			}
			if len(defects) > 0 {
				if err := e.waitInt64AtLeast(ctx, "SELECT n FROM dml_stall WHERE id = 3", 1); err != nil {
					return err
				}
				return e.controlBackground(ctx, "PAUSE")
			}
			return e.waitDMLJobState(ctx, "", jid, "SUCCEEDED")
		})
	})
}

// 3. DefectDMLChunkCrossTenantBleed -> jobcheck JB-4 (TN-1).
func TestRunFaultsDMLJobCrossTenantBleed(t *testing.T) {
	checkDefect(t, testport.DefectDMLChunkCrossTenantBleed, ofViolation("JB-4", "TN-1"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJobScenario(ctx, root, s, defects, func(ctx context.Context, e *jobEnv) error {
			tn1, tn2 := sameShardOrderedTenants()
			if err := e.execCatalog(ctx,
				workload.CreateTenantType,
				workload.CreateTenantMarkerTable,
				"CREATE TABLE dml_bleed (g h_tenant, id INT64, n INT64, PRIMARY KEY (id)) TENANT KEY (g)",
			); err != nil {
				return err
			}
			if err := e.execTenantTxSQL(ctx, tn1, fmt.Sprintf("INSERT INTO dml_bleed (g, id, n) VALUES ('%s', 1, 0)", tn1)); err != nil {
				return err
			}
			if err := e.execTenantTxSQL(ctx, tn2, fmt.Sprintf("INSERT INTO dml_bleed (g, id, n) VALUES ('%s', 1, 0), ('%s', 2, 0)", tn2, tn2)); err != nil {
				return err
			}
			jid, err := e.startDMLJob(ctx, tn1, "START JOB UPDATE dml_bleed SET n = n + 1", nil)
			if err != nil {
				return err
			}
			return e.waitDMLJobState(ctx, tn1, jid, "SUCCEEDED")
		})
	})
}

// 4. DefectDropCascadeSkipPausedDMLKill -> jobcheck JB-3 (post-drop 0x2a).
func TestRunFaultsDMLJobDropCascadeSkipPausedKill(t *testing.T) {
	checkDefect(t, testport.DefectDropCascadeSkipPausedDMLKill, ofViolation("JB-3", "active_dml_job (0x2a)"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		return runJobScenario(ctx, root, s, defects, func(ctx context.Context, e *jobEnv) error {
			const tn = "tenant-0"
			createSQL, seedSQL, startSQL, dropSQL := workload.DMLJobDropCascadeWitness("dml_paused_drop", tn)
			if err := e.execCatalog(ctx, workload.CreateTenantType, workload.CreateTenantMarkerTable, createSQL); err != nil {
				return err
			}
			if err := e.execTenantTxSQL(ctx, tn, seedSQL); err != nil {
				return err
			}
			if err := e.controlBackground(ctx, "PAUSE"); err != nil {
				return err
			}
			jid, err := e.startDMLJob(ctx, tn, startSQL, nil)
			if err != nil {
				return err
			}
			if err := e.controlDMLJob(ctx, tn, history.JobControlPause, jid); err != nil {
				return err
			}
			if err := e.waitDMLJobState(ctx, tn, jid, "PAUSED"); err != nil {
				return err
			}
			if err := e.execCatalog(ctx, dropSQL); err != nil {
				return err
			}
			return e.controlBackground(ctx, "RESUME")
		})
	})
}

// Clean end-to-end run of DMLJobPlan covering global UPDATE (> 512 B external
// cell + 0-match row), INSERT ... SELECT ON CONFLICT DO NOTHING, DELETE with
// ON DELETE EMIT INTO hook, single-tenant PAUSE/RESUME and KILL, and
// cross-tenant UPDATE.
func TestDMLJobWorkloadEndToEnd(t *testing.T) {
	NeedProcesses(t)
	res, _, err := runJobScenario(Context(t), t.TempDir(), Seed(1), nil, func(ctx context.Context, e *jobEnv) error {
		return e.execDMLJobPlan(ctx, "tenant-0", "tenant-1")
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("clean DML job workload reported violations (kept=%s): %+v", res.Kept, res.Violations)
	}
}

// Real-server regression: 60 tenant transactions before a cross-tenant DML job
// push Tenant Shard LSN well above Meta LSN and must produce zero false JB-3
// violations.
func TestDMLJobCrossTenantHighShardLSN(t *testing.T) {
	NeedProcesses(t)
	res, _, err := runJobScenario(Context(t), t.TempDir(), Seed(2), nil, func(ctx context.Context, e *jobEnv) error {
		if err := e.execCatalog(ctx,
			workload.CreateTenantType,
			workload.CreateTenantMarkerTable,
			"CREATE TABLE dml_high_lsn (g h_tenant, id INT64, n INT64, PRIMARY KEY (id)) TENANT KEY (g)",
		); err != nil {
			return err
		}
		if err := e.execTenantTxSQL(ctx, "tenant-0", "INSERT INTO dml_high_lsn (g, id, n) VALUES ('tenant-0', 1, 0), ('tenant-0', 2, 0)"); err != nil {
			return err
		}
		for range 60 {
			if err := e.execTenantTxSQL(ctx, "tenant-0", "UPDATE dml_high_lsn SET n = n + 1 WHERE id = 1"); err != nil {
				return err
			}
		}
		jid, err := e.startDMLJob(ctx, "", "START JOB CROSS TENANT UPDATE dml_high_lsn SET n = n + 1", nil)
		if err != nil {
			return err
		}
		return e.waitDMLJobState(ctx, "", jid, "SUCCEEDED")
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("cross-tenant high shard LSN violations (kept=%s): %+v", res.Kept, res.Violations)
	}
}

// Real-server regression: uuidv7() and AUTO_INCREMENT INSERT ... SELECT DML
// jobs must replay cleanly with zero false JB-2 violations.
func TestDMLJobUUIDv7AndAutoIncrement(t *testing.T) {
	NeedProcesses(t)
	res, _, err := runJobScenario(Context(t), t.TempDir(), Seed(3), nil, func(ctx context.Context, e *jobEnv) error {
		if err := e.execCatalog(ctx,
			"CREATE TABLE dml_v_src (id INT64, n INT64, PRIMARY KEY (id))",
			"CREATE TABLE dml_v_uuid (id INT64, u UUID, PRIMARY KEY (id))",
			"CREATE TABLE dml_v_auto (id INT64 AUTO_INCREMENT, n INT64, PRIMARY KEY (id))",
		); err != nil {
			return err
		}
		if err := e.execTxSQL(ctx, "INSERT INTO dml_v_src (id, n) VALUES (1, 10), (2, 20), (3, 30)"); err != nil {
			return err
		}
		uid, err := e.startDMLJob(ctx, "", "START JOB INSERT INTO dml_v_uuid (id, u) SELECT id, uuidv7() FROM dml_v_src", nil)
		if err != nil {
			return err
		}
		if err := e.waitDMLJobState(ctx, "", uid, "SUCCEEDED"); err != nil {
			return err
		}
		aid, err := e.startDMLJob(ctx, "", "START JOB INSERT INTO dml_v_auto (n) SELECT n FROM dml_v_src", nil)
		if err != nil {
			return err
		}
		return e.waitDMLJobState(ctx, "", aid, "SUCCEEDED")
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("uuidv7/AUTO_INCREMENT DML job violations (kept=%s): %+v", res.Kept, res.Violations)
	}
}
