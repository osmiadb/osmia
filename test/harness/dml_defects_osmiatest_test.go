//go:build osmiatest

package harness

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func dmlTenantKeyProto(id string) *osmiav1.TenantKey {
	return &osmiav1.TenantKey{
		Type: "h_tenant",
		Id:   id,
	}
}

func (e *jobEnv) startDMLJob(ctx context.Context, tenantID, sql string, params map[string]*osmiav1.Value) (ids.JobID, error) {
	req := &osmiav1.StartJobRequest{
		Sql:    sql,
		Params: params,
		Tag:    "dml.job",
	}
	if tenantID != "" {
		req.Tenant = dmlTenantKeyProto(tenantID)
	}
	resp, err := e.client.db.StartJob(ctx, req)
	if err != nil {
		return ids.JobID{}, err
	}
	return ids.ParseJobID(resp.GetJobId())
}

func (e *jobEnv) controlDMLJob(ctx context.Context, tenantID string, action history.JobControlAction, jid ids.JobID) error {
	req := &osmiav1.ControlJobRequest{
		Sql: fmt.Sprintf("%s JOB '%s'", action, jid),
	}
	if tenantID != "" {
		req.Tenant = dmlTenantKeyProto(tenantID)
	}
	_, err := e.client.db.ControlJob(ctx, req)
	return err
}

func (e *jobEnv) waitDMLJobState(ctx context.Context, tenantID string, jid ids.JobID, want string) error {
	sqlText := fmt.Sprintf("SELECT state FROM system.jobs WHERE id = '%s'", jid)
	req := &osmiav1.QueryRequest{Sql: sqlText}
	if tenantID != "" {
		req.Tenant = dmlTenantKeyProto(tenantID)
	}
	var last string
	for range jobPollTries {
		stream, err := e.client.db.Query(ctx, req)
		if err != nil {
			return err
		}
		var rows []*osmiav1.Row
		for {
			part, rerr := stream.Receive()
			if rerr != nil {
				break
			}
			rows = append(rows, part.GetRows()...)
		}
		_ = stream.Close()
		if len(rows) == 1 && len(rows[0].GetValues()) == 1 {
			last = rows[0].GetValues()[0].GetStringValue()
			if last == want {
				return nil
			}
		}
		<-clock.NewTimer(clock.Real{}, jobPollInterval).C()
	}
	return fmt.Errorf("DML job %s stayed in state %q, want %q", jid, last, want)
}

func (e *jobEnv) execCatalogSteps(ctx context.Context, steps []history.Step) error {
	sqls := make([]string, len(steps))
	for i, s := range steps {
		sqls[i] = s.SQL
	}
	return e.execCatalog(ctx, sqls...)
}

func (e *jobEnv) execTenantTxSQL(ctx context.Context, tenantID string, sqls ...string) error {
	steps := make([]history.Step, 0, len(sqls)+1)
	steps = append(steps, workload.MarkerStepIn(tenantID, e.nextMarker()))
	for _, s := range sqls {
		steps = append(steps, history.Step{SQL: s})
	}
	txReq := history.ExecuteTxRequest{Steps: steps}
	return sendM33TxRequest(ctx, e.client, e.life, history.Request{
		EntryPoint: history.EntryGRPC,
		Tenant:     opt.Some(tenantID),
		Tag:        opt.Some("dml.job.tenant"),
		Body:       txReq,
	}, txReq, e.opRec, true)
}

func (e *jobEnv) execTxSteps(ctx context.Context, steps []history.Step) error {
	all := make([]history.Step, 0, len(steps)+1)
	all = append(all, workload.MarkerStep(e.nextMarker()))
	all = append(all, steps...)
	txReq := history.ExecuteTxRequest{Steps: all}
	return sendM33TxRequest(ctx, e.client, e.life, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.None[string](),
		Body:       txReq,
	}, txReq, e.opRec, true)
}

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
			params := map[string]*osmiav1.Value{
				"p1": {Kind: &osmiav1.Value_BytesValue{BytesValue: bytes.Repeat([]byte("u"), workload.DMLJobLargeColBytes)}},
			}
			jid, err := e.startDMLJob(ctx, "", spec.SQL, params)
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

// Clean end-to-end run of dmljobload covering global UPDATE (> 512 B external
// cell + 0-match row), INSERT ... SELECT ON CONFLICT DO NOTHING, DELETE with
// ON DELETE EMIT INTO hook, single-tenant PAUSE/RESUME, and cross-tenant UPDATE.
func TestDMLJobWorkloadEndToEnd(t *testing.T) {
	NeedProcesses(t)
	res, _, err := runJobScenario(Context(t), t.TempDir(), Seed(1), nil, func(ctx context.Context, e *jobEnv) error {
		createSteps := workload.DMLJobCreateSteps()
		createSteps = append([]history.Step{createSteps[0], {SQL: workload.CreateTenantMarkerTable}}, createSteps[1:]...)
		if err := e.execCatalogSteps(ctx, createSteps); err != nil {
			return err
		}
		if err := e.execTxSteps(ctx, workload.DMLJobSetupSteps()); err != nil {
			return err
		}
		if err := e.execTenantTxSQL(ctx, "tenant-0",
			fmt.Sprintf("INSERT INTO %s (g, id, n, big) VALUES ('tenant-0', 1, 10, X'%x'), ('tenant-0', 2, 0, X'%x')",
				workload.DMLJobTenantTable,
				bytes.Repeat([]byte("a"), workload.DMLJobLargeColBytes),
				bytes.Repeat([]byte("b"), workload.DMLJobLargeColBytes),
			),
		); err != nil {
			return err
		}
		if err := e.execTenantTxSQL(ctx, "tenant-1",
			fmt.Sprintf("INSERT INTO %s (g, id, n, big) VALUES ('tenant-1', 1, 5, X'%x')",
				workload.DMLJobTenantTable,
				bytes.Repeat([]byte("c"), workload.DMLJobLargeColBytes),
			),
		); err != nil {
			return err
		}
		cfg := workload.DMLJobConfig{Tenant: "tenant-0"}
		upd := workload.PlanDMLJobOp(workload.DMLJobOpGlobalUpdate, cfg)
		updID, err := e.startDMLJob(ctx, "", upd.SQL, map[string]*osmiav1.Value{
			"p1": {Kind: &osmiav1.Value_BytesValue{BytesValue: bytes.Repeat([]byte("u"), workload.DMLJobLargeColBytes)}},
		})
		if err != nil {
			return err
		}
		if err := e.waitDMLJobState(ctx, "", updID, "SUCCEEDED"); err != nil {
			return err
		}
		ins := workload.PlanDMLJobOp(workload.DMLJobOpGlobalInsertSelect, cfg)
		insID, err := e.startDMLJob(ctx, "", ins.SQL, nil)
		if err != nil {
			return err
		}
		if err := e.waitDMLJobState(ctx, "", insID, "SUCCEEDED"); err != nil {
			return err
		}
		del := workload.PlanDMLJobOp(workload.DMLJobOpGlobalDeleteWithHook, cfg)
		delID, err := e.startDMLJob(ctx, "", del.SQL, nil)
		if err != nil {
			return err
		}
		if err := e.waitDMLJobState(ctx, "", delID, "SUCCEEDED"); err != nil {
			return err
		}
		if err := e.controlBackground(ctx, "PAUSE"); err != nil {
			return err
		}
		tnUpd := workload.PlanDMLJobOp(workload.DMLJobOpSingleTenantUpdate, cfg)
		tnID, err := e.startDMLJob(ctx, "tenant-0", tnUpd.SQL, map[string]*osmiav1.Value{
			"p1": {Kind: &osmiav1.Value_BytesValue{BytesValue: bytes.Repeat([]byte("t"), workload.DMLJobLargeColBytes)}},
		})
		if err != nil {
			return err
		}
		if err := e.controlDMLJob(ctx, "tenant-0", history.JobControlPause, tnID); err != nil {
			return err
		}
		if err := e.waitDMLJobState(ctx, "tenant-0", tnID, "PAUSED"); err != nil {
			return err
		}
		if err := e.controlDMLJob(ctx, "tenant-0", history.JobControlResume, tnID); err != nil {
			return err
		}
		if err := e.controlBackground(ctx, "RESUME"); err != nil {
			return err
		}
		if err := e.waitDMLJobState(ctx, "tenant-0", tnID, "SUCCEEDED"); err != nil {
			return err
		}
		cross := workload.PlanDMLJobOp(workload.DMLJobOpCrossTenantUpdate, cfg)
		crossID, err := e.startDMLJob(ctx, "", cross.SQL, nil)
		if err != nil {
			return err
		}
		return e.waitDMLJobState(ctx, "", crossID, "SUCCEEDED")
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("clean DML job workload reported violations (kept=%s): %+v", res.Kept, res.Violations)
	}
}
