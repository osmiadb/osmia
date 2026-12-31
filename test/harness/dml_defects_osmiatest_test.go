//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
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
	return sameShardOrderedTenantsFor(sqlmodel.DefaultTenantLayout())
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

func (e *jobEnv) queryTenantSingleInt64(ctx context.Context, tn, sqlText string) (int64, error) {
	stream, err := e.client.db.Query(ctx, &osmiav1.QueryRequest{
		Tenant: dmlTenantKeyProto(tn),
		Sql:    sqlText,
	})
	if err != nil {
		return 0, err
	}
	var rows []*osmiav1.Row
	for {
		part, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return 0, errors.Join(rerr, stream.Close())
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		return 0, err
	}
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		return 0, fmt.Errorf("query %q for tenant %s returned %d rows, want 1", sqlText, tn, len(rows))
	}
	return rows[0].GetValues()[0].GetInt64Value(), nil
}

// 3b. DefectDMLChunkCrossTenantBleed on a PK-filtered job -> jobcheck JB-4 (TN-1).
func TestRunFaultsDMLJobCrossTenantBleedPKFiltered(t *testing.T) {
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
			if err := e.execTenantTxSQL(ctx, tn2, fmt.Sprintf("INSERT INTO dml_bleed (g, id, n) VALUES ('%s', 1, 0)", tn2)); err != nil {
				return err
			}
			jid, err := e.startDMLJob(ctx, tn1, "START JOB UPDATE dml_bleed SET n = n + 1 WHERE id = 1", nil)
			if err != nil {
				return err
			}
			if err := e.waitDMLJobState(ctx, tn1, jid, "SUCCEEDED"); err != nil {
				return err
			}
			if len(defects) == 0 {
				got1, err := e.queryTenantSingleInt64(ctx, tn1, "SELECT n FROM dml_bleed WHERE id = 1")
				if err != nil {
					return err
				}
				got2, err := e.queryTenantSingleInt64(ctx, tn2, "SELECT n FROM dml_bleed WHERE id = 1")
				if err != nil {
					return err
				}
				if got1 != 1 || got2 != 0 {
					return fmt.Errorf("clean PK-filtered job left tn1.n=%d tn2.n=%d, want 1 and 0", got1, got2)
				}
			}
			return nil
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

// Real-server regression: uuidv7() and DEFAULT uuidv7() must replay cleanly
// across reversed key order, reordered SELECT columns, and ON CONFLICT skips.
func TestDMLJobUUIDv7OrdersAndConflicts(t *testing.T) {
	NeedProcesses(t)
	res, _, err := runJobScenario(Context(t), t.TempDir(), Seed(7), nil, func(ctx context.Context, e *jobEnv) error {
		if err := e.execCatalog(ctx,
			"CREATE TABLE dml_u_src (id INT64, n INT64, PRIMARY KEY (id))",
			"CREATE TABLE dml_u_rev (id INT64, u UUID, PRIMARY KEY (id))",
			"CREATE TABLE dml_u_cols (id INT64, a UUID, b UUID, PRIMARY KEY (id))",
			"CREATE TABLE dml_u_def (id INT64, u UUID DEFAULT uuidv7(), PRIMARY KEY (id))",
			"CREATE TABLE dml_u_oc (id INT64, u UUID, PRIMARY KEY (id))",
			"CREATE TABLE dml_u_def_oc (id INT64, u UUID DEFAULT uuidv7(), PRIMARY KEY (id))",
		); err != nil {
			return err
		}
		if err := e.execTxSQL(ctx,
			"INSERT INTO dml_u_src (id, n) VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
			"INSERT INTO dml_u_oc (id, u) VALUES (2, '019512ef-0000-7000-8000-0000000000aa')",
			"INSERT INTO dml_u_def_oc (id, u) VALUES (2, '019512ef-0000-7000-8000-0000000000bb')",
		); err != nil {
			return err
		}
		for _, sqlText := range []string{
			"START JOB INSERT INTO dml_u_rev (id, u) SELECT 100 - id, uuidv7() FROM dml_u_src",
			"START JOB INSERT INTO dml_u_cols (b, a, id) SELECT uuidv7(), uuidv7(), id FROM dml_u_src",
			"START JOB INSERT INTO dml_u_def (id) SELECT 100 - id FROM dml_u_src",
			"START JOB INSERT INTO dml_u_oc (id, u) SELECT id, uuidv7() FROM dml_u_src ON CONFLICT (id) DO NOTHING",
			"START JOB INSERT INTO dml_u_def_oc (id) SELECT id FROM dml_u_src ON CONFLICT (id) DO NOTHING",
		} {
			jid, serr := e.startDMLJob(ctx, "", sqlText, nil)
			if serr != nil {
				return fmt.Errorf("%s: %w", sqlText, serr)
			}
			if werr := e.waitDMLJobState(ctx, "", jid, "SUCCEEDED"); werr != nil {
				return fmt.Errorf("%s: %w", sqlText, werr)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("uuidv7 order/conflict DML job violations (kept=%s): %+v", res.Kept, res.Violations)
	}
}

// Real-server regression: UNFENCE TENANT FORCE rewrites a fence-bound FAILED
// DML job to FAILED with unchanged StopSeq (clearing Registration), and must
// pass JB-3 cleanly through RESUME and SUCCEEDED.
func TestDMLJobUnfenceForceOnFailedBoundJob(t *testing.T) {
	NeedProcesses(t)
	tok, err := newFenceToken(rand.New(rand.NewPCG(42, 0)))
	if err != nil {
		t.Fatal(err)
	}
	res, _, err := runJobScenario(Context(t), t.TempDir(), Seed(4), nil, func(ctx context.Context, e *jobEnv) error {
		const tn = "tenant-0"
		if err := e.execCatalog(ctx,
			workload.CreateTenantType,
			workload.CreateTenantMarkerTable,
			"CREATE TABLE dml_uf (g h_tenant, id INT64, n INT64, PRIMARY KEY (id)) TENANT KEY (g)",
		); err != nil {
			return err
		}
		if err := e.execTenantTxSQL(ctx, tn, "INSERT INTO dml_uf (g, id, n) VALUES ('tenant-0', 1, 0)"); err != nil {
			return err
		}
		fenceSteps := []history.Step{
			{SQL: "FENCE TENANT"},
			workload.MarkerStepIn(tn, e.nextMarker()),
		}
		fenceTx := history.ExecuteTxRequest{Steps: fenceSteps}
		if err := sendM33TxRequest(ctx, e.client, e.life, history.Request{
			EntryPoint: history.EntryGRPC,
			Tenant:     opt.Some(tn),
			FenceToken: opt.Some(tok),
			Tag:        opt.Some("dml.job.fence"),
			Body:       fenceTx,
		}, fenceTx, e.opRec, true); err != nil {
			return err
		}
		resp, err := e.client.db.StartJob(ctx, &osmiav1.StartJobRequest{
			Tenant:     dmlTenantKeyProto(tn),
			FenceToken: tok,
			Sql:        "START JOB UPDATE dml_uf SET n = CASE WHEN n = 0 THEN 1 / 0 ELSE n + 1 END",
			Tag:        "dml.job.bound_fail",
		})
		if err != nil {
			return err
		}
		jid, err := ids.ParseJobID(resp.GetJobId())
		if err != nil {
			return err
		}
		if err := e.waitDMLJobStateFenced(ctx, tn, tok, jid, "FAILED"); err != nil {
			return err
		}
		unfenceSteps := []history.Step{
			{SQL: "UNFENCE TENANT FORCE"},
		}
		unfenceTx := history.ExecuteTxRequest{Steps: unfenceSteps}
		if err := sendM33TxRequest(ctx, e.client, e.life, history.Request{
			EntryPoint: history.EntryGRPC,
			Tenant:     opt.Some(tn),
			Tag:        opt.Some("dml.job.unfence_force"),
			Body:       unfenceTx,
		}, unfenceTx, e.opRec, true); err != nil {
			return err
		}
		if err := e.execTenantTxSQL(ctx, tn, "UPDATE dml_uf SET n = 1 WHERE id = 1"); err != nil {
			return err
		}
		if err := e.controlDMLJob(ctx, tn, history.JobControlResume, jid); err != nil {
			return err
		}
		return e.waitDMLJobState(ctx, tn, jid, "SUCCEEDED")
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("UNFENCE FORCE on FAILED bound job violations (kept=%s): %+v", res.Kept, res.Violations)
	}
}

func (e *jobEnv) waitDMLJobStateFenced(ctx context.Context, tenantID, fenceToken string, jid ids.JobID, want string) error {
	req := &osmiav1.QueryRequest{
		Sql:        fmt.Sprintf("SELECT state FROM system.jobs WHERE id = '%s'", jid),
		Tenant:     dmlTenantKeyProto(tenantID),
		FenceToken: fenceToken,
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
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				return errors.Join(rerr, stream.Close())
			}
			rows = append(rows, part.GetRows()...)
		}
		if err := stream.Close(); err != nil {
			return err
		}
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

// Racing single-partition DML job registration held after acquiring 0x29
// table_job_lease while DROP TABLE ... CASCADE runs must leave zero 0x2a and
// zero 0x29 keys after the race finishes.
func TestDMLJobRacingRegistrationDropCascade(t *testing.T) {
	NeedProcesses(t)
	res, _, err := runJobScenario(Context(t), t.TempDir(), Seed(5), nil, func(ctx context.Context, e *jobEnv) error {
		const tn = "tenant-0"
		createSQL, seedSQL, startSQL, dropSQL := workload.DMLJobDropCascadeWitness("dml_race_drop", tn)
		if err := e.execCatalog(ctx, workload.CreateTenantType, workload.CreateTenantMarkerTable, createSQL); err != nil {
			return err
		}
		if err := e.execTenantTxSQL(ctx, tn, seedSQL); err != nil {
			return err
		}
		if err := setFault(e.ctl, testport.Disk, testport.DMLJobRegisterHold, true); err != nil {
			return err
		}
		releaseHold := func() { _ = setFault(e.ctl, testport.Disk, testport.DMLJobRegisterHold, false) }
		w := testworkers.Start(1, func(int) error {
			// Registration may either abort cleanly or commit and be killed by DROP sync.
			_, err := e.startDMLJob(ctx, tn, startSQL, nil)
			if connect.CodeOf(err) == connect.CodeNotFound && strings.Contains(err.Error(), "the table public.dml_race_drop does not exist") {
				return nil
			}
			return err
		})
		if err := waitFaultStalled(e.ctl, testport.Disk, testport.DMLJobRegisterHold); err != nil {
			releaseHold()
			_ = w.Wait()
			return err
		}
		dropErr := e.execCatalog(ctx, dropSQL)
		releaseHold()
		waitErr := w.Wait()
		if dropErr != nil {
			return dropErr
		}
		return waitErr
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Violations) > 0 {
		t.Fatalf("racing registration + DROP CASCADE violations (kept=%s): %+v", res.Kept, res.Violations)
	}
}

type failingQueryDB struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	err error
}

func (f failingQueryDB) Query(_ context.Context, _ *osmiav1.QueryRequest, _ osmiav1connect.DatabaseServiceQueryServerStream) error {
	return f.err
}

func TestWaitHelpersReturnQueryError(t *testing.T) {
	wantErr := connect.NewError(connect.CodeNotFound, "table no_such_table does not exist")
	rpc := connect.NewServer()
	osmiav1connect.RegisterDatabaseServiceHandler(rpc, failingQueryDB{err: wantErr})
	mux := http.NewServeMux()
	connecthttp.Mount(mux, rpc)
	srv := httptest.NewUnstartedServer(mux)
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &protocols
	srv.Start()
	client, err := newServerClient(srv.Listener.Addr().String(), history.EntryGRPC, authIdentity{})
	if err != nil {
		srv.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client.close()
		http.DefaultClient.CloseIdleConnections()
		srv.CloseClientConnections()
		srv.Close()
	})
	env := &jobEnv{client: client}
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000d01")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"waitInt64Until", func() error {
			return env.waitInt64Until(t.Context(), "", "SELECT count(*) FROM no_such_table", "1", func(n int64) bool { return n == 1 })
		}},
		{"waitDMLJobState", func() error { return env.waitDMLJobState(t.Context(), "", jid, "SUCCEEDED") }},
		{"waitDMLJobStateFenced", func() error { return env.waitDMLJobStateFenced(t.Context(), "tenant-0", "tok", jid, "SUCCEEDED") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.call()
			if got == nil || !strings.Contains(got.Error(), "no_such_table") {
				t.Fatalf("%s err = %v, want server error mentioning no_such_table", tc.name, got)
			}
			if connect.CodeOf(got) != connect.CodeNotFound {
				t.Fatalf("%s code = %v, want %v", tc.name, connect.CodeOf(got), connect.CodeNotFound)
			}
		})
	}
}
