//go:build osmiatest

package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func sameShardOrderedTenantsFor(layout sqlmodel.TenantLayout) (first, second string) {
	sm := shardmap.Default()
	tt := layout.Base()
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

func (e *jobEnv) execCatalogSteps(ctx context.Context, steps []history.Step) error {
	sqls := make([]string, len(steps))
	for i, s := range steps {
		sqls[i] = s.SQL
	}
	return e.execCatalog(ctx, sqls...)
}

func (e *jobEnv) execTenantTxSQL(ctx context.Context, tenantID string, sqls ...string) error {
	steps := make([]history.Step, len(sqls))
	for i, s := range sqls {
		steps[i] = history.Step{SQL: s}
	}
	return e.execTenantTxSteps(ctx, tenantID, steps)
}

func (e *jobEnv) execTenantTxSteps(ctx context.Context, tenantID string, steps []history.Step) error {
	all := make([]history.Step, 0, len(steps)+1)
	all = append(all, workload.MarkerStepIn(tenantID, e.nextMarker()))
	all = append(all, steps...)
	txReq := history.ExecuteTxRequest{Steps: all}
	return sendM33TxRequest(ctx, e.client, e.life, history.Request{
		EntryPoint: history.EntryGRPC,
		Tenant:     opt.Some(tenantID),
		Tag:        opt.Some("dml.job.tenant"),
		Body:       txReq,
	}, txReq, e.opRec, true)
}

func (e *jobEnv) waitInt64Equal(ctx context.Context, tenantID, sqlText string, want int64) error {
	return e.waitInt64Until(ctx, tenantID, sqlText, fmt.Sprintf("%d", want), func(got int64) bool {
		return got == want
	})
}

func (e *jobEnv) waitInt64Until(ctx context.Context, tenantID, sqlText, want string, match func(int64) bool) error {
	req := &osmiav1.QueryRequest{Sql: sqlText}
	if tenantID != "" {
		req.Tenant = dmlTenantKeyProto(tenantID)
	}
	var last int64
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
			last = rows[0].GetValues()[0].GetInt64Value()
			if match(last) {
				return nil
			}
		}
		<-clock.NewTimer(clock.Real{}, jobPollInterval).C()
	}
	return fmt.Errorf("query %q stayed at %d, want %s", sqlText, last, want)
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

func dmlParamsProto(vals []history.Value) map[string]*osmiav1.Value {
	if len(vals) == 0 {
		return nil
	}
	out := make(map[string]*osmiav1.Value, len(vals))
	for i, v := range vals {
		key := fmt.Sprintf("p%d", i+1)
		if v.Bytes != nil {
			out[key] = &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: []byte(*v.Bytes)}}
		}
	}
	return out
}

func (e *jobEnv) execDMLJobPlan(ctx context.Context, tn0, tn1 string) error {
	createSteps := workload.DMLJobCreateSteps()
	createSteps = append([]history.Step{createSteps[0], {SQL: workload.CreateTenantMarkerTable}}, createSteps[1:]...)
	if err := e.execCatalogSteps(ctx, createSteps); err != nil {
		return err
	}
	if err := e.execTxSteps(ctx, workload.DMLJobSetupSteps()); err != nil {
		return err
	}
	if err := e.execTenantTxSQL(ctx, tn0,
		fmt.Sprintf("INSERT INTO %s (g, id, n, big) VALUES ('%s', 1, 10, X'%x'), ('%s', 2, 0, X'%x')",
			workload.DMLJobTenantTable,
			tn0, bytes.Repeat([]byte("a"), workload.DMLJobLargeColBytes),
			tn0, bytes.Repeat([]byte("b"), workload.DMLJobLargeColBytes),
		),
	); err != nil {
		return err
	}
	if err := e.execTenantTxSQL(ctx, tn1,
		fmt.Sprintf("INSERT INTO %s (g, id, n, big) VALUES ('%s', 1, 5, X'%x')",
			workload.DMLJobTenantTable,
			tn1, bytes.Repeat([]byte("c"), workload.DMLJobLargeColBytes),
		),
	); err != nil {
		return err
	}
	plan := workload.DMLJobPlan(workload.DMLJobConfig{Tenant: tn0})
	var lastJobID ids.JobID
	bgPaused := false
	resumeBG := func() error {
		if !bgPaused {
			return nil
		}
		bgPaused = false
		return e.controlBackground(ctx, "RESUME")
	}
	defer func() { _ = resumeBG() }()
	for i := 0; i < len(plan); i++ {
		step := plan[i]
		tn, _ := step.Tenant.Get()
		if act, isCtrl := step.ControlAction.Get(); isCtrl {
			if err := e.controlDMLJob(ctx, tn, act, lastJobID); err != nil {
				return err
			}
			switch act {
			case history.JobControlPause:
				if err := e.waitDMLJobState(ctx, tn, lastJobID, "PAUSED"); err != nil {
					return err
				}
			case history.JobControlResume:
				if err := e.waitDMLJobState(ctx, tn, lastJobID, "RUNNING"); err != nil {
					return err
				}
				if err := resumeBG(); err != nil {
					return err
				}
				if err := e.waitDMLJobState(ctx, tn, lastJobID, "SUCCEEDED"); err != nil {
					return err
				}
			case history.JobControlKill:
				if err := e.waitDMLJobState(ctx, tn, lastJobID, "KILLED"); err != nil {
					return err
				}
				if err := resumeBG(); err != nil {
					return err
				}
			}
			continue
		}
		// Pause background before starting a single-tenant job that the next
		// plan step will immediately PAUSE or KILL.
		if i+1 < len(plan) && plan[i+1].ControlAction.IsSome() {
			if err := e.controlBackground(ctx, "PAUSE"); err != nil {
				return err
			}
			bgPaused = true
		}
		jid, err := e.startDMLJob(ctx, tn, step.SQL, dmlParamsProto(step.Params))
		if err != nil {
			return err
		}
		lastJobID = jid
		if i+1 < len(plan) && plan[i+1].ControlAction.IsSome() {
			continue
		}
		if err := e.waitDMLJobState(ctx, tn, jid, "SUCCEEDED"); err != nil {
			return err
		}
	}
	return resumeBG()
}

// execTTLPlan creates the table TTL workload stream and tables, inserts
// expired and future rows anchored to now (so callers with distinct clocks
// such as 2026-06-01 or 2100-02-01 keep future rows alive), and waits for the
// background TTL worker to expire the past rows so all table TTL oracle scenes
// fire before shutdown or backup.
func (e *jobEnv) execTTLPlan(ctx context.Context, tn0 string, now time.Time) error {
	pastTS := now.Add(-time.Hour).UTC().Format(time.RFC3339)
	futureTS := now.Add(48 * time.Hour).UTC().Format(time.RFC3339)
	if err := e.execCatalogSteps(ctx, workload.TTLCreateSteps()); err != nil {
		return err
	}
	rowSteps := []history.Step{
		{
			SQL:    "INSERT INTO " + workload.TTLRowTable + " (id, exp, kind, big) VALUES ($p1, TIMESTAMP '" + pastTS + "', $p2, $p3)",
			Params: []history.Value{history.Int64Value(1), history.StringValue("emit"), workload.TTLBigBytes('e')},
		},
		{
			SQL:    "INSERT INTO " + workload.TTLRowTable + " (id, exp, kind, big) VALUES ($p1, TIMESTAMP '" + pastTS + "', $p2, $p3)",
			Params: []history.Value{history.Int64Value(2), history.StringValue("skip"), workload.TTLBigBytes('s')},
		},
		{
			SQL:    "INSERT INTO " + workload.TTLRowTable + " (id, exp, kind, big) VALUES ($p1, TIMESTAMP '" + futureTS + "', $p2, $p3)",
			Params: []history.Value{history.Int64Value(3), history.StringValue("emit"), workload.TTLBigBytes('f')},
		},
	}
	if err := e.execTxSteps(ctx, rowSteps); err != nil {
		return err
	}
	colSteps := []history.Step{
		{
			SQL:    "INSERT INTO " + workload.TTLColTable + " (id, exp, big, tag, keep_big, uq) VALUES ($p1, TIMESTAMP '" + pastTS + "', $p2, $p3, $p4, $p5)",
			Params: []history.Value{history.Int64Value(1), workload.TTLBigBytes('b'), history.StringValue("active"), workload.TTLBigString("k"), history.StringValue("u1")},
		},
		{
			SQL:    "INSERT INTO " + workload.TTLColTable + " (id, exp, big, tag, keep_big, uq) VALUES ($p1, TIMESTAMP '" + pastTS + "', $p2, $p3, $p4, $p5)",
			Params: []history.Value{history.Int64Value(2), history.BytesValue([]byte{0x01, 0x02}), history.StringValue("expired"), history.StringValue("stay"), history.NullValue()},
		},
		{
			SQL:    "INSERT INTO " + workload.TTLColTable + " (id, exp, big, tag, keep_big, uq) VALUES ($p1, TIMESTAMP '" + futureTS + "', $p2, $p3, $p4, $p5)",
			Params: []history.Value{history.Int64Value(3), workload.TTLBigBytes('z'), history.StringValue("future"), workload.TTLBigString("q"), history.StringValue("u3")},
		},
	}
	if err := e.execTxSteps(ctx, colSteps); err != nil {
		return err
	}
	tnSteps := []history.Step{
		{
			SQL:    "INSERT INTO " + workload.TTLTenantTable + " (g, id, row_exp, col_exp, note, big) VALUES ('" + tn0 + "', $p1, TIMESTAMP '" + pastTS + "', TIMESTAMP '" + pastTS + "', $p2, $p3)",
			Params: []history.Value{history.Int64Value(1), history.StringValue("both"), workload.TTLBigBytes('m')},
		},
		{
			SQL:    "INSERT INTO " + workload.TTLTenantTable + " (g, id, row_exp, col_exp, note, big) VALUES ('" + tn0 + "', $p1, $p2, TIMESTAMP '" + pastTS + "', $p3, $p4)",
			Params: []history.Value{history.Int64Value(2), history.NullValue(), history.StringValue("clear"), workload.TTLBigBytes('n')},
		},
		{
			SQL:    "INSERT INTO " + workload.TTLTenantTable + " (g, id, row_exp, col_exp, note, big) VALUES ('" + tn0 + "', $p1, TIMESTAMP '" + futureTS + "', TIMESTAMP '" + futureTS + "', $p2, $p3)",
			Params: []history.Value{history.Int64Value(3), history.StringValue("future"), workload.TTLBigBytes('p')},
		},
	}
	if err := e.execTenantTxSteps(ctx, tn0, tnSteps); err != nil {
		return err
	}
	if err := e.waitInt64Until(ctx, "", "SELECT count(*) FROM "+workload.TTLRowTable, "<= 1", func(n int64) bool { return n <= 1 }); err != nil {
		return err
	}
	if err := e.waitInt64Until(ctx, "", "SELECT count(*) FROM "+workload.TTLColTable+" WHERE tag = 'expired'", ">= 2", func(n int64) bool { return n >= 2 }); err != nil {
		return err
	}
	if err := e.waitInt64Until(ctx, tn0, "SELECT count(*) FROM "+workload.TTLTenantTable+" WHERE note = ''", ">= 1", func(n int64) bool { return n >= 1 }); err != nil {
		return err
	}
	return e.waitInt64Until(ctx, tn0, "SELECT count(*) FROM "+workload.TTLTenantTable, "<= 2", func(n int64) bool { return n <= 2 })
}
