//go:build osmiatest

package harness

import (
	"bytes"
	"context"
	"fmt"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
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
