package queryprocessor

import (
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// StartJobRequest carries the parameters of one StartJob RPC call.
type StartJobRequest struct {
	Tenant    tenant.Key
	Fence     fencetoken.Digest
	SQL       string
	Key       *Idempotency
	DryRun    bool
	Cap       auth.JobCap
	SetResult func(jobID string)
}

// StartJobResult carries the outcome of one StartJob RPC call.
type StartJobResult struct {
	JobID    string
	Replayed bool
}

// StartJob registers the job of req.SQL, START JOB [CROSS TENANT] <statement>,
// with the named parameters params and the tenant ID req.Tenant, or with
// none for the zero ID.
//
// The first keywords of the statement and req.Tenant alone decide the shard
// that registers the job, with no read of the catalog: the Meta Shard for
// START JOB ALTER TABLE and START JOB CROSS TENANT (which a request with a
// tenant ID cannot send), the shard of the tenant for another statement with a
// tenant ID, and the Global Shard for one without. START JOB ALTER TABLE ...
// ADD INDEX commits the staged catalog change, job record (0x06), and optional
// idempotency record (0x05) atomically on the Meta Shard; single-partition
// START JOB { UPDATE | DELETE | INSERT ... SELECT } registers an
// active_dml_job (0x2a) and its job_data (0x2b) keys on the owning Data Shard;
// CROSS TENANT DML registers on the Meta Shard. Destination tables with ON
// DELETE EMIT INTO hooks fail with UNIMPLEMENTED after binding and privilege
// checks.
func (p *Processor) StartJob(ctx context.Context, req StartJobRequest, params ParamMap) (StartJobResult, TxMeta, error) {
	if err := req.Cap.CheckTenant(req.Tenant); err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	parsed, err := parse(req.SQL, statements.RpcStartJob, req.Tenant, params, false)
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	j, ok := parsed.Statement.(*syntax.StartJob)
	if !ok {
		return StartJobResult{}, TxMeta{}, fmt.Errorf("the statement of the class of START JOB is a %s", parsed.Statement.Kind().Name())
	}
	meta := metaJob(j)
	var target Shard
	targetShard := shardmap.GlobalID
	switch id, ok := req.Tenant.Get(); {
	case meta:
		targetShard = shardmap.MetaID
		if p.sharedRefs.IsMultiShard() {
			target = p.router.Meta()
		}
	case ok:
		sh, err := p.router.ShardForTenant(req.Tenant.TypeID(), id)
		if err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		target, targetShard = sh, sh.ID()
	case p.sharedRefs.IsMultiShard():
		target = p.router.Global()
	}
	if target != nil {
		if sp, ok := target.Processor(); ok && sp != p {
			return sp.checkJob(ctx, req, params, parsed, targetShard)
		}
	}
	return p.checkJob(ctx, req, params, parsed, targetShard)
}

// metaJob reports whether the Meta Shard registers the job of j.
func metaJob(j *syntax.StartJob) bool {
	return j.CrossTenant || j.Statement.Kind() == statements.AlterTable
}

// startJobOf returns the START JOB of s, which is START JOB or EXPLAIN START
// JOB, or nil for another statement.
func startJobOf(s syntax.Statement) *syntax.StartJob {
	if e, ok := s.(*syntax.Explain); ok {
		s = e.Statement
	}
	j, _ := s.(*syntax.StartJob)
	return j
}

// checkJobRequest checks the request of START JOB j, whose parameters are
// paramsList, with the tenant ID tn, named parameters params, and optional
// stepParams bound from earlier steps. A request with a tenant ID cannot send
// a job that the Meta Shard registers.
func checkJobRequest(j *syntax.StartJob, paramsList []*syntax.Param, tn tenant.Key, params ParamMap, stepParams map[string]StepRef) error {
	if _, ok := tn.Get(); ok && metaJob(j) {
		return dberr.New(reasons.InvalidRequest, "a request with a tenant ID cannot send START JOB ALTER TABLE or START JOB CROSS TENANT, whose job the Meta Shard registers; send it without a tenant ID")
	}
	return checkParamNamesWithStep(params, stepParams, paramsList, bind.CheckDMLJobSyntaxStmt(j) || bind.CheckCrossTenantDMLJobSyntaxStmt(j))
}

// checkJob executes START JOB on targetShard (whose processor p is): it
// registers the call in inflight.Registry, dispatches Meta ALTER TABLE jobs to
// startDDLJob, CROSS TENANT DML jobs to startCrossTenantDMLJob, and
// single-partition UPDATE / DELETE / INSERT ... SELECT jobs to startDMLJob,
// binding any other unsupported forms before returning UNIMPLEMENTED.
func (p *Processor) checkJob(ctx context.Context, req StartJobRequest, params ParamMap, parsed *syntax.Parsed, targetShard ids.ShardID) (res StartJobResult, meta TxMeta, retErr error) {
	ctx, h, err := registerInFlight(p, ctx, inflight.KindQuery, req.Cap.Principal(), req.Tenant, requestTag(ctx), p.now(), initialShape([]*syntax.Parsed{parsed}))
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	defer func() {
		retErr = finalizeInFlight(h, retErr)
		h.Close()
	}()
	if err := p.slots.Begin(slotgate.KindQuery); err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	defer p.slots.End(slotgate.KindQuery)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	if j := startJobOf(parsed.Statement); j != nil && metaJob(j) && !j.CrossTenant {
		return startDDLJob(p, ctx, req, params, parsed)
	}
	if j := startJobOf(parsed.Statement); j != nil && bind.CheckCrossTenantDMLJobSyntaxStmt(j) {
		return startCrossTenantDMLJob(p, ctx, req, params, parsed)
	}
	if j := startJobOf(parsed.Statement); j != nil && bind.CheckDMLJobSyntaxStmt(j) {
		return startDMLJob(p, ctx, req, params, parsed)
	}
	acctReq := newRequest(ctx, req.Tenant)
	s, err := p.confirmedSnapshot(ctx, 0)
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	q := multiview.NewSingleView(s, nil, acctReq)
	cp, bindErr := p.plans.LookupPlan(q, parsed, bind.Request{Scope: bind.ScopeOf(q.Tenant())}, nil)
	err = p.auth.job(q.AuthSnapshot, req.Cap, q.Tenant(), parsed.Statement.Kind(), cp.Bound)
	if err == nil {
		err = p.admitRead(s.Get, acctReq.Tenant(), req.Fence)
	}
	if err == nil {
		ss := stmtStatsOf(p)
		start := ss.startTime()
		err = bindErr
		if err == nil {
			_, err = boundParamValues(params)(cp.Bound.Params, cp.Bound.Optionals)
		}
		if err == nil {
			err = dberr.New(reasons.Unimplemented, "this server does not run the job of START JOB")
		}
		ss.record(acctReq, parsed, err, ss.elapsedSince(start), 0, 0, 0, nil, false, true, nil)
	}
	if cerr := q.Close(); cerr != nil {
		return StartJobResult{}, TxMeta{}, errors.Join(err, cerr)
	}
	return StartJobResult{}, TxMeta{}, err
}

// ControlJobResult carries the outcome of one ControlJob RPC call.
type ControlJobResult struct {
	State   string
	Changed bool
}

// ControlJob changes the state of a job with the statement sql of the class
// of job control (PAUSE JOB, RESUME JOB, KILL JOB), with the named parameters
// params and the tenant ID tn, or with none for the zero ID. tn alone decides
// the target scope without reading the catalog: the shard of the tenant for a
// single-tenant job, and the Meta Shard and Global Shard for any other job
// (with no fan-out to Tenant Shards).
//
// ControlJob uses slotgate.Bypass so it never consumes a counted query or
// transaction slot while remaining tracked by graceful shutdown drain.
//
// fence is the digest of the fence_token of the request, or the zero Digest
// when it has none. A statement on a job of a tenant passes the fence of
// the last entry of the shard of the tenant first, except PAUSE JOB and
// KILL JOB without a token, which stop a job whatever the fence.
func (p *Processor) ControlJob(ctx context.Context, tn tenant.Key, fence fencetoken.Digest, sql string, params ParamMap, cap auth.JobCap) (ControlJobResult, error) {
	return controlJob(p, ctx, tn, fence, sql, params, cap)
}
