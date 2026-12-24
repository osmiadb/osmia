package queryprocessor

import (
	"context"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// StartJob registers the job of the statement sql, START JOB [CROSS TENANT]
// <statement>, with the named parameters params and the tenant ID tn, or
// with none for the zero ID.
//
// The first keywords of the statement and tn alone decide the shard that
// registers the job, with no read of the catalog: the Meta Shard for START
// JOB ALTER TABLE and START JOB CROSS TENANT, which a request with a tenant
// ID cannot send, the shard of the tenant for another statement with a
// tenant ID, and the Global Shard for one without. That shard checks the
// statement and its parameters on its last committed state, as a statement
// of a transaction binds. This server runs no job, so a statement that
// passes the checks fails with UNIMPLEMENTED.
//
// fence is the digest of the fence_token of the request, or the zero Digest
// when it has none. A job of a tenant passes the fence of the tenant in the
// state that checks the statement first (fences.go).
func (p *Processor) StartJob(ctx context.Context, tn tenant.Key, fence fencetoken.Digest, sql string, params ParamMap, cap auth.JobCap) error {
	if err := cap.CheckTenant(tn); err != nil {
		return err
	}
	parsed, err := parse(sql, statements.RpcStartJob, tn, params, false)
	if err != nil {
		return err
	}
	j, ok := parsed.Statement.(*syntax.StartJob)
	if !ok {
		return fmt.Errorf("the statement of the class of START JOB is a %s", parsed.Statement.Kind().Name())
	}
	meta := metaJob(j)
	var target Shard
	targetShard := shardmap.GlobalID
	switch id, ok := tn.Get(); {
	case meta:
		targetShard = shardmap.MetaID
		if p.sharedRefs.IsMultiShard() {
			target = p.router.Meta()
		}
	case ok:
		sh, err := p.router.ShardForTenant(tn.TypeID(), id)
		if err != nil {
			return err
		}
		target, targetShard = sh, sh.ID()
	case p.sharedRefs.IsMultiShard():
		target = p.router.Global()
	}
	if target != nil {
		if sp, ok := target.Processor(); ok && sp != p {
			return sp.checkJob(ctx, tn, fence, parsed, params, targetShard, cap)
		}
	}
	return p.checkJob(ctx, tn, fence, parsed, params, targetShard, cap)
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
	return checkParamNamesWithStep(params, stepParams, paramsList)
}

// checkJob binds the parsed statement of START JOB with the named
// parameters params on the last committed state of the shard targetShard,
// whose processor p is, after it checked the fence of the tenant tn in
// that state with the digest fence of the fence_token of the request. It
// fails with the error of the fence or of the bind, or with UNIMPLEMENTED
// when the statement binds.
func (p *Processor) checkJob(ctx context.Context, tn tenant.Key, fence fencetoken.Digest, parsed *syntax.Parsed, params ParamMap, targetShard ids.ShardID, cap auth.JobCap) (retErr error) {
	ctx, h, err := registerInFlight(p, ctx, inflight.KindQuery, cap.Principal(), tn, requestTag(ctx), p.now(), initialShape([]*syntax.Parsed{parsed}))
	if err != nil {
		return err
	}
	defer func() {
		retErr = finalizeInFlight(h, retErr)
		h.Close()
	}()
	req := newRequest(ctx, tn)
	if err := p.slots.Begin(slotgate.KindQuery); err != nil {
		return err
	}
	defer p.slots.End(slotgate.KindQuery)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return err
	}
	s, err := p.confirmedSnapshot(ctx, 0)
	if err != nil {
		return err
	}
	q := multiview.NewSingleView(s, nil, req)
	cp, bindErr := p.plans.LookupPlan(q, parsed, bind.Request{Scope: bind.ScopeOf(q.Tenant())}, nil)
	err = p.auth.job(q.AuthSnapshot, cap, q.Tenant(), parsed.Statement.Kind(), cp.Bound)
	if err == nil {
		err = p.admitRead(s.Get, req.Tenant(), fence)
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
		ss.record(req, parsed, err, ss.elapsedSince(start), 0, 0, 0, nil, false, true, nil)
	}
	if cerr := q.Close(); cerr != nil {
		return errors.Join(err, cerr)
	}
	return err
}

// ControlJob changes the state of a job with the statement sql of the class
// of job control, such as PAUSE JOB, with the named parameters params and
// the tenant ID tn, or with none for the zero ID. tn alone decides the shard
// of the job, with no read of the catalog: the shard of the tenant for a
// job of one tenant, and the Meta Shard and the Global Shard for any other
// job. This server runs no job, so a statement whose parameters pass the
// checks fails with UNIMPLEMENTED.
//
// fence is the digest of the fence_token of the request, or the zero Digest
// when it has none. A statement on a job of a tenant passes the fence of
// the last entry of the shard of the tenant first, except PAUSE JOB and
// KILL JOB without a token, which stop a job whatever the fence
// (fences.go).
func (p *Processor) ControlJob(ctx context.Context, tn tenant.Key, fence fencetoken.Digest, sql string, params ParamMap, cap auth.JobCap) error {
	if err := cap.CheckTenant(tn); err != nil {
		return err
	}
	parsed, err := parse(sql, statements.RpcControlJob, tn, params, false)
	if err != nil {
		return err
	}
	if err := checkParamNames(params, parsed.ParamTokens); err != nil {
		return err
	}
	targetShard := shardmap.MetaID
	var sh Shard
	if id, ok := tn.Get(); ok {
		sh, err = p.router.ShardForTenant(tn.TypeID(), id)
		if err != nil {
			return err
		}
		targetShard = sh.ID()
	}
	release, err := p.slots.BeginSlot(slotgate.Bypass)
	if err != nil {
		return err
	}
	defer release()
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return err
	}
	if err := p.auth.controlJob(ctx, cap, tn); err != nil {
		return err
	}
	if _, ok := tn.Get(); ok {
		kind := parsed.Statement.Kind()
		stops := kind == statements.PauseJob || kind == statements.KillJob
		if fence.Has() || !stops {
			owner := p
			if sh != nil {
				if sp, ok := sh.Processor(); ok {
					owner = sp
				}
			}
			cur, fenced, err := owner.adj.TenantFence(sharedrefs.RefTenant(tn))
			if err != nil {
				return err
			}
			if err := owner.decideFence(tn, cur, fenced, fence, commitrequest.FenceTransition{}); err != nil {
				return err
			}
		}
	}
	return dberr.NewMsg(reasons.Unimplemented, dberr.Sprintf("this server does not run %s", dberr.IdentOf(parsed.Statement.Kind())))
}
