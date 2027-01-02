package server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/server/internal/boundary"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/consumegate"
	"github.com/osmiadb/osmia/internal/server/internal/idempotency"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
	"github.com/osmiadb/osmia/internal/version"
)

// databaseService serves DatabaseService. A method that it does not define
// returns UNIMPLEMENTED.
type databaseService struct {
	osmiav1connect.UnimplementedDatabaseServiceHandler
	d             Deps
	reg           *metrics.Registry
	gate          *lifecycle.PhaseGate
	conns         *conns.Conns
	cg            *consumegate.Gate
	sessions      *session.Registry
	boundary      *boundary.Table
	beforeEndSend func()
}

func newDatabaseService(d Deps, reg *metrics.Registry, gate *lifecycle.PhaseGate, cs *conns.Conns, cg *consumegate.Gate, sessions *session.Registry) *databaseService {
	return &databaseService{d: d, reg: reg, gate: gate, conns: cs, cg: cg, sessions: sessions}
}

func (s *databaseService) registerStream(ctx context.Context, kind session.StreamKind, st *conns.Stream, fail func(error), recheck func(auth.LivePrincipal) error) (func(), error) {
	p, ok := principalFromContext(ctx)
	if !ok {
		return func() {}, nil
	}
	unreg, err := s.sessions.RegisterStream(kind, p, s.d.Clock.WallNow(), s.evictStream(st, fail), recheck)
	if err != nil {
		if af, isAF := errors.AsType[*auth.AuthFailureError](err); isAF {
			s.reg.AuthFailed(af.Cause)
		}
		return nil, err
	}
	return unreg, nil
}

func (s *databaseService) evictStream(st *conns.Stream, fail func(error)) func(error) {
	return func(err error) {
		if fail != nil {
			fail(err)
			return
		}
		if derr := st.Evict(err); derr != nil {
			_ = s.d.Halt.Stop(context.Background(), derr)
		}
	}
}

// sendOnStream runs send under st's send tracking so Evict and EndConsumes
// schedule bounded write deadlines instead of resetting completed HTTP/2
// sends. sent is false when BeginSend rejected the send or EndSend halted.
func (s *databaseService) sendOnStream(ctx context.Context, st *conns.Stream, send func() error) (sent bool, err error) {
	return s.sendOnStreamWithTimeout(ctx, st, 0, send)
}

func (s *databaseService) sendOnStreamWithTimeout(ctx context.Context, st *conns.Stream, timeout time.Duration, send func() error) (sent bool, err error) {
	if err := st.BeginSendWithTimeout(timeout); err != nil {
		return false, err
	}
	err = send()
	if ferr := st.TakeFlushErr(); err == nil && ferr != nil {
		if isWriteTimeout(ferr) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			err = ferr
		} else {
			err = dberr.New(reasons.Cancelled, "the client disconnected while flushing the stream")
		}
	}
	if s.beforeEndSend != nil {
		s.beforeEndSend()
	}
	if derr := st.EndSend(err); derr != nil {
		return false, s.d.Halt.Stop(ctx, derr)
	}
	return true, err
}

// GetServerInfo returns the version of this build and the level of the
// finalized features.
func (*databaseService) GetServerInfo(context.Context, *osmiav1.GetServerInfoRequest) (*osmiav1.GetServerInfoResponse, error) {
	return &osmiav1.GetServerInfoResponse{Version: version.String(), FeatureLevel: version.FeatureLevel()}, nil
}

// ExecuteTx runs the steps of the request as one batch transaction, with
// the tenant ID of the request. A request with an idempotency key gets the
// first response of the key, with replayed, when the key has a valid record
// of the same request. A request with read_only reads one snapshot, and a
// request with dry_run runs its steps and drops their writes: neither
// commits. The response has the catalog version that the batch read or
// made final in its header.
func (s *databaseService) ExecuteTx(ctx context.Context, req *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	tag, err := parseRequestTag(req.GetTag(), "ExecuteTxRequest")
	if err != nil {
		return nil, err
	}
	fence, err := fenceDigest(req.GetFenceToken(), req.GetTenant(), "ExecuteTxRequest")
	if err != nil {
		return nil, err
	}
	if err := refuseUncommitted(executeTxCommitMode(req), req.GetIdempotencyKey() != "" || req.GetIdempotencyTtl() != nil, "ExecuteTxRequest"); err != nil {
		return nil, err
	}
	if err := refuseAfterStamp(executeTxCommitMode(req), req.GetAfterStamp() != "", "ExecuteTxRequest"); err != nil {
		return nil, err
	}
	var res *osmiav1.ExecuteTxResponse
	key, err := idempotency.Batch(req, fence, &res)
	if err != nil {
		return nil, err
	}
	steps, err := toSteps(req.GetSteps(), "the batch has no step; a batch has at least one")
	if err != nil {
		return nil, err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	ctx = queryprocessor.WithRequestTag(ctx, tag)
	tn, lpOpt, err := s.resolveTenantWithScope(ctx, l, req.GetTenant(), "ExecuteTxRequest")
	if err != nil {
		return nil, err
	}
	dc, err := s.dataTxCapFrom(lpOpt, tn)
	if err != nil {
		return nil, err
	}
	var matchedTenants []boundary.TenantFilter
	skipBoundary := req.GetReadOnly() || req.GetDryRun()
	if !skipBoundary && s.boundary != nil && s.boundary.HasActive() {
		matchedTenants, err = s.resolveMatchedRuleTenants(ctx, l, tn)
		if err != nil {
			return nil, err
		}
	}
	var preCommitOnce func() error
	if !skipBoundary && s.boundary != nil {
		preCommitOnce = func() error {
			return s.boundary.MatchPreCommit(boundary.TxBatch, matchedTenants, tag)
		}
	}
	var wm string
	candidateStamp := strings.Repeat("0", stamp.EncodedLen)
	fit := func(rs []queryprocessor.Result) error {
		res = &osmiav1.ExecuteTxResponse{Results: stepResults(rs), Watermark: wm, Stamp: candidateStamp}
		return fitResponse(res)
	}
	_, meta, err := l.ExecuteBatch(ctx, queryprocessor.Batch{
		Tenant:        tn,
		Steps:         steps,
		Fit:           fit,
		PreCommitOnce: preCommitOnce,
		Key:           key,
		ReadOnly:      req.GetReadOnly(),
		DryRun:        req.GetDryRun(),
		Fence:         fence,
		MinWatermark:  req.GetMinWatermark(),
		AfterStamp:    req.GetAfterStamp(),
		SetWatermark:  func(w string) { wm = w },
		Auth:          queryprocessor.DataBatch(dc),
	})
	if err != nil {
		return nil, s.recordIfAuthFailure(err)
	}
	if !skipBoundary && s.boundary != nil && !res.GetReplayed() {
		if err := s.boundary.MatchAfterCommit(boundary.TxBatch, matchedTenants, tag); err != nil {
			return nil, err
		}
	}
	if meta.Watermark != "" {
		res.Watermark = meta.Watermark
	}
	res.Stamp = meta.Stamp
	setCatalogVersionHeader(ctx, meta.CatalogVersion)
	return res, nil
}

type tenantResolver interface {
	ResolveTenant(ctx context.Context, typ, id string, of dberr.Msg) (tenant.Key, error)
}

// resolveMatchedRuleTenants resolves active boundary rule tenant filters once
// before commit so AFTER_COMMIT evaluation performs zero catalog lookups.
// Lookup misses (ObjectNotFound, InvalidRequest, InvalidValue, such as a rule
// registered before CREATE TENANT TYPE) count as non-matching; operational
// *dberr.Error failures such as LeaderUnavailable and all non-*dberr.Error
// errors are returned.
func (s *databaseService) resolveMatchedRuleTenants(ctx context.Context, l tenantResolver, tn tenant.Key) ([]boundary.TenantFilter, error) {
	filters := s.boundary.ActiveTenantFilters()
	if len(filters) == 0 {
		return nil, nil
	}
	var matched []boundary.TenantFilter
	for _, f := range filters {
		var rawType string
		if typ, ok := f.Type.Get(); ok {
			rawType = typ.Canonical()
		}
		wantKey, err := l.ResolveTenant(ctx, rawType, f.ID, dberr.Sprintf("the tenant filter of a boundary rule"))
		if err != nil {
			if isTenantLookupMiss(err) {
				continue
			}
			return nil, err
		}
		if wantKey == tn {
			matched = append(matched, f)
		}
	}
	return matched, nil
}

// isTenantLookupMiss reports whether err is a tenant-lookup miss from
// ResolveTenant. Operational *dberr.Error failures such as LeaderUnavailable
// and all non-*dberr.Error errors return false.
func isTenantLookupMiss(err error) bool {
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return false
	}
	r := de.Reason()
	return r == reasons.ObjectNotFound || r == reasons.InvalidRequest || r == reasons.InvalidValue
}

// txCommitMode identifies the execution and commit mode of a batch or catalog
// transaction request.
type txCommitMode uint8

const (
	txCommitWrite txCommitMode = iota
	txCommitReadOnly
	txCommitDryRun
	txCommitReadOnlyDryRun
)

func executeTxCommitMode(req *osmiav1.ExecuteTxRequest) txCommitMode {
	switch {
	case req.GetReadOnly() && req.GetDryRun():
		return txCommitReadOnlyDryRun
	case req.GetReadOnly():
		return txCommitReadOnly
	case req.GetDryRun():
		return txCommitDryRun
	default:
		return txCommitWrite
	}
}

func executeCatalogTxCommitMode(req *osmiav1.ExecuteCatalogTxRequest) txCommitMode {
	if req.GetDryRun() {
		return txCommitDryRun
	}
	return txCommitWrite
}

// refuseKeyed returns INVALID_REQUEST when keyed is true for a request of
// message whose field makes the transaction commit nothing.
func refuseKeyed(keyed bool, field, message dberr.ConstMsg) error {
	if !keyed {
		return nil
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field %s of %s is set with an idempotency key or TTL; a transaction that commits nothing has no record to replay, so leave out idempotency_key and idempotency_ttl", dberr.Const(field), dberr.Const(message)))
}

// refuseUncommitted returns INVALID_REQUEST when a request of the message
// message, such as ExecuteTxRequest, combines modes that do not go together:
// read_only with dry_run, and read_only or dry_run with an idempotency key or
// TTL. A request with read_only or dry_run commits nothing, so a record of a
// key would replay nothing.
func refuseUncommitted(commit txCommitMode, keyed bool, message dberr.ConstMsg) error {
	switch commit {
	case txCommitWrite:
		return nil
	case txCommitReadOnlyDryRun:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the fields read_only and dry_run of %s are both set; a read-only transaction commits nothing already, so set one of them", dberr.Const(message)))
	case txCommitReadOnly:
		return refuseKeyed(keyed, "read_only", message)
	case txCommitDryRun:
		return refuseKeyed(keyed, "dry_run", message)
	}
	return nil
}

// refuseAfterStamp returns INVALID_REQUEST when a request of message sets
// after_stamp together with read_only or dry_run.
func refuseAfterStamp(commit txCommitMode, hasAfterStamp bool, message dberr.ConstMsg) error {
	if !hasAfterStamp {
		return nil
	}
	msg := dberr.Const(message)
	switch commit {
	case txCommitWrite:
		return nil
	case txCommitReadOnlyDryRun:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the fields read_only and dry_run of %s are both set; a read-only transaction commits nothing already, so set one of them", msg))
	case txCommitReadOnly:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field read_only of %s is set with after_stamp; a read-only transaction commits nothing, so leave out after_stamp", msg))
	case txCommitDryRun:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field dry_run of %s is set with after_stamp; a dry-run transaction commits nothing, so leave out after_stamp", msg))
	}
	return nil
}

// ExecuteCatalogTx runs the statements of the request, which are DDL and
// statements of authentication, as one transaction of the catalog on the
// Meta Shard. A request with an idempotency key gets the first response of
// the key, with replayed, when the key has a valid record of the same
// request. A request with dry_run runs its statements on the catalog of the
// last committed state, with all their checks, and commits nothing. The
// response has in its header the catalog version that the transaction made
// final, or, for a dry run or a transaction that changed nothing, the
// catalog version of its snapshot.
func (s *databaseService) ExecuteCatalogTx(ctx context.Context, req *osmiav1.ExecuteCatalogTxRequest) (*osmiav1.ExecuteCatalogTxResponse, error) {
	tag, err := parseRequestTag(req.GetTag(), "ExecuteCatalogTxRequest")
	if err != nil {
		return nil, err
	}
	if err := refuseUncommitted(executeCatalogTxCommitMode(req), req.GetIdempotencyKey() != "" || req.GetIdempotencyTtl() != nil, "ExecuteCatalogTxRequest"); err != nil {
		return nil, err
	}
	var res *osmiav1.ExecuteCatalogTxResponse
	key, err := idempotency.Catalog(req, &res)
	if err != nil {
		return nil, err
	}
	steps, err := toCatalogSteps(req.GetStatements(), "the catalog transaction has no statement; it has at least one")
	if err != nil {
		return nil, err
	}
	catCap, err := s.catalogTxCap(ctx)
	if err != nil {
		return nil, err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	ctx = queryprocessor.WithRequestTag(ctx, tag)
	fit := func(rs []queryprocessor.Result) error {
		res = &osmiav1.ExecuteCatalogTxResponse{Results: stepResults(rs)}
		return fitResponse(res)
	}
	_, meta, err := l.ExecuteBatch(ctx, queryprocessor.Batch{Steps: steps, Fit: fit, Key: key, DryRun: req.GetDryRun(), Auth: queryprocessor.CatalogBatch(catCap)})
	if err != nil {
		return nil, s.recordIfAuthFailure(err)
	}
	setCatalogVersionHeader(ctx, meta.CatalogVersion)
	return res, nil
}

// StartJob registers the job of the statement of the request, START JOB
// [CROSS TENANT] <statement>, on the shard that its first keywords and the
// tenant ID of the request decide. A dry run validates the statement,
// privileges, limits, and table slot without committing and returns an empty
// job_id. For Meta Shard jobs, the response header carries
// x-osmia-catalog-version. Unbuilt DDL/DML job forms fail with UNIMPLEMENTED.
func (s *databaseService) StartJob(ctx context.Context, req *osmiav1.StartJobRequest) (*osmiav1.StartJobResponse, error) {
	tag, err := parseRequestTag(req.GetTag(), "StartJobRequest")
	if err != nil {
		return nil, err
	}
	fence, err := fenceDigest(req.GetFenceToken(), req.GetTenant(), "StartJobRequest")
	if err != nil {
		return nil, err
	}
	if req.GetDryRun() {
		if err := refuseKeyed(req.GetIdempotencyKey() != "" || req.GetIdempotencyTtl() != nil, "dry_run", "StartJobRequest"); err != nil {
			return nil, err
		}
	}
	var res *osmiav1.StartJobResponse
	key, err := idempotency.StartJob(req, fence, &res)
	if err != nil {
		return nil, err
	}
	ps, err := params(req.GetParams(), dberr.Sprintf("the statement"))
	if err != nil {
		return nil, err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	ctx = queryprocessor.WithRequestTag(ctx, tag)
	tn, lpOpt, err := s.resolveTenantWithScope(ctx, l, req.GetTenant(), "StartJobRequest")
	if err != nil {
		return nil, err
	}
	jc, err := s.jobCapFrom(lpOpt, tn)
	if err != nil {
		return nil, err
	}
	out, meta, err := l.StartJob(ctx, queryprocessor.StartJobRequest{
		Tenant: tn,
		Fence:  fence,
		SQL:    req.GetSql(),
		Key:    key,
		DryRun: req.GetDryRun(),
		Cap:    jc,
		SetResult: func(jobID string) {
			res = &osmiav1.StartJobResponse{JobId: jobID}
		},
	}, ps)
	if err != nil {
		return nil, s.recordIfAuthFailure(err)
	}
	if res == nil {
		res = &osmiav1.StartJobResponse{JobId: out.JobID, Replayed: out.Replayed}
	}
	if meta.CatalogVersion > 0 {
		setCatalogVersionHeader(ctx, meta.CatalogVersion)
	}
	return res, nil
}

// ControlJob runs the statement of the request, of the class of job control,
// for the job of the tenant ID of the request or of no tenant, and returns
// ControlJobResponse with the resulting job State and whether the call Changed
// the state.
func (s *databaseService) ControlJob(ctx context.Context, req *osmiav1.ControlJobRequest) (*osmiav1.ControlJobResponse, error) {
	fence, err := fenceDigest(req.GetFenceToken(), req.GetTenant(), "ControlJobRequest")
	if err != nil {
		return nil, err
	}
	ps, err := params(req.GetParams(), dberr.Sprintf("the statement"))
	if err != nil {
		return nil, err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	tn, lpOpt, err := s.resolveTenantWithScope(ctx, l, req.GetTenant(), "ControlJobRequest")
	if err != nil {
		return nil, err
	}
	jc, err := s.jobCapFrom(lpOpt, tn)
	if err != nil {
		return nil, err
	}
	res, err := l.ControlJob(ctx, tn, fence, req.GetSql(), ps, jc)
	if err != nil {
		return nil, s.recordIfAuthFailure(err)
	}
	return &osmiav1.ControlJobResponse{State: res.State, Changed: res.Changed}, nil
}

// Control runs the statement of the request, of the class of operational
// control, outside any transaction. Its response has no catalog version.
func (s *databaseService) Control(ctx context.Context, req *osmiav1.ControlRequest) (*osmiav1.ControlResponse, error) {
	ps, err := params(req.GetParams(), dberr.Sprintf("the statement"))
	if err != nil {
		return nil, err
	}
	cc, err := s.controlCap(ctx)
	if err != nil {
		return nil, err
	}
	l, err := s.gate.Leader()
	if err != nil {
		return nil, err
	}
	ctx, err = withMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	res, err := l.Control(ctx, req.GetSql(), ps, cc)
	if err != nil {
		return nil, s.recordIfAuthFailure(err)
	}
	return &osmiav1.ControlResponse{Count: res.Count, Changed: res.Changed}, nil
}

// toSteps returns the steps sts of a request as the leader runs them, with
// the index of the step in the metadata of an error. A request with no step
// fails with INVALID_REQUEST and the message empty.
func toSteps(sts []*osmiav1.SqlStep, empty dberr.ConstMsg) ([]queryprocessor.Step, error) {
	if len(sts) == 0 {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Const(empty))
	}
	steps := make([]queryprocessor.Step, len(sts))
	for i, st := range sts {
		step, err := toStepWithRefs(st, i, dberr.Sprintf("the statement %d", i+1), true)
		if err != nil {
			return nil, queryprocessor.AtStep(i, err)
		}
		steps[i] = step
	}
	return steps, nil
}

// stepResults returns the results rs of the steps of a transaction as a
// response has them.
func stepResults(rs []queryprocessor.Result) []*osmiav1.StepResult {
	out := make([]*osmiav1.StepResult, len(rs))
	for i, r := range rs {
		out[i] = stepResult(r)
	}
	return out
}

// toCatalogSteps converts the statements of ExecuteCatalogTx after rejecting
// assert and step_params up front with stepIndex, before decoding bounds or
// binding SQL.
func toCatalogSteps(sts []*osmiav1.SqlStep, empty dberr.ConstMsg) ([]queryprocessor.Step, error) {
	if len(sts) == 0 {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Const(empty))
	}
	steps := make([]queryprocessor.Step, len(sts))
	for i, st := range sts {
		where := dberr.Sprintf("the statement %d", i+1)
		if st.GetAssert() != nil {
			return nil, queryprocessor.AtStep(i, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s of ExecuteCatalogTx has assert; catalog statements do not support assert", where)))
		}
		if len(st.GetStepParams()) > 0 {
			return nil, queryprocessor.AtStep(i, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s of ExecuteCatalogTx has step_params; catalog statements do not support step_params", where)))
		}
		step, err := toStep(st, where)
		if err != nil {
			return nil, queryprocessor.AtStep(i, err)
		}
		steps[i] = step
	}
	return steps, nil
}

// toStep returns st as the leader runs it, rejecting step_params. where names
// the statement in the messages, such as "the statement 2".
func toStep(st *osmiav1.SqlStep, where dberr.Msg) (queryprocessor.Step, error) {
	return toStepWithRefs(st, 0, where, false)
}

// toStepWithRefs converts st into a queryprocessor.Step. When allowStepParams
// is true, step_params entries are validated against st.params and stepIndex;
// otherwise any non-empty step_params map is rejected with INVALID_REQUEST.
func toStepWithRefs(st *osmiav1.SqlStep, stepIndex int, where dberr.Msg, allowStepParams bool) (queryprocessor.Step, error) {
	if !allowStepParams && len(st.GetStepParams()) > 0 {
		return queryprocessor.Step{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s has step_params, which is not supported", where))
	}
	ps, err := params(st.GetParams(), where)
	if err != nil {
		return queryprocessor.Step{}, err
	}
	var stepParams map[string]queryprocessor.StepRef
	if allowStepParams {
		stepParams, err = toStepParams(st.GetStepParams(), st.GetParams(), stepIndex, where)
		if err != nil {
			return queryprocessor.Step{}, err
		}
	}
	a, err := assertion(st.GetAssert(), where)
	if err != nil {
		return queryprocessor.Step{}, err
	}
	return queryprocessor.Step{
		SQL:        st.GetSql(),
		Params:     ps,
		StepParams: stepParams,
		Assert:     a,
		PageSize:   st.GetPageSize(),
		PageToken:  st.GetPageToken(),
	}, nil
}

// toStepParams validates raw step_params in sorted UTF-8 key order without
// echoing untrusted wire parameter or column bytes in error messages.
func toStepParams(raw map[string]*osmiav1.StepRef, rawParams map[string]*osmiav1.Value, stepIndex int, where dberr.Msg) (map[string]queryprocessor.StepRef, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[string]queryprocessor.StepRef, len(raw))
	for idx, key := range slices.Sorted(maps.Keys(raw)) {
		if err := types.CheckName("parameter", key); err != nil {
			return nil, invalidParamName(key, dberr.Sprintf("the step_params entry at sorted index %d of %s", idx, where))
		}
		if _, dup := rawParams[key]; dup {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) of %s also appears in params; send each parameter in one of params and step_params", idx, len(key), where))
		}
		ref := raw[key]
		if ref == nil {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) of %s has no reference", idx, len(key), where))
		}
		if uint64(ref.GetStep()) >= uint64(stepIndex) {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) of %s references step %d, which is not before step %d", idx, len(key), where, ref.GetStep(), stepIndex))
		}
		var proj queryprocessor.StepProjection
		switch p := ref.GetProjection().(type) {
		case *osmiav1.StepRef_Column:
			if p.Column == "" {
				return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) of %s has an empty column name", idx, len(key), where))
			}
			proj = queryprocessor.SingleColumn(p.Column)
		case *osmiav1.StepRef_Columns:
			names := p.Columns.GetNames()
			if p.Columns == nil || len(names) == 0 {
				return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) of %s has no columns; provide at least one column name", idx, len(key), where))
			}
			seen := make(map[string]int, len(names))
			for pos, name := range names {
				if name == "" {
					return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) of %s has an empty column name at position %d", idx, len(key), where, pos+1))
				}
				if prev, dup := seen[name]; dup {
					return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) of %s repeats the column (%d bytes) at positions %d and %d", idx, len(key), where, len(name), prev+1, pos+1))
				}
				seen[name] = pos
			}
			proj = queryprocessor.RowSetColumns(names)
		default:
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) of %s has no projection; set column or columns", idx, len(key), where))
		}
		out[key] = queryprocessor.StepRef{Step: int(ref.GetStep()), Projection: proj}
	}
	return out, nil
}

// assertion returns a, the assert of a statement, as the leader checks it.
// where names the statement in the messages. A nil a has no condition. An a
// with neither matched nor changed, or with an invalid op or unset target,
// fails with INVALID_REQUEST. A param or param_len target with an invalid
// parameter name fails with INVALID_VALUE without echoing bytes of the name.
func assertion(a *osmiav1.Assertion, where dberr.Msg) (queryprocessor.Assertion, error) {
	if a == nil {
		return queryprocessor.Assertion{}, nil
	}
	if a.GetMatched() == nil && a.GetChanged() == nil {
		return queryprocessor.Assertion{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the assert of %s has no condition; set at least one of matched and changed", where))
	}
	matched, err := countBound(a.GetMatched(), dberr.Sprintf("matched"), where)
	if err != nil {
		return queryprocessor.Assertion{}, err
	}
	changed, err := countBound(a.GetChanged(), dberr.Sprintf("changed"), where)
	if err != nil {
		return queryprocessor.Assertion{}, err
	}
	return queryprocessor.Assertion{Matched: matched, Changed: changed}, nil
}

func countBound(b *osmiav1.CountBound, axis, where dberr.Msg) (opt.Val[queryprocessor.CountBound], error) {
	if b == nil {
		return opt.None[queryprocessor.CountBound](), nil
	}
	var op queryprocessor.BoundOp
	switch b.GetOp() {
	case osmiav1.BoundOp_BOUND_OP_EQ:
		op = queryprocessor.BoundEq
	case osmiav1.BoundOp_BOUND_OP_MIN:
		op = queryprocessor.BoundMin
	case osmiav1.BoundOp_BOUND_OP_MAX:
		op = queryprocessor.BoundMax
	case osmiav1.BoundOp_BOUND_OP_UNSPECIFIED:
		return opt.None[queryprocessor.CountBound](), dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the %s bound in assert of %s has no valid op; set one of BOUND_OP_EQ, BOUND_OP_MIN, and BOUND_OP_MAX", axis, where))
	default:
		return opt.None[queryprocessor.CountBound](), dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the %s bound in assert of %s has no valid op; set one of BOUND_OP_EQ, BOUND_OP_MIN, and BOUND_OP_MAX", axis, where))
	}
	switch t := b.GetTarget().(type) {
	case *osmiav1.CountBound_Count:
		return opt.Some(queryprocessor.CountBound{Op: op, Target: queryprocessor.FixedCount(t.Count)}), nil
	case *osmiav1.CountBound_Param:
		if err := types.CheckName("parameter", t.Param); err != nil {
			return opt.None[queryprocessor.CountBound](), invalidParamName(t.Param, dberr.Sprintf("the %s bound in assert of %s", axis, where))
		}
		return opt.Some(queryprocessor.CountBound{Op: op, Target: queryprocessor.ParamCount(t.Param)}), nil
	case *osmiav1.CountBound_ParamLen:
		if err := types.CheckName("parameter", t.ParamLen); err != nil {
			return opt.None[queryprocessor.CountBound](), invalidParamName(t.ParamLen, dberr.Sprintf("the %s bound in assert of %s", axis, where))
		}
		return opt.Some(queryprocessor.CountBound{Op: op, Target: queryprocessor.ParamLenCount(t.ParamLen)}), nil
	default:
		return opt.None[queryprocessor.CountBound](), dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the %s bound in assert of %s has no target; set count, param, or param_len", axis, where))
	}
}

// invalidParamName returns an INVALID_VALUE error describing why name failed
// types.CheckName using only its length and byte position, never echoing bytes
// from the wire string.
func invalidParamName(name string, subject dberr.Msg) error {
	if name == "" {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s has an empty parameter name", subject))
	}
	if len(name) > types.NameMaxBytes {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s has a parameter name of %d bytes, more than the limit of %d bytes of a name", subject, len(name), types.NameMaxBytes))
	}
	for i := range len(name) {
		switch c := name[i]; {
		case 'a' <= c && c <= 'z', c == '_', '0' <= c && c <= '9' && i > 0:
		case '0' <= c && c <= '9':
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s has a parameter name of %d bytes that begins with a digit at position %d; a name begins with a lowercase letter or _", subject, len(name), i))
		case 'A' <= c && c <= 'Z':
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s has a parameter name of %d bytes with an uppercase letter at position %d; write the name in lowercase", subject, len(name), i))
		default:
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s has a parameter name of %d bytes with an invalid byte at position %d; a name has only lowercase letters, digits, and _", subject, len(name), i))
		}
	}
	return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("%s has an invalid parameter name of %d bytes", subject, len(name)))
}

// responseMaxBytes is the limit of the size of a response message that is
// not of Query: the response of ExecuteTx, and each response of Transaction.
// It is counted in the bytes of the Protobuf encoding on every entry point.
const responseMaxBytes = 64 << 20

// fitResponse returns SIZE_LIMIT_EXCEEDED when the Protobuf encoding of the
// response message res is larger than responseMaxBytes.
func fitResponse(res proto.Message) error {
	if n := proto.Size(res); n > responseMaxBytes {
		return dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the response message has %d bytes in Protobuf, more than the limit of %d bytes; read many rows with Query", n, responseMaxBytes),
			dberr.Field(reasons.MetadataLimit, "response"))
	}
	return nil
}

// requestTenant returns the tenant in the field tenant of a request of the
// message message, such as ExecuteTxRequest: the zero Key when the request
// omits it, or sets neither its type nor its id. l finds the tenant type in
// the catalog, as tenant.Resolve says. The server checks the tenant of a
// request here alone, and passes it on as a tenant.Key.
func requestTenant(ctx context.Context, l *queryprocessor.Processor, k *osmiav1.TenantKey, message dberr.ConstMsg) (tenant.Key, error) {
	return l.ResolveTenant(ctx, k.GetType(), k.GetId(), dberr.Sprintf("the field tenant of %s", dberr.Const(message)))
}

// parseRequestTag validates raw as an optional request tag for message,
// returning INVALID_VALUE without echoing any raw bytes on failure.
func parseRequestTag(raw string, message dberr.ConstMsg) (opt.Val[ids.Tag], error) {
	tag, err := ids.ParseOptionalTag(raw)
	if err == nil {
		return tag, nil
	}
	te, ok := errors.AsType[*ids.TagError](err)
	if !ok {
		return opt.None[ids.Tag](), dberr.Internal(err)
	}
	return opt.None[ids.Tag](), invalidTagError(te, message)
}

func invalidTagError(te *ids.TagError, message dberr.ConstMsg) error {
	msg := dberr.Const(message)
	switch te.Kind {
	case ids.TagErrEmpty:
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field tag of %s is empty", msg))
	case ids.TagErrTooLong:
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field tag of %s has %d bytes, more than the limit of %d bytes", msg, te.Size, ids.TagMaxBytes))
	case ids.TagErrEmptySegment:
		if pos, ok := te.Pos.Get(); ok {
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field tag of %s has an empty segment at position %d; separate non-empty segments with a single dot", msg, pos))
		}
	case ids.TagErrTooManySegments:
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field tag of %s exceeds the limit of %d segments", msg, ids.TagMaxSegments))
	case ids.TagErrUppercase:
		if pos, ok := te.Pos.Get(); ok {
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field tag of %s of %d bytes has an uppercase letter at position %d; write the tag in lowercase", msg, te.Size, pos))
		}
	case ids.TagErrInvalidByte:
		if pos, ok := te.Pos.Get(); ok {
			return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field tag of %s of %d bytes has an invalid byte at position %d; use lowercase ASCII letters, digits, '_', '-', and '.' between segments", msg, te.Size, pos))
		}
	}
	return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field tag of %s of %d bytes is invalid", msg, te.Size))
}

// fenceDigest returns the digest of the fence_token raw of a request of the
// message message, such as ExecuteTxRequest, with the tenant k: the zero
// Digest for the empty raw. The token goes no further than the digest, so
// no error and no log line can hold it. A token in a request without a
// tenant fails with INVALID_REQUEST, as a fence holds one tenant, and a
// token that is not a fence token fails with INVALID_VALUE.
func fenceDigest(raw string, k *osmiav1.TenantKey, message dberr.ConstMsg) (fencetoken.Digest, error) {
	if raw == "" {
		return fencetoken.Digest{}, nil
	}
	if k.GetType() == "" && k.GetId() == "" {
		return fencetoken.Digest{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field fence_token of %s is set, and the request has no tenant; a fence token passes the fence of one tenant, so set the field tenant", dberr.Const(message)))
	}
	return fencetoken.Parse(raw)
}
