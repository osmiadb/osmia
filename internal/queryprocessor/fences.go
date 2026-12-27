package queryprocessor

import (
	"context"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A request of a tenant passes the fence of the tenant (FENCE TENANT)
// before its idempotency key: the server checks the scope of the request,
// the Query Processor then checks the fence, and then reads the record of
// the key. Each check is commitrequest.DecideFence, on the fence_token of
// the request, what the statements do to the fence, and a fence of the
// tenant:
//
//   - A Query, the check of StartJob, and a read-only transaction check the
//     fence of their snapshot, and do nothing to the fence. So they run
//     only while the tenant is not fenced and the request has no token, or
//     the tenant is fenced with the token of the request.
//   - A ControlJob checks the fence of the last entry. PAUSE JOB and KILL
//     JOB without a token stop a job, and pass every fence.
//   - A batch checks the fence of the snapshot of each run, with what its
//     statements do to the fence: FENCE TENANT, which runs only as the
//     first statement, runs first, and UNFENCE TENANT, the last statement,
//     counts from the list of the statements. A batch that the fence lets
//     run without its first statement reads the record of its key before
//     that statement, so a request that committed replays, also when the
//     fence now refuses its own FENCE TENANT REPLACE or UNFENCE TENANT. A
//     batch that needs its first statement to take the fence over reads
//     the record after the check, so its REPLACE checks the fence ID before
//     the record replays. A request with a token that the fence refuses
//     because the tenant is not fenced replays the record that a request
//     with the same token wrote: so a request that committed before
//     UNFENCE TENANT gets its first response again.
//   - An interactive transaction checks the fence of its snapshot at its
//     begin, and the fence of the last entry before and after each
//     statement and at its commit, so that a FENCE TENANT that committed
//     after its begin ends it. A write transaction that the fence of its
//     begin refuses runs only when its first statement takes the fence
//     over (FENCE TENANT REPLACE or FORCE, or UNFENCE TENANT FORCE without
//     a token). A write transaction with a token of a tenant that is not
//     fenced runs only when its first statement is FENCE TENANT: it reads
//     the record of its key at its begin only when a request with the same
//     token wrote the valid record, which then replays. For statically
//     known first-statement fence forms (FENCE TENANT [FORCE] with a token
//     and a non-JWT principal, and UNFENCE TENANT [FORCE]), the session
//     verifies fence, then recorded key, then DISK_FULL idempotency TTL
//     before statement execution. For deferred forms (FENCE TENANT
//     REPLACE, FENCE TENANT [FORCE] without a token, or FENCE TENANT
//     [FORCE] with a JWT principal), the session runs that sequence in
//     StepHooks.After, after statement execution evaluates the transition.
//     A valid recorded key found after take-over fails the transaction
//     with IDEMPOTENCY_KEY_REUSED.
//
// The commit request of a transaction of a tenant has the token and what
// the statements do to the fence, and the Adjudicator decides them again
// on the fence of the last entry, so a fence that moved after the checks
// fails the commit with TENANT_FENCED.

// decideFence decides the fence check of a request of the tenant tn with
// the token token, whose statements make the transition tr, on the fence
// cur, which fenced tells. It returns the error of the API when the fence
// refuses the request.
func (p *Processor) decideFence(tn tenant.Key, cur keyspace.TenantFence, fenced bool, token fencetoken.Digest, tr commitrequest.FenceTransition) error {
	_, err := commitrequest.DecideFence(cur, fenced, commitrequest.FencePrecondition{Token: token}, tr)
	return p.fenceError(tn, err)
}

// admitRead checks the fence of the tenant tn in the state that get reads
// for a request with the token token that does nothing to the fence. A
// request without a tenant checks no fence.
func (p *Processor) admitRead(get func(key []byte) ([]byte, bool, error), tn tenant.Key, token fencetoken.Digest) error {
	if _, ok := tn.Get(); !ok {
		return nil
	}
	cur, fenced, err := interactive.FenceAt(get, tn)
	if err != nil {
		return err
	}
	return p.decideFence(tn, cur, fenced, token, commitrequest.FenceTransition{})
}

// fenceError returns err, or, when err holds a FenceRejected, the error of
// the API for the tenant tn: INVALID_STATE for an UNFENCE TENANT of a
// tenant that is not fenced, and TENANT_FENCED otherwise, with the tenant
// type, the tenant, and the fence ID of a fenced tenant in its metadata.
func (p *Processor) fenceError(tn tenant.Key, err error) error {
	r, ok := errors.AsType[*commitrequest.FenceRejected](err)
	if !ok {
		return err
	}
	if r.InvalidState {
		return dberr.New(reasons.InvalidState, "UNFENCE TENANT found the tenant not fenced, so it has no fence to remove")
	}
	typeName, nerr := p.tenantTypeName(tn.TypeID())
	if nerr != nil {
		return nerr
	}
	fields := []dberr.FieldValue{dberr.FieldIdent(reasons.MetadataTenantType, typeName),
		dberr.FieldIdent(reasons.MetadataTenant, dberr.IdentOf(tn))}
	if !r.Fenced {
		return dberr.New(reasons.TenantFenced, "the tenant is not fenced with the fence_token of the request; send the request without a fence_token, or fence the tenant first with FENCE TENANT", fields...)
	}
	fields = append(fields, dberr.FieldIdent(reasons.MetadataFenceId, dberr.IdentOf(fencetoken.NewFenceID(r.FenceID))))
	return dberr.New(reasons.TenantFenced, "the tenant is fenced, and the fence_token of the request does not match the fence; send the fence_token of the fence, or take the fence over with FENCE TENANT REPLACE or FORCE", fields...)
}

// tenantTypeName returns the name of the tenant type id, as <schema>.<type>,
// in the last catalog of the Meta Shard.
func (p *Processor) tenantTypeName(id ids.TenantTypeID) (dberr.Ident, error) {
	v, err := p.router.Meta().Storage().View()
	if err != nil {
		return dberr.Ident{}, snapshots.StateStopped()
	}
	cv := p.catalogs.Take(v.CatalogVersion())
	names, err := cv.TenantTypeNames(v.Scan)
	p.catalogs.Release(cv)
	if cerr := v.Close(); cerr != nil {
		return dberr.Ident{}, errors.Join(err, cerr)
	}
	if err != nil {
		return dberr.Ident{}, err
	}
	name, ok := names[id]
	if !ok {
		return dberr.Ident{}, dberr.New(reasons.ObjectNotFound, "the tenant type does not exist", dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType))
	}
	return name, nil
}

// fenceStatement reports whether s is FENCE TENANT or UNFENCE TENANT, which
// change the fence of the tenant.
func fenceStatement(s syntax.Statement) bool {
	switch s.(type) {
	case *syntax.FenceTenant, *syntax.UnfenceTenant:
		return true
	}
	return false
}

// batchUnfence returns the transition of the UNFENCE TENANT of the last of
// the statements parsed of a batch, or no transition when the last is not
// UNFENCE TENANT.
func batchUnfence(parsed []*syntax.Parsed) commitrequest.FenceTransition {
	u, ok := parsed[len(parsed)-1].Statement.(*syntax.UnfenceTenant)
	if !ok {
		return commitrequest.FenceTransition{}
	}
	t := commitrequest.FenceTransition{Unfence: commitrequest.UnfencePlain, UnfenceAlone: len(parsed) == 1}
	if u.Force {
		t.Unfence = commitrequest.UnfenceForce
	}
	return t
}

// firstStepAuth holds the pre-step resolved privileges of step 0 when
// admitBatch executes FENCE TENANT ahead of runSteps.
type firstStepAuth struct {
	privs        []idempotency.PrivilegeEntry
	nonLifecycle bool
	sample       opt.Val[StatementSample]
	elapsed      time.Duration
	scanBytes    uint64
}

// admitBatch implements the leak-free replay admission decision across
// no-tenant and all three tenant fence branches, before DISK_FULL admission:
//  1. Side-effect-free peek of the idempotency record and replay auth outcome.
//  2. Fast replay win: iff valid && sameRequest && allowed && fenceAllows,
//     return the cached response immediately (skipping fresh bind and
//     DISK_FULL admission).
//  3. Confidentiality gate: otherwise bind and authorize the incoming probe
//     first and return the probe's exact error on auth failure (or on bind
//     failure when !sameRequest). If valid && sameRequest && denied fails
//     fresh bind with OBJECT_NOT_FOUND, return generic PERMISSION_DENIED with
//     zero recorded object/key metadata.
//  4. Only after probe authorization passes and valid is true: denied ->
//     generic PERMISSION_DENIED, then fence decision -> TENANT_FENCED, then
//     !sameRequest -> IDEMPOTENCY_KEY_REUSED.
func (p *Processor) admitBatch(ctx context.Context, tx *txn.Tx, b *batchRun) (first *exec.Result, firstAuth firstStepAuth, done bool, err error) {
	if b.auth == nil {
		return nil, firstStepAuth{}, false, dberr.Internal(errors.New("batch authorization is missing"))
	}
	b.diskFull = diskfull.TxSummary{}
	hasKey, keyTTL := batchKeyTTL(b.key)
	tn := tx.Tenant()
	replayAuthErr := func(pk peekValid) error {
		return interactive.MatchReplayAuth(pk.auth, interactive.ReplayAuthCases[error]{
			Allowed: func() error { return nil },
			Unauth:  func(aerr error) error { return aerr },
			Denied:  func(derr error) error { return derr },
		})
	}
	replayUnauth := func(pk replayPeek) error {
		v, ok := pk.(peekValid)
		if !ok {
			return nil
		}
		return interactive.MatchReplayAuth(v.auth, interactive.ReplayAuthCases[error]{
			Allowed: func() error { return nil },
			Unauth:  func(aerr error) error { return aerr },
			Denied:  func(error) error { return nil },
		})
	}
	replayAllowed := func(v peekValid) bool {
		return interactive.MatchReplayAuth(v.auth, interactive.ReplayAuthCases[bool]{
			Allowed: func() bool { return true },
			Unauth:  func(error) bool { return false },
			Denied:  func(error) bool { return false },
		})
	}
	authorizeProbe := func(pk replayPeek) error {
		v, isValid := pk.(peekValid)
		allowBindNotFound := isValid && !v.sameRequest
		if b.hasDDL {
			if isValid {
				return p.auth.catalogSteps(ctx, tx, b, allowBindNotFound)
			}
			return nil
		}
		aerr := p.auth.batchSteps(ctx, tx, b, allowBindNotFound)
		if aerr == nil && isValid && v.sameRequest && !replayAllowed(v) {
			for i := range b.prebound {
				if de, ok := errors.AsType[*dberr.Error](b.prebound[i].err); ok && de.Reason() == reasons.ObjectNotFound {
					return errRecordedReplayDenied()
				}
			}
		}
		return aerr
	}
	recordKeyRead := func(pk replayPeek) error {
		if b.key == nil {
			return nil
		}
		if ex, isExp := pk.(peekExpired); isExp {
			b.key.replaced = int64(ex.rawLen)
		} else {
			b.key.replaced = 0
		}
		_, _, gerr := tx.Get(nil, b.key.record)
		return gerr
	}
	if _, ok := tn.Get(); !ok {
		pk, err := p.peekIdempotency(ctx, tx, *b, tx.CatalogVersion(), nil)
		if err != nil {
			return nil, firstStepAuth{}, false, err
		}
		if uerr := replayUnauth(pk); uerr != nil {
			return nil, firstStepAuth{}, false, uerr
		}
		if v, isValid := pk.(peekValid); isValid && v.sameRequest && replayAllowed(v) {
			b.watermark, done, err = p.replayPeeked(ctx, tx, b, v)
			return nil, firstStepAuth{}, done, err
		}
		if err := authorizeProbe(pk); err != nil {
			return nil, firstStepAuth{}, false, err
		}
		if v, isValid := pk.(peekValid); isValid {
			if rerr := replayAuthErr(v); rerr != nil {
				return nil, firstStepAuth{}, false, rerr
			}
			if !v.sameRequest {
				if b.runs > 0 {
					p.countConflict(kindBatch, b.limited, &b.tenant)
				}
				return nil, firstStepAuth{}, true, idempotency.KeyReused(v.record, b.key.kind)
			}
		}
		if err := recordKeyRead(pk); err != nil {
			return nil, firstStepAuth{}, false, err
		}
		if b.hasDDL {
			return nil, firstStepAuth{}, false, nil
		}
		return nil, firstStepAuth{}, false, diskfull.CheckIdempotencyTTL(diskfull.IsFull(p.diskFull), hasKey, keyTTL)
	}
	tx.RequireFence(b.fence, b.fenceCaller)
	cur, fenced, err := interactive.FenceAt(tx.Lookup, tn)
	if err != nil {
		return nil, firstStepAuth{}, false, err
	}
	passes := (!fenced && !b.fence.Has()) || (fenced && b.fence.Has() && cur.TokenDigest == b.fence.Sum())
	fenceAllowsFn := func(r idempotency.Record) bool {
		if passes {
			return true
		}
		return !fenced && b.fence.Has() && r.FencedBy(b.fence)
	}
	pk, err := p.peekIdempotency(ctx, tx, *b, tx.CatalogVersion(), fenceAllowsFn)
	if err != nil {
		return nil, firstStepAuth{}, false, err
	}
	if uerr := replayUnauth(pk); uerr != nil {
		return nil, firstStepAuth{}, false, uerr
	}
	if v, isValid := pk.(peekValid); isValid && v.sameRequest && replayAllowed(v) && v.fenceAllows {
		b.watermark, done, err = p.replayPeeked(ctx, tx, b, v)
		return nil, firstStepAuth{}, done, err
	}
	if err := authorizeProbe(pk); err != nil {
		return nil, firstStepAuth{}, false, err
	}
	if v, isValid := pk.(peekValid); isValid {
		if rerr := replayAuthErr(v); rerr != nil {
			return nil, firstStepAuth{}, false, rerr
		}
		if v.fenceAllows && !v.sameRequest && !passes {
			if b.runs > 0 {
				p.countConflict(kindBatch, b.limited, &b.tenant)
			}
			return nil, firstStepAuth{}, true, idempotency.KeyReused(v.record, b.key.kind)
		}
	}
	if _, ok := b.parsed[0].Statement.(*syntax.FenceTenant); ok {
		var pre *preboundStep
		if len(b.prebound) > 0 && b.preboundVersion == tx.CatalogVersion() && !tx.WroteCatalog() {
			pre = &b.prebound[0]
		}
		sa, err := b.auth.stmtAuthFor(ctx, p.auth, tx, b.parsed[0].Statement.Kind())
		if err != nil {
			return nil, firstStepAuth{}, false, AtStep(0, err)
		}
		postLookup := func(class bind.DiskFullClass) error {
			return diskfull.AdmitStep(diskfull.IsFull(p.diskFull), b.hasDDL, &b.diskFull, class, b.parsed[0].Statement)
		}
		var (
			stepPrivs        []idempotency.PrivilegeEntry
			stepNonLifecycle bool
		)
		onBound := func(bound *plancache.Bound, preCat catalog.Reader) error {
			pe, nl, rerr := resolvePrivilegeEntries(preCat, tx.Tenant(), b.hasDDL, bound, b.parsed[0].Statement.Kind())
			if rerr != nil {
				return rerr
			}
			stepPrivs, stepNonLifecycle = pe, nl
			return nil
		}
		ss := stmtStatsOf(p)
		var firstTenant tenantTxAccum
		firstTenant.beginAdmitted(0, time.Time{})
		res, _, firstSample, err := executeWithBound(p.router, tx, p.plans, 0, b.parsed[0], b.steps[0], b.page(0), p.lead, b.readOnly, nil, nil, nil, nil, pre, sa, nil, postLookup, onBound, ss, &firstTenant)
		if err != nil {
			ss.emit(firstSample)
			return nil, firstStepAuth{}, false, AtStep(0, err)
		}
		first = &res
		firstAuth = firstStepAuth{
			privs:        stepPrivs,
			nonLifecycle: stepNonLifecycle,
			sample:       firstSample,
			elapsed:      firstTenant.execTime,
			scanBytes:    firstTenant.scanBytes,
		}
	}
	tr := tx.FenceTransition()
	u := batchUnfence(b.parsed)
	tr.Unfence, tr.UnfenceAlone = u.Unfence, u.UnfenceAlone
	_, err = commitrequest.DecideFence(cur, fenced, commitrequest.FencePrecondition{Token: b.fence}, tr)
	if err != nil {
		return nil, firstStepAuth{}, false, p.fenceError(tn, err)
	}
	if v, isValid := pk.(peekValid); isValid {
		if !v.sameRequest {
			if b.runs > 0 {
				p.countConflict(kindBatch, b.limited, &b.tenant)
			}
			return nil, firstStepAuth{}, true, idempotency.KeyReused(v.record, b.key.kind)
		}
		b.watermark, done, err = p.replayPeeked(ctx, tx, b, v)
		return nil, firstStepAuth{}, done, err
	}
	if err := recordKeyRead(pk); err != nil {
		return nil, firstStepAuth{}, false, err
	}
	if err := diskfull.CheckIdempotencyTTL(diskfull.IsFull(p.diskFull), hasKey, keyTTL); err != nil {
		return nil, firstStepAuth{}, false, err
	}
	return first, firstAuth, false, nil
}

// checkFencePlace checks the places of FENCE TENANT and UNFENCE TENANT in
// the statements parsed of a batch with the digest fence of its
// fence_token, before the batch checks the fence: FENCE TENANT is the first
// statement of a request with a token, and UNFENCE TENANT the last. The
// error has the index of the statement in the wrong place.
func checkFencePlace(parsed []*syntax.Parsed, fence fencetoken.Digest) error {
	for i, ps := range parsed {
		switch ps.Statement.(type) {
		case *syntax.FenceTenant:
			if i > 0 {
				return AtStep(i, dberr.New(reasons.InvalidRequest, "FENCE TENANT is not the first statement of the transaction; send it as the first statement"))
			}
			if !fence.Has() {
				return AtStep(i, dberr.New(reasons.InvalidRequest, "FENCE TENANT runs in a request without a fence_token; make a fence token with osmia auth keygen --fence, and send it in the field fence_token of the request"))
			}
		case *syntax.UnfenceTenant:
			if i < len(parsed)-1 {
				return AtStep(i+1, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s runs after UNFENCE TENANT in the transaction; UNFENCE TENANT is the last statement of a transaction", dberr.IdentOf(parsed[i+1].Statement.Kind()))))
			}
		}
	}
	return nil
}
