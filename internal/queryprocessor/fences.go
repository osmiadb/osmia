package queryprocessor

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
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
	names, err := catalog.Scan(v.Scan).TenantTypeNames()
	err = errors.Join(err, v.Close())
	if err != nil {
		return dberr.Ident{}, err
	}
	name, ok := names[id]
	if !ok {
		return dberr.Ident{}, errors.New("the tenant type of the request has no name in the catalog")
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

// admitBatch checks idempotency replay before statement authorization,
// tenant fencing, and DISK_FULL admission for the run of batch b in tx. On a
// cache hit of a valid 0x05 record (including a matching post-UNFENCE fenced
// record), admitBatch ends the run via replay before authorizing steps,
// executing a leading FENCE TENANT, or rejecting on DISK_FULL. When not
// replayed, admitBatch authorizes every step of a data batch against the live
// auth snapshot before executing a leading FENCE TENANT, before deciding or
// rejecting the tenant fence, and before checking DISK_FULL idempotency TTL,
// so PERMISSION_DENIED precedes TENANT_FENCED and both precede DISK_FULL. For
// catalog batches (ExecuteCatalogTx), per-step authorization runs inside
// execute before CheckIdempotencyTTL and AdmitStep. It returns the result of
// the first statement when it ran it, and reports done when the record of the
// key ended the run.
func (p *Processor) admitBatch(ctx context.Context, tx *txn.Tx, b *batchRun) (first *exec.Result, done bool, err error) {
	if b.auth == nil {
		return nil, false, dberr.Internal(errors.New("batch authorization is missing"))
	}
	b.diskFull = diskfull.TxSummary{}
	hasKey, keyTTL := batchKeyTTL(b.key)
	tn := tx.Tenant()
	if _, ok := tn.Get(); !ok {
		done, err = p.recorded(tx, *b)
		if done || err != nil {
			return nil, done, err
		}
		if err := p.auth.batchSteps(ctx, tx, b); err != nil {
			return nil, false, err
		}
		if b.hasDDL {
			return nil, false, nil
		}
		return nil, false, recordDiskFullReject(diskfull.CheckIdempotencyTTL(diskfull.IsFull(p.diskFull), hasKey, keyTTL))
	}
	tx.RequireFence(b.fence, b.fenceCaller)
	cur, fenced, err := interactive.FenceAt(tx.Lookup, tn)
	if err != nil {
		return nil, false, err
	}
	passes := (!fenced && !b.fence.Has()) || (fenced && b.fence.Has() && cur.TokenDigest == b.fence.Sum())
	if passes {
		if done, err := p.recorded(tx, *b); done || err != nil {
			return nil, done, err
		}
	} else if !fenced && b.fence.Has() && b.key != nil {
		if done, rerr := p.recordedFenced(tx, *b); done || rerr != nil {
			return nil, done, rerr
		}
	}
	if err := p.auth.batchSteps(ctx, tx, b); err != nil {
		return nil, false, err
	}
	if _, ok := b.parsed[0].Statement.(*syntax.FenceTenant); ok {
		var pre *preboundStep
		if len(b.prebound) > 0 && b.preboundVersion == tx.CatalogVersion() && !tx.WroteCatalog() {
			pre = &b.prebound[0]
		}
		sa, err := b.auth.stmtAuthFor(ctx, p.auth, tx, b.parsed[0].Statement.Kind())
		if err != nil {
			return nil, false, AtStep(0, err)
		}
		postLookup := func(class bind.DiskFullClass) error {
			return recordDiskFullReject(diskfull.AdmitStep(diskfull.IsFull(p.diskFull), b.hasDDL, &b.diskFull, class, b.parsed[0].Statement))
		}
		res, err := execute(tx, p.plans, 0, b.parsed[0], b.steps[0], b.page(0), p.lead, b.readOnly, nil, nil, nil, nil, pre, sa, nil, postLookup)
		if err != nil {
			return nil, false, AtStep(0, err)
		}
		first = &res
	}
	tr := tx.FenceTransition()
	u := batchUnfence(b.parsed)
	tr.Unfence, tr.UnfenceAlone = u.Unfence, u.UnfenceAlone
	_, err = commitrequest.DecideFence(cur, fenced, commitrequest.FencePrecondition{Token: b.fence}, tr)
	if err != nil {
		return nil, false, p.fenceError(tn, err)
	}
	if !passes {
		if done, err = p.recorded(tx, *b); done || err != nil {
			return nil, done, err
		}
	}
	if err := recordDiskFullReject(diskfull.CheckIdempotencyTTL(diskfull.IsFull(p.diskFull), hasKey, keyTTL)); err != nil {
		return nil, false, err
	}
	return first, false, nil
}

// recordedFenced reads the record of the key of the batch b in tx, as
// recorded does, when the record is valid and a request with the
// fence_token of b wrote it. It reports false when there is no such
// record.
func (p *Processor) recordedFenced(tx keyGetter, b batchRun) (bool, error) {
	value, found, err := tx.Get(nil, b.key.record)
	if err != nil || !found {
		return false, err
	}
	r, err := idempotency.DecodeRecord(value)
	if err != nil {
		return false, err
	}
	if !r.Valid(p.adj.LeaderTime()) || !r.FencedBy(b.fence) {
		return false, nil
	}
	return p.recorded(tx, b)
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
