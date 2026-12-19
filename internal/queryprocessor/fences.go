package queryprocessor

import (
	"errors"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
//     a token): it reads the record of its key after that statement, and a
//     valid record then fails it with IDEMPOTENCY_KEY_REUSED. A write
//     transaction with a token of a tenant that is not fenced runs only
//     when its first statement is FENCE TENANT: it reads the record of its
//     key at its begin only when a request with the same token wrote the
//     valid record, which then replays, and after that statement
//     otherwise.
//
// The commit request of a transaction of a tenant has the token and what
// the statements do to the fence, and the Adjudicator decides them again
// on the fence of the last entry, so a fence that moved after the checks
// fails the commit with TENANT_FENCED.

// fenceAt returns the fence of the tenant tn in the state that get reads,
// and whether tn is fenced there.
func fenceAt(get func(key []byte) ([]byte, bool, error), tn tenant.Key) (keyspace.TenantFence, bool, error) {
	key, err := keyspace.TenantFenceKey(refTenant(tn))
	if err != nil {
		return keyspace.TenantFence{}, false, err
	}
	value, found, err := get(key)
	if err != nil || !found {
		return keyspace.TenantFence{}, false, err
	}
	f, err := keyspace.DecodeTenantFence(value)
	return f, err == nil, err
}

// liveFence returns the fence of the tenant tn as of the last entry that the
// Adjudicator of p appended, and whether tn is fenced. It fails with
// LEADER_UNAVAILABLE when the node does not lead the shard of p.
func (p *Processor) liveFence(tn tenant.Key) (keyspace.TenantFence, bool, error) {
	return p.adj.TenantFence(refTenant(tn))
}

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
	cur, fenced, err := fenceAt(get, tn)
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
	id, _ := tn.Get()
	//msgcheck:allow the name of a tenant type is the name of an object
	fields := []dberr.FieldValue{dberr.Field(reasons.MetadataTenantType, typeName),
		//msgcheck:allow the metadata tenant holds the tenant ID of the request
		dberr.Field(reasons.MetadataTenant, id)}
	if !r.Fenced {
		return dberr.New(reasons.TenantFenced, "the tenant is not fenced with the fence_token of the request; send the request without a fence_token, or fence the tenant first with FENCE TENANT", fields...)
	}
	//msgcheck:allow the fence ID is the public ID of a fence, which system.tenant_fences shows
	fields = append(fields, dberr.Field(reasons.MetadataFenceId, uuid.UUID(r.FenceID).String()))
	return dberr.New(reasons.TenantFenced, "the tenant is fenced, and the fence_token of the request does not match the fence; send the fence_token of the fence, or take the fence over with FENCE TENANT REPLACE or FORCE", fields...)
}

// tenantTypeName returns the name of the tenant type id, as <schema>.<type>,
// in the last catalog of the Meta Shard.
func (p *Processor) tenantTypeName(id uint64) (string, error) {
	v, err := p.router.Meta().Storage().View()
	if err != nil {
		return "", stateStopped()
	}
	names, err := catalog.Scan(v.Scan).TenantTypeNames()
	if cerr := v.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", err
	}
	name, ok := names[catalog.ObjectID(id)]
	if !ok {
		return "", errors.New("the tenant type of the request has no name in the catalog")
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

// admitBatch checks the fence of the tenant of the run of the batch b in
// tx, on the snapshot of tx, and reads the record of its key as recorded
// does: it makes the commit of tx check the fence, runs the FENCE TENANT
// of the first statement, when the batch has one, and decides the fence
// with what the statements do to it. It returns the result of the first
// statement when it ran it, and reports done when the record of the key
// ended the run.
//
// A batch that the fence of the snapshot lets run without its first
// statement reads the record before that statement runs: a request that
// committed, and whose own FENCE TENANT REPLACE or UNFENCE TENANT the
// fence now refuses, replays. A batch that needs its first statement to
// pass the fence reads the record after the fence check. When the fence
// refuses a batch with a token because the tenant is not fenced, and the
// key of the batch has a valid record of a request with the same token,
// admitBatch reads the record as recorded does. A batch without a tenant
// checks no fence.
func (p *Processor) admitBatch(tx *txn.Tx, b *batchRun) (first *exec.Result, done bool, err error) {
	tn := tx.Tenant()
	if _, ok := tn.Get(); !ok {
		done, err = p.recorded(tx, *b)
		return nil, done, err
	}
	tx.RequireFence(b.fence)
	cur, fenced, err := fenceAt(tx.Snapshot().Get, tn)
	if err != nil {
		return nil, false, err
	}
	passes := (!fenced && !b.fence.Has()) || (fenced && b.fence.Has() && cur.TokenDigest == b.fence.Sum())
	if passes {
		if done, err := p.recorded(tx, *b); done || err != nil {
			return nil, done, err
		}
	}
	if _, ok := b.parsed[0].Statement.(*syntax.FenceTenant); ok {
		res, err := execute(tx, p.plans, 0, b.parsed[0], b.steps[0], b.page(0), p.lead, b.readOnly, nil, nil, new(exec.LastInserts))
		if err != nil {
			return nil, false, AtStep(0, err)
		}
		first = &res
	}
	tr := tx.FenceTransition()
	u := batchUnfence(b.parsed)
	tr.Unfence, tr.UnfenceAlone = u.Unfence, u.UnfenceAlone
	_, err = commitrequest.DecideFence(cur, fenced, commitrequest.FencePrecondition{Token: b.fence}, tr)
	if r, ok := errors.AsType[*commitrequest.FenceRejected](err); ok && !r.Fenced && !r.InvalidState && b.key != nil {
		if done, rerr := p.recordedFenced(tx, *b); done || rerr != nil {
			return nil, done, rerr
		}
	}
	if err != nil {
		return nil, false, p.fenceError(tn, err)
	}
	if !passes {
		if done, err = p.recorded(tx, *b); done || err != nil {
			return nil, done, err
		}
	}
	return first, false, nil
}

// recordedFenced reads the record of the key of the batch b in tx, as
// recorded does, when the record is valid and a request with the
// fence_token of b wrote it. It reports false when there is no such
// record.
func (p *Processor) recordedFenced(tx *txn.Tx, b batchRun) (bool, error) {
	value, found, err := tx.Get(nil, b.key.record)
	if err != nil || !found {
		return false, err
	}
	r, err := decodeRecord(value)
	if err != nil {
		return false, err
	}
	if !r.valid(p.adj.LeaderTime()) || !r.fencedBy(b.fence) {
		return false, nil
	}
	return p.recorded(tx, b)
}

// admit checks the fence of the tenant of the interactive transaction it at
// its snapshot s, with the digest token of the fence_token of its begin,
// and makes its commit check the fence. A read-only transaction that the
// fence refuses ends with the error of the fence. A write transaction that
// the fence of a fenced tenant refuses can still take the fence over with
// its first statement: it runs, with takeOver. A write transaction with a
// token that the fence refuses because the tenant is not fenced runs too:
// its first statement FENCE TENANT can fence the tenant with the token.
// It reads the record of its key at its begin only when a request with the
// same token wrote the valid record, which then replays, and with takeOver
// otherwise, so that the record of another request shows only after the
// first statement passed the fence. A transaction without a tenant checks
// no fence.
func (it *Interactive) admit(s *snapshot, token fencetoken.Digest) error {
	tn := it.tx.Tenant()
	if _, ok := tn.Get(); !ok {
		return nil
	}
	it.tx.RequireFence(token)
	cur, fenced, err := fenceAt(s.Get, tn)
	if err == nil {
		_, err = commitrequest.DecideFence(cur, fenced, commitrequest.FencePrecondition{Token: token}, commitrequest.FenceTransition{})
	}
	r, refused := errors.AsType[*commitrequest.FenceRejected](err)
	switch {
	case refused && !it.readOnly && r.Fenced:
		it.takeOver = true
		return nil
	case refused && !it.readOnly:
		var mine bool
		if mine, err = it.recordFencedBy(s, token); err == nil {
			it.takeOver = !mine
			return nil
		}
	case err == nil:
		return nil
	}
	it.mu.Lock()
	defer it.mu.Unlock()
	it.end(it.p.fenceError(tn, err))
	return it.err
}

// recordFencedBy reports whether the key of the interactive transaction it
// has, at its snapshot s, a valid record that a request with the digest
// token of a fence_token wrote. It reports false when it has no key.
func (it *Interactive) recordFencedBy(s *snapshot, token fencetoken.Digest) (bool, error) {
	k := it.key
	if k == nil {
		return false, nil
	}
	value, found, err := s.Get(k.record)
	if err != nil || !found {
		return false, err
	}
	r, err := decodeRecord(value)
	if err != nil {
		return false, err
	}
	return r.valid(it.p.adj.LeaderTime()) && r.fencedBy(token), nil
}

// checkFence checks the fence of the last entry for the interactive
// transaction it, with what its statements did to the fence. The caller
// holds mu.
func (it *Interactive) checkFence() error {
	pre, ok := it.tx.FencePrecondition()
	if !ok {
		return nil
	}
	tn := it.tx.Tenant()
	cur, fenced, err := it.p.liveFence(tn)
	if err != nil {
		return err
	}
	return it.p.decideFence(tn, cur, fenced, pre.Token, it.tx.FenceTransition())
}

// recordedAfterTakeOver reads the record of the key of the interactive
// transaction it after its first statement took the fence over, as a read
// of the transaction. A valid record fails the transaction with
// IDEMPOTENCY_KEY_REUSED: the fence refused the request that the record
// would replay. The caller holds mu.
func (it *Interactive) recordedAfterTakeOver() error {
	it.takeOver = false
	k := it.key
	if k == nil {
		return nil
	}
	value, found, err := it.tx.Get(nil, k.record)
	if err != nil || !found {
		return err
	}
	r, err := decodeRecord(value)
	if err != nil {
		return err
	}
	if !r.valid(it.p.adj.LeaderTime()) {
		k.replaced = int64(len(k.record) + len(value))
		return nil
	}
	return keyReused(r, recordOfTransaction)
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
				//msgcheck:allow the name of the kind is a constant of the list of the statements, such as INSERT
				return AtStep(i+1, dberr.New(reasons.InvalidRequest, parsed[i+1].Statement.Kind().Name()+" runs after UNFENCE TENANT in the transaction; UNFENCE TENANT is the last statement of a transaction"))
			}
		}
	}
	return nil
}
