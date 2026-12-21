package queryprocessor

import (
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func fenceAt(get func(key []byte) ([]byte, bool, error), tn tenant.Key) (keyspace.TenantFence, bool, error) {
	key, err := keyspace.TenantFenceKey(sharedrefs.RefTenant(tn))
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

func (p *Processor) decideFence(tn tenant.Key, cur keyspace.TenantFence, fenced bool, token fencetoken.Digest, tr commitrequest.FenceTransition) error {
	_, err := commitrequest.DecideFence(cur, fenced, commitrequest.FencePrecondition{Token: token}, tr)
	return p.fenceError(tn, err)
}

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

func fenceStatement(s syntax.Statement) bool {
	switch s.(type) {
	case *syntax.FenceTenant, *syntax.UnfenceTenant:
		return true
	}
	return false
}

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

func (p *Processor) admitBatch(tx *txn.Tx, b *batchRun) (first *exec.Result, done bool, err error) {
	tn := tx.Tenant()
	if _, ok := tn.Get(); !ok {
		done, err = p.recorded(tx, *b)
		return nil, done, err
	}
	tx.RequireFence(b.fence)
	cur, fenced, err := fenceAt(tx.Lookup, tn)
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
		res, err := execute(tx, p.plans, 0, 0, b.parsed[0], b.steps[0], b.page(0), p.lead, b.readOnly, nil, nil, nil, nil)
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

func (p *Processor) recordedFenced(tx keyGetter, b batchRun) (bool, error) {
	value, found, err := tx.Get(nil, b.key.record)
	if err != nil || !found {
		return false, err
	}
	r, err := idempotency.DecodeRecord(value)
	if err != nil {
		return false, err
	}
	if !r.Valid(p.clock.LeaderTime()) || !r.FencedBy(b.fence) {
		return false, nil
	}
	return p.recorded(tx, b)
}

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
