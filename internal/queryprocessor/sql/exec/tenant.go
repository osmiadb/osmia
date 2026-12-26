package exec

import (
	"bytes"
	"errors"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/drain"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TenantAdminContext is the write capability for tenant purge and fence
// administration statements.
type TenantAdminContext interface {
	// CheckLive returns the first failure of the transaction, or checks that
	// the request was not canceled and the snapshot has not expired.
	CheckLive() error
	// UncommittedDrainOps returns read-only projections of the uncommitted
	// event operations of the transaction in statement order.
	UncommittedDrainOps() []txn.DrainOp
	// DeleteRanges removes the ranges that r builds in the catalog of the
	// transaction. The commit builds them again in the catalog of the
	// commit when the catalog changed after the snapshot.
	DeleteRanges(r txn.Ranges) error
	// PurgeStreams deletes the events and the outbox of the tenant tn in
	// each Stream and Queue of its tenant type in the catalog of the
	// commit. Without force, the commit fails with TENANT_NOT_DRAINED when
	// the tenant has events that are not finished.
	PurgeStreams(tn tenant.Key, force bool)
	// Scan calls fn with each key in [lower, upper) and records the range read.
	Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	// Lookup reads key from the transaction overlay and snapshot without
	// recording an OCC read.
	Lookup(key []byte) (value []byte, found bool, err error)
	// Put writes value at key.
	Put(key, value []byte) error
	// FencePrecondition returns the fence precondition of the transaction, if
	// any.
	FencePrecondition() (commitrequest.FencePrecondition, bool)
	// FenceTenant records that the statement is FENCE TENANT in the form
	// step, with the fence ID replace of REPLACE, and UnfenceTenant that
	// it is UNFENCE TENANT in the form step. The commit decides the fence
	// of the tenant of the transaction with them.
	FenceTenant(step commitrequest.FenceStep, replace [16]byte) error
	UnfenceTenant(step commitrequest.UnfenceStep) error
}

// tenantAdmin executes tenant purge and fence administration statements using
// only TenantAdminContext and read-only drain checking capabilities.
//
//exhaustruct:enforce
type tenantAdmin struct {
	tx          TenantAdminContext
	drainReader drain.Reader
	catalog     catalog.Reader
	tenant      tenant.Key
}

func newTenantAdmin(tx Txn) tenantAdmin {
	return tenantAdmin{
		tx:          tx,
		drainReader: tx,
		catalog:     tx.Catalog(),
		tenant:      tx.Tenant(),
	}
}

type jobUpdate struct {
	key   []byte
	value []byte
}

func (ta tenantAdmin) keyspaceTenant(stmt string) (keyspace.Tenant, error) {
	s, ok := ta.tenant.Get()
	if !ok {
		return keyspace.Tenant{}, fmt.Errorf("%s runs in a transaction without a tenant", stmt)
	}
	return keyspace.ForTenant(ta.tenant.TypeID(), s), nil
}

func decodeTenantActiveDMLJob(ktn keyspace.Tenant, key, value []byte) (jobfmt.JobRecord, jobfmt.DMLJobSpec, jobfmt.DMLSingleTenant, error) {
	gotTn, jid, err := keyspace.DecodeActiveDmlJobKey(key)
	if err != nil {
		return jobfmt.JobRecord{}, jobfmt.DMLJobSpec{}, jobfmt.DMLSingleTenant{}, dberr.Internal(err)
	}
	if gotTn != ktn {
		return jobfmt.JobRecord{}, jobfmt.DMLJobSpec{}, jobfmt.DMLSingleTenant{}, dberr.Internal(errors.New("active_dml_job key tenant does not match scan scope"))
	}
	rec, err := jobfmt.DecodeJobRecord(value)
	if err != nil {
		return jobfmt.JobRecord{}, jobfmt.DMLJobSpec{}, jobfmt.DMLSingleTenant{}, dberr.Internal(err)
	}
	if rec.ID != jid {
		return jobfmt.JobRecord{}, jobfmt.DMLJobSpec{}, jobfmt.DMLSingleTenant{}, dberr.Internal(fmt.Errorf("active_dml_job key %s holds record ID %s", jid, rec.ID))
	}
	dml, ok := rec.Spec.(jobfmt.DMLJobSpec)
	if !ok {
		return jobfmt.JobRecord{}, jobfmt.DMLJobSpec{}, jobfmt.DMLSingleTenant{}, dberr.Internal(fmt.Errorf("active_dml_job %s has spec %T, want DMLJobSpec", jid, rec.Spec))
	}
	sc, ok := dml.Scope.(jobfmt.DMLSingleTenant)
	if !ok {
		return jobfmt.JobRecord{}, jobfmt.DMLJobSpec{}, jobfmt.DMLSingleTenant{}, dberr.Internal(fmt.Errorf("active_dml_job %s has scope %T, want DMLSingleTenant", jid, dml.Scope))
	}
	wantID, _ := ktn.ID()
	if sc.Tenant.TypeID != ktn.TypeID() || sc.Tenant.ID != wantID {
		return jobfmt.JobRecord{}, jobfmt.DMLJobSpec{}, jobfmt.DMLSingleTenant{}, dberr.Internal(fmt.Errorf("active_dml_job %s tenant scope does not match key tenant", jid))
	}
	if rec.State().IsTerminal(jobfmt.JobKindDML) {
		return jobfmt.JobRecord{}, jobfmt.DMLJobSpec{}, jobfmt.DMLSingleTenant{}, dberr.Internal(fmt.Errorf("active_dml_job %s has terminal state %s", jid, rec.State()))
	}
	return rec, dml, sc, nil
}

func scanActiveDMLJobs(tx TenantAdminContext, ktn keyspace.Tenant, fn func(key []byte, rec jobfmt.JobRecord, dml jobfmt.DMLJobSpec, sc jobfmt.DMLSingleTenant) error) error {
	span, err := keyspace.ActiveDmlJobSpan(ktn.Scope())
	if err != nil {
		return dberr.Internal(err)
	}
	return tx.Scan(nil, span.Start, span.End, func(key, value []byte) error {
		rec, dml, sc, derr := decodeTenantActiveDMLJob(ktn, key, value)
		if derr != nil {
			return derr
		}
		return fn(key, rec, dml, sc)
	})
}

func unbindJobUpdate(key []byte, rec jobfmt.JobRecord, dml jobfmt.DMLJobSpec, sc jobfmt.DMLSingleTenant) (jobUpdate, error) {
	sc.Registration = jobfmt.DMLRegistrationUnbound{}
	dml.Scope = sc
	rec.Spec = dml
	if _, running := rec.Status.(jobfmt.StatusRunning); running {
		rec.Status = jobfmt.StatusPaused{}
		if rec.StopSeq < math.MaxUint64 {
			rec.StopSeq++
		}
	}
	encoded, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		return jobUpdate{}, dberr.Internal(err)
	}
	return jobUpdate{key: bytes.Clone(key), value: encoded}, nil
}

func applyJobUpdates(tx TenantAdminContext, updates []jobUpdate) error {
	for _, u := range updates {
		if err := tx.Put(u.key, u.value); err != nil {
			return err
		}
	}
	return nil
}

// fenceTenant runs the plan p of a FENCE TENANT: it records the form of the
// statement, and the fence ID of REPLACE, in the transaction, and scans the
// tenant's active_dml_job (0x2a) span as an OCC range read. An initial FENCE
// or same-token FENCE changes no job record. On REPLACE or FORCE replacing a
// different fence token, every 0x2a record bound to the superseded token is
// unbound, and bound RUNNING jobs transition to PAUSED with StopSeq++.
func (ta tenantAdmin) fenceTenant(p *plan.FenceTenant, env *bind.Env) (Result, error) {
	step, replace := commitrequest.FencePlain, [16]byte{}
	switch {
	case p.Force:
		step = commitrequest.FenceForce
	case p.Replace.IsSome():
		rep, _ := p.Replace.Get()
		v, err := rep.Eval(nil, env)
		if err != nil {
			return Result{}, err
		}
		if v.IsNull() {
			return Result{}, dberr.New(reasons.InvalidValue, "the fence ID of FENCE TENANT REPLACE is NULL; write the fence_id of the fence to take over, which system.tenant_fences and the metadata fenceId of TENANT_FENCED show")
		}
		step, replace = commitrequest.FenceReplace, [16]byte(v.AsUUID())
	}
	if err := ta.tx.FenceTenant(step, replace); err != nil {
		return Result{}, err
	}
	ktn, err := ta.keyspaceTenant("FENCE TENANT")
	if err != nil {
		return Result{}, err
	}
	var (
		superseded [32]byte
		clearBound bool
	)
	if step == commitrequest.FenceReplace || step == commitrequest.FenceForce {
		fenceKey, kerr := keyspace.TenantFenceKey(ktn)
		if kerr != nil {
			return Result{}, dberr.Internal(kerr)
		}
		rawFence, fenced, lerr := ta.tx.Lookup(fenceKey)
		if lerr != nil {
			return Result{}, lerr
		}
		if step == commitrequest.FenceReplace && !fenced {
			return Result{}, nil
		}
		if fenced {
			cur, derr := keyspace.DecodeTenantFence(rawFence)
			if derr != nil {
				return Result{}, dberr.Internal(derr)
			}
			if step == commitrequest.FenceReplace && cur.FenceID != replace {
				return Result{}, nil
			}
			pre, _ := ta.tx.FencePrecondition()
			if cur.TokenDigest != pre.Token.Sum() {
				superseded, clearBound = cur.TokenDigest, true
			}
		}
	}
	var updates []jobUpdate
	if err := scanActiveDMLJobs(ta.tx, ktn, func(key []byte, rec jobfmt.JobRecord, dml jobfmt.DMLJobSpec, sc jobfmt.DMLSingleTenant) error {
		if !clearBound {
			return nil
		}
		bound, isBound := sc.Registration.(jobfmt.DMLRegistrationBoundTenant)
		if !isBound || bound.FenceTokenSHA256 != superseded {
			return nil
		}
		u, uerr := unbindJobUpdate(key, rec, dml, sc)
		if uerr != nil {
			return uerr
		}
		updates = append(updates, u)
		return nil
	}); err != nil {
		return Result{}, err
	}
	return Result{}, applyJobUpdates(ta.tx, updates)
}

// unfenceTenant runs the plan p of an UNFENCE TENANT: it scans the tenant's
// active_dml_job (0x2a) span as an OCC range read. Without FORCE, any
// fence-bound job rejects with JOB_IN_PROGRESS naming the smallest job ID.
// With FORCE, every fence-bound job is unbound and bound RUNNING jobs
// transition to PAUSED with StopSeq++ before recording the unfence.
func (ta tenantAdmin) unfenceTenant(p *plan.UnfenceTenant) (Result, error) {
	ktn, err := ta.keyspaceTenant("UNFENCE TENANT")
	if err != nil {
		return Result{}, err
	}
	step := commitrequest.UnfencePlain
	if p.Force {
		step = commitrequest.UnfenceForce
	}
	var (
		minBound ids.JobID
		hasBound bool
		updates  []jobUpdate
	)
	if err := scanActiveDMLJobs(ta.tx, ktn, func(key []byte, rec jobfmt.JobRecord, dml jobfmt.DMLJobSpec, sc jobfmt.DMLSingleTenant) error {
		if _, isBound := sc.Registration.(jobfmt.DMLRegistrationBoundTenant); !isBound {
			return nil
		}
		if !p.Force {
			if !hasBound || rec.ID.Compare(minBound) < 0 {
				minBound, hasBound = rec.ID, true
			}
			return nil
		}
		u, uerr := unbindJobUpdate(key, rec, dml, sc)
		if uerr != nil {
			return uerr
		}
		updates = append(updates, u)
		return nil
	}); err != nil {
		return Result{}, err
	}
	if !p.Force && hasBound {
		jid := dberr.IdentOf(minBound)
		return Result{}, dberr.NewMsg(reasons.JobInProgress,
			dberr.Sprintf("active DML job %s is bound to the fence token of the tenant; finish or kill the job, or run UNFENCE TENANT FORCE, before unfencing", jid),
			dberr.FieldIdent(reasons.MetadataJobId, jid))
	}
	if err := applyJobUpdates(ta.tx, updates); err != nil {
		return Result{}, err
	}
	return Result{}, ta.tx.UnfenceTenant(step)
}
