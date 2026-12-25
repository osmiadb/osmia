package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// MaxMetaUnfinishedJobs is the maximum number of non-terminal job records
// allowed on the Meta Shard at one time.
const MaxMetaUnfinishedJobs = 64

type jobBatchAuth struct {
	cap auth.JobCap
}

func (a jobBatchAuth) checkBatchAuth(tn tenant.Key) error { return a.cap.CheckTenant(tn) }
func (jobBatchAuth) isCatalog() bool                      { return true }
func (jobBatchAuth) dataCap() (auth.DataTxCap, bool)      { return auth.DataTxCap{}, false }
func (a jobBatchAuth) principal() authz.Principal         { return a.cap.Principal() }
func (jobBatchAuth) stmtAuthFor(context.Context, authorizer, *txn.Tx, statements.Kind) (stmtAuth, error) {
	return nil, dberr.Internal(errors.New("job batch auth does not execute interactive statements"))
}

// startDDLJob registers one START JOB ALTER TABLE statement on the Meta Shard
// p, enforcing replay-before-bind idempotency checks, authorization, table
// slot exclusivity, unfinished-job and catalog size limits, dry_run, atomic
// 0x08 + 0x06 + 0x05 commit, and audit.job_id emission.
func startDDLJob(p *Processor, ctx context.Context, req StartJobRequest, params ParamMap, parsed *syntax.Parsed) (StartJobResult, TxMeta, error) {
	var keyState *keyOfBatch
	if req.Key != nil {
		k, err := idempotency.RecordKey(tenant.Key{}, req.Key.Key)
		if err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		release, err := p.inProgress.Acquire(ctx, k, nil)
		if err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		defer release()
		keyState = &keyOfBatch{
			Idempotency: *req.Key,
			record:      k,
			kind:        idempotency.RecordOfStartJob,
			fence:       req.Fence,
		}
	}
	var seen logentry.LSN
	for {
		res, meta, err := startDDLJobOnce(p, ctx, req, params, parsed, keyState, seen)
		if c, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, c.last)
			continue
		}
		if err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		if keyState != nil && keyState.replayed {
			return res, meta, nil
		}
		if !req.DryRun {
			p.metrics.TxCommitted(kindBatch)
			if keyState != nil {
				p.records.Change(1, keyState.size)
				if keyState.replaced > 0 {
					p.records.Change(-1, -keyState.replaced)
				}
			}
		}
		return res, meta, nil
	}
}

func startDDLJobOnce(p *Processor, ctx context.Context, req StartJobRequest, params ParamMap, parsed *syntax.Parsed, keyState *keyOfBatch, seen logentry.LSN) (res StartJobResult, meta TxMeta, retErr error) {
	acctReq := newRequest(ctx, tenant.Key{})
	ss := stmtStatsOf(p)
	start := ss.startTime()
	recorded := false
	recordOutcome := func(err error, txAcct *accountTx) {
		if recorded {
			return
		}
		recorded = true
		ss.record(acctReq, parsed, err, ss.elapsedSince(start), 0, 0, 0, nil, false, req.DryRun, txAcct)
	}
	s, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	snapCatalog := s.Catalog().Version()
	tx := p.newTxWithShared(s, nil, acctReq)
	txOpen := true
	closeTx := func() error {
		if !txOpen {
			return nil
		}
		txOpen = false
		return tx.Close()
	}
	defer func() {
		if cerr := closeTx(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()

	var reused *peekValid
	if keyState != nil {
		br := batchRun{req: acctReq, hasDDL: true, key: keyState, auth: jobBatchAuth{cap: req.Cap}}
		pk, perr := p.peekIdempotency(ctx, tx, br, snapCatalog, nil)
		if perr != nil {
			return StartJobResult{}, TxMeta{}, perr
		}
		switch v := pk.(type) {
		case peekExpired:
			keyState.replaced = int64(v.rawLen)
			if _, _, gerr := tx.Get(nil, keyState.record); gerr != nil {
				return StartJobResult{}, TxMeta{}, gerr
			}
		case peekNone:
			keyState.replaced = 0
			if _, _, gerr := tx.Get(nil, keyState.record); gerr != nil {
				return StartJobResult{}, TxMeta{}, gerr
			}
		case peekValid:
			if uerr := interactive.MatchReplayAuth(v.auth, interactive.ReplayAuthCases[error]{
				Allowed: func() error { return nil },
				Unauth:  func(aerr error) error { return aerr },
				Denied:  func(error) error { return nil },
			}); uerr != nil {
				recordOutcome(uerr, nil)
				return StartJobResult{}, TxMeta{}, uerr
			}
			allowed := interactive.MatchReplayAuth(v.auth, interactive.ReplayAuthCases[bool]{
				Allowed: func() bool { return true },
				Unauth:  func(error) bool { return false },
				Denied:  func(error) bool { return false },
			})
			if v.sameRequest && allowed {
				keyState.replayed = true
				if err := keyState.Replay(v.record.Response); err != nil {
					return StartJobResult{}, TxMeta{}, err
				}
				recordOutcome(nil, nil)
				return StartJobResult{Replayed: true}, TxMeta{DDL: true, CatalogVersion: snapCatalog}, nil
			}
			r := v
			reused = &r
		}
	}

	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}
	cp, bindErr := p.plans.LookupPlanWithScan(tx, scan, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil)
	loadAuth := func() (catalog.AuthSnapshot, error) {
		return s.Catalog().Auth(s.Scan)
	}
	if err := p.auth.job(loadAuth, req.Cap, tx.Tenant(), parsed.Statement.Kind(), cp.Bound); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if reused != nil {
		if rerr := interactive.MatchReplayAuth(reused.auth, interactive.ReplayAuthCases[error]{
			Allowed: func() error { return nil },
			Unauth:  func(aerr error) error { return aerr },
			Denied:  func(derr error) error { return derr },
		}); rerr != nil {
			recordOutcome(rerr, nil)
			return StartJobResult{}, TxMeta{}, rerr
		}
		if !reused.sameRequest {
			err := idempotency.KeyReused(reused.record, keyState.kind)
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
	}
	if bindErr != nil {
		recordOutcome(bindErr, nil)
		return StartJobResult{}, TxMeta{}, bindErr
	}
	if _, err := boundParamValues(params)(cp.Bound.Params, cp.Bound.Optionals); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	full := diskfull.IsFull(p.diskFull)
	hasKey, keyTTL := batchKeyTTL(keyState)
	if err := diskfull.CheckIdempotencyTTL(full, hasKey, keyTTL); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	var dfSummary diskfull.TxSummary
	if err := diskfull.AdmitStep(full, true, &dfSummary, cp.Bound.DiskFullClass, parsed.Statement); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	pl, ok := cp.Bound.Plan.(*plan.DDLJobPlan)
	if !ok {
		err := dberr.Internal(fmt.Errorf("START JOB ALTER TABLE bound to %T, want *plan.DDLJobPlan", cp.Bound.Plan))
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	var startSpec catalog.OnlineDDLStart
	var pendingTenantUser opt.Val[bind.SetColumnTenantTypeJobOp]
	switch op := pl.Op.(type) {
	case bind.AddIndexJobOp:
		startSpec = catalog.StartAddIndex{Column: op.Column, KeyVersion: op.KeyVersion}
	case bind.AddUniqueJobOp:
		startSpec = catalog.StartAddUnique{Name: op.Name, Columns: op.Columns, KeyVersion: op.KeyVersion}
	case bind.AddCheckJobOp:
		startSpec = catalog.StartAddCheck{Name: op.Name, Condition: op.Condition}
	case bind.SetNotNullJobOp:
		startSpec = catalog.StartSetNotNull{Column: op.Column}
	case bind.SetColumnTenantTypeJobOp:
		startSpec = catalog.StartSetColumnTenantType{
			Column:       op.Column,
			TenantTypeID: ids.TenantTypeID(op.Target.ID),
			Schema:       op.Target.Schema,
			Name:         op.Target.Name,
			NullChange:   op.NullChange,
		}
		pendingTenantUser = opt.Some(op)
	case bind.RebuildIndexJobOp:
		startSpec = catalog.StartRebuildKey{
			Target:     catalog.RebuildIndexTarget{IndexID: op.IndexID},
			KeyVersion: op.KeyVersion,
		}
	case bind.RebuildUniqueJobOp:
		startSpec = catalog.StartRebuildKey{
			Target:     catalog.RebuildUniqueTarget{ConstraintID: op.ConstraintID},
			KeyVersion: op.KeyVersion,
		}
	default:
		err := dberr.Internal(fmt.Errorf("START JOB ALTER TABLE bound unsupported op %T", pl.Op))
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}

	descKey := catalog.DescriptorKey(pl.TableID)
	oldDescBytes, found, err := tx.Get(nil, descKey)
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	if !found {
		err := dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the table %s does not exist", pl.FullIdent))
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	oldDesc, err := catalog.DecodeDescriptor(pl.TableID, oldDescBytes)
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	oldTbl, ok := oldDesc.(*catalog.Table)
	if !ok {
		return StartJobResult{}, TxMeta{}, dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.Table", pl.TableID, oldDesc))
	}

	if err := checkMetaUnfinishedJobLimit(tx); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}

	rawID := p.lead.NewV7()
	jobID, err := ids.JobIDFromBytes(rawID[:])
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	newTbl, err := catalog.BeginOnlineDDL(oldTbl, jobID, startSpec)
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	newDescBytes, err := catalog.EncodeDescriptor(newTbl)
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	if err := catalog.CheckDefinition(newTbl, pl.FullIdent, newDescBytes); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	beforeBytes, err := tx.CatalogBytes()
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	afterBytes := beforeBytes + int64(len(newDescBytes)-len(oldDescBytes))
	var tenantTypeKey []byte
	var tenantTypeBytes []byte
	if tOp, hasTenant := pendingTenantUser.Get(); hasTenant {
		ntKey := catalog.DescriptorKey(tOp.Target.ID)
		oldNTBytes, ntFound, nerr := tx.Get(nil, ntKey)
		if nerr != nil {
			return StartJobResult{}, TxMeta{}, nerr
		}
		typeIdent := types.NominalOf(tOp.Target, types.Of(types.String)).NominalIdent()
		if !ntFound {
			err := dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the type %s does not exist", typeIdent),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType),
				dberr.FieldIdent(reasons.MetadataObjectName, typeIdent))
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
		ntDesc, derr := catalog.DecodeDescriptor(tOp.Target.ID, oldNTBytes)
		if derr != nil {
			return StartJobResult{}, TxMeta{}, derr
		}
		nt, isNT := ntDesc.(*catalog.NominalType)
		if !isNT || !nt.IsTenant || nt.Base.Kind() != types.String {
			err := dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type %s is not a tenant type over STRING", typeIdent))
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
		nt = nt.Clone()
		nt.AddUser(catalog.TypeUser{UserKind: catalog.KindTable, Table: pl.TableID, Column: tOp.Column, TableName: pl.Full})
		newNTBytes, eerr := catalog.EncodeDescriptor(nt)
		if eerr != nil {
			return StartJobResult{}, TxMeta{}, eerr
		}
		if cerr := catalog.CheckDefinition(nt, typeIdent, newNTBytes); cerr != nil {
			recordOutcome(cerr, nil)
			return StartJobResult{}, TxMeta{}, cerr
		}
		afterBytes += int64(len(newNTBytes) - len(oldNTBytes))
		tenantTypeKey, tenantTypeBytes = ntKey, newNTBytes
	}
	if err := catalog.CheckGrowth(beforeBytes, afterBytes); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if req.DryRun {
		if err := closeTx(); err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		recordOutcome(nil, nil)
		return StartJobResult{}, TxMeta{DDL: true, CatalogVersion: snapCatalog}, nil
	}

	owner, err := buildJobOwner(p, tx, s, req.Cap.Principal())
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	shape := syntax.StatementShapeOf(parsed)
	rec := jobfmt.JobRecord{
		ID:            jobID,
		Statement:     shape.Statement.String(),
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     ids.EpochMicros(math.MaxInt64),
		StopSeq:       0,
		Owner:         owner,
		Spec: jobfmt.DDLJobSpec{
			NamespaceID:    pl.NamespaceID,
			TableID:        pl.TableID,
			CatalogVersion: ids.CatalogVersion(snapCatalog),
		},
	}
	jobKey := keyspace.JobKey(jobID)
	placeholder, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	if err := tx.Put(descKey, newDescBytes); err != nil {
		recordOutcome(err, tx.Account())
		return StartJobResult{}, TxMeta{}, err
	}
	if len(tenantTypeKey) > 0 {
		if err := tx.Put(tenantTypeKey, tenantTypeBytes); err != nil {
			recordOutcome(err, tx.Account())
			return StartJobResult{}, TxMeta{}, err
		}
	}
	if err := tx.Put(jobKey, placeholder); err != nil {
		recordOutcome(err, tx.Account())
		return StartJobResult{}, TxMeta{}, err
	}

	privs, nonLifecycle, err := resolvePrivilegeEntries(tx.Catalog(), tenant.Key{}, true, cp.Bound, parsed.Statement.Kind())
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	if keyState != nil {
		if req.SetResult != nil {
			req.SetResult(jobID.String())
		}
		privBytes, err := idempotency.EncodePrivileges(privs)
		if err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		keyState.privBytes = privBytes
		response, err := keyState.Response()
		if err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		txAcct := tx.Account()
		accounted := len(privBytes) + len(response)
		completed := func() ([]byte, error) {
			return idempotency.FinalizeResponse(txAcct, keyState.record, keyState.fence, privBytes, &accounted, &keyState.size, keyState.Response)
		}
		if err := tx.Record(idempotency.RecordMark(keyState.record, keyState.kind, keyState.fence, keyState.Hash, keyState.TTL, privBytes, response), completed); err != nil {
			recordOutcome(err, tx.Account())
			return StartJobResult{}, TxMeta{}, err
		}
		keyState.size = idempotency.RecordSize(keyState.record, response, keyState.fence, privBytes)
	}

	var audits []interactive.AuditEntry
	if entry, ok := buildAuditEntry(parsed, tenant.Key{}, opt.None[dberr.Ident]()); ok {
		entry.JobID = opt.Some(jobID)
		audits = append(audits, entry)
	}
	ca := &commitAuth{
		principal:    req.Cap.Principal(),
		isCatalog:    true,
		privileges:   privs,
		nonLifecycle: nonLifecycle,
		audits:       audits,
	}
	txAcct := tx.Account()
	txOpen = false
	cr, err := p.commitCatalog(ctx, tx, stampJobSend(p.adj.Commit, jobKey, func(at ids.EpochMicros) (jobfmt.JobRecord, error) {
		r := rec
		r.StartedAt = at
		return r, nil
	}), commitrequest.DiskFullRejectClient, ca, jobStateChangedEvent{id: jobID, kind: jobfmt.JobKindDDL, state: jobfmt.JobStateRunning})
	if err != nil {
		if _, isConflict := errors.AsType[conflictError](err); !isConflict {
			recordOutcome(err, txAcct)
		}
		return StartJobResult{}, TxMeta{}, err
	}
	if req.SetResult != nil {
		req.SetResult(jobID.String())
	}
	recordOutcome(nil, txAcct)
	ver := snapCatalog
	if cr.committed {
		ver = cr.catalogVersion
	}
	return StartJobResult{JobID: jobID.String()}, TxMeta{DDL: true, CatalogVersion: ver}, nil
}

type accountTx = account.Transaction

func checkMetaUnfinishedJobLimit(tx *txn.Tx) error {
	unfinished := 0
	err := tx.Scan(nil, keys.Job.Tag(), keys.Job.End(), func(_, value []byte) error {
		sum, derr := jobfmt.DecodeJobRecordSummary(value)
		if derr != nil {
			return derr
		}
		if !sum.State.IsTerminal(sum.Kind) {
			unfinished++
		}
		return nil
	})
	if err != nil {
		return err
	}
	if unfinished >= MaxMetaUnfinishedJobs {
		return dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("Meta Shard has %d unfinished jobs, reaching the limit of %d; wait for active jobs to finish or kill one before starting another", unfinished, MaxMetaUnfinishedJobs),
			dberr.Field(reasons.MetadataLimit, "unfinished_jobs"))
	}
	return nil
}

func buildJobOwner(p *Processor, tx *txn.Tx, s *snapshots.Handle, principal authz.Principal) (jobfmt.JobOwner, error) {
	roleScan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}
	roleRecords, err := catalog.LoadRoles(roleScan)
	if err != nil {
		return jobfmt.JobOwner{}, err
	}
	directRoles := principal.Roles()
	if !principal.IsLoopback() {
		authSnap, err := s.Catalog().Auth(s.Scan)
		if err != nil {
			return jobfmt.JobOwner{}, err
		}
		lp, af := auth.VerifyLiveCredential(principal, p.now(), authSnap.WithAuthEnabled(true))
		if af != nil {
			return jobfmt.JobOwner{}, af
		}
		directRoles = lp.DirectRoles()
	}
	roles := make([]jobfmt.JobRole, 0, len(directRoles))
	for _, rn := range directRoles {
		rec, exists := roleRecords[rn]
		if !exists {
			return jobfmt.JobOwner{}, dberr.NewMsg(reasons.PermissionDenied, dberr.Sprintf("role %s no longer exists", dberr.IdentOf(rn)))
		}
		var roleID opt.Val[ids.ObjectID]
		if !rec.BuiltIn {
			id, ok := rec.RoleID.Get()
			if !ok || id == 0 {
				return jobfmt.JobOwner{}, dberr.Internal(fmt.Errorf("role %q is missing its object ID", rn))
			}
			roleID = opt.Some(id)
		}
		roles = append(roles, jobfmt.JobRole{ID: roleID, Name: rn.String()})
	}
	var cred jobfmt.JobCredential = jobfmt.NoCredential{}
	if tn, ok := principal.TokenName().Get(); ok {
		cred = jobfmt.TokenCredential{Name: tn.String()}
	} else if iss, ok := principal.IssuerName().Get(); ok {
		sub, _ := principal.Subject().Get()
		cred = jobfmt.JWTCredential{IssuerName: iss.String(), Subject: sub.CatalogText()}
	}
	return jobfmt.JobOwner{
		Origin:     jobfmt.OriginUser{},
		Roles:      roles,
		Credential: cred,
	}, nil
}

// stampJobSend wraps next so req.Finalize appends a second put of jobKey
// encoded with the finalized commit time.
func stampJobSend(next send, jobKey []byte, build func(at ids.EpochMicros) (jobfmt.JobRecord, error)) send {
	return func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		prev := req.Finalize
		req.Finalize = func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
			var more []logentry.Mutation
			if prev != nil {
				var err error
				if more, err = prev(f); err != nil {
					return nil, err
				}
			}
			rec, err := build(ids.EpochMicrosOf(f.CommitTime))
			if err != nil {
				return nil, err
			}
			encoded, err := jobfmt.EncodeJobRecord(rec)
			if err != nil {
				return nil, err
			}
			return append(more, logentry.TablePut{Key: jobKey, Value: encoded}), nil
		}
		return next(ctx, req)
	}
}
