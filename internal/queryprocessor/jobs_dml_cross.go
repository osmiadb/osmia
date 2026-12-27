package queryprocessor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// MetaDMLJob bundles a Meta cross-tenant DML job record (0x06) with the
// target table's tenant type ID and current DMLReservation observed in the
// same snapshot.
type MetaDMLJob struct {
	Record             jobfmt.JobRecord
	Spec               jobfmt.DMLJobSpec
	MetaCatalogVersion logentry.LSN
	TenantTypeID       ids.TenantTypeID
	Reservation        opt.Val[catalog.DMLSlotReservation]
}

// CrossTenantDMLTask describes one runnable cross-tenant DML job observed on a
// tenant Data Shard via Table.DMLReservation.
//
//exhaustruct:enforce
type CrossTenantDMLTask struct {
	TableID      ids.ObjectID
	JobID        ids.JobID
	TenantTypeID ids.TenantTypeID
	StopSeq      uint64
}

// startCrossTenantDMLJob registers one START JOB CROSS TENANT
// { UPDATE | DELETE | INSERT ... SELECT } statement on the Meta Shard p.
func startCrossTenantDMLJob(p *Processor, ctx context.Context, req StartJobRequest, params ParamMap, parsed *syntax.Parsed) (StartJobResult, TxMeta, error) {
	if _, hasTenant := req.Tenant.Get(); hasTenant {
		return StartJobResult{}, TxMeta{}, dberr.New(reasons.InvalidRequest, "a request with a tenant ID cannot send START JOB CROSS TENANT; send it without a tenant ID")
	}
	if req.Fence.Has() {
		return StartJobResult{}, TxMeta{}, dberr.New(reasons.InvalidRequest, "a StartJob request without a tenant cannot carry a fence_token")
	}
	j, ok := parsed.Statement.(*syntax.StartJob)
	if !ok || !bind.CheckCrossTenantDMLJobSyntaxStmt(j) {
		return StartJobResult{}, TxMeta{}, dberr.Internal(fmt.Errorf("startCrossTenantDMLJob received unexpected statement %T", parsed.Statement))
	}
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
	reconciled := map[leaseTableShard]bool{}
	var seen logentry.LSN
	for {
		res, meta, err := startCrossTenantDMLJobOnce(p, ctx, req, params, parsed, j, keyState, seen)
		if cf, isConflict := errors.AsType[conflictError](err); isConflict && ctx.Err() == nil {
			seen = max(seen, cf.last)
			continue
		}
		if slotErr, isSlot := errors.AsType[*CrossTenantDMLSlotError](err); isSlot && ctx.Err() == nil {
			retry, shardJobs, rerr := NewJobCoordinator(p).reconcileLeaseShards(ctx, slotErr.TableID, slotErr.Shards, slotErr.HolderJobs, reconciled)
			if rerr != nil {
				return StartJobResult{}, TxMeta{}, rerr
			}
			if retry {
				seen = 0
				continue
			}
			return StartJobResult{}, TxMeta{}, slotErr.WithJobIDs(shardJobs)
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
			if meta.CatalogVersion > 0 && p.sharedRefs.IsMultiShard() {
				if serr := p.router.CatchUpCatalog(ctx, meta.CatalogVersion, p.allDataShards()...); serr != nil {
					return res, meta, serr
				}
			}
		}
		return res, meta, nil
	}
}

func startCrossTenantDMLJobOnce(
	p *Processor,
	ctx context.Context,
	req StartJobRequest,
	params ParamMap,
	parsed *syntax.Parsed,
	j *syntax.StartJob,
	keyState *keyOfBatch,
	seen logentry.LSN,
) (res StartJobResult, meta TxMeta, retErr error) {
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

	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}
	cp, bindErr := p.plans.LookupPlanWithScan(tx, scan, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil)
	loadAuth := func() (catalog.AuthSnapshot, error) {
		return s.Catalog().Auth(s.Scan)
	}
	if err := p.auth.job(loadAuth, req.Cap, tenant.Key{}, parsed.Statement.Kind(), cp.Bound); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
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
				Denied:  func(derr error) error { return derr },
			}); uerr != nil {
				recordOutcome(uerr, nil)
				return StartJobResult{}, TxMeta{}, uerr
			}
			if !v.sameRequest {
				err := idempotency.KeyReused(v.record, keyState.kind)
				recordOutcome(err, nil)
				return StartJobResult{}, TxMeta{}, err
			}
			keyState.replayed = true
			if err := keyState.Replay(v.record.Response); err != nil {
				return StartJobResult{}, TxMeta{}, err
			}
			recordOutcome(nil, nil)
			return StartJobResult{Replayed: true}, TxMeta{DDL: true, CatalogVersion: snapCatalog}, nil
		}
	}
	if bindErr != nil {
		recordOutcome(bindErr, nil)
		return StartJobResult{}, TxMeta{}, bindErr
	}
	pv, err := boundParamValues(params)(cp.Bound.Params, cp.Bound.Optionals)
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if up, ok := cp.Bound.Plan.(*plan.Update); ok {
		if err := bind.CheckDMLJobOptionalAssignments(up.Optional, pv); err != nil {
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
	}
	encodedParams, err := encodeDMLJobParams(cp.Bound.Params, params)
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if wireBytes := jobfmt.ParamsWireSize(encodedParams); wireBytes > jobfmt.MaxParamsBytes {
		err := dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("serialized StartJob params occupy %d bytes, exceeding the limit of %d bytes", wireBytes, jobfmt.MaxParamsBytes),
			dberr.Field(reasons.MetadataLimit, "job_params"))
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	targetTbl, srcTblOpt, dmlStmt, err := dmlJobTargetOf(cp.Bound.Plan)
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if !targetTbl.Def.HasTenant() {
		err := dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT requires a TENANT KEY target table, but %s has no TENANT KEY", targetTbl.NameIdent))
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if srcTbl, hasSrc := srcTblOpt.Get(); hasSrc && (!srcTbl.Def.HasTenant() || srcTbl.Def.TenantTypeID() != targetTbl.Def.TenantTypeID()) {
		err := dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("START JOB CROSS TENANT INSERT requires source %s and destination %s to declare the same TENANT KEY type", srcTbl.NameIdent, targetTbl.NameIdent))
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	boundTargetID, _, refTableIDs, err := dmlJobTableIDs(cp.Bound.Plan)
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if boundTargetID != targetTbl.Def.ID {
		return StartJobResult{}, TxMeta{}, dberr.Internal(fmt.Errorf("cross-tenant DML target table ID mismatch: %d != %d", boundTargetID, targetTbl.Def.ID))
	}
	pos := j.Statement.Pos()
	if pos < 0 || pos >= len(parsed.Text) {
		return StartJobResult{}, TxMeta{}, dberr.Internal(fmt.Errorf("inner DML statement offset %d out of range for SQL length %d", pos, len(parsed.Text)))
	}
	rawSQL := parsed.Text[pos:]
	payloadBytes, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{
		RawSQL:             rawSQL,
		Params:             encodedParams,
		ReferencedTableIDs: refTableIDs,
	})
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	stmtText := syntax.StatementShape(parsed).String()
	stmtBytes, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: stmtText})
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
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
	if len(targetTbl.Def.OnDeleteEmits) > 0 {
		err := dberr.New(reasons.Unimplemented, "this server does not run DML jobs on tables with ON DELETE EMIT INTO hooks")
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if err := checkMetaUnfinishedJobLimit(tx); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}

	targetTableID := targetTbl.Def.ID
	targetNamespaceID, err := lookupTableNamespaceID(tx, targetTbl)
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	slotIdents := map[ids.ObjectID]dberr.Ident{targetTableID: targetTbl.NameIdent}
	if srcTbl, hasSrc := srcTblOpt.Get(); hasSrc {
		slotIdents[srcTbl.Def.ID] = srcTbl.NameIdent
		srcNamespaceID, serr := lookupTableNamespaceID(tx, srcTbl)
		if serr != nil {
			recordOutcome(serr, nil)
			return StartJobResult{}, TxMeta{}, serr
		}
		if ins, isIns := dmlStmt.(jobfmt.DMLInsertSelect); isIns {
			ins.SourceNamespaceID = opt.Some(srcNamespaceID)
			dmlStmt = ins
		}
	}
	slotTables, err := (jobfmt.DMLJobSpec{
		Scope:             nil,
		Statement:         dmlStmt,
		TargetNamespaceID: opt.Some(targetNamespaceID),
		TargetTableID:     targetTableID,
		FrozenNow:         0,
	}).SlotTableIDs()
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	// Slot check: reject with JOB_IN_PROGRESS if any 0x29 lease (after one
	// reconcile) or DMLReservation exists on any slot table in sorted ID order.
	// PendingDDL is intentionally not checked.
	liveTables := make(map[ids.ObjectID]*catalog.Table, len(slotTables))
	for _, tid := range slotTables {
		tblIdent := slotIdents[tid]
		if err := CheckCrossTenantDMLSlot(tx, tid); err != nil {
			if _, isSlot := errors.AsType[*CrossTenantDMLSlotError](err); !isSlot {
				recordOutcome(err, nil)
			}
			return StartJobResult{}, TxMeta{}, err
		}
		rawDesc, foundDesc, err := tx.Get(nil, keyspace.DescriptorKey(tid))
		if err != nil {
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
		if !foundDesc {
			err := dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the table %s does not exist", tblIdent),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable),
				dberr.FieldIdent(reasons.MetadataObjectName, tblIdent))
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
		desc, err := catalog.DecodeDescriptor(tid, rawDesc)
		if err != nil {
			return StartJobResult{}, TxMeta{}, dberr.Internal(err)
		}
		liveTbl, isTbl := desc.(*catalog.Table)
		if !isTbl {
			return StartJobResult{}, TxMeta{}, dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.Table", tid, desc))
		}
		if tid == targetTableID && len(liveTbl.OnDeleteEmits) > 0 {
			err := dberr.New(reasons.Unimplemented, "this server does not run DML jobs on tables with ON DELETE EMIT INTO hooks")
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
		liveTables[tid] = liveTbl
	}
	if req.DryRun {
		if err := closeTx(); err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		recordOutcome(nil, nil)
		return StartJobResult{}, TxMeta{DDL: true, CatalogVersion: snapCatalog}, nil
	}

	rawID := p.lead.NewV7()
	jobID, err := ids.JobIDFromBytes(rawID[:])
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	owner, err := buildJobOwner(p, tx, s, req.Cap.Principal())
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}

	rec := jobfmt.JobRecord{
		ID:            jobID,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     ids.EpochMicros(math.MaxInt64),
		StopSeq:       0,
		Owner:         owner,
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLCrossTenant{},
			Statement:         dmlStmt,
			TargetNamespaceID: opt.Some(targetNamespaceID),
			TargetTableID:     targetTableID,
			FrozenNow:         ids.EpochMicros(math.MaxInt64),
		},
	}
	jobKey := keyspace.JobKey(jobID)
	payloadKey, err := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	stmtKey, err := keyspace.JobStatementKey(keyspace.NoTenant(), jobID)
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	placeholder, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	if err := tx.Put(jobKey, placeholder); err != nil {
		recordOutcome(err, tx.Account())
		return StartJobResult{}, TxMeta{}, err
	}
	if err := tx.Put(payloadKey, payloadBytes); err != nil {
		recordOutcome(err, tx.Account())
		return StartJobResult{}, TxMeta{}, err
	}
	if err := tx.Put(stmtKey, stmtBytes); err != nil {
		recordOutcome(err, tx.Account())
		return StartJobResult{}, TxMeta{}, err
	}
	for _, tid := range slotTables {
		cloned := liveTables[tid].Clone()
		cloned.DMLReservation = opt.Some(catalog.DMLSlotReservation{
			JobID:   jobID,
			StopSeq: 0,
			Paused:  false,
		})
		descBytes, err := catalog.EncodeDescriptor(cloned)
		if err != nil {
			return StartJobResult{}, TxMeta{}, dberr.Internal(err)
		}
		if err := tx.Put(keyspace.DescriptorKey(tid), descBytes); err != nil {
			recordOutcome(err, tx.Account())
			return StartJobResult{}, TxMeta{}, err
		}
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
		sp := r.Spec.(jobfmt.DMLJobSpec)
		sp.FrozenNow = at
		r.Spec = sp
		return r, nil
	}), commitrequest.DiskFullRejectClient, ca, jobStateChangedEvent{id: jobID, kind: jobfmt.JobKindDML, state: jobfmt.JobStateRunning})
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

// ListActiveMetaDMLJobs returns all non-terminal cross-tenant DML job records
// (0x06) on the Meta Shard paired with their target table's tenant type and
// DMLReservation, reading locally applied state.
func (c *JobCoordinator) ListActiveMetaDMLJobs(_ context.Context) (out []MetaDMLJob, retErr error) {
	v, err := c.meta.storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, v.Close()) }()
	catVer := v.CatalogVersion()
	cv := c.meta.catalogs.Take(catVer)
	defer c.meta.catalogs.Release(cv)
	cat := cv.Reader(v.Get)
	err = v.Scan(keys.Job.Tag(), keys.Job.End(), func(_, value []byte) error {
		sum, derr := jobfmt.DecodeJobRecordSummary(value)
		if derr != nil {
			return derr
		}
		if sum.State.IsTerminal(sum.Kind) || sum.Kind != jobfmt.JobKindDML {
			return nil
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return derr
		}
		dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec)
		if !isDML {
			return nil
		}
		if _, isCross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); !isCross {
			return nil
		}
		entry := MetaDMLJob{
			Record:             rec,
			Spec:               dmlSpec,
			MetaCatalogVersion: catVer,
		}
		d, found, derr := cat.Descriptor(dmlSpec.TargetTableID)
		if derr != nil {
			return derr
		}
		if found {
			if tbl, isTbl := d.(*catalog.Table); isTbl {
				entry.TenantTypeID = tbl.TenantTypeID()
				entry.Reservation = tbl.DMLReservation
			}
		}
		out = append(out, entry)
		return nil
	})
	return out, err
}

// ListShardCrossTenantDMLJobs returns runnable cross-tenant DML tasks whose
// unpaused DMLReservation is applied on shardID and whose owned buckets
// still have unfinished work, sorted by (TableID, JobID).
func (c *JobCoordinator) ListShardCrossTenantDMLJobs(ctx context.Context, shardID ids.ShardID) (out []CrossTenantDMLTask, retErr error) {
	if c.meta.sharedRefs.IsMultiShard() && shardID == shardmap.GlobalID {
		return nil, nil
	}
	p, ok := c.processorFor(shardID)
	if !ok {
		return nil, nil
	}
	sm, err := shardMapOf(c.meta)
	if err != nil {
		return nil, err
	}
	v, err := p.storage.View()
	if err != nil {
		return nil, snapshots.StateStopped()
	}
	defer func() { retErr = errors.Join(retErr, v.Close()) }()
	tables, err := listTablesCtx(ctx, v.Scan, v.Get)
	if err != nil {
		return nil, err
	}
	seenJobs := make(map[ids.JobID]bool)
	for _, named := range tables {
		tbl := named.Def
		if !tbl.HasTenant() {
			continue
		}
		res, hasRes := tbl.DMLReservation.Get()
		if !hasRes || res.Paused || seenJobs[res.JobID] {
			continue
		}
		seenJobs[res.JobID] = true
		tt := tbl.TenantTypeID()
		owned := ownedBuckets(c.meta.sharedRefs.IsMultiShard(), sm, shardID, tt)
		if len(owned) == 0 {
			continue
		}
		entries, eerr := scanJobProgressOnView(v.Scan, tt, res.JobID)
		if eerr != nil {
			return nil, eerr
		}
		if _, allDone, _, _ := summarizeShardProgress(owned, entries); allDone {
			continue
		}
		out = append(out, CrossTenantDMLTask{
			TableID:      tbl.ID,
			JobID:        res.JobID,
			TenantTypeID: tt,
			StopSeq:      res.StopSeq,
		})
	}
	slices.SortFunc(out, func(a, b CrossTenantDMLTask) int {
		if n := cmp.Compare(a.TableID, b.TableID); n != 0 {
			return n
		}
		return a.JobID.Compare(b.JobID)
	})
	return out, nil
}

// CrossTenantChunkHooks supplies optional worker-lifecycle hooks to
// ExecuteCrossTenantDMLChunk. AttachTenant is called with the chosen tenant
// before opening the tenant snapshot so StopTenantJobs can drain the chunk on
// FENCE/PURGE. BeforeBarrier is called after Meta transitions the job to
// FAILED and strictly before AwaitJobStopBarrier runs so the calling worker
// detaches its own chunk entry and passes its parent context without canceling
// itself.
type CrossTenantChunkHooks struct {
	AttachTenant  func(keyspace.Tenant)
	BeforeBarrier func() context.Context
}

// ExecuteCrossTenantDMLChunk executes at most one single-tenant chunk (or one
// empty-bucket fast-forward / purged-tenant skip commit) of task on shardID.
