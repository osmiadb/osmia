package queryprocessor

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

const (
	// MaxDataShardUnfinishedJobs is the maximum number of active_dml_job (0x2a)
	// records permitted on one Data Shard at one time.
	MaxDataShardUnfinishedJobs = 1000
	// DMLChunkMaxRows is the maximum number of rows scanned in one DML job chunk.
	DMLChunkMaxRows = 4096
	// DMLChunkTargetReadBytes bounds row bytes scanned in one DML job chunk once
	// at least one row has been visited.
	DMLChunkTargetReadBytes = 4 << 20
	// DMLChunkTargetWriteBytes bounds estimated key/value bytes written in one
	// DML job chunk once at least one row has been visited. Kept well below
	// account.MemoryMax so wide rows split before hitting statement_memory.
	DMLChunkTargetWriteBytes = 32 << 20
)

func keyspaceTenantOf(tn tenant.Key) keyspace.Tenant {
	id, ok := tn.Get()
	if !ok {
		return keyspace.NoTenant()
	}
	return keyspace.ForTenant(tn.TypeID(), id)
}

// startDMLJob registers one single-partition START JOB { UPDATE | DELETE |
// INSERT ... SELECT } on the owning Data Shard (Tenant Shard for a
// single-tenant job, Global Shard for a non-tenant job).
func startDMLJob(p *Processor, ctx context.Context, req StartJobRequest, params ParamMap, parsed *syntax.Parsed) (StartJobResult, TxMeta, error) {
	_, hasTenant := req.Tenant.Get()
	if !hasTenant && req.Fence.Has() {
		return StartJobResult{}, TxMeta{}, dberr.New(reasons.InvalidRequest, "a StartJob request without a tenant cannot carry a fence_token")
	}
	j, ok := parsed.Statement.(*syntax.StartJob)
	if !ok || !bind.CheckDMLJobSyntaxStmt(j) {
		return StartJobResult{}, TxMeta{}, dberr.Internal(fmt.Errorf("startDMLJob received unexpected statement %T", parsed.Statement))
	}
	var keyState *keyOfBatch
	if req.Key != nil {
		k, err := idempotency.RecordKey(req.Tenant, req.Key.Key)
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
		res, meta, err := startDMLJobOnce(p, ctx, req, params, parsed, j, keyState, seen)
		if cf, isConflict := errors.AsType[conflictError](err); isConflict && ctx.Err() == nil {
			seen = max(seen, cf.last)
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

func startDMLJobOnce(
	p *Processor,
	ctx context.Context,
	req StartJobRequest,
	params ParamMap,
	parsed *syntax.Parsed,
	j *syntax.StartJob,
	keyState *keyOfBatch,
	seen logentry.LSN,
) (res StartJobResult, meta TxMeta, retErr error) {
	acctReq := newRequest(ctx, req.Tenant)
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

	s, err := p.sharedRefs.TenantSnapshot(ctx, req.Tenant, seen)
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

	// Order per specification: auth (Scope ∩ Role), then fence, then idempotency
	// replay, then bind error / parameter / limit / slot checks.
	scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
		return tx.Scan(nil, lower, upper, fn)
	}
	cp, bindErr := p.plans.LookupPlanWithScan(tx, scan, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil)
	loadAuth := func() (catalog.AuthSnapshot, error) {
		return p.auth.liveSnapshot(ctx)
	}
	if !p.sharedRefs.IsMultiShard() {
		loadAuth = func() (catalog.AuthSnapshot, error) {
			return s.Catalog().Auth(s.Scan)
		}
	}
	if err := p.auth.job(loadAuth, req.Cap, tx.Tenant(), parsed.Statement.Kind(), cp.Bound); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if err := p.admitRead(s.Get, req.Tenant, req.Fence); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if keyState != nil {
		br := batchRun{req: acctReq, key: keyState, auth: jobBatchAuth{cap: req.Cap}}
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
			return StartJobResult{Replayed: true}, TxMeta{}, nil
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
	boundTargetID, _, refTableIDs, err := dmlJobTableIDs(cp.Bound.Plan)
	if err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}
	if boundTargetID != targetTbl.Def.ID {
		return StartJobResult{}, TxMeta{}, dberr.Internal(fmt.Errorf("DML target table ID mismatch: %d != %d", boundTargetID, targetTbl.Def.ID))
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
	if err := diskfull.AdmitStep(full, false, &dfSummary, cp.Bound.DiskFullClass, parsed.Statement); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}

	if len(targetTbl.Def.OnDeleteEmits) > 0 {
		err := dberr.New(reasons.Unimplemented, "this server does not run DML jobs on tables with ON DELETE EMIT INTO hooks")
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
	// Record point reads on every slot table descriptor in sorted ID order so
	// a racing Meta-owned DMLReservation or DROP conflicts cleanly at commit.
	for _, tid := range slotTables {
		tblIdent := slotIdents[tid]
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
		// DDL slots (PendingDDL) are separate from DML slots and are not checked here.
		if res, hasRes := liveTbl.DMLReservation.Get(); hasRes {
			jid := dberr.IdentOf(res.JobID)
			err := dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table %s is held by active DML job %s; wait for the job to finish or kill it before starting another", tblIdent, jid),
				dberr.FieldIdent(reasons.MetadataJobId, jid))
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
	}

	ktn := keyspaceTenantOf(req.Tenant)
	if err := checkDataShardDMLSlots(tx, ktn, slotTables, slotIdents); err != nil {
		recordOutcome(err, nil)
		return StartJobResult{}, TxMeta{}, err
	}

	if req.DryRun {
		if err := closeTx(); err != nil {
			return StartJobResult{}, TxMeta{}, err
		}
		recordOutcome(nil, nil)
		return StartJobResult{}, TxMeta{}, nil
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

	var (
		reg        *joblease.Registration
		leaseEpoch = ids.LeaseEpoch(1)
		commitCtx  = ctx
	)
	if p.leases != nil {
		reg, err = p.leases.BeginRegistration(ctx, jobID, slotTables)
		if err != nil {
			err = mapLeaseErr(err)
			recordOutcome(err, nil)
			return StartJobResult{}, TxMeta{}, err
		}
		leaseEpoch = 0
		for _, tid := range slotTables {
			if ep, ok := reg.Epoch(tid); ok {
				leaseEpoch = max(leaseEpoch, ep)
			}
		}
		if leaseEpoch == 0 {
			return StartJobResult{}, TxMeta{}, dberr.Internal(errors.New("table job lease registration returned zero epoch"))
		}
		commitCtx = reg.Context()
	} else if p.sharedRefs.IsMultiShard() {
		return StartJobResult{}, TxMeta{}, dberr.Internal(errors.New("data shard is missing table job lease tracker"))
	}
	resolved := false
	defer func() {
		if reg != nil && !resolved {
			resolved = true
			_ = reg.Resolve(context.WithoutCancel(ctx), joblease.OutcomeAborted{})
		}
	}()

	tenantType, err := resolveTenantTypeIdent(p, req.Tenant)
	if err != nil {
		return StartJobResult{}, TxMeta{}, err
	}
	var scope jobfmt.DMLScope
	if id, hasTenant := req.Tenant.Get(); hasTenant {
		var regScope jobfmt.DMLRegistrationScope = jobfmt.DMLRegistrationUnbound{}
		if req.Fence.Has() {
			regScope = jobfmt.DMLRegistrationBoundTenant{FenceTokenSHA256: req.Fence.Sum()}
		}
		_, credBound := req.Cap.Principal().Scope().Tenant()
		typeName := opt.None[string]()
		if tt, hasTT := tenantType.Get(); hasTT {
			typeName = opt.Some(tt.String())
		}
		scope = jobfmt.DMLSingleTenant{
			Tenant:                jobfmt.JobTenantRef{TypeID: req.Tenant.TypeID(), ID: id, TypeName: typeName},
			Registration:          regScope,
			LeaseEpoch:            leaseEpoch,
			CredentialTenantBound: credBound,
		}
	} else {
		scope = jobfmt.DMLGlobal{LeaseEpoch: leaseEpoch}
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
			Scope:             scope,
			Statement:         dmlStmt,
			TargetNamespaceID: opt.Some(targetNamespaceID),
			TargetTableID:     targetTableID,
			FrozenNow:         ids.EpochMicros(math.MaxInt64),
		},
	}
	activeKey, err := keyspace.ActiveDmlJobKey(ktn, jobID)
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	payloadKey, err := keyspace.JobPayloadKey(ktn, jobID)
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	stmtKey, err := keyspace.JobStatementKey(ktn, jobID)
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	placeholder, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		return StartJobResult{}, TxMeta{}, dberr.Internal(err)
	}
	if err := tx.Put(activeKey, placeholder); err != nil {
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

	privs, nonLifecycle, err := resolvePrivilegeEntries(tx.Catalog(), req.Tenant, false, cp.Bound, parsed.Statement.Kind())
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
	if entry, ok := buildAuditEntry(parsed, req.Tenant, tenantType); ok {
		entry.JobID = opt.Some(jobID)
		audits = append(audits, entry)
	}
	ca := &commitAuth{
		principal:    req.Cap.Principal(),
		tenant:       req.Tenant,
		isCatalog:    false,
		privileges:   privs,
		nonLifecycle: nonLifecycle,
		audits:       audits,
	}
	txAcct := tx.Account()
	txOpen = false
	sendFn := stampJobSend(p.adj.Commit, activeKey, func(at ids.EpochMicros) (jobfmt.JobRecord, error) {
		r := rec
		r.StartedAt = at
		sp := r.Spec.(jobfmt.DMLJobSpec)
		sp.FrozenNow = at
		r.Spec = sp
		return r, nil
	})
	if _, hasTenant := req.Tenant.Get(); hasTenant {
		fence := req.Fence
		base := sendFn
		sendFn = func(c context.Context, creq commitrequest.Request) (commitrequest.Answer, error) {
			creq.FencePrecondition = &commitrequest.FencePrecondition{Token: fence}
			return base(c, creq)
		}
	}
	var entryLSN opt.Val[logentry.LSN]
	trackedSend := func(c context.Context, creq commitrequest.Request) (commitrequest.Answer, error) {
		ans, serr := sendFn(c, creq)
		if ans.Kind == commitrequest.Unknown && ans.LSN > 0 {
			entryLSN = opt.Some(ans.LSN)
		}
		return ans, serr
	}
	_, err = p.commitCatalog(commitCtx, tx, trackedSend, commitrequest.DiskFullRejectClient, ca, jobStateChangedEvent{id: jobID, kind: jobfmt.JobKindDML, state: jobfmt.JobStateRunning})
	if reg != nil {
		resolved = true
		outcome := joblease.OutcomeCommitted{}
		var ro joblease.ResolveOutcome = outcome
		if err != nil {
			if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.CommitResultUnknown {
				ro = joblease.OutcomeUnknownIndeterminate{EntryLSN: entryLSN}
			} else {
				ro = joblease.OutcomeAborted{}
			}
		}
		if rerr := reg.Resolve(context.WithoutCancel(ctx), ro); rerr != nil {
			if err == nil && p.logger != nil {
				p.logger.Debug(ctx, "table job lease resolution failed after DML job commit",
					slog.Any("job_id", dberr.IdentOf(jobID)),
					slog.Any("error", leaseSyncErrMsg(rerr)))
			}
		}
	}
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
	return StartJobResult{JobID: jobID.String()}, TxMeta{}, nil
}

func lookupTableNamespaceID(tx *txn.Tx, tbl bind.Table) (ids.ObjectID, error) {
	nsTarget, foundNS, err := tx.Catalog().Name(catalog.NoNamespace, tbl.Schema)
	if err != nil {
		return 0, err
	}
	if !foundNS || nsTarget.Kind != catalog.KindNamespace {
		return 0, dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the schema of the table %s does not exist", tbl.NameIdent),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectSchema))
	}
	return nsTarget.ID, nil
}

func dmlSpecSourceID(spec jobfmt.DMLJobSpec) opt.Val[ids.ObjectID] {
	if ins, ok := spec.Statement.(jobfmt.DMLInsertSelect); ok {
		return opt.Some(ins.Source)
	}
	return opt.None[ids.ObjectID]()
}

func dmlJobPrivilege(stmt jobfmt.DMLStatement) (authz.Privilege, error) {
	switch stmt.(type) {
	case jobfmt.DMLUpdate:
		return authz.PrivUpdate, nil
	case jobfmt.DMLDelete:
		return authz.PrivDelete, nil
	case jobfmt.DMLInsertSelect:
		return authz.PrivInsert, nil
	default:
		return 0, dberr.Internal(fmt.Errorf("unexpected DML statement %T", stmt))
	}
}

func insertSourceTable(srcNode plan.Node) (bind.Table, error) {
	proj, ok := srcNode.(*plan.Project)
	if !ok {
		return bind.Table{}, dberr.Internal(fmt.Errorf("unexpected INSERT ... SELECT query root %T", srcNode))
	}
	switch in := proj.Input.(type) {
	case *plan.Scan:
		return in.Table, nil
	case *plan.Filter:
		if sc, ok := in.Input.(*plan.Scan); ok {
			return sc.Table, nil
		}
		return bind.Table{}, dberr.Internal(fmt.Errorf("unexpected INSERT ... SELECT filter input %T", in.Input))
	case *plan.Join:
		if len(in.Items) > 0 {
			if sc, ok := in.Items[0].Input.(*plan.Scan); ok {
				return sc.Table, nil
			}
		}
		return bind.Table{}, dberr.Internal(fmt.Errorf("unexpected INSERT ... SELECT join input %T", in))
	default:
		return bind.Table{}, dberr.Internal(fmt.Errorf("unexpected INSERT ... SELECT source input %T", proj.Input))
	}
}

func dmlJobTargetOf(pl plan.Plan) (bind.Table, opt.Val[bind.Table], jobfmt.DMLStatement, error) {
	switch s := pl.(type) {
	case *plan.Update:
		return s.Scan.Table, opt.None[bind.Table](), jobfmt.DMLUpdate{}, nil
	case *plan.Delete:
		return s.Scan.Table, opt.None[bind.Table](), jobfmt.DMLDelete{}, nil
	case *plan.Insert:
		src, err := insertSourceTable(s.Source)
		if err != nil {
			return bind.Table{}, opt.None[bind.Table](), nil, err
		}
		if src.Def == nil || src.Def.ID == 0 {
			return bind.Table{}, opt.None[bind.Table](), nil, dberr.Internal(errors.New("bound DML INSERT ... SELECT source table has no object ID"))
		}
		return s.Table, opt.Some(src), jobfmt.DMLInsertSelect{
			Source:            src.Def.ID,
			SourceNamespaceID: opt.None[ids.ObjectID](),
			HasConflictUpdate: s.OnConflict != nil && s.OnConflict.Update != nil,
		}, nil
	default:
		return bind.Table{}, opt.None[bind.Table](), nil, dberr.Internal(fmt.Errorf("unexpected bound DML job plan %T", pl))
	}
}

// dmlJobTableIDs returns the target table ID, the optional source table ID
// (present for INSERT ... SELECT and absent for UPDATE/DELETE), and the
// strictly ascending, deduplicated list of other table IDs referenced by pl's
// scans, subqueries, WITH CTEs, and LINK paths.
func dmlJobTableIDs(pl plan.Plan) (targetID ids.ObjectID, sourceID opt.Val[ids.ObjectID], refIDs []ids.ObjectID, err error) {
	target, srcOpt, _, err := dmlJobTargetOf(pl)
	if err != nil {
		return 0, opt.None[ids.ObjectID](), nil, err
	}
	if target.Def == nil || target.Def.ID == 0 {
		return 0, opt.None[ids.ObjectID](), nil, dberr.Internal(errors.New("bound DML job target table has no object ID"))
	}
	targetID = target.Def.ID
	var srcID ids.ObjectID
	hasSrc := false
	if src, ok := srcOpt.Get(); ok {
		sourceID = opt.Some(src.Def.ID)
		srcID, hasSrc = src.Def.ID, true
	}
	for _, sc := range plan.Scans(pl) {
		if sc.Table.Def == nil || sc.Table.Def.ID == 0 || sc.Table.Def.ID == targetID || (hasSrc && sc.Table.Def.ID == srcID) {
			continue
		}
		refIDs = append(refIDs, sc.Table.Def.ID)
	}
	for _, path := range plan.Paths(pl) {
		if path.Target.Def == nil || path.Target.Def.ID == 0 || path.Target.Def.ID == targetID || (hasSrc && path.Target.Def.ID == srcID) {
			continue
		}
		refIDs = append(refIDs, path.Target.Def.ID)
	}
	if len(refIDs) == 0 {
		return targetID, sourceID, nil, nil
	}
	slices.Sort(refIDs)
	return targetID, sourceID, slices.Compact(refIDs), nil
}

func releaseKilledDMLJobLease(ctx context.Context, owner *Processor, jobID ids.JobID, tableIDs []ids.ObjectID) error {
	if len(tableIDs) == 0 || owner.leases == nil {
		return nil
	}
	return mapLeaseErr(owner.leases.ReleaseJob(context.WithoutCancel(ctx), jobID, tableIDs, nil))
}

func encodeDMLJobParams(table bind.ParamTable, params ParamMap) ([]jobfmt.NamedParamValue, error) {
	var out []jobfmt.NamedParamValue
	for _, entry := range table {
		slot, ok := params[entry.Name]
		if !ok || slot.State == bind.ParamOmitted {
			continue
		}
		v := slot.Value
		if slot.State == bind.ParamNull {
			v = types.Null()
		}
		raw, err := codec.EncodeParamValue(v)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		out = append(out, jobfmt.NamedParamValue{Name: entry.Name, ValueBytes: raw})
	}
	slices.SortFunc(out, func(a, b jobfmt.NamedParamValue) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out, nil
}

func decodeDMLJobParams(stored []jobfmt.NamedParamValue) (ParamMap, error) {
	if len(stored) == 0 {
		return nil, nil
	}
	out := make(ParamMap, len(stored))
	for _, p := range stored {
		isNull, val, err := codec.DecodeParamValue(p.ValueBytes)
		if err != nil {
			return nil, err
		}
		if isNull {
			out[p.Name] = ParamSlot{State: bind.ParamNull}
		} else {
			out[p.Name] = ParamSlot{State: bind.ParamValue, Value: val}
		}
	}
	return out, nil
}

func checkDataShardDMLSlots(tx *txn.Tx, ktn keyspace.Tenant, slotTables []ids.ObjectID, idents map[ids.ObjectID]dberr.Ident) error {
	active := 0
	var minHolder ids.JobID
	var holderTable ids.ObjectID
	hasHolder := false
	err := tx.Scan(nil, keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(key, value []byte) error {
		active++
		recTn, jid, derr := keyspace.DecodeActiveDmlJobKey(key)
		if derr != nil {
			return derr
		}
		if recTn != ktn {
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
		recSlots, serr := dmlSpec.SlotTableIDs()
		if serr != nil {
			return dberr.Internal(serr)
		}
		for _, tableID := range slotTables {
			if slices.Contains(recSlots, tableID) {
				if !hasHolder || jid.Compare(minHolder) < 0 {
					minHolder, holderTable, hasHolder = jid, tableID, true
				}
				break
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if hasHolder {
		jid := dberr.IdentOf(minHolder)
		return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table %s is held by active DML job %s; wait for the job to finish or kill it before starting another", idents[holderTable], jid),
			dberr.FieldIdent(reasons.MetadataJobId, jid))
	}
	if active >= MaxDataShardUnfinishedJobs {
		return dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("shard has %d unfinished DML jobs, reaching the limit of %d; wait for active jobs to finish or kill one before starting another", active, MaxDataShardUnfinishedJobs),
			dberr.Field(reasons.MetadataLimit, "unfinished_jobs"))
	}
	return nil
}
