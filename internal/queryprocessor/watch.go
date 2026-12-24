package queryprocessor

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/watermark"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/watchscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// WatchHeartbeatInterval is the keepalive period sent while a Watch waits
	// for a change.
	WatchHeartbeatInterval = 30 * time.Second
	maxWatchGapRetries     = 3
	// WatchBeforeRegisterStall is the testport clock stall point between
	// closing the Phase 1 snapshot and calling RegisterProvisional.
	WatchBeforeRegisterStall = testport.WatchBeforeRegister
)

// WaitWatchChannels waits for the first ready signal among wake, hb, or ctx.
func WaitWatchChannels(ctx context.Context, wake <-chan WatchWakeEvent, hb <-chan time.Time) WatchWaitResult {
	select {
	case ev := <-wake:
		return WatchWaitWake{Event: ev}
	case <-hb:
		return WatchWaitHeartbeat{}
	case <-ctx.Done():
		return WatchWaitDone{Err: ctx.Err()}
	}
}

// ReserveWatchSlot reserves one node-wide Watch admission slot against p's
// WatchRegistry.
func ReserveWatchSlot(p *Processor) (func(), error) {
	wreg, ok := p.router.Watches()
	if !ok {
		return nil, dberr.Internal(errors.New("watch registry is not configured"))
	}
	return wreg.ReserveSlot()
}

// RunWatch executes the two-phase Watch protocol: Phase 1 snapshot evaluation
// (holding slotgate.KindQuery and storage Views only until the scan ends),
// atomic W_reg >= W_base registration with (W_base, W_reg] CommitHistory /
// RefCommitHistory gap checks, and Phase 2 change wait with 30s heartbeats and
// synchronous pre-send auth/fence/surviving-object rechecks.
func RunWatch(ctx context.Context, p *Processor, params ParamMap, req WatchRequest) error {
	if err := req.Cap.CheckTenant(req.Tenant); err != nil {
		return err
	}
	if req.Send == nil {
		return dberr.Internal(errors.New("watch send callback is missing"))
	}
	parsed, err := parseWatchQuery(req.SQL, req.Tenant, params, req.PageSize, req.PageToken)
	if err != nil {
		return err
	}
	page, err := buildPageRequest(parsed, params, req.Tenant, req.PageSize, req.PageToken)
	if err != nil {
		return err
	}
	wreg, ok := p.router.Watches()
	if !ok {
		return dberr.Internal(errors.New("watch registry is not configured"))
	}
	sp, targetID, err := resolveWatchTargetShard(p, req.Tenant)
	if err != nil {
		return err
	}
	var tenantSpec opt.Val[WatchTenantSpec]
	if tid, hasTenant := req.Tenant.Get(); hasTenant {
		typeName, terr := sp.tenantTypeName(req.Tenant.TypeID())
		if terr != nil {
			return terr
		}
		tenantSpec = opt.Some(WatchTenantSpec{
			Key:        req.Tenant,
			TypeName:   typeName,
			FenceKey:   keyspace.ForTenant(req.Tenant.TypeID(), tid),
			FenceToken: req.Fence,
		})
	}
	shape := syntax.StatementShapeOf(parsed)
	fpText := shape.Fingerprint.String()
	stmtText := shape.Statement.String()
	stmtTrunc := shape.Truncated
	tag := requestTag(ctx)
	startedAt := sp.now()
	hasAfter := req.AfterWatermark != ""
	var wAfter watermark.Pos
	afterChecked := false

	for attempt := 0; attempt <= maxWatchGapRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		p1, err := runWatchPhase1(ctx, sp, targetID, params, req, parsed, page, wAfter, afterChecked)
		if err != nil {
			return err
		}
		if p1.hasAfter {
			wAfter = p1.wAfter
			afterChecked = true
		}
		if p1.stage1CatalogChanged {
			return emitWatchChanged(ctx, sp, wreg, targetID, req, p1.surviving, WatchOutcomeCatalogChanged{}, p1.wNow)
		}
		retry, err := runWatchAttempt(ctx, sp, wreg, targetID, req, p1, tenantSpec, tag, startedAt, fpText, stmtText, stmtTrunc, hasAfter, wAfter, attempt)
		if retry {
			continue
		}
		return err
	}
	return dberr.Internal(errors.New("watch registration retry loop exhausted unexpectedly"))
}

func runWatchAttempt(
	ctx context.Context,
	sp *Processor,
	wreg WatchRegistry,
	targetID ids.ShardID,
	req WatchRequest,
	p1 watchPhase1Result,
	tenantSpec opt.Val[WatchTenantSpec],
	tag opt.Val[ids.Tag],
	startedAt time.Time,
	fpText, stmtText string,
	stmtTrunc bool,
	hasAfter bool,
	wAfter watermark.Pos,
	attempt int,
) (retry bool, err error) {
	if testport.Enabled {
		testport.Stall(testport.Clock, WatchBeforeRegisterStall)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	wBase := p1.wNow
	if hasAfter {
		wBase = WatchPos{
			LSN:            wAfter.LSN,
			RefLSN:         wAfter.RefLSN,
			CatalogVersion: wAfter.CatalogVersion,
			ShardMapEpoch:  wAfter.ShardMapEpoch,
		}
	}
	regBase := p1.wNow
	if hasAfter && !regBase.RefLSN.IsSome() && wAfter.RefLSN.IsSome() {
		regBase.RefLSN = wAfter.RefLSN
	}
	wid, err := ids.NewWatchID(rand.Reader)
	if err != nil {
		return false, dberr.Internal(err)
	}
	handle, wReg, err := wreg.RegisterProvisional(ctx, WatchSpec{
		ID:                 wid,
		ShardID:            targetID,
		BasePos:            regBase,
		ReadsShared:        p1.record.ReadsShared,
		LocalReads:         p1.record.LocalReads,
		SharedReads:        p1.record.SharedReads,
		ReadRecordBytes:    p1.record.Bytes,
		Tenant:             tenantSpec,
		Principal:          req.Cap.Principal(),
		Tag:                tag,
		StartedAt:          startedAt,
		Fingerprint:        fpText,
		Statement:          stmtText,
		StatementTruncated: stmtTrunc,
		Evict:              req.Evict,
	})
	if err != nil {
		return false, err
	}
	defer handle.Close()

	if err := checkWatchEvictAndAuthAndFence(sp, req, p1.surviving); err != nil {
		return false, err
	}
	gapOutcome, shouldRetry := evaluateWatchGap(wreg, targetID, wBase, wReg, p1.record, hasAfter, attempt)
	if shouldRetry {
		return true, nil
	}
	if gapOutcome != nil {
		handle.Close()
		return false, emitWatchChanged(ctx, sp, wreg, targetID, req, p1.surviving, gapOutcome, wReg)
	}
	if ev, woken := handle.TryWake(); woken {
		handle.Close()
		return false, finishWatchWake(ctx, sp, wreg, targetID, req, p1.surviving, ev)
	}

	unreg := func() {}
	if req.OnRegistered != nil {
		unreg, err = req.OnRegistered(p1.surviving)
		if err != nil {
			return false, err
		}
	}
	defer unreg()

	if !handle.Promote() {
		ev, woken := handle.TryWake()
		handle.Close()
		if woken {
			return false, finishWatchWake(ctx, sp, wreg, targetID, req, p1.surviving, ev)
		}
		if evErr := watchEvictErr(req); evErr != nil {
			return false, evErr
		}
		return false, dberr.New(reasons.LeaderUnavailable, "the watch stopped before it became active")
	}
	if err := checkWatchEvictAndAuthAndFence(sp, req, p1.surviving); err != nil {
		return false, err
	}
	wm, err := encodeWatchPos(sp.router, req.Tenant, wReg)
	if err != nil {
		return false, err
	}
	if err := req.Send(WatchFrame{State: WatchStateWatching, Watermark: wm}); err != nil {
		return false, err
	}
	return false, waitWatchPhase2(ctx, sp, wreg, targetID, req, p1.surviving, handle)
}

func resolveWatchTargetShard(p *Processor, tn tenant.Key) (*Processor, ids.ShardID, error) {
	if !p.sharedRefs.IsMultiShard() {
		return p, shardmap.GlobalID, nil
	}
	var (
		sh  Shard
		err error
	)
	if id, ok := tn.Get(); ok {
		sh, err = p.router.ShardForTenant(tn.TypeID(), id)
		if err != nil {
			return nil, "", err
		}
	} else {
		sh = p.router.Global()
	}
	sp, ok := sh.Processor()
	if !ok {
		return nil, "", dberr.New(reasons.LeaderUnavailable, "the shard leader is starting")
	}
	return sp, sh.ID(), nil
}

type watchPhase1Result struct {
	wNow                 WatchPos
	wAfter               watermark.Pos
	hasAfter             bool
	stage1CatalogChanged bool
	record               watchscan.Record
	surviving            WatchSurvivingTargets
}

type watchDiscardRows struct{}

func (watchDiscardRows) Columns([]exec.Column) error { return nil }
func (watchDiscardRows) Row([]types.Value) error     { return nil }

func runWatchPhase1(
	ctx context.Context,
	sp *Processor,
	targetID ids.ShardID,
	params ParamMap,
	req WatchRequest,
	parsed *syntax.Parsed,
	page exec.PageRequest,
	knownAfter watermark.Pos,
	afterChecked bool,
) (watchPhase1Result, error) {
	release, err := beginQuerySlot(sp.slots, slotgate.Counted)
	if err != nil {
		return watchPhase1Result{}, err
	}
	defer release()
	if err := sp.catchUpCatalog(ctx, targetID); err != nil {
		return watchPhase1Result{}, err
	}
	hasAfter := req.AfterWatermark != ""
	wAfter := knownAfter
	checked := afterChecked
	var minLSN logentry.LSN
	if hasAfter && checked {
		if wAfter.ShardMapEpoch == sp.router.ShardMapEpoch() {
			minLSN = wAfter.LSN
		}
		if refLSN, hasRef := wAfter.RefLSN.Get(); hasRef && !sp.sharedRefs.IsTenantShard() {
			minLSN = max(minLSN, refLSN)
		}
	}
	qAST, ok := parsed.Statement.(*syntax.Query)
	if !ok {
		return watchPhase1Result{}, dberr.New(reasons.InvalidRequest, "Watch only accepts SELECT statements")
	}
	for {
		s, err := sp.sharedRefs.TenantSnapshot(ctx, req.Tenant, minLSN)
		if err != nil {
			return watchPhase1Result{}, err
		}
		var shared *snapshots.Handle
		if sp.sharedRefs.IsTenantShard() {
			s, shared, err = sp.sharedRefs.Align(ctx, req.Tenant, s, minLSN, func(sn *snapshots.Handle) (bool, error) {
				if hasAfter && checked && wAfter.RefLSN.IsSome() {
					return true, nil
				}
				return sharedrefs.StmtReferences(parsed.Statement, sn)
			})
			if err != nil {
				return watchPhase1Result{}, err
			}
		}
		sLSN, sCatVer, sharedLSN := s.LSN(), s.CatalogVersion(), sharedHandleLSN(shared)
		acctReq := newRequest(ctx, req.Tenant)
		q := multiview.NewSingleView(s, shared, acctReq)
		sp.snapshots.Watch(s.Entry(), snapshots.HolderQuery, q.Expire)
		if shared != nil {
			shared.Registry().Watch(shared.Entry(), snapshots.HolderQuery, q.Expire)
		}
		cp, bindErr := sp.plans.LookupPlan(q, parsed, bind.Request{
			Scope:     bind.ScopeOf(q.Tenant()),
			Query:     true,
			ReadOnly:  true,
			Paginated: page.Size > 0,
		}, nil)

		res, reopen, runErr := finishWatchPhase1On(ctx, sp, targetID, params, req, parsed, qAST, q, cp, bindErr, page, s, sharedLSN, sLSN, sCatVer, hasAfter, &wAfter, &checked, &minLSN)
		if cerr := q.Close(); cerr != nil {
			return watchPhase1Result{}, errors.Join(runErr, cerr)
		}
		if runErr != nil {
			return watchPhase1Result{}, runErr
		}
		if reopen {
			continue
		}
		return res, nil
	}
}

func finishWatchPhase1On(
	ctx context.Context,
	sp *Processor,
	targetID ids.ShardID,
	params ParamMap,
	req WatchRequest,
	parsed *syntax.Parsed,
	qAST *syntax.Query,
	q *multiview.SingleView,
	cp plancache.Cached,
	bindErr error,
	page exec.PageRequest,
	s *snapshots.Handle,
	sharedLSN opt.Val[logentry.LSN],
	sLSN, sCatVer logentry.LSN,
	hasAfter bool,
	wAfter *watermark.Pos,
	checked *bool,
	minLSN *logentry.LSN,
) (watchPhase1Result, bool, error) {
	checkAfter := func() (bool, error) {
		wb, pos, werr := enforceWatermark(ctx, sp, targetID, sp.journal, req.Tenant, req.AfterWatermark, "after_watermark")
		if werr != nil {
			return false, werr
		}
		*wAfter = pos
		*checked = true
		*minLSN = wb.minLSN
		refLSN, hasRef := wb.refLSN.Get()
		if sLSN < wb.minLSN || sCatVer < wb.minCatVer || (hasRef && sp.sharedRefs.IsTenantShard() && (!sharedLSN.IsSome() || mustGet(sharedLSN) < refLSN)) {
			return true, nil
		}
		return false, nil
	}
	if err := sp.auth.query(q.AuthSnapshot, req.Cap, q.Tenant(), parsed.Statement.Kind(), cp.Bound); err != nil {
		return watchPhase1Result{}, false, err
	}
	if hasAfter && !*checked && bindErr != nil {
		reopen, werr := checkAfter()
		if werr != nil {
			if ferr := sp.admitRead(s.Get, req.Tenant, req.Fence); ferr != nil {
				return watchPhase1Result{}, false, ferr
			}
			return watchPhase1Result{}, false, werr
		}
		if reopen {
			return watchPhase1Result{}, true, nil
		}
	}
	wNow := WatchPos{
		LSN:            sLSN,
		RefLSN:         sharedLSN,
		CatalogVersion: ids.CatalogVersion(sCatVer),
		ShardMapEpoch:  sp.router.ShardMapEpoch(),
	}
	if hasAfter && *checked && sCatVer > logentry.LSN(wAfter.CatalogVersion) && isWatchObjectNotFound(bindErr) {
		survivingReqs, serr := watchscan.SurvivingSelectPrivileges(qAST, q.Catalog(), req.Tenant)
		if serr != nil {
			return watchPhase1Result{}, false, serr
		}
		if err := authorizeWatchPrivileges(sp, q.AuthSnapshot, req.Cap, req.Tenant, survivingReqs); err != nil {
			return watchPhase1Result{}, false, err
		}
		if err := sp.admitRead(s.Get, req.Tenant, req.Fence); err != nil {
			return watchPhase1Result{}, false, err
		}
		if err := bind.CheckRawWatchability(qAST); err != nil {
			return watchPhase1Result{}, false, err
		}
		if _, rerr := requireDatabaseID(sp.router); rerr != nil {
			return watchPhase1Result{}, false, rerr
		}
		surviving, rerr := resolveWatchTargets(q.Catalog(), survivingReqs)
		if rerr != nil {
			return watchPhase1Result{}, false, rerr
		}
		return watchPhase1Result{
			wNow:                 wNow,
			wAfter:               *wAfter,
			hasAfter:             hasAfter,
			stage1CatalogChanged: true,
			surviving:            surviving,
		}, false, nil
	}
	if err := sp.admitRead(s.Get, req.Tenant, req.Fence); err != nil {
		return watchPhase1Result{}, false, err
	}
	if hasAfter && !*checked {
		reopen, werr := checkAfter()
		if reopen || werr != nil {
			return watchPhase1Result{}, reopen, werr
		}
	}
	if _, rerr := requireDatabaseID(sp.router); rerr != nil {
		return watchPhase1Result{}, false, rerr
	}
	if bindErr != nil {
		if isWatchUnimplemented(bindErr) {
			if werr := bind.CheckRawWatchability(qAST); werr != nil {
				return watchPhase1Result{}, false, werr
			}
		}
		return watchPhase1Result{}, false, bindErr
	}
	if err := cp.Bound.Watchability.Err(); err != nil {
		return watchPhase1Result{}, false, err
	}
	values, err := boundParamValues(params)(cp.Bound.Params, cp.Bound.Optionals)
	if err != nil {
		return watchPhase1Result{}, false, err
	}
	st, err := sp.statement(q.Account())
	if err != nil {
		return watchPhase1Result{}, false, err
	}
	rec := watchscan.NewRecorder(q.Catalog(), sp.sharedRefs.IsTenantShard())
	if err := rec.RecordCatalogRefs(cp.Bound.CatalogRefs); err != nil {
		return watchPhase1Result{}, false, err
	}
	runTx := exec.RecordedReadOnly(q, rec)
	if cp.Crossed {
		runTx = exec.RecordedReadOnly(crossedRead{SingleView: q, tn: cp.Filler}, rec)
	}
	if _, err := exec.StreamPage(runTx, st, cp.Bound.Plan, values, sp.lead, page, watchDiscardRows{}); err != nil {
		return watchPhase1Result{}, false, err
	}
	surviving, err := resolveWatchTargets(q.Catalog(), cp.Bound.Privileges)
	if err != nil {
		return watchPhase1Result{}, false, err
	}
	return watchPhase1Result{
		wNow:      wNow,
		wAfter:    *wAfter,
		hasAfter:  hasAfter,
		record:    rec.Record(),
		surviving: surviving,
	}, false, nil
}

func mustGet[T any](v opt.Val[T]) T {
	x, _ := v.Get()
	return x
}

func isWatchObjectNotFound(err error) bool {
	de, ok := errors.AsType[*dberr.Error](err)
	return ok && de.Reason() == reasons.ObjectNotFound
}

func isWatchUnimplemented(err error) bool {
	de, ok := errors.AsType[*dberr.Error](err)
	return ok && de.Reason() == reasons.Unimplemented
}

func splitWatchRanges(ranges []commitrequest.Range) (catReads, dataReads []commitrequest.Range) {
	for _, r := range ranges {
		if overlapsWatchKind(r.Lower, r.Upper, keys.Descriptor) || overlapsWatchKind(r.Lower, r.Upper, keys.Name) {
			catReads = append(catReads, r)
		} else {
			dataReads = append(dataReads, r)
		}
	}
	return catReads, dataReads
}

func overlapsWatchKind(lower, upper []byte, k keys.Kind) bool {
	return bytes.Compare(lower, k.End()) < 0 && (upper == nil || bytes.Compare(k.Tag(), upper) < 0)
}

func evaluateWatchGap(
	wreg WatchRegistry,
	targetID ids.ShardID,
	wBase, wReg WatchPos,
	record watchscan.Record,
	hasAfter bool,
	attempt int,
) (outcome WatchOutcome, retry bool) {
	if wReg.ShardMapEpoch != wBase.ShardMapEpoch {
		return WatchOutcomeCatalogChanged{}, false
	}
	if record.ReadsShared && !wBase.RefLSN.IsSome() {
		return WatchOutcomeHistoryOverflow{}, false
	}
	localCat, localData := splitWatchRanges(record.LocalReads)
	localCatRes := wreg.CheckLocalHistory(targetID, wBase.LSN, localCat)
	localDataRes := wreg.CheckLocalHistory(targetID, wBase.LSN, localData)
	refCatRes := WatchHistoryClean
	refDataRes := WatchHistoryClean
	if record.ReadsShared {
		baseRef, _ := wBase.RefLSN.Get()
		refCat, refData := splitWatchRanges(record.SharedReads)
		refCatRes = wreg.CheckRefHistory(baseRef, refCat)
		refDataRes = wreg.CheckRefHistory(baseRef, refData)
	}
	if localCatRes == WatchHistoryTrimmed || localDataRes == WatchHistoryTrimmed ||
		refCatRes == WatchHistoryTrimmed || refDataRes == WatchHistoryTrimmed {
		if !hasAfter && attempt < maxWatchGapRetries {
			return nil, true
		}
		return WatchOutcomeHistoryOverflow{}, false
	}
	if localCatRes == WatchHistoryChanged || refCatRes == WatchHistoryChanged {
		return WatchOutcomeCatalogChanged{}, false
	}
	if localDataRes == WatchHistoryChanged || refDataRes == WatchHistoryChanged {
		return WatchOutcomeChanged{}, false
	}
	return nil, false
}

func waitWatchPhase2(
	ctx context.Context,
	sp *Processor,
	wreg WatchRegistry,
	targetID ids.ShardID,
	req WatchRequest,
	surviving WatchSurvivingTargets,
	handle WatchHandle,
) error {
	hb := clock.NewElapsedTimer(WatchHeartbeatInterval)
	defer func() { hb.Stop() }()
	for {
		switch res := handle.Wait(ctx, hb.C()).(type) {
		case WatchWaitWake:
			return finishWatchWake(ctx, sp, wreg, targetID, req, surviving, res.Event)
		case WatchWaitHeartbeat:
			if ev, woken := handle.TryWake(); woken {
				return finishWatchWake(ctx, sp, wreg, targetID, req, surviving, ev)
			}
			if err := checkWatchEvictAndAuthAndFence(sp, req, surviving); err != nil {
				return err
			}
			if err := req.Send(WatchFrame{State: WatchStateHeartbeat}); err != nil {
				return err
			}
			hb.Stop()
			hb = clock.NewElapsedTimer(WatchHeartbeatInterval)
		case WatchWaitDone:
			return res.Err
		}
	}
}

func finishWatchWake(
	ctx context.Context,
	sp *Processor,
	wreg WatchRegistry,
	targetID ids.ShardID,
	req WatchRequest,
	surviving WatchSurvivingTargets,
	ev WatchWakeEvent,
) error {
	switch o := ev.Outcome.(type) {
	case WatchOutcomeClosed:
		if evErr := watchEvictErr(req); evErr != nil {
			return evErr
		}
		return dberr.New(reasons.LeaderUnavailable, "the node stopped")
	case WatchOutcomeKilled:
		if evErr := watchEvictErr(req); evErr != nil {
			return evErr
		}
		return dberr.New(reasons.QueryKilled, "the watch was stopped by KILL WATCH")
	case WatchOutcomeFenced:
		if evErr := watchEvictErr(req); evErr != nil {
			return evErr
		}
		return watchFenceError(sp, o)
	case WatchOutcomeChanged, WatchOutcomeCatalogChanged, WatchOutcomeHistoryOverflow, WatchOutcomeSnapshotRestored:
		return emitWatchChanged(ctx, sp, wreg, targetID, req, surviving, o, ev.Pos)
	}
	return dberr.Internal(errors.New("watch wake event carried an unknown outcome"))
}

func emitWatchChanged(
	ctx context.Context,
	sp *Processor,
	wreg WatchRegistry,
	targetID ids.ShardID,
	req WatchRequest,
	surviving WatchSurvivingTargets,
	outcome WatchOutcome,
	pos WatchPos,
) error {
	if err := checkWatchEvictAndAuthAndFence(sp, req, surviving); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	wm, err := encodeWatchPos(sp.router, req.Tenant, pos)
	if err != nil {
		return err
	}
	wreg.RecordEvent(targetID, outcome)
	return req.Send(WatchFrame{State: WatchStateChanged, Watermark: wm})
}

func encodeWatchPos(r ShardRouter, tn tenant.Key, pos WatchPos) (string, error) {
	return encodeWatermark(r, tn, watermark.Pos{
		LSN:            pos.LSN,
		RefLSN:         pos.RefLSN,
		CatalogVersion: pos.CatalogVersion,
		ShardMapEpoch:  pos.ShardMapEpoch,
	})
}
