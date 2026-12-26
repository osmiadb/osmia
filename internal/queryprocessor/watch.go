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
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/watchscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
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
)

// WaitWatchChannels waits for the first ready signal among wake, hb, or ctx,
// converting a received wake event with convert.
func WaitWatchChannels[E any](ctx context.Context, wake <-chan E, hb <-chan time.Time, convert func(E) WatchWakeEvent) WatchWaitResult {
	select {
	case ev := <-wake:
		return WatchWaitWake{Event: convert(ev)}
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
	wid, err := ids.NewWatchID(rand.Reader)
	if err != nil {
		return dberr.Internal(err)
	}
	meta := watchPhase1Meta{
		wid:        wid,
		tenantSpec: tenantSpec,
		tag:        tag,
		startedAt:  startedAt,
		shape:      shape,
	}
	var knownAfter opt.Val[watermark.Pos]

	for attempt := 0; attempt <= maxWatchGapRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		p1, nextAfter, err := runWatchPhase1(ctx, sp, targetID, meta, params, req, parsed, page, knownAfter)
		if err != nil {
			return err
		}
		knownAfter = nextAfter
		switch res := p1.(type) {
		case watchPhase1CatalogChanged:
			return emitWatchChanged(ctx, sp, wreg, targetID, req, res.surviving, WatchOutcomeCatalogChanged{}, res.wNow)
		case watchPhase1Evaluated:
			retry, err := runWatchAttempt(ctx, sp, wreg, targetID, wid, req, res, tenantSpec, tag, startedAt, fpText, stmtText, stmtTrunc, knownAfter, attempt)
			if retry {
				continue
			}
			return err
		default:
			return dberr.Internal(errors.New("watch phase 1 returned unknown outcome"))
		}
	}
	return dberr.Internal(errors.New("watch registration retry loop exhausted unexpectedly"))
}

func runWatchAttempt(
	ctx context.Context,
	sp *Processor,
	wreg WatchRegistry,
	targetID ids.ShardID,
	wid ids.WatchID,
	req WatchRequest,
	p1 watchPhase1Evaluated,
	tenantSpec opt.Val[WatchTenantSpec],
	tag opt.Val[ids.Tag],
	startedAt time.Time,
	fpText, stmtText string,
	stmtTrunc bool,
	after opt.Val[watermark.Pos],
	attempt int,
) (retry bool, err error) {
	if p1.releaseHold != nil {
		defer func() {
			err = errors.Join(err, p1.releaseHold())
		}()
	}
	if testport.Enabled {
		testport.Stall(testport.Clock, testport.WatchBeforeRegister)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	wAfter, hasAfter := after.Get()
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

	if err := checkWatchEvictAndAuthAndFence(ctx, sp, req, p1.surviving, wReg); err != nil {
		return false, err
	}
	gapOutcome, shouldRetry := evaluateWatchGap(wreg, targetID, wBase, wReg, p1.record, hasAfter, attempt)
	if shouldRetry {
		return true, nil
	}
	if gapOutcome != nil {
		handle.Close()
		pos, perr := advanceGapWatchPos(sp, wReg, p1.record.ReadsShared)
		if perr != nil {
			return false, perr
		}
		return false, emitWatchChanged(ctx, sp, wreg, targetID, req, p1.surviving, gapOutcome, pos)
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
		res := handle.Wait(ctx, nil)
		handle.Close()
		switch r := res.(type) {
		case WatchWaitWake:
			return false, finishWatchWake(ctx, sp, wreg, targetID, req, p1.surviving, r.Event)
		case WatchWaitDone:
			if evErr := watchEvictErr(req); evErr != nil {
				return false, evErr
			}
			return false, r.Err
		case WatchWaitHeartbeat:
			return false, dberr.Internal(errors.New("watch received unexpected heartbeat with nil timer"))
		}
		return false, dberr.Internal(errors.New("watch wait returned an unknown result"))
	}
	if err := checkWatchEvictAndAuthAndFence(ctx, sp, req, p1.surviving, wReg); err != nil {
		return false, err
	}
	wm, err := encodeWatchPos(sp.router, req.Tenant, wReg)
	if err != nil {
		return false, err
	}
	if err := req.Send(WatchFrame{State: WatchStateWatching, Watermark: wm}); err != nil {
		return false, err
	}
	return false, waitWatchPhase2(ctx, sp, wreg, targetID, req, p1.surviving, wReg, handle)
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

// watchPhase1Outcome is the sealed outcome of one completed Phase 1 snapshot
// evaluation.
type watchPhase1Outcome interface {
	watchPhase1Step
	watchPhase1Outcome()
}

// watchPhase1Step is the sealed result of a single finishWatchPhase1On call,
// including watchPhase1Reopen which runWatchPhase1 handles internally.
type watchPhase1Step interface {
	watchPhase1Step()
}

type watchPhase1CatalogChanged struct {
	wNow      WatchPos
	surviving WatchSurvivingTargets
}

func (watchPhase1CatalogChanged) watchPhase1Step()    {}
func (watchPhase1CatalogChanged) watchPhase1Outcome() {}

type watchPhase1Evaluated struct {
	wNow        WatchPos
	record      watchscan.Record
	surviving   WatchSurvivingTargets
	releaseHold func() error
}

func (watchPhase1Evaluated) watchPhase1Step()    {}
func (watchPhase1Evaluated) watchPhase1Outcome() {}

type watchPhase1Reopen struct {
	minLSN logentry.LSN
}

func (watchPhase1Reopen) watchPhase1Step() {}

type watchPhase1Ctx struct {
	sp       *Processor
	targetID ids.ShardID
	req      WatchRequest
	parsed   *syntax.Parsed
	qAST     *syntax.Query
	page     exec.PageRequest
	seatStmt *seats.Statement
}

type watchPhase1Meta struct {
	wid        ids.WatchID
	tenantSpec opt.Val[WatchTenantSpec]
	tag        opt.Val[ids.Tag]
	startedAt  time.Time
	shape      syntax.Shape
}

func watchTenantInfo(tenantSpec opt.Val[WatchTenantSpec]) opt.Val[inflight.TenantInfo] {
	if ts, ok := tenantSpec.Get(); ok {
		return opt.Some(inflight.TenantInfo{Key: ts.Key, Type: ts.TypeName})
	}
	return opt.None[inflight.TenantInfo]()
}

type watchPhase1Snap struct {
	q         *multiview.SingleView
	acctReq   *account.Request
	cp        plancache.Cached
	bindErr   error
	s         *snapshots.Handle
	sharedLSN opt.Val[logentry.LSN]
	sLSN      logentry.LSN
	sCatVer   logentry.LSN
	after     opt.Val[watermark.Pos]
}

type watchDiscardRows struct{}

func (watchDiscardRows) Columns([]exec.Column) error { return nil }
func (watchDiscardRows) Row([]types.Value) error     { return nil }

func runWatchPhase1(
	ctx context.Context,
	sp *Processor,
	targetID ids.ShardID,
	meta watchPhase1Meta,
	params ParamMap,
	req WatchRequest,
	parsed *syntax.Parsed,
	page exec.PageRequest,
	knownAfter opt.Val[watermark.Pos],
) (res watchPhase1Outcome, after opt.Val[watermark.Pos], retErr error) {
	qAST, ok := parsed.Statement.(*syntax.Query)
	if !ok {
		return nil, knownAfter, dberr.New(reasons.InvalidRequest, "Watch only accepts SELECT statements")
	}
	p1Ctx, inFlightHandle, err := sp.inFlight.RegisterWithID(ctx, meta.wid.QueryID(), inflight.Entry{
		Kind:      inflight.KindWatch,
		Principal: req.Cap.Principal(),
		Tenant:    watchTenantInfo(meta.tenantSpec),
		Tag:       meta.tag,
		StartedAt: meta.startedAt,
		Statement: opt.Some(meta.shape),
	})
	if err != nil {
		return nil, knownAfter, err
	}
	defer func() {
		retErr = finalizeInFlight(inFlightHandle, retErr)
		inFlightHandle.Close()
	}()
	release, err := beginQuerySlot(sp.slots, slotgate.Counted)
	if err != nil {
		return nil, knownAfter, err
	}
	pinHold := false
	defer func() {
		if !pinHold {
			release()
		}
	}()
	if err := sp.catchUpCatalog(p1Ctx, targetID); err != nil {
		return nil, knownAfter, err
	}
	after = knownAfter
	var minLSN logentry.LSN
	if wAfter, hasAfter := after.Get(); hasAfter {
		if wAfter.ShardMapEpoch == sp.router.ShardMapEpoch() {
			minLSN = wAfter.LSN
		}
		if refLSN, hasRef := wAfter.RefLSN.Get(); hasRef && !sp.sharedRefs.IsTenantShard() {
			minLSN = max(minLSN, refLSN)
		}
	}
	var seatStmt *seats.Statement
	if sp.seats != nil {
		seatStmt = seats.NewStatement()
		inFlightHandle.SetWaiting(seatStmt.IsWaiting)
		defer inFlightHandle.SetWaiting(nil)
	}
	p1c := watchPhase1Ctx{
		sp:       sp,
		targetID: targetID,
		req:      req,
		parsed:   parsed,
		qAST:     qAST,
		page:     page,
		seatStmt: seatStmt,
	}
	for {
		s, err := sp.sharedRefs.TenantSnapshot(p1Ctx, req.Tenant, minLSN)
		if err != nil {
			return nil, after, err
		}
		var shared *snapshots.Handle
		if sp.sharedRefs.IsTenantShard() {
			s, shared, err = sp.sharedRefs.Align(p1Ctx, req.Tenant, s, minLSN, func(sn *snapshots.Handle) (bool, error) {
				if wAfter, hasAfter := after.Get(); hasAfter && wAfter.RefLSN.IsSome() {
					return true, nil
				}
				return sharedrefs.StmtReferences(parsed.Statement, sn)
			})
			if err != nil {
				return nil, after, err
			}
		}
		sLSN, sCatVer, sharedLSN := s.LSN(), s.CatalogVersion(), sharedHandleLSN(shared)
		acctReq := newRequest(p1Ctx, req.Tenant)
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

		stepRes, nextAfter, runErr := finishWatchPhase1On(p1Ctx, p1c, params, watchPhase1Snap{
			q:         q,
			acctReq:   acctReq,
			cp:        cp,
			bindErr:   bindErr,
			s:         s,
			sharedLSN: sharedLSN,
			sLSN:      sLSN,
			sCatVer:   sCatVer,
			after:     after,
		})
		if runErr == nil {
			if step, ok := stepRes.(watchPhase1Evaluated); ok && testport.Enabled && testport.Defect(testport.DefectWatchPinsPhase1Snapshot) {
				pinHold = true
				step.releaseHold = func() error {
					cerr := q.Close()
					release()
					return cerr
				}
				return step, nextAfter, nil
			}
		}
		if cerr := q.Close(); cerr != nil {
			return nil, nextAfter, errors.Join(runErr, cerr)
		}
		if runErr != nil {
			return nil, nextAfter, runErr
		}
		after = nextAfter
		switch step := stepRes.(type) {
		case watchPhase1Reopen:
			if err := p1Ctx.Err(); err != nil {
				return nil, after, err
			}
			minLSN = step.minLSN
			continue
		case watchPhase1CatalogChanged:
			return step, after, nil
		case watchPhase1Evaluated:
			return step, after, nil
		default:
			return nil, after, dberr.Internal(errors.New("watch phase 1 returned unknown step"))
		}
	}
}

func finishWatchPhase1On(ctx context.Context, p1c watchPhase1Ctx, params ParamMap, snap watchPhase1Snap) (watchPhase1Step, opt.Val[watermark.Pos], error) {
	sp, req, q := p1c.sp, p1c.req, snap.q
	if err := sp.auth.query(q.AuthSnapshot, req.Cap, q.Tenant(), p1c.parsed.Statement.Kind(), snap.cp.Bound); err != nil {
		return nil, snap.after, err
	}
	if err := sp.admitRead(snap.s.Get, req.Tenant, req.Fence); err != nil {
		return nil, snap.after, err
	}
	after := snap.after
	if req.AfterWatermark != "" && !after.IsSome() {
		wb, pos, werr := enforceWatermark(ctx, sp, p1c.targetID, sp.journal, req.Tenant, req.AfterWatermark, "after_watermark")
		if werr != nil {
			return nil, after, werr
		}
		after = opt.Some(pos)
		refLSN, hasRef := wb.refLSN.Get()
		if snap.sLSN < wb.minLSN || snap.sCatVer < wb.minCatVer || (hasRef && sp.sharedRefs.IsTenantShard() && (!snap.sharedLSN.IsSome() || mustGet(snap.sharedLSN) < refLSN)) {
			return watchPhase1Reopen{minLSN: wb.minLSN}, after, nil
		}
	}
	wNow := WatchPos{
		LSN:            snap.sLSN,
		RefLSN:         snap.sharedLSN,
		CatalogVersion: ids.CatalogVersion(snap.sCatVer),
		ShardMapEpoch:  sp.router.ShardMapEpoch(),
	}
	ss := stmtStatsOf(sp)
	if wAfter, hasAfter := after.Get(); hasAfter && snap.sCatVer > logentry.LSN(wAfter.CatalogVersion) && isWatchObjectNotFound(snap.bindErr) {
		survivingReqs, serr := watchscan.SurvivingSelectPrivileges(p1c.qAST, q.Catalog(), req.Tenant)
		if serr != nil {
			return nil, after, serr
		}
		if err := authorizeWatchPrivileges(sp, q.AuthSnapshot, req.Cap, req.Tenant, survivingReqs); err != nil {
			return nil, after, err
		}
		if _, rerr := requireDatabaseID(sp.router); rerr != nil {
			return nil, after, rerr
		}
		start := ss.startTime()
		if err := bind.CheckRawWatchability(p1c.qAST); err != nil {
			elapsed := ss.elapsedSince(start)
			ss.record(snap.acctReq, p1c.parsed, err, elapsed, 0, 0, 0, nil, p1c.page.Size > 0, true, nil)
			return nil, after, err
		}
		surviving, rerr := resolveWatchTargets(q.Catalog(), survivingReqs)
		elapsed := ss.elapsedSince(start)
		ss.record(snap.acctReq, p1c.parsed, rerr, elapsed, 0, 0, 0, nil, p1c.page.Size > 0, true, nil)
		if rerr == nil || !isQueryValidityRejection(rerr) {
			ss.recordWatchPhase1Tenant(SnapshotOrigin{LSN: snap.sLSN}, req.Tenant, snap.s.Taken(), elapsed, nil)
		}
		if rerr != nil {
			return nil, after, rerr
		}
		return watchPhase1CatalogChanged{wNow: wNow, surviving: surviving}, after, nil
	}
	if _, rerr := requireDatabaseID(sp.router); rerr != nil {
		return nil, after, rerr
	}
	start := ss.startTime()
	var (
		st        *account.Statement
		rec       *watchscan.Recorder
		surviving WatchSurvivingTargets
		runErr    error
	)
	if snap.bindErr != nil {
		runErr = snap.bindErr
		if isWatchUnimplemented(snap.bindErr) {
			if werr := bind.CheckRawWatchability(p1c.qAST); werr != nil {
				runErr = werr
			}
		}
	} else if runErr = snap.cp.Bound.Watchability.Err(); runErr == nil {
		var values *bind.ParamValues
		if values, runErr = boundParamValues(params)(snap.cp.Bound.Params, snap.cp.Bound.Optionals); runErr == nil {
			if st, runErr = sp.statement(q.Account()); runErr == nil {
				rec = watchscan.NewRecorder(q.Catalog(), sp.sharedRefs.IsTenantShard())
				if runErr = rec.RecordCatalogRefs(snap.cp.Bound.CatalogRefs); runErr == nil {
					runTx := exec.RecordedReadOnly(q, rec)
					if snap.cp.Crossed {
						runTx = exec.RecordedReadOnly(crossedRead{SingleView: q, tn: snap.cp.Filler}, rec)
					}
					if testport.Enabled {
						testport.StallContext(ctx, testport.Clock, testport.WatchPhase1Hold)
					}
					func() {
						if sp.seats != nil {
							q.Account().EnableSeats(sp.seats, p1c.seatStmt)
							defer q.Account().FinishStatement()
						}
						_, runErr = exec.StreamPage(runTx, st, snap.cp.Bound.Plan, values, sp.lead, p1c.page, watchDiscardRows{})
					}()
					if runErr == nil {
						surviving, runErr = resolveWatchTargets(q.Catalog(), snap.cp.Bound.Privileges)
					}
				}
			}
		}
	}
	elapsed := ss.elapsedSince(start)
	ss.record(snap.acctReq, p1c.parsed, runErr, elapsed, 0, 0, 0, st, p1c.page.Size > 0, true, nil)
	if st != nil || !isQueryValidityRejection(runErr) {
		ss.recordWatchPhase1Tenant(SnapshotOrigin{LSN: snap.sLSN}, req.Tenant, snap.s.Taken(), elapsed, st)
	}
	if runErr != nil {
		return nil, after, runErr
	}
	return watchPhase1Evaluated{
		wNow:      wNow,
		record:    rec.Record(),
		surviving: surviving,
	}, after, nil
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
		if testport.Enabled {
			testport.Scene(testport.WatchGapTriggered)
		}
		return WatchOutcomeCatalogChanged{}, false
	}
	if testport.Enabled && testport.Defect(testport.DefectWatchDropsGapCheck) {
		return nil, false
	}
	if record.ReadsShared && !wBase.RefLSN.IsSome() {
		if testport.Enabled {
			testport.Scene(testport.WatchGapTriggered)
		}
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
		if testport.Enabled {
			testport.Scene(testport.WatchHistoryTrimmed)
			if testport.Defect(testport.DefectWatchSwallowsHistoryTrimmed) {
				return nil, false
			}
		}
		if !hasAfter && attempt < maxWatchGapRetries {
			return nil, true
		}
		if testport.Enabled {
			testport.Scene(testport.WatchGapTriggered)
		}
		return WatchOutcomeHistoryOverflow{}, false
	}
	if localCatRes == WatchHistoryChanged || refCatRes == WatchHistoryChanged {
		if testport.Enabled {
			testport.Scene(testport.WatchGapTriggered)
		}
		return WatchOutcomeCatalogChanged{}, false
	}
	if localDataRes == WatchHistoryChanged || refDataRes == WatchHistoryChanged {
		if testport.Enabled {
			testport.Scene(testport.WatchGapTriggered)
		}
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
	wReg WatchPos,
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
			if err := checkWatchEvictAndAuthAndFence(ctx, sp, req, surviving, wReg); err != nil {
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
	if err := checkWatchEvictAndAuthAndFence(ctx, sp, req, surviving, pos); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	wm, err := encodeWatchPos(sp.router, req.Tenant, pos)
	if err != nil {
		return err
	}
	if err := req.Send(WatchFrame{State: WatchStateChanged, Watermark: wm}); err != nil {
		return err
	}
	wreg.RecordEvent(targetID, outcome)
	return nil
}

// advanceGapWatchPos raises a gap-detected WatchPos to at least the currently
// published storage View (and RefKV View when applicable) within the same
// ShardMapEpoch, closing the window where CommitHistory/RefCommitHistory
// already contain an applied entry before OnShardApplied/OnRefApplied updated
// watchreg. Unapplied pending entries do not advance Views.
func advanceGapWatchPos(sp *Processor, wReg WatchPos, readsShared bool) (WatchPos, error) {
	pos := wReg
	epochBefore := sp.router.ShardMapEpoch()
	v, err := sp.storage.View()
	if err != nil {
		return WatchPos{}, snapshots.StateStopped()
	}
	vLSN := v.LSN()
	vCat := ids.CatalogVersion(v.CatalogVersion())
	if cerr := v.Close(); cerr != nil {
		return WatchPos{}, cerr
	}
	sameEpoch := epochBefore == wReg.ShardMapEpoch && sp.router.ShardMapEpoch() == wReg.ShardMapEpoch
	if sameEpoch {
		pos.LSN = max(pos.LSN, vLSN)
		pos.CatalogVersion = max(pos.CatalogVersion, vCat)
	}
	needRef := readsShared || pos.RefLSN.IsSome()
	if ta, isTenant := sp.sharedRefs.TenantAccess(); isTenant && needRef {
		rv, err := ta.Ref().View()
		if err != nil {
			return WatchPos{}, snapshots.StateStopped()
		}
		rLSN := rv.LSN()
		rCat := ids.CatalogVersion(rv.CatalogVersion())
		if cerr := rv.Close(); cerr != nil {
			return WatchPos{}, cerr
		}
		if cur, ok := pos.RefLSN.Get(); ok {
			pos.RefLSN = opt.Some(max(cur, rLSN))
		} else {
			pos.RefLSN = opt.Some(rLSN)
		}
		pos.CatalogVersion = max(pos.CatalogVersion, rCat)
	} else if !isTenant && sameEpoch {
		if cur, ok := pos.RefLSN.Get(); ok {
			pos.RefLSN = opt.Some(max(cur, vLSN))
		}
	}
	return pos, nil
}

func encodeWatchPos(r ShardRouter, tn tenant.Key, pos WatchPos) (string, error) {
	return encodeWatermark(r, tn, watermark.Pos{
		LSN:            pos.LSN,
		RefLSN:         pos.RefLSN,
		CatalogVersion: pos.CatalogVersion,
		ShardMapEpoch:  pos.ShardMapEpoch,
	})
}
