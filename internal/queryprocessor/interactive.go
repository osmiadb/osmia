package queryprocessor

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/admission"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Begin is what an interactive transaction begins with.
type Begin struct {
	// Tenant is the tenant ID of the transaction, or the zero ID for none.
	Tenant tenant.Key
	// Key is the idempotency key of the transaction, or nil for none.
	Key *InteractiveKey
	// ReadOnly is true for a transaction that only reads its snapshot.
	ReadOnly bool
	// Fence is the digest of the fence_token of the begin, or the zero
	// Digest when it has none.
	Fence fencetoken.Digest
	// MinWatermark is the optional raw min_watermark token validated after
	// scope, fence, and idempotency replay checks.
	MinWatermark string
	// SetWatermark, when non-nil, receives the encoded commit or replay
	// watermark of the transaction.
	SetWatermark func(string)
	// SetStamp, when non-nil, receives the signed commit, snapshot, or replay
	// stamp of the transaction.
	SetStamp func(string)
	// Tag is the validated optional request tag of the begin.
	Tag opt.Val[ids.Tag]
	// Cap authorizes the interactive transaction.
	Cap auth.DataTxCap
}

// InteractiveKey is the idempotency key of an interactive transaction.
type InteractiveKey = interactive.Key

// Interactive is an active interactive transaction session.
type Interactive = interactive.Session[Step]

// End is how the client ends an interactive transaction.
type End = interactive.End

const (
	Rollback End = interactive.Rollback
	Commit   End = interactive.Commit
)

// Transaction runs one interactive transaction on the shard owning b.Tenant.
func (p *Processor) Transaction(ctx context.Context, b Begin, run func(*Interactive) (End, error)) (retErr error) {
	if err := b.Cap.CheckTenant(b.Tenant); err != nil {
		return err
	}
	var target Shard
	targetShard := shardmap.GlobalID
	if id, ok := b.Tenant.Get(); ok {
		sh, err := p.router.ShardForTenant(b.Tenant.TypeID(), id)
		if err != nil {
			return err
		}
		target = sh
		targetShard = sh.ID()
	} else if p.sharedRefs.IsMultiShard() {
		target = p.router.Global()
	}
	owner := p
	if target != nil {
		if sp, ok := target.Processor(); ok && sp != p {
			owner = sp
		}
	}
	ctx, h, err := registerInFlight(owner, ctx, inflight.KindInteractiveTx, b.Cap.Principal(), b.Tenant, b.Tag, owner.now(), opt.None[syntax.Shape]())
	if err != nil {
		return err
	}
	defer func() {
		retErr = finalizeInFlight(h, retErr)
		h.Close()
	}()
	var ta tenantTxAccum
	return interactive.Run(ctx, owner.interactiveDeps(h, targetShard, b.Tenant, b.SetWatermark, b.SetStamp, &ta), interactive.Begin{
		Tenant:       b.Tenant,
		Key:          b.Key,
		ReadOnly:     b.ReadOnly,
		Fence:        b.Fence,
		MinWatermark: b.MinWatermark,
		Tag:          b.Tag,
		TraceID:      requestTraceID(ctx),
		TargetShard:  targetShard,
		Cap:          b.Cap,
	}, run)
}

var errInteractiveDeferred = dberr.New(reasons.InvalidRequest, "RETURNING of EMIT, of INSERT INTO dead_letters(), or of TRIGGER SCHEDULE in an interactive transaction cannot read _seq, _emitted_at, _visible_at, _dead_lettered_at, _caused_by, or _scheduled_at without AT, whose values the commit gives; send the statement in ExecuteTx to read them")

func (p *Processor) interactiveDeps(h *inflight.Handle, targetShard ids.ShardID, tn tenant.Key, setWatermark, setStamp func(string), ta *tenantTxAccum) interactive.Deps[Step] {
	return interactive.Deps[Step]{
		Kind:              slotgate.KindInteractive,
		CatchUpShard:      p.sharedRefs.CommitCatchUpShard(),
		Wall:              p.wall,
		DeletableUpTo:     p.deletableUpTo,
		Saver:             p.adj,
		Fences:            p.adj,
		Slots:             p.slots,
		Snapshots:         p.snapshots,
		SharedRefs:        p.sharedRefs,
		Keys:              &p.inProgress,
		Records:           p.records,
		ConfirmedSnapshot: p.confirmedSnapshot,
		CatchUpRequested:  p.catchUpCatalog,
		CatchUpCatalog:    p.router.CatchUpCatalog,
		NewTx: func(s, shared *snapshots.Handle, req *account.Request) *txn.Tx {
			observeRequest(req.Context(), req)
			ta.beginUnadmitted(s.LSN(), s.Taken())
			if shared == nil {
				return txn.NewInteractiveWithShared(s, nil, p.txLeader(nil), req)
			}
			return txn.NewInteractiveWithShared(s, shared, p.txLeader(nil), req)
		},
		NewTxCustomShared: func(s *snapshots.Handle, shared txn.Snapshot, req *account.Request) *txn.Tx {
			observeRequest(req.Context(), req)
			ta.beginUnadmitted(s.LSN(), s.Taken())
			return txn.NewInteractiveWithShared(s, shared, p.txLeader(nil), req)
		},
		CommitTx: func(ctx context.Context, tx *txn.Tx, policy commitrequest.DiskFullPolicy, ca interactive.CommitAuth, afterStamp, sharedLeaderTime opt.Val[ids.Stamp]) (opt.Val[commitrequest.CommitPos], logentry.LSN, error) {
			cr, err := p.commitCatalog(ctx, tx, p.adj.Commit, policy, &commitAuth{
				principal:    ca.Principal,
				tenant:       ca.Tenant,
				isCatalog:    false,
				privileges:   ca.Privileges,
				nonLifecycle: ca.NonLifecycle,
				audits:       ca.Audits,
			}, commitEffects{minCommitTime: maxOptStamp(afterStamp, sharedLeaderTime)})
			if c, ok := errors.AsType[conflictError](err); ok {
				return opt.None[commitrequest.CommitPos](), 0, p.conflicted(ctx, tx.Preconditions(), c, ta)
			}
			if err == nil {
				ta.setCommitted(cr)
			}
			return cr.commitPos, cr.ansLSN, err
		},
		CheckDatabaseID: func() error {
			_, err := requireDatabaseID(p.router)
			return err
		},
		CheckMinWatermark: func(ctx context.Context, tn tenant.Key, raw string) (logentry.LSN, logentry.LSN, opt.Val[logentry.LSN], error) {
			wb, err := enforceMinWatermark(ctx, p, targetShard, p.journal, tn, raw)
			return wb.minLSN, wb.minCatVer, wb.refLSN, err
		},
		CheckAfterStamp: func(raw string) (ids.Stamp, error) {
			return decodeAfterStampForRequest(p, raw)
		},
		OnCommitWatermark: func(commitPos opt.Val[commitrequest.CommitPos], sLSN, ansLSN logentry.LSN, sharedLSN opt.Val[logentry.LSN], catVer logentry.LSN, sLeaderTime, sharedLeaderTime opt.Val[ids.Stamp]) error {
			wm, err := encodeCommittedOrSnapshotWatermark(p.router, tn, commitPos, sLSN, ansLSN, sharedLSN, catVer)
			if err != nil {
				return err
			}
			if setWatermark != nil {
				setWatermark(wm)
			}
			st, err := signCommittedOrSnapshotStamp(p.router, commitPos, sLeaderTime, sharedLeaderTime)
			if err != nil {
				return err
			}
			if setStamp != nil {
				setStamp(st)
			}
			return nil
		},
		OnReplayWatermark: func(commitPos opt.Val[commitrequest.CommitPos]) error {
			wm, err := encodeReplayWatermark(p.router, tn, commitPos)
			if err != nil {
				return err
			}
			if setWatermark != nil {
				setWatermark(wm)
			}
			st, err := encodeReplayStamp(p.router, commitPos)
			if err != nil {
				return err
			}
			if setStamp != nil {
				setStamp(st)
			}
			return nil
		},
		PeekReplayAuth: func(ctx context.Context, principal authz.Principal, tn tenant.Key, minCatalog logentry.LSN, rec idempotency.Record) (admission.ReplayAuthOutcome, error) {
			return p.auth.checkReplayAuth(ctx, principal, tn, false, minCatalog, rec)
		},
		VerifyCommitAuth: func(ctx context.Context, principal authz.Principal, tn tenant.Key, minCatalog logentry.LSN, privs []idempotency.PrivilegeEntry, nonLifecycle bool) error {
			_, err := p.auth.verifyCommitAuth(ctx, principal, tn, false, minCatalog, privs, nonLifecycle)
			return err
		},
		FenceError: p.fenceError,
		DiskFull:   p.diskFull,
		RunStep: func(tx *txn.Tx, absStmtNum int, s Step, readOnly bool, hooks interactive.StepHooks) (exec.Result, error) {
			tx.Account().ResetTurn()
			seatStmt := seats.NewStatement()
			tx.Account().EnableSeats(p.seats, seatStmt)
			h.SetWaiting(seatStmt.IsWaiting)
			defer func() {
				tx.Account().FinishStatement()
				h.SetWaiting(nil)
			}()
			return p.runInteractiveStep(tx, absStmtNum, s, readOnly, hooks, ta)
		},
		TxCommitted: func() { p.metrics.TxCommitted(kindInteractive) },
		OnIdle: func() {
			ta.admit()
			h.SetState(inflight.ExecIdle)
		},
		OnRunning: func() { h.SetState(inflight.ExecRunning) },
		OnEnd: func(err error) {
			if !ta.sawStep && isAdmissionRejection(err) {
				ta.suppressStep0()
			}
			ta.finish(p.stats, tn, ta.committed)
			_ = finalizeInFlight(h, err)
		},
		MapErr: h.MapErr,
	}
}

func (p *Processor) runInteractiveStep(tx *txn.Tx, absStmtNum int, s Step, readOnly bool, hooks interactive.StepHooks, ta *tenantTxAccum) (_ exec.Result, retErr error) {
	// admitRefused is true when hooks.Admit refused the step.
	var admitRefused bool
	if absStmtNum == 0 {
		ta.markSawStep()
		// A transaction whose first step is refused is not counted, so a
		// caller cannot fill the rows of tenant_stats with requests that may
		// not run. This is the only place that decides it for a step.
		defer func() {
			if admitRefused || isAdmissionRejection(retErr) {
				ta.suppressStep0()
			}
		}()
	}
	parsed, err := parseStep(s, statements.RpcTransaction, tx.Tenant())
	if err == nil && readOnly {
		err = readOnlyStatement(parsed)
	}
	if err == nil {
		err = checkPageStatement(parsed, s.PageSize, s.PageToken)
	}
	if err != nil {
		return exec.Result{}, err
	}
	if h, ok := inflight.LookupHandle(tx.Account().Request().Context()); ok {
		shape := syntax.StatementShapeOf(parsed)
		h.SetStatement(shape.Statement, shape.Truncated)
	}
	var page exec.PageRequest
	if s.PageSize > 0 {
		page = exec.PageRequest{Size: s.PageSize, Token: s.PageToken}
	}
	changes := fenceStatement(parsed.Statement)
	fenceCheck := interactiveFenceCheck(tx, absStmtNum, hooks.Cap, parsed)
	checkFence := func() error {
		if !changes {
			return hooks.Before()
		}
		return nil
	}
	admitKey := func() error {
		if err := hooks.Admit(fenceCheck); err != nil {
			admitRefused = true
			return err
		}
		return nil
	}
	postLookup := func(class bind.DiskFullClass) error {
		return hooks.AdmitDiskFull(func(sum *diskfull.TxSummary) error {
			return diskfull.AdmitStep(diskfull.IsFull(p.diskFull), false, sum, class, parsed.Statement)
		})
	}
	sa, err := p.auth.interactiveAuth(tx.Account().Request().Context(), tx, hooks.Cap, parsed.Statement.Kind())
	if err != nil {
		return exec.Result{}, err
	}
	var (
		stepPrivs        []idempotency.PrivilegeEntry
		stepNonLifecycle bool
	)
	onBound := func(bound *plancache.Bound, preCat catalog.Reader) error {
		pe, nl, rerr := resolvePrivilegeEntries(preCat, tx.Tenant(), false, bound, parsed.Statement.Kind())
		if rerr != nil {
			return rerr
		}
		stepPrivs, stepNonLifecycle = pe, nl
		return nil
	}
	ss := stmtStatsOf(p)
	res, _, sample, err := executeWithBound(p.router, tx, p.plans, absStmtNum, parsed, s, page, p.lead, readOnly, errInteractiveDeferred, nil, nil, nil, nil, sa, checkFence, admitKey, postLookup, onBound, ss, ta)
	if err == nil {
		err = hooks.After(changes)
		if err == nil {
			ss.emit(sample)
		}
	} else {
		ss.emit(sample)
	}
	if err != nil {
		return exec.Result{}, err
	}
	if hooks.RecordStepAuth != nil {
		var audit opt.Val[interactive.AuditEntry]
		if statementAuditModes.Get(parsed.Statement.Kind()) != auditNone {
			tt, terr := resolveTenantTypeIdent(p, tx.Tenant())
			if terr != nil {
				return exec.Result{}, terr
			}
			if a, ok := buildAuditEntry(parsed, tx.Tenant(), tt); ok {
				audit = opt.Some(a)
			}
		}
		if err := hooks.RecordStepAuth(stepPrivs, stepNonLifecycle, audit); err != nil {
			return exec.Result{}, err
		}
	}
	return res, nil
}

func interactiveFenceCheck(tx *txn.Tx, absStmtNum int, dc auth.DataTxCap, parsed *syntax.Parsed) interactive.FenceCheck {
	stmt := parsed.Statement
	if !fenceStatement(stmt) {
		return interactive.FenceAlreadyChecked()
	}
	if absStmtNum != 0 {
		return interactive.FenceDeferred()
	}
	pre, hasFence := tx.FencePrecondition()
	if !hasFence {
		return interactive.FenceDeferred()
	}
	switch st := stmt.(type) {
	case *syntax.FenceTenant:
		if !pre.Token.Has() || st.Replace != nil {
			return interactive.FenceDeferred()
		}
		if _, err := interactive.FenceCallerOf(dc); err != nil {
			return interactive.FenceDeferred()
		}
		step := commitrequest.FencePlain
		if st.Force {
			step = commitrequest.FenceForce
		}
		return interactive.FenceKnown(commitrequest.FenceTransition{Fence: step})
	case *syntax.UnfenceTenant:
		return interactive.FenceKnown(batchUnfence([]*syntax.Parsed{parsed}))
	default:
		return interactive.FenceDeferred()
	}
}

func (p *Processor) conflicted(ctx context.Context, preconditions []txn.Required, c conflictError, ta *tenantTxAccum) error {
	s, err := p.confirmedSnapshot(ctx, c.last)
	if err != nil {
		return err
	}
	err = p.recheck(s, kindInteractive, preconditions, c.reason == commitrequest.HistoryLimit, ta)
	if err == nil {
		err = interactiveConflict(c)
	}
	if cerr := s.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return err
}

func interactiveConflict(c conflictError) error {
	switch c.reason {
	case commitrequest.HistoryLimit:
		return dberr.New(reasons.TxConflict, "the transaction committed nothing, because the history of the committed writes no longer reaches its snapshot, so its conflicts cannot be checked; run the transaction again from its begin")
	case commitrequest.BeforeFloor:
		return dberr.New(reasons.TxConflict, "the transaction committed nothing, because its snapshot is before the history of the committed writes of the leader, which begins at the start of its term, so its conflicts cannot be checked; run the transaction again from its begin")
	case commitrequest.Conflict:
	}
	if read, ok := conflictRead(c.read); ok {
		return dberr.NewMsg(reasons.TxConflict, dberr.Sprintf("the transaction committed nothing, because a transaction that committed after its snapshot wrote into a range that it read: %s; run the transaction again from its begin", read),
			conflictFields(c.read, nil)...)
	}
	return dberr.New(reasons.TxConflict, "the transaction committed nothing, because a transaction that committed after its snapshot wrote into a range that it read; run the transaction again from its begin")
}
