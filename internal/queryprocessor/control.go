package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// ControlResult is the result of a statement of operational control: the
// number of the objects that it acted on, and whether it changed a state.
type ControlResult struct {
	Count   uint64
	Changed bool
}

// Control runs the statement sql of operational control with the named
// parameters params. A request of Control has no tenant ID, and is no
// transaction: it takes no slot of the transactions and the queries in
// progress, so an operator can run it while those slots are full.
//
// PAUSE and RESUME of a Consumer or a Queue change the paused state in its
// definition on the Meta Shard, and then wait until each Data Shard that
// holds events of the object applied the catalog version of that state:
// the Global Shard for an object without TENANT KEY, and also every other
// Data Shard for an object with it. The shards decide the deliveries with
// the definition of their catalog version, so no shard delivers an event of
// a paused object after Control returns. PAUSE and RESUME of a Schedule do
// the same for its automatic firing, on the Global Shard: PAUSE SCHEDULE
// writes the commit time as its paused time, and the sync of the catalog
// counts the times that passed before it and that no tick took, in the
// same entry; RESUME SCHEDULE writes the commit time as its anchor, so the
// firing counts no time of the pause. A statement that finds the object
// in the state that it asks for writes nothing, still waits for the shards,
// and reports Changed false: a retry of an interrupted call returns only
// when the state holds on every shard, and a RESUME of a Schedule that runs
// keeps its anchor.
//
// PAUSE OUTBOX and RESUME OUTBOX change the state of the operational
// controls in the catalog of the Meta Shard, and then wait until every Data
// Shard applied the catalog version of that state: each shard decides the
// stores of the events of EMIT ASYNC INTO that it receives with the state of
// its catalog version, so no shard stores such an event while the outbox is
// paused after PAUSE OUTBOX returns. A statement that finds the state that it
// asks for writes nothing, still waits for every Data Shard, and reports
// Changed false. When a Data Shard does not apply the version, the wait
// returns its error, and the statement fails with the state committed: a
// retry finds the state, and waits for the shards again.
//
// PAUSE BACKGROUND and RESUME BACKGROUND change the background pause state
// in the same operational controls key on the Meta Shard while preserving
// unrelated fields, and wait until every Data Shard applied that catalog
// version. PAUSE BACKGROUND stamps background_paused_at_micros with the
// commit time so both delta sync and full-diff sync liquidate overdue
// Schedule times up to it; RESUME BACKGROUND clears it and stamps
// schedule_resume_micros with the commit time.
//
// DROP OUTBOX binds in the catalog of the Meta Shard, and then the router
// discards the events on the Data Shards. It reports the number of the
// events that it discarded, and Changed true when it discarded any. It
// checks no fence of the tenant, and runs while the outbox is paused.
//
// KILL QUERY and KILL WATCH check that the caller holds the unbound admin
// role before evaluating the ID expression. When nothing was stopped, they
// return Changed false and emit no audit line. When they stop a query or
// watch, they return Changed true, Count 0, and emit one audit line naming
// the stopped ID. KILL WATCH fails with UNIMPLEMENTED when the router has no
// watch registry.
//
// Each other statement of the class fails with UNIMPLEMENTED.
func (p *Processor) Control(ctx context.Context, sql string, params ParamMap, cap auth.ControlCap) (ControlResult, error) {
	if err := cap.Check(); err != nil {
		return ControlResult{}, err
	}
	meta := p
	if p.sharedRefs.IsMultiShard() {
		if m := p.router.Meta(); m != nil {
			if sp, ok := m.Processor(); ok {
				meta = sp
			}
		}
	}
	if err := meta.auth.controlEntry(ctx, cap); err != nil {
		return ControlResult{}, err
	}
	parsed, err := parse(sql, statements.RpcControl, tenant.Key{}, params, false)
	if err != nil {
		return ControlResult{}, err
	}
	if err := checkParamNames(params, parsed.ParamTokens); err != nil {
		return ControlResult{}, err
	}
	var action ControlAction
	switch s := parsed.Statement.(type) {
	case *syntax.PauseOutbox:
		if s.Resume {
			action = controlResumeOutbox{}
		} else {
			action = controlPauseOutbox{}
		}
	case *syntax.PauseBackground:
		if s.Resume {
			action = controlResumeBackground{}
		} else {
			action = controlPauseBackground{}
		}
	case *syntax.DropOutbox:
		action = controlDropOutbox{}
	case *syntax.KillQuery:
		action = controlKillQuery{id: s.ID}
	case *syntax.KillWatch:
		action = controlKillWatch{id: s.ID}
	case *syntax.PauseTarget:
		if s.Object != syntax.ControlConsumer && s.Object != syntax.ControlQueue && s.Object != syntax.ControlSchedule {
			return ControlResult{}, dberr.NewMsg(reasons.Unimplemented, dberr.Sprintf("this server does not run %s", dberr.IdentOf(parsed.Statement.Kind())))
		}
		action = controlPauseTarget{object: s.Object, name: s.Name}
	case *syntax.ResumeTarget:
		if s.Object != syntax.ControlConsumer && s.Object != syntax.ControlQueue && s.Object != syntax.ControlSchedule {
			return ControlResult{}, dberr.NewMsg(reasons.Unimplemented, dberr.Sprintf("this server does not run %s", dberr.IdentOf(parsed.Statement.Kind())))
		}
		action = controlResumeTarget{object: s.Object, name: s.Name}
	default:
		if _, err := meta.auth.controlAdmin(func() (catalog.AuthSnapshot, error) {
			return meta.auth.liveSnapshot(ctx)
		}, cap, "statement requires the admin role"); err != nil {
			return ControlResult{}, err
		}
		return ControlResult{}, dberr.NewMsg(reasons.Unimplemented, dberr.Sprintf("this server does not run %s", dberr.IdentOf(parsed.Statement.Kind())))
	}
	class := controlDiskFullClass(action)
	type controlOutcome struct {
		res ControlResult
		err error
	}
	out := MatchControl(action, ControlActionCases[controlOutcome]{
		PauseOutbox: func(controlPauseOutbox) controlOutcome {
			res, err := meta.setOutboxPaused(ctx, true, class, cap, parsed)
			return controlOutcome{res: res, err: err}
		},
		ResumeOutbox: func(controlResumeOutbox) controlOutcome {
			res, err := meta.setOutboxPaused(ctx, false, class, cap, parsed)
			return controlOutcome{res: res, err: err}
		},
		PauseBackground: func(controlPauseBackground) controlOutcome {
			res, err := setBackgroundPaused(meta, ctx, true, class, cap, parsed)
			return controlOutcome{res: res, err: err}
		},
		ResumeBackground: func(controlResumeBackground) controlOutcome {
			res, err := setBackgroundPaused(meta, ctx, false, class, cap, parsed)
			return controlOutcome{res: res, err: err}
		},
		DropOutbox: func(controlDropOutbox) controlOutcome {
			res, err := meta.dropOutbox(ctx, parsed, params, controlDiskFullPolicy(class), cap)
			return controlOutcome{res: res, err: err}
		},
		KillQuery: func(k controlKillQuery) controlOutcome {
			u, principal, auditRoles, err := controlKillUUID(meta, ctx, parsed, params, cap, k.id, "KILL QUERY", "KILL QUERY requires the admin role")
			if err != nil {
				return controlOutcome{err: err}
			}
			qid, err := ids.QueryIDFromBytes(u[:])
			if err != nil {
				return controlOutcome{}
			}
			auditCtx := context.WithoutCancel(ctx)
			shape := dberr.Sprintf("%s", dberr.IdentOf(syntax.StatementShape(parsed)))
			onWin := func() {
				if testport.Enabled {
					testport.Scene(testport.QueryKilled)
				}
				emitAuditLines(auditCtx, meta.logger, principal, auditRoles, []interactive.AuditEntry{{
					Statement: shape,
					QueryID:   opt.Some(qid),
				}})
			}
			changed, err := meta.inFlight.Kill(ctx, qid, onWin)
			if err != nil {
				return controlOutcome{err: err}
			}
			return controlOutcome{res: ControlResult{Changed: changed}}
		},
		KillWatch: func(k controlKillWatch) controlOutcome {
			u, principal, auditRoles, err := controlKillUUID(meta, ctx, parsed, params, cap, k.id, "KILL WATCH", "KILL WATCH requires the admin role")
			if err != nil {
				return controlOutcome{err: err}
			}
			wid, err := ids.WatchIDFromBytes(u[:])
			if err != nil {
				return controlOutcome{}
			}
			wreg, ok := meta.router.Watches()
			if !ok {
				return controlOutcome{err: dberr.New(reasons.Unimplemented, "this server runs KILL WATCH only with the shards of a node")}
			}
			changed := wreg.Kill(wid)
			if changed {
				if testport.Enabled && diskfull.IsFull(meta.diskFull) {
					testport.Scene(testport.KillWatchDiskFullAdmitted)
				}
				auditCtx := context.WithoutCancel(ctx)
				shape := dberr.Sprintf("%s", dberr.IdentOf(syntax.StatementShape(parsed)))
				emitAuditLines(auditCtx, meta.logger, principal, auditRoles, []interactive.AuditEntry{{
					Statement: shape,
					WatchID:   opt.Some(wid),
				}})
			}
			return controlOutcome{res: ControlResult{Changed: changed}}
		},
		PauseTarget: func(t controlPauseTarget) controlOutcome {
			res, err := meta.setPaused(ctx, pauseTarget{object: t.object, name: t.name, pause: true}, class, cap, parsed)
			return controlOutcome{res: res, err: err}
		},
		ResumeTarget: func(t controlResumeTarget) controlOutcome {
			res, err := meta.setPaused(ctx, pauseTarget{object: t.object, name: t.name, pause: false}, class, cap, parsed)
			return controlOutcome{res: res, err: err}
		},
	})
	return out.res, out.err
}

// ControlAction is the sealed set of operational control statements executed
// by Control.
//
//sumtype:decl
type ControlAction interface{ controlAction() }

type controlPauseOutbox struct{}
type controlResumeOutbox struct{}
type controlPauseBackground struct{}
type controlResumeBackground struct{}
type controlDropOutbox struct{}
type controlKillQuery struct {
	id syntax.Expr
}
type controlKillWatch struct {
	id syntax.Expr
}
type controlPauseTarget struct {
	object syntax.ControlObject
	name   *syntax.ObjectName
}
type controlResumeTarget struct {
	object syntax.ControlObject
	name   *syntax.ObjectName
}

func (controlPauseOutbox) controlAction()      {}
func (controlResumeOutbox) controlAction()     {}
func (controlPauseBackground) controlAction()  {}
func (controlResumeBackground) controlAction() {}
func (controlDropOutbox) controlAction()       {}
func (controlKillQuery) controlAction()        {}
func (controlKillWatch) controlAction()        {}
func (controlPauseTarget) controlAction()      {}
func (controlResumeTarget) controlAction()     {}

// ControlActionCases holds one handler for each ControlAction variant.
//
//exhaustruct:enforce
type ControlActionCases[R any] struct {
	PauseOutbox      func(controlPauseOutbox) R
	ResumeOutbox     func(controlResumeOutbox) R
	PauseBackground  func(controlPauseBackground) R
	ResumeBackground func(controlResumeBackground) R
	DropOutbox       func(controlDropOutbox) R
	KillQuery        func(controlKillQuery) R
	KillWatch        func(controlKillWatch) R
	PauseTarget      func(controlPauseTarget) R
	ResumeTarget     func(controlResumeTarget) R
}

// MatchControl dispatches a to the matching handler in c.
func MatchControl[R any](a ControlAction, c ControlActionCases[R]) R {
	switch v := a.(type) {
	case controlPauseOutbox:
		return c.PauseOutbox(v)
	case controlResumeOutbox:
		return c.ResumeOutbox(v)
	case controlPauseBackground:
		return c.PauseBackground(v)
	case controlResumeBackground:
		return c.ResumeBackground(v)
	case controlDropOutbox:
		return c.DropOutbox(v)
	case controlKillQuery:
		return c.KillQuery(v)
	case controlKillWatch:
		return c.KillWatch(v)
	case controlPauseTarget:
		return c.PauseTarget(v)
	case controlResumeTarget:
		return c.ResumeTarget(v)
	default:
		panic(fmt.Sprintf("unknown control action %T", a))
	}
}

func controlDiskFullClass(a ControlAction) bind.DiskFullClass {
	return MatchControl(a, ControlActionCases[bind.DiskFullClass]{
		PauseOutbox:      func(controlPauseOutbox) bind.DiskFullClass { return bind.DiskFullAdmitClient },
		ResumeOutbox:     func(controlResumeOutbox) bind.DiskFullClass { return bind.DiskFullRejectClient },
		PauseBackground:  func(controlPauseBackground) bind.DiskFullClass { return bind.DiskFullAdmitClient },
		ResumeBackground: func(controlResumeBackground) bind.DiskFullClass { return bind.DiskFullRejectClient },
		DropOutbox:       func(controlDropOutbox) bind.DiskFullClass { return bind.DiskFullAdmitClient },
		KillQuery:        func(controlKillQuery) bind.DiskFullClass { return bind.DiskFullAdmitClient },
		KillWatch:        func(controlKillWatch) bind.DiskFullClass { return bind.DiskFullAdmitClient },
		PauseTarget:      func(controlPauseTarget) bind.DiskFullClass { return bind.DiskFullAdmitClient },
		ResumeTarget:     func(controlResumeTarget) bind.DiskFullClass { return bind.DiskFullRejectClient },
	})
}

func controlKillUUID(meta *Processor, ctx context.Context, parsed *syntax.Parsed, params ParamMap, cap auth.ControlCap, idExpr syntax.Expr, what, adminMsg dberr.ConstMsg) (uuid.UUID, authz.Principal, []authz.RoleName, error) {
	roles, err := meta.auth.controlAdmin(func() (catalog.AuthSnapshot, error) {
		return meta.auth.liveSnapshot(ctx)
	}, cap, adminMsg)
	if err != nil {
		return uuid.UUID{}, authz.Principal{}, nil, err
	}
	bound, paramTable, err := bind.BindKillUUID(parsed, idExpr, what)
	if err != nil {
		return uuid.UUID{}, authz.Principal{}, nil, err
	}
	values, err := namedParams(params, paramTable)
	if err != nil {
		return uuid.UUID{}, authz.Principal{}, nil, err
	}
	req := newRequest(ctx, tenant.Key{})
	env := &bind.Env{Params: values, Now: meta.now().Truncate(time.Microsecond), IDs: meta.lead, Work: req.Transaction(nil).Statement()}
	u, err := bind.KillUUIDValue(bound, env, what)
	if err != nil {
		return uuid.UUID{}, authz.Principal{}, nil, err
	}
	return u, cap.Principal(), slices.Clone(roles), nil
}

func controlDiskFullPolicy(class bind.DiskFullClass) commitrequest.DiskFullPolicy {
	if class == bind.DiskFullAdmitClient {
		return commitrequest.DiskFullAdmitClient
	}
	return commitrequest.DiskFullRejectClient
}

// setOutboxPaused runs PAUSE OUTBOX (when pause is true) or RESUME OUTBOX
// (when pause is false) as a transaction of the catalog on p, the processor
// of the Meta Shard, which it runs again after a conflict, and then catches
// every Data Shard up with the catalog version that holds the state. class
// governs DISK_FULL admission and commit policy only.
func (p *Processor) setOutboxPaused(ctx context.Context, pause bool, class bind.DiskFullClass, cap auth.ControlCap, parsed *syntax.Parsed) (ControlResult, error) {
	if err := p.catchUpCatalog(ctx, shardmap.MetaID); err != nil {
		return ControlResult{}, err
	}
	var seen logentry.LSN
	for {
		res, ver, err := p.setOutboxPausedOnce(ctx, pause, class, seen, cap, parsed)
		if c, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, c.last)
			continue
		}
		if err != nil {
			return ControlResult{}, err
		}
		if err := p.router.CatchUpCatalog(ctx, ver, p.allDataShards()...); err != nil {
			return ControlResult{}, err
		}
		return res, nil
	}
}

// setOutboxPausedOnce runs PAUSE OUTBOX or RESUME OUTBOX once, on a snapshot
// at seen or after it. It reads the state of the operational controls, so
// the commit conflicts with a change of it. It returns the result and the
// catalog version that holds the state: the version of the commit, or of
// the snapshot when the state is the one that it asks for.
func (p *Processor) setOutboxPausedOnce(ctx context.Context, pause bool, class bind.DiskFullClass, seen logentry.LSN, cap auth.ControlCap, parsed *syntax.Parsed) (ControlResult, logentry.LSN, error) {
	s, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return ControlResult{}, 0, err
	}
	snapCatalog := s.Catalog().Version()
	tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	if _, err := p.auth.controlAdmin(func() (catalog.AuthSnapshot, error) { return s.Catalog().Auth(s.Scan) }, cap, "OUTBOX pause and resume require the admin role"); err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	state, err := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) }).ControlState()
	if err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	if diskfull.IsFull(p.diskFull) && class == bind.DiskFullRejectClient {
		return ControlResult{}, 0, abort(tx, diskfull.Err(dberr.Sprintf("%s OUTBOX is rejected while disk space is below disk_write_stop_bytes; free disk space before retrying", controlPauseWord(pause))))
	}
	if state.OutboxPaused == pause {
		return ControlResult{}, snapCatalog, tx.Close()
	}
	state.OutboxPaused = pause
	value, err := catalog.EncodeControlState(state)
	if err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	if err := tx.Put(keyspace.ControlStateKey(), value); err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	audits, err := buildBatchAudit(p, []*syntax.Parsed{parsed}, tenant.Key{})
	if err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	ca := &commitAuth{
		principal:  cap.Principal(),
		isCatalog:  true,
		privileges: []idempotency.PrivilegeEntry{idempotency.AdminPrivilege()},
		audits:     audits,
	}
	cr, err := p.commitCatalog(ctx, tx, p.adj.Commit, controlDiskFullPolicy(class), ca, commitEffects{})
	if err != nil {
		return ControlResult{}, 0, err
	}
	return ControlResult{Changed: true}, cr.catalogVersion, nil
}

// dropOutbox runs DROP OUTBOX, the statement parsed with the named
// parameters params, on p, the processor of the Meta Shard, stamping policy
// on the discard request.
func (p *Processor) dropOutbox(ctx context.Context, parsed *syntax.Parsed, params ParamMap, policy commitrequest.DiskFullPolicy, cap auth.ControlCap) (ControlResult, error) {
	if err := p.catchUpCatalog(ctx, shardmap.MetaID); err != nil {
		return ControlResult{}, err
	}
	d, tenantType, roles, err := p.outboxDropOf(ctx, parsed, params, cap)
	if err != nil {
		return ControlResult{}, err
	}
	d.DiskFullPolicy = policy
	auditCtx := context.WithoutCancel(ctx)
	principal := cap.Principal()
	auditRoles := slices.Clone(roles)
	auditDrop := d
	d.OnUnknownDiscard = func(shardID ids.ShardID, count uint64) {
		emitDropOutboxAuditLines(auditCtx, p, parsed, auditDrop, tenantType, []ShardDiscardCount{{ShardID: shardID, Count: count}}, principal, auditRoles)
	}
	counts, err := p.router.DropOutbox(ctx, d)
	emitDropOutboxAuditLines(ctx, p, parsed, auditDrop, tenantType, counts, principal, auditRoles)
	if err != nil {
		return ControlResult{}, err
	}
	var total uint64
	for _, c := range counts {
		total += c.Count
	}
	return ControlResult{Count: total, Changed: total > 0}, nil
}

// outboxDropOf binds the DROP OUTBOX parsed with the named parameters
// params on the last committed state of p, and returns what it discards,
// its resolved tenant type name, and the caller's direct live roles for audit
// logging. A tenant ID that is NULL fails with INVALID_VALUE.
func (p *Processor) outboxDropOf(ctx context.Context, parsed *syntax.Parsed, params ParamMap, cap auth.ControlCap) (OutboxDrop, opt.Val[dberr.Ident], []authz.RoleName, error) {
	s, err := p.confirmedSnapshot(ctx, 0)
	if err != nil {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, err
	}
	q := multiview.NewSingleView(s, nil, newRequest(ctx, tenant.Key{}))
	d, tenantType, roles, err := p.evalOutboxDrop(q, parsed, params, cap)
	if cerr := q.Close(); cerr != nil {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, errors.Join(err, cerr)
	}
	return d, tenantType, roles, err
}

// evalOutboxDrop checks DROP OUTBOX authorization before binding the tenant
// expression or ON target, then binds in the catalog of q and evaluates its
// tenant ID with the named parameters params.
func (p *Processor) evalOutboxDrop(q *multiview.SingleView, parsed *syntax.Parsed, params ParamMap, cap auth.ControlCap) (OutboxDrop, opt.Val[dberr.Ident], []authz.RoleName, error) {
	raw, ok := parsed.Statement.(*syntax.DropOutbox)
	if !ok {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("expected %s, found %s", dberr.IdentOf(statements.DropOutbox), dberr.IdentOf(parsed.Statement.Kind())))
	}
	var roles []authz.RoleName
	var aerr error
	if raw.TenantType == nil {
		roles, aerr = p.auth.controlAdmin(q.AuthSnapshot, cap, "DROP OUTBOX GLOBAL requires the admin role")
	} else {
		roles, aerr = p.auth.controlDropOutboxTenant(q.AuthSnapshot, cap, raw.TenantType, q.Catalog())
	}
	if aerr != nil {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, aerr
	}
	reads := catalog.Get(q.SnapshotLookup)
	st, paramTable, err := bind.BindDropOutbox(parsed, bind.Catalog{Uses: q.Catalog(), Reads: reads, Snapshot: q.SnapshotCatalog()})
	if err != nil {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, err
	}
	values, err := namedParams(params, paramTable)
	if err != nil {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, err
	}
	d := OutboxDrop{To: st.To}
	if st.Target != nil {
		d.Target = opt.Some(st.Target.ID)
	}
	if st.Tenant == nil {
		return d, opt.None[dberr.Ident](), roles, nil
	}
	env := &bind.Env{Params: values, Now: q.Time().Truncate(time.Microsecond), IDs: p.lead, Work: q.Account().Statement()}
	v, err := st.Tenant.Eval(nil, env)
	if err != nil {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, err
	}
	if v.IsNull() {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, dberr.New(reasons.InvalidValue, "the tenant of DROP OUTBOX is NULL; give the ID of a tenant")
	}
	k, err := tenant.Of(st.TenantType, v, "the tenant of DROP OUTBOX")
	if err != nil {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, err
	}
	typeName, err := p.tenantTypeName(k.TypeID())
	if err != nil {
		return OutboxDrop{}, opt.None[dberr.Ident](), nil, err
	}
	id, _ := k.Get()
	d.Tenant = keyspace.ForTenant(k.TypeID(), id)
	d.TenantKey = k
	return d, opt.Some(typeName), roles, nil
}

// allDataShards returns the IDs of the Global Shard and of every other Data
// Shard.
func (p *Processor) allDataShards() []ids.ShardID {
	shards := []ids.ShardID{shardmap.GlobalID}
	for _, sh := range p.router.DataShards() {
		if sh.ID() != shardmap.GlobalID {
			shards = append(shards, sh.ID())
		}
	}
	return shards
}

// pauseTarget is PAUSE or RESUME of a Consumer, a Queue, or a Schedule: the
// kind of the object, its name, and whether it pauses (true) or resumes
// (false).
type pauseTarget struct {
	object syntax.ControlObject
	name   *syntax.ObjectName
	pause  bool
}

// setPaused runs t as a transaction of the catalog on p, the processor of
// the Meta Shard, which it runs again after a conflict, and then catches the
// Data Shards of the object up with the catalog version that holds the
// state. class governs DISK_FULL admission and commit policy only.
func (p *Processor) setPaused(ctx context.Context, t pauseTarget, class bind.DiskFullClass, cap auth.ControlCap, parsed *syntax.Parsed) (ControlResult, error) {
	if err := p.catchUpCatalog(ctx, shardmap.MetaID); err != nil {
		return ControlResult{}, err
	}
	var seen logentry.LSN
	for {
		res, shards, ver, err := p.setPausedOnce(ctx, t, class, seen, cap, parsed)
		if c, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, c.last)
			continue
		}
		if err != nil {
			return ControlResult{}, err
		}
		if err := p.router.CatchUpCatalog(ctx, ver, shards...); err != nil {
			return ControlResult{}, err
		}
		return res, nil
	}
}

// setPausedOnce runs t once, on a snapshot at seen or after it. It reads the
// names and the definition of the object, so the commit conflicts with a
// change of them. It returns the result, the Data Shards of the object, and
// the catalog version that holds the state: the version of the commit, or
// of the snapshot when the object is in the state already.
func (p *Processor) setPausedOnce(ctx context.Context, t pauseTarget, class bind.DiskFullClass, seen logentry.LSN, cap auth.ControlCap, parsed *syntax.Parsed) (ControlResult, []ids.ShardID, logentry.LSN, error) {
	s, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return ControlResult{}, nil, 0, err
	}
	snapCatalog := s.Catalog().Version()
	tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	nsName := catalog.PublicName
	if t.name.Schema != nil {
		nsName = t.name.Schema.Name
	}
	if err := p.auth.controlTarget(func() (catalog.AuthSnapshot, error) { return s.Catalog().Auth(s.Scan) }, cap, controlObjectKind(t.object), nsName, t.name.Name.Name); err != nil {
		return ControlResult{}, nil, 0, abort(tx, err)
	}
	d, full, err := controlTarget(catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) }), t)
	if err != nil {
		return ControlResult{}, nil, 0, abort(tx, err)
	}
	pause := t.pause
	var (
		paused   bool
		tenanted bool
		next     func(at ids.EpochMicros) catalog.Descriptor
		// stamped is true when the definition takes the commit time: the
		// paused time of a pause, and the anchor of a RESUME SCHEDULE.
		stamped = pause
	)
	pausedAt := func(at ids.EpochMicros) opt.Val[ids.EpochMicros] {
		if pause {
			return opt.Some(at)
		}
		return opt.None[ids.EpochMicros]()
	}
	switch d := d.(type) {
	case *catalog.Consumer:
		paused = d.PausedAt.IsSome()
		st, found, err := tx.Catalog().Descriptor(d.Stream)
		if err != nil {
			return ControlResult{}, nil, 0, abort(tx, err)
		}
		stream, ok := st.(*catalog.Stream)
		if !found || !ok {
			return ControlResult{}, nil, 0, abort(tx, fmt.Errorf("the consumer %d reads the stream %d, which has no definition of a stream", d.ID, d.Stream))
		}
		tenanted = stream.Schema.HasTenant()
		next = func(at ids.EpochMicros) catalog.Descriptor {
			c := d.Clone()
			c.PausedAt = pausedAt(at)
			return c
		}
	case *catalog.Queue:
		paused, tenanted = d.PausedAt.IsSome(), d.Schema.HasTenant()
		next = func(at ids.EpochMicros) catalog.Descriptor {
			q := d.Clone()
			q.PausedAt = pausedAt(at)
			return q
		}
	case *catalog.Schedule:
		paused, stamped = d.PausedAt.IsSome(), true
		keepAnchor := defectOn(defectResumeKeepsAnchor)
		next = func(at ids.EpochMicros) catalog.Descriptor {
			s := d.Clone()
			s.PausedAt = pausedAt(at)
			if !pause && !keepAnchor {
				s.Anchor = catalog.StampAt(at)
			}
			return s
		}
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Stream:
		kind := controlObjectKind(t.object)
		return ControlResult{}, nil, 0, abort(tx, fmt.Errorf("the name of the %s %d names no definition of a %s", kind, d.Object().ID, kind))
	}
	shards := []ids.ShardID{shardmap.GlobalID}
	if tenanted {
		shards = p.allDataShards()
	}
	if diskfull.IsFull(p.diskFull) && class == bind.DiskFullRejectClient {
		return ControlResult{}, nil, 0, abort(tx, diskfull.Err(dberr.Sprintf("%s %s %s is rejected while disk space is below disk_write_stop_bytes; free disk space before retrying", controlPauseWord(pause), controlObjectWord(t.object), full)))
	}
	if paused == pause {
		return ControlResult{}, shards, snapCatalog, tx.Close()
	}
	if err := putPaused(tx, next, full, stamped); err != nil {
		return ControlResult{}, nil, 0, abort(tx, err)
	}
	audits, err := buildBatchAudit(p, []*syntax.Parsed{parsed}, tenant.Key{})
	if err != nil {
		return ControlResult{}, nil, 0, abort(tx, err)
	}
	nsTarget, found, nerr := tx.Catalog().Name(catalog.NoNamespace, nsName)
	if nerr != nil {
		return ControlResult{}, nil, 0, abort(tx, nerr)
	}
	if !found || nsTarget.Kind != catalog.KindNamespace {
		return ControlResult{}, nil, 0, abort(tx, dberr.Internal(errors.New("control target namespace is missing from catalog")))
	}
	var tk idempotency.PrivilegeTargetKind
	switch controlObjectKind(t.object) {
	case catalog.KindConsumer:
		tk = idempotency.PrivTargetConsumer
	case catalog.KindQueue:
		tk = idempotency.PrivTargetQueue
	case catalog.KindSchedule:
		tk = idempotency.PrivTargetSchedule
	case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindType:
		return ControlResult{}, nil, 0, abort(tx, dberr.Internal(errors.New("control target has an unsupported object kind")))
	}
	privs := []idempotency.PrivilegeEntry{idempotency.ObjectPrivilege(tk, authz.PrivPause, nsTarget.ID, d.Object().ID)}
	ca := &commitAuth{
		principal:  cap.Principal(),
		isCatalog:  true,
		privileges: privs,
		audits:     audits,
	}
	cr, err := p.commitCatalog(ctx, tx, p.adj.Commit, controlDiskFullPolicy(class), ca, commitEffects{})
	if err != nil {
		return ControlResult{}, nil, 0, err
	}
	return ControlResult{Changed: true}, shards, cr.catalogVersion, nil
}

// catalogMutator is the subset of a transaction used by putPaused to read,
// size-check, and write catalog descriptors.
type catalogMutator interface {
	Time() time.Time
	Lookup(key []byte) (value []byte, found bool, err error)
	CatalogBytes() (int64, error)
	Put(key, value []byte) error
	PutOnCommit(key, placeholder []byte, encode func(commitTime time.Time) ([]byte, error)) error
}

// putPaused writes the definition that next gives in tx, after it checks the
// limits of one definition and of the catalog on it, as a DDL statement
// checks a definition that it changes. next gives the definition with the
// time at, in microseconds since the Unix epoch: the paused time of a
// pause, or the anchor of a RESUME SCHEDULE. When stamped is true, the
// definition gets the commit time: until the commit, the transaction holds
// the definition with its own time, which encodes to the same length.
func putPaused(tx catalogMutator, next func(at ids.EpochMicros) catalog.Descriptor, full dberr.Ident, stamped bool) error {
	var at ids.EpochMicros
	if stamped {
		at = ids.EpochMicrosOf(tx.Time())
	}
	def := next(at)
	value, err := catalog.EncodeDescriptor(def)
	if err != nil {
		return err
	}
	if err := catalog.CheckDefinition(def, full, value); err != nil {
		return err
	}
	key := catalog.DescriptorKey(def.Object().ID)
	old, _, err := tx.Lookup(key)
	if err != nil {
		return err
	}
	before, err := tx.CatalogBytes()
	if err != nil {
		return err
	}
	if err := catalog.CheckGrowth(before, before+int64(len(value)-len(old))); err != nil {
		return err
	}
	if !stamped {
		return tx.Put(key, value)
	}
	return tx.PutOnCommit(key, value, func(commitTime time.Time) ([]byte, error) {
		return catalog.EncodeDescriptor(next(ids.EpochMicrosOf(commitTime)))
	})
}

func controlPauseWord(pause bool) dberr.Msg {
	if pause {
		return dberr.Sprintf("PAUSE")
	}
	return dberr.Sprintf("RESUME")
}

func controlObjectWord(obj syntax.ControlObject) dberr.Msg {
	switch obj {
	case syntax.ControlConsumer:
		return dberr.Sprintf("CONSUMER")
	case syntax.ControlQueue:
		return dberr.Sprintf("QUEUE")
	case syntax.ControlSchedule:
		return dberr.Sprintf("SCHEDULE")
	default:
		panic(fmt.Sprintf("unknown control object %d", obj))
	}
}

func controlObjectKind(obj syntax.ControlObject) catalog.ObjectKind {
	switch obj {
	case syntax.ControlConsumer:
		return catalog.KindConsumer
	case syntax.ControlQueue:
		return catalog.KindQueue
	case syntax.ControlSchedule:
		return catalog.KindSchedule
	default:
		panic(fmt.Sprintf("unknown control object %d", obj))
	}
}

// controlTarget returns the definition of the object of t, a Consumer, a
// Queue, or a Schedule, and its name with its namespace, which it reads
// through get. It returns OBJECT_NOT_FOUND when the namespace or the object
// does not exist, also when the name names an object of another kind.
func controlTarget(get catalog.Get, t pauseTarget) (catalog.Descriptor, dberr.Ident, error) {
	ns := catalog.PublicID
	var nsIdent dberr.Ident
	if t.name.Schema != nil {
		nsIdent = dberr.IdentOf(t.name.Schema)
		target, found, err := get.Name(catalog.NoNamespace, t.name.Schema.Name)
		if err != nil {
			return nil, dberr.Ident{}, err
		}
		if !found || target.Kind != catalog.KindNamespace {
			return nil, dberr.Ident{}, catalog.NotFound(catalog.ObjectSchema, nsIdent)
		}
		ns = target.ID
	} else {
		nsIdent = catalog.PublicNameIdent()
	}
	full := dberr.Qualified(nsIdent, dberr.IdentOf(t.name.Name))
	kind := controlObjectKind(t.object)
	target, found, err := get.Name(ns, t.name.Name.Name)
	if err != nil {
		return nil, dberr.Ident{}, err
	}
	if !found || target.Kind != kind {
		return nil, dberr.Ident{}, catalog.NotFoundKind(kind, full)
	}
	d, found, err := get.Descriptor(target.ID)
	if err != nil {
		return nil, dberr.Ident{}, err
	}
	if !found {
		return nil, dberr.Ident{}, fmt.Errorf("the name of the %s %d names no definition of a %s", kind, target.ID, kind)
	}
	switch d.(type) {
	case *catalog.Consumer, *catalog.Queue, *catalog.Schedule:
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Stream:
		return nil, dberr.Ident{}, fmt.Errorf("the name of the %s %d names no definition of a %s", kind, target.ID, kind)
	default:
		return nil, dberr.Ident{}, fmt.Errorf("the name of the %s %d names no definition of a %s", kind, target.ID, kind)
	}
	if d.Object().Kind != kind {
		return nil, dberr.Ident{}, fmt.Errorf("the name of the %s %d names no definition of a %s", kind, target.ID, kind)
	}
	return d, full, nil
}
