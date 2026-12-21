package queryprocessor

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/stepbind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Step is one statement of a batch: its SQL, its named parameters, its
// step-bound parameters from earlier steps, the condition on its count, and
// optional pagination settings.
type Step struct {
	SQL        string
	Params     ParamMap
	StepParams map[string]StepRef
	Assert     Assertion
	PageSize   uint32
	PageToken  string
}

// TxMeta describes metadata about a batch that ran.
type TxMeta struct {
	DDL            bool
	CatalogVersion logentry.LSN
}

func (p *Processor) ExecuteTx(ctx context.Context, tn tenant.Key, steps []Step, fit func([]exec.Result) error, key *Idempotency) ([]exec.Result, error) {
	results, _, err := p.ExecuteBatch(ctx, Batch{Tenant: tn, Steps: steps, Fit: fit, Key: key})
	return results, err
}

func (p *Processor) ExecuteCatalogTx(ctx context.Context, steps []Step, fit func([]exec.Result) error, key *Idempotency) ([]exec.Result, TxMeta, error) {
	return p.ExecuteBatch(ctx, Batch{Steps: steps, Fit: fit, Key: key, Catalog: true})
}

// Batch is a batch transaction: its statements, which run in their order.
type Batch struct {
	Tenant   tenant.Key
	Steps    []Step
	Fit      func([]exec.Result) error
	Key      *Idempotency
	Catalog  bool
	ReadOnly bool
	DryRun   bool
	Fence    fencetoken.Digest
}

// ExecuteBatch runs the batch b as one transaction and returns its results.
func (p *Processor) ExecuteBatch(ctx context.Context, b Batch) ([]exec.Result, TxMeta, error) {
	tn, steps, fit, key := b.Tenant, b.Steps, b.Fit, b.Key
	rpc := statements.RpcExecuteTx
	if b.Catalog {
		rpc = statements.RpcExecuteCatalogTx
	}
	parsed := make([]*syntax.Parsed, len(steps))
	pages := make([]exec.PageRequest, len(steps))
	for i, s := range steps {
		ps, err := parseStep(s, rpc, tn)
		if err == nil && b.ReadOnly {
			err = readOnlyStatement(ps)
		}
		if err == nil {
			err = checkPageStatement(ps, s.PageSize, s.PageToken)
		}
		if err != nil {
			return nil, TxMeta{}, AtStep(i, err)
		}
		if s.PageSize > 0 {
			pages[i] = exec.PageRequest{Size: s.PageSize, Token: s.PageToken}
		}
		parsed[i] = ps
	}
	if err := checkFencePlace(parsed, b.Fence); err != nil {
		return nil, TxMeta{}, err
	}
	hasDDL := b.Catalog
	var target Shard
	targetShard := shardmap.GlobalID
	if hasDDL {
		targetShard = shardmap.MetaID
		if p.multiShard {
			target = p.router.Meta()
		}
	} else if id, ok := tn.Get(); ok {
		sh, err := p.router.ShardForTenant(tn.TypeID(), id)
		if err != nil {
			return nil, TxMeta{}, err
		}
		target = sh
		targetShard = sh.ID()
	} else if p.multiShard {
		target = p.router.Global()
	}
	br := &batchRun{parsed: parsed, pages: pages, steps: steps, fit: fit, readOnly: b.ReadOnly, dryRun: b.DryRun, fence: b.Fence}
	if target != nil {
		if sp, ok := target.Processor(); ok && sp != p {
			return sp.executeTxLocal(ctx, tn, br, hasDDL, targetShard, key)
		}
	}
	return p.executeTxLocal(ctx, tn, br, hasDDL, targetShard, key)
}

func (p *Processor) executeTxLocal(ctx context.Context, tn tenant.Key, b *batchRun, hasDDL bool, targetShard ids.ShardID, key *Idempotency) ([]exec.Result, TxMeta, error) {
	if err := p.slots.Begin(kindBatch); err != nil {
		return nil, TxMeta{}, err
	}
	defer p.slots.End(kindBatch)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return nil, TxMeta{}, err
	}
	b.req = newRequest(ctx, tn)
	b.plans = p.plans
	if b.readOnly || b.dryRun {
		results, ver, err := p.runUncommitted(ctx, b)
		if err != nil {
			return nil, TxMeta{}, err
		}
		return results, TxMeta{DDL: hasDDL, CatalogVersion: ver}, nil
	}
	if key != nil {
		k, err := idempotency.RecordKey(tn, key.Key)
		if err != nil {
			return nil, TxMeta{}, err
		}
		release, err := p.inProgress.Acquire(ctx, k, nil)
		if err != nil {
			return nil, TxMeta{}, err
		}
		defer release()
		kind := idempotency.RecordOfExecuteTx
		if hasDDL {
			kind = idempotency.RecordOfExecuteCatalogTx
		}
		b.key = &keyOfBatch{Idempotency: *key, record: k, kind: kind, fence: b.fence}
	}
	results, err := p.runBatch(ctx, b)
	if err != nil {
		return nil, TxMeta{}, err
	}
	meta := TxMeta{DDL: hasDDL, CatalogVersion: b.catalogVersion}
	if b.key != nil && b.key.replayed {
		return nil, meta, nil
	}
	p.metrics.TxCommitted(kindBatch)
	if b.key != nil {
		p.records.Change(1, b.key.size)
		if b.key.replaced > 0 {
			p.records.Change(-1, -b.key.replaced)
		}
	}
	return results, meta, nil
}

type batchRun struct {
	req              *account.Request
	parsed           []*syntax.Parsed
	pages            []exec.PageRequest
	steps            []Step
	fit              func([]exec.Result) error
	plans            *plancache.Cache
	reuse            []reusedPlan
	conflicted       []txn.Required
	limited          bool
	read             txn.Conflicted
	runs             int
	took             time.Duration
	seen             logentry.LSN
	key              *keyOfBatch
	catalogVersion   logentry.LSN
	usesShared       bool
	readOnly, dryRun bool
	fence            fencetoken.Digest
}

func (b *batchRun) page(i int) exec.PageRequest {
	if i < len(b.pages) {
		return b.pages[i]
	}
	return exec.PageRequest{}
}

func (p *Processor) runUncommitted(ctx context.Context, b *batchRun) ([]exec.Result, logentry.LSN, error) {
	s, err := p.sharedRefs.TenantSnapshot(ctx, b.req.Tenant(), 0)
	if err != nil {
		return nil, 0, err
	}
	var shared *snapshots.Handle
	if p.sharedRefs.IsTenantShard() {
		s, shared, err = p.sharedRefs.Align(ctx, b.req.Tenant(), s, 0, func(sn *snapshots.Handle) (bool, error) {
			return sharedrefs.BatchReferences(b.parsed, sn)
		})
		if err != nil {
			return nil, 0, err
		}
	}
	ver := s.Catalog().Version()
	lead := &uncommittedLeader{ids: p.objIDs, state: s, numbers: map[string]uint64{}}
	var tx *txn.Tx
	if shared == nil {
		tx = txn.New(s, lead, b.req)
	} else {
		tx = txn.NewWithShared(s, shared, lead, b.req)
	}
	if b.readOnly {
		tx.ReadOnly()
	}
	first, _, err := p.admitBatch(tx, b)
	if err != nil {
		return nil, 0, abort(tx, err)
	}
	results, err := runSteps(tx, b, p.lead, errDryRunDeferred, first)
	if err = abort(tx, err); err != nil {
		return nil, 0, err
	}
	return results, ver, nil
}

type uncommittedLeader struct {
	ids     ObjectIDAllocator
	state   *snapshots.Handle
	numbers map[string]uint64
}

func (l *uncommittedLeader) NewObjectID() (uint64, error) { return l.ids.NewObjectID() }

func (l *uncommittedLeader) TakeNumber(_ context.Context, m commitrequest.Mark, limit, floor uint64, _ logentry.LSN) (uint64, error) {
	n, err := l.number(m.Key)
	if n = max(n, floor); err != nil || n >= limit {
		return 0, err
	}
	l.numbers[string(m.Key)] = n + 1
	return n + 1, nil
}

func (l *uncommittedLeader) TakeNumbersIfMatch(_ context.Context, takes []commitrequest.CounterTake, _ logentry.LSN) (commitrequest.CounterTakeOutcome, error) {
	base := make(map[string]uint64, len(takes))
	for _, tk := range takes {
		k := string(tk.Mark.Key)
		if _, ok := base[k]; ok {
			continue
		}
		n, err := l.number(tk.Mark.Key)
		if err != nil {
			return nil, err
		}
		base[k] = n
	}
	outcome := commitrequest.SimulateCounterTakes(takes, base, commitrequest.UseTakeLimit)
	if matched, ok := outcome.(commitrequest.CounterTakesMatched); ok {
		for k, n := range matched.Values {
			l.numbers[k] = max(l.numbers[k], n)
		}
	}
	return outcome, nil
}

func (l *uncommittedLeader) number(key []byte) (uint64, error) {
	if n, ok := l.numbers[string(key)]; ok {
		return n, nil
	}
	value, found, err := l.state.Get(key)
	if err != nil || !found {
		return 0, err
	}
	if kind, ok := keys.KindOf(key); ok && kind == keys.RowIdCounter {
		return codec.DecodeRowIDCounter(value)
	}
	return codec.DecodeCounter(value)
}

var errDryRunDeferred = dberr.New(reasons.InvalidRequest, "RETURNING of EMIT, of INSERT INTO dead_letters(), or of TRIGGER SCHEDULE in a dry run cannot read _seq, _emitted_at, _visible_at, _dead_lettered_at, _caused_by, or _scheduled_at without AT, whose values the commit gives, and a dry run does not commit; leave them out of RETURNING")

func readOnlyStatement(parsed *syntax.Parsed) error {
	stmt := parsed.Statement
	if ex, ok := stmt.(*syntax.Explain); ok {
		stmt = ex.Statement
	}
	if stmt.Kind() == statements.Select {
		return nil
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a read-only transaction cannot run %s; it runs only SELECT and EXPLAIN of a SELECT", dberr.IdentOf(parsed.Statement.Kind())))
}

func (p *Processor) runConcurrent(ctx context.Context, b *batchRun) ([]exec.Result, error) {
	s, err := p.sharedRefs.TenantSnapshot(ctx, b.req.Tenant(), b.seen)
	if err != nil {
		return nil, err
	}
	var shared *snapshots.Handle
	if p.sharedRefs.IsTenantShard() {
		s, shared, err = p.sharedRefs.Align(ctx, b.req.Tenant(), s, b.seen, func(sn *snapshots.Handle) (bool, error) {
			return sharedrefs.BatchReferences(b.parsed, sn)
		})
		if err != nil {
			return nil, err
		}
		if shared != nil {
			b.usesShared = true
		}
	}
	snapCatalog := s.Catalog().Version()
	tx := p.newTxWithShared(s, shared, b.req)
	first, done, err := p.admitBatch(tx, b)
	if done || err != nil {
		if done && err == nil {
			b.catalogVersion = snapCatalog
		}
		return nil, abort(tx, err)
	}
	if b.runs > 0 {
		if err := p.again(s, *b); err != nil {
			return nil, abort(tx, err)
		}
	}
	b.runs++
	start := p.wall.Now()
	results, err := run(tx, b, p.lead, first)
	b.took = p.wall.Now().Sub(start)
	if d, ok := errors.AsType[commitrequest.CounterDeleted](err); ok {
		b.conflicted, b.limited, b.seen, b.read = tx.Preconditions(), false, max(b.seen, d.Deleted), txn.Conflicted{}
		return nil, abort(tx, conflictError{last: d.Deleted, reason: commitrequest.Conflict})
	}
	if err != nil {
		return nil, abort(tx, err)
	}
	p.hold()
	if p.multiShard && p.shardID != "" && p.shardID != shardmap.MetaID && !tx.WroteNothing() {
		if err := p.catchUpCatalog(ctx, p.shardID); err != nil {
			return nil, abort(tx, err)
		}
	}
	ver, committed, err := p.commitCatalog(ctx, tx, p.committer.Commit)
	if err != nil {
		if c, ok := errors.AsType[conflictError](err); ok {
			b.conflicted = tx.Preconditions()
			b.limited = errors.Is(err, errHistoryLimit)
			b.seen = c.last
			b.read = c.read
		}
		return nil, err
	}
	if committed {
		b.catalogVersion = ver
	} else {
		b.catalogVersion = snapCatalog
	}
	return results, nil
}

func (p *Processor) runAlone(ctx context.Context, b batchRun) ([]exec.Result, error) {
	return p.runAloneBatch(ctx, &b)
}

func (p *Processor) runAloneBatch(ctx context.Context, b *batchRun) ([]exec.Result, error) {
	for {
		if p.sharedRefs.IsTenantShard() && b.usesShared {
			if err := p.catchUpCatalog(ctx, p.shardID, shardmap.GlobalID); err != nil {
				return nil, err
			}
		} else if p.multiShard && p.shardID != "" && p.shardID != shardmap.MetaID {
			if err := p.catchUpCatalog(ctx, p.shardID); err != nil {
				return nil, err
			}
		}
		confirmed, err := p.readLSN(ctx)
		if err != nil {
			return nil, err
		}
		var shared *snapshots.Handle
		if p.sharedRefs.IsTenantShard() {
			if b.usesShared {
				if shared, err = p.sharedRefs.OpenRefSnapshot(ctx); err != nil {
					return nil, err
				}
			}
			if err := p.barrier.WaitRefTickets(ctx, sharedrefs.RefTenant(b.req.Tenant())); err != nil {
				return nil, errors.Join(err, snapshots.CloseIfOpen(shared))
			}
		}
		alone, err := p.serial.Alone(ctx)
		if err != nil {
			return nil, errors.Join(err, snapshots.CloseIfOpen(shared))
		}
		s, err := p.snapshot(ctx, max(confirmed, alone.LSN()), true)
		if err != nil {
			alone.End()
			return nil, errors.Join(err, snapshots.CloseIfOpen(shared))
		}
		if p.sharedRefs.IsTenantShard() {
			need, nerr := sharedrefs.BatchReferences(b.parsed, s)
			if nerr != nil {
				alone.End()
				return nil, errors.Join(nerr, s.Close(), snapshots.CloseIfOpen(shared))
			}
			if need && shared == nil {
				b.usesShared = true
				alone.End()
				if err := s.Close(); err != nil {
					return nil, err
				}
				continue
			}
			if !need && shared != nil {
				if err := shared.Close(); err != nil {
					alone.End()
					return nil, errors.Join(err, s.Close())
				}
				shared = nil
			}
			if need {
				if shared.CatalogVersion() != s.CatalogVersion() {
					target := max(s.CatalogVersion(), shared.CatalogVersion())
					cerr := errors.Join(s.Close(), shared.Close())
					alone.End()
					if cerr != nil {
						return nil, cerr
					}
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					if err := p.router.CatchUpCatalog(ctx, target, p.shardID, shardmap.GlobalID); err != nil {
						return nil, err
					}
					continue
				}
			}
		}
		defer alone.End()
		snapCatalog := s.Catalog().Version()
		var tx *txn.Tx
		if shared != nil {
			tx = txn.NewWithShared(s, shared, p.txLeader(alone), b.req)
		} else {
			tx = txn.New(s, p.txLeader(alone), b.req)
		}
		first, done, err := p.admitBatch(tx, b)
		if done || err != nil {
			if done && err == nil {
				b.catalogVersion = snapCatalog
			}
			return nil, abort(tx, err)
		}
		if err := p.again(s, *b); err != nil {
			return nil, abort(tx, err)
		}
		results, err := run(tx, b, p.lead, first)
		if err != nil {
			return nil, abort(tx, err)
		}
		sent := false
		send := func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if sent {
				return p.committer.Commit(ctx, req)
			}
			sent = true
			return alone.Commit(ctx, req)
		}
		ver, committed, err := p.commitCatalog(ctx, tx, send)
		if err != nil {
			if c, ok := errors.AsType[conflictError](err); ok {
				b.conflicted = tx.Preconditions()
				b.limited = errors.Is(err, errHistoryLimit)
				b.seen = c.last
				b.read = c.read
			}
			return nil, err
		}
		if committed {
			b.catalogVersion = ver
		} else {
			b.catalogVersion = snapCatalog
		}
		return results, nil
	}
}

func run(tx *txn.Tx, b *batchRun, lead exec.Leader, first *exec.Result) ([]exec.Result, error) {
	results, err := runSteps(tx, b, lead, nil, first)
	if err != nil {
		return nil, err
	}
	tx.Finish(func(f commitrequest.Finalized) error { return complete(results, f, b.fit) })
	if b.key != nil {
		response, err := b.key.Response()
		if err != nil {
			return nil, err
		}
		txAcct := tx.Account()
		accounted := len(response)
		completed := func() ([]byte, error) {
			return idempotency.FinalizeResponse(txAcct, b.key.record, b.key.fence, &accounted, &b.key.size, b.key.Response)
		}
		if err := tx.Record(idempotency.RecordMark(b.key.record, b.key.kind, b.key.fence, b.key.Hash, b.key.TTL, response), completed); err != nil {
			return nil, err
		}
		b.key.size = idempotency.RecordSize(b.key.record, response, b.key.fence)
	}
	return results, nil
}

func newStepBinder(steps []Step) *stepbind.Resolver {
	refs := make([]map[string]StepRef, len(steps))
	for i, s := range steps {
		refs[i] = s.StepParams
	}
	return stepbind.New(refs)
}

func runSteps(tx *txn.Tx, b *batchRun, lead exec.Leader, deferred error, first *exec.Result) ([]exec.Result, error) {
	results := make([]exec.Result, len(b.steps))
	if len(b.reuse) != len(b.steps) {
		b.reuse = make([]reusedPlan, len(b.steps))
	}
	binder := newStepBinder(b.steps)
	for i, s := range b.steps {
		if i == 0 && first != nil {
			results[0] = *first
			continue
		}
		res, err := execute(tx, b.plans, i, i, b.parsed[i], s, b.page(i), lead, b.readOnly, deferred, &b.reuse[i], results[:i], binder)
		if err != nil {
			return nil, AtStep(i, err)
		}
		results[i] = res
	}
	if step, err := tx.RunDDLChecks(); err != nil {
		return nil, AtStep(step, err)
	}
	if err := tx.CheckLive(); err != nil {
		return nil, err
	}
	if b.fit != nil {
		if err := b.fit(results); err != nil {
			return nil, err
		}
	}
	return results, nil
}

func complete(out []exec.Result, f commitrequest.Finalized, fit func([]exec.Result) error) error {
	for i, r := range out {
		if r.Complete != nil {
			if err := r.Complete(f.Emits); err != nil {
				return AtStep(i, err)
			}
		}
	}
	if fit != nil {
		return fit(out)
	}
	return nil
}

func execute(tx *txn.Tx, plans *plancache.Cache, stmtNum, stepIndex int, parsed *syntax.Parsed, s Step, page exec.PageRequest, lead exec.Leader, readOnly bool, deferred error, reuse *reusedPlan, results []exec.Result, binder *stepbind.Resolver) (exec.Result, error) {
	if tx.FenceTransition().HasUnfence() {
		return exec.Result{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s runs after UNFENCE TENANT in the transaction; UNFENCE TENANT is the last statement of a transaction", dberr.IdentOf(parsed.Statement.Kind())))
	}
	acct, err := tx.BeginStatement(stmtNum)
	if err != nil {
		return exec.Result{}, err
	}
	cp, err := plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant()), ReadOnly: readOnly, Paginated: page.Size > 0}, reuse)
	if err != nil {
		return exec.Result{}, err
	}
	mergedParams := s.Params
	if len(s.StepParams) > 0 {
		if binder == nil {
			binder = stepbind.New(nil)
		}
		mergedParams, err = binder.Resolve(stepIndex, s.Params, s.StepParams, results, cp.Bound.Params, cp.Bound.Optionals, acct)
		if err != nil {
			return exec.Result{}, err
		}
	}
	resolved, ready, err := s.Assert.resolve(parsed.Statement, cp.Bound.Params, mergedParams)
	if err != nil {
		return exec.Result{}, err
	}
	values, err := boundParamValues(mergedParams)(cp.Bound.Params, cp.Bound.Optionals)
	if err != nil {
		return exec.Result{}, err
	}
	if !ready {
		return exec.Result{}, dberr.Internal(errors.New("the assertion target parameter could not be resolved after parameter validation"))
	}
	pr := prepared{Plan: cp.Bound.Plan, Params: cp.Bound.Params, Values: values, Crossed: cp.Crossed, Filler: cp.Filler}
	if deferred != nil && readsCommitted(pr.Plan) {
		return exec.Result{}, deferred
	}
	if page.Size > 0 {
		page.Fingerprint = exec.QueryFingerprint(parsed, mergedParams, tx.Tenant())
	}
	var runTx exec.Txn = tx
	if pr.Crossed {
		runTx = crossedTx{Tx: tx, tn: pr.Filler}
	}
	res, err := exec.ExecutePage(runTx, acct, pr.Plan, pr.Values, lead, page)
	if err == nil {
		err = tx.CheckLive()
	}
	if err == nil {
		err = resolved.check(res)
	}
	if err != nil {
		return exec.Result{}, err
	}
	return res, nil
}

func readsCommitted(p plan.Plan) bool {
	switch p := p.(type) {
	case *plan.Emit:
		return slices.Contains(p.Deferred, true)
	case *plan.InsertDeadLetters:
		return slices.Contains(p.Deferred, true)
	case *plan.TriggerSchedule:
		return slices.Contains(p.Deferred, true)
	}
	return false
}

func parse(sql string, rpc statements.Rpc, tn tenant.Key, params ParamMap, paginated bool) (*syntax.Parsed, error) {
	return parseCore(sql, rpc, tn, params, nil, paginated)
}

func parseStep(s Step, rpc statements.Rpc, tn tenant.Key) (*syntax.Parsed, error) {
	return parseCore(s.SQL, rpc, tn, s.Params, s.StepParams, s.PageSize > 0)
}

func parseCore(sql string, rpc statements.Rpc, tn tenant.Key, params ParamMap, stepParams map[string]StepRef, paginated bool) (*syntax.Parsed, error) {
	parseOf := syntax.Parse
	if paginated {
		parseOf = syntax.ParseCanonical
	}
	p, perr := parseOf(sql)
	if perr != nil {
		return nil, perr.DBError()
	}
	if err := exec.Check(p, rpc, tn); err != nil {
		return nil, err
	}
	if j := startJobOf(p.Statement); j != nil {
		if err := checkJobRequest(j, p.ParamTokens, tn, params, stepParams); err != nil {
			return nil, err
		}
	}
	return p, nil
}
