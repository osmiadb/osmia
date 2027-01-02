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
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/stepbind"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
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
	// DDL is true when the batch ran DDL or auth statements.
	DDL bool
	// CatalogVersion is the catalog version that the batch made final when
	// it changed the catalog, and otherwise the catalog version of the
	// snapshot of the run that ended the batch.
	CatalogVersion logentry.LSN
	// Watermark is the opaque encoded causal watermark for a data batch, or
	// empty for a catalog batch.
	Watermark string
	// Stamp is the signed ASCII ordering stamp for a data batch, or empty for
	// a catalog batch.
	Stamp string
}

// ExecuteTx runs steps as one batch transaction with the tenant ID tn, or
// with none for the zero ID, and returns the result of each step, in the
// order of steps. It returns after the State Machine applied the entry of the
// batch, so a later transaction reads its writes. When a step fails, or its
// count does not meet its assertion, the batch commits nothing, and ExecuteTx
// returns the error alone, with the index of the step in the metadata.
//
// When fit is not nil, ExecuteTx calls it with the results after the last
// step and before the commit. When fit fails, the batch commits nothing, and
// ExecuteTx returns the error of fit.
//
// ExecuteTx parses and checks every step before it takes its snapshot. Then
// it runs the batch at the same time as the other batches. When the batch
// conflicts, it runs the batch again from a new snapshot, and returns the
// results of the run that commits. A short batch that conflicts in each of
// its runs at the same time as the others then runs alone, so it commits;
// a long one fails with TX_CONFLICT. A precondition of a run that conflicted
// that does not hold on the next snapshot fails the batch with its error,
// and the batch does not run again: a schema change, such as a drop of a
// table that the batch wrote, is not a conflict.
//
// When key is not nil, the batch has an idempotency key. ExecuteTx first
// waits until no other transaction with the key is in progress. Each run
// reads the record of the key before its steps. When the record is valid,
// the run ends there: ExecuteTx gives the first response to key.Replay when
// the record holds the same request, fails with IDEMPOTENCY_KEY_REUSED when
// it holds another one, and returns no result either way. Otherwise the
// commit of the run writes the record, with the response of key.Response.
func (p *Processor) ExecuteTx(ctx context.Context, tn tenant.Key, steps []Step, fit func([]exec.Result) error, key *Idempotency) ([]exec.Result, error) {
	results, _, err := p.ExecuteBatch(ctx, Batch{Tenant: tn, Steps: steps, Fit: fit, Key: key, Auth: DataBatch(internalcap.MintLoopbackDataTx())})
	return results, err
}

// ExecuteCatalogTx runs steps, which are DDL and statements of
// authentication, as one transaction of the catalog on the Meta Shard, as
// ExecuteTx runs the steps of a batch, and returns TxMeta alongside the
// results of the steps.
func (p *Processor) ExecuteCatalogTx(ctx context.Context, steps []Step, fit func([]exec.Result) error, key *Idempotency) ([]exec.Result, TxMeta, error) {
	return p.ExecuteBatch(ctx, Batch{Steps: steps, Fit: fit, Key: key, Auth: CatalogBatch(internalcap.MintLoopbackCatalogTx())})
}

// BatchAuth authorizes a Batch as either a data transaction or a catalog
// transaction on the Meta Shard. A nil BatchAuth fails closed with INTERNAL.
type BatchAuth interface {
	checkBatchAuth(tn tenant.Key) error
	isCatalog() bool
	dataCap() (auth.DataTxCap, bool)
	principal() authz.Principal
	stmtAuthFor(ctx context.Context, a authorizer, tx *txn.Tx, kind statements.Kind) (stmtAuth, error)
}

type dataBatchAuth struct{ cap auth.DataTxCap }
type catalogBatchAuth struct{ cap auth.CatalogTxCap }

func (a dataBatchAuth) checkBatchAuth(tn tenant.Key) error { return a.cap.CheckTenant(tn) }
func (dataBatchAuth) isCatalog() bool                      { return false }
func (a dataBatchAuth) dataCap() (auth.DataTxCap, bool)    { return a.cap, true }
func (a dataBatchAuth) principal() authz.Principal         { return a.cap.Principal() }
func (a dataBatchAuth) stmtAuthFor(_ context.Context, _ authorizer, _ *txn.Tx, _ statements.Kind) (stmtAuth, error) {
	if a.cap.Principal().IsLoopback() {
		return loopbackAuth{}, nil
	}
	return preauthorizedBatchAuth{}, nil
}

func (a catalogBatchAuth) checkBatchAuth(tenant.Key) error { return a.cap.Check() }
func (catalogBatchAuth) isCatalog() bool                   { return true }
func (catalogBatchAuth) dataCap() (auth.DataTxCap, bool)   { return auth.DataTxCap{}, false }
func (a catalogBatchAuth) principal() authz.Principal      { return a.cap.Principal() }
func (a catalogBatchAuth) stmtAuthFor(ctx context.Context, az authorizer, tx *txn.Tx, kind statements.Kind) (stmtAuth, error) {
	return az.catalogAuth(ctx, tx, a.cap, kind)
}

// DataBatch authorizes a data batch transaction with c.
func DataBatch(c auth.DataTxCap) BatchAuth { return dataBatchAuth{cap: c} }

// CatalogBatch authorizes a catalog batch transaction on the Meta Shard with c.
func CatalogBatch(c auth.CatalogTxCap) BatchAuth { return catalogBatchAuth{cap: c} }

// Batch is a batch transaction: its statements, which run in their order.
// A batch with ReadOnly or DryRun, or a data batch whose statements all only
// read (SELECT or EXPLAIN), has no Key: the server refuses a key on it, as
// such a batch commits nothing that a record could replay.
type Batch struct {
	// Tenant is the tenant ID of the batch, or the zero ID for none.
	Tenant tenant.Key
	Steps  []Step
	// Fit, when it is not nil, checks the results after the last statement
	// and before the commit. When the batch has surviving deferred RETURNING
	// rows, the commit completes those results with the values assigned to the
	// events and calls Fit again with them. When Fit fails, the batch commits
	// nothing.
	Fit func([]exec.Result) error
	// PreCommitOnce, when it is not nil, runs at most once per ExecuteBatch
	// RPC after Fit succeeds and before commit across concurrent and serial
	// retry attempts. It is never called inside EmitCompletion.
	PreCommitOnce func() error
	// Key is the idempotency key of the batch, or nil.
	Key *Idempotency
	// ReadOnly is true for a batch that only reads one snapshot: each of
	// its statements is SELECT or EXPLAIN of a SELECT. It records no read,
	// so it never conflicts, and it sends nothing to the Journal.
	ReadOnly bool
	// DryRun is true for a batch that runs every statement on the last
	// committed state, with all their checks, and then drops its writes:
	// it sends nothing to the Journal.
	DryRun bool
	// Fence is the digest of the fence_token of the request, or the zero
	// Digest when it has none. A batch of a tenant passes the fence of the
	// tenant with it.
	Fence fencetoken.Digest
	// MinWatermark is the optional raw min_watermark token validated after
	// scope, fence, and idempotency replay checks.
	MinWatermark string
	// AfterStamp is the optional raw after_stamp token validated after scope,
	// fence, and idempotency replay checks, raising the commit's MinCommitTime.
	AfterStamp string
	// SetWatermark, when non-nil, receives the candidate or final encoded
	// watermark before Fit runs.
	SetWatermark func(string)
	// Auth selects whether the batch runs as a data or catalog transaction
	// and carries the matching capability.
	Auth BatchAuth
}

// ExecuteBatch runs the batch b as one transaction, as ExecuteTx runs its
// statements, and returns its results.
func (p *Processor) ExecuteBatch(ctx context.Context, b Batch) ([]exec.Result, TxMeta, error) {
	if b.Auth == nil {
		return nil, TxMeta{}, dberr.Internal(errors.New("batch authorization is missing"))
	}
	if err := b.Auth.checkBatchAuth(b.Tenant); err != nil {
		return nil, TxMeta{}, err
	}
	hasDDL := b.Auth.isCatalog()
	if b.AfterStamp != "" {
		switch {
		case hasDDL:
			return nil, TxMeta{}, dberr.New(reasons.InvalidRequest, "after_stamp is not supported for catalog transactions")
		case b.ReadOnly:
			return nil, TxMeta{}, dberr.New(reasons.InvalidRequest, "the field read_only of ExecuteTxRequest is set with after_stamp; a read-only transaction commits nothing, so leave out after_stamp")
		case b.DryRun:
			return nil, TxMeta{}, dberr.New(reasons.InvalidRequest, "the field dry_run of ExecuteTxRequest is set with after_stamp; a dry-run transaction commits nothing, so leave out after_stamp")
		}
	}
	tn, steps, fit, key := b.Tenant, b.Steps, b.Fit, b.Key
	rpc := statements.RpcExecuteTx
	if hasDDL {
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
	if !hasDDL && !b.ReadOnly && !b.DryRun && key != nil {
		if err := keyedQueryOnlyError(parsed); err != nil {
			return nil, TxMeta{}, err
		}
	}
	if err := checkFencePlace(parsed, b.Fence); err != nil {
		return nil, TxMeta{}, err
	}
	var fenceCaller func() (keyspace.FenceCaller, error)
	if _, hasTenant := tn.Get(); hasTenant {
		fenceCaller = func() (keyspace.FenceCaller, error) {
			dc, ok := b.Auth.dataCap()
			if !ok {
				return keyspace.FenceCaller{}, dberr.Internal(errors.New("tenant fence requires a data transaction capability"))
			}
			return interactive.FenceCallerOf(dc)
		}
	}
	var target Shard
	targetShard := shardmap.GlobalID
	if hasDDL {
		targetShard = shardmap.MetaID
		if p.sharedRefs.IsMultiShard() {
			target = p.router.Meta()
		}
	} else if id, ok := tn.Get(); ok {
		sh, err := p.router.ShardForTenant(tn.TypeID(), id)
		if err != nil {
			return nil, TxMeta{}, err
		}
		target = sh
		targetShard = sh.ID()
	} else if p.sharedRefs.IsMultiShard() {
		target = p.router.Global()
	}
	br := &batchRun{
		parsed: parsed, pages: pages, steps: steps, fit: fit, preCommitOnce: b.PreCommitOnce, hasDDL: hasDDL,
		readOnly: b.ReadOnly, dryRun: b.DryRun, fence: b.Fence, fenceCaller: fenceCaller,
		minWatermark: b.MinWatermark, afterStamp: b.AfterStamp, setWatermark: b.SetWatermark,
		auth: b.Auth,
	}
	if target != nil {
		if sp, ok := target.Processor(); ok && sp != p {
			return sp.executeTxLocal(ctx, tn, br, hasDDL, targetShard, key)
		}
	}
	return p.executeTxLocal(ctx, tn, br, hasDDL, targetShard, key)
}

func (p *Processor) executeTxLocal(ctx context.Context, tn tenant.Key, b *batchRun, hasDDL bool, targetShard ids.ShardID, key *Idempotency) (results []exec.Result, meta TxMeta, retErr error) {
	ctx, h, err := registerInFlight(p, ctx, inflight.KindBatchTx, b.auth.principal(), tn, requestTag(ctx), p.now(), initialShape(b.parsed))
	if err != nil {
		return nil, TxMeta{}, err
	}
	defer func() {
		retErr = finalizeInFlight(h, retErr)
		h.Close()
	}()
	if err := p.slots.Begin(slotgate.KindBatch); err != nil {
		return nil, TxMeta{}, err
	}
	defer p.slots.End(slotgate.KindBatch)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return nil, TxMeta{}, err
	}
	if !hasDDL {
		dh, err := requireDatabaseID(p.router)
		if err != nil {
			return nil, TxMeta{}, err
		}
		b.dbHist = dh
	}
	b.req = newRequest(ctx, tn)
	b.plans = p.plans
	if b.readOnly || b.dryRun {
		results, ver, err := p.runUncommitted(ctx, b, targetShard)
		if !b.dryRun {
			b.tenant.finishBatch(p.stats, tn, err)
		}
		if err != nil {
			return nil, TxMeta{}, err
		}
		return results, TxMeta{DDL: hasDDL, CatalogVersion: ver, Watermark: b.watermark, Stamp: b.stamp}, nil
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
	results, err = p.runBatch(ctx, b, targetShard)
	if !hasDDL {
		b.tenant.finishBatch(p.stats, tn, err)
	}
	if err != nil {
		return nil, TxMeta{}, err
	}
	meta = TxMeta{DDL: hasDDL, CatalogVersion: b.catalogVersion, Watermark: b.watermark, Stamp: b.stamp}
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

// batchRun is a batch that ExecuteTx runs: the account of its request, its
// steps, the steps parsed, and the check of its results before the commit,
// or nil. The transaction of a run knows each statement by its index, so
// the first read that conflicted belongs to the first statement that met a
// conflict.
type batchRun struct {
	req           *account.Request
	parsed        []*syntax.Parsed
	pages         []exec.PageRequest
	steps         []Step
	fit           func([]exec.Result) error
	preCommitOnce func() error
	preCommitDone bool
	dbHist        ids.DatabaseHistory
	// plans is the cache of plans of the Processor that runs the batch,
	// and reuse holds the plan of each step in the last run, which a run
	// on the same catalog version takes again.
	plans *plancache.Cache
	reuse []reusedPlan
	// conflicted holds the preconditions of the run that conflicted, which
	// the next run checks before it runs the batch again.
	conflicted []txn.Required
	// limited is true when the run that conflicted did so because the
	// history of the Adjudicator dropped an entry after its snapshot for its
	// age or at its limit.
	limited bool
	// read is the read of the run that conflicted that a commit after its
	// snapshot wrote into, or the zero Conflicted when the run conflicted on
	// no read.
	read txn.Conflicted
	// runs is the number of the runs at the same time as the other batches.
	runs int
	// took is the wall time of the statements of the last of those runs.
	took time.Duration
	// seatWait is the heavy-statement seat wait time accumulated during the
	// same interval as took in the last of those runs.
	seatWait time.Duration
	// seen is the LSN of the last entry when the last run conflicted. The
	// next run reads the state at seen or after it.
	seen logentry.LSN
	// key is the idempotency key of the batch, or nil.
	key *keyOfBatch
	// catalogVersion holds Meta's committed catalog version observed or
	// produced by the batch run.
	catalogVersion logentry.LSN
	// usesShared is true when a run detected that a statement in the batch
	// references a SHARED table.
	usesShared bool
	// hasDDL is true when the batch is an ExecuteCatalogTx, and diskFull
	// accumulates bound statement classifications across the batch.
	hasDDL   bool
	diskFull diskfull.TxSummary
	// readOnly and dryRun are the ReadOnly and DryRun of the Batch, fence
	// its Fence, and fenceCaller the lazy resolver for the validated caller
	// identity of FENCE TENANT.
	readOnly, dryRun     bool
	fence                fencetoken.Digest
	fenceCaller          func() (keyspace.FenceCaller, error)
	minWatermark         string
	afterStamp           string
	afterStampChecked    bool
	afterStampVal        opt.Val[ids.Stamp]
	setWatermark         func(string)
	watermark            string
	stamp                string
	wmChecked            bool
	minLSN               logentry.LSN
	minCatVer            logentry.LSN
	auth                 BatchAuth
	prebound             []preboundStep
	preboundVersion      logentry.LSN
	privs                []idempotency.PrivilegeEntry
	nonLifecycle         bool
	killedJobs           []killedJobEntry
	stoppedCrossJobs     []stoppedCrossJob
	pendingStopCrossJobs []ids.JobID
	committed            bool
	tenant               tenantTxAccum
}

// page returns the page of the step i of b.
func (b *batchRun) page(i int) exec.PageRequest {
	if i < len(b.pages) {
		return b.pages[i]
	}
	return exec.PageRequest{}
}

// runUncommitted runs the batch b of a read-only batch or of a dry run once,
// on the last committed state, and commits nothing: it closes its
// transaction, which drops its writes, and sends nothing to the Journal. It
// returns the results of the steps and the catalog version of the
// snapshot. A read-only batch records no read. A dry run runs every check
// of the statements, and the checks of the end of a transaction of the
// catalog, as a commit would.
func (p *Processor) runUncommitted(ctx context.Context, b *batchRun, targetShard ids.ShardID) ([]exec.Result, logentry.LSN, error) {
	for {
		s, err := p.sharedRefs.TenantSnapshot(ctx, b.req.Tenant(), b.minLSN)
		if err != nil {
			return nil, 0, err
		}
		var shared *snapshots.Handle
		if p.sharedRefs.IsTenantShard() {
			s, shared, err = p.sharedRefs.Align(ctx, b.req.Tenant(), s, b.minLSN, func(sn *snapshots.Handle) (bool, error) {
				return sharedrefs.BatchReferences(b.parsed, sn)
			})
			if err != nil {
				return nil, 0, err
			}
		}
		ver := s.Catalog().Version()
		sLT, sharedLT := s.LeaderTime(), sharedHandleLeaderTime(shared)
		lead := &uncommittedLeader{ids: p.adj, state: s, numbers: map[string]uint64{}}
		var tx *txn.Tx
		if shared == nil {
			tx = txn.New(s, lead, b.req)
		} else {
			tx = txn.NewWithShared(s, shared, lead, b.req)
		}
		if b.readOnly {
			tx.ReadOnly()
		}
		adm, err := p.admitBatchRun(ctx, tx, b)
		if err != nil {
			return nil, 0, abort(tx, err)
		}
		first, firstAuth := adm.first, adm.firstAuth
		if b.minWatermark != "" && !b.wmChecked {
			wb, werr := enforceMinWatermark(ctx, p, targetShard, p.journal, b.req.Tenant(), b.minWatermark)
			if werr != nil {
				return nil, 0, abort(tx, werr)
			}
			b.wmChecked = true
			b.minLSN = max(b.minLSN, wb.minLSN)
			b.minCatVer = max(b.minCatVer, wb.minCatVer)
			refLSN, hasRef := wb.refLSN.Get()
			if s.LSN() < b.minLSN || s.CatalogVersion() < b.minCatVer || (hasRef && shared != nil && shared.LSN() < refLSN) {
				if cerr := tx.Close(); cerr != nil {
					return nil, 0, cerr
				}
				continue
			}
		}
		if err := setBatchCandidateWatermark(p, b, tx.Tenant(), s, shared); err != nil {
			return nil, 0, abort(tx, err)
		}
		b.tenant.beginAdmitted(s.LSN(), s.Taken())
		results, err := func() ([]exec.Result, error) {
			defer enableBatchSeats(ctx, p.seats, tx, b.hasDDL)()
			return runSteps(ctx, p.auth, p.router, tx, b, p.lead, errDryRunDeferred, first, firstAuth, diskfull.IsFull(p.diskFull), stmtStatsOf(p))
		}()
		if err = abort(tx, err); err != nil {
			return nil, 0, err
		}
		if !b.hasDDL {
			st, serr := signSnapshotStamp(p.router, sLT, sharedLT)
			if serr != nil {
				return nil, 0, serr
			}
			b.stamp = st
		}
		return results, ver, nil
	}
}

// errDryRunDeferred is the failure of a statement of a dry run whose
// RETURNING reads a value that only the commit gives. A dry run does not
// commit, so it has no such value to return.
var errDryRunDeferred = dberr.New(reasons.InvalidRequest, "RETURNING of EMIT, of INSERT INTO dead_letters(), or of TRIGGER SCHEDULE in a dry run cannot read _seq, _emitted_at, _visible_at, _dead_lettered_at, _caused_by, or _scheduled_at without AT, whose values the commit gives, and a dry run does not commit; leave them out of RETURNING")

// isReadOnlyStatement reports whether parsed is a statement that a read-only
// transaction runs: SELECT, or EXPLAIN of a SELECT.
func isReadOnlyStatement(parsed *syntax.Parsed) bool {
	stmt := parsed.Statement
	if ex, ok := stmt.(*syntax.Explain); ok {
		stmt = ex.Statement
	}
	return stmt.Kind() == statements.Select
}

// readOnlyStatement returns INVALID_REQUEST when parsed is not a statement
// that a read-only transaction runs: SELECT, or EXPLAIN of a SELECT.
func readOnlyStatement(parsed *syntax.Parsed) error {
	if isReadOnlyStatement(parsed) {
		return nil
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a read-only transaction cannot run %s; it runs only SELECT and EXPLAIN of a SELECT", dberr.IdentOf(parsed.Statement.Kind())))
}

// runConcurrent runs the batch b on the last committed state, at the same
// time as the other batches, and commits it. After a run of b that
// conflicted, it reads the state with the entries that the run conflicted
// with, and checks the preconditions of that run first. It fails with
// errConflict when the batch conflicts, and then keeps in b the
// preconditions of the run and the LSN to read from.
func (p *Processor) runConcurrent(ctx context.Context, b *batchRun, targetShard ids.ShardID) ([]exec.Result, error) {
	for {
		minLSN := max(b.seen, b.minLSN)
		s, err := p.sharedRefs.TenantSnapshot(ctx, b.req.Tenant(), minLSN)
		if err != nil {
			return nil, err
		}
		var shared *snapshots.Handle
		if p.sharedRefs.IsTenantShard() {
			s, shared, err = p.sharedRefs.Align(ctx, b.req.Tenant(), s, minLSN, func(sn *snapshots.Handle) (bool, error) {
				return sharedrefs.BatchReferences(b.parsed, sn)
			})
			if err != nil {
				return nil, err
			}
			if shared != nil {
				b.usesShared = true
			}
		}
		sLSN := s.LSN()
		sharedLSN := sharedHandleLSN(shared)
		sLT, sharedLT := s.LeaderTime(), sharedHandleLeaderTime(shared)
		snapCatalog := s.Catalog().Version()
		tx := p.newTxWithShared(s, shared, b.req)
		adm, err := p.admitBatchRun(ctx, tx, b)
		first, firstAuth, done := adm.first, adm.firstAuth, adm.replayed
		if done || err != nil {
			if done && err == nil {
				b.catalogVersion = snapCatalog
			}
			return nil, abort(tx, err)
		}
		if b.minWatermark != "" && !b.wmChecked {
			wb, werr := enforceMinWatermark(ctx, p, targetShard, p.journal, b.req.Tenant(), b.minWatermark)
			if werr != nil {
				return nil, abort(tx, werr)
			}
			b.wmChecked = true
			b.minLSN = max(b.minLSN, wb.minLSN)
			b.minCatVer = max(b.minCatVer, wb.minCatVer)
			refLSN, hasRef := wb.refLSN.Get()
			if sLSN < b.minLSN || snapCatalog < b.minCatVer || (hasRef && shared != nil && shared.LSN() < refLSN) {
				if cerr := tx.Close(); cerr != nil {
					return nil, cerr
				}
				continue
			}
		}
		if b.afterStamp != "" && !b.afterStampChecked {
			st, serr := decodeAfterStampForRequest(p, b.afterStamp)
			if serr != nil {
				return nil, abort(tx, serr)
			}
			b.afterStampVal = opt.Some(st)
			b.afterStampChecked = true
		}
		if b.runs > 0 {
			if err := p.again(s, b); err != nil {
				return nil, abort(tx, err)
			}
		}
		if err := setBatchCandidateWatermark(p, b, tx.Tenant(), s, shared); err != nil {
			return nil, abort(tx, err)
		}
		b.tenant.beginAdmitted(sLSN, s.Taken())
		b.runs++
		start := p.wall.MonoNow()
		results, err := func() ([]exec.Result, error) {
			defer enableBatchSeats(ctx, p.seats, tx, b.hasDDL)()
			return run(ctx, p.auth, p.router, tx, b, p.lead, first, firstAuth, diskfull.IsFull(p.diskFull), stmtStatsOf(p))
		}()
		b.took = p.wall.MonoNow().Sub(start)
		b.seatWait = tx.Account().WaitDuration()
		if d, ok := errors.AsType[commitrequest.CounterDeleted](err); ok {
			// The run took a number of a counter that an entry after its
			// snapshot deleted, so it cannot commit: it conflicts with that
			// entry, and the next run reads a state at it or after it.
			b.conflicted, b.limited, b.seen, b.read = tx.Preconditions(), false, max(b.seen, d.Deleted), txn.Conflicted{}
			return nil, abort(tx, conflictError{last: d.Deleted, reason: commitrequest.Conflict})
		}
		if err != nil {
			return nil, abort(tx, err)
		}
		audits, err := buildBatchAudit(p, b.parsed, tx.Tenant())
		if err != nil {
			return nil, abort(tx, err)
		}
		if len(b.pendingStopCrossJobs) > 0 {
			jobIDs := slices.Clone(b.pendingStopCrossJobs)
			b.pendingStopCrossJobs = nil
			return nil, abort(tx, &crossTenantDropStopError{jobIDs: jobIDs})
		}
		commitEvents, err := prepareBatchCommitEvents(tx, b)
		if err != nil {
			return nil, abort(tx, err)
		}
		p.batchHold.Wait()
		if shardID, ok := p.sharedRefs.CommitCatchUpShard().Get(); ok && !tx.WroteNothing() {
			if err := p.catchUpCatalog(ctx, shardID); err != nil {
				return nil, abort(tx, err)
			}
		}
		ca := &commitAuth{
			principal:    b.auth.principal(),
			tenant:       tx.Tenant(),
			isCatalog:    b.hasDDL,
			privileges:   b.privs,
			nonLifecycle: b.nonLifecycle,
			audits:       audits,
		}
		cr, err := p.commitCatalog(ctx, tx, p.adj.Commit, batchDiskFullPolicy(b), ca, commitEffects{events: commitEvents, minCommitTime: maxOptStamp(b.afterStampVal, sharedLT)})
		if err != nil {
			if c, ok := errors.AsType[conflictError](err); ok {
				b.conflicted = tx.Preconditions()
				b.limited = errors.Is(err, errHistoryLimit)
				b.seen = c.last
				b.read = c.read
			}
			return nil, err
		}
		if cr.committed {
			b.committed = true
			b.catalogVersion = cr.catalogVersion
			if err := finishDropCascade(ctx, p, b, cr.catalogVersion); err != nil {
				return nil, err
			}
		} else {
			b.catalogVersion = snapCatalog
		}
		b.tenant.setCommitted(cr)
		if !b.hasDDL {
			wm, werr := encodeCommittedOrSnapshotWatermark(p.router, b.req.Tenant(), cr.commitPos, sLSN, cr.ansLSN, sharedLSN, b.catalogVersion)
			if werr != nil {
				return nil, werr
			}
			b.watermark = wm
			st, serr := signCommittedOrSnapshotStamp(p.router, cr.commitPos, sLT, sharedLT)
			if serr != nil {
				return nil, serr
			}
			b.stamp = st
		}
		return results, nil
	}
}

// runAloneBatch runs the batch b alone, from its snapshot to the append of
// its entry, and commits it. No other entry comes between its snapshot and
// its entry, so it does not conflict, unless it reads SHARED tables on a
// Tenant Shard: its commit then catches up with the Global Shard, lets other
// commits run meanwhile, and conflicts with the writes of those commits and
// of the Global Shard into what it read. When a precondition of the run of b
// that conflicted does not hold on the snapshot, runAloneBatch fails with its
// error, and does not run b. Otherwise it counts the conflict. The statements
// take the numbers of the counters through the run, which holds the token
// that an entry of the Adjudicator needs.
func (p *Processor) runAloneBatch(ctx context.Context, b *batchRun) ([]exec.Result, error) {
	ta, isTenant := p.sharedRefs.TenantAccess()
	for {
		if isTenant && b.usesShared {
			if err := p.catchUpCatalog(ctx, ta.ShardID, shardmap.GlobalID); err != nil {
				return nil, err
			}
		} else if shardID, ok := p.sharedRefs.CommitCatchUpShard().Get(); ok {
			if err := p.catchUpCatalog(ctx, shardID); err != nil {
				return nil, err
			}
		}
		// The leadership is confirmed before the run alone, which stops
		// every other commit while it lasts.
		confirmed, err := p.readLSN(ctx)
		if err != nil {
			return nil, wrapMetaCommitErr(b.hasDDL, err)
		}
		var shared *snapshots.Handle
		if isTenant {
			// On a Tenant Shard, the run pins the projection of the SHARED
			// tables, and then waits for the commits of its tenant whose reads
			// of SHARED tables the node was checking, before it takes the
			// token of serial: such a commit takes the token after its check.
			if b.usesShared {
				if shared, err = ta.OpenRefSnapshot(ctx); err != nil {
					return nil, err
				}
			}
			if err := ta.Barrier.WaitRefTickets(ctx, sharedrefs.RefTenant(b.req.Tenant())); err != nil {
				return nil, errors.Join(err, snapshots.CloseIfOpen(shared))
			}
		}
		alone, err := p.adj.Alone(ctx)
		if err != nil {
			return nil, wrapMetaCommitErr(b.hasDDL, errors.Join(err, snapshots.CloseIfOpen(shared)))
		}
		// The run alone begins once the shard applied its LSN, so the
		// snapshot does not wait while the run stops every other commit.
		s, err := p.snapshot(ctx, max(confirmed, alone.LSN(), b.minLSN), true)
		if err != nil {
			alone.End()
			return nil, errors.Join(err, snapshots.CloseIfOpen(shared))
		}
		if isTenant {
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
					if err := p.router.CatchUpCatalog(ctx, target, ta.ShardID, shardmap.GlobalID); err != nil {
						return nil, err
					}
					continue
				}
			}
		}
		defer alone.End()
		sLSN := s.LSN()
		sharedLSN := sharedHandleLSN(shared)
		sLT, sharedLT := s.LeaderTime(), sharedHandleLeaderTime(shared)
		snapCatalog := s.Catalog().Version()
		var tx *txn.Tx
		if shared != nil {
			tx = txn.NewWithShared(s, shared, p.txLeader(alone), b.req)
		} else {
			tx = txn.New(s, p.txLeader(alone), b.req)
		}
		adm, err := p.admitBatchRun(ctx, tx, b)
		first, firstAuth, done := adm.first, adm.firstAuth, adm.replayed
		if done || err != nil {
			if done && err == nil {
				b.catalogVersion = snapCatalog
			}
			return nil, abort(tx, err)
		}
		if err := p.again(s, b); err != nil {
			return nil, abort(tx, err)
		}
		if b.afterStamp != "" && !b.afterStampChecked {
			st, serr := decodeAfterStampForRequest(p, b.afterStamp)
			if serr != nil {
				return nil, abort(tx, serr)
			}
			b.afterStampVal = opt.Some(st)
			b.afterStampChecked = true
		}
		if err := setBatchCandidateWatermark(p, b, tx.Tenant(), s, shared); err != nil {
			return nil, abort(tx, err)
		}
		b.tenant.beginAdmitted(sLSN, s.Taken())
		results, err := run(ctx, p.auth, p.router, tx, b, p.lead, first, firstAuth, diskfull.IsFull(p.diskFull), stmtStatsOf(p))
		if err != nil {
			return nil, abort(tx, err)
		}
		audits, err := buildBatchAudit(p, b.parsed, tx.Tenant())
		if err != nil {
			return nil, abort(tx, err)
		}
		if len(b.pendingStopCrossJobs) > 0 {
			jobIDs := slices.Clone(b.pendingStopCrossJobs)
			b.pendingStopCrossJobs = nil
			return nil, abort(tx, &crossTenantDropStopError{jobIDs: jobIDs})
		}
		commitEvents, err := prepareBatchCommitEvents(tx, b)
		if err != nil {
			return nil, abort(tx, err)
		}
		// The commit of the run ends the run. When it answers BuildAgain,
		// the request built again goes to the Adjudicator as a commit that
		// does not run alone: it checks the reads again, and a conflict
		// runs the batch alone again.
		sent := false
		send := func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if sent {
				return p.adj.Commit(ctx, req)
			}
			sent = true
			return alone.Commit(ctx, req)
		}
		ca := &commitAuth{
			principal:    b.auth.principal(),
			tenant:       tx.Tenant(),
			isCatalog:    b.hasDDL,
			privileges:   b.privs,
			nonLifecycle: b.nonLifecycle,
			audits:       audits,
		}
		cr, err := p.commitCatalog(ctx, tx, send, batchDiskFullPolicy(b), ca, commitEffects{events: commitEvents, minCommitTime: maxOptStamp(b.afterStampVal, sharedLT)})
		if err != nil {
			if c, ok := errors.AsType[conflictError](err); ok {
				b.conflicted = tx.Preconditions()
				b.limited = errors.Is(err, errHistoryLimit)
				b.seen = c.last
				b.read = c.read
			}
			return nil, err
		}
		if cr.committed {
			b.committed = true
			b.catalogVersion = cr.catalogVersion
			if err := finishDropCascade(ctx, p, b, cr.catalogVersion); err != nil {
				return nil, err
			}
		} else {
			b.catalogVersion = snapCatalog
		}
		b.tenant.setCommitted(cr)
		if !b.hasDDL {
			wm, werr := encodeCommittedOrSnapshotWatermark(p.router, b.req.Tenant(), cr.commitPos, sLSN, cr.ansLSN, sharedLSN, b.catalogVersion)
			if werr != nil {
				return nil, werr
			}
			b.watermark = wm
			st, serr := signCommittedOrSnapshotStamp(p.router, cr.commitPos, sLT, sharedLT)
			if serr != nil {
				return nil, serr
			}
			b.stamp = st
		}
		return results, nil
	}
}

func enableBatchSeats(ctx context.Context, pool *seats.Pool, tx *txn.Tx, hasDDL bool) func() {
	if hasDDL {
		return tx.Account().FinishStatement
	}
	stmt := seats.NewStatement()
	tx.Account().EnableSeats(pool, stmt)
	h, hasHandle := inflight.LookupHandle(ctx)
	if hasHandle {
		h.SetWaiting(stmt.IsWaiting)
	}
	return func() {
		tx.Account().FinishStatement()
		if hasHandle {
			h.SetWaiting(nil)
		}
	}
}

func newStepBinder(steps []Step) *stepbind.Resolver {
	refs := make([]map[string]StepRef, len(steps))
	for i, s := range steps {
		refs[i] = s.StepParams
	}
	return stepbind.New(refs)
}

// run runs the steps of the batch b in tx, with the leader lead, and
// returns the result of each step, as runSteps does. When any step has
// surviving deferred RETURNING rows, the commit of tx completes those results
// via tx.CompleteEmits. first is the result of the first step when it ran
// before, or nil.
func run(ctx context.Context, az authorizer, router ShardRouter, tx *txn.Tx, b *batchRun, lead exec.Leader, first *exec.Result, firstAuth firstStepAuth, full bool, ss stmtStats) ([]exec.Result, error) {
	results, err := runSteps(ctx, az, router, tx, b, lead, nil, first, firstAuth, full, ss)
	if err != nil {
		return nil, err
	}
	var completed func() ([]byte, error)
	if b.key != nil {
		privBytes, err := idempotency.EncodePrivileges(b.privs)
		if err != nil {
			return nil, err
		}
		b.key.privBytes = privBytes
		response, err := b.key.Response()
		if err != nil {
			return nil, err
		}
		txAcct := tx.Account()
		accounted := len(b.key.privBytes) + len(response)
		completed = func() ([]byte, error) {
			return idempotency.FinalizeResponse(txAcct, b.key.record, b.key.fence, b.key.privBytes, &accounted, &b.key.size, b.key.Response)
		}
		if err := tx.Record(idempotency.RecordMark(b.key.record, b.key.kind, b.key.fence, b.key.Hash, b.key.TTL, b.key.privBytes, response)); err != nil {
			return nil, err
		}
		b.key.size = idempotency.RecordSize(b.key.record, response, b.key.fence, b.key.privBytes)
	}
	if slices.ContainsFunc(results, func(r exec.Result) bool { return r.Complete != nil && len(r.Rows) > 0 }) {
		dbHist := b.dbHist
		tx.CompleteEmits(func(commitCtx context.Context, ae commitrequest.AssignedEmits, causedBy [][16]byte) error {
			if !b.hasDDL {
				wm, werr := encodeCommitPosFromHistory(dbHist, tx.Tenant(), ae.CommitPos)
				if werr != nil {
					return werr
				}
				if b.setWatermark != nil {
					b.setWatermark(wm)
				}
			}
			return complete(commitCtx, results, ae.Emits, causedBy, b.fit)
		}, completed)
	}
	return results, nil
}

func batchDiskFullPolicy(b *batchRun) commitrequest.DiskFullPolicy {
	hasKey, ttl := batchKeyTTL(b.key)
	if b.diskFull.Admit(b.hasDDL) && (!hasKey || ttl <= diskfull.MaxIdempotencyTTL) {
		return commitrequest.DiskFullAdmitClient
	}
	return commitrequest.DiskFullRejectClient
}

func batchKeyTTL(k *keyOfBatch) (bool, time.Duration) {
	if k == nil {
		return false, 0
	}
	return true, k.TTL
}

// runSteps runs the steps of the batch b in tx, with the leader lead, and
// returns the result of each step. Then it runs the checks of the end of a
// transaction of the catalog, and checks the results with the fit of b.
// When a step fails, runSteps returns its error with the index of the step.
// deferred is the failure of a RETURNING that reads a value that only the
// commit gives, or nil when the commit completes the results. first is the
// result of the first step when it ran before, as admitBatchRun runs FENCE
// TENANT, or nil.
func runSteps(ctx context.Context, az authorizer, router ShardRouter, tx *txn.Tx, b *batchRun, lead exec.Leader, deferred error, first *exec.Result, firstAuth firstStepAuth, full bool, ss stmtStats) ([]exec.Result, error) {
	if b.auth == nil {
		return nil, dberr.Internal(errors.New("batch authorization is missing"))
	}
	results := make([]exec.Result, len(b.steps))
	b.privs = nil
	b.nonLifecycle = false
	b.killedJobs = nil
	b.pendingStopCrossJobs = nil
	if len(b.reuse) != len(b.steps) {
		b.reuse = make([]reusedPlan, len(b.steps))
	}
	binder := newStepBinder(b.steps)
	h, hasHandle := inflight.LookupHandle(ctx)
	for i, s := range b.steps {
		if hasHandle && b.parsed[i] != nil && b.parsed[i].Statement != nil {
			shape := syntax.StatementShapeOf(b.parsed[i])
			h.SetStatement(shape.Statement, shape.Truncated)
		}
		if i == 0 && first != nil {
			ss.emit(firstAuth.sample)
			b.tenant.addStepRaw(firstAuth.elapsed, firstAuth.scanBytes)
			b.privs = append(b.privs, firstAuth.privs...)
			if firstAuth.nonLifecycle {
				b.nonLifecycle = true
			}
			results[0] = *first
			continue
		}
		var pre *preboundStep
		if i < len(b.prebound) && b.preboundVersion == tx.CatalogVersion() && !tx.WroteCatalog() {
			pre = &b.prebound[i]
		}
		sa, err := b.auth.stmtAuthFor(ctx, az, tx, b.parsed[i].Statement.Kind())
		if err != nil {
			return nil, AtStep(i, err)
		}
		postLookup := func(class bind.DiskFullClass) error {
			if b.hasDDL && i == 0 {
				hasKey, keyTTL := batchKeyTTL(b.key)
				if err := diskfull.CheckIdempotencyTTL(full, hasKey, keyTTL); err != nil {
					return err
				}
			}
			return diskfull.AdmitStep(full, b.hasDDL, &b.diskFull, class, b.parsed[i].Statement)
		}
		var (
			stepPrivs        []idempotency.PrivilegeEntry
			stepNonLifecycle bool
		)
		onBound := func(bound *plancache.Bound, preCat catalog.Reader) error {
			pe, nl, rerr := resolvePrivilegeEntries(preCat, tx.Tenant(), b.hasDDL, bound, b.parsed[i].Statement.Kind())
			if rerr != nil {
				return rerr
			}
			stepPrivs, stepNonLifecycle = pe, nl
			return nil
		}
		res, _, sample, err := executeWithBound(router, tx, b.plans, i, b.parsed[i], s, b.page(i), lead, b.readOnly, deferred, &b.reuse[i], results[:i], binder, pre, sa, nil, nil, postLookup, onBound, ss, &b.tenant)
		ss.emit(sample)
		if err != nil {
			return nil, AtStep(i, err)
		}
		if b.hasDDL && len(res.KilledJobs) > 0 {
			if kerr := killJobsOnDrop(ctx, az, tx, b, res.KilledJobs, b.parsed[i].Statement.Kind(), &stepPrivs); kerr != nil {
				return nil, AtStep(i, kerr)
			}
		}
		b.privs = append(b.privs, stepPrivs...)
		if stepNonLifecycle {
			b.nonLifecycle = true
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
	if b.preCommitOnce != nil && !b.preCommitDone {
		b.preCommitDone = true
		if err := b.preCommitOnce(); err != nil {
			return nil, err
		}
	}
	return results, nil
}

// complete completes the results out of a batch with what the commit gave
// the events of its transaction, in emits: the rows of each statement that
// returned values that the commit gives, and the error of a statement has
// the index of the statement in out. Then it checks the results with fit,
// when fit is not nil.
func complete(ctx context.Context, out []exec.Result, emits []commitrequest.AssignedEmit, causedBy [][16]byte, fit func([]exec.Result) error) error {
	for i, r := range out {
		if r.Complete != nil {
			if _, err := r.Complete(ctx, emits, causedBy); err != nil {
				return AtStep(i, err)
			}
		}
	}
	if fit != nil {
		return fit(out)
	}
	return nil
}

// execute runs the statement parsed of the step s in tx as transaction
// statement stmtNum, with the account of the statement, the leader lead, and
// its plan from the cache plans (reusing reuse when valid). When s.StepParams
// is non-empty, binder resolves and merges references against results before
// assertion resolution, value validation, and pagination fingerprinting. Then it
// checks that tx has not failed, and checks the assertion of s. It returns the
// result of the statement. When it fails, tx can hold a part of the writes of
// the statement, and must not commit.
// deferred is nil when the commit completes the result. Otherwise the result
// goes to the client without the values that the commit gives the events of an
// EMIT, and a RETURNING that reads them fails with deferred. readOnly is true
// for a read-only transaction.
func execute(router ShardRouter, tx *txn.Tx, plans *plancache.Cache, stmtNum int, parsed *syntax.Parsed, s Step, page exec.PageRequest, lead exec.Leader, readOnly bool, deferred error, reuse *reusedPlan, results []exec.Result, binder *stepbind.Resolver, pre *preboundStep, sa stmtAuth, before func() error, postLookup func(bind.DiskFullClass) error) (exec.Result, error) {
	res, _, _, err := executeWithBound(router, tx, plans, stmtNum, parsed, s, page, lead, readOnly, deferred, reuse, results, binder, pre, sa, nil, before, postLookup, nil, stmtStats{}, nil)
	return res, err
}

func executeWithBound(router ShardRouter, tx *txn.Tx, plans *plancache.Cache, stmtNum int, parsed *syntax.Parsed, s Step, page exec.PageRequest, lead exec.Leader, readOnly bool, deferred error, reuse *reusedPlan, results []exec.Result, binder *stepbind.Resolver, pre *preboundStep, sa stmtAuth, checkFence, admitKey func() error, postLookup func(bind.DiskFullClass) error, onBound func(bound *plancache.Bound, preCat catalog.Reader) error, ss stmtStats, tt *tenantTxAccum) (res exec.Result, bound *plancache.Bound, sample opt.Val[StatementSample], retErr error) {
	if sa == nil {
		return exec.Result{}, nil, opt.None[StatementSample](), dberr.Internal(errors.New("statement authorization mode is missing"))
	}
	if tx.FenceTransition().HasUnfence() {
		return exec.Result{}, nil, opt.None[StatementSample](), dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s runs after UNFENCE TENANT in the transaction; UNFENCE TENANT is the last statement of a transaction", dberr.IdentOf(parsed.Statement.Kind())))
	}
	acct, err := tx.BeginStatement(stmtNum)
	if err != nil {
		return exec.Result{}, nil, opt.None[StatementSample](), err
	}
	var cp plancache.Cached
	if pre != nil {
		cp, err = pre.cp, pre.err
	} else {
		if !parsed.Statement.Kind().Class().Sends(statements.RpcExecuteTx) {
			scan := func(lower, upper []byte, fn func(key, value []byte) error) error {
				return tx.Scan(nil, lower, upper, fn)
			}
			cp, err = plans.LookupPlanWithScan(tx, scan, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant()), ReadOnly: readOnly, Paginated: page.Size > 0}, reuse)
		} else {
			cp, err = plans.LookupPlan(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant()), ReadOnly: readOnly, Paginated: page.Size > 0}, reuse)
		}
	}
	if aerr := sa.authorize(cp.Bound); aerr != nil {
		return exec.Result{}, nil, opt.None[StatementSample](), aerr
	}
	if checkFence != nil {
		if ferr := checkFence(); ferr != nil {
			return exec.Result{}, nil, opt.None[StatementSample](), ferr
		}
	}
	if admitKey != nil && err == nil {
		if kerr := admitKey(); kerr != nil {
			return exec.Result{}, nil, opt.None[StatementSample](), kerr
		}
	}
	start := ss.startTime()
	var matched, changed, rowErrors uint64
	defer func() {
		elapsed := ss.elapsedSince(start)
		tt.addStep(elapsed, acct)
		sample = ss.build(tx.Account().Request(), parsed, retErr, elapsed, matched, changed, rowErrors, acct, page.Size > 0, readOnly, tx.Account())
	}()
	if err != nil {
		return exec.Result{}, nil, opt.None[StatementSample](), err
	}
	if postLookup != nil {
		if err := postLookup(cp.Bound.DiskFullClass); err != nil {
			return exec.Result{}, nil, opt.None[StatementSample](), err
		}
	}
	mergedParams := s.Params
	if len(s.StepParams) > 0 {
		if binder == nil {
			binder = stepbind.New(nil)
		}
		mergedParams, err = binder.Resolve(stmtNum, s.Params, s.StepParams, results, cp.Bound.Params, cp.Bound.Optionals, acct)
		if err != nil {
			return exec.Result{}, nil, opt.None[StatementSample](), err
		}
	}
	resolved, ready, err := s.Assert.resolve(parsed.Statement, cp.Bound.Params, mergedParams)
	if err != nil {
		return exec.Result{}, nil, opt.None[StatementSample](), err
	}
	values, err := boundParamValues(mergedParams)(cp.Bound.Params, cp.Bound.Optionals)
	if err != nil {
		return exec.Result{}, nil, opt.None[StatementSample](), err
	}
	if !ready {
		return exec.Result{}, nil, opt.None[StatementSample](), dberr.Internal(errors.New("the assertion target parameter could not be resolved after parameter validation"))
	}
	pr := prepared{Plan: cp.Bound.Plan, Params: cp.Bound.Params, Values: values, Crossed: cp.Crossed, Filler: cp.Filler}
	if deferred != nil && readsCommitted(pr.Plan) {
		return exec.Result{}, nil, opt.None[StatementSample](), deferred
	}
	if page.Size > 0 {
		dh, err := requireDatabaseID(router)
		if err != nil {
			return exec.Result{}, nil, opt.None[StatementSample](), err
		}
		page.Fingerprint = exec.QueryFingerprint(dh, parsed, mergedParams, tx.Tenant())
	}
	var runTx exec.Txn = tx
	if pr.Crossed {
		runTx = crossedTx{Tx: tx, tn: pr.Filler}
	}
	if onBound != nil {
		if err := onBound(cp.Bound, tx.Catalog()); err != nil {
			return exec.Result{}, nil, opt.None[StatementSample](), err
		}
	}
	res, err = exec.ExecutePage(runTx, acct, pr.Plan, pr.Values, lead, page)
	matched, _ = res.MatchedCount.Get()
	changed, _ = res.ChangedCount.Get()
	rowErrors = uint64(len(res.RowErrors))
	if err == nil {
		err = tx.CheckLive()
	}
	if err == nil {
		err = resolved.check(res)
	}
	if err != nil {
		return exec.Result{}, nil, opt.None[StatementSample](), err
	}
	return res, cp.Bound, opt.None[StatementSample](), nil
}

// readsCommitted reports whether RETURNING of the plan p of a statement
// that adds events reads a value that only the commit gives.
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

// parse parses the statement sql, and checks that the RPC rpc can send it,
// with the tenant ID tn. For START JOB and EXPLAIN START JOB, whose bind
// fails with UNIMPLEMENTED, it also checks the tenant ID and the named
// parameters params of the request, so that those errors come first. A
// paginated request takes the canonical token stream of its query from the
// same parse, for the fingerprint of its pages.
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
