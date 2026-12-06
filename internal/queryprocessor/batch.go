package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Step is one statement of a batch: its SQL, the values of its parameters,
// the condition on its count, and optional pagination settings.
type Step struct {
	SQL       string
	Params    []types.Value
	Assert    Assertion
	PageSize  uint32
	PageToken string
}

// Append is one structured AppendBatch of a batch: the rows to append to an
// Append-Only table, with the values of the columns Columns, in that order.
type Append struct {
	Table   string
	Columns []string
	Rows    [][]types.Value
}

// ExecuteTx runs steps as one batch transaction with the tenant ID tn, or
// with none for the zero ID, and returns the result of each step, in the
// order of steps. It returns after the State Machine
// applied the entry of the batch, so a later transaction reads its writes.
// When a step fails, or its count does not meet its assertion, the batch
// commits nothing, and ExecuteTx returns the error alone, with the index of
// the step in the metadata.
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
// TxMeta describes metadata about a committed or replayed ExecuteTx batch.
type TxMeta struct {
	// DDL is true when the batch ran DDL or auth statements.
	DDL bool
	// CatalogVersion is Meta's current committed catalog version when DDL is true.
	CatalogVersion logentry.LSN
}

func (p *Processor) ExecuteTx(ctx context.Context, tn tenant.ID, steps []Step, fit func([]exec.Result) error, key *Idempotency) ([]exec.Result, error) {
	var check func([]exec.Result, []uint64) error
	if fit != nil {
		check = func(results []exec.Result, _ []uint64) error { return fit(results) }
	}
	results, _, err := p.ExecuteTxMeta(ctx, tn, steps, nil, check, key)
	return results, err
}

// ExecuteTxMeta runs steps and then appends as one batch transaction, as
// ExecuteTx runs steps, returning TxMeta alongside the step results. fit
// gets the results of the steps and the number of the rows of each append,
// in the order of appends. A batch with appends has no DDL, and can have no
// step.
func (p *Processor) ExecuteTxMeta(ctx context.Context, tn tenant.ID, steps []Step, appends []Append, fit func([]exec.Result, []uint64) error, key *Idempotency) ([]exec.Result, TxMeta, error) {
	parsed := make([]*syntax.Parsed, len(steps))
	pages := make([]exec.PageRequest, len(steps))
	var hasDDL, hasData bool
	for i, s := range steps {
		ps, err := parse(s.SQL, len(s.Params), statements.RpcExecuteTx, tn)
		if err == nil {
			err = exec.CheckBatchMix(ps.Statement.Kind(), &hasDDL, &hasData)
		}
		if err == nil {
			pages[i], err = buildPageRequest(s.SQL, ps, s.Params, tn, s.PageSize, s.PageToken)
		}
		if err != nil {
			return nil, TxMeta{}, AtStep(i, err)
		}
		parsed[i] = ps
	}
	if hasDDL && len(appends) > 0 {
		return nil, TxMeta{}, AtAppend(0, -1, dberr.New(reasons.InvalidRequest, "cannot mix a structured AppendBatch with DDL or authentication statements in one ExecuteTx; run DDL and authentication statements in a separate ExecuteTx"))
	}
	var target Shard
	targetShard := shardmap.GlobalID
	if hasDDL {
		targetShard = shardmap.MetaID
		if p.multiShard {
			target = p.router.Meta()
		}
	} else if id, ok := tn.Get(); ok {
		sh, err := p.router.ShardForTenant(id)
		if err != nil {
			return nil, TxMeta{}, err
		}
		target = sh
		targetShard = sh.ID()
	} else if p.multiShard {
		target = p.router.Global()
	}
	if sp, ok := target.(ShardProcessor); ok && sp.Processor() != p {
		return sp.Processor().executeTxLocal(ctx, tn, steps, appends, parsed, pages, hasDDL, targetShard, fit, key)
	}
	return p.executeTxLocal(ctx, tn, steps, appends, parsed, pages, hasDDL, targetShard, fit, key)
}

func (p *Processor) executeTxLocal(ctx context.Context, tn tenant.ID, steps []Step, appends []Append, parsed []*syntax.Parsed, pages []exec.PageRequest, hasDDL bool, targetShard string, fit func([]exec.Result, []uint64) error, key *Idempotency) ([]exec.Result, TxMeta, error) {
	if err := p.begin(kindBatch); err != nil {
		return nil, TxMeta{}, err
	}
	defer p.end(kindBatch)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return nil, TxMeta{}, err
	}
	b := &batchRun{req: newRequest(ctx, tn), parsed: parsed, pages: pages, steps: steps, appends: appends, fit: fit}
	if key != nil {
		k, err := recordKey(tn, key.Key)
		if err != nil {
			return nil, TxMeta{}, err
		}
		release, err := p.inProgress.acquire(ctx, k, nil)
		if err != nil {
			return nil, TxMeta{}, err
		}
		defer release()
		b.key = &keyOfBatch{Idempotency: *key, record: k}
	}
	results, err := p.runBatch(ctx, b)
	if err != nil {
		return nil, TxMeta{}, err
	}
	var meta TxMeta
	if hasDDL {
		meta = TxMeta{DDL: true, CatalogVersion: b.catalogVersion}
	}
	if b.key != nil && b.key.replayed {
		return nil, meta, nil
	}
	p.metrics.TxCommitted(kindBatch)
	if b.key != nil {
		p.records.change(1, b.key.size)
		if b.key.replaced > 0 {
			p.records.change(-1, -b.key.replaced)
		}
	}
	return results, meta, nil
}

// batchRun is a batch that ExecuteTx runs: the account of its request, its
// steps, the steps parsed, and the check of its results before the commit,
// or nil.
type batchRun struct {
	req     *account.Request
	parsed  []*syntax.Parsed
	pages   []exec.PageRequest
	steps   []Step
	appends []Append
	fit     func([]exec.Result, []uint64) error
	// conflicted holds the preconditions of the run that conflicted, which
	// the next run checks before it runs the batch again.
	conflicted []txn.Required
	// limited is true when the run that conflicted did so because the
	// history of the Adjudicator dropped an entry after its snapshot at its
	// budget.
	limited bool
	// read is the read of the run that conflicted that a commit after its
	// snapshot wrote into, or the zero Conflicted when the run conflicted on
	// no read.
	read txn.Conflicted
	// runs is the number of the runs at the same time as the other batches.
	runs int
	// took is the time of the statements of the last of those runs.
	took time.Duration
	// seen is the LSN of the last entry when the last run conflicted. The
	// next run reads the state at seen or after it.
	seen logentry.LSN
	// key is the idempotency key of the batch, or nil.
	key *keyOfBatch
	// catalogVersion holds Meta's committed catalog version observed or
	// produced by the batch run.
	catalogVersion logentry.LSN
}

// runConcurrent runs the batch b on the last committed state, at the same
// time as the other batches, and commits it. After a run of b that
// conflicted, it reads the state with the entries that the run conflicted
// with, and checks the preconditions of that run first. It fails with
// errConflict when the batch conflicts, and then keeps in b the
// preconditions of the run and the LSN to read from.
func (p *Processor) runConcurrent(ctx context.Context, b *batchRun) ([]exec.Result, error) {
	s, err := p.snapshot(ctx, max(p.journal.CommittedLSN(), b.seen), false)
	if err != nil {
		return nil, err
	}
	snapCatalog := s.Catalog().Version()
	tx := p.newTx(s, b.req)
	if done, err := p.recorded(tx, *b); done || err != nil {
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
	results, err := run(tx, *b, p.lead)
	b.took = p.wall.Now().Sub(start)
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
	p.hold()
	if p.multiShard && p.shardID != "" && p.shardID != shardmap.MetaID && !tx.WroteNothing() {
		if err := p.catchUpCatalog(ctx, p.shardID); err != nil {
			return nil, abort(tx, err)
		}
	}
	ver, committed, err := p.commitCatalog(ctx, tx, p.adj.Commit)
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

// runAlone runs the batch b alone, from its snapshot to the append of its
// entry, and commits it. No other entry comes between its snapshot and its
// entry, so it does not conflict. When a precondition of the run of b that
// conflicted does not hold on the snapshot, runAlone fails with its error,
// and does not run b. Otherwise it counts the conflict. The statements take
// the numbers of the counters through the run, which holds the token that
// an entry of the Adjudicator needs.
func (p *Processor) runAlone(ctx context.Context, b batchRun) ([]exec.Result, error) {
	return p.runAloneBatch(ctx, &b)
}

func (p *Processor) runAloneBatch(ctx context.Context, b *batchRun) ([]exec.Result, error) {
	if p.multiShard && p.shardID != "" && p.shardID != shardmap.MetaID {
		if err := p.catchUpCatalog(ctx, p.shardID); err != nil {
			return nil, err
		}
	}
	alone, err := p.adj.Alone(ctx)
	if err != nil {
		return nil, err
	}
	defer alone.End()
	s, err := p.snapshot(ctx, alone.LSN(), true)
	if err != nil {
		return nil, err
	}
	snapCatalog := s.Catalog().Version()
	tx := txn.New(s, leader{p: p, alone: alone}, b.req)
	if done, err := p.recorded(tx, *b); done || err != nil {
		if done && err == nil {
			b.catalogVersion = snapCatalog
		}
		return nil, abort(tx, err)
	}
	if err := p.again(s, *b); err != nil {
		return nil, abort(tx, err)
	}
	results, err := run(tx, *b, p.lead)
	if err != nil {
		return nil, abort(tx, err)
	}
	ver, committed, err := p.commitCatalog(ctx, tx, alone.Commit)
	if err != nil {
		return nil, err
	}
	if committed {
		b.catalogVersion = ver
	} else {
		b.catalogVersion = snapCatalog
	}
	return results, nil
}

// run runs the steps of the batch b in tx, with the leader lead, and then
// its appends, and returns the result of each step. Then it checks the
// results and the numbers of the rows of the appends with the fit of b.
// When a step fails, run returns its error with the index of the step, and
// when an append fails, with the index of the append.
func run(tx *txn.Tx, b batchRun, lead exec.Leader) ([]exec.Result, error) {
	results := make([]exec.Result, len(b.steps))
	for i, s := range b.steps {
		var page exec.PageRequest
		if i < len(b.pages) {
			page = b.pages[i]
		}
		res, err := execute(tx, i, b.parsed[i], s, page, lead)
		if err != nil {
			return nil, AtStep(i, err)
		}
		results[i] = res
	}
	appended := make([]uint64, len(b.appends))
	for i, a := range b.appends {
		n, err := appendRows(tx, a, lead)
		if err != nil {
			return nil, AtAppend(i, -1, err)
		}
		appended[i] = n
	}
	if b.fit != nil {
		if err := b.fit(results, appended); err != nil {
			return nil, err
		}
	}
	if b.key != nil {
		response, err := b.key.Response()
		if err != nil {
			return nil, err
		}
		if err := tx.Record(recordMark(b.key.record, recordOfBatch, b.key.Hash, b.key.TTL, response)); err != nil {
			return nil, err
		}
		b.key.size = recordSize(b.key.record, response)
	}
	return results, nil
}

// execute runs the statement parsed of the step s in tx, as the statement
// at index i of tx, with the account of the statement and the leader lead.
// Then it checks that tx has not failed, and checks the
// assertion of s. It returns the result of the statement. When it fails, tx
// can hold a part of the writes of the statement, and must not commit.
func execute(tx *txn.Tx, i int, parsed *syntax.Parsed, s Step, page exec.PageRequest, lead exec.Leader) (exec.Result, error) {
	acct := tx.Statement(i)
	p, err := preparePage(tx, parsed, s.Params, false, page.Size > 0)
	if err != nil {
		return exec.Result{}, err
	}
	res, err := exec.ExecutePage(tx, acct, p, s.Params, lead, page)
	if err == nil {
		err = tx.Failed()
	}
	if err == nil {
		err = s.Assert.check(parsed.Statement.Kind(), res)
	}
	if err != nil {
		return exec.Result{}, err
	}
	return res, nil
}

// appendRows appends the rows of the structured AppendBatch a in tx, with
// the leader lead, and returns their number. Its reads of the definitions
// belong to no statement. When it fails, tx can hold a part of the rows,
// and must not commit.
func appendRows(tx *txn.Tx, a Append, lead exec.Leader) (uint64, error) {
	acct := tx.Statement(-1)
	reads := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) })
	c := bind.Catalog{Uses: tx.Catalog(), Reads: reads, Snapshot: tx.SnapshotCatalog()}
	ins, err := bind.BindAppend(c, tx.Tenant(), a.Table, a.Columns)
	if err != nil {
		return 0, err
	}
	p, ok := plan.Build(ins).(*plan.Insert)
	if !ok {
		return 0, fmt.Errorf("the plan of a structured AppendBatch is not the plan of an INSERT")
	}
	n, err := exec.AppendRows(tx, acct, p, a.Rows, lead)
	if err == nil {
		err = tx.Failed()
	}
	return n, err
}

// parse parses the statement sql, and checks that the RPC rpc can send it
// with params values of parameters, with the tenant ID tn.
func parse(sql string, params int, rpc statements.Rpc, tn tenant.ID) (*syntax.Parsed, error) {
	p, perr := syntax.Parse(sql)
	if perr != nil {
		return nil, perr.DBError()
	}
	if err := exec.Check(p, params, rpc, tn); err != nil {
		return nil, err
	}
	return p, nil
}
