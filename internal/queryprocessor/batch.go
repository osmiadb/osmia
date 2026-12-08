package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
	results, _, err := p.ExecuteTxMeta(ctx, tn, steps, fit, key)
	return results, err
}

// ExecuteTxMeta runs steps as one batch transaction, returning TxMeta alongside
// the step results.
func (p *Processor) ExecuteTxMeta(ctx context.Context, tn tenant.ID, steps []Step, fit func([]exec.Result) error, key *Idempotency) ([]exec.Result, TxMeta, error) {
	b := Batch{Tenant: tn, Steps: steps, Key: key}
	if fit != nil {
		b.Fit = func(r BatchResult) error { return fit(r.Steps) }
	}
	res, meta, err := p.ExecuteBatch(ctx, b)
	return res.Steps, meta, err
}

// Batch is a batch transaction: its statements, its structured
// AppendBatches, its structured Emits, and its structured Settlements, which
// run in that order, each in the order of the batch.
type Batch struct {
	// Tenant is the tenant ID of the batch, or the zero ID for none.
	Tenant      tenant.ID
	Steps       []Step
	Appends     []Append
	Emits       []Emit
	Settlements []exec.Settlement
	// Fit, when it is not nil, checks the results after the last Settlement
	// and before the commit. When the batch emits events, the commit completes
	// the results with the values that it gives the events, and calls Fit
	// again with them. When Fit fails, the batch commits nothing.
	Fit func(BatchResult) error
	// Key is the idempotency key of the batch, or nil.
	Key *Idempotency
}

// Emit is a structured Emit: one event, whose parts the request gives as
// values, with no SQL.
type Emit struct {
	// Stream is the name of the Stream: its namespace, a dot, and its name,
	// or its name alone for a Stream of the namespace public.
	Stream string
	Type   string
	// OrderingKey is the ordering key, or empty for none.
	OrderingKey string
	Headers     []logentry.StreamHeader
	Payload     []byte
	// Visibility is when the event becomes visible, as the visibility of
	// an EMIT. Name is the name of the event, or empty for none: an event
	// with a name has a visibility.
	Visibility exec.Visibility
	Name       string
}

// EmitResult is an event that a structured Emit or an EMIT of a transaction
// emitted, with the values that the commit gave it, and its receipt when it
// has a visibility. A structured Emit whose name conflicted, and which
// ignored the conflict, emitted no event: its result has Ignored, and no
// other field.
type EmitResult struct {
	EventID   uuid.UUID
	Seq       uint64
	EmittedAt time.Time
	VisibleAt time.Time
	Ignored   bool
	Receipt   string
}

// BatchResult is the result of a batch: the result of each statement, the
// number of the rows of each structured AppendBatch, and the event of each
// structured Emit, in their orders.
type BatchResult struct {
	Steps   []exec.Result
	Appends []uint64
	Emits   []EmitResult
}

// AtEmit returns err, the error of the structured Emit at index i of its
// batch, with the number of the Emit in the metadata, as AtStep does for a
// statement.
func AtEmit(i int, err error) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() == reasons.Internal {
		return err
	}
	//msgcheck:allow the value is the decimal digits of the position of the Emit in its batch
	return errors.Join(e.With(dberr.Field(reasons.MetadataEmitIndex, strconv.Itoa(i))), err)
}

// AtSettlement returns err, the error of the structured Settlement at index
// i of its batch, with the number of the Settlement in the metadata, as
// AtStep does for a statement.
func AtSettlement(i int, err error) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() == reasons.Internal {
		return err
	}
	//msgcheck:allow the value is the decimal digits of the position of the Settlement in its batch
	return errors.Join(e.With(dberr.Field(reasons.MetadataSettlementIndex, strconv.Itoa(i))), err)
}

// ExecuteBatch runs the batch b as one transaction, as ExecuteTx runs its
// statements, and returns its result. The structured AppendBatches, then the
// structured Emits, and then the structured Settlements of b run after its
// statements, each in their order, in the same transaction. A batch can have
// any of them and no statement. A batch that sends DDL or a statement of
// authentication cannot also have a structured AppendBatch, Emit, or
// Settlement: the first of them fails with INVALID_REQUEST.
func (p *Processor) ExecuteBatch(ctx context.Context, b Batch) (BatchResult, TxMeta, error) {
	tn, steps, fit, key := b.Tenant, b.Steps, b.Fit, b.Key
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
			return BatchResult{}, TxMeta{}, AtStep(i, err)
		}
		parsed[i] = ps
	}
	if hasDDL && len(b.Appends) > 0 {
		return BatchResult{}, TxMeta{}, AtAppend(0, -1, dberr.New(reasons.InvalidRequest, "cannot mix a structured AppendBatch with DDL or authentication statements in one ExecuteTx; run DDL and authentication statements in a separate ExecuteTx"))
	}
	if hasDDL && len(b.Emits) > 0 {
		return BatchResult{}, TxMeta{}, AtEmit(0, dberr.New(reasons.InvalidRequest, "cannot mix a structured emit with DDL or authentication statements in one ExecuteTx; run DDL and authentication statements in a separate ExecuteTx"))
	}
	if hasDDL && len(b.Settlements) > 0 {
		return BatchResult{}, TxMeta{}, AtSettlement(0, dberr.New(reasons.InvalidRequest, "cannot mix a structured settlement with DDL or authentication statements in one ExecuteTx; run DDL and authentication statements in a separate ExecuteTx"))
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
			return BatchResult{}, TxMeta{}, err
		}
		target = sh
		targetShard = sh.ID()
	} else if p.multiShard {
		target = p.router.Global()
	}
	br := &batchRun{parsed: parsed, pages: pages, steps: steps, appends: b.Appends, emits: b.Emits, settlements: b.Settlements, fit: fit}
	if sp, ok := target.(ShardProcessor); ok && sp.Processor() != p {
		return sp.Processor().executeTxLocal(ctx, tn, br, hasDDL, targetShard, key)
	}
	return p.executeTxLocal(ctx, tn, br, hasDDL, targetShard, key)
}

func (p *Processor) executeTxLocal(ctx context.Context, tn tenant.ID, b *batchRun, hasDDL bool, targetShard string, key *Idempotency) (BatchResult, TxMeta, error) {
	if err := p.begin(kindBatch); err != nil {
		return BatchResult{}, TxMeta{}, err
	}
	defer p.end(kindBatch)
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		return BatchResult{}, TxMeta{}, err
	}
	b.req = newRequest(ctx, tn)
	if key != nil {
		k, err := recordKey(tn, key.Key)
		if err != nil {
			return BatchResult{}, TxMeta{}, err
		}
		release, err := p.inProgress.acquire(ctx, k, nil)
		if err != nil {
			return BatchResult{}, TxMeta{}, err
		}
		defer release()
		b.key = &keyOfBatch{Idempotency: *key, record: k}
	}
	results, err := p.runBatch(ctx, b)
	if err != nil {
		return BatchResult{}, TxMeta{}, err
	}
	var meta TxMeta
	if hasDDL {
		meta = TxMeta{DDL: true, CatalogVersion: b.catalogVersion}
	}
	if b.key != nil && b.key.replayed {
		return BatchResult{}, meta, nil
	}
	p.metrics.TxCommitted(kindBatch)
	if b.key != nil {
		p.records.change(1, b.key.size)
		if b.key.replaced > 0 {
			p.records.change(-1, -b.key.replaced)
		}
	}
	return BatchResult{Steps: results, Appends: b.appended, Emits: b.emitted}, meta, nil
}

// batchRun is a batch that ExecuteTx runs: the account of its request, its
// steps, the steps parsed, and the check of its results before the commit,
// or nil.
//
// The transaction of a run knows each part of the batch by its position in
// the order of the run: the statements from 0, then the structured
// AppendBatches, then the structured Emits, then the structured
// Settlements. So the reads of the parts are in that order, and the first
// read that conflicted belongs to the first part that met a conflict. part
// turns a position back into the index of the part in its own field of the
// request.
type batchRun struct {
	req         *account.Request
	parsed      []*syntax.Parsed
	pages       []exec.PageRequest
	steps       []Step
	appends     []Append
	emits       []Emit
	settlements []exec.Settlement
	fit         func(BatchResult) error
	// appended holds the numbers of the rows of the structured
	// AppendBatches of the last run, and emitted the events of its
	// structured Emits.
	appended []uint64
	emitted  []EmitResult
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
	// usesShared is true when a run detected that a statement in the batch
	// references a SHARED table.
	usesShared bool
}

// appendStep returns the position of the structured AppendBatch i of b in
// the order of the run.
func (b *batchRun) appendStep(i int) int { return len(b.steps) + i }

// emitStep returns the position of the structured Emit i of b in the order
// of the run.
func (b *batchRun) emitStep(i int) int { return len(b.steps) + len(b.appends) + i }

// settleStep returns the position of the structured Settlement i of b in
// the order of the run.
func (b *batchRun) settleStep(i int) int { return b.emitStep(len(b.emits)) + i }

// part returns the field of the metadata that names the part of b at the
// position step in the order of the run, the index of the part in its field
// of the request, and the words that name the kind of the part in a
// message.
func (b *batchRun) part(step int) (field reasons.MetadataField, index int, kind string) {
	switch {
	case step < len(b.steps):
		return reasons.MetadataStepIndex, step, "the statement"
	case step < b.emitStep(0):
		return reasons.MetadataAppendIndex, step - len(b.steps), "the structured AppendBatch"
	case step < b.settleStep(0):
		return reasons.MetadataEmitIndex, step - b.emitStep(0), "the structured Emit"
	}
	return reasons.MetadataSettlementIndex, step - b.settleStep(0), "the structured Settlement"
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
	var shared *snapshot
	if p.isTenantShard() {
		s, shared, err = p.alignSharedSnapshot(ctx, s, b.seen, func(sn *snapshot) (bool, error) {
			return batchReferencesShared(b, sn)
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
	results, err := run(tx, b, p.lead)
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
	for {
		if p.isTenantShard() && b.usesShared {
			if err := p.catchUpCatalog(ctx, p.shardID, shardmap.GlobalID); err != nil {
				return nil, err
			}
		} else if p.multiShard && p.shardID != "" && p.shardID != shardmap.MetaID {
			if err := p.catchUpCatalog(ctx, p.shardID); err != nil {
				return nil, err
			}
		}
		alone, err := p.adj.Alone(ctx)
		if err != nil {
			return nil, err
		}
		s, err := p.snapshot(ctx, alone.LSN(), true)
		if err != nil {
			alone.End()
			return nil, err
		}
		var shared *snapshot
		if p.isTenantShard() {
			need, nerr := batchReferencesShared(b, s)
			if nerr != nil {
				alone.End()
				return nil, errors.Join(nerr, s.Close())
			}
			if need {
				b.usesShared = true
				shared, err = p.openShard0Snapshot(ctx)
				if err != nil {
					alone.End()
					return nil, errors.Join(err, s.Close())
				}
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
			tx = txn.NewWithShared(s, shared, leader{p: p, alone: alone}, b.req)
		} else {
			tx = txn.New(s, leader{p: p, alone: alone}, b.req)
		}
		if done, err := p.recorded(tx, *b); done || err != nil {
			if done && err == nil {
				b.catalogVersion = snapCatalog
			}
			return nil, abort(tx, err)
		}
		if err := p.again(s, *b); err != nil {
			return nil, abort(tx, err)
		}
		results, err := run(tx, b, p.lead)
		if err != nil {
			return nil, abort(tx, err)
		}
		ver, committed, err := p.commitCatalog(ctx, tx, alone.Commit)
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

// run runs the steps of the batch b in tx, with the leader lead, and
// returns the result of each step. Then it runs the structured
// AppendBatches of b, its structured Emits, and its structured Settlements,
// and checks the results with the fit of b. When a step fails, run returns
// its error with the index of the step, when an AppendBatch fails, with the
// index of the AppendBatch, when an Emit fails, with the index of the Emit,
// and when a Settlement fails, with the index of the Settlement. When the
// batch emits events, the commit of tx completes the results, as complete
// does.
func run(tx *txn.Tx, b *batchRun, lead exec.Leader) ([]exec.Result, error) {
	results := make([]exec.Result, len(b.steps))
	for i, s := range b.steps {
		var page exec.PageRequest
		if i < len(b.pages) {
			page = b.pages[i]
		}
		res, err := execute(tx, i, b.parsed[i], s, page, lead, false)
		if err != nil {
			return nil, AtStep(i, err)
		}
		results[i] = res
	}
	if step, err := tx.RunDDLChecks(); err != nil {
		return nil, AtStep(step, err)
	}
	b.appended = make([]uint64, len(b.appends))
	for i, a := range b.appends {
		n, err := appendRows(tx, b.appendStep(i), a, lead)
		if err != nil {
			return nil, AtAppend(i, -1, err)
		}
		b.appended[i] = n
	}
	first := tx.Emits()
	b.emitted = make([]EmitResult, len(b.emits))
	for i, e := range b.emits {
		tx.Statement(b.emitStep(i))
		res, err := emitOne(tx, e, lead)
		if err != nil {
			return nil, AtEmit(i, err)
		}
		b.emitted[i] = res
	}
	for i, s := range b.settlements {
		tx.Statement(b.settleStep(i))
		if err := exec.Settle(tx, s); err != nil {
			return nil, AtSettlement(i, err)
		}
	}
	if err := tx.Failed(); err != nil {
		return nil, err
	}
	out := BatchResult{Steps: results, Appends: b.appended, Emits: b.emitted}
	if b.fit != nil {
		if err := b.fit(out); err != nil {
			return nil, err
		}
	}
	tx.Finish(func(f commitrequest.Finalized) error { return complete(out, first, f, b.fit) })
	if b.key != nil {
		response, err := b.key.Response()
		if err != nil {
			return nil, err
		}
		txAcct := tx.Statement(-1).Transaction()
		accounted := len(response)
		completed := func() ([]byte, error) {
			return finalizeRecordResponse(txAcct, b.key.record, &accounted, &b.key.size, b.key.Response)
		}
		if err := tx.Record(recordMark(b.key.record, recordOfBatch, b.key.Hash, b.key.TTL, response), completed); err != nil {
			return nil, err
		}
		b.key.size = recordSize(b.key.record, response)
	}
	return results, nil
}

// complete completes the result out of a batch with what the commit gave
// the events of its transaction, in f: the rows of each statement that
// returned values that the commit gives, and the events of its structured
// Emits, which are the events of the transaction from the index first, one
// for each structured Emit that did not ignore its event. Then it checks
// the results with fit, when fit is not nil.
func complete(out BatchResult, first int, f commitrequest.Finalized, fit func(BatchResult) error) error {
	for _, r := range out.Steps {
		if r.Complete != nil {
			if err := r.Complete(f.Emits); err != nil {
				return err
			}
		}
	}
	next := first
	for i := range out.Emits {
		if out.Emits[i].Ignored {
			continue
		}
		if next >= len(f.Emits) {
			return fmt.Errorf("the commit gave %d events, and the structured Emit %d of the batch has the event %d", len(f.Emits), i, next)
		}
		out.Emits[i] = emitResult(f.Emits[next])
		next++
	}
	if fit != nil {
		return fit(out)
	}
	return nil
}

// emitResult returns the result of the event to which the commit gave a.
func emitResult(a commitrequest.AssignedEmit) EmitResult {
	return EmitResult{EventID: a.EventID, Seq: a.Seq, EmittedAt: a.EmittedAt, VisibleAt: a.VisibleAt, Receipt: a.Receipt}
}

// emitOne gives tx the event of the structured Emit e, with an ID of
// version 7 from the leader lead, through exec.EmitEvent, as an EMIT gives
// the event of a row, and returns its ID and its receipt, or Ignored. It
// checks the event as an EMIT does: the Stream exists, the tenant follows
// the rules of the transaction, and the parts follow their rules. A name of
// a Stream that breaks the rules of names names no Stream.
func emitOne(tx *txn.Tx, e Emit, lead exec.Leader) (EmitResult, error) {
	schema, name, ok := strings.Cut(e.Stream, ".")
	if !ok {
		schema, name = catalog.PublicName, e.Stream
	}
	s, err := bind.StreamNamed(tx.Catalog(), schema, name, tx.Tenant())
	if err != nil {
		return EmitResult{}, err
	}
	tx.UseStream(s.Def.ID, s.Schema, s.Object)
	ev := access.Event{Type: e.Type, HasOrderingKey: e.OrderingKey != "", OrderingKey: e.OrderingKey, Headers: e.Headers, Payload: e.Payload}
	ev.HasTenant, ev.Tenant = access.EventTenant(s.Stream)
	id := lead.NewV7()
	event, err := access.NewEvent(s.Stream, ev, id)
	if err != nil {
		return EmitResult{}, err
	}
	event.HasName, event.Name = e.Name != "", e.Name
	done, err := exec.EmitEvent(tx, lead, s.Stream, event, e.Visibility)
	if err != nil {
		return EmitResult{}, err
	}
	if done.Ignored {
		return EmitResult{Ignored: true}, nil
	}
	access.WroteStream(tx, s.Stream)
	return EmitResult{EventID: id, Receipt: done.Receipt}, nil
}

// execute runs the statement parsed of the step s in tx, as the statement
// at index i of tx, with the account of the statement and the leader lead.
// Then it checks that tx has not failed, and checks the
// assertion of s. It returns the result of the statement. When it fails, tx
// can hold a part of the writes of the statement, and must not commit.
// interactive is true for a statement of an interactive transaction, whose
// result goes to the client before the commit: its RETURNING cannot read
// the values that the commit gives the events of an EMIT, and fails with
// INVALID_REQUEST.
func execute(tx *txn.Tx, i int, parsed *syntax.Parsed, s Step, page exec.PageRequest, lead exec.Leader, interactive bool) (exec.Result, error) {
	acct := tx.Statement(i)
	p, err := preparePage(tx, parsed, s.Params, false, page.Size > 0)
	if err != nil {
		return exec.Result{}, err
	}
	if e, ok := p.(*plan.Emit); ok && interactive && slices.Contains(e.Deferred, true) {
		return exec.Result{}, dberr.New(reasons.InvalidRequest, "RETURNING of EMIT in an interactive transaction cannot read seq, emitted_at, or visible_at, whose values the commit gives; read them in the response of CommitTx")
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

// appendRows appends the rows of the structured AppendBatch a in tx, as the
// part at the position step of its batch, with the leader lead, and returns
// their number. When it fails, tx can hold a part of the rows, and must not
// commit.
func appendRows(tx *txn.Tx, step int, a Append, lead exec.Leader) (uint64, error) {
	acct := tx.Statement(step)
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
