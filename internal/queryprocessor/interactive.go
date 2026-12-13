package queryprocessor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Begin is what an interactive transaction begins with.
type Begin struct {
	// Tenant is the tenant ID of the transaction, or the zero ID for none.
	Tenant tenant.ID
	// Key is the idempotency key of the transaction, or nil for none.
	Key *InteractiveKey
	// Fit, when it is not nil, checks the answer to the commit with the
	// events that the transaction emitted, when the commit has given them
	// their values and before it appends its entry. When Fit fails, the
	// transaction commits nothing, and Transaction returns the error of Fit.
	Fit func(emits []EmitResult) error
}

// InteractiveKey is the idempotency key of an interactive transaction, and
// what the record of the key holds of its response. The statements of the
// transaction are not compared: a transaction with the same key and tenant
// ID is the same operation.
type InteractiveKey struct {
	// Key is the idempotency key, which the server checked.
	Key string
	// TTL is the time from the commit for which the record is valid.
	TTL time.Duration
	// Response returns the bytes of the response of the commit, with the
	// events emits that the transaction emitted. The commit calls it before
	// it sends its request, and records the bytes as the first response.
	// When the transaction emits events, the commit calls it again with
	// the values that it gives the events, and records those bytes.
	Response func(emits []EmitResult) ([]byte, error)
	// Replay receives the first response of a valid record of the key.
	// fromBatch is true when a batch wrote the record: the response is then
	// the response of the batch. Transaction then runs nothing.
	Replay func(fromBatch bool, response []byte) error
}

// End is how the client ends an interactive transaction. The zero End is
// Rollback.
type End bool

const (
	// Rollback ends the transaction with no effect.
	Rollback End = false
	// Commit commits the transaction.
	Commit End = true
)

// Transaction runs one interactive transaction, which begins with b. It
// counts the transaction in progress, and takes its snapshot of the last
// committed state. Then it calls run with the transaction. run runs the
// statements of the client with Execute, in the order of the client, and
// returns how the client ends the transaction. Transaction then commits the
// transaction, or ends it with no effect. A commit returns after the State
// Machine applied its entry, so a later transaction reads its writes.
//
// The transaction aborts, and commits nothing, when a statement fails, when
// run fails, when ctx ends, when it holds its snapshot past
// snapshotHoldMax, and when the answer to its commit with its events does
// not pass the Fit of b. Its commit does not run it again: a conflict fails it
// with TX_CONFLICT. When a precondition of the transaction does not hold
// after the entries that it conflicted with, the commit fails with the error
// of the precondition instead, as the run of a batch after a conflict does.
//
// While run waits for the client between two statements, the end of ctx
// aborts the transaction at once, and the commit of another transaction
// aborts it when it holds its snapshot past the limit. Execute and the
// commit then fail with the error of the abort.
//
// When b has an idempotency key, Transaction first waits until no other
// transaction with the key is in progress, for at most snapshotHoldMax. The
// transaction reads the record of the key on its snapshot. When the record
// is valid, Transaction gives its first response to Replay, and ends with no
// effect, before run. Otherwise the commit writes the record.
func (p *Processor) Transaction(ctx context.Context, b Begin, run func(*Interactive) (End, error)) error {
	var target Shard
	targetShard := shardmap.GlobalID
	if id, ok := b.Tenant.Get(); ok {
		sh, err := p.router.ShardForTenant(id)
		if err != nil {
			return err
		}
		target = sh
		targetShard = sh.ID()
	} else if p.multiShard {
		target = p.router.Global()
	}
	if sp, ok := target.(ShardProcessor); ok && sp.Processor() != p {
		return sp.Processor().transactionLocal(ctx, b, targetShard, run)
	}
	return p.transactionLocal(ctx, b, targetShard, run)
}

func (p *Processor) transactionLocal(ctx context.Context, b Begin, targetShard string, run func(*Interactive) (End, error)) error {
	if err := p.begin(kindInteractive); err != nil {
		return err
	}
	if err := p.catchUpCatalog(ctx, targetShard); err != nil {
		p.end(kindInteractive)
		return err
	}
	var key *keyOfInteractive
	if b.Key != nil {
		var err error
		if key, err = p.holdKey(ctx, b.Tenant, b.Key); err != nil {
			p.end(kindInteractive)
			return err
		}
		defer key.release()
	}
	lsn, err := p.readLSN(ctx)
	if err != nil {
		p.end(kindInteractive)
		return err
	}
	s, err := p.snapshot(ctx, lsn, false)
	if err != nil {
		p.end(kindInteractive)
		return err
	}
	var shared *snapshot
	if p.isTenantShard() {
		s, shared, err = p.alignSharedSnapshot(ctx, s, 0, func(sn *snapshot) (bool, error) {
			return sn.Catalog().HasSharedTables(sn.Scan)
		})
		if err != nil {
			p.end(kindInteractive)
			return err
		}
	}
	it := &Interactive{p: p, ctx: ctx, tx: p.newTxWithShared(s, shared, newRequest(ctx, b.Tenant)), key: key, fit: b.Fit}
	if key != nil {
		if done, err := it.recorded(); done || err != nil {
			return err
		}
	}
	p.snapshots.watch(s.entry, holderTransaction, it.expire)
	if shared != nil {
		shared.snapshots.watch(shared.entry, holderTransaction, it.expire)
	}
	stop := context.AfterFunc(ctx, func() { it.abort(ctx.Err()) })
	defer stop()
	end, err := run(it)
	switch {
	case err != nil:
		return it.fail(err)
	case end == Rollback:
		return it.rollback()
	}
	return it.commit(ctx)
}

// Interactive is an interactive transaction while Transaction runs it. It
// holds one transaction over one snapshot, from the begin until its end.
// Whatever ends it ends it once: it then closes the transaction, which
// releases the snapshot, and ends the count in progress. Its methods are
// safe for concurrent use.
type Interactive struct {
	p *Processor
	// ctx is the context of the request.
	ctx context.Context

	// mu guards the fields below. A statement and the commit hold it while
	// they run, so the transaction does not end under them.
	mu sync.Mutex
	// tx is the transaction. It is nil after the end.
	tx *txn.Tx
	// err is the reason of the end, which each later call returns: the
	// error with which the transaction aborted, or errEnded.
	err error
	// steps is the number of the statements that ran.
	steps int
	// key is the idempotency key of the transaction, or nil.
	key *keyOfInteractive
	// emitted holds the events that the commit gave the transaction, and
	// fit checks the answer to the commit with them, or is nil.
	emitted []EmitResult
	fit     func(emits []EmitResult) error
}

// Emitted returns the events that the transaction emitted, in their order,
// with the values that its commit gave them. It returns nil before the
// commit, and for a transaction that emitted no event.
func (it *Interactive) Emitted() []EmitResult {
	it.mu.Lock()
	defer it.mu.Unlock()
	return it.emitted
}

// errEnded is the reason of the end of a transaction that committed or
// rolled back.
var errEnded = errors.New("the interactive transaction ended")

// Execute runs the statement of the step s in the transaction, and returns
// its result. The statement reads the writes of the statements before it,
// and runs as a statement of a batch does. When it fails, the transaction
// aborts, and Execute returns the error, with no index of the statement.
// After the transaction ended, Execute runs nothing, and returns the reason
// of the end.
//
// The result can show the numbers that the statement took from the counters
// of the AUTO_INCREMENT columns, before the commit. So Execute first saves
// them in a committed entry: no later term gives them again, even when the
// transaction does not commit.
func (it *Interactive) Execute(s Step) (exec.Result, error) {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return exec.Result{}, it.err
	}
	i := it.steps
	it.steps++
	var res exec.Result
	var page exec.PageRequest
	parsed, err := parse(s.SQL, len(s.Params), statements.RpcTransaction, it.tx.Tenant())
	if err == nil {
		page, err = buildPageRequest(s.SQL, parsed, s.Params, it.tx.Tenant(), s.PageSize, s.PageToken)
	}
	if err == nil {
		res, err = execute(it.tx, i, parsed, s, page, it.p.lead, true)
	}
	if saves := it.tx.Unsaved(); err == nil && len(saves) > 0 {
		err = it.p.adj.SaveNumbers(it.ctx, saves)
	}
	if err != nil {
		it.end(err)
		return exec.Result{}, it.err
	}
	return res, nil
}

// commit commits the transaction, and ends it. It counts the commit, or the
// conflict.
func (it *Interactive) commit(ctx context.Context) error {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return it.err
	}
	tx := it.tx
	wroteBeforeRecord := !tx.WroteNothing()
	tx.Finish(func(f commitrequest.Finalized) error {
		it.emitted = make([]EmitResult, len(f.Emits))
		for i, a := range f.Emits {
			it.emitted[i] = emitResult(a)
		}
		if it.fit != nil {
			return it.fit(it.emitted)
		}
		return nil
	})
	err := it.writeRecord()
	if err == nil && wroteBeforeRecord && it.p.multiShard && it.p.shardID != "" && it.p.shardID != shardmap.MetaID {
		err = it.p.catchUpCatalog(ctx, it.p.shardID)
	}
	if err == nil {
		err = it.p.commit(ctx, tx, it.p.adj.Commit)
	}
	if c, ok := errors.AsType[conflictError](err); ok {
		err = it.p.conflicted(ctx, tx.Preconditions(), c)
	}
	if err != nil {
		it.end(err)
		return it.err
	}
	it.p.metrics.TxCommitted(kindInteractive)
	it.key.committed(it.p.records)
	it.end(errEnded)
	return nil
}

// rollback ends the transaction with no effect. It returns the error of the
// close of the transaction, or the reason of the end when the transaction
// ended before.
func (it *Interactive) rollback() error {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return it.err
	}
	err := it.tx.Close()
	it.end(errEnded)
	return err
}

// fail ends the transaction with err, the failure of the function of the
// server, and returns err, with the error of the close of the transaction.
func (it *Interactive) fail(err error) error {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return err
	}
	it.end(err)
	return it.err
}

// abort ends the transaction with err, when it has not ended. The end of
// the context of the request calls it, and waits for the statement or the
// commit that runs, which the end of the context stops.
func (it *Interactive) abort(err error) {
	it.mu.Lock()
	defer it.mu.Unlock()
	it.end(err)
}

// expire ends the transaction with err, the SNAPSHOT_EXPIRED error of its
// snapshot, when it waits for the client. The commit of another transaction
// calls it. When a statement or the commit runs, expire does nothing: they
// check the limit of the snapshot themselves.
func (it *Interactive) expire(err error) {
	if !it.mu.TryLock() {
		return
	}
	defer it.mu.Unlock()
	it.end(err)
}

// end ends the transaction with the reason err, when it has not ended: it
// closes the transaction, which releases its snapshot, and ends its count in
// progress. The reason holds the error of the close too. The caller holds
// mu.
func (it *Interactive) end(err error) {
	if it.tx == nil {
		return
	}
	if cerr := it.tx.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	it.tx, it.err = nil, err
	it.p.end(kindInteractive)
}

// conflicted returns the error of the commit of an interactive transaction
// that the Adjudicator aborted, as c tells: TX_CONFLICT. When one of the
// preconditions of the transaction does not hold on the state after the
// entries that it conflicted with, it returns the error of that
// precondition instead.
func (p *Processor) conflicted(ctx context.Context, preconditions []txn.Required, c conflictError) error {
	s, err := p.snapshot(ctx, c.last, false)
	if err != nil {
		return err
	}
	err = p.recheck(s, kindInteractive, preconditions, c.reason == commitrequest.HistoryLimit)
	if err == nil {
		err = interactiveConflict(c)
	}
	if cerr := s.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	return err
}

// interactiveConflict returns the TX_CONFLICT error of an interactive
// transaction whose commit the Adjudicator aborted, as c tells. Its
// metadata names the read that conflicted, with no stepIndex.
func interactiveConflict(c conflictError) error {
	switch c.reason {
	case commitrequest.HistoryLimit:
		return dberr.New(reasons.TxConflict, "the transaction committed nothing, because the history of the committed writes dropped an entry after its snapshot at its budget, so its conflicts cannot be checked; run the transaction again from its begin")
	case commitrequest.BeforeFloor:
		return dberr.New(reasons.TxConflict, "the transaction committed nothing, because its snapshot is before the history of the committed writes of the leader, which begins at the start of its term, so its conflicts cannot be checked; run the transaction again from its begin")
	case commitrequest.Conflict:
	}
	if read := conflictRead(c.read); read != "" {
		//msgcheck:allow the words name a table, a key, and columns, which an error can hold
		return dberr.New(reasons.TxConflict, fmt.Sprintf("the transaction committed nothing, because a transaction that committed after its snapshot wrote into a range that it read: %s; run the transaction again from its begin", read),
			conflictFields(c.read, nil)...)
	}
	return dberr.New(reasons.TxConflict, "the transaction committed nothing, because a transaction that committed after its snapshot wrote into a range that it read; run the transaction again from its begin")
}
