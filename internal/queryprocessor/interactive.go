package queryprocessor

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/stepbind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Begin is what an interactive transaction begins with.
type Begin struct {
	// Tenant is the tenant ID of the transaction, or the zero ID for none.
	Tenant tenant.Key
	// Key is the idempotency key of the transaction, or nil for none.
	Key *InteractiveKey
	// ReadOnly is true for a transaction that only reads its snapshot: each
	// of its statements is SELECT or EXPLAIN of a SELECT, and its commit
	// carries no statement. It records no read, and its end sends nothing
	// to the Journal. It has no Key.
	ReadOnly bool
	// Fence is the digest of the fence_token of the begin, or the zero
	// Digest when it has none. A transaction of a tenant passes the fence
	// of the tenant with it (fences.go).
	Fence fencetoken.Digest
}

// InteractiveKey is the idempotency key of an interactive transaction, and
// what the record of the key holds of its begin and of its response. The
// statements of the transaction are not compared, as a run again can send
// other statements: a transaction with the same key and the same begin is
// the same operation.
type InteractiveKey struct {
	// Key is the idempotency key, which the server checked.
	Key string
	// TTL is the time from the commit for which the record is valid.
	TTL time.Duration
	// Hash is the hash of the begin without its tag. A begin with the same
	// key is the same begin when it has the same hash.
	Hash [sha256.Size]byte
	// Response returns the bytes of the response of the commit. The commit
	// calls it before it sends its request, and records the bytes as the
	// first response. When the statements of the commit emit events, the
	// commit calls it again after it completed their results.
	Response func() ([]byte, error)
	// Replay receives the first response of a valid record of the key with
	// the same hash, and the catalog version of the snapshot of the begin
	// that read the record. Transaction then runs nothing.
	Replay func(response []byte, catalogVersion logentry.LSN) error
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
// run fails, when ctx ends, and when it holds its snapshot past
// snapshotHoldMax. Its commit does not run it again: a conflict fails it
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
		sh, err := p.router.ShardForTenant(b.Tenant.TypeID(), id)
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

func (p *Processor) transactionLocal(ctx context.Context, b Begin, targetShard ids.ShardID, run func(*Interactive) (End, error)) error {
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
		key.fence = b.Fence
		defer key.release()
	}
	// On a Tenant Shard, the transaction waits for the commits of its
	// tenant whose reads of SHARED tables the node was checking, and
	// records the LSN that the projection of the SHARED tables holds,
	// before it takes its snapshot. It reads the projection only at its
	// first read of a SHARED table, as lazyShared says.
	var floor logentry.LSN
	if p.isTenantShard() {
		if err := p.adj.WaitRefTickets(ctx, refTenant(b.Tenant)); err != nil {
			p.end(kindInteractive)
			return err
		}
		floor = p.ref.PublishedLSN()
	}
	s, err := p.confirmedSnapshot(ctx, 0)
	if err != nil {
		p.end(kindInteractive)
		return err
	}
	var shared *lazyShared
	if p.isTenantShard() {
		has, err := s.Catalog().HasSharedTables(s.Scan)
		if err != nil {
			p.end(kindInteractive)
			return errors.Join(err, s.Close())
		}
		if has {
			shared = &lazyShared{p: p, ctx: ctx, local: s, floor: floor}
		}
	}
	req := newRequest(ctx, b.Tenant)
	var tx *txn.Tx
	if shared != nil {
		tx = txn.NewWithShared(s, shared, leader{p: p}, req)
	} else {
		tx = p.newTx(s, req)
	}
	it := &Interactive{p: p, ctx: ctx, tx: tx, key: key, readOnly: b.ReadOnly, catalog: s.Catalog().Version()}
	if shared != nil {
		shared.expire = it.expire
	}
	if b.ReadOnly {
		it.tx.ReadOnly()
	}
	if err := it.admit(s, b.Fence); err != nil {
		return err
	}
	if key != nil && !it.takeOver {
		if done, err := it.recorded(); done || err != nil {
			return err
		}
	}
	p.snapshots.watch(s.entry, holderTransaction, it.expire)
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
	// inserts holds the last inserted row per table for last_insert_value().
	inserts exec.LastInserts
	// key is the idempotency key of the transaction, or nil.
	key *keyOfInteractive
	// readOnly is the ReadOnly of the Begin of the transaction.
	readOnly bool
	// catalog is the catalog version of the snapshot.
	catalog logentry.LSN
	// takeOver is true for a write transaction that the fence of its begin
	// refuses unless its first statement passes the fence, and that reads
	// the record of its key only after that statement.
	takeOver bool
}

// CatalogVersion returns the catalog version of the snapshot of the
// transaction.
func (it *Interactive) CatalogVersion() logentry.LSN { return it.catalog }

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
	res, err := it.run(s, errInteractiveDeferred)
	if saves := it.tx.Unsaved(); err == nil && len(saves) > 0 {
		err = it.p.adj.SaveNumbers(it.ctx, saves)
	}
	if err != nil {
		it.end(err)
		return exec.Result{}, it.err
	}
	return res, nil
}

// run runs the statement of the step s in the transaction, as the next
// statement of the transaction, and returns its result. deferred is as
// execute takes it. The caller holds mu.
func (it *Interactive) run(s Step, deferred error) (exec.Result, error) {
	return it.runAt(s, deferred, 0, nil, nil)
}

// runAt runs step s as the next absolute statement in the transaction while
// keeping commit-local stepIndex, earlier commit results, and binder separate
// from the transaction's absolute statement counter. The caller holds mu.
func (it *Interactive) runAt(s Step, deferred error, stepIndex int, results []exec.Result, binder *stepbind.Resolver) (exec.Result, error) {
	absStmtNum := it.steps
	it.steps++
	parsed, err := parseStep(s, statements.RpcTransaction, it.tx.Tenant())
	if err == nil && it.readOnly {
		err = readOnlyStatement(parsed)
	}
	if err == nil {
		err = checkPageStatement(parsed, s.PageSize, s.PageToken)
	}
	if err != nil {
		return exec.Result{}, err
	}
	var page exec.PageRequest
	if s.PageSize > 0 {
		page = exec.PageRequest{Size: s.PageSize, Token: s.PageToken}
	}
	changes := fenceStatement(parsed.Statement)
	if !changes {
		if err := it.checkFence(); err != nil {
			return exec.Result{}, err
		}
	}
	res, err := execute(it.tx, it.p.plans, absStmtNum, stepIndex, parsed, s, page, it.p.lead, it.readOnly, deferred, nil, &it.inserts, results, binder)
	if err == nil && changes {
		err = it.checkFence()
	}
	if err == nil && it.takeOver {
		err = it.recordedAfterTakeOver()
	}
	if err != nil {
		return exec.Result{}, err
	}
	return res, nil
}

// CommitSteps runs steps, the statements that the commit of the transaction
// carries, in their order, after the statements that ran. Their results go
// to the client with the commit, so a RETURNING can read the values that
// the commit gives the events of an EMIT. CommitSteps checks the results
// with fit, when fit is not nil, and the commit completes them and calls
// fit again, as the commit of a batch does. The caller then ends the
// transaction with Commit.
//
// When a statement fails, the transaction aborts, and CommitSteps returns
// the error with the index of the statement in steps. A TX_CONFLICT has no
// index: its metadata names the read that conflicted. A read-only
// transaction carries no statement in its commit: CommitSteps then fails
// with INVALID_REQUEST, and the transaction aborts.
func (it *Interactive) CommitSteps(steps []Step, fit func([]exec.Result) error) error {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return it.err
	}
	if it.readOnly {
		it.end(dberr.New(reasons.InvalidRequest, "the commit of a read-only transaction carries a statement; a read-only transaction runs SELECT before its commit, and its commit carries no statement"))
		return it.err
	}
	results := make([]exec.Result, len(steps))
	binder := newStepBinder(steps)
	for j, s := range steps {
		res, err := it.runAt(s, nil, j, results[:j], binder)
		if err != nil {
			if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.TxConflict {
				err = AtStep(j, err)
			}
			it.end(err)
			return it.err
		}
		results[j] = res
	}
	err := it.tx.CheckLive()
	if err == nil && fit != nil {
		err = fit(results)
	}
	if err != nil {
		it.end(err)
		return it.err
	}
	it.tx.Finish(func(f commitrequest.Finalized) error { return complete(results, f, fit) })
	return nil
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
	if err := it.checkFence(); err != nil {
		it.end(err)
		return it.err
	}
	wroteBeforeRecord := !tx.WroteNothing()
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
	s, err := p.confirmedSnapshot(ctx, c.last)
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
	if read, ok := conflictRead(c.read); ok {
		return dberr.NewMsg(reasons.TxConflict, dberr.Sprintf("the transaction committed nothing, because a transaction that committed after its snapshot wrote into a range that it read: %s; run the transaction again from its begin", read),
			conflictFields(c.read, nil)...)
	}
	return dberr.New(reasons.TxConflict, "the transaction committed nothing, because a transaction that committed after its snapshot wrote into a range that it read; run the transaction again from its begin")
}

// lazyShared is the snapshot of the SHARED tables of an interactive
// transaction on a Tenant Shard. The begin of the transaction records
// floor, the LSN that the projection of the SHARED tables held, before it
// takes the snapshot of the Tenant Shard, and talks to no other shard. At
// the first read of a SHARED table, lazyShared pins a snapshot of the
// projection at or after floor, whose catalog version must be that of the
// snapshot of the Tenant Shard: when the catalog of the projection is older,
// it catches the catalog of the Global Shard up first, and when it is newer,
// the read fails with TX_CONFLICT. For each SHARED table that the transaction
// reads, first then and later at its first read, it checks that no entry
// of the Global Shard after floor wrote into the table: the table then
// reads at the pinned snapshot as it was at floor, which was the last state
// before the snapshot of the Tenant Shard. A failed check fails the read
// with TX_CONFLICT. The statements of the transaction run one at a time,
// so lazyShared needs no lock.
type lazyShared struct {
	p   *Processor
	ctx context.Context
	// local is the snapshot of the Tenant Shard.
	local *snapshot
	floor logentry.LSN
	// pinned is the snapshot of the projection, or nil before the first
	// read of a SHARED table.
	pinned *snapshot
	// verified holds the SHARED tables whose check passed.
	verified map[ids.ObjectID]struct{}
	// expire is the expiry of the transaction, for the pinned snapshot.
	expire func(error)
}

var _ txn.Snapshot = (*lazyShared)(nil)

// Columnar reports false: the SHARED tables have no columnar projection.
func (l *lazyShared) Columnar() (txn.ColumnarReader, bool) { return nil, false }

// errSharedMoved is the failure of a read of a SHARED table that an entry of
// the Global Shard after the begin of the transaction changed.
func errSharedMoved() error {
	return dberr.New(reasons.TxConflict, "the transaction read a SHARED table that a transaction that committed after its begin changed, or whose definition changed; run the transaction again from its begin")
}

// verify pins the snapshot of the projection, when it is not pinned yet, and
// checks the SHARED table of key, when it did not check it before.
func (l *lazyShared) verify(key []byte) error {
	id, ok := keyroute.RowDataTable(key)
	if l.pinned == nil {
		if err := l.p.ref.Wait(l.ctx, l.floor); err != nil {
			return err
		}
		pinned, err := l.p.refSnapshot()
		if err != nil {
			return err
		}
		if ver := l.local.CatalogVersion(); pinned.CatalogVersion() < ver {
			if err := pinned.Close(); err != nil {
				return err
			}
			if pinned, err = l.catchUp(ver); err != nil {
				return err
			}
		}
		if pinned.CatalogVersion() != l.local.CatalogVersion() {
			return errors.Join(errSharedMoved(), pinned.Close())
		}
		l.pinned = pinned
		if l.expire != nil {
			l.p.snapshots.watch(pinned.entry, holderTransaction, l.expire)
		}
	}
	if !ok {
		return nil
	}
	if _, done := l.verified[id]; done {
		return nil
	}
	spans := []keyspace.Span{tablekey.TableRowGroupSpan(id), tablekey.IndexEntryGroupSpan(id), tablekey.UniqueEntryGroupSpan(id), tablekey.RowIdMapGroupSpan(id)}
	reads := make([]commitrequest.Range, len(spans))
	for i, sp := range spans {
		reads[i] = commitrequest.Range{Lower: sp.Start, Upper: sp.End}
	}
	if _, _, conflict := l.p.ref.Check(l.floor, reads); conflict {
		return errSharedMoved()
	}
	if l.verified == nil {
		l.verified = map[ids.ObjectID]struct{}{}
	}
	l.verified[id] = struct{}{}
	return nil
}

// catchUp catches the catalog of the Global Shard up with the catalog
// version ver of the snapshot of the Tenant Shard, and returns a snapshot of
// the projection after it. The catalog of the Global Shard can then be past
// ver, when a later change of the catalog came first.
func (l *lazyShared) catchUp(ver logentry.LSN) (*snapshot, error) {
	if err := l.p.router.CatchUpCatalog(l.ctx, ver, shardmap.GlobalID); err != nil {
		return nil, err
	}
	if _, err := l.p.ref.ReadIndex(l.ctx); err != nil {
		return nil, err
	}
	return l.p.refSnapshot()
}

func (l *lazyShared) Get(key []byte) ([]byte, bool, error) {
	if err := l.verify(key); err != nil {
		return nil, false, err
	}
	return l.pinned.Get(key)
}

func (l *lazyShared) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := l.verify(lower); err != nil {
		return err
	}
	return l.pinned.Scan(lower, upper, fn)
}

func (l *lazyShared) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := l.verify(lower); err != nil {
		return err
	}
	return l.pinned.ScanReverse(lower, upper, fn)
}

// Cursor returns a RangeCursor that checks the SHARED table of each range
// that it reads.
func (l *lazyShared) Cursor() (cursor.RangeCursor, error) { return &lazyCursor{l: l}, nil }

// StreamEvent fails: the projection holds no event.
func (l *lazyShared) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	return nil, fmt.Errorf("read the event at position %d of the stream %d: the snapshot of the SHARED tables holds no event", pos, id)
}

// LSN returns the LSN of the pinned snapshot, or floor before it.
func (l *lazyShared) LSN() logentry.LSN {
	if l.pinned == nil {
		return l.floor
	}
	return l.pinned.LSN()
}

func (l *lazyShared) Taken() time.Time {
	if l.pinned == nil {
		return l.local.Taken()
	}
	return l.pinned.Taken()
}

// Catalog returns the catalog of the snapshot of the Tenant Shard, which the
// pinned snapshot has too.
func (l *lazyShared) Catalog() *catalog.Version { return l.local.Catalog() }

func (l *lazyShared) Check() error {
	if l.pinned == nil {
		return nil
	}
	return l.pinned.Check()
}

func (l *lazyShared) Close() error {
	if l.pinned == nil {
		return nil
	}
	return l.pinned.Close()
}

// lazyCursor is a RangeCursor of a lazyShared. It opens the RangeCursor of
// the pinned snapshot at its first read.
type lazyCursor struct {
	l *lazyShared
	c cursor.RangeCursor
}

func (c *lazyCursor) open(lower []byte) error {
	if err := c.l.verify(lower); err != nil {
		return err
	}
	if c.c != nil {
		return nil
	}
	cur, err := c.l.pinned.Cursor()
	if err != nil {
		return err
	}
	c.c = cur
	return nil
}

func (c *lazyCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := c.open(lower); err != nil {
		return err
	}
	return c.c.Scan(lower, upper, fn)
}

func (c *lazyCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := c.open(lower); err != nil {
		return err
	}
	return c.c.ScanReverse(lower, upper, fn)
}

func (c *lazyCursor) Close() error {
	if c.c == nil {
		return nil
	}
	return c.c.Close()
}
