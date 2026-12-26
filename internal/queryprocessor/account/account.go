// Package account counts what one request holds, and the work of its loops,
// against the limits of their owners.
//
// The accounts nest as their owners do. A Request has one Transaction at a
// time: each run of a batch, and the read of a query, has its own. A
// Transaction has one Statement at a time. The account of a query is a
// Transaction too: a query holds a snapshot as a transaction does, and adds
// nothing to the writes or to the record of the reads.
//
// Each owner has its limits:
//
//	owner        quantity                       limit          error
//	statement    working memory                 MemoryMax        SIZE_LIMIT_EXCEEDED, limit=statement_memory
//	statement    ORDER BY key of a row of page  PageOrderKeyMax  SIZE_LIMIT_EXCEEDED, limit=page_order_key
//	transaction  writes                         WritesMax        TX_TOO_LARGE, limit=writes
//	transaction  record of the reads            ReadRecordMax    TX_TOO_LARGE, limit=read_record
//	transaction  time that it holds a snapshot  expired          SNAPSHOT_EXPIRED
//
// A Statement also tracks per-execution peak computed-value bytes
// (MaxValueBytes), cumulative logical scanned bytes (ScannedBytes), and
// paginated page scan bytes (PageScannedBytes) on its root account for
// statement and tenant statistics.
//
// The function expired, which Request.Transaction takes, decides the end of
// the snapshot. The request has no limit of its own. The end of its context
// cancels it, and each of its accounts then fails with the error of the
// context. The size of a request message and of the response of a batch are
// limits on one message, which the server measures once, so they are not in
// the account.
//
// A structure that grows adds to the account and subtracts from it, and
// holds no count of its own. The account counts encoded bytes, with one
// function for each rule: WriteSize, KeyReadSize, RangeReadSize, and
// ReverseBitmapReadSize. A row
// that a statement holds counts the bytes of its key and of its value as the
// table stores them: the size that the scan of the rows gives, or for a row
// that an UPDATE writes, the size of the encoded row. A
// test recounts the content of a structure with the same rule, and compares
// the result with the count of the account.
//
// An account refuses a growth over a limit: it does not count it, and
// returns the error of the limit. The structure then does not take the item.
// So the count of a limit is never over the limit, and a test reaches the
// limit exactly, and passes it by one byte.
//
// A loop that runs once for each row or key calls Pass for each turn, and a
// loop that handles a batch of rows at a time calls PassRows with the batch
// row count and byte size. An evaluation of an expression calls Pass for each
// step whose time grows with the size of its values, so that the evaluation
// of one row is counted too. After a fixed amount of work, Pass and PassRows
// check that the request was not canceled, and that the transaction has not
// held its snapshot past its limit. Only a check starts that amount again: a
// loop that yields its seat or starts a ForkJoin in each turn still checks.
//
// An account is not safe for concurrent use.
package account

import (
	"context"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The limits of the quantities in bytes.
const (
	// MemoryMax is the limit of the working memory of a statement: the rows
	// that the statement holds, such as to sort them.
	MemoryMax = 64 << 20
	// WritesMax is the limit of the writes of a transaction.
	WritesMax = 64 << 20
	// ReadRecordMax is the limit of the record of the reads of a
	// transaction.
	ReadRecordMax = 4 << 20
	// PageOrderKeyMax is the limit of the ORDER BY key of one row of a
	// paginated statement: the values of its completed ORDER BY on the row,
	// which a page token holds.
	PageOrderKeyMax = 64 << 10
)

// passWork is the amount of work after which Pass checks the cancellation
// and the snapshot. A turn of a loop is one unit of work, and each KiB that
// the turn handles is one more unit. So a loop checks at least once for
// each passWork rows or keys, and for each passWork KiB.
//
// A check reads the leader time under a lock that every request shares. It
// takes about as long as four comparisons of a sort, the cheapest turn, and
// half a turn of a scan of small rows. At this amount, the checks take less
// than 0.5% of the time of a sort, and less of the other loops. A loop runs
// for a small part of a millisecond between two checks, and a row of the
// largest size takes a few milliseconds alone. The benchmarks of the Query
// Processor measure these times.
const passWork = 1024

// passUnitBytes is the number of the bytes that make one unit of work.
const passUnitBytes = 1024

// Class is the class of the work of a request.
type Class uint8

const (
	// User is the work that a client asks for.
	User Class = iota + 1
	// Internal is the work that the server does for itself.
	Internal
	// Background is the work of a job.
	Background
)

// Request is the account of one request. It carries the tenant ID, the
// optional request tag, the trace ID, and the class of the request, and the
// context whose end cancels it.
type Request struct {
	ctx     context.Context
	tenant  tenant.Key
	class   Class
	Tag     opt.Val[ids.Tag]
	TraceID ids.TraceID
}

// NewRequest returns the account of a request with the tenant ID tenant, or
// the zero ID for a request with none, and of the class class, which ctx
// cancels.
func NewRequest(ctx context.Context, tenant tenant.Key, class Class) *Request {
	return &Request{ctx: ctx, tenant: tenant, class: class}
}

// Tenant returns the tenant ID of the request, or the zero ID when it has
// none.
func (r *Request) Tenant() tenant.Key { return r.tenant }

// Context returns the context whose end cancels the request.
func (r *Request) Context() context.Context { return r.ctx }

// Class returns the class of the work of the request.
func (r *Request) Class() Class { return r.class }

// Transaction returns the account of a new transaction of r, or of the read
// of a query. expired returns SNAPSHOT_EXPIRED when the transaction has held
// its snapshot past its limit, and nil before.
func (r *Request) Transaction(expired func() error) *Transaction {
	return &Transaction{req: r, expired: expired}
}

// Transaction is the account of one transaction: its writes, the record of
// its reads, and the time for which it holds its snapshot.
type Transaction struct {
	req     *Request
	expired func() error
	// writes and reads are the counts of the writes and of the record of
	// the reads.
	writes, reads int64
	// work is the work of the loops since the last check. Only a check
	// resets it, so no other method can put off the next check.
	work int
	// handed is the part of work that turn already counts.
	handed int
	// turn tracks heavy-statement seat admission and wait duration when
	// enabled by EnableSeats.
	turn seats.Turn
	// err is the first failure of the transaction: a growth over a limit,
	// the end of the snapshot, or the cancellation of the request.
	err error
}

// EnableSeats opts t into heavy-statement seat admission on pool, reporting
// wait and compute counts to stmt. Calling EnableSeats with a nil pool is a
// no-op.
func (t *Transaction) EnableSeats(pool *seats.Pool, stmt *seats.Statement) {
	t.turn.Enable(pool, stmt)
}

// ResetTurn clears per-statement work units and heavy state while preserving
// cumulative WaitDuration. Only the top-level statement owner calls ResetTurn
// at statement start; Transaction.Statement never calls it.
func (t *Transaction) ResetTurn() {
	t.work, t.handed = 0, 0
	t.turn.Reset()
}

// Yield releases any held seat before a non-disk wait and marks a heavy turn
// so the very next Pass immediately re-acquires a seat before doing more work.
func (t *Transaction) Yield() {
	t.turn.Yield()
}

// ReleaseTurn releases any held seat without requesting immediate
// re-acquisition. It is safe to call more than once.
func (t *Transaction) ReleaseTurn() {
	t.turn.Release()
}

// FinishStatement releases any held seat, records the statement's wait
// duration on the pool's observer if the statement waited for a seat, and
// detaches t from its Pool and Statement while preserving WaitDuration. A
// caller starting another statement re-attaches with EnableSeats.
func (t *Transaction) FinishStatement() {
	t.turn.FinishStatement()
}

// WaitDuration returns the cumulative time that the goroutine of t spent
// waiting for a heavy-statement seat, across the statements of this
// transaction attempt. It excludes the waits of the parallel ForkJoin children
// of t, which overlap each other.
func (t *Transaction) WaitDuration() time.Duration {
	return t.turn.WaitDuration()
}

// WorkUnits returns the cumulative work units recorded in the current
// statement, including units buffered since the last check.
func (t *Transaction) WorkUnits() seats.Units {
	return t.turn.Units() + seats.Units(t.work-t.handed)
}

// Part returns a child Transaction sharing t's Request, Pool, and Statement
// tracker and inheriting t's heavy state for a ForkJoin worker.
func (t *Transaction) Part(expired func() error) *Transaction {
	t.handWork()
	return &Transaction{req: t.req, expired: expired, turn: t.turn.Part()}
}

// InheritTurn copies parent's Pool, Statement tracker, and heavy state into t
// before a ForkJoin worker starts.
func (t *Transaction) InheritTurn(parent *Transaction) {
	if parent == nil {
		return
	}
	parent.handWork()
	t.turn.InheritFrom(&parent.turn)
}

func (t *Transaction) mergeTurn(child *Transaction) {
	if child == nil {
		return
	}
	child.handWork()
	t.turn.MergeFrom(&child.turn)
}

// handWork counts in turn the work that turn does not yet count, so that a
// ForkJoin sees the heavy state of its parent and the units of its child. It
// leaves the work since the last check as it is.
func (t *Transaction) handWork() {
	t.turn.AddUnits(seats.Units(t.work - t.handed))
	t.handed = t.work
}

// takeWork returns the work that turn does not yet count, and starts the work
// since the last check again.
func (t *Transaction) takeWork() seats.Units {
	u := seats.Units(t.work - t.handed)
	t.work, t.handed = 0, 0
	return u
}

// Request returns the account of the request of t.
func (t *Transaction) Request() *Request { return t.req }

// Err returns the first failure of t, or nil.
func (t *Transaction) Err() error { return t.err }

// Check checks now that the request of t was not canceled, and that t has
// not held its snapshot past its limit. It returns the first failure of t,
// and keeps returning it.
func (t *Transaction) Check() error {
	if t.err != nil {
		return t.err
	}
	if err := t.req.ctx.Err(); err != nil {
		return t.fail(err)
	}
	if err := t.expired(); err != nil {
		return t.fail(err)
	}
	return nil
}

// Pass counts one turn of a loop that runs once for each row or key, which
// handles size bytes. After passWork units of work, Pass checks t as Check
// does. It returns the first failure of t, at once when t failed before.
func (t *Transaction) Pass(size int) error {
	return t.PassRows(1, size)
}

// PassRows counts rows turns of a loop that handles bytes bytes together.
// After passWork units of work (or immediately when a heavy turn yielded),
// PassRows checks t as Check does and steps the heavy-statement Turn with the
// elapsed work units. It returns the first failure of t, at once when t failed
// before. Non-positive rows or bytes count as 0.
func (t *Transaction) PassRows(rows, bytes int) error {
	if t.err != nil {
		return t.err
	}
	t.work += max(rows, 0) + max(bytes, 0)/passUnitBytes
	if t.turn.NeedsCheck() {
		if err := t.turn.Step(t.req.ctx, t.takeWork(), t.Check); err != nil {
			return t.fail(err)
		}
		return nil
	}
	if t.work < passWork {
		return nil
	}
	work := t.takeWork()
	if err := t.Check(); err != nil {
		return err
	}
	if err := t.turn.Step(t.req.ctx, work, t.Check); err != nil {
		return t.fail(err)
	}
	return nil
}

// fail keeps err as the failure of t, unless t failed before, and returns
// the failure of t.
func (t *Transaction) fail(err error) error {
	if t.err == nil {
		t.err = err
	}
	return t.err
}

// Writes returns the count of the writes of t.
func (t *Transaction) Writes() int64 { return t.writes }

// ReadRecord returns the count of the record of the reads of t.
func (t *Transaction) ReadRecord() int64 { return t.reads }

// WriteSize returns the counted size of the last write of a transaction at
// key: value is nil for a delete, which counts len(key) (including row_cell
// deletes so the log entry stays bounded); a put counts
// rowvalue.CountedSize(key, value), which is 0 for row_cell puts and the
// inline-equivalent size for table_row puts.
func WriteSize(key, value []byte) int64 {
	if value == nil {
		return int64(len(key))
	}
	return rowvalue.CountedSize(key, value)
}

// Write counts the write of value at key, the first write of t at key. value
// is nil for a delete. It refuses the write with TX_TOO_LARGE when the writes
// would grow over WritesMax, or when t failed before.
func (t *Transaction) Write(key, value []byte) error {
	return t.changeWrites(0, WriteSize(key, value))
}

// WriteOfSize counts the write at key of a value of size bytes, which a
// later step fills. It refuses the write as Write does.
func (t *Transaction) WriteOfSize(key []byte, size int) error {
	return t.changeWrites(0, int64(len(key)+size))
}

// Replace counts the write of value at key, which replaces old, the last
// write of t at key. value and old are nil for a delete. It refuses the write
// as Write does, when the writes grow. A write that does not make the writes
// grow is always counted.
func (t *Transaction) Replace(key, old, value []byte) error {
	return t.changeWrites(WriteSize(key, old), WriteSize(key, value))
}

// Unwrite removes value, the last write of t at key, from the count of the
// writes. value is nil for a delete.
func (t *Transaction) Unwrite(key, value []byte) { t.writes -= WriteSize(key, value) }

// UnwriteOfSize removes a write at key of size bytes from the count of the
// writes.
func (t *Transaction) UnwriteOfSize(key []byte, size int) { t.writes -= int64(len(key) + size) }

// RestoreCounts sets the byte counts of the writes and of the record of the
// reads back to writes and reads when rolling back a savepoint. It does not
// clear a prior failure recorded on t.
func (t *Transaction) RestoreCounts(writes, reads int64) {
	t.writes, t.reads = writes, reads
}

// changeWrites removes the size removed from the count of the writes, and
// adds the size added, unless the count grows over WritesMax, or grows when
// t failed before.
func (t *Transaction) changeWrites(removed, added int64) error {
	n := t.writes - removed + added
	if added > removed {
		if t.err != nil {
			return t.err
		}
		if n > WritesMax {
			return t.fail(dberr.New(reasons.TxTooLarge, fmt.Sprintf("the writes of the transaction reach %d bytes, over the limit of %d bytes", n, WritesMax),
				dberr.Field(reasons.MetadataLimit, "writes")))
		}
	}
	t.writes = n
	return nil
}

// KeyReadSize returns the size of the read of key alone in the record of the
// reads: the bytes of key.
func KeyReadSize(key []byte) int64 { return int64(len(key)) }

// RangeReadSize returns the size of the read of the range from lower up to
// upper in the record of the reads: the bytes of its two ends. A nil upper
// counts no byte.
func RangeReadSize(lower, upper []byte) int64 { return int64(len(lower) + len(upper)) }

// ReverseBitmapReadSize returns the size of a reverse bitmap read in the
// record of the reads: the bytes of its reverse prefix, and the bytes of the
// canonical encoding of its set of row IDs. The size depends on the set
// alone, and not on how the set is held in memory.
func ReverseBitmapReadSize(prefix []byte, canonicalBitmapBytes int) int64 {
	return int64(len(prefix) + canonicalBitmapBytes)
}

// AddReadRecord changes the size of the record of the reads by delta. A
// negative delta is the shrink of a read that the record replaced with a
// smaller one. It refuses a growth over ReadRecordMax as ReadKey does, and
// then changes nothing.
func (t *Transaction) AddReadRecord(delta int64) error { return t.addRead(delta) }

// ReadKey counts the read of key alone in the record of the reads. It
// refuses the read with TX_TOO_LARGE when the record would grow over
// ReadRecordMax, or when t failed before.
func (t *Transaction) ReadKey(key []byte) error { return t.addRead(KeyReadSize(key)) }

// ReadRange counts the read of the range from lower up to upper in the
// record of the reads. It refuses the read as ReadKey does.
func (t *Transaction) ReadRange(lower, upper []byte) error {
	return t.addRead(RangeReadSize(lower, upper))
}

// addRead adds the size n to the record of the reads, unless the record
// grows over ReadRecordMax, or t failed before.
func (t *Transaction) addRead(n int64) error {
	if t.err != nil {
		return t.err
	}
	if total := t.reads + n; total > ReadRecordMax {
		return t.fail(dberr.New(reasons.TxTooLarge, fmt.Sprintf("the record of the ranges that the transaction read reaches %d bytes, over the limit of %d bytes", total, ReadRecordMax),
			dberr.Field(reasons.MetadataLimit, "read_record")))
	}
	t.reads += n
	return nil
}

// Statement returns the account of a new statement of t.
func (t *Transaction) Statement() *Statement { return &Statement{tx: t} }

// Statement is the account of one statement: its working memory. The
// statement holds its rows until it ends, and its account ends with it.
//
// A part of a statement that runs several times, such as a subquery that
// runs once for each row, holds the rows of one run only until that run
// ends. Each run takes its own account from Scope, counts its rows in it,
// and releases it at its end. The working memory of the statement counts
// the rows of the scopes that are not released, so its limit is the limit
// of what the statement holds at one time.
type Statement struct {
	tx *Transaction
	// whole is the account of the statement, when s is the account of a
	// scope of it. It is nil for the account of the statement.
	whole *Statement
	// parent is the Statement from which Scope created s, or nil for the
	// root Statement.
	parent *Statement
	// memory is the count of the working memory: of the statement with its
	// scopes, or of the rows that a scope holds itself.
	memory int64
	// peak is the highest working memory held by the statement at one time,
	// maintained on the root Statement (whole == nil).
	peak int64
	// activeScopes is the number of currently active child scopes on the root
	// Statement (whole == nil).
	activeScopes int
	// orderKeyPeak is the largest ORDER BY key of a row of a page that the
	// statement recorded, maintained on the root Statement (whole == nil).
	orderKeyPeak int64
	// maxValueBytes is the largest accepted computed value recorded on the
	// statement, maintained on the root Statement (whole == nil).
	maxValueBytes uint64
	// scannedBytes is the cumulative logical storage bytes scanned by the
	// statement, maintained on the root Statement (whole == nil).
	scannedBytes uint64
	// pageScannedBytes is the scanned bytes of a paginated execution's page
	// scan (excluding subqueries, semi-join counts, and lookahead on
	// key-ordered pages), maintained on the root Statement (whole == nil).
	pageScannedBytes uint64
	// active is true while a child scope is counted in whole.activeScopes.
	active bool
}

// root returns the root Statement of s.
func (s *Statement) root() *Statement {
	if s.whole != nil {
		return s.whole
	}
	return s
}

// Transaction returns the account of the transaction of s.
func (s *Statement) Transaction() *Transaction { return s.tx }

// Memory returns the count of the working memory of s. For the account of
// a scope, it is the count of the rows that the scope holds itself.
func (s *Statement) Memory() int64 { return s.memory }

// Available returns the bytes that the statement of s can still hold before
// its working memory reaches MemoryMax.
func (s *Statement) Available() int64 {
	return MemoryMax - s.root().memory
}

// PeakMemory returns the highest working memory in bytes that the statement
// of s held at any point so far.
func (s *Statement) PeakMemory() int64 {
	return s.root().peak
}

// RecordComputedValue records the size in bytes of an accepted computed value
// on the root Statement of s. Non-positive sizes are ignored.
func (s *Statement) RecordComputedValue(size int) {
	if size <= 0 {
		return
	}
	whole := s.root()
	whole.maxValueBytes = max(whole.maxValueBytes, uint64(size))
}

// MaxValueBytes returns the largest accepted computed value, in bytes,
// recorded on the statement of s.
func (s *Statement) MaxValueBytes() uint64 {
	return s.root().maxValueBytes
}

// AddScanBytes adds n logical scanned bytes to s and each ancestor Statement
// up to the root Statement of s.
func (s *Statement) AddScanBytes(n uint64) {
	if n == 0 {
		return
	}
	for cur := s; cur != nil; cur = cur.parent {
		cur.scannedBytes += n
	}
}

// ScannedBytes returns the cumulative logical scanned bytes recorded on the
// root Statement of s.
func (s *Statement) ScannedBytes() uint64 {
	return s.root().scannedBytes
}

// ScopeScannedBytes returns the cumulative logical scanned bytes recorded
// through s and child scopes created from s, excluding writes made directly
// on ancestors or sibling scopes.
func (s *Statement) ScopeScannedBytes() uint64 {
	return s.scannedBytes
}

// RecordPageScannedBytes records the scanned bytes of a paginated statement's
// page scan on the root Statement of s.
func (s *Statement) RecordPageScannedBytes(n uint64) {
	whole := s.root()
	whole.pageScannedBytes = max(whole.pageScannedBytes, n)
}

// PageScannedBytes returns the scanned bytes recorded for a paginated
// statement on the root Statement of s, or 0 for an unpaginated statement.
func (s *Statement) PageScannedBytes() uint64 {
	return s.root().pageScannedBytes
}

// MergeShard folds the per-execution counters and heavy-statement work units
// of a finished shard child statement into the root Statement of s: summing
// scannedBytes and work units (without adding overlapping child wait durations),
// and taking the maximum of maxValueBytes and orderKeyPeak. Callers must call
// it after all shard goroutines have joined, and never with child on the same
// root as s.
func (s *Statement) MergeShard(child *Statement) {
	whole, cw := s.root(), child.root()
	whole.scannedBytes += cw.scannedBytes
	whole.maxValueBytes = max(whole.maxValueBytes, cw.maxValueBytes)
	whole.orderKeyPeak = max(whole.orderKeyPeak, cw.orderKeyPeak)
	whole.tx.mergeTurn(cw.tx)
}

// RecordPageOrderKey records the ORDER BY key of one row of a page, of
// size bytes: ValuesMemorySize of the values of the completed ORDER BY on
// the row. It refuses a key over PageOrderKeyMax with SIZE_LIMIT_EXCEEDED,
// and does not record it.
func (s *Statement) RecordPageOrderKey(size int) error {
	whole := s.root()
	if size > PageOrderKeyMax {
		return dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the ORDER BY key of a row of the page is %d bytes, over the limit of %d bytes", size, PageOrderKeyMax),
			dberr.Field(reasons.MetadataLimit, "page_order_key"))
	}
	whole.orderKeyPeak = max(whole.orderKeyPeak, int64(size))
	return nil
}

// MaxPageOrderKeyBytes returns the largest ORDER BY key of a row of a page,
// in bytes, that the statement of s recorded.
func (s *Statement) MaxPageOrderKeyBytes() uint64 {
	return uint64(s.root().orderKeyPeak)
}

// ActiveScopes returns the number of child scopes of the statement of s that
// have not been released.
func (s *Statement) ActiveScopes() int {
	return s.root().activeScopes
}

// Scope returns the account of one run of a part of the statement of s.
// The rows that the run holds count in the working memory of the statement
// until Release.
func (s *Statement) Scope() *Statement {
	whole := s.root()
	whole.activeScopes++
	return &Statement{tx: s.tx, whole: whole, parent: s, active: true}
}

// Release ends the scope s: the statement holds the rows of s no more, and
// its working memory does not count them. A scope inside s is released
// before s. Releasing an already released scope is a no-op.
func (s *Statement) Release() {
	if s.whole == nil || !s.active {
		return
	}
	s.active = false
	s.whole.memory -= s.memory
	s.memory = 0
	s.whole.activeScopes--
}

// ReleaseBytes frees n bytes that s previously held, reducing the working
// memory of the statement and of s when s is a scope.
func (s *Statement) ReleaseBytes(n int) {
	s.root().memory -= int64(n)
	if s.whole != nil {
		s.memory -= int64(n)
	}
}

// Hold counts a row of size bytes, which s holds until it ends, or is
// released. The size of a row is the bytes of its key and of its value as
// the table stores them, which the scan of the rows gives. A row of a table
// whose columns are all in the primary key has an empty value, and still
// counts its key. Hold refuses the row with SIZE_LIMIT_EXCEEDED when the
// working memory of the statement would grow over MemoryMax.
func (s *Statement) Hold(size int) error {
	whole := s.root()
	n := whole.memory + int64(size)
	if n > MemoryMax {
		return dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("the rows that the statement holds reach %d bytes, over the limit of %d bytes of the working memory of a statement", n, MemoryMax),
			dberr.Field(reasons.MetadataLimit, "statement_memory"))
	}
	whole.memory = n
	if n > whole.peak {
		whole.peak = n
	}
	if s.whole != nil {
		if !s.active {
			s.active = true
			whole.activeScopes++
		}
		s.memory += int64(size)
	}
	return nil
}

// Pass counts one turn of a loop of s, or one step of an evaluation of s, as
// the Pass of its transaction does.
func (s *Statement) Pass(size int) error { return s.tx.Pass(size) }

// PassRows counts rows turns of a batch loop of s handling bytes bytes, as
// the PassRows of its transaction does.
func (s *Statement) PassRows(rows, bytes int) error { return s.tx.PassRows(rows, bytes) }
