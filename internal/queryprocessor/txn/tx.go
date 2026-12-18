// Package txn holds one transaction of the Query Processor: the reads and the
// writes of its statements over a snapshot, and its commit request.
//
// A transaction reads a view of the state at its snapshot, and keeps its
// writes in a buffer that its later statements read. Its statements read the
// names and the definitions that they only use from the decoded catalog of
// the catalog version of the snapshot, until the transaction writes a key of
// the catalog. From then on, they read the catalog from the writes of the
// transaction over its snapshot, and decode it at each use. It records the keys and
// the ranges that its statements read, and the conditions that its commit
// requires. At its commit, it turns all of these into a commit request: the
// ranges that it read, the ranges that it wrote, its mutations, and the marks
// of the values that the commit order fixes.
//
// A transaction keeps each write of a row as the row: its key and its value,
// with the table whose definition encoded them, and the key at the snapshot
// of the row that it comes from. It keeps a delete of the ranges that depend
// on the catalog with what builds the ranges. When the catalog changed after
// the snapshot, the commit builds the writes of the rows of each table
// whose definition changed again, with the new definition, and the ranges
// with the tables of the new catalog. It does not read again (build.go).
//
// The account of a transaction counts its writes and the record of its
// reads. The buffer of the writes and the record of the reads hold no count
// of their own. When the account refuses a write or a read, the transaction
// fails, and each later read returns the failure.
//
// Forward single-column bitmap chunk edits (SetBitmapBit and ClearBitmapBit)
// are buffered per 0x00 chunk key, cleared by covering DeleteRange calls,
// charged deterministically against WritesMax, merged canonically onto
// snapshot chunks during Get and forward/reverse Scan (eliding chunks that
// become empty), and emitted as sorted commitrequest.BitmapEdit entries on
// Request. Internal monotonic row IDs (TakeRowID) use Counter marks without
// enqueueing SaveNumbers on interactive transactions.
//
// A transaction keeps its operations on the Streams, such as the events of
// EMIT, until its commit, and the request of the commit builds them with its
// catalog: streams.go has the rules.
//
// A transaction gives the scans the columnar projection of its snapshot,
// when the snapshot has one and the transaction wrote no key of the
// catalog, and the keys of the rows that it wrote, so that a scan reads the
// rows that it wrote from its writes and not from the projection. The
// projection is no read of the transaction. A read of the files of the
// projection returns its failure, and Projected returns it too, so a failure
// never reads as a projection without files.
//
// A transaction with an idempotency key writes the record of the key at its
// commit, in the entry of the commit. The Adjudicator fills the commit time
// and the expiry time of the record with a mark, so the record has the
// leader time of the entry. The key of the record is a write of the
// transaction, and the caller reads it before the statements, so two
// transactions with the same key conflict. A transaction that wrote nothing
// else conflicts on the key of its record alone. Its other reads hold at its
// snapshot, and the record is a key that only a transaction with the same
// key reads. So a transaction that only reads still never aborts on a
// conflict with a transaction of another key.
package txn

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Snapshot is the state at one LSN that a transaction reads.
type Snapshot interface {
	// Get returns the value at key.
	Get(key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key from lower up to upper and its value, in
	// the order of the keys. A nil upper is after every key.
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	// ScanReverse calls fn with each key from lower up to upper and its
	// value, in the reverse order of the keys. A nil upper is after every
	// key.
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
	// LSN returns the LSN of the state.
	LSN() logentry.LSN
	// Taken returns the leader time at which the leader took the snapshot.
	Taken() time.Time
	// Catalog returns the decoded catalog of the catalog version of the
	// state, which the snapshot holds until it closes.
	Catalog() *catalog.Version
	// Check returns SNAPSHOT_EXPIRED when the transaction held the snapshot
	// past its limit.
	Check() error
	// Cursor returns a RangeCursor of the state. The caller closes it
	// before the snapshot.
	Cursor() (cursor.RangeCursor, error)
	// StreamEvent returns the bytes of the event at the position pos of the
	// Stream id in the state.
	StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error)
	// Columnar returns the columnar projection of the state, and false when
	// the state has none.
	Columnar() (ColumnarReader, bool)
	// Close ends the snapshot.
	Close() error
}

// ColumnarReader is the columnar projection of the state of a snapshot, as
// colpart.State gives it, through a reader that can fail: the reader of a
// query that ended reads no file.
type ColumnarReader interface {
	// TableProjection returns the .cpart files of the table tableID: no
	// file when the state has none of the table. It fails when the reader
	// cannot read them.
	TableProjection(tableID ids.ObjectID) (colpart.TableProjection, error)
	// ColumnarWatermark returns the watermark of the tenant tn of the table
	// tableID: the zero watermark when the state has none.
	ColumnarWatermark(tableID ids.ObjectID, tn keyspace.Tenant) (*internalv1.ColumnarWatermark, error)
	// ColumnarMarks returns the marked rows of the tenant tn of the table
	// tableID.
	ColumnarMarks(tableID ids.ObjectID, tn keyspace.Tenant) (*bitmap.RoaringBitmap, error)
}

// StateReader returns the ColumnarReader of the state s, whose reads of the
// files cannot fail.
func StateReader(s colpart.State) ColumnarReader { return stateReader{s} }

type stateReader struct{ colpart.State }

func (s stateReader) TableProjection(tableID ids.ObjectID) (colpart.TableProjection, error) {
	return s.State.TableProjection(tableID), nil
}

// Columnar is the columnar projection of the state that a transaction reads,
// with the writes of the transaction over that state.
type Columnar interface {
	// ColumnarView returns the projection of the state that holds the rows of
	// the tenant kt of the table tableID, and false when the state has none.
	// It returns one comparable value, such as a pointer, for the tenants of
	// one projection, so that a scan of several tenants reads the files of
	// a projection once.
	ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (ColumnarReader, bool, error)
	// Written calls fn with each key from lower up to upper that the
	// transaction wrote, as Tx.Written does.
	Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error)
	// Projected reports whether the projection of the state holds a file of
	// the table tableID. It fails when the reader cannot read the files.
	Projected(tableID ids.ObjectID) (bool, error)
}

// Tx is one transaction: a snapshot, and the writes of its statements over
// it. Each statement of the transaction reads and writes through it. A Tx is
// not safe for concurrent use.
type Tx struct {
	snapshot Snapshot
	// sharedSnapshot is the pinned Shard 0 snapshot for reading SHARED tables
	// in a tenanted transaction, or nil when unused.
	sharedSnapshot Snapshot
	// sharedTables caches whether a table ID in the snapshot's catalog is
	// declared SHARED.
	sharedTables map[catalog.ObjectID]bool
	// acct is the account of the transaction. It keeps the first failure
	// of the transaction: a write or a read over its limit, the end of the
	// snapshot, or the cancellation of the request. After it, each read
	// returns it, so the statement that runs stops.
	acct          *account.Transaction
	writes        buffer
	reads         readSet
	preconditions []Required
	// used holds the IDs of the tables whose definitions the statements of
	// tx used, and definitions the read of each of those definitions, in
	// the order of their first uses. The account does not count them: a
	// statement that only uses a definition does not read it.
	used        map[catalog.ObjectID]struct{}
	definitions []Read
	// checked holds the reads of the checks of the preconditions of tx at
	// its last request, and onlyRecord is true when that request read the
	// record of the idempotency key of tx alone.
	checked    []Read
	onlyRecord bool
	// truncated holds the tables whose rows a statement of tx truncated,
	// and of which tx wrote no row after that, with the tenants of the rows
	// that it truncated. truncatedDefs holds each table whose rows a
	// statement of tx truncated, with the definition whose links the
	// statement checked, and the first such statement.
	truncated     map[catalog.ObjectID]truncation
	truncatedDefs []truncatedDef
	// lead gives the object IDs of the new objects of tx, and the numbers
	// of the counters.
	lead Leader
	// gaveIDs is true when tx took an object ID.
	gaveIDs bool
	// counters holds each counter that tx took a number from or raised, by
	// its key, and counterOrder the same in the order of their first uses.
	counters     map[string]*counterUse
	counterOrder []*counterUse
	// inserted holds the last row that tx added to each table, by the ID of
	// the table.
	inserted map[catalog.ObjectID]inserted
	// wroteCatalog is true when tx wrote or deleted a key of a kind of the
	// catalog. Its statements then read the catalog from its writes.
	wroteCatalog bool
	// columnUses holds the parts of the columns that the statements of tx
	// used, each with the first statement that used it and the definition
	// of the column that it used, in the order of their first uses, and
	// usedParts the same as a set. written holds the columns that the
	// statements of tx wrote of each table by their names.
	columnUses []columnUse
	usedParts  map[usedPart]struct{}
	written    map[catalog.ObjectID]*columnsWritten
	// linkUses holds the table-level LINKs that the statements of tx
	// traversed or checked, in the order of their first uses, and usedLinks
	// the same as a set.
	linkUses  []linkUse
	usedLinks map[usedLink]struct{}
	// ddlChecks holds end-of-DDL-transaction checks registered by DDL
	// statements, run before commit against the transaction's catalog.
	ddlChecks []ddlCheck
	// record is the mark of the record of the idempotency key of tx, or
	// nil when tx has no key. response gives the response of the record
	// when the commit completes the results of tx, or is nil.
	record   *commitrequest.Mark
	response func() ([]byte, error)
	// streamOps are the operations of tx on the Streams, in their order.
	// emits is the number of the events among them, and streamBytes the
	// size of the events, the CANCELs, the settlements, and the events that
	// REDRIVE and DELETE FROM dead_letters() take in the writes of tx.
	// names is what they did to the names of the scheduled events, and
	// receipts holds the string of each receipt that a CANCEL or a settlement
	// of tx names (consumers.go). finish completes the results of tx at the
	// commit, or is nil.
	streamOps   []streamOp
	emits       int
	streamBytes int64
	// outbox holds the bytes of the events of the EMIT ASYNC INTOs of tx by
	// the key of the counts of the outbox that each counts in
	// (outbox.go).
	outbox map[string]uint64
	// outboxLimits are the limits of the outbox that the EMIT ASYNC INTOs
	// of tx check.
	outboxLimits commitrequest.OutboxLimits
	names        streamNames
	receipts     map[string]struct{}
	finish       func(commitrequest.Finalized) error
	// dlq is what the statements of tx took from the DLQs of the Consumers
	// (consumers.go).
	dlq dlqTaken
	// putsOnCommit is true when a statement of tx called PutOnCommit.
	// stamps are the values of the puts of PutOnCommit in the mutations of
	// the last request of tx, which its Finalize fills.
	putsOnCommit bool
	stamps       []stamp
	// fence is what the commit of t needs of the fence of its tenant, or
	// nil for a transaction that checks no fence, and fenceTr is what the
	// statements of t did to the fence (fence.go).
	fence   *commitrequest.FencePrecondition
	fenceTr commitrequest.FenceTransition
	// step is the index of the statement that runs, in its batch, or -1
	// before the first statement.
	step int
	// closed is true after Close.
	closed bool
}

// New returns the transaction of the request req that reads s, and takes
// the IDs of its new objects and the numbers of the counters from lead. Its
// account ends it when it holds s past the limit that s.Check checks. The
// caller closes it.
func New(s Snapshot, lead Leader, req *account.Request) *Tx {
	return NewWithShared(s, nil, lead, req)
}

// NewWithShared returns a transaction that reads Data Shard keys from s and
// SHARED-table keys from shared (when non-nil), enforcing snapshot expiry on
// both snapshots and charging all reads to one transaction read_record budget.
func NewWithShared(s, shared Snapshot, lead Leader, req *account.Request) *Tx {
	check := s.Check
	if shared != nil {
		check = func() error {
			if err := s.Check(); err != nil {
				return err
			}
			return shared.Check()
		}
	}
	acct := req.Transaction(check)
	return &Tx{snapshot: s, sharedSnapshot: shared, acct: acct, writes: newBuffer(acct), reads: readSet{acct: acct}, lead: lead, step: -1, outboxLimits: commitrequest.OutboxQuotas()}
}

var _ Columnar = (*Tx)(nil)

// Columnar returns the columnar projection of the state that t reads, and
// false when its snapshot has none.
func (t *Tx) Columnar() (Columnar, bool) {
	if _, ok := t.snapshot.Columnar(); !ok {
		return nil, false
	}
	return t, true
}

// ColumnarView returns the projection of the snapshot that t reads, which
// holds the rows of the tenant kt of the table tableID, and false when the
// snapshot has none, when the table is SHARED, or when t wrote a key of the
// catalog: the statements of t then read tables whose definitions can
// differ from the definitions of the projection.
func (t *Tx) ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (ColumnarReader, bool, error) {
	cr, ok := t.snapshot.Columnar()
	if !ok || t.wroteCatalog {
		return nil, false, nil
	}
	prefix, err := tablekey.TableRowPrefix(tableID, kt)
	if err != nil {
		return nil, false, err
	}
	if shared, err := t.isSharedKey(prefix); err != nil || shared {
		return nil, false, err
	}
	return cr, true, nil
}

// Projected reports whether the projection of the snapshot that t reads
// holds a file of the table tableID, as ColumnarView gives it. It fails
// when the projection fails to read the files.
func (t *Tx) Projected(tableID ids.ObjectID) (bool, error) {
	cr, ok, err := t.ColumnarView(tableID, keyspace.NoTenant())
	if err != nil || !ok {
		return false, err
	}
	proj, err := cr.TableProjection(tableID)
	if err != nil {
		return false, err
	}
	return len(proj.Parts()) > 0, nil
}

// Written calls fn with each key from lower up to upper that t wrote, in the
// order of the keys, with whether the write deletes the key. An upper that
// holds none is after every key, and Written fails when it holds nil.
// ranged is true when a delete of a range of t overlaps the range from lower
// up to upper: fn then gets no key, as the keys of that range at the
// snapshot are no keys that t reads.
func (t *Tx) Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error) {
	s, err := spanOf(lower, upper)
	if err != nil {
		return false, err
	}
	for _, d := range t.writes.deletes {
		for _, r := range d.ranges {
			if r.Overlaps(s) {
				return true, nil
			}
		}
	}
	for _, k := range t.writes.keys(s) {
		if err := fn([]byte(k), t.writes.writes[k].deleted); err != nil {
			return false, err
		}
	}
	return false, nil
}

// ReadOnly makes t a transaction that only reads its snapshot: from then
// on, t records no read, so its reads have no limit of the record, and its
// commit conflicts with no commit. The caller lets t run only statements
// that write nothing.
func (t *Tx) ReadOnly() { t.reads.off = true }

// RemainingReadRecord returns the bytes by which the record of the reads of
// t can still grow before it reaches its limit, or math.MaxInt64 when t
// records no read.
func (t *Tx) RemainingReadRecord() int64 {
	if t.reads.off {
		return math.MaxInt64
	}
	return account.ReadRecordMax - t.acct.ReadRecord()
}

// Tenant returns the tenant ID of the request of t, or the zero ID when it
// has none.
func (t *Tx) Tenant() tenant.Key { return t.acct.Request().Tenant() }

// Snapshot returns the snapshot that t reads.
func (t *Tx) Snapshot() Snapshot { return t.snapshot }

// SharedSnapshot returns the pinned Shard 0 snapshot that t reads SHARED
// tables from, or nil when t has none.
func (t *Tx) SharedSnapshot() Snapshot { return t.sharedSnapshot }

// isSharedKey reports whether key belongs to table data of a SHARED table
// when t has a pinned Shard 0 snapshot.
func (t *Tx) isSharedKey(key []byte) (bool, error) {
	if t.sharedSnapshot == nil {
		return false, nil
	}
	tid, ok := keyroute.RowDataTable(key)
	if !ok || tid == 0 {
		return false, nil
	}
	if shared, ok := t.sharedTables[tid]; ok {
		return shared, nil
	}
	d, found, err := t.SnapshotCatalog().Descriptor(tid)
	if err != nil {
		return false, err
	}
	shared := false
	if found {
		if def, ok := d.(*catalog.Table); ok && def.Shared {
			shared = true
		}
	}
	if t.sharedTables == nil {
		t.sharedTables = map[catalog.ObjectID]bool{}
	}
	t.sharedTables[tid] = shared
	return shared, nil
}

// Time returns the transaction time of t: the leader time at which the
// leader took the snapshot that t reads.
func (t *Tx) Time() time.Time { return t.snapshot.Taken() }

// Statement makes step the position of the part of the batch that runs, in
// the order in which the batch runs its parts, such as the index of a
// statement, and returns the account of the part. The reads and the
// preconditions of the part keep step.
func (t *Tx) Statement(step int) *account.Statement {
	t.step = step
	return t.acct.Statement()
}

// Account returns the account of t. It changes nothing of t.
func (t *Tx) Account() *account.Transaction { return t.acct }

// Reads returns the reads of t that decide its conflicts, in the order of
// the reads. The caller does not change them.
func (t *Tx) Reads() []Read { return t.reads.reads }

// Writes returns the writes of t, as the mutations of its entry, in the
// order of the keys.
func (t *Tx) Writes() []logentry.Mutation {
	mutations, _ := t.writes.mutations(t.writes.keys(everyKey))
	return mutations
}

// WroteNothing reports whether t wrote nothing, writes no record of an
// idempotency key, writes no counter, has no operation on a Stream, and ran
// no FENCE TENANT and no UNFENCE TENANT.
func (t *Tx) WroteNothing() bool {
	return t.writes.empty() && t.record == nil && len(t.counterOrder) == 0 && len(t.streamOps) == 0 && t.fenceTr == (commitrequest.FenceTransition{})
}

// Record makes the commit of t write the record of an idempotency key: the
// mark m of the value LeaderTime, which the Adjudicator fills with the commit
// time. The account counts the record as a write of the key of m with the
// value that m fills. When the writes of t would grow over their limit, t
// fails with TX_TOO_LARGE, and Record returns the failure. A transaction has
// one record, so a second Record fails.
//
// When t emits events, the commit completes the results of t, and the
// response of the record is the response that response gives then, in place
// of the Suffix of m. response can be nil when the Suffix of m is the
// response in each case.
func (t *Tx) Record(m commitrequest.Mark, response func() ([]byte, error)) error {
	switch {
	case m.Value != commitrequest.LeaderTime:
		return fmt.Errorf("the record of an idempotency key has a mark of the value %d, and its commit time needs the mark of the leader time", m.Value)
	case t.record != nil:
		return errors.New("the transaction has the record of an idempotency key already, and a transaction has one")
	}
	if err := t.acct.WriteOfSize(m.Key, m.EncodedLen()); err != nil {
		return err
	}
	t.record, t.response = &m, response
	return nil
}

// Preconditions returns the conditions that the commit of t requires, in the
// order of the statements that added them. The condition that a table that
// t wrote rows of, or a Stream or a Queue that t wrote events of, still
// exists also requires the columns that t wrote of it, as UseColumns says. The request of the commit checks the conditions on
// the snapshot, which has those columns, so it checks the existence alone.
func (t *Tx) Preconditions() []Required {
	if len(t.written) == 0 {
		return t.preconditions
	}
	out := slices.Clone(t.preconditions)
	for i, r := range out {
		if c, ok := r.Precondition.(WriteCondition); ok {
			if w, ok := t.written[c.Object()]; ok {
				out[i].Precondition = withColumns{WriteCondition: c, written: w}
			}
		}
	}
	return out
}

// Failed returns the first failure of t, or nil. When t did not fail
// before, Failed checks through the account that the request was not
// canceled, and that t has not held its snapshot past the limit.
func (t *Tx) Failed() error { return t.acct.Check() }

// Get returns the value at key, and records the read of key through the
// source src, or with no source for nil.
func (t *Tx) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	shared, err := t.isSharedKey(key)
	if err != nil {
		return nil, false, err
	}
	if shared {
		if err := t.reads.keyShared(t.step, src, key); err != nil {
			return nil, false, err
		}
		if err := t.acct.Err(); err != nil {
			return nil, false, err
		}
		return t.sharedSnapshot.Get(key)
	}
	if err := t.reads.key(t.step, src, key); err != nil {
		return nil, false, err
	}
	return t.Lookup(key)
}

// Lookup returns the value at key: the last write of t at key, or the value
// at the snapshot when t did not delete a range that holds key.
func (t *Tx) Lookup(key []byte) ([]byte, bool, error) {
	if err := t.acct.Err(); err != nil {
		return nil, false, err
	}
	shared, err := t.isSharedKey(key)
	if err != nil {
		return nil, false, err
	}
	if shared {
		return t.sharedSnapshot.Get(key)
	}
	return writesOver{t: t, state: t.snapshot}.Get(key)
}

// CatalogBytes returns the size of the catalog as the statements of t read
// it: the size of the catalog at the snapshot of t, with the definitions
// that t wrote or deleted in place of those at the snapshot. It records no
// read.
func (t *Tx) CatalogBytes() (int64, error) {
	if err := t.acct.Err(); err != nil {
		return 0, err
	}
	_, after, err := t.catalogBytes(t.snapshot, t.snapshot.Catalog())
	return after, err
}

// catalogBytes returns the size of the catalog of the state s, whose decoded
// catalog is v, in before, and in after the size with the definitions that
// t wrote or deleted in place of those in s. No statement deletes a range
// of descriptor keys, so the definitions that t changed are the descriptor
// keys that it wrote or deleted.
func (t *Tx) catalogBytes(s State, v *catalog.Version) (before, after int64, err error) {
	before, err = v.Bytes(s.Scan)
	if err != nil {
		return 0, 0, err
	}
	after = before
	span := keyspace.DescriptorSpan()
	for _, k := range t.writes.keys(keyspaceSpan(span)) {
		old, found, err := s.Get([]byte(k))
		if err != nil {
			return 0, 0, err
		}
		if found {
			after -= int64(len(old))
		}
		if w, _ := t.writes.get([]byte(k)); !w.deleted {
			after += int64(len(w.value))
		}
	}
	return before, after, nil
}

// TenantTypes returns the number of the tenant types of the catalog as the
// statements of t read it: the number at the snapshot of t, with the
// definitions that t wrote or deleted in place of those at the snapshot. It
// records no read.
func (t *Tx) TenantTypes() (int, error) {
	if err := t.acct.Err(); err != nil {
		return 0, err
	}
	delta, err := t.tenantTypesDelta(t.snapshot)
	if err != nil {
		return 0, err
	}
	n, err := t.snapshot.Catalog().TenantTypes(t.snapshot.Scan)
	return n + delta, err
}

// tenantTypesDelta returns the number of the tenant types that the
// definitions of t add to the catalog of the state s: the tenant types
// that t wrote, less those that it overwrote or deleted.
func (t *Tx) tenantTypesDelta(s State) (int, error) {
	span := keyspace.DescriptorSpan()
	delta := 0
	for _, k := range t.writes.keys(keyspaceSpan(span)) {
		old, found, err := s.Get([]byte(k))
		if err != nil {
			return 0, err
		}
		if found {
			tenant, err := catalog.IsTenantTypeDescriptor(old)
			if err != nil {
				return 0, err
			}
			if tenant {
				delta--
			}
		}
		if w, _ := t.writes.get([]byte(k)); !w.deleted {
			tenant, err := catalog.IsTenantTypeDescriptor(w.value)
			if err != nil {
				return 0, err
			}
			if tenant {
				delta++
			}
		}
	}
	return delta, nil
}

// writesOver is the state with the writes of the transaction t over it.
type writesOver struct {
	t     *Tx
	state State
}

// Get returns the last write of t at key, merging buffered bitmap edits onto
// the snapshot chunk when present, or the value in the state when t did not
// delete a range that holds key. Chunks that become empty after applying
// buffered bitmap edits are elided (found == false).
func (o writesOver) Get(key []byte) ([]byte, bool, error) {
	if e, ok := o.t.writes.bitmap(key); ok {
		var base []byte
		if !o.t.writes.dropped(key) {
			v, found, err := o.state.Get(key)
			if err != nil {
				return nil, false, err
			}
			if found {
				base = v
			}
		}
		merged, err := bitmap.ApplyChunk(base, e.set, e.clear)
		if err != nil {
			return nil, false, err
		}
		if len(merged) == 0 {
			return nil, false, nil
		}
		return merged, true, nil
	}
	if w, ok := o.t.writes.get(key); ok {
		return bytes.Clone(w.value), !w.deleted, nil
	}
	if o.t.writes.dropped(key) {
		return nil, false, nil
	}
	return o.state.Get(key)
}

// Scan calls fn with each key from lower up to upper and its value, as t
// reads them, and records the read of the range through the source src, or
// with no source for nil. It fails at once when t failed before, or held its
// snapshot past the limit. The statement passes each key through its
// account, which stops the scan when t fails.
func (t *Tx) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := t.Failed(); err != nil {
		return err
	}
	shared, err := t.isSharedKey(lower)
	if err != nil {
		return err
	}
	if shared {
		if err := t.reads.spanShared(t.step, src, lower, upper); err != nil {
			return err
		}
		return t.sharedSnapshot.Scan(lower, upper, fn)
	}
	if err := t.reads.span(t.step, src, lower, upper); err != nil {
		return err
	}
	return writesOver{t: t, state: t.snapshot}.Scan(lower, upper, fn)
}

// ScanReverse calls fn with each key from lower up to upper and its value,
// in the reverse order of the keys, as t reads them, and records the read of
// the range through the source src, or with no source for nil.
func (t *Tx) ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := t.Failed(); err != nil {
		return err
	}
	shared, err := t.isSharedKey(lower)
	if err != nil {
		return err
	}
	if shared {
		if err := t.reads.spanShared(t.step, src, lower, upper); err != nil {
			return err
		}
		return t.sharedSnapshot.ScanReverse(lower, upper, fn)
	}
	if err := t.reads.span(t.step, src, lower, upper); err != nil {
		return err
	}
	return writesOver{t: t, state: t.snapshot}.ScanReverse(t.snapshot, lower, upper, fn)
}

// RecordReadRange records the read of the half-open range [lower, upper)
// through the source src, or with no source for nil, without scanning.
func (t *Tx) RecordReadRange(src catalog.ReadSource, lower, upper []byte) error {
	if err := t.Failed(); err != nil {
		return err
	}
	shared, err := t.isSharedKey(lower)
	if err != nil {
		return err
	}
	if shared {
		return t.reads.spanShared(t.step, src, lower, upper)
	}
	return t.reads.span(t.step, src, lower, upper)
}

// RecordReadKey records the point read of key through the source src, or
// with no source for nil, without reading its value.
func (t *Tx) RecordReadKey(src catalog.ReadSource, key []byte) error {
	if err := t.Failed(); err != nil {
		return err
	}
	shared, err := t.isSharedKey(key)
	if err != nil {
		return err
	}
	if shared {
		return t.reads.keyShared(t.step, src, key)
	}
	return t.reads.key(t.step, src, key)
}

// RecordReadReverseBitmap records the read of the reverse keys of the index
// indexID of the table tableID and the tenant kt of the rows of rows, through
// the source src, or with no source for nil, without reading their values. A
// later commit conflicts with the read only when it writes the reverse key of
// one of the rows. The reads of one statement of one index through one source
// make one read, of the union of their rows. It records nothing for a nil or
// empty rows, and for a transaction that only reads its snapshot. t keeps a
// copy of rows.
func (t *Tx) RecordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error {
	if err := t.Failed(); err != nil {
		return err
	}
	prefix, err := tablekey.BitmapReversePrefix(tableID, indexID, kt)
	if err != nil {
		return err
	}
	shared, err := t.isSharedKey(prefix)
	if err != nil {
		return err
	}
	return t.reads.reverseRows(t.step, src, prefix, rows, shared)
}

// ReadCursor reads ranges one after another, each as the LookupRange or
// the LookupRangeReverse of a transaction reads it, through one RangeCursor
// of the state: it records no read. The statement that opened it closes it
// before it ends.
type ReadCursor interface {
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	Close() error
}

// Cursor returns a ReadCursor whose reads are reads of t, as LookupRange
// makes them: each read fails at once when t failed before, and reads the
// writes of t over the snapshot. It reads the snapshot through one RangeCursor
// of the snapshot. The caller closes it before t ends.
func (t *Tx) Cursor() (ReadCursor, error) {
	c, err := t.snapshot.Cursor()
	if err != nil {
		return nil, err
	}
	return &txCursor{t: t, state: cursorState{State: t.snapshot, c: c}}, nil
}

// txCursor is the Cursor of a Tx.
type txCursor struct {
	t      *Tx
	state  cursorState
	shared cursor.RangeCursor
}

func (c *txCursor) sharedCursor() (cursor.RangeCursor, error) {
	if c.shared == nil {
		sc, err := c.t.sharedSnapshot.Cursor()
		if err != nil {
			return nil, err
		}
		c.shared = sc
	}
	return c.shared, nil
}

func (c *txCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	t := c.t
	if err := t.Failed(); err != nil {
		return err
	}
	shared, err := t.isSharedKey(lower)
	if err != nil {
		return err
	}
	if shared {
		sc, err := c.sharedCursor()
		if err != nil {
			return err
		}
		return sc.Scan(lower, upper, fn)
	}
	return writesOver{t: t, state: c.state}.Scan(lower, upper, fn)
}

func (c *txCursor) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	t := c.t
	if err := t.Failed(); err != nil {
		return err
	}
	shared, err := t.isSharedKey(lower)
	if err != nil {
		return err
	}
	if shared {
		sc, err := c.sharedCursor()
		if err != nil {
			return err
		}
		return sc.ScanReverse(lower, upper, fn)
	}
	return writesOver{t: t, state: c.state}.ScanReverse(c.state, lower, upper, fn)
}

func (c *txCursor) Close() error {
	err := c.state.c.Close()
	if c.shared != nil {
		err = errors.Join(err, c.shared.Close())
	}
	return err
}

// cursorState is the state State that scans through the Cursor c.
type cursorState struct {
	State
	c cursor.RangeCursor
}

func (s cursorState) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.c.Scan(lower, upper, fn)
}

func (s cursorState) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.c.ScanReverse(lower, upper, fn)
}

// LookupRange calls fn with each key from lower up to upper and its value,
// as Scan does, and records no read. It fails at once when t failed before,
// or held its snapshot past the limit.
func (t *Tx) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := t.Failed(); err != nil {
		return err
	}
	shared, err := t.isSharedKey(lower)
	if err != nil {
		return err
	}
	if shared {
		return t.sharedSnapshot.Scan(lower, upper, fn)
	}
	return writesOver{t: t, state: t.snapshot}.Scan(lower, upper, fn)
}

// LookupRangeReverse calls fn with each key from lower up to upper and its
// value, in the reverse order of the keys, as ScanReverse does, and records
// no read.
func (t *Tx) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := t.Failed(); err != nil {
		return err
	}
	shared, err := t.isSharedKey(lower)
	if err != nil {
		return err
	}
	if shared {
		return t.sharedSnapshot.ScanReverse(lower, upper, fn)
	}
	return writesOver{t: t, state: t.snapshot}.ScanReverse(t.snapshot, lower, upper, fn)
}

// reverseScanner scans a state in reverse key order.
type reverseScanner interface {
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
}

// emitPending delivers one buffered write or merged bitmap chunk to fn.
func (o writesOver) emitPending(p pendingOverlay, base []byte, hasBase bool, fn func(key, value []byte) error) error {
	key := []byte(p.key)
	if !p.isBitmap {
		if w, _ := o.t.writes.get(key); !w.deleted {
			return fn(key, w.value)
		}
		return nil
	}
	e, _ := o.t.writes.bitmap(key)
	if !hasBase || o.t.writes.dropped(key) {
		base = nil
	}
	merged, err := bitmap.ApplyChunk(base, e.set, e.clear)
	if err != nil {
		return err
	}
	if len(merged) == 0 {
		return nil
	}
	return fn(key, merged)
}

// ScanReverse calls fn with each key from lower up to upper and its value, in
// the reverse order of the keys: the last write or merged bitmap chunk of t at
// the key, or the value in state when t did not delete a range that holds the
// key.
func (o writesOver) ScanReverse(state reverseScanner, lower, upper []byte, fn func(key, value []byte) error) error {
	t := o.t
	// pending holds the keys of the range that t wrote or bitmap-edited, in
	// ascending order; we consume it from the end for reverse key order.
	pending := t.writes.overlayKeys(scanSpan(lower, upper))
	written := func(limit []byte) error {
		for len(pending) > 0 {
			p := pending[len(pending)-1]
			if limit != nil && p.key <= string(limit) {
				break
			}
			pending = pending[:len(pending)-1]
			if err := o.emitPending(p, nil, false, fn); err != nil {
				return err
			}
		}
		return nil
	}
	err := state.ScanReverse(lower, upper, func(key, value []byte) error {
		if err := written(key); err != nil {
			return err
		}
		if len(pending) == 0 || pending[len(pending)-1].key != string(key) {
			if t.writes.dropped(key) {
				return nil
			}
			return fn(key, value)
		}
		p := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		return o.emitPending(p, value, true, fn)
	})
	if err != nil {
		return err
	}
	return written(nil)
}

// Scan calls fn with each key from lower up to upper and its value, in the
// order of the keys: the last write or merged bitmap chunk of t at the key, or
// the value in the state when t did not delete a range that holds the key.
func (o writesOver) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	t := o.t
	pending := t.writes.overlayKeys(scanSpan(lower, upper))
	written := func(limit []byte) error {
		for len(pending) > 0 && (limit == nil || pending[0].key < string(limit)) {
			p := pending[0]
			pending = pending[1:]
			if err := o.emitPending(p, nil, false, fn); err != nil {
				return err
			}
		}
		return nil
	}
	err := o.state.Scan(lower, upper, func(key, value []byte) error {
		if err := written(key); err != nil {
			return err
		}
		if len(pending) == 0 || pending[0].key != string(key) {
			if t.writes.dropped(key) {
				return nil
			}
			return fn(key, value)
		}
		p := pending[0]
		pending = pending[1:]
		return o.emitPending(p, value, true, fn)
	})
	if err != nil {
		return err
	}
	return written(nil)
}

// SetBitmapBit buffers setting bit offset (0..4095) in the 4,096-bit forward
// bitmap chunk at chunkKey. It fails with TX_TOO_LARGE when the writes of t
// would grow over WritesMax.
func (t *Tx) SetBitmapBit(chunkKey []byte, offset uint16) error {
	return t.writes.editBitmap(chunkKey, offset, true)
}

// ClearBitmapBit buffers clearing bit offset (0..4095) in the 4,096-bit forward
// bitmap chunk at chunkKey. It fails with TX_TOO_LARGE when the writes of t
// would grow over WritesMax.
func (t *Tx) ClearBitmapBit(chunkKey []byte, offset uint16) error {
	return t.writes.editBitmap(chunkKey, offset, false)
}

// Put writes value at key. When the writes of t would grow over their
// limit, t fails with TX_TOO_LARGE, and does not write. The account keeps
// the failure, and the next read returns it.
func (t *Tx) Put(key, value []byte) {
	if t.writes.put(key, value) == nil {
		t.wrote(logentry.TablePut{Key: key})
	}
}

// PutOnCommit writes placeholder at key, as Put does, and makes the commit
// write the value that encode gives from the commit time there in its place:
// a value of the catalog that holds the commit time, such as the time at
// which a statement paused an object. The statements of t read placeholder,
// and the account counts it. encode gives a value of the length of
// placeholder, so that the limits that the writes of t checked hold for the
// value that the commit writes. When it does not, the commit fails. A later
// Put, PutOnCommit, or Delete of key replaces the write.
func (t *Tx) PutOnCommit(key, placeholder []byte, encode func(commitTime time.Time) ([]byte, error)) {
	if t.writes.set(key, write{value: placeholder, onCommit: encode}) == nil {
		t.putsOnCommit = true
		t.wrote(logentry.TablePut{Key: key})
	}
}

// Delete removes key. When the writes of t would grow over their limit, t
// fails as for Put.
func (t *Tx) Delete(key []byte) {
	if t.writes.del(key) == nil {
		t.wrote(logentry.TableDelete{Key: key})
	}
}

// Rows is the table of the rows that a statement writes. The package of the
// table access encodes the key and the value of a row with its definition,
// so a key and a value with their Rows are the row. A transaction keeps the
// Rows with each write of a row, and its commit builds the row again with a
// newer definition of the table through a Builder.
type Rows interface {
	// Def returns the definition of the table that encoded the rows.
	Def() *catalog.Table
	// From returns the key of the row that a put of a row replaces: the
	// key of the row before the statement, which the transaction wrote
	// before or which is at the snapshot, or nil for a row that the
	// statement inserts.
	From() []byte
}

// PutRow writes value at key, as Put does. key and value encode a row of
// rows, which t keeps. t also keeps the origin of the row: the key at the
// snapshot of the row that the row comes from through the rows that the
// statements replaced, from the From of rows, or none for a row that a
// statement of t inserted.
func (t *Tx) PutRow(key, value []byte, rows Rows) {
	if t.writes.set(key, write{value: value, rows: rows, origin: t.writes.origin(rows.From())}) != nil {
		return
	}
	t.wrote(logentry.TablePut{Key: key})
	for id := range t.truncated {
		if span := tablekey.TableRowGroupSpan(id); bytes.Compare(key, span.Start) >= 0 && bytes.Compare(key, span.End) < 0 {
			delete(t.truncated, id)
		}
	}
}

// truncation is what the statements of a transaction truncated of one
// table: the rows of every tenant when all is true, and else the rows of
// the tenants in tenants.
type truncation struct {
	all     bool
	tenants map[tenant.Key]bool
}

// Truncated records that a statement of t truncated the rows of the table
// def of the tenant ten, or of every tenant for the zero ID, after it checked
// the links that point to the table in def. A later write of a row of the
// table ends the record of HasTruncated. t keeps def for its commit, as
// BuildAgain says.
func (t *Tx) Truncated(def *catalog.Table, ten tenant.Key) {
	id := def.ID
	if !slices.ContainsFunc(t.truncatedDefs, func(d truncatedDef) bool { return d.def.ID == id }) {
		t.truncatedDefs = append(t.truncatedDefs, truncatedDef{def: def, step: t.step})
	}
	if t.truncated == nil {
		t.truncated = map[catalog.ObjectID]truncation{}
	}
	tr := t.truncated[id]
	if _, ok := ten.Get(); !ok {
		tr.all = true
	} else {
		if tr.tenants == nil {
			tr.tenants = map[tenant.Key]bool{}
		}
		tr.tenants[ten] = true
	}
	t.truncated[id] = tr
}

// HasTruncated reports whether a statement of t truncated the rows of the
// table id of the tenant ten, or of every tenant for the zero ID, and t
// wrote no row of the table after that. Rows of every tenant hold the rows
// of each tenant.
func (t *Tx) HasTruncated(id catalog.ObjectID, ten tenant.Key) bool {
	tr, ok := t.truncated[id]
	if !ok {
		return false
	}
	if _, one := ten.Get(); !one {
		return tr.all
	}
	return tr.all || tr.tenants[ten]
}

// DeleteRow removes key, as Delete does. key is the key of a row of rows,
// which t keeps with the origin of the row that it removes, as PutRow
// does.
func (t *Tx) DeleteRow(key []byte, rows Rows) {
	if t.writes.set(key, write{deleted: true, rows: rows, origin: t.writes.origin(key)}) == nil {
		t.wrote(logentry.TableDelete{Key: key})
	}
}

// wrote records that t wrote m, so that the statements of t read the
// catalog from the writes of t when m changes the catalog.
func (t *Tx) wrote(m logentry.Mutation) {
	if !t.wroteCatalog && logentry.ChangesCatalog(m) {
		t.wroteCatalog = true
	}
}

// Catalog returns the catalog as the statements of t read it. Before t
// wrote a key of the catalog, it is the decoded catalog of the catalog
// version of the snapshot of t: an object that a statement of any snapshot
// of that version decoded is not decoded again. After t wrote one, it is
// the catalog of the writes of t over its snapshot, which is decoded at each
// use. Its reads are not reads of t. They fail with the failure of t, as
// Lookup does.
func (t *Tx) Catalog() catalog.Reader {
	if t.wroteCatalog {
		return txCatalog{t: t, c: catalog.Get(t.Lookup)}
	}
	return t.SnapshotCatalog()
}

// CatalogVersion returns the catalog version of the snapshot of t.
func (t *Tx) CatalogVersion() logentry.LSN { return t.snapshot.Catalog().Version() }

// WroteCatalog reports whether t wrote a key of the catalog. Its statements
// then read the catalog of the writes of t, which no catalog version names.
func (t *Tx) WroteCatalog() bool { return t.wroteCatalog }

// SnapshotCatalog returns the catalog at the snapshot of t, without the
// writes of t: the decoded catalog of the catalog version of the snapshot.
// Its reads are not reads of t. They fail with the failure of t, as Lookup
// does.
func (t *Tx) SnapshotCatalog() catalog.Reader {
	return txCatalog{t: t, c: t.snapshot.Catalog().Reader(t.snapshot.Get)}
}

// txCatalog is the catalog of a transaction: c, which reads only after the
// transaction has not failed.
type txCatalog struct {
	t *Tx
	c catalog.Reader
}

func (c txCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if err := c.t.acct.Err(); err != nil {
		return catalog.NameTarget{}, false, err
	}
	return c.c.Name(ns, name)
}

func (c txCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if err := c.t.acct.Err(); err != nil {
		return nil, false, err
	}
	return c.c.Descriptor(id)
}

// State is the state that a precondition reads.
type State interface {
	// Get returns the value at key. found is false when key has no value.
	Get(key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key from lower up to upper and its value, in
	// the order of the keys. lower is in the range, and upper is not. A nil
	// upper is after every key. fn must not keep key or value after it
	// returns. Scan stops at the first error of fn, and returns it.
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
}

// Precondition is a condition on the state at the commit of a transaction.
// The commit checks each condition of the transaction on the last committed
// state, and fails with the error of the first condition that does not hold.
type Precondition interface {
	Check(state State) error
}

// Required is a precondition that the commit of a transaction requires, and
// the statement that added it.
type Required struct {
	Precondition
	// Step is the index of the statement that added the condition.
	Step int
}

// Require adds the precondition p of the commit.
func (t *Tx) Require(p Precondition) {
	t.preconditions = append(t.preconditions, Required{Precondition: p, Step: t.step})
}

// UseTable records that a statement of t used the definition of the table
// id, whose namespace has the name schema, and which has the name object.
// The commit of t conflicts when an entry after the snapshot of t dropped
// the table, or changed its definition, and t wrote. The conflict names the
// table.
func (t *Tx) UseTable(id catalog.ObjectID, schema, object string) {
	t.use(id, catalog.ReadName{ObjectType: catalog.ObjectTable, Schema: schema, Object: object})
}

// UseType records that a statement of t used the nominal type id, whose
// namespace has the name schema, and which has the name object. The commit of
// t conflicts when an entry after the snapshot of t dropped the type and t
// wrote. The conflict names the type (objectType="TYPE",
// objectName="<schema>.<object>").
func (t *Tx) UseType(id catalog.ObjectID, schema, object string) {
	t.use(id, catalog.ReadName{ObjectType: catalog.ObjectNominalType, Schema: schema, Object: object})
}

// UseLink records that a statement of t traversed or checked the LINK link
// of table, a table, a Stream, or a Queue, whose name with its namespace is
// tableName and link name is linkName. When t wrote and a commit after the snapshot dropped the link,
// BuildAgain conflicts naming the link (objectType="LINK",
// objectName="<tableName>.<linkName>", with the namespace of the table).
func (t *Tx) UseLink(table catalog.ObjectID, link catalog.LinkID, tableName, linkName string) {
	k := usedLink{table: table, link: link}
	if _, ok := t.usedLinks[k]; ok {
		return
	}
	if t.usedLinks == nil {
		t.usedLinks = map[usedLink]struct{}{}
	}
	t.usedLinks[k] = struct{}{}
	t.linkUses = append(t.linkUses, linkUse{
		step:      t.step,
		table:     table,
		link:      link,
		tableName: tableName,
		linkName:  linkName,
	})
}

// ddlCheck is an end-of-DDL-transaction validation registered by a DDL
// statement.
type ddlCheck struct {
	step int
	fn   func(catalog.Reader) error
}

// DeferDDLCheck registers fn to run at the end of a DDL transaction against
// the transaction's final catalog view before committing.
func (t *Tx) DeferDDLCheck(fn func(catalog.Reader) error) {
	t.ddlChecks = append(t.ddlChecks, ddlCheck{step: t.step, fn: fn})
}

// RunDDLChecks runs all deferred DDL checks in registration order against
// t.Catalog(). If a check fails, it returns the step that registered it and
// its error.
func (t *Tx) RunDDLChecks() (int, error) {
	if len(t.ddlChecks) == 0 {
		return 0, nil
	}
	c := t.Catalog()
	for _, chk := range t.ddlChecks {
		if err := chk.fn(c); err != nil {
			return chk.step, err
		}
	}
	return 0, nil
}

// use records that a statement of t used the definition of the object id,
// which has the name name.
func (t *Tx) use(id catalog.ObjectID, name catalog.ReadName) {
	if _, ok := t.used[id]; ok {
		return
	}
	if t.used == nil {
		t.used = map[catalog.ObjectID]struct{}{}
	}
	t.used[id] = struct{}{}
	name.Definition = true
	t.reads.names = append(t.reads.names, name)
	t.definitions = append(t.definitions, pointRead(t.step, int32(len(t.reads.names)), catalog.DescriptorKey(id)))
}

// NewObjectID returns an object ID that the instance never gave. It is not a
// read of t. The commit of t writes the counter of the IDs with a mark, so
// that the counter holds the highest ID at the commit.
func (t *Tx) NewObjectID() (catalog.ObjectID, error) {
	id, err := t.lead.NewObjectID()
	if err != nil {
		return 0, err
	}
	t.gaveIDs = true
	return catalog.ObjectID(id), nil
}

// Close ends the snapshot of t (and its pinned Shard 0 snapshot when present).
// A second call does nothing.
func (t *Tx) Close() error {
	if t.closed {
		return nil
	}
	t.closed = true
	err := t.snapshot.Close()
	if t.sharedSnapshot != nil {
		err = errors.Join(err, t.sharedSnapshot.Close())
	}
	return err
}

// Recount counts the writes and the record of the reads of t again from
// their content, with the rules of the account, and fails when the account
// of t counts other sizes. Only tests call it: after the operations of a
// transaction, it finds a change of the content that the account missed.
func (t *Tx) Recount() error {
	var writes, reads int64
	for k, w := range t.writes.writes {
		writes += account.WriteSize([]byte(k), w.value)
	}
	for k := range t.writes.bitmaps {
		writes += int64(len(k) + bitmap.ChunkBitmapEncodedBytes)
	}
	if t.record != nil {
		writes += int64(len(t.record.Key) + t.record.EncodedLen())
	}
	writes += t.streamBytes
	for _, d := range t.writes.deletes {
		writes += rangesSize(d.ranges)
	}
	for _, u := range t.counterOrder {
		writes += int64(len(u.mark.Key) + counterSize(u.mark))
	}
	for _, r := range t.reads.reads {
		reads += r.size()
	}
	if writes != t.acct.Writes() || reads != t.acct.ReadRecord() {
		return fmt.Errorf("the account counts %d bytes of writes and %d bytes of the record of the reads, and the content has %d and %d bytes", t.acct.Writes(), t.acct.ReadRecord(), writes, reads)
	}
	return nil
}
