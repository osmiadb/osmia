package exec

import (
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// SnapshotContext is a pure immutable snapshot execution context with no
// uncommitted writes and no OCC read-set recording. Its Snapshot-prefixed
// read methods (via access.EventSnapshotReader) prevent read-write
// transactions from satisfying SnapshotContext directly.
type SnapshotContext interface {
	access.EventSnapshotReader
	Tenant() tenant.Key
	Time() time.Time
	Catalog() catalog.Reader
}

// ShardedSnapshotContext is a SnapshotContext that also exposes per-shard
// views for scattering cross-tenant operations.
type ShardedSnapshotContext interface {
	SnapshotContext
	// ShardViews returns the view of each Data Shard that the query reads,
	// in an order that does not change during the query, or nil when the
	// query reads one Data Shard or none, or is not CROSS TENANT. The views
	// of the shards together read the rows that the context reads, and two
	// views read no row twice.
	ShardViews() []ShardView
}

// ReadContext is the read context in which a statement runs: its scan and
// event source, tenant, transaction time, catalog, and optional cross-shard
// scatter views. It is constructed only by ReadOnly, ShardedReadOnly, or
// Transactional, so a read-write transaction cannot enter the pure-snapshot
// path and cross-shard scatter requires no runtime type assertion.
type ReadContext struct {
	backend readBackend
}

// ReadOnly returns a ReadContext backed by a pure immutable snapshot.
// It panics if s is nil.
func ReadOnly(s SnapshotContext) ReadContext {
	if s == nil {
		panic("exec.ReadOnly: snapshot context is nil")
	}
	return ReadContext{backend: snapshotBackend{s: s}}
}

// ShardedReadOnly returns a ReadContext backed by a pure immutable snapshot
// that may scatter cross-tenant work across per-shard views.
// It panics if s is nil.
func ShardedReadOnly(s ShardedSnapshotContext) ReadContext {
	if s == nil {
		panic("exec.ShardedReadOnly: sharded snapshot context is nil")
	}
	return ReadContext{backend: shardedSnapshotBackend{snapshotBackend: snapshotBackend{s: s}, shards: s}}
}

// Transactional returns a ReadContext backed by a read-write transaction with
// uncommitted-write visibility and mandatory OCC read-set recording.
// It panics if tx is nil.
func Transactional(tx Txn) ReadContext {
	if tx == nil {
		panic("exec.Transactional: transaction is nil")
	}
	return ReadContext{backend: txnBackend{tx: tx}}
}

func (c ReadContext) Tenant() tenant.Key      { return c.backend.tenant() }
func (c ReadContext) Time() time.Time         { return c.backend.txTime() }
func (c ReadContext) Catalog() catalog.Reader { return c.backend.catalog() }
func (c ReadContext) ShardViews() []ShardView { return c.backend.shardViews() }
func (c ReadContext) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.backend.lookupRange(lower, upper, fn)
}
func (c ReadContext) Columnar() (access.ColumnarSource, bool, error) { return c.backend.columnar() }
func (c ReadContext) Cursor() (txn.ReadCursor, error)                { return c.backend.cursor() }
func (c ReadContext) scanSource() access.ScanSource                  { return c.backend.scanSource() }
func (c ReadContext) eventSource() access.EventScanSource            { return c.backend.eventSource() }
func (c ReadContext) cursorScanSource(cur txn.ReadCursor) access.ScanSource {
	return c.backend.cursorScanSource(cur)
}
func (c ReadContext) unrecorded() ReadContext { return ReadContext{backend: c.backend.unrecorded()} }

type readBackend interface {
	readBackend()
	tenant() tenant.Key
	txTime() time.Time
	catalog() catalog.Reader
	shardViews() []ShardView
	lookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	columnar() (access.ColumnarSource, bool, error)
	cursor() (txn.ReadCursor, error)
	scanSource() access.ScanSource
	eventSource() access.EventScanSource
	cursorScanSource(cur txn.ReadCursor) access.ScanSource
	unrecorded() readBackend
}

type snapshotBackend struct{ s SnapshotContext }

func (snapshotBackend) readBackend()              {}
func (b snapshotBackend) tenant() tenant.Key      { return b.s.Tenant() }
func (b snapshotBackend) txTime() time.Time       { return b.s.Time() }
func (b snapshotBackend) catalog() catalog.Reader { return b.s.Catalog() }
func (snapshotBackend) shardViews() []ShardView   { return nil }
func (b snapshotBackend) lookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return b.s.SnapshotLookupRange(lower, upper, fn)
}
func (b snapshotBackend) columnar() (access.ColumnarSource, bool, error) {
	cs, ok, err := b.s.SnapshotColumnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return access.ReadOnlyColumnar(cs), true, nil
}
func (b snapshotBackend) cursor() (txn.ReadCursor, error)     { return b.s.SnapshotCursor() }
func (b snapshotBackend) scanSource() access.ScanSource       { return access.ReadOnlyScan(b.s) }
func (b snapshotBackend) eventSource() access.EventScanSource { return access.ReadOnlyEventScan(b.s) }
func (b snapshotBackend) cursorScanSource(cur txn.ReadCursor) access.ScanSource {
	return access.ReadOnlyScan(&cursorSnapshot{SnapshotReader: b.s, c: cur})
}
func (b snapshotBackend) unrecorded() readBackend { return b }

type shardedSnapshotBackend struct {
	snapshotBackend
	shards ShardedSnapshotContext
}

func (b shardedSnapshotBackend) shardViews() []ShardView { return b.shards.ShardViews() }
func (b shardedSnapshotBackend) unrecorded() readBackend { return b }

type txnBackend struct{ tx Txn }

func (txnBackend) readBackend()              {}
func (b txnBackend) tenant() tenant.Key      { return b.tx.Tenant() }
func (b txnBackend) txTime() time.Time       { return b.tx.Time() }
func (b txnBackend) catalog() catalog.Reader { return b.tx.Catalog() }
func (txnBackend) shardViews() []ShardView   { return nil }
func (b txnBackend) lookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return b.tx.LookupRange(lower, upper, fn)
}
func (b txnBackend) columnar() (access.ColumnarSource, bool, error) {
	col, ok, err := b.tx.Columnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return access.TransactionalColumnar(col), true, nil
}
func (b txnBackend) cursor() (txn.ReadCursor, error) { return b.tx.Cursor() }
func (b txnBackend) scanSource() access.ScanSource   { return access.TransactionalScan(b.tx, b.tx) }
func (b txnBackend) eventSource() access.EventScanSource {
	return access.TransactionalEventScan(b.tx, b.tx)
}
func (b txnBackend) cursorScanSource(cur txn.ReadCursor) access.ScanSource {
	return access.TransactionalScan(&cursorOverlay{OverlayReader: b.tx, occ: b.tx, c: cur}, b.tx)
}
func (b txnBackend) unrecorded() readBackend { return unrecordedBackend{inner: b} }

type unrecordedBackend struct{ inner txnBackend }

func (unrecordedBackend) readBackend()              {}
func (b unrecordedBackend) tenant() tenant.Key      { return b.inner.tenant() }
func (b unrecordedBackend) txTime() time.Time       { return b.inner.txTime() }
func (b unrecordedBackend) catalog() catalog.Reader { return b.inner.catalog() }
func (unrecordedBackend) shardViews() []ShardView   { return nil }
func (b unrecordedBackend) lookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return b.inner.lookupRange(lower, upper, fn)
}
func (b unrecordedBackend) columnar() (access.ColumnarSource, bool, error) {
	return b.inner.columnar()
}
func (b unrecordedBackend) cursor() (txn.ReadCursor, error) { return b.inner.cursor() }
func (b unrecordedBackend) scanSource() access.ScanSource   { return b.inner.scanSource().WithoutOCC() }
func (b unrecordedBackend) eventSource() access.EventScanSource {
	return b.inner.eventSource().WithoutEventOCC()
}
func (b unrecordedBackend) cursorScanSource(cur txn.ReadCursor) access.ScanSource {
	return b.inner.cursorScanSource(cur).WithoutOCC()
}
func (b unrecordedBackend) unrecorded() readBackend { return b }
