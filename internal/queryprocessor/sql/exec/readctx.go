package exec

import (
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// SnapshotContext is a pure immutable snapshot execution context with no
// uncommitted writes and no OCC read-set recording. Its Snapshot-prefixed
// read methods (via source.EventSnapshotReader) prevent read-write
// transactions from satisfying SnapshotContext directly.
type SnapshotContext interface {
	source.EventSnapshotReader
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

// ReadContext is the sealed read context in which a statement runs: its scan
// and event source, tenant, transaction time, catalog, and optional
// cross-shard scatter views. It is constructed only by ReadOnly,
// RecordedReadOnly, ShardedReadOnly, or Transactional, so a read-write
// transaction cannot enter the pure-snapshot path and cross-shard scatter
// requires no runtime type assertion.
type ReadContext interface {
	readContext()
	Tenant() tenant.Key
	Time() time.Time
	Catalog() catalog.Reader
	ShardViews() []ShardView
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	Columnar() (source.ColumnarSource, bool, error)
	Cursor() (txn.ReadCursor, error)
	scanSource() source.ScanSource
	eventSource() source.EventScanSource
	cursorScanSource(cur txn.ReadCursor) source.ScanSource
	unrecorded() ReadContext
}

// ReadOnly returns a ReadContext backed by a pure immutable snapshot.
func ReadOnly(s SnapshotContext) ReadContext {
	return snapshotContext{s: s}
}

// RecordedReadOnly returns a ReadContext backed by a pure immutable snapshot
// paired with a mandatory read-set recorder.
func RecordedReadOnly(s SnapshotContext, occ source.OCCRecorder) ReadContext {
	return recordedSnapshotContext{snapshotContext: snapshotContext{s: s}, occ: occ}
}

// ShardedReadOnly returns a ReadContext backed by a pure immutable snapshot
// that may scatter cross-tenant work across per-shard views.
func ShardedReadOnly(s ShardedSnapshotContext) ReadContext {
	return shardedSnapshotContext{s: s, shards: s}
}

// Transactional returns a ReadContext backed by a read-write transaction with
// uncommitted-write visibility and mandatory OCC read-set recording.
func Transactional(tx Txn) ReadContext {
	return txnContext{tx: tx}
}

type snapshotContext struct{ s SnapshotContext }

func (snapshotContext) readContext()              {}
func (c snapshotContext) Tenant() tenant.Key      { return c.s.Tenant() }
func (c snapshotContext) Time() time.Time         { return c.s.Time() }
func (c snapshotContext) Catalog() catalog.Reader { return c.s.Catalog() }
func (snapshotContext) ShardViews() []ShardView   { return nil }
func (c snapshotContext) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.SnapshotLookupRange(lower, upper, fn)
}
func (c snapshotContext) Columnar() (source.ColumnarSource, bool, error) {
	cs, ok, err := c.s.SnapshotColumnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return source.ReadOnlyColumnar(cs), true, nil
}
func (c snapshotContext) Cursor() (txn.ReadCursor, error)     { return c.s.SnapshotCursor() }
func (c snapshotContext) scanSource() source.ScanSource       { return source.ReadOnlyScan(c.s) }
func (c snapshotContext) eventSource() source.EventScanSource { return source.ReadOnlyEventScan(c.s) }
func (c snapshotContext) cursorScanSource(cur txn.ReadCursor) source.ScanSource {
	return source.ReadOnlyScan(&cursorSnapshot{SnapshotReader: c.s, c: cur})
}
func (c snapshotContext) unrecorded() ReadContext { return c }

type recordedSnapshotContext struct {
	snapshotContext
	occ source.OCCRecorder
}

func (c recordedSnapshotContext) scanSource() source.ScanSource {
	return source.RecordedSnapshotScan(c.s, c.occ)
}
func (c recordedSnapshotContext) eventSource() source.EventScanSource {
	return source.RecordedSnapshotEventScan(c.s, c.occ)
}
func (c recordedSnapshotContext) cursorScanSource(cur txn.ReadCursor) source.ScanSource {
	return source.RecordedSnapshotScan(&cursorSnapshot{SnapshotReader: c.s, c: cur}, c.occ)
}
func (c recordedSnapshotContext) unrecorded() ReadContext { return c.snapshotContext }

type shardedSnapshotContext struct {
	snapshotContext
	shards ShardedSnapshotContext
}

func (c shardedSnapshotContext) ShardViews() []ShardView { return c.shards.ShardViews() }
func (c shardedSnapshotContext) unrecorded() ReadContext { return c }

type txnContext struct{ tx Txn }

func (txnContext) readContext()              {}
func (c txnContext) Tenant() tenant.Key      { return c.tx.Tenant() }
func (c txnContext) Time() time.Time         { return c.tx.Time() }
func (c txnContext) Catalog() catalog.Reader { return c.tx.Catalog() }
func (txnContext) ShardViews() []ShardView   { return nil }
func (c txnContext) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.tx.LookupRange(lower, upper, fn)
}
func (c txnContext) Columnar() (source.ColumnarSource, bool, error) {
	col, ok, err := c.tx.Columnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return source.TransactionalColumnar(col), true, nil
}
func (c txnContext) Cursor() (txn.ReadCursor, error) { return c.tx.Cursor() }
func (c txnContext) scanSource() source.ScanSource   { return source.TransactionalScan(c.tx, c.tx) }
func (c txnContext) eventSource() source.EventScanSource {
	return source.TransactionalEventScan(c.tx, c.tx)
}
func (c txnContext) cursorScanSource(cur txn.ReadCursor) source.ScanSource {
	return source.TransactionalScan(&cursorOverlay{OverlayReader: c.tx, c: cur}, c.tx)
}
func (c txnContext) unrecorded() ReadContext { return unrecordedContext{tx: c.tx} }

type unrecordedContext struct{ txnContext }

func (c unrecordedContext) scanSource() source.ScanSource {
	return source.UnrecordedEstimateScan(c.tx)
}
func (c unrecordedContext) eventSource() source.EventScanSource {
	return source.UnrecordedEstimateEventScan(c.tx)
}
func (c unrecordedContext) cursorScanSource(cur txn.ReadCursor) source.ScanSource {
	return source.UnrecordedEstimateScan(&cursorOverlay{OverlayReader: c.tx, c: cur})
}
func (c unrecordedContext) unrecorded() ReadContext { return c }
