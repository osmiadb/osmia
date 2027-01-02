// Package source defines the read-side interfaces and sealed scan source
// unions shared by table, columnar, bitmap, and event scans.
//
// Pure immutable snapshots use Snapshot-prefixed method names so a read-write
// *txn.Tx cannot satisfy SnapshotReader, EventSnapshotReader, or
// txn.ColumnarSnapshot at compile time. Transactional scans require both an
// OverlayReader and a mandatory OCCRecorder. None of the unions expose write
// methods.
package source

import (
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// OCCRecorder adds reads to the record of the reads of a transaction, which
// decide its conflicts, without reading their values.
type OCCRecorder interface {
	// RecordReadRange adds the half-open range [lower, upper) to the reads of
	// the transaction under src without scanning.
	RecordReadRange(src catalog.ReadSource, lower, upper []byte) error
	// RecordReadKey adds the point read of key to the reads of the transaction
	// under src without reading its value.
	RecordReadKey(src catalog.ReadSource, key []byte) error
	// RecordReadReverseBitmap adds the read of the reverse keys of the index
	// indexID of the table tableID and the tenant kt of the rows of rows to
	// the reads of the transaction under src, without reading their values.
	// A later write conflicts with it only when it writes the reverse key of
	// one of the rows. The transaction keeps a copy of rows.
	RecordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error
	// RemainingReadRecord returns the bytes by which the record of the
	// reads of the transaction can still grow before it reaches its limit.
	RemainingReadRecord() int64
}

// SnapshotReader reads immutable snapshot state without uncommitted writes
// or OCC read-set recording. Method names carry the Snapshot prefix so a
// read-write transaction cannot satisfy SnapshotReader directly and bypass
// OCC recording or uncommitted-write visibility.
type SnapshotReader interface {
	SnapshotLookup(key []byte) (value []byte, found bool, err error)
	SnapshotLookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	SnapshotLookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	SnapshotCursor() (txn.ReadCursor, error)
	SnapshotColumnar() (txn.ColumnarSnapshot, bool, error)
}

// EventSnapshotReader extends SnapshotReader with immutable Stream event reads
// and single-entry range edge lookups.
type EventSnapshotReader interface {
	SnapshotReader
	// SnapshotLookupFirst returns the first key-value pair in [lower, upper)
	// without buffering a multi-entry scan chunk. The range [lower, upper)
	// must lie within one shard.
	SnapshotLookupFirst(lower, upper []byte) (key, value []byte, found bool, err error)
	// SnapshotLookupLast returns the last key-value pair in [lower, upper)
	// without buffering a multi-entry scan chunk. The range [lower, upper)
	// must lie within one shard.
	SnapshotLookupLast(lower, upper []byte) (key, value []byte, found bool, err error)
	StreamEvent(key []byte, pos uint64) ([]byte, error)
	StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error)
}

// OverlayReader reads transactional snapshot state overlaid with the
// transaction's uncommitted writes, without OCC read-set recording.
type OverlayReader interface {
	// Lookup returns the value at key, as Tx.Lookup does, and adds nothing
	// to the reads of the transaction.
	Lookup(key []byte) (value []byte, found bool, err error)
	// LookupRange calls fn with each key from lower up to upper and its
	// value, in key order, without adding the range to the reads of the
	// transaction.
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	// LookupRangeReverse calls fn with each key from lower up to upper and
	// its value, in reverse key order, without adding the range to the reads of
	// the transaction.
	LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	// Cursor returns a ReadCursor whose reads are LookupRange reads of the
	// transaction. The caller closes it.
	Cursor() (txn.ReadCursor, error)
	// Written calls fn with each key from lower up to upper that the
	// transaction wrote, as txn.Tx.Written does.
	Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error)
	// Columnar returns the columnar projection of the state that the
	// transaction reads, and false when the state has none.
	Columnar() (txn.Columnar, bool, error)
}

// EventOverlayReader extends OverlayReader with Stream event reads and
// single-entry range edge lookups.
type EventOverlayReader interface {
	OverlayReader
	// LookupFirst returns the first key-value pair in [lower, upper) without
	// recording an OCC read. The range [lower, upper) must lie within one
	// shard.
	LookupFirst(lower, upper []byte) (key, value []byte, found bool, err error)
	// LookupLast returns the last key-value pair in [lower, upper) without
	// recording an OCC read. The range [lower, upper) must lie within one
	// shard.
	LookupLast(lower, upper []byte) (key, value []byte, found bool, err error)
	StreamEvent(key []byte, pos uint64) ([]byte, error)
	StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error)
}

var (
	_ OverlayReader      = (*txn.Tx)(nil)
	_ EventOverlayReader = (*txn.Tx)(nil)
	_ OCCRecorder        = (*txn.Tx)(nil)
)

// ColumnarSource is the sealed union of columnar projection sources: an
// immutable snapshot projection (ReadOnlyColumnar) or a transactional
// projection overlaid with uncommitted writes (TransactionalColumnar).
type ColumnarSource interface {
	columnarSource()
	// ColumnarView returns the projection view holding the rows of tenant kt of
	// table tableID, or false when unavailable.
	ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error)
	// Projected reports whether the projection holds a file of the table
	// tableID. It fails when the reader cannot read the files.
	Projected(tableID ids.ObjectID) (bool, error)
	// Written calls fn with each key in [lower, upper) that the transaction
	// wrote, or returns (false, nil) for an immutable snapshot source.
	Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error)
}

// ReadOnlyColumnar returns a ColumnarSource backed by an immutable snapshot
// projection.
func ReadOnlyColumnar(snap txn.ColumnarSnapshot) ColumnarSource {
	return readOnlyColumnar{snap: snap}
}

// TransactionalColumnar returns a ColumnarSource backed by a transactional
// columnar projection with uncommitted-write visibility.
func TransactionalColumnar(col txn.Columnar) ColumnarSource {
	return txColumnar{col: col}
}

type readOnlyColumnar struct{ snap txn.ColumnarSnapshot }

func (readOnlyColumnar) columnarSource() {}
func (c readOnlyColumnar) ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return c.snap.SnapshotColumnarView(tableID, kt)
}
func (c readOnlyColumnar) Projected(tableID ids.ObjectID) (bool, error) {
	return c.snap.SnapshotProjected(tableID)
}
func (readOnlyColumnar) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

type txColumnar struct{ col txn.Columnar }

func (txColumnar) columnarSource() {}
func (c txColumnar) ColumnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return c.col.ColumnarView(tableID, kt)
}
func (c txColumnar) Projected(tableID ids.ObjectID) (bool, error) {
	return c.col.Projected(tableID)
}
func (c txColumnar) Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	return c.col.Written(lower, upper, fn)
}

// ScanSource is the sealed union of read sources accepted by shared scan
// algorithms: an immutable snapshot (ReadOnlyScan), an immutable snapshot
// paired with a mandatory read-set recorder (RecordedSnapshotScan), a
// transactional overlay paired with a mandatory OCC read-set recorder
// (TransactionalScan), or an unrecorded overlay for non-committed estimation
// probes (UnrecordedEstimateScan).
type ScanSource interface {
	scanSource()
	Lookup(key []byte) (value []byte, found bool, err error)
	LookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	Cursor() (txn.ReadCursor, error)
	Get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	RecordReadRange(src catalog.ReadSource, lower, upper []byte) error
	RecordReadKey(src catalog.ReadSource, key []byte) error
	RecordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error
	RemainingReadRecord() int64
	Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error)
}

// ReadOnlyScan returns a ScanSource backed by an immutable snapshot reader.
func ReadOnlyScan(snap SnapshotReader) ScanSource {
	return readOnlyScan{snap: snap}
}

// RecordedSnapshotScan returns a ScanSource backed by an immutable snapshot
// reader paired with a mandatory OCC read-set recorder.
func RecordedSnapshotScan(snap SnapshotReader, occ OCCRecorder) ScanSource {
	return recordedSnapshotScan{snap: snap, occ: occ}
}

// TransactionalScan returns a ScanSource backed by a transactional overlay
// reader paired with a mandatory OCC read-set recorder.
func TransactionalScan(overlay OverlayReader, occ OCCRecorder) ScanSource {
	return transactionalScan{overlay: overlay, occ: occ}
}

// UnrecordedEstimateScan returns a ScanSource backed by a transactional overlay
// reader that records no OCC reads while preserving uncommitted-write
// visibility. Use only for cardinality estimation and non-committed probes.
func UnrecordedEstimateScan(overlay OverlayReader) ScanSource {
	return unrecordedOverlayScan{overlay: overlay}
}

type readOnlyScan struct{ snap SnapshotReader }

func (readOnlyScan) scanSource() {}
func (s readOnlyScan) Lookup(key []byte) ([]byte, bool, error) {
	return s.snap.SnapshotLookup(key)
}
func (s readOnlyScan) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRange(lower, upper, fn)
}
func (s readOnlyScan) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRangeReverse(lower, upper, fn)
}
func (s readOnlyScan) Cursor() (txn.ReadCursor, error) { return s.snap.SnapshotCursor() }
func (s readOnlyScan) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return s.snap.SnapshotLookup(key)
}
func (s readOnlyScan) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRange(lower, upper, fn)
}
func (readOnlyScan) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }
func (readOnlyScan) RecordReadKey(catalog.ReadSource, []byte) error           { return nil }
func (readOnlyScan) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (readOnlyScan) RemainingReadRecord() int64 { return math.MaxInt64 }
func (readOnlyScan) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

type recordedSnapshotScan struct {
	snap SnapshotReader
	occ  OCCRecorder
}

func (recordedSnapshotScan) scanSource() {}
func (s recordedSnapshotScan) Lookup(key []byte) ([]byte, bool, error) {
	return s.snap.SnapshotLookup(key)
}
func (s recordedSnapshotScan) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRange(lower, upper, fn)
}
func (s recordedSnapshotScan) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRangeReverse(lower, upper, fn)
}
func (s recordedSnapshotScan) Cursor() (txn.ReadCursor, error) { return s.snap.SnapshotCursor() }
func (s recordedSnapshotScan) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if err := s.occ.RecordReadKey(src, key); err != nil {
		return nil, false, err
	}
	return s.snap.SnapshotLookup(key)
}
func (s recordedSnapshotScan) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := s.occ.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return s.snap.SnapshotLookupRange(lower, upper, fn)
}
func (s recordedSnapshotScan) RecordReadRange(src catalog.ReadSource, lower, upper []byte) error {
	return s.occ.RecordReadRange(src, lower, upper)
}
func (s recordedSnapshotScan) RecordReadKey(src catalog.ReadSource, key []byte) error {
	return s.occ.RecordReadKey(src, key)
}
func (s recordedSnapshotScan) RecordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error {
	return s.occ.RecordReadReverseBitmap(src, tableID, indexID, kt, rows)
}
func (s recordedSnapshotScan) RemainingReadRecord() int64 { return s.occ.RemainingReadRecord() }
func (recordedSnapshotScan) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

type transactionalScan struct {
	overlay OverlayReader
	occ     OCCRecorder
}

func (transactionalScan) scanSource() {}
func (s transactionalScan) Lookup(key []byte) ([]byte, bool, error) {
	return s.overlay.Lookup(key)
}
func (s transactionalScan) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRange(lower, upper, fn)
}
func (s transactionalScan) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRangeReverse(lower, upper, fn)
}
func (s transactionalScan) Cursor() (txn.ReadCursor, error) { return s.overlay.Cursor() }
func (s transactionalScan) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if err := s.occ.RecordReadKey(src, key); err != nil {
		return nil, false, err
	}
	return s.overlay.Lookup(key)
}
func (s transactionalScan) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := s.occ.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return s.overlay.LookupRange(lower, upper, fn)
}
func (s transactionalScan) RecordReadRange(src catalog.ReadSource, lower, upper []byte) error {
	return s.occ.RecordReadRange(src, lower, upper)
}
func (s transactionalScan) RecordReadKey(src catalog.ReadSource, key []byte) error {
	return s.occ.RecordReadKey(src, key)
}
func (s transactionalScan) RecordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error {
	return s.occ.RecordReadReverseBitmap(src, tableID, indexID, kt, rows)
}
func (s transactionalScan) RemainingReadRecord() int64 { return s.occ.RemainingReadRecord() }
func (s transactionalScan) Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	return s.overlay.Written(lower, upper, fn)
}

type unrecordedOverlayScan struct{ overlay OverlayReader }

func (unrecordedOverlayScan) scanSource() {}
func (s unrecordedOverlayScan) Lookup(key []byte) ([]byte, bool, error) {
	return s.overlay.Lookup(key)
}
func (s unrecordedOverlayScan) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRange(lower, upper, fn)
}
func (s unrecordedOverlayScan) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRangeReverse(lower, upper, fn)
}
func (s unrecordedOverlayScan) Cursor() (txn.ReadCursor, error) { return s.overlay.Cursor() }
func (s unrecordedOverlayScan) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return s.overlay.Lookup(key)
}
func (s unrecordedOverlayScan) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRange(lower, upper, fn)
}
func (unrecordedOverlayScan) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }
func (unrecordedOverlayScan) RecordReadKey(catalog.ReadSource, []byte) error           { return nil }
func (unrecordedOverlayScan) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (unrecordedOverlayScan) RemainingReadRecord() int64 { return math.MaxInt64 }
func (s unrecordedOverlayScan) Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	return s.overlay.Written(lower, upper, fn)
}

// EventScanSource extends ScanSource with Stream event reads and single-entry
// range edge lookups.
type EventScanSource interface {
	ScanSource
	eventScanSource()
	// LookupFirst returns the first key-value pair in [lower, upper) without
	// recording an OCC read or buffering a scan chunk. The range [lower, upper)
	// must lie within one shard.
	LookupFirst(lower, upper []byte) (key, value []byte, found bool, err error)
	// LookupLast returns the last key-value pair in [lower, upper) without
	// recording an OCC read or buffering a scan chunk. The range [lower, upper)
	// must lie within one shard.
	LookupLast(lower, upper []byte) (key, value []byte, found bool, err error)
	StreamEvent(key []byte, pos uint64) ([]byte, error)
	StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error)
}

// ReadOnlyEventScan returns an EventScanSource backed by an immutable
// snapshot event reader.
func ReadOnlyEventScan(snap EventSnapshotReader) EventScanSource {
	return readOnlyEventScan{readOnlyScan: readOnlyScan{snap: snap}, snap: snap}
}

// RecordedSnapshotEventScan returns an EventScanSource backed by an immutable
// snapshot event reader paired with a mandatory OCC read-set recorder.
func RecordedSnapshotEventScan(snap EventSnapshotReader, occ OCCRecorder) EventScanSource {
	return recordedSnapshotEventScan{recordedSnapshotScan: recordedSnapshotScan{snap: snap, occ: occ}, snap: snap}
}

// TransactionalEventScan returns an EventScanSource backed by a
// transactional event overlay paired with a mandatory OCC read-set recorder.
func TransactionalEventScan(overlay EventOverlayReader, occ OCCRecorder) EventScanSource {
	return transactionalEventScan{transactionalScan: transactionalScan{overlay: overlay, occ: occ}, ev: overlay}
}

// UnrecordedEstimateEventScan returns an EventScanSource backed by a
// transactional event overlay reader that records no OCC reads while
// preserving uncommitted-write visibility. Use only for cardinality estimation
// and non-committed probes.
func UnrecordedEstimateEventScan(overlay EventOverlayReader) EventScanSource {
	return unrecordedEventOverlayScan{unrecordedOverlayScan: unrecordedOverlayScan{overlay: overlay}, ev: overlay}
}

type readOnlyEventScan struct {
	readOnlyScan
	snap EventSnapshotReader
}

func (readOnlyEventScan) eventScanSource() {}
func (s readOnlyEventScan) LookupFirst(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.snap.SnapshotLookupFirst(lower, upper)
}
func (s readOnlyEventScan) LookupLast(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.snap.SnapshotLookupLast(lower, upper)
}
func (s readOnlyEventScan) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	return s.snap.StreamEvent(key, pos)
}
func (s readOnlyEventScan) StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return s.snap.StreamEventAt(streamID, key, pos)
}

type recordedSnapshotEventScan struct {
	recordedSnapshotScan
	snap EventSnapshotReader
}

func (recordedSnapshotEventScan) eventScanSource() {}
func (s recordedSnapshotEventScan) LookupFirst(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.snap.SnapshotLookupFirst(lower, upper)
}
func (s recordedSnapshotEventScan) LookupLast(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.snap.SnapshotLookupLast(lower, upper)
}
func (s recordedSnapshotEventScan) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	return s.snap.StreamEvent(key, pos)
}
func (s recordedSnapshotEventScan) StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return s.snap.StreamEventAt(streamID, key, pos)
}

type transactionalEventScan struct {
	transactionalScan
	ev EventOverlayReader
}

func (transactionalEventScan) eventScanSource() {}
func (s transactionalEventScan) LookupFirst(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.ev.LookupFirst(lower, upper)
}
func (s transactionalEventScan) LookupLast(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.ev.LookupLast(lower, upper)
}
func (s transactionalEventScan) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	return s.ev.StreamEvent(key, pos)
}
func (s transactionalEventScan) StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return s.ev.StreamEventAt(streamID, key, pos)
}

type unrecordedEventOverlayScan struct {
	unrecordedOverlayScan
	ev EventOverlayReader
}

func (unrecordedEventOverlayScan) eventScanSource() {}
func (s unrecordedEventOverlayScan) LookupFirst(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.ev.LookupFirst(lower, upper)
}
func (s unrecordedEventOverlayScan) LookupLast(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.ev.LookupLast(lower, upper)
}
func (s unrecordedEventOverlayScan) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	return s.ev.StreamEvent(key, pos)
}
func (s unrecordedEventOverlayScan) StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return s.ev.StreamEventAt(streamID, key, pos)
}
