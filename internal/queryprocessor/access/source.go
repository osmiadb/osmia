package access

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

// EventSnapshotReader extends SnapshotReader with immutable Stream event reads.
type EventSnapshotReader interface {
	SnapshotReader
	StreamEvent(key []byte, pos uint64) ([]byte, error)
	StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error)
}

// OverlayReader reads transactional snapshot state overlaid with the
// transaction's uncommitted writes, without OCC read-set recording.
type OverlayReader interface {
	KVReader
	// Written calls fn with each key from lower up to upper that the
	// transaction wrote, as txn.Tx.Written does.
	Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error)
	// Columnar returns the columnar projection of the state that the
	// transaction reads, and false when the state has none.
	Columnar() (txn.Columnar, bool, error)
}

// EventOverlayReader extends OverlayReader with Stream event reads.
type EventOverlayReader interface {
	OverlayReader
	StreamEvent(key []byte, pos uint64) ([]byte, error)
	StreamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error)
}

var (
	_ OverlayReader      = (*txn.Tx)(nil)
	_ EventOverlayReader = (*txn.Tx)(nil)
)

// ColumnarSource is the sealed union of columnar projection sources: an
// immutable snapshot projection (ReadOnlyColumnar) or a transactional
// projection overlaid with uncommitted writes (TransactionalColumnar).
type ColumnarSource interface {
	columnarSource()
	columnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error)
	// Projected reports whether the projection holds a file of the table
	// tableID. It fails when the reader cannot read the files.
	Projected(tableID ids.ObjectID) (bool, error)
	written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error)
}

// ReadOnlyColumnar returns a ColumnarSource backed by an immutable snapshot
// projection. It panics if snap is nil.
func ReadOnlyColumnar(snap txn.ColumnarSnapshot) ColumnarSource {
	if snap == nil {
		panic("access.ReadOnlyColumnar: columnar snapshot is nil")
	}
	return readOnlyColumnar{snap: snap}
}

// TransactionalColumnar returns a ColumnarSource backed by a transactional
// columnar projection with uncommitted-write visibility. It panics if col is
// nil.
func TransactionalColumnar(col txn.Columnar) ColumnarSource {
	if col == nil {
		panic("access.TransactionalColumnar: transactional columnar is nil")
	}
	return txColumnar{col: col}
}

type readOnlyColumnar struct{ snap txn.ColumnarSnapshot }

func (readOnlyColumnar) columnarSource() {}
func (c readOnlyColumnar) columnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return c.snap.SnapshotColumnarView(tableID, kt)
}
func (c readOnlyColumnar) Projected(tableID ids.ObjectID) (bool, error) {
	return c.snap.SnapshotProjected(tableID)
}
func (readOnlyColumnar) written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

type txColumnar struct{ col txn.Columnar }

func (txColumnar) columnarSource() {}
func (c txColumnar) columnarView(tableID ids.ObjectID, kt keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return c.col.ColumnarView(tableID, kt)
}
func (c txColumnar) Projected(tableID ids.ObjectID) (bool, error) {
	return c.col.Projected(tableID)
}
func (c txColumnar) written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	return c.col.Written(lower, upper, fn)
}

// ScanSource is the sealed union of read sources accepted by shared scan
// algorithms: an immutable snapshot (ReadOnlyScan) or a transactional overlay
// paired with a mandatory OCC read-set recorder (TransactionalScan).
type ScanSource interface {
	scanSource()
	lookup(key []byte) (value []byte, found bool, err error)
	lookupRange(lower, upper []byte, fn func(key, value []byte) error) error
	lookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error
	cursor() (txn.ReadCursor, error)
	get(src catalog.ReadSource, key []byte) (value []byte, found bool, err error)
	scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	scanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error
	recordReadRange(src catalog.ReadSource, lower, upper []byte) error
	recordReadKey(src catalog.ReadSource, key []byte) error
	recordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error
	remainingReadRecord() int64
	written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (ranged bool, err error)
	columnar() (ColumnarSource, bool, error)
	// WithoutOCC returns a ScanSource over the same state that records no OCC
	// reads while preserving uncommitted-write visibility for transactional
	// sources. Use only for cardinality estimation and non-committed probes.
	WithoutOCC() ScanSource
}

// ReadOnlyScan returns a ScanSource backed by an immutable snapshot reader.
// It panics if snap is nil.
func ReadOnlyScan(snap SnapshotReader) ScanSource {
	if snap == nil {
		panic("access.ReadOnlyScan: snapshot reader is nil")
	}
	return readOnlyScan{snap: snap}
}

// TransactionalScan returns a ScanSource backed by a transactional overlay
// reader paired with a mandatory OCC read-set recorder. It panics if overlay
// or occ is nil.
func TransactionalScan(overlay OverlayReader, occ OCCRecorder) ScanSource {
	if overlay == nil {
		panic("access.TransactionalScan: overlay reader is nil")
	}
	if occ == nil {
		panic("access.TransactionalScan: OCC recorder is nil")
	}
	return transactionalScan{overlay: overlay, occ: occ}
}

type readOnlyScan struct{ snap SnapshotReader }

func (readOnlyScan) scanSource() {}
func (s readOnlyScan) lookup(key []byte) ([]byte, bool, error) {
	return s.snap.SnapshotLookup(key)
}
func (s readOnlyScan) lookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRange(lower, upper, fn)
}
func (s readOnlyScan) lookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRangeReverse(lower, upper, fn)
}
func (s readOnlyScan) cursor() (txn.ReadCursor, error) { return s.snap.SnapshotCursor() }
func (s readOnlyScan) get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return s.snap.SnapshotLookup(key)
}
func (s readOnlyScan) scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRange(lower, upper, fn)
}
func (s readOnlyScan) scanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.snap.SnapshotLookupRangeReverse(lower, upper, fn)
}
func (readOnlyScan) recordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }
func (readOnlyScan) recordReadKey(catalog.ReadSource, []byte) error           { return nil }
func (readOnlyScan) recordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (readOnlyScan) remainingReadRecord() int64 { return math.MaxInt64 }
func (readOnlyScan) written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}
func (s readOnlyScan) columnar() (ColumnarSource, bool, error) {
	cs, ok, err := s.snap.SnapshotColumnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return ReadOnlyColumnar(cs), true, nil
}
func (s readOnlyScan) WithoutOCC() ScanSource { return s }

type transactionalScan struct {
	overlay OverlayReader
	occ     OCCRecorder
}

func (transactionalScan) scanSource() {}
func (s transactionalScan) lookup(key []byte) ([]byte, bool, error) {
	return s.overlay.Lookup(key)
}
func (s transactionalScan) lookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRange(lower, upper, fn)
}
func (s transactionalScan) lookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRangeReverse(lower, upper, fn)
}
func (s transactionalScan) cursor() (txn.ReadCursor, error) { return s.overlay.Cursor() }
func (s transactionalScan) get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return s.overlay.Get(src, key)
}
func (s transactionalScan) scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.Scan(src, lower, upper, fn)
}
func (s transactionalScan) scanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.ScanReverse(src, lower, upper, fn)
}
func (s transactionalScan) recordReadRange(src catalog.ReadSource, lower, upper []byte) error {
	return s.occ.RecordReadRange(src, lower, upper)
}
func (s transactionalScan) recordReadKey(src catalog.ReadSource, key []byte) error {
	return s.occ.RecordReadKey(src, key)
}
func (s transactionalScan) recordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error {
	return s.occ.RecordReadReverseBitmap(src, tableID, indexID, kt, rows)
}
func (s transactionalScan) remainingReadRecord() int64 { return s.occ.RemainingReadRecord() }
func (s transactionalScan) written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	return s.overlay.Written(lower, upper, fn)
}
func (s transactionalScan) columnar() (ColumnarSource, bool, error) {
	col, ok, err := s.overlay.Columnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return TransactionalColumnar(col), true, nil
}
func (s transactionalScan) WithoutOCC() ScanSource {
	return unrecordedOverlayScan{overlay: s.overlay}
}

type unrecordedOverlayScan struct{ overlay OverlayReader }

func (unrecordedOverlayScan) scanSource() {}
func (s unrecordedOverlayScan) lookup(key []byte) ([]byte, bool, error) {
	return s.overlay.Lookup(key)
}
func (s unrecordedOverlayScan) lookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRange(lower, upper, fn)
}
func (s unrecordedOverlayScan) lookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRangeReverse(lower, upper, fn)
}
func (s unrecordedOverlayScan) cursor() (txn.ReadCursor, error) { return s.overlay.Cursor() }
func (s unrecordedOverlayScan) get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return s.overlay.Lookup(key)
}
func (s unrecordedOverlayScan) scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRange(lower, upper, fn)
}
func (s unrecordedOverlayScan) scanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.overlay.LookupRangeReverse(lower, upper, fn)
}
func (unrecordedOverlayScan) recordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }
func (unrecordedOverlayScan) recordReadKey(catalog.ReadSource, []byte) error           { return nil }
func (unrecordedOverlayScan) recordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (unrecordedOverlayScan) remainingReadRecord() int64 { return math.MaxInt64 }
func (s unrecordedOverlayScan) written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	return s.overlay.Written(lower, upper, fn)
}
func (s unrecordedOverlayScan) columnar() (ColumnarSource, bool, error) {
	col, ok, err := s.overlay.Columnar()
	if err != nil || !ok {
		return nil, false, err
	}
	return TransactionalColumnar(col), true, nil
}
func (s unrecordedOverlayScan) WithoutOCC() ScanSource { return s }

// EventScanSource extends ScanSource with Stream event reads.
type EventScanSource interface {
	ScanSource
	eventScanSource()
	streamEvent(key []byte, pos uint64) ([]byte, error)
	streamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error)
	// WithoutEventOCC returns an EventScanSource over the same state that
	// records no OCC reads while preserving uncommitted-write visibility for
	// transactional sources.
	WithoutEventOCC() EventScanSource
}

// ReadOnlyEventScan returns an EventScanSource backed by an immutable
// snapshot event reader. It panics if snap is nil.
func ReadOnlyEventScan(snap EventSnapshotReader) EventScanSource {
	if snap == nil {
		panic("access.ReadOnlyEventScan: event snapshot reader is nil")
	}
	return readOnlyEventScan{readOnlyScan: readOnlyScan{snap: snap}, snap: snap}
}

// TransactionalEventScan returns an EventScanSource backed by a
// transactional event overlay paired with a mandatory OCC read-set recorder.
// It panics if overlay or occ is nil.
func TransactionalEventScan(overlay EventOverlayReader, occ OCCRecorder) EventScanSource {
	if overlay == nil {
		panic("access.TransactionalEventScan: event overlay reader is nil")
	}
	if occ == nil {
		panic("access.TransactionalEventScan: OCC recorder is nil")
	}
	return transactionalEventScan{
		transactionalScan: transactionalScan{overlay: overlay, occ: occ},
		ev:                overlay,
	}
}

type readOnlyEventScan struct {
	readOnlyScan
	snap EventSnapshotReader
}

func (readOnlyEventScan) eventScanSource() {}
func (s readOnlyEventScan) streamEvent(key []byte, pos uint64) ([]byte, error) {
	return s.snap.StreamEvent(key, pos)
}
func (s readOnlyEventScan) streamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return s.snap.StreamEventAt(streamID, key, pos)
}
func (s readOnlyEventScan) WithoutEventOCC() EventScanSource { return s }

type transactionalEventScan struct {
	transactionalScan
	ev EventOverlayReader
}

func (transactionalEventScan) eventScanSource() {}
func (s transactionalEventScan) streamEvent(key []byte, pos uint64) ([]byte, error) {
	return s.ev.StreamEvent(key, pos)
}
func (s transactionalEventScan) streamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return s.ev.StreamEventAt(streamID, key, pos)
}
func (s transactionalEventScan) WithoutEventOCC() EventScanSource {
	return unrecordedEventScan{
		unrecordedOverlayScan: unrecordedOverlayScan{overlay: s.overlay},
		ev:                    s.ev,
	}
}

type unrecordedEventScan struct {
	unrecordedOverlayScan
	ev EventOverlayReader
}

func (unrecordedEventScan) eventScanSource() {}
func (s unrecordedEventScan) streamEvent(key []byte, pos uint64) ([]byte, error) {
	return s.ev.StreamEvent(key, pos)
}
func (s unrecordedEventScan) streamEventAt(streamID logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return s.ev.StreamEventAt(streamID, key, pos)
}
func (s unrecordedEventScan) WithoutEventOCC() EventScanSource { return s }
