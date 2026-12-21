package access

import (
	"math"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

// TestTxnCannotSatisfyPureSnapshotInterfaces proves at compile-type level that
// *txn.Tx cannot be passed to ReadOnlyScan, ReadOnlyEventScan, or
// ReadOnlyColumnar, preventing accidental OCC and overlay bypass.
func TestTxnCannotSatisfyPureSnapshotInterfaces(t *testing.T) {
	txType := reflect.TypeFor[*txn.Tx]()
	for _, tc := range []struct {
		name  string
		iface reflect.Type
		want  bool
	}{
		{"SnapshotReader", reflect.TypeFor[SnapshotReader](), false},
		{"EventSnapshotReader", reflect.TypeFor[EventSnapshotReader](), false},
		{"ColumnarSnapshot", reflect.TypeFor[txn.ColumnarSnapshot](), false},
		{"OverlayReader", reflect.TypeFor[OverlayReader](), true},
		{"EventOverlayReader", reflect.TypeFor[EventOverlayReader](), true},
		{"OCCRecorder", reflect.TypeFor[OCCRecorder](), true},
		{"Reader", reflect.TypeFor[Reader](), true},
		{"EventReader", reflect.TypeFor[EventReader](), true},
		{"TableWriter", reflect.TypeFor[TableWriter](), true},
		{"Columnar", reflect.TypeFor[txn.Columnar](), true},
	} {
		if got := txType.Implements(tc.iface); got != tc.want {
			t.Errorf("(*txn.Tx).Implements(%s) = %t, want %t", tc.name, got, tc.want)
		}
	}
}

type stubSnap struct {
	lookups, ranges, revRanges, cursors, colCalls int
}

func (s *stubSnap) SnapshotLookup([]byte) ([]byte, bool, error) {
	s.lookups++
	return []byte("v"), true, nil
}
func (s *stubSnap) SnapshotLookupRange(_, _ []byte, _ func(key, value []byte) error) error {
	s.ranges++
	return nil
}
func (s *stubSnap) SnapshotLookupRangeReverse(_, _ []byte, _ func(key, value []byte) error) error {
	s.revRanges++
	return nil
}
func (s *stubSnap) SnapshotCursor() (txn.ReadCursor, error) {
	s.cursors++
	return nil, nil
}
func (s *stubSnap) SnapshotColumnar() (txn.ColumnarSnapshot, bool, error) {
	s.colCalls++
	return nil, false, nil
}

type spyOverlay struct {
	gets, lookups, scans, ranges, revScans, revRanges, written int
}

func (o *spyOverlay) Get(catalog.ReadSource, []byte) ([]byte, bool, error) {
	o.gets++
	return nil, false, nil
}
func (o *spyOverlay) Scan(catalog.ReadSource, []byte, []byte, func(key, value []byte) error) error {
	o.scans++
	return nil
}
func (o *spyOverlay) Lookup([]byte) ([]byte, bool, error) {
	o.lookups++
	return nil, false, nil
}
func (o *spyOverlay) ScanReverse(catalog.ReadSource, []byte, []byte, func(key, value []byte) error) error {
	o.revScans++
	return nil
}
func (o *spyOverlay) LookupRange([]byte, []byte, func(key, value []byte) error) error {
	o.ranges++
	return nil
}
func (o *spyOverlay) LookupRangeReverse([]byte, []byte, func(key, value []byte) error) error {
	o.revRanges++
	return nil
}
func (o *spyOverlay) Cursor() (txn.ReadCursor, error) { return nil, nil }
func (o *spyOverlay) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	o.written++
	return true, nil
}
func (o *spyOverlay) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (o *spyOverlay) StreamEvent([]byte, uint64) ([]byte, error) {
	return nil, nil
}
func (o *spyOverlay) StreamEventAt(logentry.StreamID, []byte, uint64) ([]byte, error) {
	return nil, nil
}

type spyOCC struct {
	ranges, keys, reverse, remaining int
}

func (o *spyOCC) RecordReadRange(catalog.ReadSource, []byte, []byte) error { o.ranges++; return nil }
func (o *spyOCC) RecordReadKey(catalog.ReadSource, []byte) error           { o.keys++; return nil }
func (o *spyOCC) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	o.reverse++
	return nil
}
func (o *spyOCC) RemainingReadRecord() int64 { o.remaining++; return 42 }

func TestScanSourceConstructorsRejectNil(t *testing.T) {
	ov := &spyOverlay{}
	occ := &spyOCC{}
	mustPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s did not panic on nil input", name)
			}
		}()
		fn()
	}
	mustPanic("ReadOnlyScan(nil)", func() { ReadOnlyScan(nil) })
	mustPanic("TransactionalScan(nil, occ)", func() { TransactionalScan(nil, occ) })
	mustPanic("TransactionalScan(ov, nil)", func() { TransactionalScan(ov, nil) })
	mustPanic("ReadOnlyEventScan(nil)", func() { ReadOnlyEventScan(nil) })
	mustPanic("TransactionalEventScan(nil, occ)", func() { TransactionalEventScan(nil, occ) })
	mustPanic("TransactionalEventScan(ov, nil)", func() { TransactionalEventScan(ov, nil) })
	mustPanic("ReadOnlyColumnar(nil)", func() { ReadOnlyColumnar(nil) })
	mustPanic("TransactionalColumnar(nil)", func() { TransactionalColumnar(nil) })
}

func TestScanSourceDispatchesPureOverlayAndUnrecorded(t *testing.T) {
	snap := &stubSnap{}
	ro := ReadOnlyScan(snap)
	if _, _, err := ro.get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := ro.scan(nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := ro.scanReverse(nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if ranged, err := ro.written(nil, opt.None[[]byte](), nil); err != nil || ranged {
		t.Fatalf("readOnlyScan.written = (%t, %v), want (false, nil)", ranged, err)
	}
	if rem := ro.remainingReadRecord(); rem != math.MaxInt64 {
		t.Fatalf("readOnlyScan.remainingReadRecord = %d, want MaxInt64", rem)
	}
	if snap.lookups != 1 || snap.ranges != 1 || snap.revRanges != 1 {
		t.Fatalf("unexpected snapshot calls: %+v", *snap)
	}

	ov := &spyOverlay{}
	occ := &spyOCC{}
	tx := TransactionalScan(ov, occ)
	if _, _, err := tx.get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := tx.scan(nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.scanReverse(nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.recordReadRange(nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.recordReadKey(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := tx.recordReadReverseBitmap(nil, 1, 1, keyspace.NoTenant(), nil); err != nil {
		t.Fatal(err)
	}
	if rem := tx.remainingReadRecord(); rem != 42 {
		t.Fatalf("transactionalScan.remainingReadRecord = %d, want 42", rem)
	}
	if ranged, err := tx.written(nil, opt.None[[]byte](), nil); err != nil || !ranged {
		t.Fatalf("transactionalScan.written = (%t, %v), want (true, nil)", ranged, err)
	}
	if ov.gets != 1 || ov.scans != 1 || ov.revScans != 1 || ov.written != 1 {
		t.Fatalf("unexpected overlay calls: %+v", *ov)
	}
	if occ.ranges != 1 || occ.keys != 1 || occ.reverse != 1 || occ.remaining != 1 {
		t.Fatalf("unexpected occ calls: %+v", *occ)
	}

	unrec := tx.WithoutOCC()
	if _, _, err := unrec.get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := unrec.scan(nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := unrec.scanReverse(nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := unrec.recordReadRange(nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := unrec.recordReadKey(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := unrec.recordReadReverseBitmap(nil, 1, 1, keyspace.NoTenant(), nil); err != nil {
		t.Fatal(err)
	}
	if ranged, err := unrec.written(nil, opt.None[[]byte](), nil); err != nil || !ranged {
		t.Fatalf("unrecordedOverlayScan.written = (%t, %v), want (true, nil)", ranged, err)
	}
	if ov.lookups != 1 || ov.ranges != 1 || ov.revRanges != 1 || ov.written != 2 {
		t.Fatalf("unexpected unrecorded overlay calls: %+v", *ov)
	}
	if occ.ranges != 1 || occ.keys != 1 || occ.reverse != 1 {
		t.Fatalf("WithoutOCC recorded OCC calls: %+v", *occ)
	}
}
