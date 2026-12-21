package access

import (
	"errors"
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
	lookups, ranges, revRanges, written, events, eventsAt int
}

func (o *spyOverlay) Lookup([]byte) ([]byte, bool, error) {
	o.lookups++
	return nil, false, nil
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
	o.events++
	return nil, nil
}
func (o *spyOverlay) StreamEventAt(logentry.StreamID, []byte, uint64) ([]byte, error) {
	o.eventsAt++
	return nil, nil
}

type spyOCC struct {
	ranges, keys, reverse, remaining int
	rangeErr, keyErr                 error
}

func (o *spyOCC) RecordReadRange(catalog.ReadSource, []byte, []byte) error {
	o.ranges++
	return o.rangeErr
}
func (o *spyOCC) RecordReadKey(catalog.ReadSource, []byte) error {
	o.keys++
	return o.keyErr
}
func (o *spyOCC) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	o.reverse++
	return nil
}
func (o *spyOCC) RemainingReadRecord() int64 { o.remaining++; return 42 }

func TestScanSourceDispatchesPureOverlayAndUnrecorded(t *testing.T) {
	snap := &stubSnap{}
	ro := ReadOnlyScan(snap)
	if _, _, err := ro.get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := ro.scan(nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if ranged, err := ro.written(nil, opt.None[[]byte](), nil); err != nil || ranged {
		t.Fatalf("readOnlyScan.written = (%t, %v), want (false, nil)", ranged, err)
	}
	if rem := ro.remainingReadRecord(); rem != math.MaxInt64 {
		t.Fatalf("readOnlyScan.remainingReadRecord = %d, want MaxInt64", rem)
	}
	if snap.lookups != 1 || snap.ranges != 1 {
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
	if ov.lookups != 1 || ov.ranges != 1 || ov.written != 1 {
		t.Fatalf("unexpected overlay calls: %+v", *ov)
	}
	if occ.keys != 2 || occ.ranges != 2 || occ.reverse != 1 || occ.remaining != 1 {
		t.Fatalf("unexpected occ calls: %+v", *occ)
	}

	errKey := errors.New("key record failed")
	errRange := errors.New("range record failed")
	occ.keyErr, occ.rangeErr = errKey, errRange
	if _, _, err := tx.get(nil, []byte("k")); !errors.Is(err, errKey) {
		t.Fatalf("tx.get error = %v, want %v", err, errKey)
	}
	if err := tx.scan(nil, nil, nil, nil); !errors.Is(err, errRange) {
		t.Fatalf("tx.scan error = %v, want %v", err, errRange)
	}
	if ov.lookups != 1 || ov.ranges != 1 {
		t.Fatalf("overlay read ran after RecordRead error: %+v", *ov)
	}
	occ.keyErr, occ.rangeErr = nil, nil

	unrec := UnrecordedEstimateScan(tx)
	if _, _, err := unrec.get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := unrec.scan(nil, nil, nil, nil); err != nil {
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
	if ov.lookups != 2 || ov.ranges != 2 || ov.written != 2 {
		t.Fatalf("unexpected unrecorded overlay calls: %+v", *ov)
	}
	if occ.ranges != 3 || occ.keys != 3 || occ.reverse != 1 {
		t.Fatalf("UnrecordedEstimateScan recorded OCC calls: %+v", *occ)
	}

	evTx := TransactionalEventScan(ov, occ)
	evUnrec := UnrecordedEstimateEventScan(evTx)
	if _, _, err := evUnrec.get(nil, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if err := evUnrec.scan(nil, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := evUnrec.streamEvent([]byte("k"), 1); err != nil {
		t.Fatal(err)
	}
	if _, err := evUnrec.streamEventAt(1, []byte("k"), 1); err != nil {
		t.Fatal(err)
	}
	if ov.lookups != 3 || ov.ranges != 3 || ov.events != 1 || ov.eventsAt != 1 {
		t.Fatalf("unexpected unrecorded event overlay calls: %+v", *ov)
	}
	if occ.ranges != 3 || occ.keys != 3 {
		t.Fatalf("UnrecordedEstimateEventScan recorded OCC calls: %+v", *occ)
	}
	if _, ok := UnrecordedEstimateScan(evTx).(EventScanSource); !ok {
		t.Fatal("UnrecordedEstimateScan downgraded EventScanSource")
	}
}
