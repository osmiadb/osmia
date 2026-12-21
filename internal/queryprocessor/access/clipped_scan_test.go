package access

import (
	"bytes"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
)

func TestClippedScanWidenEdgeCases(t *testing.T) {
	spanEqual := func(got [2][]byte, start, end []byte) bool {
		return bytes.Equal(got[0], start) && (got[1] == nil) == (end == nil) && bytes.Equal(got[1], end)
	}

	t.Run("forward unbounded group clamps to bounded span", func(t *testing.T) {
		tx := newTenantEnumTxn()
		cs := NewClippedScan(source.TransactionalScan(tx, tx), nil, keyspace.Span{Start: []byte{0x10}, End: []byte{0x50}}, false)
		cs.Widen(keyspace.Span{Start: []byte{0x20}, End: nil})
		lo, hi, ok := cs.StoppedBounds()
		if !ok || !bytes.Equal(lo, []byte{0x10}) || !bytes.Equal(hi, []byte{0x50}) {
			t.Fatalf("StoppedBounds() = (%x, %x, %v), want (10, 50, true)", lo, hi, ok)
		}
		if err := cs.Record(true); err != nil {
			t.Fatal(err)
		}
		if len(tx.recordedRanges) != 1 || !spanEqual(tx.recordedRanges[0], []byte{0x10}, []byte{0x50}) {
			t.Fatalf("recordedRanges = %x, want [(10, 50)]", tx.recordedRanges)
		}
	})

	t.Run("forward unbounded group stays unbounded on unbounded span", func(t *testing.T) {
		tx := newTenantEnumTxn()
		cs := NewClippedScan(source.TransactionalScan(tx, tx), nil, keyspace.Span{Start: []byte{0x10}, End: nil}, false)
		cs.Widen(keyspace.Span{Start: []byte{0x20}, End: nil})
		// A later bounded Widen and Touch must not shrink the unbounded upper bound.
		cs.Widen(keyspace.Span{Start: []byte{0x20}, End: []byte{0x30}})
		cs.Touch([]byte{0x25})
		lo, hi, ok := cs.StoppedBounds()
		if !ok || !bytes.Equal(lo, []byte{0x10}) || hi != nil {
			t.Fatalf("StoppedBounds() = (%x, %x, %v), want (10, <nil>, true)", lo, hi, ok)
		}
		if err := cs.Record(true); err != nil {
			t.Fatal(err)
		}
		if len(tx.recordedRanges) != 1 || !spanEqual(tx.recordedRanges[0], []byte{0x10}, nil) {
			t.Fatalf("recordedRanges = %x, want [(10, <nil>)]", tx.recordedRanges)
		}
	})

	t.Run("forward bounded then unbounded group on unbounded span", func(t *testing.T) {
		tx := newTenantEnumTxn()
		cs := NewClippedScan(source.TransactionalScan(tx, tx), nil, keyspace.Span{Start: []byte{0x10}, End: nil}, false)
		cs.Widen(keyspace.Span{Start: []byte{0x10}, End: []byte{0x20}})
		cs.Widen(keyspace.Span{Start: []byte{0x30}, End: nil})
		lo, hi, ok := cs.StoppedBounds()
		if !ok || !bytes.Equal(lo, []byte{0x10}) || hi != nil {
			t.Fatalf("StoppedBounds() = (%x, %x, %v), want (10, <nil>, true)", lo, hi, ok)
		}
	})

	t.Run("forward unbounded group on empty bounded span records nothing", func(t *testing.T) {
		tx := newTenantEnumTxn()
		cs := NewClippedScan(source.TransactionalScan(tx, tx), nil, keyspace.Span{Start: []byte{0x20}, End: []byte{0x20}}, false)
		cs.Widen(keyspace.Span{Start: []byte{0x20}, End: nil})
		if _, _, ok := cs.StoppedBounds(); ok {
			t.Fatalf("StoppedBounds() reported ok=true on empty span")
		}
		if err := cs.Record(true); err != nil {
			t.Fatal(err)
		}
		if len(tx.recordedRanges) != 0 {
			t.Fatalf("recordedRanges = %x, want empty", tx.recordedRanges)
		}
	})

	t.Run("forward bounded widening and clamping with touch", func(t *testing.T) {
		tx := newTenantEnumTxn()
		cs := NewClippedScan(source.TransactionalScan(tx, tx), nil, keyspace.Span{Start: []byte{0x10}, End: []byte{0x50}}, false)
		cs.Widen(keyspace.Span{Start: []byte{0x05}, End: []byte{0x09}})
		if _, _, ok := cs.StoppedBounds(); ok {
			t.Fatalf("expected ok=false when widen ends before span.Start")
		}
		cs.Widen(keyspace.Span{Start: []byte{0x10}, End: []byte{0x20}})
		cs.Touch([]byte{0x25})
		lo, hi, ok := cs.StoppedBounds()
		wantHi := codec.KeyAfter([]byte{0x25})
		if !ok || !bytes.Equal(lo, []byte{0x10}) || !bytes.Equal(hi, wantHi) {
			t.Fatalf("StoppedBounds() = (%x, %x, %v), want (10, %x, true)", lo, hi, ok, wantHi)
		}
		cs.Widen(keyspace.Span{Start: []byte{0x30}, End: []byte{0x90}})
		lo, hi, ok = cs.StoppedBounds()
		if !ok || !bytes.Equal(lo, []byte{0x10}) || !bytes.Equal(hi, []byte{0x50}) {
			t.Fatalf("StoppedBounds() = (%x, %x, %v), want (10, 50, true)", lo, hi, ok)
		}
	})

	t.Run("reverse widening and clamping", func(t *testing.T) {
		tx := newTenantEnumTxn()
		cs := NewClippedScan(source.TransactionalScan(tx, tx), nil, keyspace.Span{Start: []byte{0x10}, End: nil}, true)
		cs.Widen(keyspace.Span{Start: []byte{0x30}, End: []byte{0x40}})
		cs.Touch([]byte{0x20})
		lo, hi, ok := cs.StoppedBounds()
		if !ok || !bytes.Equal(lo, []byte{0x20}) || hi != nil {
			t.Fatalf("StoppedBounds() = (%x, %x, %v), want (20, <nil>, true)", lo, hi, ok)
		}
		cs.Widen(keyspace.Span{Start: []byte{0x05}, End: []byte{0x20}})
		lo, hi, ok = cs.StoppedBounds()
		if !ok || !bytes.Equal(lo, []byte{0x10}) || hi != nil {
			t.Fatalf("StoppedBounds() = (%x, %x, %v), want (10, <nil>, true)", lo, hi, ok)
		}
	})
}
