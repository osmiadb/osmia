package columnar

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
)

func TestRowGroupBuilderResetRetainsCapacityAndClearsState(t *testing.T) {
	cols := []colpart.Column{
		{ID: 1, Kind: colpart.KindInt64},
		{ID: 2, Kind: colpart.KindString},
	}
	rg := newRowGroupBuilder(cols)
	var cs codecs

	row := &colpart.Row{
		EncTenant: []byte("tenant-a"),
		RowID:     ids.RowID(1),
		PK:        []byte("pk-1"),
		KVBytes:   32,
		Values: []colpart.Value{
			{Int64: 42},
			{String: []byte("hello")},
		},
	}
	if err := rg.addRow(row, true); err != nil {
		t.Fatalf("addRow: %v", err)
	}
	oversized := &colpart.Row{
		EncTenant: []byte("tenant-a"),
		RowID:     ids.RowID(2),
		PK:        []byte("pk-2"),
		KVBytes:   512,
		Values: []colpart.Value{
			{Null: true},
			{String: bytes.Repeat([]byte("z"), colpart.MaxStringBytes+10)},
		},
	}
	if err := rg.addRow(oversized, false); err != nil {
		t.Fatalf("addRow oversized: %v", err)
	}
	if _, _, err := rg.encode(&cs, 0); err != nil {
		t.Fatalf("encode: %v", err)
	}

	bufCap := cap(rg.buf)
	rawBufCap := cap(rg.rawBuf)
	spansCap := cap(rg.spans)
	rowIDsCap := cap(rg.rowIDs.rowIDs)
	pksStrsCap := cap(rg.pks.strs)
	pksDataCap := cap(rg.pks.strData)
	kvCap := cap(rg.kv.u64)
	col0Cap := cap(rg.cols[0].blk.i64)
	col1StrsCap := cap(rg.cols[1].blk.strs)
	col1DataCap := cap(rg.cols[1].blk.strData)

	if bufCap == 0 || rawBufCap == 0 || spansCap == 0 || rowIDsCap == 0 || pksStrsCap == 0 || pksDataCap == 0 || kvCap == 0 || col0Cap == 0 || col1StrsCap == 0 || col1DataCap == 0 {
		t.Fatalf("expected non-zero capacities before reset: buf=%d rawBuf=%d spans=%d rowIDs=%d pks=(%d,%d) kv=%d col0=%d col1=(%d,%d)",
			bufCap, rawBufCap, spansCap, rowIDsCap, pksStrsCap, pksDataCap, kvCap, col0Cap, col1StrsCap, col1DataCap)
	}

	bufPtr := &rg.buf[0]
	rawBufPtr := &rg.rawBuf[0]
	spansPtr := &rg.spans[0]
	rowIDsPtr := &rg.rowIDs.rowIDs[0]
	pksStrsPtr := &rg.pks.strs[0]
	pksDataPtr := &rg.pks.strData[0]
	kvPtr := &rg.kv.u64[0]
	col0Ptr := &rg.cols[0].blk.i64[0]
	col1StrsPtr := &rg.cols[1].blk.strs[0]
	col1DataPtr := &rg.cols[1].blk.strData[0]

	rg.reset()

	if rg.rows != 0 || rg.spanBytes != 0 || len(rg.spans) != 0 || len(rg.buf) != 0 || len(rg.rawBuf) != 0 {
		t.Fatalf("reset left row-group state: rows=%d spanBytes=%d spans=%d buf=%d rawBuf=%d",
			rg.rows, rg.spanBytes, len(rg.spans), len(rg.buf), len(rg.rawBuf))
	}
	if rg.cols[0].blk.nullCount != 0 || rg.cols[0].blk.nulls.has(1) || rg.cols[1].blk.oversizedCount != 0 || rg.cols[1].blk.oversized.has(1) || rg.cols[1].lo != nil || rg.cols[1].hi != nil {
		t.Fatalf("reset left column flags or bounds")
	}
	if cap(rg.buf) < bufCap || cap(rg.rawBuf) < rawBufCap || cap(rg.spans) < spansCap ||
		cap(rg.rowIDs.rowIDs) < rowIDsCap || cap(rg.pks.strs) < pksStrsCap || cap(rg.pks.strData) < pksDataCap ||
		cap(rg.kv.u64) < kvCap || cap(rg.cols[0].blk.i64) < col0Cap ||
		cap(rg.cols[1].blk.strs) < col1StrsCap || cap(rg.cols[1].blk.strData) < col1DataCap {
		t.Fatalf("reset dropped slice capacity: buf=%d/%d rawBuf=%d/%d spans=%d/%d rowIDs=%d/%d pks=(%d/%d,%d/%d) kv=%d/%d col0=%d/%d col1=(%d/%d,%d/%d)",
			cap(rg.buf), bufCap, cap(rg.rawBuf), rawBufCap, cap(rg.spans), spansCap,
			cap(rg.rowIDs.rowIDs), rowIDsCap, cap(rg.pks.strs), pksStrsCap, cap(rg.pks.strData), pksDataCap,
			cap(rg.kv.u64), kvCap, cap(rg.cols[0].blk.i64), col0Cap,
			cap(rg.cols[1].blk.strs), col1StrsCap, cap(rg.cols[1].blk.strData), col1DataCap)
	}

	allocs := testing.AllocsPerRun(10, func() {
		rg.reset()
	})
	if allocs != 0 {
		t.Fatalf("reset allocated %v times per run, want 0", allocs)
	}
	if cap(rg.buf) < bufCap || cap(rg.rawBuf) < rawBufCap {
		t.Fatalf("repeated reset dropped scratch capacity: buf=%d/%d rawBuf=%d/%d", cap(rg.buf), bufCap, cap(rg.rawBuf), rawBufCap)
	}

	// Refilling after reset reuses retained backing arrays for spans and all
	// column blocks (addRow still clones r.EncTenant on a new tenant).
	if err := rg.addRow(row, true); err != nil {
		t.Fatalf("addRow after reset: %v", err)
	}
	if err := rg.addRow(oversized, false); err != nil {
		t.Fatalf("addRow oversized after reset: %v", err)
	}
	if &rg.spans[0] != spansPtr || &rg.rowIDs.rowIDs[0] != rowIDsPtr ||
		&rg.pks.strs[0] != pksStrsPtr || &rg.pks.strData[0] != pksDataPtr ||
		&rg.kv.u64[0] != kvPtr || &rg.cols[0].blk.i64[0] != col0Ptr ||
		&rg.cols[1].blk.strs[0] != col1StrsPtr || &rg.cols[1].blk.strData[0] != col1DataPtr {
		t.Fatalf("refill after reset replaced backing arrays")
	}
	if cap(rg.spans) != spansCap || cap(rg.rowIDs.rowIDs) != rowIDsCap ||
		cap(rg.pks.strs) != pksStrsCap || cap(rg.pks.strData) != pksDataCap ||
		cap(rg.kv.u64) != kvCap || cap(rg.cols[0].blk.i64) != col0Cap ||
		cap(rg.cols[1].blk.strs) != col1StrsCap || cap(rg.cols[1].blk.strData) != col1DataCap {
		t.Fatalf("refill after reset changed block capacities: spans=%d/%d rowIDs=%d/%d pks=(%d/%d,%d/%d) kv=%d/%d col0=%d/%d col1=(%d/%d,%d/%d)",
			cap(rg.spans), spansCap, cap(rg.rowIDs.rowIDs), rowIDsCap,
			cap(rg.pks.strs), pksStrsCap, cap(rg.pks.strData), pksDataCap,
			cap(rg.kv.u64), kvCap, cap(rg.cols[0].blk.i64), col0Cap,
			cap(rg.cols[1].blk.strs), col1StrsCap, cap(rg.cols[1].blk.strData), col1DataCap)
	}

	// Re-encoding reuses the retained buf and rawBuf scratch backing arrays.
	if _, _, err := rg.encode(&cs, 0); err != nil {
		t.Fatalf("encode after refill: %v", err)
	}
	if &rg.buf[0] != bufPtr || &rg.rawBuf[0] != rawBufPtr || cap(rg.buf) != bufCap || cap(rg.rawBuf) != rawBufCap {
		t.Fatalf("encode after refill replaced or resized scratch buffers: buf=%d/%d rawBuf=%d/%d",
			cap(rg.buf), bufCap, cap(rg.rawBuf), rawBufCap)
	}

	// Flushing a second Row Group through writer.flush reuses rg.buf, rg.rawBuf,
	// and the block backing arrays without reallocating them.
	store, err := Open(vfs.NewMem(), "col", nil, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	w, err := newWriter(store, ids.ObjectID(1), cols)
	if err != nil {
		t.Fatalf("newWriter: %v", err)
	}
	t.Cleanup(func() {
		if err := w.abort(); err != nil {
			t.Errorf("abort: %v", err)
		}
	})
	if err := w.add(row); err != nil {
		t.Fatalf("w.add row 1: %v", err)
	}
	if err := w.flush(); err != nil {
		t.Fatalf("w.flush 1: %v", err)
	}
	wBufCap, wRawBufCap := cap(w.rg.buf), cap(w.rg.rawBuf)
	wBufPtr, wRawBufPtr := &w.rg.buf[:1][0], &w.rg.rawBuf[:1][0]
	wRowIDsPtr := &w.rg.rowIDs.rowIDs[:1][0]
	row2 := &colpart.Row{
		EncTenant: []byte("tenant-a"),
		RowID:     ids.RowID(3),
		PK:        []byte("pk-3"),
		KVBytes:   32,
		Values: []colpart.Value{
			{Int64: 99},
			{String: []byte("world")},
		},
	}
	if err := w.add(row2); err != nil {
		t.Fatalf("w.add row 2: %v", err)
	}
	if err := w.flush(); err != nil {
		t.Fatalf("w.flush 2: %v", err)
	}
	if &w.rg.buf[:1][0] != wBufPtr || &w.rg.rawBuf[:1][0] != wRawBufPtr || &w.rg.rowIDs.rowIDs[:1][0] != wRowIDsPtr ||
		cap(w.rg.buf) != wBufCap || cap(w.rg.rawBuf) != wRawBufCap {
		t.Fatalf("second flush replaced or resized writer scratch buffers: buf=%d/%d rawBuf=%d/%d",
			cap(w.rg.buf), wBufCap, cap(w.rg.rawBuf), wRawBufCap)
	}
}

func TestWriterPreservesOrderAcrossRowGroupsAndEmptyTenants(t *testing.T) {
	store, err := Open(vfs.NewMem(), "col", nil, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})

	cols := []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}
	w, err := newWriter(store, ids.ObjectID(1), cols)
	if err != nil {
		t.Fatalf("newWriter: %v", err)
	}
	t.Cleanup(func() {
		if err := w.abort(); err != nil {
			t.Errorf("abort: %v", err)
		}
	})

	for i := range colpart.RowGroupRows {
		r := &colpart.Row{
			RowID:  ids.RowID(i + 1),
			PK:     []byte{byte(i)},
			Values: []colpart.Value{{Int64: int64(i)}},
		}
		if err := w.add(r); err != nil {
			t.Fatalf("add row %d: %v", i+1, err)
		}
	}
	// A duplicate RowID right after a Row Group flush must still be rejected.
	dup := &colpart.Row{
		RowID:  ids.RowID(colpart.RowGroupRows),
		PK:     []byte{0xff},
		Values: []colpart.Value{{Int64: 999}},
	}
	if err := w.add(dup); !errors.Is(err, errWriterUse) {
		t.Fatalf("add duplicate across row group = %v, want %v", err, errWriterUse)
	}
}
