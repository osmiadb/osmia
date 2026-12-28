package txn

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func testCellMark(payload []byte, isString bool) rowvalue.Mark {
	m := rowvalue.Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    uint64(types.ValueSlotBytes + len(payload)),
		SHA256:        sha256.Sum256(payload),
	}
	if isString {
		copy(m.StringPrefix[:], payload[:rowvalue.MarkStringPrefixBytes])
		m.HasPrefix = true
	}
	return m
}

func testInlineRow(rid uint64, colID uint32, payload []byte) []byte {
	v := rowvalue.AppendRowIDPrefix(nil, rid)
	v = binary.AppendUvarint(v, uint64(colID))
	v = binary.AppendUvarint(v, uint64(len(payload))+1)
	return append(v, payload...)
}

func testMarkedRow(rid uint64, colID uint32, m rowvalue.Mark) []byte {
	return rowvalue.EncodeMarkField(rowvalue.AppendRowIDPrefix(nil, rid), colID, m)
}

func testRowAndCellKeys(t *testing.T, tableID catalog.ObjectID, pk byte, colID uint32) (rowKey, cellKey []byte) {
	t.Helper()
	rowKey = append(keys.TableRow.Tag(), byte(tableID), 0x80, 0, 0, 0, 0, 0, 0, pk)
	cellKey, err := rowvalue.CellKey(rowKey, colID)
	if err != nil {
		t.Fatal(err)
	}
	return rowKey, cellKey
}

func mutationSummary(muts []logentry.Mutation) (puts, dels []string) {
	for _, m := range muts {
		switch mm := m.(type) {
		case logentry.TablePut:
			puts = append(puts, string(mm.Key))
		case logentry.TableDelete:
			dels = append(dels, string(mm.Key))
		}
	}
	return puts, dels
}

func hasRangeFor(ranges []commitrequest.Range, key []byte) bool {
	for _, r := range ranges {
		if bytes.Equal(r.Lower, key) && bytes.Equal(r.Upper, append(bytes.Clone(key), 0)) {
			return true
		}
	}
	return false
}

func TestRequestPrunesRedundantRowCellMutations(t *testing.T) {
	const tableID = catalog.ObjectID(15)
	const colID = uint32(58)
	rk, ck := testRowAndCellKeys(t, tableID, 0x01, colID)
	rk2, ck2 := testRowAndCellKeys(t, tableID, 0x02, colID)
	def := tableOf(t, tableID, 2)

	payloadA := bytes.Repeat([]byte("a"), 700)
	payloadB := bytes.Repeat([]byte("b"), 700)
	markA := testCellMark(payloadA, false)
	markB := testCellMark(payloadB, false)
	inlineVal := testInlineRow(1, colID, []byte("small"))
	markedA := testMarkedRow(1, colID, markA)
	markedB := testMarkedRow(1, colID, markB)

	strPayload := bytes.Repeat([]byte("s"), 700)
	strMark := testCellMark(strPayload, true)
	strMarked := testMarkedRow(1, colID, strMark)

	badPrefixMark := strMark
	badPrefixMark.StringPrefix[0] ^= 0xff
	badPrefixRow := testMarkedRow(1, colID, badPrefixMark)

	t.Run("inline updated to mark then deleted omits cell delete", func(t *testing.T) {
		tx := New(newSnapshot(1, string(rk), string(inlineVal)), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		if err := tx.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Delete(ck); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		puts, dels := mutationSummary(req.Mutations)
		if len(puts) != 0 || len(dels) != 1 || dels[0] != string(rk) {
			t.Fatalf("mutations = (puts=%x, dels=%x), want only delete of %x", puts, dels, rk)
		}
		if hasRangeFor(req.Writes, ck) {
			t.Fatalf("req.Writes unexpectedly includes omitted cell key %x", ck)
		}
	})

	t.Run("inserted mark then deleted omits cell delete", func(t *testing.T) {
		tx := New(newSnapshot(1), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		if err := tx.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Delete(ck); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		puts, dels := mutationSummary(req.Mutations)
		if len(puts) != 0 || len(dels) != 1 || dels[0] != string(rk) {
			t.Fatalf("mutations = (puts=%x, dels=%x), want only delete of %x", puts, dels, rk)
		}
	})

	t.Run("inline to mark then shrunk inline omits cell delete", func(t *testing.T) {
		tx := New(newSnapshot(1, string(rk), string(inlineVal)), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		if err := tx.PutRow(rk, inlineVal, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Delete(ck); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		puts, dels := mutationSummary(req.Mutations)
		if len(puts) != 1 || puts[0] != string(rk) || len(dels) != 0 {
			t.Fatalf("mutations = (puts=%x, dels=%x), want only put of %x", puts, dels, rk)
		}
	})

	t.Run("inline to mark then moved omits old cell delete and keeps new cell put", func(t *testing.T) {
		tx := New(newSnapshot(1, string(rk), string(inlineVal)), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		if err := tx.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Delete(ck); err != nil {
			t.Fatal(err)
		}
		if err := tx.PutRow(rk2, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck2, payloadA); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		puts, dels := mutationSummary(req.Mutations)
		if len(puts) != 2 || puts[0] != string(rk2) || puts[1] != string(ck2) || len(dels) != 1 || dels[0] != string(rk) {
			t.Fatalf("mutations = (puts=%x, dels=%x), want puts=[%x %x] dels=[%x]", puts, dels, rk2, ck2, rk)
		}
	})

	t.Run("baseline mark updated then deleted keeps cell delete", func(t *testing.T) {
		tx := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.PutRow(rk, markedB, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadB); err != nil {
			t.Fatal(err)
		}
		if err := tx.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Delete(ck); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		puts, dels := mutationSummary(req.Mutations)
		if len(puts) != 0 || len(dels) != 2 || dels[0] != string(rk) || dels[1] != string(ck) {
			t.Fatalf("mutations = (puts=%x, dels=%x), want dels=[%x %x]", puts, dels, rk, ck)
		}
	})

	t.Run("baseline mark deleted then reinserted with identical mark omits cell put", func(t *testing.T) {
		tx := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Delete(ck); err != nil {
			t.Fatal(err)
		}
		if err := tx.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		puts, dels := mutationSummary(req.Mutations)
		if len(puts) != 1 || puts[0] != string(rk) || len(dels) != 0 {
			t.Fatalf("mutations = (puts=%x, dels=%x), want only put of %x", puts, dels, rk)
		}
	})

	t.Run("baseline mark updated to same length different digest keeps cell put", func(t *testing.T) {
		tx := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.PutRow(rk, markedB, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadB); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		puts, dels := mutationSummary(req.Mutations)
		if len(puts) != 2 || puts[0] != string(rk) || puts[1] != string(ck) || len(dels) != 0 {
			t.Fatalf("mutations = (puts=%x, dels=%x), want puts=[%x %x]", puts, dels, rk, ck)
		}
	})

	t.Run("range delete then insert keeps cell put and then delete omits cell delete", func(t *testing.T) {
		rowSpan := keyspace.Span{Start: keys.TableRow.Tag(), End: keys.TableRow.End()}
		cellSpan := keyspace.Span{Start: keys.RowCell.Tag(), End: keys.RowCell.End()}

		txPut := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = txPut.Close() })
		deleteRange(t, txPut, rowSpan.Start, rowSpan.End)
		deleteRange(t, txPut, cellSpan.Start, cellSpan.End)
		if err := txPut.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txPut.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		reqPut, failure, err := txPut.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(put): %v, %v", failure, err)
		}
		puts, dels := mutationSummary(reqPut.Mutations)
		if len(puts) != 2 || puts[0] != string(rk) || puts[1] != string(ck) || len(dels) != 0 {
			t.Fatalf("range+put mutations = (puts=%x, dels=%x), want puts=[%x %x]", puts, dels, rk, ck)
		}

		txDel := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = txDel.Close() })
		deleteRange(t, txDel, rowSpan.Start, rowSpan.End)
		deleteRange(t, txDel, cellSpan.Start, cellSpan.End)
		if err := txDel.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txDel.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		if err := txDel.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txDel.Delete(ck); err != nil {
			t.Fatal(err)
		}
		reqDel, failure, err := txDel.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(del): %v, %v", failure, err)
		}
		puts, dels = mutationSummary(reqDel.Mutations)
		if len(puts) != 0 || len(dels) != 1 || dels[0] != string(rk) {
			t.Fatalf("range+put+del mutations = (puts=%x, dels=%x), want only delete of %x", puts, dels, rk)
		}
	})

	t.Run("one-sided range deletes guard row_cell key only", func(t *testing.T) {
		rowSpan := keyspace.Span{Start: keys.TableRow.Tag(), End: keys.TableRow.End()}
		cellSpan := keyspace.Span{Start: keys.RowCell.Tag(), End: keys.RowCell.End()}

		// Range delete over row_cell only: a subsequent put must stay to restore
		// the cell, and a subsequent delete is already covered by the range.
		txCellPut := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = txCellPut.Close() })
		deleteRange(t, txCellPut, cellSpan.Start, cellSpan.End)
		if err := txCellPut.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txCellPut.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		reqCellPut, failure, err := txCellPut.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(cell range + put): %v, %v", failure, err)
		}
		puts, dels := mutationSummary(reqCellPut.Mutations)
		if len(puts) != 2 || puts[0] != string(rk) || puts[1] != string(ck) || len(dels) != 0 {
			t.Fatalf("cell range + put mutations = (puts=%x, dels=%x), want puts=[%x %x]", puts, dels, rk, ck)
		}

		txCellDel := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = txCellDel.Close() })
		deleteRange(t, txCellDel, cellSpan.Start, cellSpan.End)
		if err := txCellDel.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txCellDel.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		if err := txCellDel.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txCellDel.Delete(ck); err != nil {
			t.Fatal(err)
		}
		reqCellDel, failure, err := txCellDel.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(cell range + put + del): %v, %v", failure, err)
		}
		puts, dels = mutationSummary(reqCellDel.Mutations)
		if len(puts) != 0 || len(dels) != 1 || dels[0] != string(rk) {
			t.Fatalf("cell range + put + del mutations = (puts=%x, dels=%x), want only delete of %x", puts, dels, rk)
		}

		// Range delete over table_row only: the baseline row_cell is untouched by
		// the range delete, so deleting it must emit TableDelete and re-putting the
		// identical baseline payload is elided.
		txRowDel := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = txRowDel.Close() })
		deleteRange(t, txRowDel, rowSpan.Start, rowSpan.End)
		if err := txRowDel.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txRowDel.Delete(ck); err != nil {
			t.Fatal(err)
		}
		reqRowDel, failure, err := txRowDel.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(row range + del): %v, %v", failure, err)
		}
		puts, dels = mutationSummary(reqRowDel.Mutations)
		if len(puts) != 0 || len(dels) != 2 || dels[0] != string(rk) || dels[1] != string(ck) {
			t.Fatalf("row range + del mutations = (puts=%x, dels=%x), want dels=[%x %x]", puts, dels, rk, ck)
		}

		txRowPut := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = txRowPut.Close() })
		deleteRange(t, txRowPut, rowSpan.Start, rowSpan.End)
		if err := txRowPut.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txRowPut.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		reqRowPut, failure, err := txRowPut.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(row range + put): %v, %v", failure, err)
		}
		puts, dels = mutationSummary(reqRowPut.Mutations)
		if len(puts) != 1 || puts[0] != string(rk) || len(dels) != 0 {
			t.Fatalf("row range + put mutations = (puts=%x, dels=%x), want only put of %x", puts, dels, rk)
		}
	})

	t.Run("stray cell mutation without row write and mismatched mark are preserved", func(t *testing.T) {
		txStray := New(newSnapshot(1, string(rk), string(inlineVal)), &counter{}, request(t))
		t.Cleanup(func() { _ = txStray.Close() })
		if err := txStray.Delete(ck); err != nil {
			t.Fatal(err)
		}
		reqStray, failure, err := txStray.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(stray): %v, %v", failure, err)
		}
		_, dels := mutationSummary(reqStray.Mutations)
		if len(dels) != 1 || dels[0] != string(ck) {
			t.Fatalf("stray delete dels = %x, want [%x]", dels, ck)
		}

		txMismatch := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = txMismatch.Close() })
		if err := txMismatch.PutRow(rk, markedB, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txMismatch.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		reqMismatch, failure, err := txMismatch.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(mismatch): %v, %v", failure, err)
		}
		puts, _ := mutationSummary(reqMismatch.Mutations)
		if len(puts) != 2 || puts[1] != string(ck) {
			t.Fatalf("mismatched mark puts = %x, want [%x %x]", puts, rk, ck)
		}
	})

	t.Run("string prefix mismatch prevents elision and exact match elides", func(t *testing.T) {
		txBad := New(newSnapshot(1, string(rk), string(badPrefixRow), string(ck), string(strPayload)), &counter{}, request(t))
		t.Cleanup(func() { _ = txBad.Close() })
		if err := txBad.PutRow(rk, strMarked, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txBad.Put(ck, strPayload); err != nil {
			t.Fatal(err)
		}
		reqBad, failure, err := txBad.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(bad prefix): %v, %v", failure, err)
		}
		puts, _ := mutationSummary(reqBad.Mutations)
		if len(puts) != 2 || puts[1] != string(ck) {
			t.Fatalf("bad prefix puts = %x, want [%x %x]", puts, rk, ck)
		}

		txGood := New(newSnapshot(1, string(rk), string(strMarked), string(ck), string(strPayload)), &counter{}, request(t))
		t.Cleanup(func() { _ = txGood.Close() })
		if err := txGood.PutRow(rk, strMarked, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := txGood.Put(ck, strPayload); err != nil {
			t.Fatal(err)
		}
		reqGood, failure, err := txGood.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request(good prefix): %v, %v", failure, err)
		}
		puts, _ = mutationSummary(reqGood.Mutations)
		if len(puts) != 1 || puts[0] != string(rk) {
			t.Fatalf("good prefix puts = %x, want [%x]", puts, rk)
		}
	})

	t.Run("savepoint rollback keeps prior cell mutation intact", func(t *testing.T) {
		tx := New(newSnapshot(1, string(rk), string(markedA), string(ck), string(payloadA)), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.PutRow(rk, markedB, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadB); err != nil {
			t.Fatal(err)
		}
		sp, err := tx.Savepoint()
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.PutRow(rk, markedA, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(ck, payloadA); err != nil {
			t.Fatal(err)
		}
		sp.Rollback()
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request: %v, %v", failure, err)
		}
		puts, dels := mutationSummary(req.Mutations)
		if len(puts) != 2 || puts[0] != string(rk) || puts[1] != string(ck) || len(dels) != 0 {
			t.Fatalf("after rollback mutations = (puts=%x, dels=%x), want puts=[%x %x]", puts, dels, rk, ck)
		}
	})

	t.Run("corrupt baseline row fails Request", func(t *testing.T) {
		tx := New(newSnapshot(1, string(rk), "\x00\x00"), &counter{}, request(t))
		t.Cleanup(func() { _ = tx.Close() })
		if err := tx.DeleteRow(rk, shapeRows{def: def}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Delete(ck); err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx.Request(); err == nil || !strings.Contains(err.Error(), "row ID prefix") {
			t.Fatalf("Request err = %v, want row ID prefix error", err)
		}
	})
}

func TestBuildAgainPrunesRedundantRowCellMutations(t *testing.T) {
	const tableID = catalog.ObjectID(15)
	const otherID = catalog.ObjectID(20)
	const colID = uint32(58)
	rk, ck := testRowAndCellKeys(t, tableID, 0x01, colID)
	payloadA := bytes.Repeat([]byte("a"), 700)
	markA := testCellMark(payloadA, false)
	inlineVal := testInlineRow(1, colID, []byte("small"))
	markedA := testMarkedRow(1, colID, markA)

	kvSnap := append(definition(t, tableID, 2), definition(t, otherID, 2)...)
	kvSnap = append(kvSnap, string(rk), string(inlineVal))
	tx := New(newSnapshot(3, kvSnap...), &counter{}, request(t))
	if err := tx.PutRow(rk, markedA, shapeRows{def: tableOf(t, tableID, 2)}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(ck, payloadA); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteRow(rk, shapeRows{def: tableOf(t, tableID, 2)}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete(ck); err != nil {
		t.Fatal(err)
	}
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request: %v, %v", failure, err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}

	kvNew := append(definition(t, tableID, 2), definition(t, otherID, 3)...)
	kvNew = append(kvNew, string(rk), string(markedA), string(ck), string(payloadA))
	// With baseline having inlineVal, BuildAgain omits the phantom cell delete.
	kvInlineNew := append(definition(t, tableID, 2), definition(t, otherID, 3)...)
	kvInlineNew = append(kvInlineNew, string(rk), string(inlineVal))
	rebuiltReq, err := tx.BuildAgain(req, newSnapshot(9, kvInlineNew...), catalog.NewVersions().Take(6), shapes{})
	if err != nil {
		t.Fatalf("BuildAgain(inline): %v", err)
	}
	puts, dels := mutationSummary(rebuiltReq.Mutations)
	if len(puts) != 0 || len(dels) != 1 || dels[0] != string(rk) {
		t.Fatalf("BuildAgain(inline) mutations = (puts=%x, dels=%x), want only delete of %x", puts, dels, rk)
	}
	// If baseline state passed to BuildAgain has markA, the cell delete is kept.
	rebuiltWithMark, err := tx.BuildAgain(req, newSnapshot(9, kvNew...), catalog.NewVersions().Take(6), shapes{})
	if err != nil {
		t.Fatalf("BuildAgain(marked): %v", err)
	}
	puts, dels = mutationSummary(rebuiltWithMark.Mutations)
	if len(puts) != 0 || len(dels) != 2 || dels[0] != string(rk) || dels[1] != string(ck) {
		t.Fatalf("BuildAgain(marked) mutations = (puts=%x, dels=%x), want dels=[%x %x]", puts, dels, rk, ck)
	}
}
