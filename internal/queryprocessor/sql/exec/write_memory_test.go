package exec

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// heapAtWrite measures the live heap at the first write of a statement, when
// the statement holds each row that it changes.
type heapAtWrite struct {
	*pageTestTxn
	heap opt.Val[uint64]
}

func (h *heapAtWrite) measure() {
	if !h.heap.IsSome() {
		h.heap = opt.Some(liveHeap())
	}
}

// A row goes through PutRow and DeleteRow.
func (h *heapAtWrite) PutRow(key, value []byte, rows txn.Rows) error {
	h.measure()
	return h.pageTestTxn.PutRow(key, value, rows)
}

func (h *heapAtWrite) DeleteRow(key []byte, rows txn.Rows) error {
	h.measure()
	return h.pageTestTxn.DeleteRow(key, rows)
}

func liveHeap() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// A DELETE and an UPDATE hold the values of their rows, and not the bytes of
// the entries that they read, which would be one more copy of each value.
func TestAWriteDropsTheRawBytesOfTheRowsThatItHolds(t *testing.T) {
	const rows, size = 16, 1 << 19
	for _, c := range []struct {
		sql string
		// copies is the number of copies of the STRING values that the
		// statement holds when it writes: the values of each row, and for
		// an UPDATE the encoded row after.
		copies int
	}{
		{"DELETE FROM w WHERE id > 0 RETURNING s", 1},
		{"UPDATE w SET n = 1 WHERE id > 0 RETURNING s", 2},
	} {
		tbl := catalog.NewTable(463)
		for _, col := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "n", Type: types.Of(types.Int64)}, {Name: "s", Type: types.Of(types.String)}} {
			if _, err := tbl.AddColumn(col.Name, col.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		cat := newMultiCatalog(namedTable{"w", tbl})
		tx := &heapAtWrite{pageTestTxn: newPageTestTxn(cat)}
		for i := range rows {
			execSQL(t, tx.pageTestTxn, cat, fmt.Sprintf("INSERT INTO w (id, n, s) VALUES (%d, 0, '%s')", i+1, strings.Repeat("v", size)))
		}
		before := liveHeap()
		execSQL(t, tx, cat, c.sql)
		at, ok := tx.heap.Get()
		if !ok {
			t.Fatalf("%s wrote nothing", c.sql)
		}
		if held, limit := int64(at)-int64(before), int64(rows*size)*int64(2*c.copies+1)/2; held > limit {
			t.Errorf("%s holds %d bytes when it writes, over %d", c.sql, held, limit)
		}
	}
}
