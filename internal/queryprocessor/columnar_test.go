package queryprocessor

import (
	"errors"
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// chunkSnapshot is a snapshot of the rows of an Append-Only table in a test.
// It counts the rows that its scans gave, and fails a scan that runs while
// its reader holds no lock.
type chunkSnapshot struct {
	rows   int
	gave   int
	locked *bool
	t      *testing.T
}

func (s *chunkSnapshot) ScanColumnar(_ uint64, _ string, _ bool, _, _ int64, _ map[uint32][][]byte, fn func(string, int64, uint64, []byte) error) error {
	for i := range s.rows {
		if !*s.locked {
			s.t.Errorf("the scan gave the row %d while the reader held no lock", i)
		}
		s.gave++
		if err := fn("", int64(i), uint64(i+1), []byte{byte(i)}); err != nil {
			return err
		}
	}
	return nil
}

// chunkTable returns an Append-Only table with no tenant column.
func chunkTable(t *testing.T) *catalog.Table {
	t.Helper()
	def := catalog.NewTable(7)
	def.AppendOnly = true
	at, err := def.AddColumn("at", types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	def.TimeIndexColumn = at
	return def
}

var errViewClosed = errors.New("the view of the test closed")

// A query reads the rows of an Append-Only table in chunks: it reads the
// rows of a chunk under the lock of its view, and passes them on after it
// left the view, so that a row that the query passes on can read the view
// again. A scan of more rows than a chunk gives each row once, in order.
func TestAQueryReadsTheRowsOfAnAppendOnlyTableInChunks(t *testing.T) {
	locked := false
	snap := &chunkSnapshot{rows: 2*queryChunkKeys + 5, locked: &locked, t: t}
	reads := 0
	read := func(f func(txn.ColumnarSnapshot) error) error {
		reads++
		locked = true
		defer func() { locked = false }()
		return f(snap)
	}
	var got []int64
	err := scanColumnarChunks(read, chunkTable(t), txn.ColumnarScan{TimeMin: math.MinInt64, TimeMax: math.MaxInt64}, func(r txn.ColumnarRow) error {
		if locked {
			t.Fatal("the query passed a row on under the lock of its view")
		}
		got = append(got, r.Time)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != snap.rows {
		t.Fatalf("the query passed %d rows on, want %d", len(got), snap.rows)
	}
	for i, v := range got {
		if v != int64(i) {
			t.Fatalf("the row %d has the time %d, want %d", i, v, i)
		}
	}
	if reads != 3 {
		t.Errorf("the query read %d chunks, want 3", reads)
	}
}

// A query whose view closed between two chunks stops with the error of the
// closed view, and its scan gives no row after the chunk before the close.
// An error of the receiver of the rows stops the scan too.
func TestAQueryStopsTheScanOfAnAppendOnlyTableWhenItsViewCloses(t *testing.T) {
	locked := false
	snap := &chunkSnapshot{rows: 3 * queryChunkKeys, locked: &locked, t: t}
	open := true
	read := func(f func(txn.ColumnarSnapshot) error) error {
		if !open {
			return errViewClosed
		}
		locked = true
		defer func() { locked = false }()
		return f(snap)
	}
	n := 0
	err := scanColumnarChunks(read, chunkTable(t), txn.ColumnarScan{TimeMin: math.MinInt64, TimeMax: math.MaxInt64}, func(txn.ColumnarRow) error {
		n++
		open = false
		return nil
	})
	if !errors.Is(err, errViewClosed) {
		t.Errorf("the scan after the close = %v, want the error of the closed view", err)
	}
	if n != queryChunkKeys || snap.gave != queryChunkKeys {
		t.Errorf("the query passed %d rows on, and its scan gave %d, want the %d of the first chunk", n, snap.gave, queryChunkKeys)
	}

	snap.gave, open = 0, true
	errStop := errors.New("the receiver stops")
	err = scanColumnarChunks(read, chunkTable(t), txn.ColumnarScan{TimeMin: math.MinInt64, TimeMax: math.MaxInt64}, func(txn.ColumnarRow) error { return errStop })
	if !errors.Is(err, errStop) || snap.gave != queryChunkKeys {
		t.Errorf("the scan whose receiver failed = %v after %d rows, want the error of the receiver after the first chunk", err, snap.gave)
	}
}
