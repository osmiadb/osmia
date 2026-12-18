package columnar

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// Reads of the Row Groups of one file run at one time and give the values
// of a read alone: a read keeps its decoder of zstd and of ALP, and the
// chunks that it decodes, in the call, not in the file or in the reader of
// the Row Group. The cache holds no chunk, so each read decodes each chunk
// again. Under -race, a state that two reads share fails the test.
func TestConcurrentReadsOfOneFileDecodeApart(t *testing.T) {
	var h halts
	opts := h.options()
	opts.Cache = NewChunkCache(1)
	s := openStore(t, vfs.NewMem(), nil, opts)
	rows := genRows(rand.New(rand.NewPCG(9, 21)), genOptions{tenants: 3, perTenant: 3 * colpart.MaxBatchRows, distinct: 40, longEvery: 50})
	seal(t, s, 10, allColumns, rows)
	snap := s.Snapshot()
	defer snap.Close()
	part := snap.TableProjection(10).Parts()[0]
	var cols []ids.ColumnID
	for _, c := range allColumns {
		cols = append(cols, ids.ColumnID(c.ID))
	}
	type at struct{ rg, start, n int }
	var reads []at
	for rg := range part.RowGroups() {
		r, err := part.RowGroup(rg)
		if err != nil {
			t.Fatal(err)
		}
		for start := 0; start < r.Rows(); start += colpart.MaxBatchRows {
			reads = append(reads, at{rg, start, min(colpart.MaxBatchRows, r.Rows()-start)})
		}
	}
	read := func(a at) (*colpart.ColBatch, error) {
		r, err := part.RowGroup(a.rg)
		if err != nil {
			return nil, err
		}
		var b colpart.ColBatch
		return &b, r.Read(&b, a.start, a.n, cols, colpart.SysAll)
	}
	want := make([]*colpart.ColBatch, len(reads))
	for i, a := range reads {
		b, err := read(a)
		if err != nil {
			t.Fatal(err)
		}
		want[i] = b
	}
	const rounds = 8
	err := testworkers.EachOn(8, rounds*len(reads), func(i int) error {
		a := reads[i%len(reads)]
		b, err := read(a)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(b, want[i%len(reads)]) {
			return fmt.Errorf("a read of %d rows from the row %d of the Row Group %d at one time with other reads gives other values than a read alone", a.n, a.start, a.rg)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(h.corrupt)+len(h.fatal) > 0 {
		t.Errorf("the reads report %v and %v", h.corrupt, h.fatal)
	}
}
