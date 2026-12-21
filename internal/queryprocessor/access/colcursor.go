package access

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// colCursor reads the rows of the files of a tenant in the order of their
// Row IDs, a batch at a time, for the candidates of a bitmap. It reads a
// Row Group only when a candidate is in the range of its Row IDs.
type colCursor struct {
	c      *colScan
	ct     *colTenant
	groups []colGroup
	open   bool
	// gi is the index in groups of the Row Group of the batch, sp the rows
	// of the tenant in it, and next the row of the next batch.
	gi     int
	sp     colpart.TenantSpan
	reader colpart.RowGroupReader
	next   int
	loaded bool
}

// emit passes the row of the candidate r, which the files hold, to fn, with
// the record of its reads. It reads the row with fetch when the transaction
// wrote its key, or when the files do not have it.
func (cur *colCursor) emit(r ids.RowID, fetch func(rowID ids.RowID) (bool, error), fn func(row Row, size int) (bool, error)) (bool, error) {
	c, ct := cur.c, cur.ct
	i, ok, err := cur.seek(r)
	if err != nil {
		return false, err
	}
	b := &c.batch
	if !ok || ct.dirty[string(b.PKs.At(i))] {
		return fetch(r)
	}
	key := append(slices.Clip(ct.prefix), b.PKs.At(i)...)
	if err := c.recordRow(ct.kt, r, key); err != nil {
		return false, err
	}
	c.cb.bind(ct, b)
	row, size, err := c.cb.Row(i)
	if err != nil {
		return false, err
	}
	if err := c.acct.Pass(size); err != nil {
		return false, err
	}
	return fn(row, size)
}

// seek moves the cursor to the batch that holds the Row ID r, and returns
// the row of r in it. ok is false when no file has r.
func (cur *colCursor) seek(r ids.RowID) (i int, ok bool, err error) {
	c, ct := cur.c, cur.ct
	if !cur.open {
		if cur.groups, err = c.groups(ct); err != nil {
			return 0, false, err
		}
		cur.open, cur.gi = true, -1
	}
	b := &c.batch
	for {
		if cur.loaded && b.Len > 0 && b.RowIDs[b.Len-1] >= r {
			i, ok := slices.BinarySearch(b.RowIDs[:b.Len], r)
			return i, ok, nil
		}
		if cur.reader != nil && cur.next < int(cur.sp.StartRow+cur.sp.RowCount) && cur.sp.MaxRowID >= r {
			n := min(colpart.MaxBatchRows, int(cur.sp.StartRow+cur.sp.RowCount)-cur.next)
			if err := cur.reader.Read(b, cur.next, n, c.cols, colpart.SysAll); err != nil {
				return 0, false, err
			}
			cur.next += n
			cur.loaded = true
			continue
		}
		cur.reader, cur.loaded = nil, false
		if !cur.advance(r) {
			return 0, false, nil
		}
		if err := c.acct.Pass(0); err != nil {
			return 0, false, err
		}
		g := cur.groups[cur.gi]
		if cur.reader, err = g.p.RowGroup(g.rg); err != nil {
			return 0, false, err
		}
		cur.next = int(cur.sp.StartRow)
	}
}

// advance moves the cursor to the next Row Group with rows of the tenant
// whose Row IDs reach r, and reports whether it found one. It skips the
// Row Groups whose rows are all before r, without a read.
func (cur *colCursor) advance(r ids.RowID) bool {
	for cur.gi+1 < len(cur.groups) {
		g := cur.groups[cur.gi+1]
		if g.sp.MaxRowID < r {
			cur.gi++
			continue
		}
		if g.sp.MinRowID > r {
			// The Row Groups after this one hold later Row IDs: r is in no
			// file. Stay before the Row Group for the next candidate.
			return false
		}
		cur.gi++
		cur.sp = g.sp
		return true
	}
	return false
}
