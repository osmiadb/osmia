package colscan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
)

// colCursor reads the rows of the files of a tenant in the order of their
// Row IDs, a batch at a time, for the candidates of a bitmap. It reads a
// Row Group only when a candidate is in the range of its Row IDs.
type colCursor struct {
	c      *Scan
	ct     *Tenant
	groups []Group
	open   bool
	gi     int
	sp     colpart.TenantSpan
	reader colpart.RowGroupReader
	next   int
	loaded bool
}

func (cur *colCursor) emit(r ids.RowID, fetch func(rowID ids.RowID) (bool, error), fn func(row codec.Row, size int) (bool, error)) (bool, error) {
	c, ct := cur.c, cur.ct
	i, ok, err := cur.seek(r)
	if err != nil {
		return false, err
	}
	b := &c.batch
	if !ok || ct.dirty[string(b.PKs.At(i))] {
		return fetch(r)
	}
	pk := b.PKs.At(i)
	key := append(slices.Clip(ct.prefix), pk...)
	mapBytes, err := c.recordRow(ct.kt, r, key, len(pk))
	if err != nil {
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
	c.acct.AddScanBytes(uint64(mapBytes + size))
	return fn(row, size)
}

func (cur *colCursor) seek(r ids.RowID) (i int, ok bool, err error) {
	c, ct := cur.c, cur.ct
	if !cur.open {
		if cur.groups, err = c.Groups(ct); err != nil {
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
			if err := c.acct.PassRows(n, 0); err != nil {
				return 0, false, err
			}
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
		if cur.reader, err = g.Part.RowGroup(g.RowGroup); err != nil {
			return 0, false, err
		}
		cur.next = int(cur.sp.StartRow)
	}
}

func (cur *colCursor) advance(r ids.RowID) bool {
	for cur.gi+1 < len(cur.groups) {
		g := cur.groups[cur.gi+1]
		if g.Span.MaxRowID < r {
			cur.gi++
			continue
		}
		if g.Span.MinRowID > r {
			return false
		}
		cur.gi++
		cur.sp = g.Span
		return true
	}
	return false
}
