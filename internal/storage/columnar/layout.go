package columnar

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// layout is the columns of an Append-Only table as the Columnar Store reads
// and writes its rows, after the last change of its columns: the value of
// the key of the kind columnar_table of the table. A table whose columns
// never changed has no layout, and its parts and appends give its columns.
// A layout does not change after it is made: a change of the columns makes
// another one.
type layout struct {
	// cols are the columns, in increasing order of their IDs.
	cols []layoutColumn
}

// layoutColumn is a column of a layout.
type layoutColumn struct {
	Column
	// hasOrigin says that the rows from before the column, which ALTER
	// TABLE ... ADD COLUMN added, hold a value of it that is not NULL, and
	// origin is the canonical payload of that value.
	hasOrigin bool
	origin    []byte
}

// layoutOf returns the layout of the columns of a, which
// logentry.CheckColumnarAlterTable accepts.
func layoutOf(a logentry.ColumnarAlterTable) *layout {
	l := &layout{cols: make([]layoutColumn, len(a.Columns))}
	for i, c := range a.Columns {
		l.cols[i] = layoutColumn{Column: Column{ID: c.ColumnID, Kind: c.Kind, Scale: c.Scale, Indexed: c.Indexed}, hasOrigin: c.HasOriginDefault, origin: bytes.Clone(c.OriginDefault)}
	}
	return l
}

// columns returns the columns of l, as a part holds them.
func (l *layout) columns() []Column {
	out := make([]Column, len(l.cols))
	for i, c := range l.cols {
		out[i] = c.Column
	}
	return out
}

// find returns the column id of l.
func (l *layout) find(id uint32) (layoutColumn, bool) {
	i, ok := slices.BinarySearchFunc(l.cols, id, func(c layoutColumn, id uint32) int { return cmp.Compare(c.ID, id) })
	if !ok {
		return layoutColumn{}, false
	}
	return l.cols[i], true
}

// layoutVersion is the version of the encoding of a layout.
const layoutVersion = 1

// The flags of a column of the encoding of a layout.
const (
	layoutIndexed = 1
	layoutOrigin  = 2
)

// encode returns the value of the key of l: the version, the number of the
// columns, and for each column its ID in 4 bytes, little endian, its kind,
// its scale, its flags, and
// the length and the bytes of the payload of the value of the rows from
// before it when it has one.
func (l *layout) encode() []byte {
	b := binary.AppendUvarint([]byte{layoutVersion}, uint64(len(l.cols)))
	for _, c := range l.cols {
		b = binary.LittleEndian.AppendUint32(b, c.ID)
		var flags byte
		if c.Indexed {
			flags |= layoutIndexed
		}
		if c.hasOrigin {
			flags |= layoutOrigin
		}
		b = append(b, c.Kind, c.Scale, flags)
		if c.hasOrigin {
			b = appendBytes(b, c.origin)
		}
	}
	return b
}

// decodeLayout returns the table and the layout of a key of the kind
// columnar_table and its value. It fails when either is not valid: the
// columns are not in increasing order of their IDs, a kind is not one that
// this build knows, a payload is not the canonical payload of its kind, or
// the value is not in the one encoding of its fields.
func decodeLayout(key, value []byte) (uint64, *layout, error) {
	table, err := keyspace.DecodeColumnarTableKey(key)
	if err != nil {
		return 0, nil, err
	}
	bad := func(why string) error {
		return fmt.Errorf("the columns of the table %d in the columnar store are not valid: %s", table, why)
	}
	if len(value) == 0 || value[0] != layoutVersion {
		return 0, nil, bad("the version is not known")
	}
	n, k := binary.Uvarint(value[1:])
	if k <= 0 || k != uvarintLen(n) || n > columnsMax {
		return 0, nil, bad("the number of the columns is not valid")
	}
	r := &dirReader{b: value[1+k:]}
	if uint64(len(r.b)) < 7*n {
		return 0, nil, bad("the value ends before its columns")
	}
	l := &layout{cols: make([]layoutColumn, 0, n)}
	for i := range n {
		id := r.u32()
		kind := r.take(3)
		if r.err != nil {
			return 0, nil, bad(r.err.Error())
		}
		c := layoutColumn{Column: Column{ID: id, Kind: kind[0], Scale: kind[1], Indexed: kind[2]&layoutIndexed != 0}, hasOrigin: kind[2]&layoutOrigin != 0}
		switch {
		case id == 0 || (i > 0 && id <= l.cols[i-1].ID):
			return 0, nil, bad("the columns are not in increasing order of their IDs")
		case kind[2]&^(layoutIndexed|layoutOrigin) != 0:
			return 0, nil, bad("a column has flags that this build does not know")
		case !knownKind(c.Kind):
			return 0, nil, bad("a column has a kind that this build does not know")
		}
		if c.hasOrigin {
			c.origin = r.bytes(RowValueMax)
			if r.err == nil {
				if err := checkPayload(c.Kind, c.origin); err != nil {
					return 0, nil, bad(err.Error())
				}
			}
		}
		l.cols = append(l.cols, c)
	}
	if r.err != nil || len(r.b) != 0 {
		return 0, nil, bad("the value has bytes that are not a column")
	}
	if !bytes.Equal(l.encode(), value) {
		return 0, nil, bad("the value is not in the one encoding of its fields")
	}
	return table, l, nil
}

// reshape is how the rows of one part read with the columns of their table
// at a snapshot or in a step: without the values of the columns that a drop
// after the part dropped, and with the value of the rows from before each
// column of the layout that the part lacks. Every part written after the
// ADD COLUMN of a column holds the column, so a part that lacks it holds
// only rows from before it.
type reshape struct {
	// cols are the columns of the rows after the reshape, in increasing
	// order of their IDs: the columns of the part that no drop removed,
	// with the indexes of the layout, and the columns that the reshape
	// adds.
	cols []Column
	// at holds, for each of cols, the index of the column in the header of
	// the part, or -1 for a column that the reshape adds: a column whose
	// rows from before it hold a value, whose payload is in origins and can
	// be empty.
	at      []int
	origins [][]byte
	// dropped holds, by the index of the header, the columns that the
	// reshape drops.
	dropped []bool
}

// newReshape returns the reshape of the rows of a part with the header h
// and the horizon horizon, with the layout l, which can be nil, and the
// tombstones tombs.
func newReshape(h *header, horizon uint64, l *layout, tombs *tombSet) *reshape {
	gone := tombs.droppedAfter(horizon)
	rs := &reshape{dropped: make([]bool, len(h.cols))}
	j := 0
	addFrom := func(c layoutColumn) {
		rs.cols = append(rs.cols, c.Column)
		rs.at = append(rs.at, -1)
		rs.origins = append(rs.origins, c.origin)
	}
	var adds []layoutColumn
	if l != nil {
		for _, c := range l.cols {
			if !c.hasOrigin {
				continue
			}
			if _, found := columnIndex(h.cols, c.ID); !found {
				adds = append(adds, c)
			}
		}
	}
	for i, c := range h.cols {
		if gone[c.ID] {
			rs.dropped[i] = true
			continue
		}
		for j < len(adds) && adds[j].ID < c.ID {
			addFrom(adds[j])
			j++
		}
		if l != nil {
			if lc, ok := l.find(c.ID); ok {
				c.Indexed = lc.Indexed
			}
		}
		rs.cols = append(rs.cols, c)
		rs.at = append(rs.at, i)
		rs.origins = append(rs.origins, nil)
	}
	for ; j < len(adds); j++ {
		addFrom(adds[j])
	}
	return rs
}

// identityReshape returns the reshape that keeps the rows of a part with the
// header h as the part holds them.
func identityReshape(h *header) *reshape {
	rs := &reshape{cols: h.cols, at: make([]int, len(h.cols)), origins: make([][]byte, len(h.cols)), dropped: make([]bool, len(h.cols))}
	for i := range rs.at {
		rs.at[i] = i
	}
	return rs
}

// columnIndex returns the index of the column id in cols, which are in
// increasing order of their IDs.
func columnIndex(cols []Column, id uint32) (int, bool) {
	return slices.BinarySearchFunc(cols, id, func(c Column, id uint32) int { return cmp.Compare(c.ID, id) })
}

// knownKind reports whether k is a kind of a type that this build knows.
func knownKind(k uint8) bool {
	_, ok := internalv1.TypeKind_name[int32(k)]
	return ok && internalv1.TypeKind(k) != internalv1.TypeKind_TYPE_KIND_UNSPECIFIED
}
