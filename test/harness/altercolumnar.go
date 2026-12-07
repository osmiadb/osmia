package harness

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
)

// columnSets holds the IDs of the columns of each table of the Columnar
// Store, as the committed entries give them: the columns of the last
// ColumnarAlterTable of the table, and the columns of each append to the
// table.
type columnSets map[uint64]map[uint32]bool

// appended adds the columns of the append a to the columns of its table.
func (s columnSets) appended(a logentry.ColumnarAppend) {
	set := s[a.TableID]
	if set == nil {
		set = map[uint32]bool{}
		s[a.TableID] = set
	}
	for _, c := range a.Columns {
		set[c.ColumnID] = true
	}
}

// alter returns rows, the rows of the table of a, after a: without the
// fields of the columns that a drops, and with a field of each column that
// a adds with a value of the rows from before it. A column that a adds is a
// column of a that the table did not have. Then the columns of the table
// are the columns of a.
func (s columnSets) alter(a logentry.ColumnarAlterTable, rows []columnar.Row) ([]columnar.Row, error) {
	before := s[a.TableID]
	gone := map[uint32]bool{}
	for _, id := range a.DroppedColumnIDs {
		gone[id] = true
	}
	var adds []rowField
	after := map[uint32]bool{}
	for _, c := range a.Columns {
		after[c.ColumnID] = true
		if c.HasOriginDefault && !before[c.ColumnID] {
			adds = append(adds, rowField{column: c.ColumnID, payload: c.OriginDefault})
		}
	}
	s[a.TableID] = after
	out := make([]columnar.Row, len(rows))
	for i, r := range rows {
		v, err := alterRowValue(r.Value, gone, adds)
		if err != nil {
			return nil, fmt.Errorf("the row %d of the table %d: %w", i, a.TableID, err)
		}
		r.Value = v
		out[i] = r
	}
	return out, nil
}

// rowField is a field of the canonical value of a row of the Columnar
// Store: the ID of its column, and its payload.
type rowField struct {
	column  uint32
	payload []byte
}

// rowFields returns the fields of v, the canonical value of a row of the
// Columnar Store, in their order.
func rowFields(v []byte) ([]rowField, error) {
	var out []rowField
	for len(v) > 0 {
		id, n := binary.Uvarint(v)
		if n <= 0 || id == 0 || id > 1<<32-1 {
			return nil, fmt.Errorf("a field of the value has no valid column ID")
		}
		v = v[n:]
		size, n := binary.Uvarint(v)
		if n <= 0 || size == 0 || size-1 > uint64(len(v)-n) {
			return nil, fmt.Errorf("the field of the column %d of the value has no valid size", id)
		}
		v = v[n:]
		out = append(out, rowField{column: uint32(id), payload: v[:size-1]})
		v = v[size-1:]
	}
	return out, nil
}

// alterRowValue returns v, the canonical value of a row of the Columnar
// Store, without the fields of the columns of gone, and with the fields of
// adds, which v does not have, each in the order of the column IDs.
func alterRowValue(v []byte, gone map[uint32]bool, adds []rowField) ([]byte, error) {
	fields, err := rowFields(v)
	if err != nil {
		return nil, err
	}
	var out []byte
	put := func(f rowField) {
		out = binary.AppendUvarint(out, uint64(f.column))
		out = binary.AppendUvarint(out, uint64(len(f.payload))+1)
		out = append(out, f.payload...)
	}
	j := 0
	for _, f := range fields {
		for j < len(adds) && adds[j].column < f.column {
			put(adds[j])
			j++
		}
		if j < len(adds) && adds[j].column == f.column {
			return nil, fmt.Errorf("the value has a field of the column %d, which the change adds", f.column)
		}
		if !gone[f.column] {
			put(f)
		}
	}
	for ; j < len(adds); j++ {
		put(adds[j])
	}
	return out, nil
}
