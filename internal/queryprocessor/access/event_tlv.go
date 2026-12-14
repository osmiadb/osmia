package access

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The typed columns of an event of a Stream or a Queue have the encoding of
// the value of a row of a table: a field for each column, the column ID, the
// header, and the payload, in the order of the column IDs. An event has no
// key, so the fields hold every column, also the column of TENANT KEY.
//
// The columns of a Stream or a Queue change without a rewrite of the events
// that it keeps, as the columns of a table do. A reader skips the field of a
// column ID that the definition no longer has, and the field of a Struct
// whose field ID the type no longer has, each by its size alone. A column
// that ALTER added after the event was written has no field, and reads the
// value that ADD COLUMN gave to the events before it. The payload of a value
// depends neither on Nullable nor on a nominal type, and the payload of a
// DECIMAL depends on its scale alone, so a column that changes from T to
// Nullable(T), between a nominal type and its base type, or to a DECIMAL
// with more integer digits reads the bytes as they are.

// EncodeEventColumns returns the bytes of the typed columns of an event:
// row has a value for each column of cols, the columns of the EventSchema of
// the event, in their order. It fails when a value does not fit its column.
// It checks no CHECK constraint and no limit of the size of an event.
func EncodeEventColumns(cols []catalog.Column, row []types.Value) ([]byte, error) {
	if len(row) != len(cols) {
		return nil, fmt.Errorf("encode the columns of an event: the event has %d values, and the definition has %d columns", len(row), len(cols))
	}
	var out []byte
	for _, pos := range byColumnID(cols) {
		c, v := cols[pos], row[pos]
		if v.IsNull() {
			if !allowsNull(c) {
				return nil, fmt.Errorf("encode the columns of an event: the column %q does not allow NULL, and the value is NULL", c.Name)
			}
		} else if err := c.Type.Check(v); err != nil {
			return nil, fmt.Errorf("encode the columns of an event: the value of the column %q does not fit the type %s: %w", c.Name, c.Type, err)
		}
		out = appendField(out, c, v)
	}
	return out, nil
}

// DecodeEventColumnsInto decodes the columns of cols at the positions
// project from data, the bytes that EncodeEventColumns made with the
// columns of the same EventSchema at an earlier or the same version. It puts
// the value of the column cols[project[i]] in out[i]; a nil project is each
// column of cols in its order. A field of a column ID that cols does not
// have is skipped, and a column without a field has the value that ADD
// COLUMN gave to it. It fails when data is not such bytes, or when a column
// of project has no field and ADD COLUMN did not add it.
func DecodeEventColumnsInto(cols []catalog.Column, project []int, data []byte, out []types.Value) error {
	if project == nil {
		project = make([]int, len(cols))
		for i := range project {
			project[i] = i
		}
	}
	if len(out) != len(project) {
		return fmt.Errorf("decode the columns of an event: the projection has %d columns, and the output has %d values", len(project), len(out))
	}
	// want marks the positions of cols that project has. A position that
	// project repeats is decoded once, and each of its outputs gets the value.
	want := make([]bool, len(cols))
	for _, pos := range project {
		if pos < 0 || pos >= len(cols) {
			return fmt.Errorf("decode the columns of an event: the projection has the position %d, and the definition has %d columns", pos, len(cols))
		}
		want[pos] = true
	}
	vals := make([]types.Value, len(cols))
	seen := make([]bool, len(cols))
	order := byColumnID(cols)
	// next is the first column of order whose ID is not before the ID of
	// the field: the IDs of the fields only grow.
	next := 0
	var last uint64
	for rest := data; len(rest) > 0; {
		f, after, err := cutField(data, rest, last)
		if err != nil {
			return fmt.Errorf("decode the columns of an event: %w", err)
		}
		last, rest = f.id, after
		for next < len(order) && uint64(cols[order[next]].ID) < f.id {
			next++
		}
		if next == len(order) || uint64(cols[order[next]].ID) != f.id {
			continue
		}
		pos := order[next]
		if !want[pos] {
			continue
		}
		v, err := decodeField(cols[pos], f.header == 0, f.payload)
		if err != nil {
			return fmt.Errorf("decode the columns of an event: the column %q: %w", cols[pos].Name, err)
		}
		vals[pos], seen[pos] = v, true
	}
	for i, pos := range project {
		if !seen[pos] {
			c := cols[pos]
			if !c.HasOriginDefault {
				return fmt.Errorf("decode the columns of an event: the event has no field of the column %q", c.Name)
			}
			v, err := originDefault(c)
			if err != nil {
				return fmt.Errorf("decode the columns of an event: the value of the events before the column %q: %w", c.Name, err)
			}
			vals[pos], seen[pos] = v, true
		}
		out[i] = vals[pos]
	}
	return nil
}

// byColumnID returns the positions of cols in the order of their column IDs.
func byColumnID(cols []catalog.Column) []int {
	pos := make([]int, len(cols))
	for i := range pos {
		pos[i] = i
	}
	slices.SortFunc(pos, func(a, b int) int { return cmp.Compare(cols[a].ID, cols[b].ID) })
	return pos
}
