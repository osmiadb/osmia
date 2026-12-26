package codec

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// NeedLevel specifies how much of a column Stored.Row materializes.
type NeedLevel uint8

const (
	// NeedNone leaves the column as a hole carrying its memory size in test
	// builds with holes enabled.
	NeedNone NeedLevel = iota
	// NeedCompare decodes inline values so equality and no-op change
	// detection can compare a column against a newly assigned value without
	// fetching external cell storage.
	NeedCompare
	// NeedValue decodes the full value of the column.
	NeedValue
)

type needMode uint8

const (
	needInvalid needMode = iota
	needEvery
	needNoneMode
	needColumns
)

// Need specifies, for each column position of a table, whether Stored.Row
// leaves it as a hole, materializes it for comparison (NeedCompare), or
// decodes its full value (NeedValue).
//
// The zero Need is invalid and causes Stored.Row to panic: callers must build
// Need with Every, None, NeedOfPositions, or NewNeed.
type Need struct {
	mode   needMode
	levels []NeedLevel
}

// Every returns a Need requesting NeedValue for every column of the table.
func Every() Need { return Need{mode: needEvery} }

// None returns a Need requesting no non-key columns (key and tenant columns
// are always decoded from the row key).
func None() Need { return Need{mode: needNoneMode} }

// NeedOfPositions returns Every when positions is nil, None when positions is
// empty, or a Need requesting NeedValue for each position in positions.
func NeedOfPositions(width int, positions []int) Need {
	if positions == nil {
		return Every()
	}
	if len(positions) == 0 {
		return None()
	}
	return NewNeed(width).Values(positions).Build()
}

// NeedBuilder constructs an immutable Need for a table with a fixed column count.
type NeedBuilder struct {
	levels []NeedLevel
}

// NewNeed returns a NeedBuilder for a table with width columns, starting with
// no non-key columns requested.
func NewNeed(width int) *NeedBuilder {
	return &NeedBuilder{levels: make([]NeedLevel, width)}
}

// Value marks column pos as requiring NeedValue.
func (b *NeedBuilder) Value(pos int) *NeedBuilder {
	b.levels[pos] = NeedValue
	return b
}

// Compare marks column pos as requiring at least NeedCompare (never downgrades
// an existing NeedValue).
func (b *NeedBuilder) Compare(pos int) *NeedBuilder {
	if b.levels[pos] < NeedCompare {
		b.levels[pos] = NeedCompare
	}
	return b
}

// Values marks every position in positions as requiring NeedValue.
func (b *NeedBuilder) Values(positions []int) *NeedBuilder {
	for _, pos := range positions {
		b.levels[pos] = NeedValue
	}
	return b
}

// Compares marks every position in positions as requiring at least NeedCompare.
func (b *NeedBuilder) Compares(positions []int) *NeedBuilder {
	for _, pos := range positions {
		if b.levels[pos] < NeedCompare {
			b.levels[pos] = NeedCompare
		}
	}
	return b
}

// Build returns the immutable Need described by b.
func (b *NeedBuilder) Build() Need {
	for _, l := range b.levels {
		if l != NeedNone {
			return Need{mode: needColumns, levels: b.levels}
		}
	}
	return Need{mode: needNoneMode}
}

// Level returns the NeedLevel requested for column pos. It panics on the zero
// Need or when pos is outside the width passed to NewNeed.
func (n Need) Level(pos int) NeedLevel {
	switch n.mode {
	case needInvalid:
		panic("codec: zero Need is invalid; use Every, None, NeedOfPositions, or NewNeed")
	case needEvery:
		return NeedValue
	case needNoneMode:
		return NeedNone
	case needColumns:
		if pos < 0 || pos >= len(n.levels) {
			panic(fmt.Sprintf("codec: Need column position %d out of range [0, %d)", pos, len(n.levels)))
		}
		return n.levels[pos]
	default:
		panic(fmt.Sprintf("codec: unknown Need mode %d", n.mode))
	}
}

// Lookup fetches external cell bytes referenced by a table_row value. Callers
// that decode only inline columns may pass nil.
type Lookup interface {
	Lookup(key []byte) (value []byte, found bool, err error)
}

type rawField struct {
	id      catalog.ColumnID
	pos     int // position in def.Columns, or -1 for a dropped column
	null    bool
	payload []byte
	raw     []byte // exact [uvarint(id), uvarint(header), payload...] bytes
}

// Stored holds the validated key values, internal row ID, and raw encoded
// field bytes of a decoded table_row KV entry (including dropped columns),
// while distinguishing absent HasOriginDefault columns.
//
// Callers must not mutate the key or value slices passed to DecodeStored
// while Stored or any KVRow derived from it is retained.
type Stored struct {
	def       *catalog.Table
	dec       *rowDecoder
	key       []byte
	rowID     ids.RowID
	keyValues []types.Value
	fields    []rawField // strictly ascending by id
	missing   []catalog.ColumnID
}

// Key returns the row key bytes passed to DecodeStored.
func (s Stored) Key() []byte { return s.key }

// RowID returns the internal row ID decoded from the row value prefix (0 when absent).
func (s Stored) RowID() ids.RowID { return s.rowID }

// Missing returns the sorted column IDs of absent HasOriginDefault columns.
func (s Stored) Missing() []catalog.ColumnID { return s.missing }

// HasField reports whether column id was physically encoded in the KV value.
func (s Stored) HasField(id catalog.ColumnID) bool {
	_, ok := findRawField(s.fields, id)
	return ok
}

// RawField returns the raw encoded field bytes ([uvarint(id), uvarint(header),
// payload...]) for column id if physically present in the KV value.
func (s Stored) RawField(id catalog.ColumnID) ([]byte, bool) {
	f, ok := findRawField(s.fields, id)
	if !ok {
		return nil, false
	}
	return f.raw, true
}

// FieldIDs returns the ascending column IDs physically encoded in the KV value.
func (s Stored) FieldIDs() []catalog.ColumnID {
	out := make([]catalog.ColumnID, len(s.fields))
	for i, f := range s.fields {
		out[i] = f.id
	}
	return out
}

func findRawField(fields []rawField, id catalog.ColumnID) (rawField, bool) {
	i, ok := slices.BinarySearchFunc(fields, id, func(f rawField, target catalog.ColumnID) int {
		return cmp.Compare(f.id, target)
	})
	if !ok {
		return rawField{}, false
	}
	return fields[i], true
}

// Row finishes decoding s for the columns requested by need and returns a
// KVRow carrying the raw encoded fields for EncodeFrom. Columns outside need
// hold a hole Value carrying their exact memory size in test builds with holes
// enabled (and their decoded value in release builds). Key and tenant columns
// are always decoded.
func (s Stored) Row(_ Lookup, need Need) (KVRow, error) {
	if s.def == nil || s.dec == nil {
		return KVRow{}, fmt.Errorf("decode a row: Stored is zero")
	}
	// Validate need even for a key-only table with zero non-key columns.
	if need.mode == needInvalid {
		panic("codec: zero Need is invalid; use Every, None, NeedOfPositions, or NewNeed")
	}
	values := slices.Clone(s.keyValues)
	for _, f := range s.fields {
		if f.pos < 0 {
			continue
		}
		c := s.def.Columns[f.pos]
		var (
			v   types.Value
			err error
		)
		if need.Level(f.pos) != NeedNone {
			v, err = decodeField(c, f.null, f.payload)
		} else {
			v, err = omittedFieldValue(c, f.null, f.payload)
		}
		if err != nil {
			return KVRow{}, fmt.Errorf("decode the value of a row of the table %d: the column %q: %w", s.def.ID, c.Name, err)
		}
		values[f.pos] = v
	}
	for _, id := range s.missing {
		pos, found := s.def.ColumnIndex(id)
		if !found {
			continue
		}
		if need.Level(int(pos)) != NeedNone {
			values[pos] = s.dec.origins[pos]
		} else {
			values[pos] = omittedOriginValue(s.dec.origins[pos])
		}
	}
	return KVRow{
		row:   newRow(values, s.key, s.rowID, false, nil).WithMissing(s.missing),
		raw:   s.fields,
		valid: true,
	}, nil
}

// KVRow is a Row decoded from a KV table_row entry by Stored.Row.
// Only Stored.Row constructs a valid KVRow, preventing .cpart projection rows
// and covering-index rows from being passed as rowwrite.Change.Old at compile
// time.
type KVRow struct {
	row   Row
	raw   []rawField
	valid bool
}

// Row returns the underlying Row value.
func (k KVRow) Row() Row { return k.row }

// Values returns the row's column values slice.
func (k KVRow) Values() []types.Value { return k.row.Values }

// Key returns the row's primary key bytes.
func (k KVRow) Key() []byte { return k.row.key }

// RowID returns the row's internal row ID (0 when absent).
func (k KVRow) RowID() ids.RowID { return k.row.rowID }

// Missing returns the sorted column IDs omitted from the row's KV payload.
func (k KVRow) Missing() []catalog.ColumnID { return k.row.missing }

// IsMissing reports whether column id was omitted from the row's KV payload.
func (k KVRow) IsMissing(id catalog.ColumnID) bool { return k.row.IsMissing(id) }

// WithRowID returns a copy of k carrying rowID.
func (k KVRow) WithRowID(rowID ids.RowID) KVRow {
	k.row.rowID = rowID
	return k
}

// WithCursor returns a copy of k carrying cursor values.
func (k KVRow) WithCursor(cursor []types.Value) KVRow {
	k.row.cursor = cursor
	return k
}

// RawField returns the raw encoded field bytes for column id if physically
// present in the decoded KV value.
func (k KVRow) RawField(id catalog.ColumnID) ([]byte, bool) {
	f, ok := findRawField(k.raw, id)
	if !ok {
		return nil, false
	}
	return f.raw, true
}

func (k KVRow) rawField(id catalog.ColumnID) (rawField, bool) {
	return findRawField(k.raw, id)
}
