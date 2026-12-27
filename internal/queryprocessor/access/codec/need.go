package codec

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// NeedLevel specifies how much of a column Stored.ReadRow or Stored.Row
// materializes.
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

// Need specifies, for each column position of a table, whether Stored.ReadRow
// and Stored.Row leave it as a hole, materialize it for comparison
// (NeedCompare), or decode its full value (NeedValue).
//
// The zero Need is invalid and causes Stored.ReadRow and Stored.Row to panic:
// callers must build Need with Every, None, or NewNeed.
type Need struct {
	mode   needMode
	levels []NeedLevel
}

// Every returns a Need requesting NeedValue for every column of the table.
func Every() Need { return Need{mode: needEvery} }

// None returns a Need requesting no non-key columns (key and tenant columns
// are always decoded from the row key).
func None() Need { return Need{mode: needNoneMode} }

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

// Build returns an immutable Need snapshot described by b. Subsequent edits to
// b do not affect the returned Need.
func (b *NeedBuilder) Build() Need {
	for _, l := range b.levels {
		if l != NeedNone {
			return Need{mode: needColumns, levels: slices.Clone(b.levels)}
		}
	}
	return Need{mode: needNoneMode}
}

// Level returns the NeedLevel requested for column pos. It panics on the zero
// Need or when pos is outside the width passed to NewNeed.
func (n Need) Level(pos int) NeedLevel {
	switch n.mode {
	case needInvalid:
		panic("codec: zero Need is invalid; use Every, None, or NewNeed")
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
	raw    []byte // exact [uvarint(id), uvarint(header), payload...] bytes
	id     catalog.ColumnID
	hdrLen uint8 // byte offset of payload inside raw
	null   bool
	isMark bool
}

func (f rawField) payload() []byte              { return f.raw[f.hdrLen:] }
func (f rawField) mark() (rowvalue.Mark, error) { return rowvalue.DecodeMark(f.payload()) }

// Stored holds the validated framing of a decoded table_row KV entry (including
// dropped columns) while distinguishing absent HasOriginDefault columns.
//
// Callers must not mutate the key or value slices passed to DecodeStored
// before ReadRow or Row returns. ReadRow returns a plain Row with no raw-field
// allocation or copy; Row clones key and value bytes so the returned KVRow
// owns all bytes it retains.
type Stored struct {
	def      *catalog.Table
	dec      *rowDecoder
	key      []byte
	rest     []byte // user-column bytes after any internal row ID prefix
	rowID    ids.RowID
	missing  []catalog.ColumnID
	marks    []ColumnMark
	fieldCnt int
}

// RowID returns the internal row ID decoded from the row value prefix (0 when absent).
func (s Stored) RowID() ids.RowID { return s.rowID }

// Missing returns the sorted column IDs of absent HasOriginDefault columns.
func (s Stored) Missing() []catalog.ColumnID { return s.missing }

// Marks returns all decoded external cell marks in ascending column ID order
// (including marks of dropped or StageDeleteOnly columns).
func (s Stored) Marks() []ColumnMark { return s.marks }

// Mark returns the external cell mark for column id, or false when inline,
// NULL, or absent.
func (s Stored) Mark(id catalog.ColumnID) (rowvalue.Mark, bool) {
	return findColumnMark(s.marks, id)
}

func findColumnMark(marks []ColumnMark, id catalog.ColumnID) (rowvalue.Mark, bool) {
	if len(marks) == 0 {
		return rowvalue.Mark{}, false
	}
	i, ok := slices.BinarySearchFunc(marks, id, func(m ColumnMark, target catalog.ColumnID) int {
		return cmp.Compare(m.ColumnID, target)
	})
	if !ok {
		return rowvalue.Mark{}, false
	}
	return marks[i].Mark, true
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

func (s Stored) validate(need Need) error {
	if s.def == nil || s.dec == nil {
		return fmt.Errorf("decode a row: Stored is zero")
	}
	// Validate need even for a key-only table with zero non-key columns.
	if need.mode == needInvalid {
		panic("codec: zero Need is invalid; use Every, None, or NewNeed")
	}
	return nil
}

func (s Stored) decodeFieldValue(pos int, f rowvalue.Field, look Lookup, need Need) (types.Value, error) {
	c := s.def.Columns[pos]
	var (
		v   types.Value
		err error
	)
	if f.IsMark() {
		m, merr := rowvalue.DecodeMark(f.Payload)
		if merr != nil {
			return types.Value{}, fmt.Errorf("decode the value of a row of the table %d: the column %q: %w", s.def.ID, c.Name, merr)
		}
		if need.Level(pos) == NeedValue {
			ck, kerr := rowvalue.CellKey(s.key, uint32(c.ID))
			if kerr != nil {
				return types.Value{}, fmt.Errorf("decode the value of a row of the table %d: the column %q: %w", s.def.ID, c.Name, kerr)
			}
			payload, lerr := loadCell(look, ck, m)
			if lerr != nil {
				return types.Value{}, lerr
			}
			v, err = decodeField(c, false, payload)
		} else {
			return types.HoleValue(int(m.MemorySize)), nil
		}
	} else if need.Level(pos) != NeedNone {
		v, err = decodeField(c, f.IsNull(), f.Payload)
	} else {
		v, err = omittedFieldValue(c, f.IsNull(), f.Payload)
	}
	if err != nil {
		return types.Value{}, fmt.Errorf("decode the value of a row of the table %d: the column %q: %w", s.def.ID, c.Name, err)
	}
	return v, nil
}

func (s Stored) fillMissing(values []types.Value, need Need) {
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
}

// ReadRow finishes decoding s for the columns requested by need and returns a
// plain Row without cloning value bytes or allocating raw-field metadata.
// Columns outside need hold a hole Value carrying their exact memory size in
// test builds with holes enabled (and their decoded value in release builds).
// Marked columns whose cell is not loaded (NeedNone or NeedCompare) hold a
// hole Value carrying the mark's memorySize in every build.
// Key and tenant columns are always decoded.
func (s Stored) ReadRow(look Lookup, need Need) (Row, error) {
	if err := s.validate(need); err != nil {
		return Row{}, err
	}
	values, err := s.dec.decodeKey(s.def, s.key)
	if err != nil {
		return Row{}, err
	}
	byID := s.dec.byID
	next := 0
	var last uint64
	for rest := s.rest; len(rest) > 0; {
		f, after, err := rowvalue.CutField(s.rest, rest, last)
		if err != nil {
			return Row{}, fmt.Errorf("decode the value of a row of the table %d: %w", s.def.ID, err)
		}
		last, rest = f.ID, after
		for next < len(byID) && uint64(byID[next].id) < f.ID {
			next++
		}
		if next >= len(byID) || uint64(byID[next].id) != f.ID {
			continue
		}
		pos := byID[next].pos
		v, err := s.decodeFieldValue(pos, f, look, need)
		if err != nil {
			return Row{}, err
		}
		values[pos] = v
	}
	s.fillMissing(values, need)
	return newRow(values, s.key, s.rowID, false, nil).WithMissing(s.missing), nil
}

// Row finishes decoding s for the columns requested by need and returns a
// KVRow that owns cloned copies of its key and raw field bytes for EncodeFrom.
// Columns outside need hold a hole Value carrying their exact memory size in
// test builds with holes enabled (and their decoded value in release builds).
// Marked columns whose cell is not loaded (NeedNone or NeedCompare) hold a
// hole Value carrying the mark's memorySize in every build.
// Key and tenant columns are always decoded.
func (s Stored) Row(look Lookup, need Need) (KVRow, error) {
	if err := s.validate(need); err != nil {
		return KVRow{}, err
	}
	values, err := s.dec.decodeKey(s.def, s.key)
	if err != nil {
		return KVRow{}, err
	}
	ownedKey := bytes.Clone(s.key)
	ownedRest := bytes.Clone(s.rest)
	var raw []rawField
	if s.fieldCnt > 0 {
		raw = make([]rawField, 0, s.fieldCnt)
	}
	byID := s.dec.byID
	next := 0
	var last uint64
	for rest := ownedRest; len(rest) > 0; {
		f, after, err := rowvalue.CutField(ownedRest, rest, last)
		if err != nil {
			return KVRow{}, fmt.Errorf("decode the value of a row of the table %d: %w", s.def.ID, err)
		}
		hdrLen := len(f.Raw) - len(f.Payload)
		last, rest = f.ID, after
		for next < len(byID) && uint64(byID[next].id) < f.ID {
			next++
		}
		if next < len(byID) && uint64(byID[next].id) == f.ID {
			pos := byID[next].pos
			v, err := s.decodeFieldValue(pos, f, look, need)
			if err != nil {
				return KVRow{}, err
			}
			values[pos] = v
		}
		raw = append(raw, rawField{
			raw:    f.Raw,
			id:     catalog.ColumnID(f.ID),
			hdrLen: uint8(hdrLen),
			null:   f.IsNull(),
			isMark: f.IsMark(),
		})
	}
	s.fillMissing(values, need)
	row := newRow(values, ownedKey, s.rowID, false, nil).WithMissing(s.missing)
	row.marks = s.marks
	return KVRow{
		def:   s.def,
		row:   row,
		raw:   raw,
		valid: true,
	}, nil
}

// KVRow is a Row decoded from a KV table_row entry by Stored.Row.
// It owns its key and raw field bytes independently of the scan buffer.
// Only Stored.Row constructs a valid KVRow, preventing .cpart projection rows
// and covering-index rows from being passed as rowwrite.Change.Old at compile
// time.
type KVRow struct {
	def   *catalog.Table
	row   Row
	raw   []rawField
	valid bool
}

// Marks returns all external cell marks on k in ascending column ID order
// (preserved across WithoutRaw so DELETE and UPDATE clean up orphan cells).
func (k KVRow) Marks() []ColumnMark { return k.row.marks }

// Mark returns the external cell mark for column id, or false when none exists.
func (k KVRow) Mark(id catalog.ColumnID) (rowvalue.Mark, bool) {
	return findColumnMark(k.row.marks, id)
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

// WithCursor returns a copy of k carrying cursor values.
func (k KVRow) WithCursor(cursor []types.Value) KVRow {
	k.row.cursor = cursor
	return k
}

// WithoutRaw returns a copy of k with its retained raw-field slice cleared,
// for a caller that does not call EncodeFrom with it.
func (k KVRow) WithoutRaw() KVRow {
	k.raw = nil
	return k
}

// Compact returns a copy of k retaining only key, row ID, missing IDs, and the
// column values marked true in keep, replacing other columns with holes and
// clearing raw fields and external cell marks.
func (k KVRow) Compact(keep []bool) KVRow {
	vals := make([]types.Value, len(k.row.Values))
	for i, v := range k.row.Values {
		if i < len(keep) && keep[i] {
			vals[i] = v
		} else {
			vals[i] = types.HoleValue(0)
		}
	}
	return KVRow{
		def:   k.def,
		row:   newRow(vals, k.row.key, k.row.rowID, k.row.lacksLate, k.row.cursor).WithMissing(k.row.missing),
		valid: k.valid,
	}
}

func (k KVRow) rawField(id catalog.ColumnID) (rawField, bool) {
	return findRawField(k.raw, id)
}
