package codec

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// Prepare returns the Table of t with the cached decoder of its rows when
// t.Def is valid, and precomputed per-column write types when t.Def has any
// StageWriteOnly PendingSetNotNull or PendingSetColumnTenantType. If building
// either fails, Prepare leaves that cache empty so each encode or decode call
// computes and returns the error directly.
func Prepare(t catalog.TableRef) Table {
	out := Table{TableRef: t}
	if d, err := newRowDecoder(t.Def); err == nil {
		out.decoder = d
	}
	hasDeleteOnly := slices.ContainsFunc(t.Def.Columns, func(c catalog.Column) bool { return c.Stage == catalog.StageDeleteOnly })
	if !hasWriteTypePending(t.Def) {
		out.prepared = opt.Some(preparedWrite{def: t.Def, hasDeleteOnly: hasDeleteOnly})
	} else if wt, ok := prepareWriteTypes(t.Def); ok {
		out.prepared = opt.Some(preparedWrite{def: t.Def, types: wt, hasDeleteOnly: hasDeleteOnly})
	}
	return out
}

func hasWriteTypePending(def *catalog.Table) bool {
	if def == nil || len(def.PendingDDL) == 0 {
		return false
	}
	for _, p := range def.PendingDDL {
		if p == nil || p.DDLHeader().Stage != catalog.StageWriteOnly {
			continue
		}
		if catalog.MatchPendingDDL(p, catalog.PendingDDLCases[bool]{
			AddIndex:            func(catalog.PendingAddIndex) bool { return false },
			AddUnique:           func(catalog.PendingAddUnique) bool { return false },
			AddCheck:            func(catalog.PendingAddCheck) bool { return false },
			AddLink:             func(catalog.PendingAddLink) bool { return false },
			AddOnDelete:         func(catalog.PendingAddOnDelete) bool { return false },
			SetNotNull:          func(catalog.PendingSetNotNull) bool { return true },
			SetColumnTenantType: func(catalog.PendingSetColumnTenantType) bool { return true },
			BackfillColumn:      func(catalog.PendingBackfillColumn) bool { return false },
			RebuildKey:          func(catalog.PendingRebuildKey) bool { return false },
		}) {
			return true
		}
	}
	return false
}

func prepareWriteTypes(def *catalog.Table) ([]types.Type, bool) {
	out := make([]types.Type, len(def.Columns))
	for j, c := range def.Columns {
		wt, err := catalog.WriteColumnType(def, c.ID)
		if err != nil {
			return nil, false
		}
		out[j] = wt
	}
	return out, true
}

// columnError returns err, the failure of the check of the value of the
// column c of a row of t, with the column and the table in front of its
// message. It keeps the reason and the metadata of err.
func columnError(err error, t Table, c catalog.Column) error {
	var e *dberr.Error
	if !errors.As(err, &e) {
		return fmt.Errorf("encode a row of the table %d: the column %q: %w", t.Def.ID, c.Name, err)
	}
	return e.WithinMsg(dberr.Sprintf("the value of the column %s of the table %s", dberr.IdentOf(c), t.NameIdent))
}

// Encode checks the values of a row that a statement writes to t, and
// returns the row. It fails with NOT_NULL_VIOLATION when the row has NULL in
// a column that does not allow NULL, VALUE_OUT_OF_RANGE when a DECIMAL does
// not fit its type, INVALID_VALUE when a part of a value is NULL where its
// type has no NULL, such as a field of a Struct, INVALID_VALUE when the value
// of the tenant column breaks the rule of tenant IDs, TENANT_MISMATCH when
// the row is of another tenant than the transaction, INVALID_VALUE when the
// key of the row is larger than KeyMaxBytes, and SIZE_LIMIT_EXCEEDED when the
// value of the row is larger than rowMaxBytes.
func Encode(t Table, values []types.Value) (Row, error) {
	return EncodeOmit(t, values, nil)
}

// EncodeOmit checks and encodes a row like Encode, skipping StageDeleteOnly
// columns and any non-key column IDs listed in omit (which remain absent from
// the encoded payload and recorded in the returned Row's missing set).
func EncodeOmit(t Table, values []types.Value, omit []catalog.ColumnID) (Row, error) {
	def := t.Def
	if len(values) != len(def.Columns) {
		return Row{}, fmt.Errorf("encode a row of the table %d: the row has %d values, and the table has %d columns", def.ID, len(values), len(def.Columns))
	}
	prepared, ok := t.prepared.Get()
	cached := ok && prepared.def == def
	skipDeleteOnly := !cached || prepared.hasDeleteOnly
	for j, c := range def.Columns {
		if skipDeleteOnly && c.Stage == catalog.StageDeleteOnly {
			continue
		}
		if len(omit) > 0 && slices.Contains(omit, c.ID) {
			continue
		}
		writeType := c.Type
		switch {
		case cached:
			if len(prepared.types) > 0 {
				writeType = prepared.types[j]
			}
		case len(def.PendingDDL) > 0:
			var err error
			writeType, err = catalog.WriteColumnType(def, c.ID)
			if err != nil {
				return Row{}, err
			}
		}
		if err := CheckWriteValue(t, c, writeType, values[j]); err != nil {
			return Row{}, err
		}
	}
	id, err := t.WrittenTenant(values)
	if err != nil {
		return Row{}, err
	}
	key, value, cells, err := encodeRow(def, id, values, skipDeleteOnly, omit, true)
	if err != nil {
		return Row{}, err
	}
	if len(key) > KeyMaxBytes {
		return Row{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the primary key %s of a row of the table %s has %d bytes, more than the limit of %d bytes of a key", dberr.IdentOf(def.PrimaryKey), t.NameIdent, len(key), KeyMaxBytes))
	}
	if counted := rowvalue.CountedValueSize(value); counted > rowMaxBytes {
		return Row{}, dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("a row of the table %s has %d bytes, more than the limit of %d bytes of a row", t.NameIdent, counted, rowMaxBytes),
			dberr.Field(reasons.MetadataLimit, "row"))
	}
	var missing []catalog.ColumnID
	if len(omit) > 0 {
		missing = slices.Clone(omit)
		if len(missing) > 1 {
			slices.Sort(missing)
		}
	}
	var marks []ColumnMark
	if len(cells) > 0 {
		marks = make([]ColumnMark, len(cells))
		for i, c := range cells {
			marks[i] = ColumnMark{ColumnID: c.ColumnID, Mark: c.Mark}
		}
	}
	return Row{Values: values, key: key, value: value, missing: missing, cells: cells, marks: marks}, nil
}

// EncodeRow returns the key and the value of the row of t with the values
// row, one for each column of t, in the order of its columns. The key has the
// tenant ID of the row, whatever the tenant of the transaction is. It fails
// when a value does not fit its column, or the value of the tenant column
// breaks the rule of tenant IDs. It checks no limit of the size of a row,
// and does not compare the tenant of the row with the tenant of the
// transaction: Encode does.
func (tbl Table) EncodeRow(row []types.Value) (key, value []byte, err error) {
	t := tbl.Def
	if len(row) != len(t.Columns) {
		return nil, nil, fmt.Errorf("encode a row of the table %d: the row has %d values, and the table has %d columns", t.ID, len(row), len(t.Columns))
	}
	id, err := RowTenant(t, tbl.NameIdent, row)
	if err != nil {
		return nil, nil, err
	}
	key, value, _, err = encodeRow(t, id, row, true, nil, false)
	return key, value, err
}

// encodeRow returns the key and the value of the row row of t, whose tenant
// ID is id, from RowTenant. When split is true and cell splitting is enabled,
// column payloads at or above the threshold are emitted as marks with their
// payloads appended to cells.
func encodeRow(t *catalog.Table, id tenant.Key, row []types.Value, skipDeleteOnly bool, omit []catalog.ColumnID, split bool) (key, value []byte, cells []Cell, err error) {
	pk, err := primaryKeyOf(t, row)
	if err != nil {
		return nil, nil, nil, err
	}
	kt, err := KeyTenant(t, id)
	if err != nil {
		return nil, nil, nil, err
	}
	key, err = BuildRowKey(t, kt, pk)
	if err != nil {
		return nil, nil, nil, err
	}
	for _, pos := range valueColumns(t) {
		c := t.Columns[pos]
		if skipDeleteOnly && c.Stage == catalog.StageDeleteOnly {
			continue
		}
		if len(omit) > 0 && slices.Contains(omit, c.ID) {
			continue
		}
		if err := checkValue(t, c, row[pos]); err != nil {
			return nil, nil, nil, fmt.Errorf("encode a row: %w", err)
		}
		value = appendEncodedField(value, c, row[pos], split, &cells)
	}
	return key, value, cells, nil
}

// valueColumns returns the positions in t.Columns of the columns whose value
// the key of a row does not hold, in the order of their IDs.
func valueColumns(t *catalog.Table) []int {
	pos := make([]int, 0, len(t.Columns))
	for i, c := range t.Columns {
		if !inKey(t, c.ID) {
			pos = append(pos, i)
		}
	}
	slices.SortFunc(pos, func(a, b int) int { return cmp.Compare(t.Columns[a].ID, t.Columns[b].ID) })
	return pos
}

// EncodeFrom checks and encodes a row derived from old. For each column pos
// where written[pos] is true (or that lives in the row key), values[pos] is
// validated and encoded as EncodeOmit does. For every other column present in
// t.Def, not StageDeleteOnly, and not in omit, EncodeFrom copies old's raw
// encoded field bytes verbatim (stripping dropped struct field IDs when a
// column type contains a struct whose raw bytes carry unknown field IDs) or
// preserves an absent HasOriginDefault column as absent, while checking pending
// SET NOT NULL and tenant-type rules against raw nullness or payload. Fields
// whose column ID t.Def lacks (dropped columns), StageDeleteOnly columns, and
// dropped struct fields (including inside external row_cell values, loaded
// through look) are never copied and do not count against the row size limit.
func EncodeFrom(t Table, old KVRow, values []types.Value, written []bool, omit []catalog.ColumnID, look Lookup) (Row, error) {
	if !old.valid {
		return Row{}, fmt.Errorf("encode a row of the table %d: old row is not a KVRow", t.Def.ID)
	}
	def := t.Def
	if len(values) != len(def.Columns) {
		return Row{}, fmt.Errorf("encode a row of the table %d: the row has %d values, and the table has %d columns", def.ID, len(values), len(def.Columns))
	}
	if len(written) != len(def.Columns) {
		return Row{}, fmt.Errorf("encode a row of the table %d: written mask has %d entries, and the table has %d columns", def.ID, len(written), len(def.Columns))
	}
	prepared, ok := t.prepared.Get()
	cached := ok && prepared.def == def
	skipDeleteOnly := !cached || prepared.hasDeleteOnly
	for j, c := range def.Columns {
		if skipDeleteOnly && c.Stage == catalog.StageDeleteOnly {
			continue
		}
		if len(omit) > 0 && slices.Contains(omit, c.ID) {
			continue
		}
		writeType := c.Type
		switch {
		case cached:
			if len(prepared.types) > 0 {
				writeType = prepared.types[j]
			}
		case len(def.PendingDDL) > 0:
			var err error
			writeType, err = catalog.WriteColumnType(def, c.ID)
			if err != nil {
				return Row{}, err
			}
		}
		if written[j] || inKey(def, c.ID) {
			if err := CheckWriteValue(t, c, writeType, values[j]); err != nil {
				return Row{}, err
			}
			continue
		}
		if raw, hasRaw := old.rawField(c.ID); hasRaw {
			if raw.null {
				if !allowsNullType(writeType) {
					return Row{}, notNullError(t, c)
				}
				continue
			}
			if !writeType.NonNull().Identical(c.Type.NonNull()) {
				payload := raw.payload()
				if raw.isMark {
					m, merr := raw.mark()
					if merr != nil {
						return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, merr)
					}
					ck, kerr := rowvalue.CellKey(old.Key(), uint32(c.ID))
					if kerr != nil {
						return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, kerr)
					}
					var lerr error
					if payload, lerr = loadCell(look, ck, m); lerr != nil {
						return Row{}, lerr
					}
				}
				v, err := decodeField(c, false, payload)
				if err != nil {
					return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, err)
				}
				if err := CheckWriteValue(t, c, writeType, v); err != nil {
					return Row{}, err
				}
			}
			continue
		}
		if old.IsMissing(c.ID) && c.HasOriginDefault {
			if !allowsNullType(writeType) || !writeType.NonNull().Identical(c.Type.NonNull()) {
				v, err := originDefault(c)
				if err != nil {
					return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, err)
				}
				if err := CheckWriteValue(t, c, writeType, v); err != nil {
					return Row{}, err
				}
			}
			continue
		}
		return Row{}, fmt.Errorf("encode a row of the table %d: kept column %q has no raw field in old row", def.ID, c.Name)
	}
	id, err := t.WrittenTenant(values)
	if err != nil {
		return Row{}, err
	}
	pk, err := primaryKeyOf(def, values)
	if err != nil {
		return Row{}, err
	}
	kt, err := KeyTenant(def, id)
	if err != nil {
		return Row{}, err
	}
	key, err := BuildRowKey(def, kt, pk)
	if err != nil {
		return Row{}, err
	}
	var value []byte
	var cells []Cell
	var marks []ColumnMark
	var missing []catalog.ColumnID
	if len(omit) > 0 {
		missing = slices.Clone(omit)
	}
	kept := make([]bool, len(def.Columns))
	for j, c := range def.Columns {
		if inKey(def, c.ID) && !written[j] {
			kept[j] = true
		}
	}
	for _, pos := range valueColumns(def) {
		c := def.Columns[pos]
		if skipDeleteOnly && c.Stage == catalog.StageDeleteOnly {
			continue
		}
		if len(omit) > 0 && slices.Contains(omit, c.ID) {
			continue
		}
		if written[pos] {
			if err := checkValue(def, c, values[pos]); err != nil {
				return Row{}, fmt.Errorf("encode a row: %w", err)
			}
			prevCells := len(cells)
			value = appendEncodedField(value, c, values[pos], true, &cells)
			if len(cells) > prevCells {
				marks = append(marks, ColumnMark{ColumnID: c.ID, Mark: cells[len(cells)-1].Mark})
			}
			continue
		}
		if raw, hasRaw := old.rawField(c.ID); hasRaw {
			if raw.isMark {
				m, merr := raw.mark()
				if merr != nil {
					return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, merr)
				}
				if HasDroppedStructFields(c) {
					ck, kerr := rowvalue.CellKey(old.Key(), uint32(c.ID))
					if kerr != nil {
						return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, kerr)
					}
					payload, lerr := loadCell(look, ck, m)
					if lerr != nil {
						return Row{}, lerr
					}
					stripped, changed, err := stripDroppedFields(c, payload)
					if err != nil {
						return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, err)
					}
					if changed {
						prevCells := len(cells)
						var aerr error
						if value, aerr = appendRawPayload(value, c, stripped, true, &cells); aerr != nil {
							return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, aerr)
						}
						if len(cells) > prevCells {
							marks = append(marks, ColumnMark{ColumnID: c.ID, Mark: cells[len(cells)-1].Mark})
						}
						kept[pos] = true
						continue
					}
				}
				value = append(value, raw.raw...)
				marks = append(marks, ColumnMark{ColumnID: c.ID, Mark: m})
				kept[pos] = true
				continue
			}
			if !raw.null && hasStructType(c.Type) {
				stripped, changed, err := stripDroppedFields(c, raw.payload())
				if err != nil {
					return Row{}, fmt.Errorf("encode a row of the table %d: the column %q: %w", def.ID, c.Name, err)
				}
				if changed {
					value = binary.AppendUvarint(value, uint64(c.ID))
					value = binary.AppendUvarint(value, uint64(len(stripped))+1)
					value = append(value, stripped...)
					kept[pos] = true
					continue
				}
			}
			value = append(value, raw.raw...)
			kept[pos] = true
			continue
		}
		if old.IsMissing(c.ID) && c.HasOriginDefault {
			missing = append(missing, c.ID)
			kept[pos] = true
			continue
		}
		return Row{}, fmt.Errorf("encode a row of the table %d: kept column %q has no raw field in old row", def.ID, c.Name)
	}
	if len(key) > KeyMaxBytes {
		return Row{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the primary key %s of a row of the table %s has %d bytes, more than the limit of %d bytes of a key", dberr.IdentOf(def.PrimaryKey), t.NameIdent, len(key), KeyMaxBytes))
	}
	if counted := rowvalue.CountedValueSize(value); counted > rowMaxBytes {
		return Row{}, dberr.NewMsg(reasons.SizeLimitExceeded, dberr.Sprintf("a row of the table %s has %d bytes, more than the limit of %d bytes of a row", t.NameIdent, counted, rowMaxBytes),
			dberr.Field(reasons.MetadataLimit, "row"))
	}
	if len(missing) > 1 {
		slices.Sort(missing)
		missing = slices.Compact(missing)
	}
	return Row{Values: values, key: key, value: value, missing: missing, kept: kept, cells: cells, marks: marks}, nil
}

func notNullError(t Table, c catalog.Column) error {
	return dberr.NewMsg(reasons.NotNullViolation, dberr.Sprintf("the column %s of the table %s does not allow NULL", dberr.IdentOf(c), t.NameIdent),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, t.NameIdent),
		dberr.FieldIdent(reasons.MetadataColumn, dberr.IdentOf(c)))
}

// CheckWriteValue checks v against writeType, the effective write type of
// column c in t (including any StageWriteOnly PendingSetNotNull or
// PendingSetColumnTenantType). It returns NOT_NULL_VIOLATION for NULL in a
// non-nullable write type and preserves the reason and metadata of
// writeType.Check for invalid values.
func CheckWriteValue(t Table, c catalog.Column, writeType types.Type, v types.Value) error {
	if v.IsNull() {
		if !allowsNullType(writeType) {
			return notNullError(t, c)
		}
		return nil
	}
	if err := writeType.Check(v); err != nil {
		return columnError(err, t, c)
	}
	return nil
}

// allowsNullType reports whether typ takes NULL, honoring the test-only defect
// that writes NULL in a column that does not allow NULL.
func allowsNullType(typ types.Type) bool {
	return typ.Nullable() || defectOn(defectNullInNotNull)
}

// allowsNull reports whether the column c takes NULL.
func allowsNull(c catalog.Column) bool {
	return allowsNullType(c.Type)
}

// checkValue checks that v fits the column c of t: v is NULL and c takes
// NULL, or v is a value of the type of c.
func checkValue(t *catalog.Table, c catalog.Column, v types.Value) error {
	if v.IsNull() {
		if !allowsNull(c) {
			return fmt.Errorf("the column %q of the table %d does not allow NULL, and the value is NULL", c.Name, t.ID)
		}
		return nil
	}
	if err := c.Type.Check(v); err != nil {
		return fmt.Errorf("the value of the column %q of the table %d does not fit the type %s: %w", c.Name, t.ID, c.Type, err)
	}
	return nil
}

// ValuesSize returns the size of the values of a row of a result: for each
// value, about the bytes of the field that the value of a row of a table
// stores for it, without the ID of the column. A row of a result has no
// column of a table, so its values have no ID, and no type: a DECIMAL counts
// the digits of the value, and a field of a Struct counts an ID of 1 byte.
func ValuesSize(values []types.Value) int {
	n := 0
	for _, v := range values {
		if v.IsNull() {
			n++
			continue
		}
		size := valueSize(v)
		n += uvarintLen(uint64(size)+1) + size
	}
	return n
}

// bytesSize returns the size that ValuesSize counts for a value of STRING
// or BYTES of n bytes. A caller that builds such a value can know its size
// before it builds it.
func bytesSize(n int) int { return uvarintLen(uint64(n)+1) + n }

// valueSize returns about the size of the payload of the value v, which is
// not NULL, as ValuesSize counts it.
func valueSize(v types.Value) int {
	switch v.Kind() {
	case types.Bool:
		return 1
	case types.Int64:
		return varintLen(v.AsInt64())
	case types.Uint64:
		return uvarintLen(v.AsUint64())
	case types.Float64:
		return 8
	case types.Decimal:
		d := v.AsDecimal()
		hi, lo, _ := d.Unscaled(d.Scale())
		return len(appendInt128(nil, hi, lo))
	case types.String:
		return len(v.AsString())
	case types.Bytes:
		return len(v.AsBytes())
	case types.UUID:
		return 16
	case types.Timestamp:
		return varintLen(v.AsTimestamp().Micros())
	case types.Date:
		return varintLen(int64(v.AsDate().Days()))
	case types.Interval:
		return varintLen(v.AsInterval().Micros())
	case types.JSON:
		return len(v.AsJSON())
	case types.Array:
		n := uvarintLen(uint64(len(v.Elems())))
		for _, e := range v.Elems() {
			s := valueSize(e)
			n += uvarintLen(uint64(s)) + s
		}
		return n
	case types.Map:
		n := uvarintLen(uint64(v.Entries()))
		for i := range v.Entries() {
			k, e := v.Entry(i)
			ks, es := valueSize(k), valueSize(e)
			n += uvarintLen(uint64(ks)) + ks + uvarintLen(uint64(es)) + es
		}
		return n
	case types.Struct:
		n := 0
		for _, f := range v.Fields() {
			if !f.IsNull() {
				s := valueSize(f)
				n += 1 + uvarintLen(uint64(s)) + s
			}
		}
		return n
	case types.Nominal:
	}
	return 0
}

// appendField appends the field of the value v of the column c to dst inline.
// v fits c.
func appendField(dst []byte, c catalog.Column, v types.Value) []byte {
	return appendEncodedField(dst, c, v, false, nil)
}

func appendEncodedField(dst []byte, c catalog.Column, v types.Value, split bool, cells *[]Cell) []byte {
	if v.IsNull() {
		dst = binary.AppendUvarint(dst, uint64(c.ID))
		return append(dst, 0)
	}
	size := payloadSize(c.Type, v)
	if split {
		if thr := cellSplitThreshold(); thr > 0 && size >= thr {
			payload := appendPayload(make([]byte, 0, size), c.Type, v)
			m := makeCellMark(c, payload, types.ValueMemorySize(v))
			*cells = append(*cells, Cell{ColumnID: c.ID, Payload: payload, Mark: m})
			return rowvalue.EncodeMarkField(dst, uint32(c.ID), m)
		}
	}
	dst = binary.AppendUvarint(dst, uint64(c.ID))
	dst = binary.AppendUvarint(dst, uint64(size)+1)
	return appendPayload(dst, c.Type, v)
}

// payloadSize returns the number of the bytes that appendPayload appends for
// the value v of the type t.
func payloadSize(t types.Type, v types.Value) int {
	t = t.ValueType()
	switch t.Kind() {
	case types.Decimal:
		hi, lo, _ := v.AsDecimal().Unscaled(t.Scale())
		return len(appendInt128(nil, hi, lo))
	case types.Array:
		elem := t.Elem()
		n := uvarintLen(uint64(len(v.Elems())))
		for _, e := range v.Elems() {
			n += sizedPayloadSize(elem, e)
		}
		return n
	case types.Map:
		n := uvarintLen(uint64(v.Entries()))
		for i := range v.Entries() {
			k, e := v.Entry(i)
			n += sizedPayloadSize(t.Key(), k) + sizedPayloadSize(t.Value(), e)
		}
		return n
	case types.Struct:
		n := 0
		for i, f := range t.Fields() {
			if fv := v.Fields()[i]; !fv.IsNull() {
				n += uvarintLen(uint64(f.ID)) + sizedPayloadSize(f.Type, fv)
			}
		}
		return n
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.String,
		types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval,
		types.JSON, types.Nominal:
	}
	return valueSize(v)
}

// sizedPayloadSize returns the number of the bytes of the payload of v,
// with the varint of its size in front.
func sizedPayloadSize(t types.Type, v types.Value) int {
	n := payloadSize(t, v)
	return uvarintLen(uint64(n)) + n
}

// appendPayload appends the payload of the value v of the type t to dst. v
// is not NULL and fits t.
func appendPayload(dst []byte, t types.Type, v types.Value) []byte {
	switch t.Kind() {
	case types.Nominal:
		return appendPayload(dst, t.ValueType(), v)
	case types.Bool:
		if v.AsBool() {
			return append(dst, 1)
		}
		return append(dst, 0)
	case types.Int64:
		return binary.AppendVarint(dst, v.AsInt64())
	case types.Uint64:
		return binary.AppendUvarint(dst, v.AsUint64())
	case types.Float64:
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(v.AsFloat64()))
	case types.Decimal:
		hi, lo, _ := v.AsDecimal().Unscaled(t.Scale())
		return appendInt128(dst, hi, lo)
	case types.String:
		return append(dst, v.AsString()...)
	case types.Bytes:
		return append(dst, v.AsBytes()...)
	case types.UUID:
		u := v.AsUUID()
		return append(dst, u[:]...)
	case types.Timestamp:
		return binary.AppendVarint(dst, v.AsTimestamp().Micros())
	case types.Date:
		return binary.AppendVarint(dst, int64(v.AsDate().Days()))
	case types.Interval:
		return binary.AppendVarint(dst, v.AsInterval().Micros())
	case types.JSON:
		return append(dst, v.AsJSON()...)
	case types.Array:
		dst = binary.AppendUvarint(dst, uint64(len(v.Elems())))
		for _, e := range v.Elems() {
			dst = appendSizedPayload(dst, t.Elem(), e)
		}
		return dst
	case types.Map:
		dst = binary.AppendUvarint(dst, uint64(v.Entries()))
		for i := range v.Entries() {
			k, e := v.Entry(i)
			dst = appendSizedPayload(appendSizedPayload(dst, t.Key(), k), t.Value(), e)
		}
		return dst
	case types.Struct:
		for i, f := range t.Fields() {
			if fv := v.Fields()[i]; !fv.IsNull() {
				dst = appendSizedPayload(binary.AppendUvarint(dst, uint64(f.ID)), f.Type, fv)
			}
		}
		return dst
	}
	panic(fmt.Sprintf("codec: a payload of the type %s", t)) // unreachable: validated column types have a known Kind
}

// appendSizedPayload appends the unsigned varint of the size of the payload
// of v, and the payload, to dst.
func appendSizedPayload(dst []byte, t types.Type, v types.Value) []byte {
	return appendPayload(binary.AppendUvarint(dst, uint64(payloadSize(t, v))), t, v)
}

// appendInt128 appends the signed 128-bit integer hi, lo to dst in two's
// complement, in the fewest big-endian bytes that hold it: no first byte is
// 00 when the next byte is from 00 to 7f, or ff when the next byte is from
// 80 to ff.
func appendInt128(dst []byte, hi int64, lo uint64) []byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(hi))
	binary.BigEndian.PutUint64(b[8:], lo)
	i := 0
	for i < 15 && (b[i] == 0 && b[i+1] < 0x80 || b[i] == 0xff && b[i+1] >= 0x80) {
		i++
	}
	return append(dst, b[i:]...)
}

// PrependRowID encodes [0x00, uvarint(rowID)] before the user-column bytes of
// a table_row value.
func PrependRowID(value []byte, rowID ids.RowID) []byte {
	return rowvalue.AppendRowIDPrefix(value, uint64(rowID))
}
