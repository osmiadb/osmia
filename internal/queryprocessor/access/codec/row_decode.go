package codec

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync/atomic"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// RowLayout exposes read-only column layout metadata derived from a table's
// validated rowDecoder without leaking mutable internal pointers or slices.
type RowLayout struct {
	d *rowDecoder
}

// Layout returns the validated read-only RowLayout of t.
func (t Table) Layout() (RowLayout, error) {
	d, err := t.rowDecoder()
	if err != nil {
		return RowLayout{}, err
	}
	return RowLayout{d: d}, nil
}

// InKey reports whether the row key holds the value of the column at pos.
func (l RowLayout) InKey(pos int) bool { return l.d.inKey[pos] }

// TenantPos returns the position of the tenant column, or -1 if the table has
// none.
func (l RowLayout) TenantPos() int { return l.d.tenant }

// Origin returns the origin default value of the column at pos, or false when
// the table has no origin defaults.
func (l RowLayout) Origin(pos int) (types.Value, bool) {
	if l.d.origins == nil {
		return types.Value{}, false
	}
	return l.d.origins[pos], true
}

// HasOrigins reports whether the table has any ADD COLUMN origin defaults.
func (l RowLayout) HasOrigins() bool { return l.d.origins != nil }

// rowDecoder is where the key and the value of a row of a table hold the
// values of its columns: what DecodeRow reads of the definition of the
// table for each row. A Table from Prepare keeps it, so that a statement
// finds it once for each table, and not again for each row that it reads.
type rowDecoder struct {
	pk         []int
	kinds      []tablekey.ValueKind
	values     []types.Type
	tenant     int
	byID       []columnAt
	inKey      []bool
	origins    []types.Value
	lastTenant atomic.Pointer[tenantValue]
}

type tenantValue struct {
	id    string
	value types.Value
}

type columnAt struct {
	id  catalog.ColumnID
	pos int
}

// newRowDecoder returns the decoder of the rows of t, or an error when the
// definition gives an invalid origin default, a missing primary key or tenant
// column, or a primary key column type that a key cannot encode.
func newRowDecoder(t *catalog.Table) (*rowDecoder, error) {
	d := &rowDecoder{tenant: -1, inKey: make([]bool, len(t.Columns))}
	d.byID = make([]columnAt, len(t.Columns))
	for pos, c := range t.Columns {
		d.byID[pos] = columnAt{id: c.ID, pos: pos}
	}
	slices.SortFunc(d.byID, func(a, b columnAt) int { return cmp.Compare(a.id, b.id) })
	for pos, c := range t.Columns {
		if !c.HasOriginDefault {
			continue
		}
		if d.origins == nil {
			d.origins = make([]types.Value, len(t.Columns))
		}
		v, err := originDefault(c)
		if err != nil {
			return nil, fmt.Errorf("decode a row of the table %d: the value of the rows before the column %q: %w", t.ID, c.Name, err)
		}
		d.origins[pos] = v
	}
	for i, id := range t.PrimaryKey.Columns {
		c, err := KeyColumn(t, i)
		if err != nil {
			return nil, err
		}
		kind, ok := KeyKindOf(c.Type.ValueType().Kind())
		if !ok {
			return nil, fmt.Errorf("decode the key of a row of the table %d: the column %q of the primary key has the type %s, which a key has no value of", t.ID, c.Name, c.Type)
		}
		pos, _ := t.ColumnIndex(id)
		d.pk, d.kinds, d.values = append(d.pk, int(pos)), append(d.kinds, kind), append(d.values, c.Type.ValueType())
		d.inKey[pos] = true
	}
	if t.HasTenant() {
		pos, found := t.ColumnIndex(t.TenantColumn)
		if !found {
			return nil, fmt.Errorf("decode the key of a row of the table %d: the tenant column ID %d is no column of the table", t.ID, t.TenantColumn)
		}
		d.tenant, d.inKey[pos] = int(pos), true
	}
	return d, nil
}

// rowDecoder returns the decoder of the rows of t: the one that t keeps, or
// a new one.
func (t Table) rowDecoder() (*rowDecoder, error) {
	if t.decoder != nil {
		return t.decoder, nil
	}
	return newRowDecoder(t.Def)
}

// decodeKey returns the values that the key of a row of t holds, one for
// each column of t in the order of its columns: the values of the primary
// key and of the tenant column, and NULL for each other column. The key
// has a tenant ID when t has a tenant column.
func (d *rowDecoder) decodeKey(t *catalog.Table, key []byte) ([]types.Value, error) {
	id, kt, values, err := tablekey.DecodeTableRowKey(key, t.TenantTypeID(), d.kinds)
	if err != nil {
		return nil, fmt.Errorf("decode the key of a row of the table %d: %w", t.ID, err)
	}
	if catalog.ObjectID(id) != t.ID {
		return nil, fmt.Errorf("decode the key of a row of the table %d: the key is of the table %d", t.ID, id)
	}
	row := make([]types.Value, len(t.Columns))
	for i, v := range values {
		if row[d.pk[i]], err = KeyValueOf(d.values[i], v); err != nil {
			return nil, fmt.Errorf("decode the key of a row of the table %d: the column %q of the primary key: %w", t.ID, t.Columns[d.pk[i]].Name, err)
		}
	}
	if d.tenant < 0 {
		return row, nil
	}
	c := t.Columns[d.tenant]
	v, err := d.tenantValue(t, kt)
	switch {
	case err != nil:
		return nil, err
	case inPrimaryKey(t, c.ID) && !types.Equal(row[d.tenant], v):
		return nil, fmt.Errorf("decode the key of a row of the table %d: the tenant ID is not the value of the tenant column %q in the primary key", t.ID, c.Name)
	}
	row[d.tenant] = v
	return row, nil
}

// tenantValue returns the value of the tenant column of t that the tenant
// part kt of a key holds.
func (d *rowDecoder) tenantValue(t *catalog.Table, kt keyspace.Tenant) (types.Value, error) {
	s, _ := kt.ID()
	if last := d.lastTenant.Load(); last != nil && last.id == s {
		return last.value, nil
	}
	c := t.Columns[d.tenant]
	tid, err := tenant.Parse(t.TenantTypeID(), s, "the tenant ID")
	if err != nil {
		return types.Value{}, fmt.Errorf("decode the key of a row of the table %d: the tenant ID breaks the rule of tenant IDs", t.ID)
	}
	v, ok := tid.Value(c.Type.ValueType().Kind())
	if !ok {
		return types.Value{}, fmt.Errorf("decode the key of a row of the table %d: the tenant ID is no value of the tenant column %q of the type %s", t.ID, c.Name, c.Type)
	}
	d.lastTenant.Store(&tenantValue{id: s, value: v})
	return v, nil
}

// KeyValueOf returns the value of the type t that the value v of a key
// holds. v has the kind of KeyKindOf for t. It fails when v is no value of t.
func KeyValueOf(t types.Type, v tablekey.Value) (types.Value, error) {
	t = t.ValueType()
	switch t.Kind() {
	case types.Bool:
		return types.BoolValue(v.AsBool()), nil
	case types.Int64:
		return types.Int64Value(v.AsInt64()), nil
	case types.Uint64:
		return types.Uint64Value(v.AsUint64()), nil
	case types.Float64:
		return Float64Value(v.AsFloat64())
	case types.Decimal:
		hi, lo := v.AsInt128()
		return DecimalValue(t, hi, lo)
	case types.String:
		if !utf8.ValidString(v.AsString()) {
			return types.Value{}, fmt.Errorf("the STRING value is not valid UTF-8")
		}
		return types.StringValue(v.AsString()), nil
	case types.Bytes:
		return types.BytesValue(v.AsString()), nil
	case types.UUID:
		return types.UUIDValue(v.AsBytes16()), nil
	case types.Timestamp, types.Date, types.Interval, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return TimeValue(t, v.AsInt64())
}

// Float64Value returns the FLOAT64 value f. It fails when f is NaN, an
// infinity, or -0.0, which FLOAT64 does not have.
func Float64Value(f float64) (types.Value, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) || (f == 0 && math.Signbit(f)) {
		return types.Value{}, fmt.Errorf("the FLOAT64 value is NaN, an infinity, or -0.0, which a FLOAT64 does not have")
	}
	return types.Float64Value(f), nil
}

// DecimalValue returns the value of the DECIMAL type t whose value times 10^s
// is the signed 128-bit integer hi, lo. It fails when the value does not fit t.
func DecimalValue(t types.Type, hi int64, lo uint64) (types.Value, error) {
	d, ok := decimal.FromUnscaled(hi, lo, t.Scale())
	if !ok || !d.FitsIn(t.Precision(), t.Scale()) {
		return types.Value{}, fmt.Errorf("the DECIMAL value does not fit %s", t)
	}
	return types.DecimalValue(d), nil
}

// TimeValue returns the value of the type t (TIMESTAMP, DATE, or INTERVAL)
// with the microseconds or days n. It fails when n is outside the range of t.
func TimeValue(t types.Type, n int64) (types.Value, error) {
	switch t.Kind() {
	case types.Timestamp:
		if ts, ok := timeval.TimestampFromMicros(n); ok {
			return types.TimestampValue(ts), nil
		}
		return types.Value{}, fmt.Errorf("the TIMESTAMP value is outside the range of TIMESTAMP")
	case types.Date:
		if d, ok := timeval.DateFromDays(n); ok {
			return types.DateValue(d), nil
		}
		return types.Value{}, fmt.Errorf("the DATE value is outside the range of DATE")
	case types.Interval:
		if iv, ok := timeval.IntervalFromMicros(n); ok {
			return types.IntervalValue(iv), nil
		}
		return types.Value{}, fmt.Errorf("the INTERVAL value is outside the range of INTERVAL")
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.JSON, types.Array,
		types.Struct, types.Map, types.Nominal:
	}
	return types.Value{}, fmt.Errorf("the type %s has no value of an integer", t)
}

func decodeInt128(b []byte) (hi int64, lo uint64, err error) {
	if len(b) == 0 || len(b) > 16 {
		return 0, 0, fmt.Errorf("the integer has %d bytes, not 1 to 16", len(b))
	}
	if len(b) > 1 && (b[0] == 0 && b[1] < 0x80 || b[0] == 0xff && b[1] >= 0x80) {
		return 0, 0, fmt.Errorf("the integer has more bytes than its value needs")
	}
	var full [16]byte
	if b[0] >= 0x80 {
		full = [16]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	}
	copy(full[16-len(b):], b)
	return int64(binary.BigEndian.Uint64(full[:8])), binary.BigEndian.Uint64(full[8:]), nil
}

// DecodeRowIDPrefix checks whether value begins with the internal row ID tag
// [0x00, uvarint(rowID)] (with rowID >= 1 in shortest varint form) and returns
// the decoded row ID and remaining user-column bytes.
func DecodeRowIDPrefix(tableID catalog.ObjectID, value []byte) (rowID ids.RowID, rest []byte, err error) {
	if len(value) == 0 || value[0] != 0x00 {
		return 0, value, nil
	}
	id, n := uvarint(value[1:])
	if n == 0 || id == 0 {
		return 0, nil, fmt.Errorf("decode the value of a row of the table %d: the row ID prefix after tag 0 is not a positive varint in its shortest form", tableID)
	}
	return ids.RowID(id), value[1+n:], nil
}

// RowFieldIDs returns the ascending column IDs physically encoded in value
// after any internal row ID prefix.
func RowFieldIDs(tableID catalog.ObjectID, value []byte) ([]catalog.ColumnID, error) {
	_, rest, err := DecodeRowIDPrefix(tableID, value)
	if err != nil {
		return nil, err
	}
	var out []catalog.ColumnID
	var last uint64
	for len(rest) > 0 {
		f, after, err := cutField(value, rest, last)
		if err != nil {
			return nil, fmt.Errorf("decode the value of a row of the table %d: %w", tableID, err)
		}
		last, rest = f.id, after
		out = append(out, catalog.ColumnID(f.id))
	}
	return out, nil
}

// DecodeRow returns the values of the row of t with the key and the value,
// one for each column of t, in the order of its columns. It reads the rows
// of every tenant, whatever the tenant of the transaction is. It skips the
// internal row ID prefix when present and skips the field of a column that t
// does not have. It fails when the value has no field of a column of t whose
// value the key does not hold, and which ADD COLUMN did not add.
func (tbl Table) DecodeRow(key, value []byte) ([]types.Value, error) {
	values, _, err := tbl.DecodeRowWithID(key, value)
	return values, err
}

// DecodeRowWithID decodes a table_row key and value, returning both the user
// column values and the internal row ID (0 when the value has no row ID tag).
// A column that ADD COLUMN added, whose field the value does not have, has
// the value of the rows that were there when it was added: the row was
// written before the column was added. An explicit NULL has a field.
func (tbl Table) DecodeRowWithID(key, value []byte) ([]types.Value, ids.RowID, error) {
	values, rowID, _, err := tbl.decodeRow(key, value, false)
	return values, rowID, err
}

// DecodeRowWithMissing decodes a table_row key and value like DecodeRowWithID
// and also returns the sorted column IDs omitted from value (as distinct from
// explicit NULL fields whose header is 0).
func (tbl Table) DecodeRowWithMissing(key, value []byte) ([]types.Value, ids.RowID, []catalog.ColumnID, error) {
	return tbl.decodeRow(key, value, true)
}

func (tbl Table) decodeRow(key, value []byte, wantMissing bool) ([]types.Value, ids.RowID, []catalog.ColumnID, error) {
	t := tbl.Def
	d, err := tbl.rowDecoder()
	if err != nil {
		return nil, 0, nil, err
	}
	row, err := d.decodeKey(t, key)
	if err != nil {
		return nil, 0, nil, err
	}
	rowID, rest, err := DecodeRowIDPrefix(t.ID, value)
	if err != nil {
		return nil, 0, nil, err
	}
	seen := make([]bool, len(t.Columns))
	var last uint64
	next := 0
	for len(rest) > 0 {
		at := len(value) - len(rest)
		f, after, err := cutField(value, rest, last)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("decode the value of a row of the table %d: %w", t.ID, err)
		}
		id, header, payload := f.id, f.header, f.payload
		if id > uint64(t.MaxColumnID) {
			return nil, 0, nil, fmt.Errorf("decode the value of a row of the table %d: the field at the position %d has the column ID %d, which is not from 1 to the highest column ID %d", t.ID, at, id, t.MaxColumnID)
		}
		last, rest = id, after
		for next < len(d.byID) && uint64(d.byID[next].id) < id {
			next++
		}
		if next == len(d.byID) || uint64(d.byID[next].id) != id {
			continue
		}
		pos := d.byID[next].pos
		c := t.Columns[pos]
		if d.inKey[pos] {
			return nil, 0, nil, fmt.Errorf("decode the value of a row of the table %d: the value has a field of the column %q, whose value the key holds", t.ID, c.Name)
		}
		v, err := decodeField(c, header == 0, payload)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("decode the value of a row of the table %d: the column %q: %w", t.ID, c.Name, err)
		}
		row[pos] = v
		seen[pos] = true
	}
	var missing []catalog.ColumnID
	for pos, c := range t.Columns {
		switch {
		case seen[pos] || d.inKey[pos]:
		case c.HasOriginDefault:
			row[pos] = d.origins[pos]
			if wantMissing {
				missing = append(missing, c.ID)
			}
		default:
			return nil, 0, nil, fmt.Errorf("decode the value of a row of the table %d: the value has no field of the column %q", t.ID, c.Name)
		}
	}
	if len(missing) > 1 {
		slices.Sort(missing)
	}
	return row, rowID, missing, nil
}

func originDefault(c catalog.Column) (types.Value, error) {
	b := c.OriginDefault
	if len(b) == 0 {
		return types.Null(), nil
	}
	header, n := uvarint(b)
	if n == 0 || header == 0 || header-1 != uint64(len(b)-n) {
		return types.Value{}, fmt.Errorf("the bytes are not the header and the payload of a field")
	}
	return decodeField(c, false, b[n:])
}

type rowField struct {
	id      uint64
	header  uint64
	payload []byte
}

func cutField(value, rest []byte, last uint64) (rowField, []byte, error) {
	at := len(value) - len(rest)
	id, n := uvarint(rest)
	switch {
	case n == 0:
		return rowField{}, nil, fmt.Errorf("the column ID of the field at the position %d is not a varint in its shortest form", at)
	case id == 0:
		return rowField{}, nil, fmt.Errorf("the field at the position %d has the column ID 0", at)
	case id <= last:
		return rowField{}, nil, fmt.Errorf("the field at the position %d has the column ID %d after the column ID %d", at, id, last)
	}
	rest = rest[n:]
	header, n := uvarint(rest)
	if n == 0 {
		return rowField{}, nil, fmt.Errorf("the header of the field of the column ID %d is not a varint in its shortest form", id)
	}
	rest = rest[n:]
	var payload []byte
	if header > 0 {
		if header-1 > uint64(len(rest)) {
			return rowField{}, nil, fmt.Errorf("the field of the column ID %d has %d bytes, and the value has %d bytes after its header", id, header-1, len(rest))
		}
		payload, rest = rest[:header-1], rest[header-1:]
	}
	return rowField{id: id, header: header, payload: payload}, rest, nil
}

func decodeField(c catalog.Column, null bool, payload []byte) (types.Value, error) {
	if null {
		if !c.Type.Nullable() {
			return types.Value{}, fmt.Errorf("the value is NULL, and the column does not allow NULL")
		}
		return types.Null(), nil
	}
	return decodePayload(c.Type, c.MaxFieldID, payload)
}

func decodePayload(t types.Type, maxField types.FieldID, b []byte) (types.Value, error) {
	switch t.Kind() {
	case types.Nominal:
		return decodePayload(t.ValueType(), maxField, b)
	case types.Bool:
		if len(b) != 1 || b[0] > 1 {
			return types.Value{}, fmt.Errorf("the BOOL value is not the byte 00 or 01")
		}
		return types.BoolValue(b[0] == 1), nil
	case types.Int64, types.Timestamp, types.Date, types.Interval:
		n, err := varint(b)
		if err != nil {
			return types.Value{}, fmt.Errorf("the %s value: %w", t.Kind(), err)
		}
		if t.Kind() == types.Int64 {
			return types.Int64Value(n), nil
		}
		return TimeValue(t, n)
	case types.Uint64:
		n, size := uvarint(b)
		if size == 0 || size != len(b) {
			return types.Value{}, fmt.Errorf("the %d bytes of the UINT64 value are not a varint in its shortest form", len(b))
		}
		return types.Uint64Value(n), nil
	case types.Float64:
		if len(b) != 8 {
			return types.Value{}, fmt.Errorf("the FLOAT64 value has %d bytes, not 8", len(b))
		}
		return Float64Value(math.Float64frombits(binary.BigEndian.Uint64(b)))
	case types.Decimal:
		hi, lo, err := decodeInt128(b)
		if err != nil {
			return types.Value{}, fmt.Errorf("the DECIMAL value: %w", err)
		}
		return DecimalValue(t, hi, lo)
	case types.String:
		if !utf8.Valid(b) {
			return types.Value{}, fmt.Errorf("the STRING value is not valid UTF-8")
		}
		return types.StringValue(string(b)), nil
	case types.Bytes:
		return types.BytesValue(string(b)), nil
	case types.UUID:
		if len(b) != 16 {
			return types.Value{}, fmt.Errorf("the UUID value has %d bytes, not 16", len(b))
		}
		return types.UUIDValue([16]byte(b)), nil
	case types.JSON:
		doc, jerr := jsonvalue.Parse(string(b))
		if jerr != nil {
			return types.Value{}, fmt.Errorf("the JSON value: %w", jerr)
		}
		if doc.Text() != string(b) {
			return types.Value{}, fmt.Errorf("the JSON value is not in its text form")
		}
		return types.JSONValue(doc), nil
	case types.Array:
		return decodeArray(t, maxField, b)
	case types.Map:
		return decodeMap(t, maxField, b)
	case types.Struct:
		return decodeStruct(t, maxField, b)
	}
	return types.Value{}, fmt.Errorf("the type %s has no payload", t)
}

func decodeArray(t types.Type, maxField types.FieldID, b []byte) (types.Value, error) {
	n, rest, err := count(b, "elements of the Array")
	if err != nil {
		return types.Value{}, err
	}
	elems := make([]types.Value, n)
	for i := range elems {
		if elems[i], rest, err = sizedPayload(t.Elem(), maxField, rest); err != nil {
			return types.Value{}, fmt.Errorf("the element %d of the Array: %w", i+1, err)
		}
	}
	if len(rest) != 0 {
		return types.Value{}, fmt.Errorf("the Array value has %d bytes after its elements", len(rest))
	}
	return types.ArrayValue(elems), nil
}

func decodeMap(t types.Type, maxField types.FieldID, b []byte) (types.Value, error) {
	n, rest, err := count(b, "entries of the Map")
	if err != nil {
		return types.Value{}, err
	}
	keys, values := make([]types.Value, n), make([]types.Value, n)
	for i := range keys {
		if keys[i], rest, err = sizedPayload(t.Key(), maxField, rest); err != nil {
			return types.Value{}, fmt.Errorf("the key of the entry %d of the Map: %w", i+1, err)
		}
		if i > 0 && types.Compare(keys[i-1], keys[i]) >= 0 {
			return types.Value{}, fmt.Errorf("the key of the entry %d of the Map is not after the key before it", i+1)
		}
		if values[i], rest, err = sizedPayload(t.Value(), maxField, rest); err != nil {
			return types.Value{}, fmt.Errorf("the value of the entry %d of the Map: %w", i+1, err)
		}
	}
	if len(rest) != 0 {
		return types.Value{}, fmt.Errorf("the Map value has %d bytes after its entries", len(rest))
	}
	m, err := types.MapValue(keys, values)
	if err != nil {
		return types.Value{}, fmt.Errorf("the Map value: %s", err.Error())
	}
	return m, nil
}

func decodeStruct(t types.Type, maxField types.FieldID, b []byte) (types.Value, error) {
	fields := t.Fields()
	values := make([]types.Value, len(fields))
	seen := make([]bool, len(fields))
	var last uint64
	for rest := b; len(rest) > 0; {
		id, n := uvarint(rest)
		switch {
		case n == 0:
			return types.Value{}, fmt.Errorf("the field ID at the position %d of the Struct is not a varint in its shortest form", len(b)-len(rest))
		case id == 0 || id > uint64(maxField):
			return types.Value{}, fmt.Errorf("the Struct has the field ID %d, which is not from 1 to the highest field ID %d", id, maxField)
		case id <= last:
			return types.Value{}, fmt.Errorf("the Struct has the field ID %d after the field ID %d", id, last)
		}
		last = id
		i := slices.IndexFunc(fields, func(f types.Field) bool { return uint64(f.ID) == id })
		if i < 0 {
			var err error
			if rest, err = skipSized(rest[n:]); err != nil {
				return types.Value{}, fmt.Errorf("the field ID %d of the Struct: %w", id, err)
			}
			continue
		}
		var err error
		if values[i], rest, err = sizedPayload(fields[i].Type.NonNull(), maxField, rest[n:]); err != nil {
			return types.Value{}, fmt.Errorf("the field %s of the Struct: %w", fields[i].Name, err)
		}
		seen[i] = true
	}
	for i, f := range fields {
		if !seen[i] && !f.Type.Nullable() {
			return types.Value{}, fmt.Errorf("the Struct has no value of the field %s, which does not allow NULL", f.Name)
		}
	}
	return types.StructValue(values), nil
}

func count(b []byte, what string) (int, []byte, error) {
	n, size := uvarint(b)
	if size == 0 {
		return 0, nil, fmt.Errorf("the number of the %s is not a varint in its shortest form", what)
	}
	if n > uint64(len(b)-size) {
		return 0, nil, fmt.Errorf("the number of the %s is %d, more than the %d bytes after it", what, n, len(b)-size)
	}
	return int(n), b[size:], nil
}

func sizedPayload(t types.Type, maxField types.FieldID, b []byte) (types.Value, []byte, error) {
	payload, rest, err := sized(b)
	if err != nil {
		return types.Value{}, nil, err
	}
	v, err := decodePayload(t, maxField, payload)
	return v, rest, err
}

func skipSized(b []byte) ([]byte, error) {
	_, rest, err := sized(b)
	return rest, err
}

func sized(b []byte) (payload, rest []byte, err error) {
	n, size := uvarint(b)
	switch {
	case size == 0:
		return nil, nil, fmt.Errorf("the size of the payload is not a varint in its shortest form")
	case n > uint64(len(b)-size):
		return nil, nil, fmt.Errorf("the payload has %d bytes, and %d bytes follow its size", n, len(b)-size)
	}
	return b[size : size+int(n)], b[size+int(n):], nil
}

func varint(b []byte) (int64, error) {
	v, n := binary.Varint(b)
	if n <= 0 || n != len(b) || n != varintLen(v) {
		return 0, fmt.Errorf("the %d bytes are not a varint in its shortest form", len(b))
	}
	return v, nil
}

func uvarint(b []byte) (v uint64, n int) {
	v, n = binary.Uvarint(b)
	if n <= 0 || n != uvarintLen(v) {
		return 0, 0
	}
	return v, n
}

func uvarintLen(v uint64) int { return (bits.Len64(v|1) + 6) / 7 }
func varintLen(v int64) int   { return uvarintLen(uint64(v)<<1 ^ uint64(v>>63)) }
