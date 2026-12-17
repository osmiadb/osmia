package cli

import (
	"encoding/hex"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// resultWriter writes the results of the statements to the standard output,
// in one of the output formats.
type resultWriter interface {
	// columns starts a result with rows.
	columns(cols []*osmiav1.Column) error
	// row writes one row of the result that columns started.
	row(values []*osmiav1.Value) error
	// end ends the result that columns started.
	end() error
	// count writes the count of a statement that returns no rows.
	count(n uint64) error
	// done writes that a statement of the CLI, such as COMMIT, ran.
	done(word string) error
}

func newResultWriter(format string, w io.Writer) resultWriter {
	if format == formatJSON {
		return &jsonWriter{w: w}
	}
	return &tableWriter{w: w}
}

// column is a column of a result: its name and its type.
type column struct {
	name string
	typ  types.Type
}

// resultColumns returns the columns of a result with the types that their
// names in Column.type give. It fails when a name is not a type of the DB.
func resultColumns(cols []*osmiav1.Column) ([]column, error) {
	out := make([]column, len(cols))
	for i, c := range cols {
		t, err := bind.ParseType(c.GetType())
		if err != nil {
			return nil, fmt.Errorf("the column %d of the result has the type %q, which osmia sql does not know: %w", i+1, c.GetType(), err)
		}
		out[i] = column{name: c.GetName(), typ: t}
	}
	return out, nil
}

// rowValues returns the values of a row of the columns cols. It fails when
// the row does not have a value of the type of each column.
func rowValues(cols []column, values []*osmiav1.Value) ([]types.Value, error) {
	if len(values) != len(cols) {
		return nil, fmt.Errorf("a row of the result has %d values for %d columns", len(values), len(cols))
	}
	out := make([]types.Value, len(cols))
	for i, c := range cols {
		v, err := valueOf(values[i], c.typ)
		if err != nil {
			return nil, fmt.Errorf("the value of the column %d of a row is not of its type %s: %w", i+1, c.typ, err)
		}
		out[i] = v
	}
	return out, nil
}

// valueOf returns v as a value of the type t. It fails when v is not a value
// of t.
func valueOf(v *osmiav1.Value, t types.Type) (types.Value, error) {
	if _, null := v.GetKind().(*osmiav1.Value_Null); null {
		return types.Null(), nil
	}
	switch k := v.GetKind().(type) {
	case *osmiav1.Value_BoolValue:
		if err := ofKind(types.Bool, t); err != nil {
			return types.Value{}, err
		}
		return types.BoolValue(k.BoolValue), nil
	case *osmiav1.Value_Int64Value:
		if err := ofKind(types.Int64, t); err != nil {
			return types.Value{}, err
		}
		return types.Int64Value(k.Int64Value), nil
	case *osmiav1.Value_Uint64Value:
		if err := ofKind(types.Uint64, t); err != nil {
			return types.Value{}, err
		}
		return types.Uint64Value(k.Uint64Value), nil
	case *osmiav1.Value_Float64Value:
		if err := ofKind(types.Float64, t); err != nil {
			return types.Value{}, err
		}
		f, err := numeric.Float64(k.Float64Value)
		if err != nil {
			return types.Value{}, err
		}
		return types.Float64Value(f), nil
	case *osmiav1.Value_DecimalValue:
		if err := ofKind(types.Decimal, t); err != nil {
			return types.Value{}, err
		}
		d, err := decimal.Parse(k.DecimalValue)
		if err != nil {
			return types.Value{}, err
		}
		if vt := t.ValueType(); vt.Kind() == types.Decimal && !d.FitsIn(vt.Precision(), vt.Scale()) {
			return types.Value{}, errors.New("the DECIMAL does not fit its type")
		}
		return types.DecimalValue(d), nil
	case *osmiav1.Value_StringValue:
		if err := ofKind(types.String, t); err != nil {
			return types.Value{}, err
		}
		return types.StringValue(k.StringValue), nil
	case *osmiav1.Value_BytesValue:
		if err := ofKind(types.Bytes, t); err != nil {
			return types.Value{}, err
		}
		return types.BytesValue(string(k.BytesValue)), nil
	case *osmiav1.Value_UuidValue:
		if err := ofKind(types.UUID, t); err != nil {
			return types.Value{}, err
		}
		u, err := uuidvalue.Parse(k.UuidValue)
		if err != nil {
			return types.Value{}, err
		}
		return types.UUIDValue(u), nil
	case *osmiav1.Value_TimestampValue:
		if err := ofKind(types.Timestamp, t); err != nil {
			return types.Value{}, err
		}
		ts, err := timeval.TimestampFromUnix(k.TimestampValue.GetSeconds(), k.TimestampValue.GetNanos())
		if err != nil {
			return types.Value{}, err
		}
		return types.TimestampValue(ts), nil
	case *osmiav1.Value_DateValue:
		if err := ofKind(types.Date, t); err != nil {
			return types.Value{}, err
		}
		d, err := timeval.DateFromCivil(int64(k.DateValue.GetYear()), int64(k.DateValue.GetMonth()), int64(k.DateValue.GetDay()))
		if err != nil {
			return types.Value{}, err
		}
		return types.DateValue(d), nil
	case *osmiav1.Value_IntervalValue:
		if err := ofKind(types.Interval, t); err != nil {
			return types.Value{}, err
		}
		iv, ok := interval(k.IntervalValue.GetSeconds(), k.IntervalValue.GetNanos())
		if !ok {
			return types.Value{}, errors.New("the INTERVAL is not whole microseconds inside the range of INTERVAL")
		}
		return types.IntervalValue(iv), nil
	case *osmiav1.Value_JsonValue:
		if err := ofKind(types.JSON, t); err != nil {
			return types.Value{}, err
		}
		text, err := jsonvalue.Parse(k.JsonValue)
		if err != nil {
			return types.Value{}, err
		}
		return types.JSONValue(text), nil
	case *osmiav1.Value_ArrayValue:
		if err := ofKind(types.Array, t); err != nil {
			return types.Value{}, err
		}
		elems := make([]types.Value, len(k.ArrayValue.GetValues()))
		for i, e := range k.ArrayValue.GetValues() {
			x, err := valueOf(e, t.Elem())
			if err != nil {
				return types.Value{}, fmt.Errorf("the element %d: %w", i+1, err)
			}
			elems[i] = x
		}
		return types.ArrayValue(elems), nil
	case *osmiav1.Value_StructValue:
		if err := ofKind(types.Struct, t); err != nil {
			return types.Value{}, err
		}
		fs := k.StructValue.GetFields()
		if len(fs) != len(t.Fields()) {
			return types.Value{}, fmt.Errorf("the Struct has %d fields, and its type %d", len(fs), len(t.Fields()))
		}
		fields := make([]types.Value, len(fs))
		for i, f := range fs {
			x, err := valueOf(f, t.Fields()[i].Type)
			if err != nil {
				return types.Value{}, fmt.Errorf("the field %d: %w", i+1, err)
			}
			fields[i] = x
		}
		return types.StructValue(fields), nil
	case *osmiav1.Value_MapValue:
		if err := ofKind(types.Map, t); err != nil {
			return types.Value{}, err
		}
		entries := k.MapValue.GetEntries()
		keys, values := make([]types.Value, len(entries)), make([]types.Value, len(entries))
		for i, e := range entries {
			var err error
			if keys[i], err = valueOf(e.GetKey(), t.Key()); err != nil {
				return types.Value{}, fmt.Errorf("the key of the entry %d: %w", i+1, err)
			}
			if values[i], err = valueOf(e.GetValue(), t.Value()); err != nil {
				return types.Value{}, fmt.Errorf("the value of the entry %d: %w", i+1, err)
			}
		}
		return types.MapValue(keys, values)
	}
	return types.Value{}, errors.New("it has no kind that osmia sql knows")
}

// valueType returns the type of the value v of the type t: for an unresolved
// Nominal type, whose type in a result has no underlying base type, the type
// that v gives, and t for the other types.
func valueType(v types.Value, t types.Type) types.Type {
	if t.Kind() == types.Nominal {
		if base, ok := t.BaseType(); ok {
			return base
		}
		vt, err := types.TypeOf(v)
		if err != nil {
			return t
		}
		return vt
	}
	return t
}

// ofKind fails when the type t does not have the kind k of a value. An
// unresolved Nominal type takes a value of any ordered scalar kind.
func ofKind(k types.Kind, t types.Type) error {
	if t.Kind() == types.Nominal {
		if base, ok := t.BaseType(); ok {
			t = base
		} else if k.Ordered() {
			return nil
		}
	}
	if t.Kind() != k {
		return fmt.Errorf("it is a value of %s", k)
	}
	return nil
}

// interval returns the INTERVAL of a duration of Protobuf with sec seconds
// and nanos nanoseconds, and true. It returns false when the duration is not
// whole microseconds inside the range of INTERVAL.
func interval(sec int64, nanos int32) (timeval.Interval, bool) {
	const maxSec = timeval.MaxIntervalMicros / 1e6
	if nanos%1000 != 0 || sec > maxSec || sec < -maxSec {
		return timeval.Interval{}, false
	}
	return timeval.IntervalFromMicros(sec*1e6 + int64(nanos)/1000)
}

// jsonWriter writes JSON Lines: one JSON object for each row, with a member
// for each column, in the order of the columns. A value is the value of JSON
// that json_object makes of it. A Map whose keys are not STRING is an object
// whose keys are the values of JSON of its keys, as strings. A statement that
// returns no rows writes one object with the member "count". It writes
// nothing for a statement of the CLI. The key of each member is the one
// that jsonKeys gives the column.
type jsonWriter struct {
	w    io.Writer
	cols []column
	keys []string
}

func (j *jsonWriter) columns(cols []*osmiav1.Column) error {
	var err error
	if j.cols, err = resultColumns(cols); err != nil {
		return err
	}
	j.keys = jsonKeys(j.cols)
	return nil
}

// jsonKeys returns the key of each of the columns cols in an object of
// --format json, so that no two columns have the same key. A column whose
// name is not empty, and that no column before it has, takes its name. Each
// other column, in their order, takes its name with "_" and its position
// from 1, and adds them again while another column has that key. Thus the
// columns of SELECT id, id, count(*) take the keys id, id_2, and _3.
func jsonKeys(cols []column) []string {
	keys := make([]string, len(cols))
	used := make(map[string]bool, len(cols))
	for i, c := range cols {
		if c.name != "" && !used[c.name] {
			keys[i] = c.name
			used[c.name] = true
		}
	}
	for i, c := range cols {
		if keys[i] != "" {
			continue
		}
		suffix := "_" + strconv.Itoa(i+1)
		k := c.name + suffix
		for used[k] {
			k += suffix
		}
		keys[i] = k
		used[k] = true
	}
	return keys
}

func (j *jsonWriter) row(values []*osmiav1.Value) error {
	vs, err := rowValues(j.cols, values)
	if err != nil {
		return err
	}
	b := []byte{'{'}
	for i, c := range j.cols {
		if i > 0 {
			b = append(b, ',')
		}
		b, err = jsontext.AppendQuote(b, j.keys[i])
		if err != nil {
			return fmt.Errorf("the name of the column %d is not valid UTF-8", i+1)
		}
		b = append(b, ':')
		b = cast.AppendJSON(b, vs[i], valueType(vs[i], c.typ))
	}
	b = append(b, "}\n"...)
	_, err = j.w.Write(b)
	return err
}

func (j *jsonWriter) end() error { return nil }

func (j *jsonWriter) count(n uint64) error {
	_, err := fmt.Fprintf(j.w, "{\"count\":%d}\n", n)
	return err
}

func (j *jsonWriter) done(string) error { return nil }

// writeRowErrors writes to w the errors of the input rows that ON ROW ERROR
// SKIP skipped, one line for each, in their order. With the format json, a
// line is a JSON object with the members row_index, reason, message, and
// metadata, whose members are in the byte order of their keys. With the
// format table, a line is "row <row_index>: <reason>: <message>", and
// " (<key>=<value>, ...)" in the byte order of the keys when the metadata is
// not empty. oneLine keeps the line breaks and tabs of the text on the line.
func writeRowErrors(w io.Writer, format string, errs []*osmiav1.RowError) error {
	var b []byte
	for _, re := range errs {
		var err error
		if format == formatJSON {
			b, err = appendRowErrorJSON(b[:0], re)
		} else {
			b = appendRowErrorText(b[:0], re)
		}
		if err != nil {
			return err
		}
		if _, err := w.Write(b); err != nil {
			return err
		}
	}
	return nil
}

func appendRowErrorJSON(b []byte, re *osmiav1.RowError) ([]byte, error) {
	b = append(b, `{"row_index":`...)
	b = strconv.AppendUint(b, uint64(re.GetRowIndex()), 10)
	quote := func(key, s string) error {
		b = append(b, key...)
		var err error
		if b, err = jsontext.AppendQuote(b, s); err != nil {
			return fmt.Errorf("the error of the input row %d is not valid UTF-8", re.GetRowIndex())
		}
		return nil
	}
	if err := quote(`,"reason":`, re.GetReason()); err != nil {
		return nil, err
	}
	if err := quote(`,"message":`, re.GetMessage()); err != nil {
		return nil, err
	}
	b = append(b, `,"metadata":{`...)
	md := re.GetMetadata()
	for i, k := range slices.Sorted(maps.Keys(md)) {
		sep := ","
		if i == 0 {
			sep = ""
		}
		if err := quote(sep, k); err != nil {
			return nil, err
		}
		if err := quote(":", md[k]); err != nil {
			return nil, err
		}
	}
	return append(b, "}}\n"...), nil
}

func appendRowErrorText(b []byte, re *osmiav1.RowError) []byte {
	b = append(b, "row "...)
	b = strconv.AppendUint(b, uint64(re.GetRowIndex()), 10)
	b = append(b, ": "...)
	b = append(b, oneLine(re.GetReason())...)
	b = append(b, ": "...)
	b = append(b, oneLine(re.GetMessage())...)
	b = appendMetadata(b, re.GetMetadata())
	return append(b, '\n')
}

// appendMetadata appends the metadata md of an error, in the order of its
// keys, each entry on one line, as " (k1=v1, k2=v2)", or nothing when md is
// empty.
func appendMetadata(b []byte, md map[string]string) []byte {
	for i, k := range slices.Sorted(maps.Keys(md)) {
		if i == 0 {
			b = append(b, " ("...)
		} else {
			b = append(b, ", "...)
		}
		b = append(b, oneLine(k)...)
		b = append(b, '=')
		b = append(b, oneLine(md[k])...)
	}
	if len(md) > 0 {
		b = append(b, ')')
	}
	return b
}

// text returns v, a value of the type t, as text for a person: NULL, the
// text form of its type, x” with the hexadecimal digits of a BYTES, and the
// value of JSON of an Array, a Struct, or a Map, as --format json writes it.
func text(v types.Value, t types.Type) string {
	if v.IsNull() {
		return "NULL"
	}
	t = valueType(v, t)
	// The other kinds have a text form.
	//exhaustive:ignore
	switch v.Kind() {
	case types.Bytes:
		return "x'" + hex.EncodeToString([]byte(v.AsBytes())) + "'"
	case types.Array, types.Struct, types.Map:
		return string(cast.AppendJSON(nil, v, t))
	}
	return cast.Format(v, t)
}

// tableWriter writes a table for a person. It holds the rows of a result
// until the end, to know the width of each column.
type tableWriter struct {
	w     io.Writer
	types []column
	cols  []string
	rows  [][]string
}

func (t *tableWriter) columns(cols []*osmiav1.Column) error {
	var err error
	if t.types, err = resultColumns(cols); err != nil {
		return err
	}
	t.cols = make([]string, len(cols))
	for i, c := range t.types {
		t.cols[i] = c.name
	}
	t.rows = nil
	return nil
}

func (t *tableWriter) row(values []*osmiav1.Value) error {
	vs, err := rowValues(t.types, values)
	if err != nil {
		return err
	}
	cells := make([]string, len(vs))
	for i, v := range vs {
		cells[i] = oneLine(text(v, t.types[i].typ))
	}
	t.rows = append(t.rows, cells)
	return nil
}

// oneLine replaces the line breaks and tabs of a cell, so that the cell does
// not break the table.
func oneLine(s string) string {
	return strings.NewReplacer("\r", `\r`, "\n", `\n`, "\t", `\t`).Replace(s)
}

func (t *tableWriter) end() error {
	widths := make([]int, len(t.cols))
	for i, c := range t.cols {
		widths[i] = utf8.RuneCountInString(c)
	}
	for _, r := range t.rows {
		for i, c := range r {
			widths[i] = max(widths[i], utf8.RuneCountInString(c))
		}
	}
	var b strings.Builder
	line := func(cells []string) {
		for i, c := range cells {
			if i > 0 {
				b.WriteString(" | ")
			}
			b.WriteString(c)
			if i < len(cells)-1 {
				b.WriteString(strings.Repeat(" ", widths[i]-utf8.RuneCountInString(c)))
			}
		}
		b.WriteByte('\n')
	}
	line(t.cols)
	for i, w := range widths {
		if i > 0 {
			b.WriteString("-+-")
		}
		b.WriteString(strings.Repeat("-", w))
	}
	b.WriteByte('\n')
	for _, r := range t.rows {
		line(r)
	}
	unit := "rows"
	if len(t.rows) == 1 {
		unit = "row"
	}
	fmt.Fprintf(&b, "(%d %s)\n", len(t.rows), unit)
	t.rows = nil
	_, err := io.WriteString(t.w, b.String())
	return err
}

func (t *tableWriter) count(n uint64) error {
	_, err := fmt.Fprintf(t.w, "count %d\n", n)
	return err
}

func (t *tableWriter) done(word string) error {
	_, err := fmt.Fprintln(t.w, word)
	return err
}
