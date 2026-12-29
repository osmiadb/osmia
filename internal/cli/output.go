package cli

import (
	"encoding/hex"
	"encoding/json/jsontext"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/wirevalue"
)

// resultWriter writes the results of the statements to the standard output,
// in one of the output formats.
type resultWriter interface {
	// columns starts a result with rows.
	columns(cols []*osmiav1.Column) error
	// queryColumns starts a result with rows produced by stmt so table output
	// can format direct byte-size definition-view setting columns.
	queryColumns(stmt syntax.Statement, cols []*osmiav1.Column) error
	// row writes one row of the result that columns started.
	row(values []*osmiav1.Value) error
	// end ends the result that columns started.
	end() error
	// controlCount writes ControlResponse.count (DROP OUTBOX).
	controlCount(n uint64) error
	// stepCounts writes the counts or label of a row-less StepResult.
	stepCounts(kind opt.Val[statements.Kind], matched, changed opt.Val[uint64]) error
	// done writes that a statement of the CLI, such as COMMIT, ran.
	done(word string) error
}

func newResultWriter(format string, w io.Writer) resultWriter {
	if format == formatJSON {
		return &jsonWriter{w: w}
	}
	return newTableWriter(w, systemviews.IsByteSizeSetting)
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
		v, err := wirevalue.DecodeTyped(values[i], c.typ)
		if err != nil {
			return nil, fmt.Errorf("the value of the column %d of a row is not of its type %s: %w", i+1, c.typ, err)
		}
		out[i] = v
	}
	return out, nil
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

// jsonWriter writes JSON Lines: one JSON object for each row, with a member
// for each column, in the order of the columns. A value is the value of JSON
// that json_object makes of it. A Map whose keys are not STRING is an object
// whose keys are the values of JSON of its keys, as strings. A row-less
// StepResult writes {"matched_count":M,"changed_count":C} when the statement
// has counts, or {} when it has none. A Control statement with a count writes
// {"count":N}. It writes nothing for a statement of the CLI. The key of each
// member is the one that jsonKeys gives the column.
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

func (j *jsonWriter) queryColumns(_ syntax.Statement, cols []*osmiav1.Column) error {
	return j.columns(cols)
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

func (j *jsonWriter) controlCount(n uint64) error {
	_, err := fmt.Fprintf(j.w, "{\"count\":%d}\n", n)
	return err
}

func (j *jsonWriter) stepCounts(_ opt.Val[statements.Kind], matched, changed opt.Val[uint64]) error {
	m, hasMatched := matched.Get()
	c, hasChanged := changed.Get()
	if hasMatched || hasChanged {
		_, err := fmt.Fprintf(j.w, "{\"matched_count\":%d,\"changed_count\":%d}\n", m, c)
		return err
	}
	_, err := io.WriteString(j.w, "{}\n")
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
	switch v.Kind() {
	case types.Bytes:
		return "x'" + hex.EncodeToString([]byte(v.AsBytes())) + "'"
	case types.Array, types.Struct, types.Map:
		return string(cast.AppendJSON(nil, v, t))
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.UUID, types.Timestamp, types.Date, types.Interval,
		types.JSON, types.Nominal:
		return cast.Format(v, t)
	}
	return cast.Format(v, t)
}

var byteSizeUnits = [...]struct {
	size   uint64
	suffix string
}{
	{1 << 40, "TiB"},
	{1 << 30, "GiB"},
	{1 << 20, "MiB"},
	{1 << 10, "KiB"},
}

// formatByteSize renders v using the largest exact power-of-1024 unit in
// {TiB, GiB, MiB, KiB, B} that divides v without remainder.
func formatByteSize(v uint64) string {
	if v == 0 {
		return "0B"
	}
	for _, unit := range byteSizeUnits {
		if v%unit.size == 0 {
			return strconv.FormatUint(v/unit.size, 10) + unit.suffix
		}
	}
	return strconv.FormatUint(v, 10) + "B"
}

// classifyByteSizeColumns marks output columns of a single non-set-op,
// non-GROUP BY SELECT from one system.<view> table that project a byte-size
// setting column via *, <qual>.*, or a direct ColumnRef (with or without AS).
// Classification runs once per result in O(columns).
func classifyByteSizeColumns(stmt syntax.Statement, cols []*osmiav1.Column, lookup func(systemviews.View, string) bool) []bool {
	if stmt == nil || len(cols) == 0 {
		return nil
	}
	q, ok := stmt.(*syntax.Query)
	if !ok || len(q.With) != 0 || len(q.Unions) != 0 || len(q.Selects) != 1 {
		return nil
	}
	sel := q.Selects[0]
	if sel.From == nil || sel.From.Unnest != nil || len(sel.GroupBy) != 0 || sel.Fill != nil || sel.Having != nil {
		return nil
	}
	tn, ok := sel.From.First.(*syntax.TableName)
	if !ok || tn.Name == nil || tn.Name.Schema == nil || tn.Name.Name == nil || tn.Name.Schema.Name != "system" {
		return nil
	}
	view, ok := systemviews.Lookup(tn.Name.Name.Name)
	if !ok {
		return nil
	}
	matchesQualifier := func(obj *syntax.ObjectName) bool {
		if obj == nil || obj.Name == nil {
			return false
		}
		if tn.Alias != nil {
			return obj.Schema == nil && obj.Name.Name == tn.Alias.Name
		}
		if obj.Schema == nil {
			return obj.Name.Name == view.Name()
		}
		return obj.Schema.Name == "system" && obj.Name.Name == view.Name()
	}
	matchesRef := func(ref *syntax.ColumnRef) (string, bool) {
		switch len(ref.Parts) {
		case 1:
			return ref.Parts[0].Name, true
		case 2:
			if tn.Alias != nil {
				if ref.Parts[0].Name != tn.Alias.Name {
					return "", false
				}
			} else if ref.Parts[0].Name != view.Name() {
				return "", false
			}
			return ref.Parts[1].Name, true
		case 3:
			if tn.Alias != nil || ref.Parts[0].Name != "system" || ref.Parts[1].Name != view.Name() {
				return "", false
			}
			return ref.Parts[2].Name, true
		default:
			return "", false
		}
	}
	out := make([]bool, len(cols))
	idx := 0
	var viewCols []systemviews.Column
	for _, item := range sel.Items {
		if item.Star {
			if item.Table != nil && !matchesQualifier(item.Table) {
				return nil
			}
			if viewCols == nil {
				viewCols = view.Columns()
			}
			if idx+len(viewCols) > len(cols) {
				return nil
			}
			for _, vc := range viewCols {
				if cols[idx].GetName() != vc.Name() {
					return nil
				}
				out[idx] = lookup(view, vc.Name())
				idx++
			}
			continue
		}
		if idx >= len(cols) {
			return nil
		}
		if ref, ok := item.Expr.(*syntax.ColumnRef); ok {
			if sourceCol, ok := matchesRef(ref); ok {
				out[idx] = lookup(view, sourceCol)
			}
		}
		idx++
	}
	if idx != len(cols) {
		return nil
	}
	return out
}

// tableWriter writes a table for a person. It holds the rows of a result
// until the end, to know the width of each column.
type tableWriter struct {
	w              io.Writer
	types          []column
	cols           []string
	byteSize       []bool
	rows           [][]string
	lookupByteSize func(systemviews.View, string) bool
}

func newTableWriter(w io.Writer, lookupByteSize func(systemviews.View, string) bool) *tableWriter {
	return &tableWriter{
		w:              w,
		lookupByteSize: lookupByteSize,
	}
}

func (t *tableWriter) columns(cols []*osmiav1.Column) error {
	return t.setColumns(cols, nil)
}

func (t *tableWriter) queryColumns(stmt syntax.Statement, cols []*osmiav1.Column) error {
	return t.setColumns(cols, stmt)
}

func (t *tableWriter) setColumns(cols []*osmiav1.Column, stmt syntax.Statement) error {
	var err error
	if t.types, err = resultColumns(cols); err != nil {
		return err
	}
	t.cols = make([]string, len(cols))
	for i, c := range t.types {
		t.cols[i] = c.name
	}
	if stmt != nil {
		t.byteSize = classifyByteSizeColumns(stmt, cols, t.lookupByteSize)
	} else {
		t.byteSize = nil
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
		if i < len(t.byteSize) && t.byteSize[i] && !v.IsNull() && v.Kind() == types.Uint64 {
			cells[i] = formatByteSize(v.AsUint64())
			continue
		}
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

func (t *tableWriter) controlCount(n uint64) error {
	_, err := fmt.Fprintf(t.w, "count %d\n", n)
	return err
}

func (t *tableWriter) stepCounts(kind opt.Val[statements.Kind], matched, changed opt.Val[uint64]) error {
	m, hasMatched := matched.Get()
	c, hasChanged := changed.Get()
	k, hasKind := kind.Get()
	switch {
	case hasMatched:
		_, err := fmt.Fprintf(t.w, "matched %d, changed %d\n", m, c)
		return err
	case hasChanged:
		_, err := fmt.Fprintf(t.w, "changed %d\n", c)
		return err
	case hasKind:
		_, err := fmt.Fprintln(t.w, k.Name())
		return err
	default:
		_, err := io.WriteString(t.w, "OK\n")
		return err
	}
}

func (t *tableWriter) done(word string) error {
	_, err := fmt.Fprintln(t.w, word)
	return err
}
