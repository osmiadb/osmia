package bind

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// wide returns the table with the object ID 7 and a column of each of these
// types:
//
//	id INT64, u UINT64, d DECIMAL(12, 2), f FLOAT64, s STRING, b BYTES,
//	uu UUID, ts TIMESTAMP, tz TIMESTAMP, dt DATE, iv INTERVAL,
//	j JSON, a Array(DECIMAL(12, 2)),
//	r Nullable(Struct(x INT64, y Nullable(STRING))),
//	m Map(STRING, Array(INT64)), PRIMARY KEY (id)
func wide(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range []struct{ name, typ string }{
		{"id", "INT64"}, {"u", "UINT64"}, {"d", "DECIMAL(12, 2)"}, {"f", "FLOAT64"}, {"s", "STRING"}, {"b", "BYTES"},
		{"uu", "UUID"}, {"ts", "TIMESTAMP"}, {"tz", "TIMESTAMP"}, {"dt", "DATE"}, {"iv", "INTERVAL"},
		{"j", "JSON"}, {"a", "Array(DECIMAL(12, 2))"}, {"r", "Nullable(Struct(x INT64, y Nullable(STRING)))"},
		{"m", "Map(STRING, Array(INT64))"},
	} {
		typ, err := createType(t, c.typ)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddColumn(c.name, typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// outcome is the type and the text of the value of an expression, or the
// reason of its failure, in bind or in its evaluation.
type outcome struct {
	typ, value string
	reason     reasons.Error
}

// textOf returns the text of the value v of the type t: its text form, the
// text of its value of JSON for an Array, a Struct, and a Map, the bytes in
// hexadecimal, and NULL.
func textOf(t *testing.T, v types.Value, typ types.Type) string {
	t.Helper()
	switch {
	case v.IsNull():
		return "NULL"
	case v.Kind() == types.Bytes:
		return "x'" + hex.EncodeToString([]byte(v.AsBytes())) + "'"
	case v.Kind() == types.Map && typ.Key().Kind() != types.String:
		// A Map with keys other than STRING has no value of JSON.
		var b strings.Builder
		b.WriteByte('{')
		for i := range v.Entries() {
			if i > 0 {
				b.WriteByte(',')
			}
			key, value := v.Entry(i)
			b.WriteString(textOf(t, key, typ.Key()) + "=>" + textOf(t, value, typ.Value()))
		}
		b.WriteByte('}')
		return b.String()
	case v.Kind() == types.Array || v.Kind() == types.Map || v.Kind() == types.Struct:
		doc, err := cast.ToJSON(v, typ)
		if err != nil {
			t.Fatal(err)
		}
		return doc.Text()
	}
	return cast.Format(v, typ)
}

// evalOf returns the outcome of x, an expression that reads no column, or
// of err, the failure of its bind.
func evalOf(t *testing.T, x *Expr, err error) outcome {
	t.Helper()
	if err != nil {
		return outcome{reason: reasonOf(err)}
	}
	v, err := x.Eval(nil, &Env{Work: unlimited{}})
	if err != nil {
		return outcome{typ: x.typ.String(), reason: reasonOf(err)}
	}
	return outcome{typ: x.typ.String(), value: textOf(t, v, x.typ)}
}

// selected returns the outcome of the only item of SELECT <expr>.
func selected(t *testing.T, expr string) outcome {
	t.Helper()
	var n int
	cat := oneTable{t: items(t), reads: &n}
	s, err := bindIn(t, "SELECT "+expr, cat, cat)
	if err != nil {
		return outcome{reason: reasonOf(err)}
	}
	return evalOf(t, s.(*Select).Items[0], nil)
}

// A literal has the type of its form where its place expects no type: a
// number INT64, DECIMAL with the digits that it writes, or FLOAT64, a
// string STRING, X'...' BYTES, and a typed literal its type. ARRAY[...],
// STRUCT(...), and MAP[...] have the types of their parts. A value out of
// the range of the type fails with VALUE_OUT_OF_RANGE, and a text out of
// the form of the type with INVALID_VALUE.
func TestALiteralHasTheTypeOfItsForm(t *testing.T) {
	invalid, outOfRange, mismatch := reasons.InvalidValue, reasons.ValueOutOfRange, reasons.TypeMismatch
	for _, c := range []struct {
		expr string
		want outcome
	}{
		{"42", outcome{typ: "INT64", value: "42"}},
		{"-9223372036854775808", outcome{typ: "INT64", value: "-9223372036854775808"}},
		{"9223372036854775808", outcome{reason: outOfRange}},
		{"1.50", outcome{typ: "DECIMAL(3, 2)", value: "1.50"}},
		{"-007.5", outcome{typ: "DECIMAL(2, 1)", value: "-7.5"}},
		{".5", outcome{typ: "DECIMAL(1, 1)", value: "0.5"}},
		{"5.", outcome{typ: "DECIMAL(1, 0)", value: "5"}},
		{"0.000", outcome{typ: "DECIMAL(3, 3)", value: "0.000"}},
		{"1." + strings.Repeat("0", 37), outcome{typ: "DECIMAL(38, 37)", value: "1." + strings.Repeat("0", 37)}},
		{"1." + strings.Repeat("0", 38), outcome{reason: outOfRange}},
		{strings.Repeat("9", 39) + ".", outcome{reason: outOfRange}},
		{"1.5e2", outcome{typ: "FLOAT64", value: "150"}},
		{"-0e0", outcome{typ: "FLOAT64", value: "0"}},
		{"1e400", outcome{reason: outOfRange}},
		{"1e-400", outcome{typ: "FLOAT64", value: "0"}},
		{"'it''s'", outcome{typ: "STRING", value: "it's"}},
		{"X'DEADbeef'", outcome{typ: "BYTES", value: "x'deadbeef'"}},
		{"X''", outcome{typ: "BYTES", value: "x''"}},
		{"X'abc'", outcome{reason: invalid}},
		{"X'zz'", outcome{reason: invalid}},
		{"TRUE", outcome{typ: "BOOL", value: "true"}},
		{"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", outcome{typ: "UUID", value: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
		{"UUID '0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091'", outcome{typ: "UUID", value: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
		{"UUID '0193a4b27c1e7d3f9a2b4c5d6e7f8091'", outcome{reason: invalid}},
		{"TIMESTAMP '2026-01-15T09:00:00+09:00'", outcome{typ: "TIMESTAMP", value: "2026-01-15T00:00:00.000000Z"}},
		{"TIMESTAMP '2026-01-15T09:00:00'", outcome{reason: invalid}},
		{"TIMESTAMP '10000-01-01T00:00:00Z'", outcome{reason: invalid}},
		{"TIMESTAMP '0000-12-31T23:59:59Z'", outcome{reason: outOfRange}},
		{"DATE '2026-01-15'", outcome{typ: "DATE", value: "2026-01-15"}},
		{"DATE '2026-02-30'", outcome{reason: invalid}},
		{"INTERVAL '1 day 2 hours'", outcome{typ: "INTERVAL", value: "1d2h"}},
		{"INTERVAL '3652500 days'", outcome{typ: "INTERVAL", value: "3652500d"}},
		{"INTERVAL '3652500 days 1 microsecond'", outcome{reason: outOfRange}},
		{"INTERVAL '-3652500 days -1 microsecond'", outcome{reason: outOfRange}},
		{"0s", outcome{typ: "INTERVAL", value: "0s"}},
		{"100us", outcome{typ: "INTERVAL", value: "100us"}},
		{"500ms", outcome{typ: "INTERVAL", value: "500ms"}},
		{"30s", outcome{typ: "INTERVAL", value: "30s"}},
		{"1h30m", outcome{typ: "INTERVAL", value: "1h30m"}},
		{"14d", outcome{typ: "INTERVAL", value: "14d"}},
		{"1.5s", outcome{typ: "INTERVAL", value: "1s500ms"}},
		{"1m0.5s", outcome{typ: "INTERVAL", value: "1m500ms"}},
		{"-1h30m", outcome{typ: "INTERVAL", value: "-1h30m"}},
		{"315576000000s", outcome{typ: "INTERVAL", value: "3652500d"}},
		{"-315576000000s", outcome{typ: "INTERVAL", value: "-3652500d"}},
		{"315576000001s", outcome{reason: outOfRange}},
		{"-315576000001s", outcome{reason: outOfRange}},
		{"0.1us", outcome{reason: invalid}},
		{"0.0000001s", outcome{reason: invalid}},
		{"0B", outcome{typ: "INT64", value: "0"}},
		{"1.0B", outcome{typ: "INT64", value: "1"}},
		{"512B", outcome{typ: "INT64", value: "512"}},
		{"1.5" + strings.Repeat("0", 40) + "KiB", outcome{typ: "INT64", value: "1536"}},
		{"64KiB", outcome{typ: "INT64", value: "65536"}},
		{"64MiB", outcome{typ: "INT64", value: "67108864"}},
		{"4GiB", outcome{typ: "INT64", value: "4294967296"}},
		{"1.5GiB", outcome{typ: "INT64", value: "1610612736"}},
		{"1TiB", outcome{typ: "INT64", value: "1099511627776"}},
		{"-64KiB", outcome{typ: "INT64", value: "-65536"}},
		{"8388607TiB", outcome{typ: "INT64", value: "9223370937343148032"}},
		{"8388608TiB", outcome{reason: outOfRange}},
		{"-8388608TiB", outcome{typ: "INT64", value: "-9223372036854775808"}},
		{"0.5B", outcome{reason: invalid}},
		{"0.3KiB", outcome{reason: invalid}},
		{"JSON '{ \"b\": 1.10, \"a\": 1 }'", outcome{typ: "JSON", value: `{"a":1,"b":1.10}`}},
		{"JSON '{\"a\":'", outcome{reason: invalid}},
		{"ARRAY[1, 2]", outcome{typ: "Array(INT64)", value: "[1,2]"}},
		{"ARRAY[1.5, 22.25]", outcome{typ: "Array(DECIMAL(4, 2))", value: "[1.50,22.25]"}},
		{"ARRAY[TIMESTAMP '2026-01-15T09:00:00Z']", outcome{typ: "Array(TIMESTAMP)", value: `["2026-01-15T09:00:00.000000Z"]`}},
		{"ARRAY[1, NULL]", outcome{typ: "Array(INT64)", reason: invalid}},
		{"ARRAY[]", outcome{reason: mismatch}},
		{"ARRAY[NULL]", outcome{reason: mismatch}},
		{"ARRAY[1, 'a']", outcome{reason: mismatch}},
		{"ARRAY[1, 1.5]", outcome{reason: mismatch}},
		{"ARRAY[ARRAY[1]]", outcome{reason: mismatch}},
		{"ARRAY[JSON '1']", outcome{reason: mismatch}},
		{"STRUCT(1 AS id, 'x' AS name)", outcome{typ: "Struct(id INT64, name STRING)", value: `{"id":1,"name":"x"}`}},
		{"STRUCT(STRUCT(1.5 AS p) AS q, ARRAY[X'00'] AS \"order\")", outcome{typ: `Struct(q Struct(p DECIMAL(2, 1)), "order" Array(BYTES))`, value: `{"order":["AA=="],"q":{"p":1.5}}`}},
		{"STRUCT(1, 'x')", outcome{reason: mismatch}},
		{"STRUCT(NULL AS a)", outcome{reason: mismatch}},
		{"STRUCT(1 AS a, 2 AS a)", outcome{reason: reasons.InvalidRequest}},
		{"STRUCT(1 AS \"A\")", outcome{reason: invalid}},
		{"MAP['b' => 1, 'a' => 2]", outcome{typ: "Map(STRING, INT64)", value: `{"a":2,"b":1}`}},
		{"MAP[2 => 'x', 1 => 'y']", outcome{typ: "Map(INT64, STRING)", value: "{1=>y,2=>x}"}},
		{"MAP['a' => 1, 'a' => 2]", outcome{typ: "Map(STRING, INT64)", reason: invalid}},
		{"MAP['a' => 1, 'b' => NULL]", outcome{typ: "Map(STRING, INT64)", reason: invalid}},
		{"MAP[]", outcome{reason: mismatch}},
		{"MAP['a' => NULL]", outcome{reason: mismatch}},
		{"MAP[JSON '1' => 1]", outcome{reason: mismatch}},
		{"MAP['a' => 1, 1 => 1]", outcome{reason: mismatch}},
		{"NULL", outcome{reason: mismatch}},
	} {
		if got := selected(t, c.expr); got != c.want {
			t.Errorf("SELECT %s = %+v, want %+v", c.expr, got, c.want)
		}
	}
}

// insertOutcome returns the outcome of the value expr that an INSERT
// writes to the column col of the table wide.
func insertOutcome(t *testing.T, col, expr string) outcome {
	t.Helper()
	var n int
	cat := oneTable{t: wide(t), reads: &n}
	sql, pos := "INSERT INTO t (id, "+col+") VALUES (1, "+expr+")", 1
	if col == "id" {
		sql, pos = "INSERT INTO t (id) VALUES ("+expr+")", 0
	}
	s, err := bindIn(t, sql, cat, cat)
	if err != nil {
		return outcome{reason: reasonOf(err)}
	}
	ins := s.(*Insert)
	x := ins.Rows[0][pos]
	v, err := x.Eval(nil, &Env{Work: unlimited{}})
	if err != nil {
		return outcome{reason: reasonOf(err)}
	}
	colType := ins.Table.Def.Columns[ins.Targets[pos]].Type
	if err := colType.Check(v); err != nil {
		return outcome{reason: reasonOf(err)}
	}
	return outcome{value: textOf(t, v, colType)}
}

// A literal that a statement writes to a column takes the type of the
// column when the type holds its value: a number exactly, or the nearest
// FLOAT64, and a string the types with a text form other than STRING and
// BYTES. Where the type does not hold it, the statement fails with
// VALUE_OUT_OF_RANGE or INVALID_VALUE. Other types do not take a literal.
func TestALiteralTakesTheTypeOfTheColumnThatItIsWrittenTo(t *testing.T) {
	invalid, outOfRange, mismatch := reasons.InvalidValue, reasons.ValueOutOfRange, reasons.TypeMismatch
	for _, c := range []struct {
		col, expr string
		want      outcome
	}{
		{"u", "42", outcome{value: "42"}},
		{"u", "18446744073709551615", outcome{value: "18446744073709551615"}},
		{"u", "-1", outcome{reason: outOfRange}},
		{"u", "-0", outcome{value: "0"}},
		{"u", "1.0", outcome{value: "1"}},
		{"u", "1e2", outcome{value: "100"}},
		{"u", "1.5", outcome{reason: outOfRange}},
		{"id", "1.5", outcome{reason: outOfRange}},
		{"id", "9223372036854775808", outcome{reason: outOfRange}},
		{"d", "0", outcome{value: "0.00"}},
		{"d", "100", outcome{value: "100.00"}},
		{"d", "1.5", outcome{value: "1.50"}},
		{"d", "150.000", outcome{value: "150.00"}},
		{"d", "-1e2", outcome{value: "-100.00"}},
		{"d", "1.234", outcome{reason: outOfRange}},
		{"d", "10000000000", outcome{reason: outOfRange}},
		{"f", "0.1", outcome{value: "0.1"}},
		{"f", "1", outcome{value: "1"}},
		{"f", "-1.5e300", outcome{value: "-1.5e+300"}},
		{"f", "1e400", outcome{reason: outOfRange}},
		{"uu", "'0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", outcome{value: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
		{"uu", "'0193A4B2-7C1E-7D3F-9A2B-4C5D6E7F8091'", outcome{value: "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"}},
		{"uu", "'0193a4b27c1e7d3f9a2b4c5d6e7f8091'", outcome{reason: invalid}},
		{"ts", "'2026-01-15T09:00:00+09:00'", outcome{value: "2026-01-15T00:00:00.000000Z"}},
		{"ts", "'2026-01-15T09:00:00'", outcome{reason: invalid}},
		{"ts", "'0001-01-01T00:00:00Z'", outcome{value: "0001-01-01T00:00:00.000000Z"}},
		{"ts", "'9999-12-31T23:59:59.999999-00:01'", outcome{reason: outOfRange}},
		{"tz", "TIMESTAMP '2026-01-15T09:00:00'", outcome{reason: invalid}},
		{"dt", "'2026-01-15'", outcome{value: "2026-01-15"}},
		{"dt", "'2026-1-15'", outcome{reason: invalid}},
		{"iv", "'30 minutes'", outcome{value: "30m"}},
		{"iv", "1h30m", outcome{value: "1h30m"}},
		{"iv", "-1h30m", outcome{value: "-1h30m"}},
		{"iv", "0.1us", outcome{reason: invalid}},
		{"iv", "315576000001s", outcome{reason: outOfRange}},
		{"id", "64KiB", outcome{value: "65536"}},
		{"id", "-64KiB", outcome{value: "-65536"}},
		{"id", "8388607TiB", outcome{value: "9223370937343148032"}},
		{"id", "8388608TiB", outcome{reason: outOfRange}},
		{"id", "0.5B", outcome{reason: invalid}},
		{"u", "16777215TiB", outcome{value: "18446742974197923840"}},
		{"u", "16777216TiB", outcome{reason: outOfRange}},
		{"u", "-64KiB", outcome{reason: outOfRange}},
		{"u", "0.3KiB", outcome{reason: invalid}},
		{"d", "1KiB", outcome{value: "1024.00"}},
		{"f", "1.5GiB", outcome{value: "1610612736"}},
		{"s", "0.5B", outcome{reason: invalid}},
		{"iv", "'3652501 days'", outcome{reason: outOfRange}},
		{"j", "'{\"a\": [1]}'", outcome{value: `{"a":[1]}`}},
		{"j", "'{'", outcome{reason: invalid}},
		{"s", "'x'", outcome{value: "x"}},
		{"s", "1", outcome{reason: mismatch}},
		{"b", "'abc'", outcome{reason: mismatch}},
		{"b", "X'00ff'", outcome{value: "x'00ff'"}},
		{"u", "'42'", outcome{reason: mismatch}},
		{"a", "ARRAY[1, 1.5, 1e1]", outcome{value: "[1.00,1.50,10.00]"}},
		{"a", "ARRAY[]", outcome{value: "[]"}},
		{"a", "ARRAY[1.234]", outcome{reason: outOfRange}},
		{"a", "ARRAY[NULL]", outcome{reason: invalid}},
		{"a", "ARRAY['1']", outcome{reason: mismatch}},
		{"r", "STRUCT(1, NULL)", outcome{value: `{"x":1,"y":null}`}},
		{"r", "STRUCT(1 AS x, 'a' AS y)", outcome{value: `{"x":1,"y":"a"}`}},
		{"r", "STRUCT(NULL, 'a')", outcome{reason: invalid}},
		{"r", "STRUCT(1.5, 'a')", outcome{reason: outOfRange}},
		{"r", "STRUCT(1 AS y, 'a' AS x)", outcome{reason: mismatch}},
		{"r", "STRUCT(1)", outcome{reason: mismatch}},
		{"r", "STRUCT(1, 2)", outcome{reason: mismatch}},
		{"r", "NULL", outcome{value: "NULL"}},
		{"m", "MAP['b' => ARRAY[1], 'a' => ARRAY[]]", outcome{value: `{"a":[],"b":[1]}`}},
		{"m", "MAP[]", outcome{value: "{}"}},
		{"m", "MAP[1 => ARRAY[1]]", outcome{reason: mismatch}},
	} {
		if got := insertOutcome(t, c.col, c.expr); got != c.want {
			t.Errorf("INSERT of %s into %s = %+v, want %+v", c.expr, c.col, got, c.want)
		}
	}
}

// whereOutcome returns the outcome of the comparison expr on the table
// wide, for the row with each column of the values of the parameters,
// which have their types.
func whereOutcome(t *testing.T, expr string) outcome {
	t.Helper()
	var n int
	cat := oneTable{t: wide(t), reads: &n}
	s, err := bindIn(t, "SELECT id FROM t WHERE "+expr, cat, cat)
	if err != nil {
		return outcome{reason: reasonOf(err)}
	}
	sel := s.(*Select)
	row := make([]types.Value, len(sel.From[0].Columns))
	for i, c := range sel.From[0].Columns {
		row[i] = rowValues[c.Name]
	}
	v, err := sel.Where.Eval(row, &Env{Work: unlimited{}})
	if err != nil {
		return outcome{reason: reasonOf(err)}
	}
	return outcome{value: textOf(t, v, types.Of(types.Bool))}
}

// rowValues are the values of a row of the table wide that the tests of
// comparisons read.
var rowValues = func() map[string]types.Value {
	text := func(typ types.Type, s string) types.Value {
		v, err := cast.Parse(s, typ)
		if err != nil {
			panic(err)
		}
		return v
	}
	return map[string]types.Value{
		"id": types.Int64Value(1),
		"u":  types.Uint64Value(42),
		"d":  text(typestest.Must(types.DecimalOf(12, 2)), "1.25"),
		"f":  types.Float64Value(0.1),
		"uu": text(types.Of(types.UUID), "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"),
		"ts": text(types.Of(types.Timestamp), "2026-01-15T00:00:00Z"),
		"tz": text(types.Of(types.Timestamp), "2026-01-15T00:00:00Z"),
		"dt": text(types.Of(types.Date), "2026-01-15"),
		"iv": text(types.Of(types.Interval), "30 minutes"),
		"s":  types.StringValue("x"),
		"b":  types.BytesValue("x"),
	}
}()

// A literal that is an operand of a comparison takes the type of the other
// operand, when that operand has a type of its own. A number for a DECIMAL
// keeps its own digits there. Two literals keep the types of their forms.
func TestALiteralTakesTheTypeOfTheOtherOperandOfAComparison(t *testing.T) {
	invalid, outOfRange, mismatch := reasons.InvalidValue, reasons.ValueOutOfRange, reasons.TypeMismatch
	yes, no := outcome{value: "true"}, outcome{value: "false"}
	for _, c := range []struct {
		expr string
		want outcome
	}{
		{"u = 42", yes},
		{"42 = u", yes},
		{"u > 18446744073709551614", no},
		{"u = -1", outcome{reason: outOfRange}},
		{"id = 1.5", outcome{reason: outOfRange}},
		{"id = 1.0", yes},
		{"d = 1.25", yes},
		{"d = 1.250", yes},
		{"d = 1.251", no},
		{"d < 100000000000000000000", yes},
		{"d > 1.2e0", yes},
		{"d > -1", yes},
		{"f = 0.1", yes},
		{"f < 1", yes},
		{"uu = '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", yes},
		{"'0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091' = uu", yes},
		{"uu = 'x'", outcome{reason: invalid}},
		{"tz = '2026-01-15T09:00:00'", outcome{reason: invalid}},
		{"tz = TIMESTAMP '2026-01-15T09:00:00+09:00'", yes},
		{"TIMESTAMP '2026-01-15T09:00:00+09:00' = tz", yes},
		{"ts = '2026-01-15T09:00:00'", outcome{reason: invalid}},
		{"ts = '2026-01-15T09:00:00+09:00'", yes},
		{"dt < '2026-01-16'", yes},
		{"DATE '2026-01-15' = '2026-01-15'", yes},
		{"'2026-01-15' = DATE '2026-01-15'", yes},
		{"iv = '30 minutes'", yes},
		{"iv = 30m", yes},
		{"30m = iv", yes},
		{"d = 1KiB", no},
		{"d < 1.5GiB", yes},
		{"u = 16777215TiB", no},
		{"u = 16777216TiB", outcome{reason: outOfRange}},
		{"u = -64KiB", outcome{reason: outOfRange}},
		{"s = 'x'", yes},
		{"b = X'78'", yes},
		{"b = 'x'", outcome{reason: mismatch}},
		{"s = 1", outcome{reason: mismatch}},
		{"1 = 1.0", outcome{reason: mismatch}},
		{"'1' = 1", outcome{reason: mismatch}},
		{"1.5 = 1.50", yes},
		{"u = NULL", outcome{value: "NULL"}},
	} {
		if got := whereOutcome(t, c.expr); got != c.want {
			t.Errorf("WHERE %s = %+v, want %+v", c.expr, got, c.want)
		}
	}
}

// A parameter takes its type from its context statically at bind time.
func TestAParameterTakesItsTypeFromContext(t *testing.T) {
	var n int
	cat := oneTable{t: wide(t), reads: &n}
	for _, c := range []struct {
		sql  string
		want types.Kind
	}{
		{"SELECT id FROM t WHERE u = $p1", types.Uint64},
		{"SELECT id FROM t WHERE uu = $p1", types.UUID},
		{"SELECT id FROM t WHERE $p1 = 1", types.Int64},
		{"INSERT INTO t (id, dt) VALUES (1, $p1)", types.Date},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if err != nil {
			t.Fatalf("bind %q: %v", c.sql, err)
		}
		if len(b.Params) != 1 || b.Params[0].Type.NonNull().Kind() != c.want {
			t.Errorf("bind %q inferred %v, want %s", c.sql, b.Params, c.want)
		}
	}
}

// LIMIT expects INT64: a number takes it when it is an integer.
func TestLimitTakesAnInt64Literal(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for sql, want := range map[string]reasons.Error{
		"SELECT id FROM t LIMIT 1.0": {},
		"SELECT id FROM t LIMIT 1e1": {},
		"SELECT id FROM t LIMIT 1.5": reasons.ValueOutOfRange,
		"SELECT id FROM t LIMIT '1'": reasons.TypeMismatch,
	} {
		if _, err := bindIn(t, sql, cat, cat); reasonOf(err) != want || (err == nil) != (want == reasons.Error{}) {
			t.Errorf("bind %q: %v, want the reason %v", sql, err, want)
		}
	}
}

// CAST converts the value of its expression to its type, or gives its
// type to ARRAY[...], STRUCT(...), MAP[...], and NULL. A CAST that the
// types do not have fails with TYPE_MISMATCH at the offset of CAST, and a
// value that does not convert with the reason of the value. The result
// allows NULL when the expression does.
func TestCastConvertsItsExpressionToItsType(t *testing.T) {
	invalid, outOfRange, mismatch := reasons.InvalidValue, reasons.ValueOutOfRange, reasons.TypeMismatch
	for _, c := range []struct {
		expr string
		want outcome
	}{
		{"CAST(42 AS UINT64)", outcome{typ: "UINT64", value: "42"}},
		{"CAST(-1 AS UINT64)", outcome{typ: "UINT64", reason: outOfRange}},
		{"CAST(1.5e0 AS INT64)", outcome{typ: "INT64", value: "1"}},
		{"CAST(1.5 AS INT64)", outcome{typ: "INT64", reason: outOfRange}},
		{"CAST(1.5 AS DECIMAL(5, 3))", outcome{typ: "DECIMAL(5, 3)", value: "1.500"}},
		{"CAST(0.1 AS FLOAT64)", outcome{typ: "FLOAT64", value: "0.1"}},
		{"CAST('007' AS INT64)", outcome{typ: "INT64", value: "7"}},
		{"CAST('x' AS INT64)", outcome{typ: "INT64", reason: invalid}},
		{"CAST(TRUE AS STRING)", outcome{typ: "STRING", value: "true"}},
		{"CAST(TRUE AS INT64)", outcome{reason: mismatch}},
		{"CAST('abc' AS BYTES)", outcome{typ: "BYTES", value: "x'616263'"}},
		{"CAST(X'ff' AS STRING)", outcome{typ: "STRING", reason: invalid}},
		{"CAST('2026-01-15T09:00:00+09:00' AS TIMESTAMP)", outcome{typ: "TIMESTAMP", value: "2026-01-15T00:00:00.000000Z"}},
		{"CAST('2026-01-15T09:00:00' AS TIMESTAMP)", outcome{typ: "TIMESTAMP", reason: invalid}},
		{"CAST(TIMESTAMP '2026-01-15T00:00:00Z' AS STRING)", outcome{typ: "STRING", value: "2026-01-15T00:00:00.000000Z"}},
		{"CAST(TIMESTAMP '2026-01-14T15:00:00Z' AS DATE)", outcome{reason: mismatch}},
		{"CAST(DATE '2026-01-15' AS TIMESTAMP)", outcome{reason: mismatch}},
		{"CAST(JSON '[1, 2]' AS Array(UINT64))", outcome{typ: "Nullable(Array(UINT64))", value: "[1,2]"}},
		{"CAST(JSON '{\"a\": 1}' AS Struct(a INT64, b Nullable(STRING)))", outcome{typ: "Struct(a INT64, b Nullable(STRING))", value: `{"a":1,"b":null}`}},
		{"CAST(JSON '{\"c\": 1}' AS Struct(a Nullable(INT64)))", outcome{typ: "Struct(a Nullable(INT64))", reason: invalid}},
		{"CAST(STRUCT(1 AS b, X'00' AS a) AS JSON)", outcome{typ: "JSON", value: `{"a":"AA==","b":1}`}},
		{"CAST(MAP[1 => 2] AS JSON)", outcome{reason: mismatch}},
		{"CAST(ARRAY[1, 2] AS JSON)", outcome{typ: "JSON", value: "[1,2]"}},
		{"CAST(ARRAY[MAP[1 => 2]] AS JSON)", outcome{reason: mismatch}},
		{"CAST(NULL AS INT64)", outcome{typ: "Nullable(INT64)", value: "NULL"}},
		{"CAST(NULL AS Struct(a INT64))", outcome{typ: "Nullable(Struct(a INT64))", value: "NULL"}},
		{"CAST(NULL AS Array(INT64))", outcome{typ: "Nullable(Array(INT64))", value: "NULL"}},
		{"CAST(NULL AS Map(STRING, INT64))", outcome{typ: "Nullable(Map(STRING, INT64))", value: "NULL"}},
		{"CAST(NULL AS Nullable(Array(INT64)))", outcome{typ: "Nullable(Array(INT64))", value: "NULL"}},
		{"CAST(ARRAY[1] AS Nullable(Array(INT64)))", outcome{typ: "Nullable(Array(INT64))", value: "[1]"}},
		{"CAST(NULL AS Array(Nullable(INT64)))", outcome{reason: reasons.SqlSyntax}},
		{"CAST(NULL AS Nullable(Nullable(Array(INT64))))", outcome{reason: reasons.SqlSyntax}},
		{"CAST(ARRAY[] AS Array(STRING))", outcome{typ: "Array(STRING)", value: "[]"}},
		{"CAST(ARRAY[1, 2] AS Array(UINT64))", outcome{typ: "Array(UINT64)", value: "[1,2]"}},
		{"CAST(ARRAY[1.234] AS Array(DECIMAL(5, 2)))", outcome{reason: outOfRange}},
		{"CAST(MAP[] AS Map(STRING, INT64))", outcome{typ: "Map(STRING, INT64)", value: "{}"}},
		{"CAST(STRUCT(1, 'x') AS Struct(a INT64, b STRING))", outcome{typ: "Struct(a INT64, b STRING)", value: `{"a":1,"b":"x"}`}},
		{"CAST(STRUCT(1 AS a) AS Struct(b INT64))", outcome{reason: mismatch}},
		{"CAST(CAST(STRUCT(1 AS a) AS Struct(a INT64)) AS Struct(a UINT64))", outcome{reason: mismatch}},
		{"CAST(1 AS INT64) = 1", outcome{typ: "BOOL", value: "true"}},
		{"CAST(JSON '1e2' AS INT64)", outcome{typ: "Nullable(INT64)", value: "100"}},
		{"CAST(JSON 'null' AS INT64)", outcome{typ: "Nullable(INT64)", value: "NULL"}},
		{"CAST(JSON '\"1\"' AS INT64)", outcome{typ: "Nullable(INT64)", reason: invalid}},
		{"CAST(JSON '\"x\"' AS STRING)", outcome{typ: "STRING", value: `"x"`}},
		{"CAST(JSON 'null' AS Array(INT64))", outcome{typ: "Nullable(Array(INT64))", value: "NULL"}},
		{"CAST(JSON '{\"a\": null}' AS Struct(a Nullable(Array(INT64))))", outcome{typ: "Struct(a Nullable(Array(INT64)))", value: "{\"a\":null}"}},
		{"CAST(JSON 'null' AS Map(STRING, INT64))", outcome{typ: "Nullable(Map(STRING, INT64))", value: "NULL"}},
		{"CAST(JSON 'null' AS Struct(a INT64))", outcome{typ: "Struct(a INT64)", reason: invalid}},
	} {
		if got := selected(t, c.expr); got != c.want {
			t.Errorf("SELECT %s = %+v, want %+v", c.expr, got, c.want)
		}
	}
	var n int
	cat := oneTable{t: items(t), reads: &n}
	_, err := bindIn(t, "SELECT 1, CAST(TRUE AS INT64)", cat, cat)
	if got, want := failureOf(t, err), (failure{reasons.TypeMismatch, "10"}); got != want {
		t.Errorf("a CAST of BOOL to INT64: %v (%+v), want %+v", err, got, want)
	}
}
