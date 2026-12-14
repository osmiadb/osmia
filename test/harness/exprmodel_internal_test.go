package harness

import (
	"math"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// exTestTable returns the definition of exTable, from the statement that
// creates it.
func exTestTable(t *testing.T) *catalog.Table {
	t.Helper()
	p, perr := syntax.Parse(createExTable)
	if perr != nil {
		t.Fatal(perr)
	}
	ct := p.Statement.(*syntax.CreateTable)
	tbl := &catalog.Table{ID: 1, PrimaryKey: catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}}
	for i, c := range ct.Columns {
		typ, err := typeOfWith(c.Type, testTenantType)
		if err != nil {
			t.Fatal(err)
		}
		tbl.Columns = append(tbl.Columns, catalog.Column{ID: catalog.ColumnID(i + 1), Name: c.Name.Name, Type: typ})
	}
	return tbl
}

func mustDate(text string) timeval.Date {
	d, err := timeval.ParseDate(text)
	if err != nil {
		panic(err)
	}
	return d
}

func mustInterval(text string) timeval.Interval {
	iv, err := timeval.ParseInterval(text)
	if err != nil {
		panic(err)
	}
	return iv
}

// exTestRow is a row of exTable for the tests of the model.
func exTestRow() []Value {
	return []Value{
		Int64Value(1), Int64Value(7), Uint64Value(3), Float64Value(1.5), DecimalValue("2.5000"),
		DecimalValue("999999999999999999999999999999999999.99"), StringValue("a%b"), BytesValue([]byte{0, 0xff}),
		TimestampValue(1768467600, 0), DateValue(mustDate("2026-01-15")), IntervalValue(mustInterval("1 day")),
		ArrayValue(Int64Value(1), Int64Value(2), Int64Value(3)), MapValue(MapEntry{Key: StringValue("a"), Value: Int64Value(1)}),
		StructValue(Int64Value(5), NullValue(), StructValue(DecimalValue("1.2500"), ArrayValue())),
		JSONValue(`{"a":1,"b":{"c":[1,2,{"d":"x"}]},"n":null,"s":"str"}`),
	}
}

// describeOutcome returns the outcome o as the tests write it: the text of
// its value, the reasons of its errors, or both.
func describeOutcome(o outcome) string {
	switch {
	case !o.ok:
		return "error " + o.fails.String()
	case o.fails != 0:
		return rowText([]Value{o.v}) + " or error " + o.fails.String()
	}
	return rowText([]Value{o.v})
}

// The model of the checks gives the values and the errors that the rules of
// the expressions give, with the examples of the rules, on a row of exTable.
func TestTheModelGivesWhatTheRulesOfTheExpressionsSay(t *testing.T) {
	tbl := exTestTable(t)
	for _, tc := range []struct {
		expr   string
		params []Value
		want   string
	}{
		// Integers divide toward 0, the remainder has the sign of the left
		// operand, and a result outside the range fails.
		{"5 / 2", nil, `[{"int64":2}]`},
		{"-5 / 2", nil, `[{"int64":-2}]`},
		{"-5 % 2", nil, `[{"int64":-1}]`},
		{"i / 0", nil, "error DIVISION_BY_ZERO"},
		{"$p1 / -1", []Value{Int64Value(math.MinInt64)}, "error VALUE_OUT_OF_RANGE"},
		{"abs($p1)", []Value{Int64Value(math.MinInt64)}, "error VALUE_OUT_OF_RANGE"},
		{"u - 4", nil, "error VALUE_OUT_OF_RANGE"},
		{"(f * 1e308) * 2", nil, "error VALUE_OUT_OF_RANGE"},
		{"f / 0", nil, "error DIVISION_BY_ZERO"},
		// A DECIMAL literal keeps its digits, and a quotient has at least 9
		// digits after the point, rounded half away from 0.
		{"d * 1.08", nil, `[{"decimal":"2.700000"}]`},
		{"d / 3", nil, `[{"decimal":"0.833333333"}]`},
		{"-(d) / 3", nil, `[{"decimal":"-0.833333333"}]`},
		{"round(2.5, 0)", nil, `[{"decimal":"3"}]`},
		{"round(-2.5, 0)", nil, `[{"decimal":"-3"}]`},
		{"round_half_even(2.5, 0)", nil, `[{"decimal":"2"}]`},
		{"round_half_even(3.5, 0)", nil, `[{"decimal":"4"}]`},
		{"round(d, 9)", nil, `[{"decimal":"2.500000000"}]`},
		{"e + 0.01", nil, "error VALUE_OUT_OF_RANGE"},
		{"d / 0", nil, "error DIVISION_BY_ZERO"},
		// The times.
		{"ts - ts", nil, `[{"interval":"0 seconds"}]`},
		{"ts + INTERVAL '1 day'", nil, `[{"timestamp":"2026-01-16T09:00:00Z"}]`},
		{"dt + INTERVAL '1 day'", nil, `[{"date":"2026-01-16"}]`},
		// The calendar functions read the clock of their time zone.
		{"date_trunc('day', ts, 'Asia/Tokyo')", nil, `[{"timestamp":"2026-01-14T15:00:00Z"}]`},
		{"date_trunc('week', ts, 'America/New_York')", nil, `[{"timestamp":"2026-01-12T05:00:00Z"}]`},
		{"date_trunc('month', dt)", nil, `[{"date":"2026-01-01"}]`},
		{"date_trunc('week', TIMESTAMP '2026-03-01T12:00:00Z', 'UTC')", nil, `[{"timestamp":"2026-02-23T00:00:00Z"}]`},
		{"date_trunc('minute', TIMESTAMP '1969-12-31T23:59:30.5Z', 'UTC')", nil, `[{"timestamp":"1969-12-31T23:59:00Z"}]`},
		{"date_trunc('hour', TIMESTAMP '9999-12-31T23:59:59.999999Z', 'Asia/Tokyo')", nil, `[{"timestamp":"9999-12-31T23:00:00Z"}]`},
		// The clock of Tokyo read 09:18:59 at the start of the range.
		{"date_trunc('minute', TIMESTAMP '0001-01-01T00:00:00Z', 'Asia/Tokyo')", nil, "error VALUE_OUT_OF_RANGE"},
		{"date_part('dow', dt)", nil, `[{"int64":4}]`},
		{"date_part('hour', ts, 'Asia/Tokyo')", nil, `[{"int64":18}]`},
		{"to_date(ts, 'Asia/Tokyo')", nil, `[{"date":"2026-01-15"}]`},
		{"to_date(TIMESTAMP '2026-01-15T16:00:00Z', 'Asia/Tokyo')", nil, `[{"date":"2026-01-16"}]`},
		{"to_date(TIMESTAMP '9999-12-31T23:59:59.999999Z', 'Asia/Tokyo')", nil, "error VALUE_OUT_OF_RANGE"},
		{"to_timestamp(dt, 'Asia/Tokyo')", nil, `[{"timestamp":"2026-01-14T15:00:00Z"}]`},
		{"to_timestamp(DATE '0001-01-01', 'Asia/Tokyo')", nil, "error VALUE_OUT_OF_RANGE"},
		{"add_months(DATE '2024-01-31', 1)", nil, `[{"date":"2024-02-29"}]`},
		{"add_months(dt, -24)", nil, `[{"date":"2024-01-15"}]`},
		{"add_months(dt, 120000)", nil, "error VALUE_OUT_OF_RANGE"},
		{"time_bucket(INTERVAL '1 day', ts)", nil, `[{"timestamp":"2026-01-15T00:00:00Z"}]`},
		{"parse_timestamp('2026-01-15', 'Asia/Tokyo')", nil, `[{"timestamp":"2026-01-14T15:00:00Z"}]`},
		{"parse_timestamp(' 2026/1/15 9:05 ', 'America/New_York')", nil, `[{"timestamp":"2026-01-15T14:05:00Z"}]`},
		{"parse_timestamp('2026-01-15t09:00:05.1234567', 'UTC')", nil, `[{"timestamp":"2026-01-15T09:00:05.123456Z"}]`},
		{"parse_timestamp('2026-01-15 09:00 -0530', 'Asia/Tokyo')", nil, `[{"timestamp":"2026-01-15T14:30:00Z"}]`},
		{"parse_timestamp('2026-01-15T09:00+09', 'UTC')", nil, `[{"timestamp":"2026-01-15T00:00:00Z"}]`},
		{"parse_timestamp('2026-03-08 02:30', 'America/New_York')", nil, "error INVALID_VALUE"},
		{"parse_timestamp('2026-11-01 01:30', 'America/New_York')", nil, "error INVALID_VALUE"},
		{"parse_timestamp('2026-11-01 01:30 Z', 'America/New_York')", nil, `[{"timestamp":"2026-11-01T01:30:00Z"}]`},
		{"parse_timestamp('2026-02-30', 'UTC')", nil, "error INVALID_VALUE"},
		{"parse_timestamp('2026-01-15 23:59:60', 'UTC')", nil, "error INVALID_VALUE"},
		{"parse_timestamp('2026-01-15Z', 'UTC')", nil, "error INVALID_VALUE"},
		{"parse_timestamp('01/15/2026', 'UTC')", nil, "error INVALID_VALUE"},
		{"parse_timestamp('0001-01-01', 'Asia/Tokyo')", nil, "error VALUE_OUT_OF_RANGE"},
		{"parse_timestamp('9999-12-31T23:59:59.999999-01', 'UTC')", nil, "error VALUE_OUT_OF_RANGE"},
		{"dt + INTERVAL '1 hour'", nil, "error INVALID_VALUE"},
		{"dt - DATE '2026-01-01'", nil, `[{"int64":14}]`},
		{"iv * 3", nil, `[{"interval":"3 days"}]`},
		{"iv / 0", nil, "error DIVISION_BY_ZERO"},
		// The order of the evaluation, and the expressions that the result
		// does not need.
		{"CASE WHEN i = 0 THEN 0 ELSE 10 / (i - 7) END", nil, "error DIVISION_BY_ZERO"},
		{"CASE WHEN i = 7 THEN 0 ELSE 10 / (i - 7) END", nil, `[{"int64":0}]`},
		{"i <> 7 AND 10 / (i - 7) > 1", nil, `[{"bool":false}]`},
		{"COALESCE(i, 10 / (i - 7))", nil, `[{"int64":7}]`},
		{"NULL + (1 / 0)", nil, `[{"null":true}] or error DIVISION_BY_ZERO`},
		// NULL.
		{"COALESCE(st.w, 'x')", nil, `[{"string":"x"}]`},
		{"NULLIF(i, 7)", nil, `[{"null":true}]`},
		{"i IN (1, NULL)", nil, `[{"null":true}]`},
		{"i IN (7, NULL)", nil, `[{"bool":true}]`},
		{"i NOT IN (1, 2)", nil, `[{"bool":true}]`},
		{"i BETWEEN NULL AND 10", nil, `[{"null":true}]`},
		{"s || NULL", nil, `[{"null":true}]`},
		{"y || X'00'", nil, `[{"bytes":"00ff00"}]`},
		// LIKE.
		{`s LIKE 'a\%b' ESCAPE '\'`, nil, `[{"bool":true}]`},
		{"s LIKE 'a_b'", nil, `[{"bool":true}]`},
		{"s LIKE 'a_'", nil, `[{"bool":false}]`},
		{`s LIKE 'a\b' ESCAPE '\'`, nil, "error INVALID_VALUE"},
		// Arrays, Maps, and Structs.
		{"a[3]", nil, `[{"int64":3}]`},
		{"a[4]", nil, "error VALUE_OUT_OF_RANGE"},
		{"m['a']", nil, `[{"int64":1}]`},
		{"m['zz']", nil, `[{"null":true}]`},
		{"st.z.v", nil, `[{"decimal":"1.2500"}]`},
		{"ex.st.x", nil, `[{"int64":5}]`},
		{"public.ex.st.z.v", nil, `[{"decimal":"1.2500"}]`},
		{"public.ex.i + ex.i", nil, `[{"int64":14}]`},
		{"(st).z.a", nil, `[{"array":[]}]`},
		{"has(a, 2)", nil, `[{"bool":true}]`},
		{"has_any(a, ARRAY[9])", nil, `[{"bool":false}]`},
		{"has_all(a, ARRAY[1, 3])", nil, `[{"bool":true}]`},
		{"length(a)", nil, `[{"int64":3}]`},
		// An Array that an expression gives can be NULL: CASE without ELSE,
		// NULLIF, and the field of a NULL Struct. A subscript, has, and
		// length of it give NULL, and a subscript gives it before the
		// check of the range.
		{"CASE WHEN i = 0 THEN a END", nil, `[{"null":true}]`},
		{"NULLIF(a, ARRAY[1, 2, 3])", nil, `[{"null":true}]`},
		{"(CASE WHEN i = 0 THEN a END)[9]", nil, `[{"null":true}]`},
		{"has(CASE WHEN i = 0 THEN a END, 2)", nil, `[{"null":true}]`},
		{"NOT has(NULLIF(a, ARRAY[1, 2, 3]), 2)", nil, `[{"null":true}]`},
		{"has_any(CASE WHEN i = 0 THEN a END, ARRAY[1])", nil, `[{"null":true}]`},
		{"length(CASE WHEN i = 0 THEN a END)", nil, `[{"null":true}]`},
		{"NULLIF(a, ARRAY[1])", nil, `[{"array":[{"int64":1},{"int64":2},{"int64":3}]}]`},
		{"COALESCE(CASE WHEN i = 0 THEN a END, ARRAY[5])", nil, `[{"array":[{"int64":5}]}]`},
		// Strings.
		{"substring('abc', 2)", nil, `[{"string":"bc"}]`},
		{"substring('abc', 0)", nil, "error INVALID_VALUE"},
		{"substring('abc', 5)", nil, `[{"string":""}]`},
		{"substring('日本語', 2, 1)", nil, `[{"string":"本"}]`},
		{"upper('é')", nil, `[{"string":"É"}]`},
		{"trim('  a ')", nil, `[{"string":"a"}]`},
		{"char_length('日本')", nil, `[{"int64":2}]`},
		{"byte_length('日本')", nil, `[{"int64":6}]`},
		// JSON.
		{"json_set(JSON '{}', '$.a.b', 1)", nil, `[{"json":"{\"a\":{\"b\":1}}"}]`},
		{`json_remove(JSON '{"a":1,"b":2}', '$.a')`, nil, `[{"json":"{\"b\":2}"}]`},
		{`json_remove(JSON '["a","b","c"]', '$[1]')`, nil, `[{"json":"[\"a\",\"c\"]"}]`},
		{"json_contains(JSON '[1,2]', '[2]')", nil, `[{"bool":true}]`},
		{"json_contains(JSON '[1,2]', '2')", nil, `[{"bool":false}]`},
		{"json_value(j, '$.b.c[2].d')", nil, `[{"string":"x"}]`},
		{"json_query(j, '$.n')", nil, `[{"json":"null"}]`},
		{"json_value(j, '$.n')", nil, `[{"null":true}]`},
		{"json_exists(j, '$.zz')", nil, `[{"bool":false}]`},
		{"json_value(j, '$[*]')", nil, "error INVALID_VALUE"},
		{"j -> 'b'", nil, `[{"json":"{\"c\":[1,2,{\"d\":\"x\"}]}"}]`},
		{"j ->> 's'", nil, `[{"string":"str"}]`},
		{"json_object('k', i, 'k', 1)", nil, "error INVALID_VALUE"},
		{"json_array(s, NULL, TRUE)", nil, `[{"json":"[\"a%b\",null,true]"}]`},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			p, perr := syntax.Parse("SELECT " + tc.expr + " FROM ex")
			if perr != nil {
				t.Fatal(perr)
			}
			ev := evaluator{frame: (*frame)(nil).one(tbl, exTable, exTestRow()), params: tc.params, ids: anyVolatile{}}
			o, err := ev.eval(p.Statement.(*syntax.Query).Selects[0].Items[0].Expr, types.Type{})
			if err != nil {
				t.Fatal(err)
			}
			if got := describeOutcome(o); got != tc.want {
				t.Errorf("the model gives %s, want %s", got, tc.want)
			}
		})
	}
}

// A reference to a field of a Struct column, such as st.x, reads the row of
// the FROM item that has the column, also in a term that compares the key k
// of that item. The model reads every row for such a term, and keeps the
// rows for which it holds, as the server does.
func TestTheModelReadsAStructFieldInATermOfTheKey(t *testing.T) {
	tbl := exTestTable(t)
	other := exTestRow()
	other[0] = Int64Value(5)
	rows := []keyedRow{{key: "1", row: exTestRow()}, {key: "5", row: other}}
	src := func(name string) (*catalog.Table, []keyedRow, error) { return tbl, rows, nil }
	p, perr := syntax.Parse("SELECT x.k FROM ex AS x WHERE st.x = x.k")
	if perr != nil {
		t.Fatal(perr)
	}
	spec, err := readOf(p.Statement.(*syntax.Query))
	if err != nil {
		t.Fatal(err)
	}
	rel, err := spec.run(newQueryRun(src, evaluator{ids: anyVolatile{}}))
	if err != nil {
		t.Fatal(err)
	}
	if got := len(rel.rows); got != 1 || rowText(rel.rows[0]) != rowText([]Value{Int64Value(5)}) {
		t.Fatalf("got the rows %v, want the row of k 5", rel.rows)
	}
}

// TestAStringInThePlaceOfATimestampNeedsItsOffset checks the value of a
// string in the place of a TIMESTAMP: the instant that its offset gives. A
// string without an offset is a form that the load does not send.
func TestAStringInThePlaceOfATimestampNeedsItsOffset(t *testing.T) {
	o, err := literal(&syntax.Literal{Kind: syntax.LiteralString, Text: "2026-01-15T09:00:00+09:00"}, types.Of(types.Timestamp), false)
	if err != nil {
		t.Fatal(err)
	}
	if want := "2026-01-15T00:00:00Z"; !o.ok || o.v.Timestamp == nil || *o.v.Timestamp != want {
		t.Errorf("the string in a place of TIMESTAMP gives %v, want %s", o.v, want)
	}
	if _, err := literal(&syntax.Literal{Kind: syntax.LiteralString, Text: "2026-01-15T09:00:00"}, types.Of(types.Timestamp), false); err == nil {
		t.Error("the model gives a value for a string without an offset in a place of TIMESTAMP")
	}
}

// The server reads a AND (b AND c) as a AND b AND c, and narrows the rows
// that it reads by every term of that one chain. So a term of the key in an
// AND in parentheses leaves the rows outside its range out, and the error of
// a term before it on such a row can happen or not. An OR does not narrow
// the rows.
func TestTheModelNarrowsTheKeyByATermInANestedAnd(t *testing.T) {
	p, perr := syntax.Parse("DELETE FROM ex WHERE a AND ((b AND c) OR d) AND (e AND (f AND g))")
	if perr != nil {
		t.Fatal(perr)
	}
	terms := andTerms(p.Statement.(*syntax.Delete).Where)
	for k, term := range terms {
		if ch, ok := term.(*syntax.Chain); ok && ch.Op == syntax.OpAnd || k == 1 && (!ok || ch.Op != syntax.OpOr) {
			t.Errorf("term %d of the top AND is %T", k, term)
		}
	}
	if len(terms) != 5 {
		t.Errorf("the top AND has %d terms, want 5: a, the OR, e, f, and g", len(terms))
	}
	tbl := exTestTable(t)
	rows := []keyedRow{{key: "1", row: exTestRow()}}
	for _, tc := range []struct {
		where  string
		failed bool
	}{
		{`k = 1 AND (((s LIKE 'a\b' ESCAPE '\') AND (k >= 100)) AND FALSE)`, false},
		{`k = 1 AND (s LIKE 'a\b' ESCAPE '\') AND (k >= 100)`, false},
		{`k = 1 AND ((s LIKE 'a\b' ESCAPE '\') AND FALSE)`, true},
		{`k = 1 AND (((s LIKE 'a\b' ESCAPE '\') OR (k >= 100)) AND FALSE)`, true},
	} {
		p, perr := syntax.Parse("DELETE FROM ex WHERE " + tc.where)
		if perr != nil {
			t.Fatal(perr)
		}
		pass, fails, failed, err := evaluator{ids: anyVolatile{}}.pick(tbl, exTable, p.Statement.(*syntax.Delete).Where, rows)
		if err != nil {
			t.Fatal(err)
		}
		if failed != tc.failed || len(pass) != 0 || fails != failInvalid {
			t.Errorf("WHERE %s: failed %t, %d rows, errors %s; want failed %t, no row, errors %s", tc.where, failed, len(pass), fails, tc.failed, failInvalid)
		}
	}
}

// The server narrows the rows that it reads by a range of the primary key
// that it builds as its planner does, and evaluates the condition on each
// row of the range. On a row of the range, the error of a term before the
// term of the key is certain. The range takes '=', '<', '<=', '>', '>=',
// BETWEEN, IN a list, and IS NULL on a column of the key against an
// expression that reads no column of the row, and the columns of the key
// in their order. It takes no '!=', NOT BETWEEN, NOT IN, or comparison with
// a column of the row. A read of every tenant of a table with a tenant
// column reads every row.
func TestTheModelNarrowsTheKeyAsTheServerBuildsTheRange(t *testing.T) {
	const bad = `(s LIKE 'a\b' ESCAPE '\')`
	tables := map[string]*catalog.Table{
		"ex": exTestTable(t),
		"cx": testTable(t, "CREATE TABLE cx (a INT64, b INT64, s Nullable(STRING), PRIMARY KEY (a, b))"),
		"tx": testTable(t, "CREATE TABLE tx (g h_tenant, k INT64, s Nullable(STRING), PRIMARY KEY (k)) TENANT KEY (g)"),
	}
	rows := map[string][]keyedRow{
		"ex": {{key: "1", row: exTestRow()}},
		"cx": {{key: "1,1", row: []Value{Int64Value(1), Int64Value(1), StringValue("a")}}},
		"tx": {{key: "1", row: []Value{StringValue("ta"), Int64Value(1), StringValue("a")}}},
	}
	for _, tc := range []struct {
		table, where string
		everyTenant  bool
		failed       bool
	}{
		{"ex", bad + " AND k != 5", false, true},
		{"ex", bad + " AND k != 1", false, true},
		{"ex", bad + " AND k IN (5, 6)", false, false},
		{"ex", bad + " AND k NOT IN (5, 6)", false, true},
		{"ex", bad + " AND k IS NULL", false, false},
		{"ex", bad + " AND k IS NOT NULL", false, true},
		{"ex", bad + " AND k > CAST($p1 AS INT64)", false, false},
		{"ex", bad + " AND (CAST($p1 AS INT64) + 3) < k", false, false},
		{"ex", bad + " AND k > i", false, true},
		{"ex", bad + " AND k BETWEEN 5 AND 6", false, false},
		{"ex", bad + " AND k NOT BETWEEN 0 AND 2", false, true},
		{"cx", bad + " AND b = 5", false, true},
		{"cx", bad + " AND a > 0 AND b = 5", false, true},
		{"cx", bad + " AND a = 1 AND b = 5", false, false},
		{"cx", bad + " AND a IN (1, 2) AND b > 5", false, false},
		{"tx", bad + " AND k IN (5, 6)", false, false},
		{"tx", bad + " AND k IN (5, 6)", true, true},
		{"ex", bad + " AND k IN (5, 6)", true, false},
	} {
		p, perr := syntax.Parse("DELETE FROM " + tc.table + " WHERE " + tc.where)
		if perr != nil {
			t.Fatal(perr)
		}
		ev := evaluator{ids: anyVolatile{}, params: []Value{Int64Value(2)}, everyTenant: tc.everyTenant}
		_, _, failed, err := ev.pick(tables[tc.table], tc.table, p.Statement.(*syntax.Delete).Where, rows[tc.table])
		if err != nil {
			t.Fatal(err)
		}
		if failed != tc.failed {
			t.Errorf("%s WHERE %s, every tenant %t: the error is certain: %t, want %t", tc.table, tc.where, tc.everyTenant, failed, tc.failed)
		}
	}
}

// testTable returns the definition of the table that the statement create
// creates, with its primary key and its tenant column, and without its
// rules. Its columns can have the tenant type h_tenant.
// testTenantType resolves h_tenant, the tenant type of the loads, as the
// tenant type with the object ID 900.
func testTenantType(name string) (*catalog.NominalType, bool) {
	if name != "h_tenant" {
		return nil, false
	}
	return &catalog.NominalType{ID: 900, Base: types.Of(types.String), IsTenant: true}, true
}

func testTable(t *testing.T, create string) *catalog.Table {
	t.Helper()
	p, perr := syntax.Parse(create)
	if perr != nil {
		t.Fatal(perr)
	}
	ct := p.Statement.(*syntax.CreateTable)
	tbl := &catalog.Table{ID: 2}
	for i, c := range ct.Columns {
		typ, err := typeOfWith(c.Type, testTenantType)
		if err != nil {
			t.Fatal(err)
		}
		tbl.Columns = append(tbl.Columns, catalog.Column{ID: catalog.ColumnID(i + 1), Name: c.Name.Name, Type: typ})
	}
	if g := ct.TenantKey; g != nil {
		i, ok := tbl.ColumnIndexByName(g.Name)
		if !ok {
			t.Fatalf("no column %s", g.Name)
		}
		tbl.TenantColumn = tbl.Columns[i].ID
		tbl.TenantType = catalog.ObjectID(tbl.Columns[i].Type.NominalTarget().ID)
	}
	for _, c := range ct.Constraints {
		if c.Kind != syntax.ConstraintPrimaryKey {
			continue
		}
		for _, col := range c.Columns {
			i, ok := tbl.ColumnIndexByName(col.Name)
			if !ok {
				t.Fatalf("no column %s", col.Name)
			}
			tbl.PrimaryKey.Columns = append(tbl.PrimaryKey.Columns, tbl.Columns[i].ID)
		}
	}
	return tbl
}

// CASE without ELSE and NULLIF give NULL, so their type is Nullable, also
// for an Array, which the column of the operand does not allow to be NULL.
// CASE with ELSE keeps the type of its branches.
func TestCaseWithoutElseAndNullifHaveANullableType(t *testing.T) {
	tbl := exTestTable(t)
	for _, tc := range []struct {
		expr     string
		nullable bool
	}{
		{"CASE WHEN i = 0 THEN a END", true},
		{"CASE WHEN i = 7 THEN a END", true},
		{"CASE i WHEN 0 THEN a END", true},
		{"NULLIF(a, ARRAY[1, 2, 3])", true},
		{"NULLIF(a, ARRAY[1])", true},
		{"NULLIF(k, 7)", true},
		{"CASE WHEN i = 0 THEN k END", true},
		{"CASE WHEN i = 0 THEN a ELSE ARRAY[5] END", false},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			p, perr := syntax.Parse("SELECT " + tc.expr + " FROM ex")
			if perr != nil {
				t.Fatal(perr)
			}
			ev := evaluator{frame: (*frame)(nil).one(tbl, exTable, exTestRow()), ids: anyVolatile{}}
			o, err := ev.eval(p.Statement.(*syntax.Query).Selects[0].Items[0].Expr, types.Type{})
			if err != nil {
				t.Fatal(err)
			}
			if o.t.Nullable() != tc.nullable {
				t.Errorf("the model gives the type %s, want one that allows NULL: %v", o.t, tc.nullable)
			}
		})
	}
}

// linkTestSource returns the tables c and p, where the column pid of c names
// a row of p through the link lp, ENFORCED when enforced, and the state
// where the one row of c names a row of p that does not exist.
func linkTestSource(t *testing.T, enforced bool) source {
	t.Helper()
	st, err := types.StructOf([]types.Field{
		{Name: "x", ID: 1, Type: types.Of(types.Int64)},
		{Name: "y", ID: 2, Type: types.Of(types.String)},
	})
	if err != nil {
		t.Fatal(err)
	}
	p := &catalog.Table{ID: 2, PrimaryKey: catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}, Columns: []catalog.Column{
		{ID: 1, Name: "id", Type: types.Of(types.Int64)},
		{ID: 2, Name: "st", Type: st},
	}}
	c := &catalog.Table{ID: 1, PrimaryKey: catalog.PrimaryKey{Columns: []catalog.ColumnID{1}}, Columns: []catalog.Column{
		{ID: 1, Name: "id", Type: types.Of(types.Int64)},
		{ID: 2, Name: "pid", Type: types.Of(types.Int64)},
	}, Links: []catalog.Link{{ID: 1, Name: "lp", Columns: []catalog.ColumnID{2}, TargetTable: 2, TargetSchema: catalog.PublicName, TargetName: "p", Enforced: enforced}}}
	return func(name string) (*catalog.Table, []keyedRow, error) {
		switch name {
		case "c":
			return c, []keyedRow{{key: "1", row: []Value{Int64Value(1), Int64Value(9)}}}, nil
		case "p":
			return p, nil, nil
		}
		t.Fatalf("the table %s", name)
		return nil, nil, nil
	}
}

// A path over a link without ENFORCED whose row names no row of the target
// gives NULL, of the type of the end of the path that can be NULL: also for
// a column of the primary key of the target, whose value the row has, and
// for a field of a Struct column of the target and a projection of it. The
// same path over LINK ... ENFORCED fails with a reference error, of the
// type of the end of the path, except a path to a column of the primary key
// of the target, which takes the value from the row without a read of the
// target.
func TestAPathOverAMissingTargetGivesNullOfTheTypeOfItsEnd(t *testing.T) {
	sx, err := types.StructOf([]types.Field{{Name: "x", ID: 1, Type: types.Of(types.Int64)}})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		sql  string
		want types.Type
		key  bool
	}{
		{"SELECT lp.id FROM c", types.Of(types.Int64), true},
		{"SELECT lp.st.x FROM c", types.Of(types.Int64), false},
		{"SELECT lp.st.(x) FROM c", sx, false},
	}
	for _, tc := range cases {
		for _, enforced := range []bool{false, true} {
			p, perr := syntax.Parse(tc.sql)
			if perr != nil {
				t.Fatal(perr)
			}
			spec, err := readOf(p.Statement.(*syntax.Query))
			if err != nil {
				t.Fatal(err)
			}
			rel, err := spec.run(newQueryRun(linkTestSource(t, enforced), evaluator{ids: anyVolatile{}}))
			if err != nil {
				t.Fatalf("%s (enforced %v): %v", tc.sql, enforced, err)
			}
			if enforced && tc.key {
				if !rel.ok || rel.fails != 0 || len(rel.rows) != 1 || rowText(rel.rows[0]) != rowText([]Value{Int64Value(9)}) {
					t.Errorf("%s over LINK ... ENFORCED: got ok %v, the errors %s, the rows %v, want 9", tc.sql, rel.ok, rel.fails, rel.rows)
				}
				continue
			}
			if enforced {
				if rel.ok || rel.fails != failReference || len(rel.rows) != 1 || !rel.cols[0].Type.Equal(tc.want) {
					t.Errorf("%s over LINK ... ENFORCED: got ok %v, the errors %s, the type %s, want the error %s of the type %s", tc.sql, rel.ok, rel.fails, rel.cols[0].Type, failReference, tc.want)
				}
				continue
			}
			want := orNull(tc.want)
			if !rel.ok || rel.fails != 0 || len(rel.rows) != 1 || !rel.rows[0][0].isNull() || !rel.cols[0].Type.Equal(want) {
				t.Errorf("%s over LINK: got ok %v, the errors %s, the rows %v of the type %s, want NULL of the type %s", tc.sql, rel.ok, rel.fails, rel.rows, rel.cols[0].Type, want)
			}
		}
	}
}
