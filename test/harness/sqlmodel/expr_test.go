package sqlmodel_test

import (
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// createEx creates the table ex of the tests of the expressions, with a
// column of each type.
const createEx = "CREATE TABLE ex (k INT64, i Nullable(INT64), u Nullable(UINT64), f Nullable(FLOAT64), " +
	"d Nullable(DECIMAL(12, 4)), e Nullable(DECIMAL(38, 2)), s Nullable(STRING), y Nullable(BYTES), " +
	"ts Nullable(TIMESTAMP), dt Nullable(DATE), iv Nullable(INTERVAL), a Array(INT64), m Map(STRING, INT64), " +
	"st Nullable(Struct(x INT64, w Nullable(STRING), z Struct(v DECIMAL(12, 4), a Array(INT64)))), j Nullable(JSON), PRIMARY KEY (k))"

// exState returns a state of the table ex with one row.
func exState(t *testing.T) *sqlmodel.State {
	t.Helper()
	ct := parse(t, createEx).(*syntax.CreateTable)
	tbl := catalog.NewTable(200)
	for _, c := range ct.Columns {
		typ, err := sqlmodel.TypeOf(c.Type)
		if err != nil {
			t.Fatal(err)
		}
		must(tbl.AddColumn(c.Name.Name, typ))
	}
	if err := tbl.SetPrimaryKey("ex_pk", []catalog.ColumnID{tbl.Columns[0].ID}); err != nil {
		t.Fatal(err)
	}
	c := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := c.PutTable("ex", tbl); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(c)
	date := must(timeval.ParseDate("2026-01-15"))
	iv := must(timeval.ParseInterval("1d"))
	row := []sqlmodel.Value{
		history.Int64Value(1), history.Int64Value(7), history.Uint64Value(3), history.Float64Value(1.5), history.DecimalValue("2.5000"),
		history.DecimalValue("999999999999999999999999999999999999.99"), history.StringValue("a%b"), history.BytesValue([]byte{0, 0xff}),
		history.TimestampValue(1768467600, 0), sqlmodel.DateValue(date), sqlmodel.IntervalValue(iv),
		history.ArrayValue(history.Int64Value(1), history.Int64Value(2), history.Int64Value(3)), history.MapValue(history.MapEntry{Key: history.StringValue("a"), Value: history.Int64Value(1)}),
		history.StructValue(history.Int64Value(5), history.NullValue(), history.StructValue(history.DecimalValue("1.2500"), history.ArrayValue())),
		history.JSONValue(`{"a":1,"b":{"c":[1,2,{"d":"x"}]},"n":null,"s":"str"}`),
	}
	if err := st.Put(200, row); err != nil {
		t.Fatal(err)
	}
	return st
}

// The model gives the values and the errors that the rules of the
// expressions give, with the examples of the rules, on a row of ex, through
// the binding of the statement and its evaluation by the bound positions.
func TestTheModelGivesWhatTheRulesOfTheExpressionsSay(t *testing.T) {
	st := exState(t)
	for _, tc := range []struct {
		expr   string
		params []sqlmodel.Value
		want   string
	}{
		// Integers divide toward 0, the remainder has the sign of the left
		// operand, and a result outside the range fails.
		{"5 / 2", nil, `[{"int64":2}]`},
		{"-5 / 2", nil, `[{"int64":-2}]`},
		{"-5 % 2", nil, `[{"int64":-1}]`},
		{"i / 0", nil, "error DIVISION_BY_ZERO"},
		{"$p1 / -1", []sqlmodel.Value{history.Int64Value(math.MinInt64)}, "error VALUE_OUT_OF_RANGE"},
		{"abs($p1)", []sqlmodel.Value{history.Int64Value(math.MinInt64)}, "error VALUE_OUT_OF_RANGE"},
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
		{"ts - ts", nil, `[{"interval":"0s"}]`},
		{"ts + 1d", nil, `[{"timestamp":"2026-01-16T09:00:00Z"}]`},
		{"1h30m", nil, `[{"interval":"1h30m"}]`},
		{"-1h30m", nil, `[{"interval":"-1h30m"}]`},
		{"1.5s", nil, `[{"interval":"1s500ms"}]`},
		{"1.0B", nil, `[{"int64":1}]`},
		{"1.5" + strings.Repeat("0", 40) + "KiB", nil, `[{"int64":1536}]`},
		{strings.Repeat("0", 320) + "1B", nil, `[{"int64":1}]`},
		{"1.5GiB", nil, `[{"int64":1610612736}]`},
		{"-64KiB", nil, `[{"int64":-65536}]`},
		{"d = 1KiB", nil, `[{"bool":false}]`},
		{"0.5B", nil, "error INVALID_VALUE"},
		{"0.3KiB", nil, "error INVALID_VALUE"},
		{"dt + 1d", nil, `[{"date":"2026-01-16"}]`},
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
		{"time_bucket(1d, ts)", nil, `[{"timestamp":"2026-01-15T00:00:00Z"}]`},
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
		{"dt + 1h", nil, "error INVALID_VALUE"},
		{"dt - DATE '2026-01-01'", nil, `[{"int64":14}]`},
		{"iv * 3", nil, `[{"interval":"3d"}]`},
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
		// A tuple compares place by place, as AND does, and keeps the NULLs
		// of each tuple apart.
		{"(5, 9) NOT IN ((1, NULL))", nil, `[{"bool":true}]`},
		{"(1, 9) NOT IN ((1, NULL))", nil, `[{"null":true}]`},
		{"(i, k) IN ((7, 1), (NULL, 2))", nil, `[{"bool":true}]`},
		{"(i, k) IN ((NULL, 2), (7, NULL))", nil, `[{"null":true}]`},
		{"(i, k) IN ((NULL, 2), (8, NULL))", nil, `[{"bool":false}]`},
		{"(i, k) NOT IN (SELECT ex.k, ex.i FROM ex)", nil, `[{"bool":true}]`},
		{"(k, i) IN (SELECT ex.k, ex.i FROM ex)", nil, `[{"bool":true}]`},
		{"(k, 7) IN (SELECT ex.k, NULL FROM ex)", nil, `[{"null":true}]`},
		{"i BETWEEN NULL AND 10", nil, `[{"null":true}]`},
		{"i BETWEEN 10 AND NULL", nil, `[{"null":true}]`},
		{"i NOT BETWEEN 10 AND NULL", nil, `[{"null":true}]`},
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
			b, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT "+tc.expr+" FROM ex"), tc.params)
			if err != nil {
				t.Fatal(err)
			}
			res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
			var got string
			var fe *sqlmodel.FailError
			switch {
			case errors.As(err, &fe):
				got = "error " + fe.Fails.String()
			case err != nil:
				t.Fatal(err)
			case res.Fails != 0:
				got = history.RowText([]sqlmodel.Value{res.Rows[0][0]}) + " or error " + res.Fails.String()
			default:
				got = history.RowText([]sqlmodel.Value{res.Rows[0][0]})
			}
			if got != tc.want {
				t.Errorf("the model gives %s, want %s", got, tc.want)
			}
		})
	}
}

func TestArrayEqualityUsesThreeValuedLogic(t *testing.T) {
	const createArrEq = "CREATE TABLE arr_eq (k INT64, ai Array(INT64), " +
		"sn Array(Struct(x Nullable(INT64))), " +
		"ast Array(Struct(x Nullable(INT64), y INT64)), " +
		"bst Array(Struct(x Nullable(INT64), y INT64)), " +
		"est Array(Struct(x Nullable(INT64), y INT64)), PRIMARY KEY (k))"
	ct := parse(t, createArrEq).(*syntax.CreateTable)
	tbl := catalog.NewTable(201)
	for _, c := range ct.Columns {
		typ, err := sqlmodel.TypeOf(c.Type)
		if err != nil {
			t.Fatal(err)
		}
		must(tbl.AddColumn(c.Name.Name, typ))
	}
	if err := tbl.SetPrimaryKey("arr_eq_pk", []catalog.ColumnID{tbl.Columns[0].ID}); err != nil {
		t.Fatal(err)
	}
	cat := sqlmodel.NewCatalog(sqlmodel.DefaultTenantLayout())
	if err := cat.PutTable("arr_eq", tbl); err != nil {
		t.Fatal(err)
	}
	st := sqlmodel.NewState(cat)
	row := []sqlmodel.Value{
		history.Int64Value(1),
		history.ArrayValue(history.Int64Value(1), history.Int64Value(2)),
		history.ArrayValue(history.StructValue(history.NullValue())),
		history.ArrayValue(history.StructValue(history.NullValue(), history.Int64Value(1))),
		history.ArrayValue(history.StructValue(history.NullValue(), history.Int64Value(2))),
		history.ArrayValue(),
	}
	if err := st.Put(201, row); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		expr string
		want string
	}{
		{"sn = sn", `[{"null":true}]`},
		{"sn != sn", `[{"null":true}]`},
		{"ast = ast", `[{"null":true}]`},
		{"ast != ast", `[{"null":true}]`},
		{"ast = bst", `[{"bool":false}]`},
		{"ast != bst", `[{"bool":true}]`},
		{"ast = est", `[{"bool":false}]`},
		{"ast != est", `[{"bool":true}]`},
		{"ai = ai", `[{"bool":true}]`},
		{"ai != ai", `[{"bool":false}]`},
		{"ast IS NOT DISTINCT FROM ast", `[{"bool":true}]`},
		{"CASE WHEN k = 0 THEN ast END = ast", `[{"null":true}]`},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			b, err := sqlmodel.Bind(st.Catalog(), parse(t, "SELECT "+tc.expr+" FROM arr_eq"), nil)
			if err != nil {
				t.Fatal(err)
			}
			res, err := sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
			if err != nil {
				t.Fatal(err)
			}
			if got := history.RowText([]sqlmodel.Value{res.Rows[0][0]}); got != tc.want {
				t.Errorf("%s = %s, want %s", tc.expr, got, tc.want)
			}
		})
	}
}

func TestIntervalLiteralDoesNotAdoptSiblingType(t *testing.T) {
	st := exState(t)
	for _, sql := range []string{
		"SELECT COALESCE(1d, s) FROM ex",
		"SELECT (1d, k) IN ((s, 1)) FROM ex",
	} {
		b, err := sqlmodel.Bind(st.Catalog(), parse(t, sql), nil)
		if err == nil {
			_, err = sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
		}
		if !sqlmodel.NotRun(err) {
			t.Errorf("%s = %v, want NotRunForm", sql, err)
		}
	}
}

func TestIntervalDoesNotCoerceString(t *testing.T) {
	st := exState(t)
	for _, sql := range []string{
		"SELECT k FROM ex WHERE 1h = '1h'",
		"SELECT k FROM ex WHERE '1h' < 2h",
	} {
		b, err := sqlmodel.Bind(st.Catalog(), parse(t, sql), nil)
		if err == nil {
			_, err = sqlmodel.NewTx(st, "", sqlmodel.DefaultTenantLayout(), sqlmodel.TxOptions{}).Run(b)
		}
		if !sqlmodel.NotRun(err) {
			t.Errorf("%s = %v, want NotRunForm", sql, err)
		}
	}
}
