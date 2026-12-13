package conformance

import (
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file run the arithmetic: the operators +, -, *, /, %,
// and unary -, on the numeric types and on the times, and the functions
// abs, round, and round_half_even.

// exprCase is an expression, the type of its value, and its value.
type exprCase struct {
	expr string
	typ  string
	want *osmiav1.Value
}

// checkExprs runs one SELECT of the expressions of cases, and fails the
// test when an expression does not have its type and its value.
func (c *client) checkExprs(t *testing.T, cases []exprCase, params ...*osmiav1.Value) {
	t.Helper()
	items := make([]string, len(cases))
	columns := make([]*osmiav1.Column, len(cases))
	row := make([]*osmiav1.Value, len(cases))
	next := 0
	for i, cs := range cases {
		name := "v" + strconv.Itoa(i)
		expr, n := numbered(cs.expr, next)
		next += n
		items[i] = expr + " AS " + name
		columns[i] = &osmiav1.Column{Name: name, Type: cs.typ}
		row[i] = cs.want
	}
	c.checkBoth(t, "SELECT "+strings.Join(items, ", "), params, columns, []*osmiav1.Row{values(row...)}, true)
}

// The instant 2026-01-15T00:00:00Z and its literal.
const (
	arithInstant = castInstant
	arithT0      = "TIMESTAMP '2026-01-15T00:00:00Z'"
)

// Each operator gives the value and the type of its rule on each type that
// it takes: integers round toward 0, and % has the sign of its first
// operand; the type of a DECIMAL result comes from the scales of the
// operands, and / rounds half away from 0; FLOAT64 has no -0.0; a TIMESTAMP
// that moves by an INTERVAL keeps its time zone. A numeric literal next to
// an operand of a numeric type takes its type, on either side, and a number
// for a DECIMAL keeps its own digits. An operand that is NULL gives NULL,
// and NULL alone takes the type of the form of the other operand.
func TestArithmeticGivesTheValueOfItsRule(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const (
				int64Type   = "INT64"
				uint64Type  = "UINT64"
				float64Type = "FLOAT64"
			)
			ten := "CAST(10 AS UINT64)"
			one, third := 1.0, 3.0
			cl.checkExprs(t, []exprCase{
				// INT64, and the order of the operators.
				{"7 + 2", int64Type, int64Value(9)},
				{"7 - 9", int64Type, int64Value(-2)},
				{"7 * -3", int64Type, int64Value(-21)},
				{"7 / 2", int64Type, int64Value(3)},
				{"-7 / 2", int64Type, int64Value(-3)},
				{"7 % 3", int64Type, int64Value(1)},
				{"-7 % 3", int64Type, int64Value(-1)},
				{"7 % -3", int64Type, int64Value(1)},
				{"-9223372036854775808 % -1", int64Type, int64Value(0)},
				{"-9223372036854775808 / 1", int64Type, int64Value(math.MinInt64)},
				{"3037000499 * 3037000499", int64Type, int64Value(9223372030926249001)},
				{"2 + 3 * 4", int64Type, int64Value(14)},
				{"(2 + 3) * 4", int64Type, int64Value(20)},
				{"7 - 2 - 1", int64Type, int64Value(4)},
				{"100 / 10 / 5", int64Type, int64Value(2)},
				{"2 * 3 % 4", int64Type, int64Value(2)},
				{"-(7 - 9)", int64Type, int64Value(2)},
				{"abs(-5)", int64Type, int64Value(5)},
				{"abs(9223372036854775807)", int64Type, int64Value(math.MaxInt64)},
				// UINT64. A literal takes the type of the other operand.
				{ten + " + 18446744073709551605", uint64Type, uint64Value(math.MaxUint64)},
				{ten + " - 10", uint64Type, uint64Value(0)},
				{ten + " * 3", uint64Type, uint64Value(30)},
				{"3 * " + ten, uint64Type, uint64Value(30)},
				{ten + " / 4", uint64Type, uint64Value(2)},
				{ten + " % 4", uint64Type, uint64Value(2)},
				{"abs(" + ten + ")", uint64Type, uint64Value(10)},
				{"1 + " + ten, uint64Type, uint64Value(11)},
				// FLOAT64. A number next to a FLOAT64 takes the nearest
				// value, and -0.0 is 0.0.
				{"1.5e0 + 2.25e0", float64Type, float64Value(3.75)},
				{"1.5e0 - 2.25e0", float64Type, float64Value(-0.75)},
				{"1.5e0 * 2e0", float64Type, float64Value(3)},
				{"1e0 / 3e0", float64Type, float64Value(one / third)},
				{"CAST(1 AS FLOAT64) + 0.1", float64Type, float64Value(1.1)},
				{"0.5 * CAST(3 AS FLOAT64)", float64Type, float64Value(1.5)},
				{"0e0 * -1e0", float64Type, float64Value(0)},
				{"-CAST(0 AS FLOAT64)", float64Type, float64Value(0)},
				{"abs(-2.5e0)", float64Type, float64Value(2.5)},
				// DECIMAL: + and - take the larger scale, * the sum of the
				// scales, and / at least 9 digits after the point.
				{"1.50 + 2.5", "DECIMAL(38, 2)", decimalValue("4.00")},
				{"1.5 - 2.25", "DECIMAL(38, 2)", decimalValue("-0.75")},
				{"1.5 * 2.25", "DECIMAL(38, 3)", decimalValue("3.375")},
				{"0.1 * 0.1", "DECIMAL(38, 2)", decimalValue("0.01")},
				{"1.0 / 3.0", "DECIMAL(38, 9)", decimalValue("0.333333333")},
				{"2.0 / 3.0", "DECIMAL(38, 9)", decimalValue("0.666666667")},
				{"-2.0 / 3.0", "DECIMAL(38, 9)", decimalValue("-0.666666667")},
				{"1.0 / 1024.0", "DECIMAL(38, 9)", decimalValue("0.000976563")},
				{"-1.0 / 1024.0", "DECIMAL(38, 9)", decimalValue("-0.000976563")},
				{"1.0000000000 / 3.0", "DECIMAL(38, 10)", decimalValue("0.3333333333")},
				{"CAST(10.00 AS DECIMAL(12, 2)) * 1.08", "DECIMAL(38, 4)", decimalValue("10.8000")},
				{"1.08 * CAST(10.00 AS DECIMAL(12, 2))", "DECIMAL(38, 4)", decimalValue("10.8000")},
				{"CAST(1.25 AS DECIMAL(5, 2)) + 0.001", "DECIMAL(38, 3)", decimalValue("1.251")},
				{"CAST(10.00 AS DECIMAL(12, 2)) - 1e-3", "DECIMAL(38, 3)", decimalValue("9.999")},
				{"CAST(10.00 AS DECIMAL(12, 2)) / 3", "DECIMAL(38, 9)", decimalValue("3.333333333")},
				{"CAST('99999999999999999999999999999999999998' AS DECIMAL(38, 0)) + 1", "DECIMAL(38, 0)", decimalValue(strings.Repeat("9", 38))},
				{"CAST(0.1 AS DECIMAL(20, 20)) * CAST(0.1 AS DECIMAL(20, 20))", "DECIMAL(38, 38)", decimalValue("0.01" + strings.Repeat("0", 36))},
				{"-CAST(1.5 AS DECIMAL(5, 2))", "DECIMAL(5, 2)", decimalValue("-1.50")},
				{"abs(-1.50)", "DECIMAL(3, 2)", decimalValue("1.50")},
				{"abs(CAST(-1.5 AS DECIMAL(5, 2)))", "DECIMAL(5, 2)", decimalValue("1.50")},
				// round rounds half away from 0, and round_half_even to
				// the even digit. Both give DECIMAL(38, s).
				{"round(2.5, 0)", "DECIMAL(38, 0)", decimalValue("3")},
				{"round(-2.5, 0)", "DECIMAL(38, 0)", decimalValue("-3")},
				{"round_half_even(2.5, 0)", "DECIMAL(38, 0)", decimalValue("2")},
				{"round_half_even(3.5, 0)", "DECIMAL(38, 0)", decimalValue("4")},
				{"round_half_even(-2.5, 0)", "DECIMAL(38, 0)", decimalValue("-2")},
				{"round(1.005, 2)", "DECIMAL(38, 2)", decimalValue("1.01")},
				{"round_half_even(1.005, 2)", "DECIMAL(38, 2)", decimalValue("1.00")},
				{"round(99.95, 1)", "DECIMAL(38, 1)", decimalValue("100.0")},
				{"round(1.5, 3)", "DECIMAL(38, 3)", decimalValue("1.500")},
				{"round(2, 0)", "DECIMAL(38, 0)", decimalValue("2")},
				// A FLOAT64 rounds the decimal number of its text form,
				// and keeps its type.
				{"round(1.5e0, 2)", float64Type, float64Value(1.5)},
				{"round(2.675e0, 2)", float64Type, float64Value(2.68)},
				{"round_half_even(2.665e0, 2)", float64Type, float64Value(2.66)},
				{"round(-2.5e0, 0)", float64Type, float64Value(-3)},
				{"round_half_even(2.5e0, 0)", float64Type, float64Value(2)},
				{"round_half_even(-0.4e0, 0)", float64Type, float64Value(0)},
				{"round(CAST(1 AS FLOAT64) / 3, 4)", float64Type, float64Value(0.3333)},
				{"round(1.7976931348623157e308, 38)", float64Type, float64Value(math.MaxFloat64)},
				{"ROUND(CAST(12345 AS DECIMAL(5, 0)), 2)", "DECIMAL(38, 2)", decimalValue("12345.00")},
				{"round(0.5, 38)", "DECIMAL(38, 38)", decimalValue("0.5" + strings.Repeat("0", 37))},
				{"round(-0.4, -0)", "DECIMAL(38, 0)", decimalValue("0")},
				// The times.
				{arithT0 + " + INTERVAL '1 day 2 hours'", "TIMESTAMP", timestampValue(arithInstant+93600, 0)},
				{arithT0 + " - INTERVAL '30 minutes'", "TIMESTAMP", timestampValue(arithInstant-1800, 0)},
				{"TIMESTAMP '2026-01-16T00:00:00Z' - " + arithT0, "INTERVAL", intervalValue(86400, 0)},
				{arithT0 + " - TIMESTAMP '2026-01-16T00:00:00.5Z'", "INTERVAL", intervalValue(-86400, -500000000)},
				{"CAST(" + arithT0 + " AS TIMESTAMP('Asia/Tokyo')) + INTERVAL '1 hour'", "TIMESTAMP('Asia/Tokyo')", timestampValue(arithInstant+3600, 0)},
				{"CAST(CAST(" + arithT0 + " AS TIMESTAMP('Asia/Tokyo')) - INTERVAL '1 hour' AS STRING)", "STRING", stringValue("2026-01-15T08:00:00.000000+09:00")},
				{"DATE '2026-01-15' + INTERVAL '2 days'", "DATE", dateValue(2026, 1, 17)},
				{"DATE '2026-01-15' + INTERVAL '-1 day'", "DATE", dateValue(2026, 1, 14)},
				{"DATE '2026-03-01' - INTERVAL '24 hours'", "DATE", dateValue(2026, 2, 28)},
				{"DATE '2026-03-01' - DATE '2026-02-01'", int64Type, int64Value(28)},
				{"DATE '2026-02-01' - DATE '2026-03-01'", int64Type, int64Value(-28)},
				{"INTERVAL '1 day' + INTERVAL '2 hours'", "INTERVAL", intervalValue(93600, 0)},
				{"INTERVAL '1 hour' - INTERVAL '90 minutes'", "INTERVAL", intervalValue(-1800, 0)},
				{"INTERVAL '1 hour' * 3", "INTERVAL", intervalValue(10800, 0)},
				{"INTERVAL '1 day' * -2", "INTERVAL", intervalValue(-172800, 0)},
				{"INTERVAL '1 hour' * 2.0", "INTERVAL", intervalValue(7200, 0)},
				{"INTERVAL '7 seconds' / 2", "INTERVAL", intervalValue(3, 500000000)},
				{"INTERVAL '-3 microseconds' / 2", "INTERVAL", intervalValue(0, -1000)},
				{"INTERVAL '1 microsecond' / 2", "INTERVAL", intervalValue(0, 0)},
				{"3 * INTERVAL '1 hour'", "INTERVAL", intervalValue(10800, 0)},
				{"-2 * INTERVAL '1 day'", "INTERVAL", intervalValue(-172800, 0)},
				{"2.0 * INTERVAL '1 hour'", "INTERVAL", intervalValue(7200, 0)},
				{"-INTERVAL '1 day 2 hours'", "INTERVAL", intervalValue(-93600, 0)},
				{"-INTERVAL '-315576000000 seconds'", "INTERVAL", intervalValue(315576000000, 0)},
				{"INTERVAL '1 day' / INTERVAL '1 hour'", int64Type, int64Value(24)},
				{"INTERVAL '-90 minutes' / INTERVAL '1 hour'", int64Type, int64Value(-1)},
				{"INTERVAL '1 microsecond' / INTERVAL '-1 day'", int64Type, int64Value(0)},
				{"INTERVAL '315576000000 seconds' / INTERVAL '1 microsecond'", int64Type, int64Value(315576000000000000)},
				// NULL.
				{"1 + NULL", "Nullable(INT64)", nullValue()},
				{"NULL * 2.5", "Nullable(DECIMAL(38, 2))", nullValue()},
				{"2.5 / NULL", "Nullable(DECIMAL(38, 9))", nullValue()},
				{arithT0 + " + NULL", "Nullable(TIMESTAMP)", nullValue()},
				{arithT0 + " - NULL", "Nullable(INTERVAL)", nullValue()},
				{"NULL - DATE '2026-01-15'", "Nullable(INT64)", nullValue()},
				{"DATE '2026-01-15' + NULL", "Nullable(DATE)", nullValue()},
				{"NULL + INTERVAL '1 day'", "Nullable(INTERVAL)", nullValue()},
				{"INTERVAL '1 day' * NULL", "Nullable(INTERVAL)", nullValue()},
				{"NULL * INTERVAL '1 day'", "Nullable(INTERVAL)", nullValue()},
				{"INTERVAL '1 day' / NULL", "Nullable(INT64)", nullValue()},
				{"-CAST(NULL AS INTERVAL)", "Nullable(INTERVAL)", nullValue()},
				{"round(CAST(NULL AS FLOAT64), 1)", "Nullable(FLOAT64)", nullValue()},
				{"-CAST(NULL AS INT64)", "Nullable(INT64)", nullValue()},
				{"CAST(NULL AS UINT64) % 0", "Nullable(UINT64)", nullValue()},
				{"abs(CAST(NULL AS FLOAT64))", "Nullable(FLOAT64)", nullValue()},
				{"round(NULL, 2)", "Nullable(DECIMAL(38, 2))", nullValue()},
				{"7 + $p1", "Nullable(INT64)", nullValue()},
				{"CAST(NULL + NULL AS INT64)", "Nullable(INT64)", nullValue()},
			}, nullValue())

			// The operators on the values of columns and parameters. A row
			// of NULL gives NULL for each.
			cl.execDDL(t, sqlStep("CREATE TABLE nums (id INT64, i Nullable(INT64), u Nullable(UINT64), d Nullable(DECIMAL(12, 2)), f Nullable(FLOAT64), "+
				"ts Nullable(TIMESTAMP('Asia/Tokyo')), dt Nullable(DATE), iv Nullable(INTERVAL), PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO nums (id, i, u, d, f, ts, dt, iv) VALUES (1, 7, 7, 10.25, 2.5, '2026-01-15T09:00:00', '2026-01-15', '1 day'), (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"))
			const selectNums = "SELECT id, -i AS a, i * CAST($p1 AS INT64) AS b, 2 * u AS c, d * 1.08 AS e, d * CAST($p2 AS DECIMAL(12, 1)) AS p, -d AS g, f / 2 AS h, ts + iv AS k, dt - iv AS m, iv * i AS n, abs(i - 10) AS o FROM nums ORDER BY id"
			numsColumns := []*osmiav1.Column{
				{Name: "id", Type: int64Type}, {Name: "a", Type: "Nullable(INT64)"}, {Name: "b", Type: "Nullable(INT64)"}, {Name: "c", Type: "Nullable(UINT64)"},
				{Name: "e", Type: "Nullable(DECIMAL(38, 4))"}, {Name: "p", Type: "Nullable(DECIMAL(38, 3))"}, {Name: "g", Type: "Nullable(DECIMAL(12, 2))"},
				{Name: "h", Type: "Nullable(FLOAT64)"}, {Name: "k", Type: "Nullable(TIMESTAMP('Asia/Tokyo'))"}, {Name: "m", Type: "Nullable(DATE)"},
				{Name: "n", Type: "Nullable(INTERVAL)"}, {Name: "o", Type: "Nullable(INT64)"},
			}
			null := nullValue()
			cl.checkBoth(t, selectNums, []*osmiav1.Value{int64Value(3), decimalValue("0.5")}, numsColumns, []*osmiav1.Row{
				values(int64Value(1), int64Value(-7), int64Value(21), uint64Value(14), decimalValue("11.0700"), decimalValue("5.125"), decimalValue("-10.25"),
					float64Value(1.25), timestampValue(arithInstant+86400, 0), dateValue(2026, 1, 14), intervalValue(7*86400, 0), int64Value(3)),
				values(int64Value(2), null, null, null, null, null, null, null, null, null, null, null),
			}, true)
			cl.checkBoth(t, "SELECT -iv AS a, i * iv AS b, iv / INTERVAL '1 hour' AS c, round(f / 3, 2) AS d FROM nums ORDER BY id", nil, []*osmiav1.Column{
				{Name: "a", Type: "Nullable(INTERVAL)"}, {Name: "b", Type: "Nullable(INTERVAL)"}, {Name: "c", Type: "Nullable(INT64)"}, {Name: "d", Type: "Nullable(FLOAT64)"},
			}, []*osmiav1.Row{
				values(intervalValue(-86400, 0), intervalValue(7*86400, 0), int64Value(24), float64Value(0.83)),
				values(null, null, null, null),
			}, true)
			idColumn := []*osmiav1.Column{{Name: "id", Type: int64Type}}
			one1 := []*osmiav1.Row{values(int64Value(1))}
			cl.checkBoth(t, "SELECT id FROM nums WHERE i * 2 > 10", nil, idColumn, one1, false)
			cl.checkBoth(t, "SELECT id FROM nums WHERE id = 3 - 2", nil, idColumn, one1, false)
			cl.checkBoth(t, "SELECT id FROM nums WHERE d * 2 = 20.50 AND ts + INTERVAL '1 hour' > $p1", []*osmiav1.Value{timestampValue(arithInstant, 0)}, idColumn, one1, false)

			// A value that a statement writes keeps the digits of the
			// column: the quotient of / is not rounded to them.
			cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}, sqlStep("UPDATE nums SET d = d / 4"))
			cl.batch(t, sqlStep("UPDATE nums SET d = round(d / 4, 2), i = i + 1, u = u * 2, f = f - 0.5, ts = ts + INTERVAL '1 hour', dt = dt + INTERVAL '1 day', iv = iv / 2"))
			cl.checkBoth(t, "SELECT d, i, u, f, ts, dt, iv FROM nums ORDER BY id", nil, []*osmiav1.Column{
				{Name: "d", Type: "Nullable(DECIMAL(12, 2))"}, {Name: "i", Type: "Nullable(INT64)"}, {Name: "u", Type: "Nullable(UINT64)"}, {Name: "f", Type: "Nullable(FLOAT64)"},
				{Name: "ts", Type: "Nullable(TIMESTAMP('Asia/Tokyo'))"}, {Name: "dt", Type: "Nullable(DATE)"}, {Name: "iv", Type: "Nullable(INTERVAL)"},
			}, []*osmiav1.Row{
				values(decimalValue("2.56"), int64Value(8), uint64Value(14), float64Value(2), timestampValue(arithInstant+3600, 0), dateValue(2026, 1, 16), intervalValue(43200, 0)),
				values(null, null, null, null, null, null, null),
			}, true)
		},
	})
}

// A value that its type does not hold fails with VALUE_OUT_OF_RANGE, a
// division or % by 0 with DIVISION_BY_ZERO, and an INTERVAL that is not a
// whole number of days next to a DATE with INVALID_VALUE: each when the
// statement computes it. Operands of types that the operator does not take,
// in that order, fail with TYPE_MISMATCH at the operator before the
// statement reads a row; so do a literal that is not exact in the type of
// the other operand, and a scale of round that is not an integer literal
// from 0 to 38, with VALUE_OUT_OF_RANGE. A call with another number of
// arguments fails with SQL_SYNTAX. A failed batch writes nothing.
func TestArithmeticFailsWithTheErrorOfItsRule(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			write := sqlStep("UPDATE items SET name = 'changed'")
			outOfRange := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, sql := range []string{
				"SELECT 9223372036854775807 + 1 AS n",
				"SELECT -9223372036854775807 - 2 AS n",
				"SELECT 4611686018427387904 * 2 AS n",
				"SELECT -9223372036854775808 * -1 AS n",
				"SELECT -9223372036854775808 / -1 AS n",
				"SELECT abs(-9223372036854775808) AS n",
				"SELECT -(qty - 9223372036854775807 - 1) AS n FROM items",
				"SELECT CAST(0 AS UINT64) - 1 AS n",
				"SELECT CAST('18446744073709551615' AS UINT64) + 1 AS n",
				"SELECT CAST(4294967296 AS UINT64) * 4294967296 AS n",
				"SELECT 1e308 * 10e0 AS n",
				"SELECT -1.7976931348623157e308 - 1.7976931348623157e308 AS n",
				"SELECT 1e308 / 1e-308 AS n",
				"SELECT CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)) + 1 AS n",
				"SELECT CAST('-99999999999999999999999999999999999999' AS DECIMAL(38, 0)) - 1 AS n",
				"SELECT CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)) + 0.5 AS n",
				"SELECT CAST('10000000000000000000' AS DECIMAL(20, 0)) * CAST('10000000000000000000' AS DECIMAL(20, 0)) AS n",
				"SELECT CAST('0.00000000000000000001' AS DECIMAL(20, 20)) * CAST('0.00000000000000000001' AS DECIMAL(20, 20)) AS n",
				"SELECT CAST('99999999999999999999999999999' AS DECIMAL(29, 0)) / 0.1 AS n",
				"SELECT round(CAST('9999999999999999999999999999999999999' AS DECIMAL(37, 0)), 2) AS n",
				"SELECT round_half_even(CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)), 1) AS n",
				"SELECT TIMESTAMP '9999-12-31T23:59:59Z' + INTERVAL '1 second' AS n",
				"SELECT TIMESTAMP '0001-01-01T00:00:00Z' - INTERVAL '1 microsecond' AS n",
				"SELECT DATE '9999-12-31' + INTERVAL '1 day' AS n",
				"SELECT DATE '0001-01-01' - INTERVAL '1 day' AS n",
				"SELECT INTERVAL '315576000000 seconds' + INTERVAL '1 microsecond' AS n",
				"SELECT INTERVAL '-315576000000 seconds' - INTERVAL '1 microsecond' AS n",
				"SELECT INTERVAL '200000000000 seconds' * 2 AS n",
				"SELECT INTERVAL '1 day' * 9223372036854775807 AS n",
				"SELECT 200000000000 * INTERVAL '2 seconds' AS n",
				"SELECT -9223372036854775808 * INTERVAL '1 microsecond' AS n",
				// The literals that the type of the other operand does not
				// hold, and the scales of round out of its range: the check
				// of the statement refuses them.
				"SELECT qty + 1.5 AS n FROM items",
				"SELECT CAST(1 AS UINT64) + -1 AS n",
				"SELECT INTERVAL '1 day' * 1.5 AS n",
				"SELECT round(1.5, 39) AS n",
				"SELECT round_half_even(1.5, -1) AS n",
				"SELECT round(1.5, 99999999999999999999) AS n",
				"SELECT round(1.5e0, 39) AS n",
				"SELECT round_half_even(1.5e0, -1) AS n",
				"UPDATE items SET qty = qty - 9223372036854775807 - 2",
			} {
				cl.fails(t, outOfRange, write, sqlStep(sql))
			}
			byZero := failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}
			for _, step := range []*osmiav1.SqlStep{
				sqlStep("SELECT 1 / 0 AS n"),
				sqlStep("SELECT 1 % 0 AS n"),
				sqlStep("SELECT 1 / qty AS n FROM items"),
				sqlStep("SELECT 1 % $p1 AS n", int64Value(0)),
				sqlStep("SELECT CAST(1 AS UINT64) / 0 AS n"),
				sqlStep("SELECT CAST(1 AS UINT64) % 0 AS n"),
				sqlStep("SELECT 1e0 / 0e0 AS n"),
				sqlStep("SELECT 0e0 / 0e0 AS n"),
				sqlStep("SELECT 1.5 / 0.00 AS n"),
				sqlStep("SELECT 0.0 / 0.0 AS n"),
				sqlStep("SELECT INTERVAL '1 day' / 0 AS n"),
				sqlStep("SELECT INTERVAL '1 day' / INTERVAL '0 seconds' AS n"),
				sqlStep("UPDATE items SET qty = 1 / qty"),
			} {
				cl.fails(t, byZero, write, step)
			}
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			for _, sql := range []string{
				"SELECT DATE '2026-01-15' + INTERVAL '1 hour' AS n",
				"SELECT DATE '2026-01-15' - INTERVAL '1 day 1 microsecond' AS n",
			} {
				cl.fails(t, invalid, write, sqlStep(sql))
			}
			for _, cs := range []struct {
				sql string
				// at is the text at sqlOffset: its first occurrence in the
				// statement.
				at     string
				params []*osmiav1.Value
			}{
				{"SELECT INTERVAL '1 day' + TIMESTAMP '2026-01-15T00:00:00Z' AS n", "+", nil},
				{"SELECT INTERVAL '1 day' * INTERVAL '1 day' AS n", "*", nil},
				{"SELECT 2 / INTERVAL '1 day' AS n", "/", nil},
				{"SELECT INTERVAL '1 day' + DATE '2026-01-15' AS n", "+", nil},
				{"SELECT TIMESTAMP '2026-01-15T00:00:00Z' + TIMESTAMP '2026-01-15T00:00:00Z' AS n", "+", nil},
				{"SELECT DATE '2026-01-15' * 2 AS n", "*", nil},
				{"SELECT TIMESTAMP '2026-01-15T00:00:00Z' + '1 day' AS n", "+", nil},
				{"SELECT NULL + TIMESTAMP '2026-01-15T00:00:00Z' AS n", "+", nil},
				{"SELECT INTERVAL '1 day' * NULL * INTERVAL '1 day' AS n", "* INTERVAL", nil},
				{"SELECT qty + CAST(1 AS UINT64) AS n FROM items", "+", nil},
				{"SELECT 1.5 + 2 AS n", "+", nil},
				{"SELECT qty * CAST(1 AS FLOAT64) AS n FROM items", "*", nil},
				{"SELECT qty + $p1 AS n FROM items", "$p1", []*osmiav1.Value{decimalValue("1.5")}},
				{"SELECT 1.5 % 1.0 AS n", "%", nil},
				{"SELECT 1e0 % 2e0 AS n", "%", nil},
				{"SELECT 'a' * 2 AS n", "*", nil},
				{"SELECT TRUE - 1 AS n", "-", nil},
				{"SELECT -CAST(1 AS UINT64) AS n", "-", nil},
				{"SELECT -DATE '2026-01-15' AS n", "-", nil},
				{"SELECT -name AS n FROM items", "-", nil},
				{"SELECT abs('a') AS n", "'a'", nil},
				{"SELECT abs(INTERVAL '1 day') AS n", "INTERVAL", nil},
				{"SELECT round(qty, 2) AS n FROM items", "qty", nil},
				{"SELECT round(INTERVAL '1 day', 2) AS n", "INTERVAL", nil},
				{"SELECT round(1.5e0, $p1) AS n", "$p1", []*osmiav1.Value{int64Value(1)}},
				{"SELECT round(1.5, $p1) AS n", "$p1", []*osmiav1.Value{int64Value(1)}},
				{"SELECT round(1.5, 1.0) AS n", "1.0", nil},
				{"SELECT round_half_even(1.5, NULL) AS n", "NULL", nil},
				{"SELECT round(1.5, 1 + 1) AS n", "1 + 1", nil},
				{"UPDATE items SET qty = qty / INTERVAL '1 day'", "/", nil},
			} {
				want := failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(cs.sql, cs.at))}}
				cl.fails(t, want, write, sqlStep(cs.sql, cs.params...))
			}
			for _, cs := range []struct{ sql, at string }{
				{"SELECT abs() AS n", "abs"},
				{"SELECT abs(1, 2) AS n", "abs"},
				{"SELECT round(1.5) AS n", "round"},
				{"SELECT round_half_even(1.5, 1, 2) AS n", "round_half_even"},
			} {
				want := failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(cs.sql, cs.at))}}
				cl.fails(t, want, write, sqlStep(cs.sql))
			}
			// A row that WHERE leaves out does not fail, and the failed
			// batches wrote nothing.
			cl.checkBoth(t, "SELECT 1 / qty AS n FROM items WHERE qty <> 0", nil, []*osmiav1.Column{{Name: "n", Type: "Nullable(INT64)"}}, nil, false)
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, []*osmiav1.Row{item(1, "a", ptr(0))}, false)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createItems))
		admin.batch(t, sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'a', 0)"))
	})
}

// decimalOperand is a DECIMAL operand of the test against math/big: an
// expression of the value of DECIMAL(p, s), its scale s, and its value.
type decimalOperand struct {
	expr  string
	scale int
	value *big.Rat
}

// randomDecimal returns an operand of a random type DECIMAL(p, s) with a
// random value of the type. Most types have few digits, so that many
// results fit in 38 digits, and some have 38.
func randomDecimal(r *rand.Rand) decimalOperand {
	p := 1 + r.IntN(r.IntN(38)+1)
	if r.IntN(10) == 0 {
		p = 38
	}
	s := r.IntN(p + 1)
	digits := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte('0' + r.IntN(10))
		}
		return string(b)
	}
	text := "0" + digits(r.IntN(p-s+1))
	if s > 0 {
		text += "." + digits(r.IntN(s+1)) + "0"
	}
	if r.IntN(2) == 0 {
		text = "-" + text
	}
	v, _ := new(big.Rat).SetString(text)
	return decimalOperand{expr: "CAST('" + text + "' AS DECIMAL(" + strconv.Itoa(p) + ", " + strconv.Itoa(s) + "))", scale: s, value: v}
}

// halfwayDecimal returns an operand whose value has all the digits of its
// scale, which is 9 or more, and ends with the digit 5: its half, and the
// value rounded to one digit less, are exactly halfway between two numbers
// of the scale of the result.
func halfwayDecimal(r *rand.Rand) decimalOperand {
	s := 9 + r.IntN(20)
	p := s + r.IntN(38-s+1)
	digits := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte('0' + r.IntN(10))
		}
		return string(b)
	}
	text := "0" + digits(r.IntN(p-s+1)) + "." + digits(s-1) + "5"
	if r.IntN(2) == 0 {
		text = "-" + text
	}
	v, _ := new(big.Rat).SetString(text)
	return decimalOperand{expr: "CAST('" + text + "' AS DECIMAL(" + strconv.Itoa(p) + ", " + strconv.Itoa(s) + "))", scale: s, value: v}
}

// pow10Rat returns 10^n.
func pow10Rat(n int) *big.Rat {
	return new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil))
}

// roundRat returns v rounded to s digits after the point. A value halfway
// between two such numbers goes away from 0, or to the even one when even
// is true.
func roundRat(v *big.Rat, s int, even bool) *big.Rat {
	x := new(big.Rat).Mul(new(big.Rat).Abs(v), pow10Rat(s))
	q, rest := new(big.Int).QuoRem(x.Num(), x.Denom(), new(big.Int))
	switch c := new(big.Rat).SetFrac(rest, x.Denom()).Cmp(big.NewRat(1, 2)); {
	case c > 0, c == 0 && (!even || q.Bit(0) == 1):
		q.Add(q, big.NewInt(1))
	}
	out := new(big.Rat).SetFrac(q, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(s)), nil))
	if v.Sign() < 0 {
		out.Neg(out)
	}
	return out
}

// inDecimal38 reports whether DECIMAL(38, s) holds v exactly.
func inDecimal38(v *big.Rat, s int) bool {
	x := new(big.Rat).Mul(v, pow10Rat(s))
	return x.IsInt() && new(big.Rat).Abs(x).Cmp(pow10Rat(38)) < 0
}

// DECIMAL +, -, *, /, round, and round_half_even give the results that
// math/big.Rat computes, on generated values of generated types: the exact
// sum, difference, and product, and the quotient and the rounded value at
// the scale of the rule, in a DECIMAL(38, s) with the s of the rule. Some
// values are exactly halfway at the scale of the result, which / and round
// round away from 0, and round_half_even to the even digit. A result that
// DECIMAL(38, s) does not hold fails with VALUE_OUT_OF_RANGE.
func TestDecimalArithmeticAgreesWithMathBig(t *testing.T) {
	parallel(t)
	type result struct {
		expr  string
		scale int
		value *big.Rat
		fits  bool
	}
	r := rand.New(rand.NewPCG(0x617269746821, 1))
	var results []result
	for range 120 {
		a, b := randomDecimal(r), randomDecimal(r)
		add := func(op string, scale int, v *big.Rat) {
			results = append(results, result{a.expr + " " + op + " " + b.expr, scale, v, inDecimal38(v, scale)})
		}
		add("+", max(a.scale, b.scale), new(big.Rat).Add(a.value, b.value))
		add("-", max(a.scale, b.scale), new(big.Rat).Sub(a.value, b.value))
		add("*", min(a.scale+b.scale, 38), new(big.Rat).Mul(a.value, b.value))
		if b.value.Sign() != 0 {
			s := max(a.scale, b.scale, 9)
			add("/", s, roundRat(new(big.Rat).Quo(a.value, b.value), s, false))
		}
		s := r.IntN(39)
		for name, even := range map[string]bool{"round": false, "round_half_even": true} {
			v := roundRat(a.value, s, even)
			results = append(results, result{name + "(" + a.expr + ", " + strconv.Itoa(s) + ")", s, v, inDecimal38(v, s)})
		}
	}
	for range 40 {
		h := halfwayDecimal(r)
		two := int64(2)
		if r.IntN(2) == 0 {
			two = -2
		}
		v := roundRat(new(big.Rat).Quo(h.value, big.NewRat(two, 1)), h.scale, false)
		results = append(results, result{h.expr + " / CAST('" + strconv.FormatInt(two, 10) + "' AS DECIMAL(1, 0))", h.scale, v, inDecimal38(v, h.scale)})
		for name, even := range map[string]bool{"round": false, "round_half_even": true} {
			v := roundRat(h.value, h.scale-1, even)
			results = append(results, result{name + "(" + h.expr + ", " + strconv.Itoa(h.scale-1) + ")", h.scale - 1, v, inDecimal38(v, h.scale-1)})
		}
	}
	var fit, out []result
	for _, res := range results {
		if res.fits {
			fit = append(fit, res)
		} else {
			out = append(out, res)
		}
	}
	if len(fit) < len(results)/2 || len(out) < 10 {
		t.Fatalf("the generator gave %d results that fit and %d that do not; the test wants both", len(fit), len(out))
	}
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for chunk := range slices.Chunk(fit, 100) {
				cases := make([]exprCase, len(chunk))
				for i, res := range chunk {
					cases[i] = exprCase{res.expr, "DECIMAL(38, " + strconv.Itoa(res.scale) + ")", decimalValue(res.value.FloatString(res.scale))}
				}
				cl.checkExprs(t, cases)
			}
			for _, res := range out {
				cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}, sqlStep("SELECT "+res.expr+" AS n"))
			}
		},
	}, nil)
}
