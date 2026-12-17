package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// A literal has the type of its form where its place expects none: a
// number INT64, DECIMAL with the digits that it writes, or FLOAT64, a
// string STRING, X'...' BYTES, a typed literal its type, and ARRAY[...],
// STRUCT(...), and MAP[...] the types of their parts.
func TestALiteralOfEachFormHasItsType(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cases := []struct {
				expr, typ string
				want      *osmiav1.Value
			}{
				{"42", "INT64", int64Value(42)},
				{"-9223372036854775808", "INT64", int64Value(-9223372036854775808)},
				{"1.50", "DECIMAL(3, 2)", decimalValue("1.50")},
				{".5", "DECIMAL(1, 1)", decimalValue("0.5")},
				{"-12.", "DECIMAL(2, 0)", decimalValue("-12")},
				{"1.5e2", "FLOAT64", float64Value(150)},
				{"1e-400", "FLOAT64", float64Value(0)},
				{"'it''s'", "STRING", stringValue("it's")},
				{"X'DEADbeef'", "BYTES", bytesValue(0xde, 0xad, 0xbe, 0xef)},
				{"FALSE", "BOOL", boolValue(false)},
				{"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", "UUID", uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")},
				{"TIMESTAMP '2026-01-15T09:00:00.5+09:00'", "TIMESTAMP", timestampValue(castInstant, 500000000)},
				{"DATE '2026-01-15'", "DATE", dateValue(2026, 1, 15)},
				{"INTERVAL '-1 hour -30 minutes'", "INTERVAL", intervalValue(-5400, 0)},
				{`JSON '{ "b": 1.10, "a": [] }'`, "JSON", jsonValue(`{"a":[],"b":1.10}`)},
				{"ARRAY['a', 'b']", "Array(STRING)", arrayValue(stringValue("a"), stringValue("b"))},
				{"ARRAY[1.5, 22.25]", "Array(DECIMAL(4, 2))", arrayValue(decimalValue("1.50"), decimalValue("22.25"))},
				{"STRUCT(1 AS id, 'x' AS name)", "Struct(id INT64, name STRING)", structValue(int64Value(1), stringValue("x"))},
				{"MAP['size' => 'L', 'color' => 'red']", "Map(STRING, STRING)", mapValue(stringValue("color"), stringValue("red"), stringValue("size"), stringValue("L"))},
				{"MAP[DATE '2026-01-15' => ARRAY[TRUE]]", "Map(DATE, Array(BOOL))", mapValue(dateValue(2026, 1, 15), arrayValue(boolValue(true)))},
			}
			var items []string
			var columns []*osmiav1.Column
			var row []*osmiav1.Value
			for i, cs := range cases {
				name := "v" + strconv.Itoa(i)
				items = append(items, cs.expr+" AS "+name)
				columns = append(columns, &osmiav1.Column{Name: name, Type: cs.typ})
				row = append(row, cs.want)
			}
			cl.checkBoth(t, "SELECT "+strings.Join(items, ", "), nil, columns, []*osmiav1.Row{values(row...)}, true)
		},
	}, nil)
}

// A literal that a statement writes to a column takes the type of the
// column, when the type holds its value: a number exactly, or the nearest
// FLOAT64, and a string the types UUID, TIMESTAMP, DATE, INTERVAL, and JSON.
// An operand of a comparison takes the type of the other operand in the same
// way. A literal that the type does not hold fails, and no other type takes
// a literal: the statement fails with TYPE_MISMATCH.
func TestALiteralTakesTheTypeOfItsPlace(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			columns := []*osmiav1.Column{
				{Name: "id", Type: "INT64"}, {Name: "u", Type: "UINT64"}, {Name: "d", Type: "DECIMAL(12, 2)"}, {Name: "f", Type: "FLOAT64"},
				{Name: "uu", Type: "UUID"}, {Name: "tz", Type: "TIMESTAMP"}, {Name: "dt", Type: "DATE"}, {Name: "iv", Type: "INTERVAL"},
				{Name: "j", Type: "JSON"}, {Name: "a", Type: "Array(DECIMAL(12, 2))"}, {Name: "r", Type: "Nullable(Struct(x INT64, y Nullable(STRING)))"},
				{Name: "m", Type: "Map(STRING, Array(UINT64))"},
			}
			rows := []*osmiav1.Row{
				values(int64Value(2), uint64Value(0), decimalValue("100.00"), float64Value(1), uuidValue("00000000-0000-0000-0000-000000000000"), timestampValue(castInstant, 0),
					dateValue(1, 1, 1), intervalValue(0, 0), jsonValue("null"), arrayValue(), structValue(int64Value(2), stringValue("z")), mapValue()),
				values(int64Value(1), uint64Value(18446744073709551615), decimalValue("0.50"), float64Value(0.1), uuidValue("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), timestampValue(castInstant, 0),
					dateValue(2026, 1, 15), intervalValue(1800, 0), jsonValue(`{"a":1}`), arrayValue(decimalValue("1.00"), decimalValue("2.50"), decimalValue("10.00")),
					structValue(int64Value(1), nullValue()), mapValue(stringValue("k"), arrayValue(uint64Value(1)))),
			}
			cl.checkBoth(t, "SELECT * FROM placed ORDER BY u", nil, columns, rows, true)

			// An operand of a comparison takes the type of the other operand.
			// A number for a DECIMAL keeps its own digits.
			ids := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			one := []*osmiav1.Row{values(int64Value(1))}
			for _, where := range []string{
				"u = 18446744073709551615", "u > 0", "18446744073709551615 = u", "d = 0.50", "d = 0.5", "d < 0.501", "d < 1", "f = 0.1",
				"uu = '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", "dt = '2026-01-15'", "iv > '0 seconds'", "u = 18446744073709551615 AND tz = '2026-01-15T09:00:00+09:00'",
				"u > 0 AND tz = TIMESTAMP '2026-01-15T00:00:00Z'", "'2026-01-15' = DATE '2026-01-15' AND u > 0",
			} {
				cl.checkBoth(t, "SELECT id FROM placed WHERE "+where, nil, ids, one, false)
			}
			cl.checkBoth(t, "SELECT id FROM placed WHERE d = 0.501", nil, ids, nil, false)
			cl.checkBoth(t, "SELECT id FROM placed ORDER BY u DESC LIMIT 1.0", nil, ids, one, true)
			cl.checkBoth(t, "SELECT id FROM placed ORDER BY u DESC LIMIT 1e0", nil, ids, one, true)

			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			outOfRange := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			mismatch := func(at int) failure {
				return failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(at)}}
			}
			const insert = "INSERT INTO placed (id, u, d, f, uu, tz, dt, iv, j, a, r, m) VALUES (3, 3, 0, 0, '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091', '2026-01-15T09:00:00+09:00', '2026-01-15', '1 day', '1', ARRAY[], NULL, MAP[])"
			for _, cs := range []struct {
				old, new string
				want     failure
			}{
				{"(3, 3,", "(3, -1,", outOfRange},
				{"(3, 3,", "(3, 1.5,", outOfRange},
				{"(3, 3,", "(1.5, 3,", outOfRange},
				{"3, 0, 0,", "3, 1.234, 0,", outOfRange},
				{"3, 0, 0,", "3, 10000000000, 0,", outOfRange},
				{"3, 0, 0,", "3, 0, 1e400,", outOfRange},
				{"'0193a4b2-", "'0193a4b2_", invalid},
				{"'2026-01-15'", "'2026-02-30'", invalid},
				{"'2026-01-15T09:00:00+09:00'", "'2026-01-15T09:00:00'", invalid},
				{"'2026-01-15T09:00:00+09:00'", "'0000-12-31T23:59:59Z'", outOfRange},
				{"'1 day'", "'3652501 days'", outOfRange},
				{"'1', ARRAY", "'{', ARRAY", invalid},
				{"ARRAY[]", "ARRAY[1.234]", outOfRange},
				{"ARRAY[]", "ARRAY[NULL]", invalid},
				{"NULL, MAP", "STRUCT(NULL, 'a'), MAP", invalid},
				{"MAP[]", "MAP['a' => ARRAY[], 'a' => ARRAY[]]", invalid},
				{"MAP[]", "MAP['a' => ARRAY[-1]]", outOfRange},
				{"(3, 3,", "(X'abc', 3,", invalid},
			} {
				cl.fails(t, cs.want, sqlStep(strings.Replace(insert, cs.old, cs.new, 1)))
			}
			for _, cs := range []struct {
				sql  string
				want failure
			}{
				{"SELECT id FROM placed WHERE uu = 'x'", invalid},
				{"SELECT id FROM placed WHERE u = -1", outOfRange},
				{"SELECT TIMESTAMP '2026-01-15T09:00:00' AS t", invalid},
				{"SELECT id FROM placed LIMIT 1.5", outOfRange},
				{"SELECT id FROM placed WHERE u = '1'", mismatch(30)},
				{"SELECT id FROM placed WHERE d = 'x'", mismatch(30)},
				{"SELECT id FROM placed WHERE 1 = 1.0", mismatch(30)},
				{"UPDATE placed SET r = STRUCT(1 AS y, 'a' AS x)", mismatch(22)},
				{"UPDATE placed SET r = STRUCT(1)", mismatch(22)},
				{"UPDATE placed SET m = MAP[1 => ARRAY[]]", mismatch(22)},
				{"UPDATE placed SET uu = X'00'", mismatch(23)},
				{"SELECT ARRAY[] AS a", mismatch(7)},
				{"SELECT MAP[] AS m", mismatch(7)},
				{"SELECT STRUCT(1, 2) AS s", mismatch(7)},
				{"SELECT NULL AS n", mismatch(7)},
				{"SELECT ARRAY[1, 'a'] AS a", mismatch(16)},
			} {
				cl.fails(t, cs.want, sqlStep(cs.sql))
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE placed (id INT64, u UINT64, d DECIMAL(12, 2), f FLOAT64, uu UUID, tz TIMESTAMP, dt DATE, iv INTERVAL, j JSON, "+
			"a Array(DECIMAL(12, 2)), r Nullable(Struct(x INT64, y Nullable(STRING))), m Map(STRING, Array(UINT64)), PRIMARY KEY (u))"))
		admin.batch(t, sqlStep("INSERT INTO placed (id, u, d, f, uu, tz, dt, iv, j, a, r, m) VALUES (1, 18446744073709551615, 0.5, 0.1, '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091', '2026-01-15T09:00:00+09:00', '2026-01-15', '30 minutes', "+
			"'{\"a\": 1}', ARRAY[1, 2.5, 1e1], STRUCT(1, NULL), MAP['k' => ARRAY[1]])"),
			sqlStep("INSERT INTO placed (id, u, d, f, uu, tz, dt, iv, j, a, r, m) VALUES (2, 0, 100, 1, '00000000-0000-0000-0000-000000000000', TIMESTAMP '2026-01-15T00:00:00Z', "+
				"'0001-01-01', '0 seconds', 'null', ARRAY[], STRUCT(2 AS x, 'z' AS y), MAP[])"))
	})
}

// The range of INTERVAL holds -315576000000 to 315576000000 seconds, both
// ends included. A parameter, a literal, and a CAST at each end give the
// value, over gRPC and HTTP/JSON. One microsecond past an end fails with
// VALUE_OUT_OF_RANGE.
func TestTheRangeOfIntervalHoldsBothEnds(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			column := []*osmiav1.Column{{Name: "k", Type: "INTERVAL"}}
			cl.checkBoth(t, "SELECT k FROM spans ORDER BY k", nil, column, []*osmiav1.Row{
				values(intervalValue(-315576000000, 0)), values(intervalValue(-315575913600, 0)),
				values(intervalValue(315575913600, 0)), values(intervalValue(315576000000, 0)),
			}, true)
			cl.checkBoth(t, "SELECT INTERVAL '3652500 days' AS a, CAST('-315576000000 seconds' AS INTERVAL) AS b, CAST($p1 AS INTERVAL) AS c", []*osmiav1.Value{intervalValue(-315575999999, -999999000)},
				[]*osmiav1.Column{{Name: "a", Type: "INTERVAL"}, {Name: "b", Type: "INTERVAL"}, {Name: "c", Type: "INTERVAL"}},
				[]*osmiav1.Row{values(intervalValue(315576000000, 0), intervalValue(-315576000000, 0), intervalValue(-315575999999, -999999000))}, true)
			outOfRange := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, v := range []*osmiav1.Value{intervalValue(315576000000, 1000), intervalValue(-315576000000, -1000)} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO spans (k) VALUES ($p1)", v)}})
				if got.code != outOfRange.code || got.reason != outOfRange.reason {
					t.Errorf("an INTERVAL parameter one microsecond past an end: %v, want VALUE_OUT_OF_RANGE", got)
				}
			}
			for _, sql := range []string{
				"SELECT INTERVAL '3652500 days 1 microsecond' AS a",
				"SELECT INTERVAL '-3652500 days -1 microsecond' AS a",
				"SELECT CAST('315576000000.000001 seconds' AS INTERVAL) AS a",
				"INSERT INTO spans (k) VALUES ('-315576000000.000001 seconds')",
				"SELECT CAST(JSON '[\"3652501 days\"]' AS Array(INTERVAL)) AS a",
			} {
				cl.fails(t, outOfRange, sqlStep(sql))
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE spans (k INTERVAL, PRIMARY KEY (k))"))
		admin.batch(t, sqlStep("INSERT INTO spans (k) VALUES ($p1), ($p2), (INTERVAL '-3652499 days'), ('3652499 days')", intervalValue(315576000000, 0), intervalValue(-315576000000, 0)))
	})
}
