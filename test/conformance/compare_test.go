package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// = and != compare values of every type, and <, <=, >, and >= the values of
// the types with an order. A comparison with NULL is UNKNOWN, also NULL =
// NULL. In a Struct, an Array, and a Map, a FALSE part makes the result
// FALSE, and else a NULL part makes it UNKNOWN. JSON values are equal when
// their content is. An order comparison of JSON, an Array, a Struct, or a
// Map fails with TYPE_MISMATCH, and so does a comparison of two types.
func TestComparisonsOfEveryType(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			yes, no, null := boolValue(true), boolValue(false), nullValue()
			const b, nb = "BOOL", "Nullable(BOOL)"
			cases := []struct {
				expr, typ string
				want      *osmiav1.Value
			}{
				{"FALSE < TRUE", b, yes},
				{"TRUE = TRUE", b, yes},
				{"-1 < 0", b, yes},
				{"CAST('18446744073709551615' AS UINT64) > CAST(9223372036854775807 AS UINT64)", b, yes},
				{"1.5 = 1.50", b, yes},
				{"1.5 < 1.51", b, yes},
				{"-0e0 = 0e0", b, yes},
				{"1.5e0 >= 2e0", b, no},
				{"'a' < 'ab'", b, yes},
				{"'é' > 'z'", b, yes},
				{"X'00' < X'0000'", b, yes},
				{"X'ff' != X'FF'", b, no},
				{"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091' < UUID '8193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", b, yes},
				{"TIMESTAMP '2026-01-15T09:00:00+09:00' = TIMESTAMP '2026-01-15T00:00:00Z'", b, yes},
				{"CAST(TIMESTAMP '2026-01-15T00:00:00Z' AS TIMESTAMP('Asia/Tokyo')) = TIMESTAMP '2026-01-15T00:00:00Z'", b, yes},
				{"DATE '2026-01-15' <= DATE '2026-01-14'", b, no},
				{"INTERVAL '-1 day' < INTERVAL '0 seconds'", b, yes},
				{"INTERVAL '1 day' = INTERVAL '24 hours'", b, yes},
				{`JSON '{"a": 1, "b": [1]}' = JSON '{"b": [1.0], "a": 1e0}'`, b, yes},
				{`JSON '[1, 2]' = JSON '[2, 1]'`, b, no},
				{`JSON 'null' != JSON 'null'`, b, no},
				{"ARRAY[1, 2] = ARRAY[1, 2]", b, yes},
				{"ARRAY[1, 2] = ARRAY[1]", b, no},
				{"ARRAY[1, 2] != ARRAY[2, 1]", b, yes},
				{"STRUCT(1 AS a, 'x' AS b) = STRUCT(1 AS a, 'x' AS b)", b, yes},
				{"STRUCT(1 AS a, 'x' AS b) = STRUCT(1 AS a, 'y' AS b)", b, no},
				{"MAP['a' => 1, 'b' => 2] = MAP['b' => 2, 'a' => 1]", b, yes},
				{"MAP['a' => 1] = MAP['a' => 1, 'b' => 2]", b, no},
				{"MAP['a' => 1] = MAP['b' => 1]", b, no},
				{"1 = NULL", nb, null},
				{"NULL = NULL", nb, null},
				{"NULL != NULL", nb, null},
				{"STRUCT(CAST(NULL AS INT64) AS a) = STRUCT(CAST(NULL AS INT64) AS a)", nb, null},
				{"STRUCT(CAST(NULL AS INT64) AS a, 1 AS b) = STRUCT(1 AS a, 2 AS b)", nb, no},
				{"STRUCT(CAST(NULL AS INT64) AS a, 1 AS b) != STRUCT(1 AS a, 1 AS b)", nb, null},
				{"ARRAY[STRUCT(CAST(NULL AS INT64) AS a)] = ARRAY[STRUCT(1 AS a), STRUCT(2 AS a)]", nb, no},
				{"ARRAY[STRUCT(CAST(NULL AS INT64) AS a), STRUCT(1 AS a)] = ARRAY[STRUCT(1 AS a), STRUCT(1 AS a)]", nb, null},
				{"ARRAY[STRUCT(CAST(NULL AS INT64) AS a), STRUCT(1 AS a)] = ARRAY[STRUCT(1 AS a), STRUCT(2 AS a)]", nb, no},
				{"MAP['k' => STRUCT(CAST(NULL AS INT64) AS a)] = MAP['k' => STRUCT(1 AS a)]", nb, null},
				{"MAP['k' => STRUCT(CAST(NULL AS INT64) AS a)] = MAP['j' => STRUCT(1 AS a)]", nb, no},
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

			const prefix = "SELECT "
			for _, cs := range []struct{ expr, op string }{
				{`JSON '1' < JSON '2'`, "<"},
				{"ARRAY[1] <= ARRAY[2]", "<="},
				{"STRUCT(1 AS a) > STRUCT(2 AS a)", ">"},
				{"MAP['a' => 1] >= MAP['a' => 1]", ">="},
				{"CAST(1 AS INT64) = CAST(1 AS UINT64)", "="},
				{"1 = 1.0", "="},
				{"'1' = 1", "="},
				{"STRUCT(1 AS a) = STRUCT(1 AS b)", "="},
				{"STRUCT(1 AS a) = STRUCT(1 AS a, 2 AS b)", "="},
				{"STRUCT(1 AS a) = STRUCT(CAST(1 AS UINT64) AS a)", "="},
				{"ARRAY[1] = ARRAY['1']", "="},
				{"MAP['a' => 1] = MAP[1 => 1]", "="},
				{"JSON '1' = 1", "="},
			} {
				at := len(prefix) + strings.Index(cs.expr, " "+cs.op+" ") + 1
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(at)}},
					sqlStep(prefix+cs.expr+" AS v"))
			}
		},
	}, nil)
}

// IS [NOT] NULL looks at the value as a whole: a Struct whose fields are
// NULL is not NULL. IS [NOT] DISTINCT FROM is TRUE or FALSE, never NULL: a
// NULL is the same as a NULL, also in the fields of a Struct and in the
// elements and the values of an Array and a Map. WHERE passes only the rows
// for which its condition is TRUE.
func TestIsNullAndIsDistinctFromSeeNullAsAValue(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			ids := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			rows := func(ids ...int64) []*osmiav1.Row {
				var out []*osmiav1.Row
				for _, id := range ids {
					out = append(out, values(int64Value(id)))
				}
				return out
			}
			for _, cs := range []struct {
				where string
				want  []int64
			}{
				{"p IS NULL", []int64{2}},
				{"p IS NOT NULL", []int64{1, 3}},
				{"p = STRUCT(NULL, 'x')", nil},
				{"p != STRUCT(NULL, 'x')", nil},
				{"p = STRUCT(1, 'x')", []int64{3}},
				{"p != STRUCT(1, 'y')", []int64{1, 3}},
				{"p IS NOT DISTINCT FROM STRUCT(NULL, 'x')", []int64{1}},
				{"p IS DISTINCT FROM STRUCT(NULL, 'x')", []int64{2, 3}},
				{"p IS NOT DISTINCT FROM NULL", []int64{2}},
				{"p IS DISTINCT FROM NULL", []int64{1, 3}},
				{"q = ARRAY[STRUCT(NULL)]", nil},
				{"q = ARRAY[STRUCT(1)]", []int64{3}},
				{"q IS NOT DISTINCT FROM ARRAY[STRUCT(NULL)]", []int64{1}},
				{"q IS NULL", nil},
				{"NOT (p = STRUCT(NULL, 'x'))", nil},
				{"p = STRUCT(NULL, 'y') OR id = 2", []int64{2}},
				{"(p = STRUCT(NULL, 'x')) IS NULL", []int64{1, 2, 3}},
			} {
				cl.checkBoth(t, "SELECT id FROM pairs WHERE "+cs.where, nil, ids, rows(cs.want...), false)
			}
			cl.checkBoth(t, "SELECT p IS NULL AS n, p IS DISTINCT FROM $p1 AS d, p = $p2 AS e FROM pairs ORDER BY id",
				[]*osmiav1.Value{structValue(nullValue(), stringValue("x")), structValue(nullValue(), stringValue("x"))},
				[]*osmiav1.Column{{Name: "n", Type: "BOOL"}, {Name: "d", Type: "BOOL"}, {Name: "e", Type: "Nullable(BOOL)"}},
				[]*osmiav1.Row{
					values(boolValue(false), boolValue(false), nullValue()),
					values(boolValue(true), boolValue(true), nullValue()),
					values(boolValue(false), boolValue(true), nullValue()),
				}, true)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE pairs (id INT64, p Nullable(Struct(a Nullable(INT64), b STRING)), q Array(Struct(a Nullable(INT64))), PRIMARY KEY (id))"))
		admin.batch(t, sqlStep("INSERT INTO pairs (id, p, q) VALUES (1, STRUCT(NULL, 'x'), ARRAY[STRUCT(NULL)]), (2, NULL, ARRAY[]), (3, STRUCT(1, 'x'), ARRAY[STRUCT(1)])"))
	})
}

// ORDER BY of a column of each type with an order returns the values in the
// order of the keys of a primary key of that type, with NULL last in an
// ascending order and first in a descending one. NULLS FIRST and NULLS LAST
// put NULL where they say, in each direction.
func TestOrderByOfEachTypeIsTheOrderOfAPrimaryKey(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for i, kc := range keyCases {
				keyed, sorted := "k"+strconv.Itoa(i), "o"+strconv.Itoa(i)
				returned := kc.returned
				if returned == nil {
					returned = kc.sent
				}
				keyColumn := []*osmiav1.Column{{Name: "k", Type: kc.typ}}
				var inKeyOrder []*osmiav1.Row
				for _, v := range returned {
					inKeyOrder = append(inKeyOrder, values(v))
				}
				cl.checkBoth(t, "SELECT k FROM "+keyed+" ORDER BY k", nil, keyColumn, inKeyOrder, true)
				column := []*osmiav1.Column{{Name: "v", Type: "Nullable(" + kc.typ + ")"}}
				nullRow := values(nullValue())
				reversed := make([]*osmiav1.Row, len(inKeyOrder))
				for j, r := range inKeyOrder {
					reversed[len(inKeyOrder)-1-j] = r
				}
				with := func(first bool, rows []*osmiav1.Row) []*osmiav1.Row {
					if first {
						return append([]*osmiav1.Row{nullRow}, rows...)
					}
					return append(append([]*osmiav1.Row{}, rows...), nullRow)
				}
				for _, cs := range []struct {
					order string
					want  []*osmiav1.Row
				}{
					{"v", with(false, inKeyOrder)},
					{"v ASC NULLS LAST", with(false, inKeyOrder)},
					{"v NULLS FIRST", with(true, inKeyOrder)},
					{"v DESC", with(true, reversed)},
					{"v DESC NULLS FIRST", with(true, reversed)},
					{"v DESC NULLS LAST", with(false, reversed)},
				} {
					cl.checkBoth(t, "SELECT v FROM "+sorted+" ORDER BY "+cs.order, nil, column, cs.want, true)
				}
			}
		},
	}, func(t *testing.T, admin *client) {
		for i, kc := range keyCases {
			keyed, sorted := "k"+strconv.Itoa(i), "o"+strconv.Itoa(i)
			ddlSteps := []*osmiav1.SqlStep{
				sqlStep("CREATE TABLE " + keyed + " (k " + kc.typ + ", PRIMARY KEY (k))"),
				sqlStep("CREATE TABLE " + sorted + " (id INT64, v Nullable(" + kc.typ + "), PRIMARY KEY (id))"),
			}
			dmlSteps := []*osmiav1.SqlStep{
				sqlStep("INSERT INTO "+sorted+" (id, v) VALUES ($p1, NULL)", int64Value(int64(len(kc.sent)))),
			}
			for n, j := range outOfOrder(len(kc.sent)) {
				dmlSteps = append(dmlSteps,
					sqlStep("INSERT INTO "+keyed+" (k) VALUES ($p1)", kc.sent[j]),
					sqlStep("INSERT INTO "+sorted+" (id, v) VALUES ($p1, $p2)", int64Value(int64(n)), kc.sent[j]))
			}
			admin.execDDL(t, ddlSteps...)
			admin.batch(t, dmlSteps...)
		}
	})
}
