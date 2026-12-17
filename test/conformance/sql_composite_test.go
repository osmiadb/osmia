package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The table of the tests of composite values: an Array, Maps, a Struct with
// nested parts, a Nullable Struct, and an Array of Structs with a Nullable
// field.
const createDocs = `CREATE TABLE docs (
	id INT64,
	tags Array(STRING),
	attrs Map(STRING, STRING),
	lists Map(STRING, Array(INT64)),
	addr Struct(city STRING, geo Struct(lat INT64, lng INT64), zip Nullable(STRING), opt Nullable(Struct(n INT64))),
	alt Nullable(Struct(city STRING, lines Array(STRING), extra Map(STRING, INT64), geo Struct(lat INT64))),
	people Array(Struct(name STRING, nick Nullable(STRING))),
	PRIMARY KEY (id))`

// The rows of docs. The row 2 has empty Arrays and Maps, and a NULL alt.
const insertDocs = `INSERT INTO docs (id, tags, attrs, lists, addr, alt, people) VALUES
	(1, ARRAY['a', 'b'], MAP['color' => 'red'], MAP['k' => ARRAY[1, 2]],
		STRUCT('Tokyo', STRUCT(35, 139), NULL, STRUCT(9)),
		STRUCT('Osaka', ARRAY['y'], MAP['q' => 6], STRUCT(34)),
		ARRAY[STRUCT('ann', NULL), STRUCT('bob', 'b')]),
	(2, ARRAY[], MAP[], MAP[],
		STRUCT('Kyoto', STRUCT(35, 135), '600', NULL),
		NULL,
		ARRAY[])`

// arr[i] reads an element counted from 1, m[k] the value of a key, and
// .field a field of a Struct, also of a nested one, after the table, and
// of an expression in parentheses. A missing key, a NULL subscript, and a
// field of a NULL Struct give NULL, also for an Array and a Map, whose type
// is then Nullable(Array(T)) or Nullable(Map(K, V)). length counts the
// elements, and has, has_any, and has_all find values as = does, so an
// element whose field is NULL is not found, and NOT has finds it. The errors of these sections fail the statement, and the batch
// writes nothing.
func TestElementsEntriesAndFieldsOfCompositeValues(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createDocs),
				sqlStep("CREATE TABLE point (id INT64, point Struct(x INT64), x INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep(insertDocs),
				sqlStep("INSERT INTO point (id, point, x) VALUES (1, STRUCT(3), 2)"))
			yes, no, null := boolValue(true), boolValue(false), nullValue()
			type item struct {
				expr, typ string
				want      *osmiav1.Value
			}
			// checkItems checks the items of SELECT ... FROM from on the
			// one row that it reads.
			checkItems := func(from string, params []*osmiav1.Value, items []item) {
				t.Helper()
				var exprs []string
				var columns []*osmiav1.Column
				var row []*osmiav1.Value
				next := 0
				for i, it := range items {
					name := "v" + strconv.Itoa(i)
					expr, n := numbered(it.expr, next)
					next += n
					exprs = append(exprs, expr+" AS "+name)
					columns = append(columns, &osmiav1.Column{Name: name, Type: it.typ})
					row = append(row, it.want)
				}
				cl.checkBoth(t, "SELECT "+strings.Join(exprs, ", ")+from, params, columns, []*osmiav1.Row{values(row...)}, true)
			}
			checkItems(" FROM docs WHERE id = 1", nil, []item{
				{"tags[1]", "STRING", stringValue("a")},
				{"tags[id + 1]", "STRING", stringValue("b")},
				{"attrs['color']", "Nullable(STRING)", stringValue("red")},
				{"attrs['size']", "Nullable(STRING)", null},
				{"lists['k'][2]", "Nullable(INT64)", int64Value(2)},
				{"lists['nope']", "Nullable(Array(INT64))", null},
				{"lists['nope'][5]", "Nullable(INT64)", null},
				{"length(lists['nope'])", "Nullable(INT64)", null},
				{"has(lists['nope'], 1)", "Nullable(BOOL)", null},
				{"addr.city", "STRING", stringValue("Tokyo")},
				{"docs.addr.geo.lat", "INT64", int64Value(35)},
				{"public.docs.addr.geo.lng", "INT64", int64Value(139)},
				{"(addr).geo.lng", "INT64", int64Value(139)},
				{"addr.zip", "Nullable(STRING)", null},
				{"addr.opt.n", "Nullable(INT64)", int64Value(9)},
				{"alt.city", "Nullable(STRING)", stringValue("Osaka")},
				{"alt.extra['q']", "Nullable(INT64)", int64Value(6)},
				{"people[2].nick", "Nullable(STRING)", stringValue("b")},
				{"people[1].nick", "Nullable(STRING)", null},
				{"length(tags)", "INT64", int64Value(2)},
				{"has(tags, 'b')", "BOOL", yes},
				{"has(tags, 'z')", "BOOL", no},
				{"has(people, STRUCT('ann' AS name, NULL AS nick))", "BOOL", no},
				{"NOT has(people, STRUCT('ann' AS name, NULL AS nick))", "BOOL", yes},
				{"has(people, STRUCT('bob' AS name, 'b' AS nick))", "BOOL", yes},
				{"has_any(tags, ARRAY['z', 'a'])", "BOOL", yes},
				{"has_any(ARRAY['z'], tags)", "BOOL", no},
				{"has_all(tags, ARRAY['b', 'a', 'b'])", "BOOL", yes},
				{"has_all(tags, ARRAY['a', 'z'])", "BOOL", no},
				{"has_all(people, people)", "BOOL", no},
				{"has_any(people, people)", "BOOL", yes},
			})
			checkItems(" FROM docs WHERE id = 2", nil, []item{
				{"attrs['color']", "Nullable(STRING)", null},
				{"addr.zip", "Nullable(STRING)", stringValue("600")},
				{"addr.opt.n", "Nullable(INT64)", null},
				{"alt.city", "Nullable(STRING)", null},
				{"alt.lines", "Nullable(Array(STRING))", null},
				{"alt.extra", "Nullable(Map(STRING, INT64))", null},
				{"alt.lines[1]", "Nullable(STRING)", null},
				{"alt.extra['q']", "Nullable(INT64)", null},
				{"has(alt.lines, 'y')", "Nullable(BOOL)", null},
				{"NOT has(alt.lines, 'y')", "Nullable(BOOL)", null},
				{"COALESCE(alt.lines, ARRAY['none'])", "Array(STRING)", arrayValue(stringValue("none"))},
				{"lists", "Map(STRING, Array(INT64))", mapValue()},
				{"alt.geo", "Nullable(Struct(lat INT64))", null},
				{"alt.geo.lat", "Nullable(INT64)", null},
				{"length(tags)", "INT64", int64Value(0)},
				{"has(tags, 'a')", "BOOL", no},
				{"has_any(tags, ARRAY['a'])", "BOOL", no},
				{"has_all(tags, CAST(ARRAY[] AS Array(STRING)))", "BOOL", yes},
			})
			checkItems(" FROM docs WHERE id = 1", []*osmiav1.Value{int64Value(2), stringValue("color"), nullValue()}, []item{
				{"tags[$p1]", "Nullable(STRING)", stringValue("b")},
				{"attrs[$p1]", "Nullable(STRING)", stringValue("red")},
				{"tags[$p1]", "Nullable(STRING)", null},
			})
			checkItems("", nil, []item{
				{"ARRAY[10, 20, 30][3]", "INT64", int64Value(30)},
				{"ARRAY[1][NULL]", "Nullable(INT64)", null},
				{"MAP['k' => 1, 'j' => 2]['j']", "Nullable(INT64)", int64Value(2)},
				{"MAP[1 => 'x'][NULL]", "Nullable(STRING)", null},
				{"STRUCT(1 AS x, STRUCT('y' AS z) AS s).s.z", "STRING", stringValue("y")},
				{"ARRAY[STRUCT(1 AS x)][1].x", "INT64", int64Value(1)},
				{"length(ARRAY[1, 2, 3])", "INT64", int64Value(3)},
				{"length(NULL)", "Nullable(INT64)", null},
				{"has(ARRAY[1, 2], NULL)", "Nullable(BOOL)", null},
				{"has(ARRAY[STRUCT(1 AS a, CAST(NULL AS Nullable(INT64)) AS b)], STRUCT(1 AS a, CAST(NULL AS Nullable(INT64)) AS b))", "BOOL", no},
				{"CAST(NULL AS Array(INT64))", "Nullable(Array(INT64))", null},
				{"CAST(NULL AS Map(STRING, INT64))", "Nullable(Map(STRING, INT64))", null},
				{"CAST(JSON 'null' AS Array(INT64))", "Nullable(Array(INT64))", null},
				{"CAST(JSON 'null' AS Map(STRING, INT64))", "Nullable(Map(STRING, INT64))", null},
				{"CAST(JSON '[]' AS Array(INT64))", "Nullable(Array(INT64))", arrayValue()},
				{"CAST(ARRAY[1] AS Nullable(Array(INT64)))", "Nullable(Array(INT64))", arrayValue(int64Value(1))},
				{"CASE WHEN FALSE THEN ARRAY[1] END", "Nullable(Array(INT64))", null},
				{"NULLIF(ARRAY[1], ARRAY[1])", "Nullable(Array(INT64))", null},
				{"CAST(NULL AS Array(INT64))[1]", "Nullable(INT64)", null},
				{"MAP['k' => ARRAY[1]]['nope']", "Nullable(Array(INT64))", null},
			})
			ids := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			for _, q := range []struct {
				where string
				want  []*osmiav1.Row
			}{
				{"addr.city = 'Tokyo' AND has(tags, 'a')", []*osmiav1.Row{values(int64Value(1))}},
				{"attrs['color'] IS NULL", []*osmiav1.Row{values(int64Value(2))}},
				{"alt.city IS NULL", []*osmiav1.Row{values(int64Value(2))}},
				{"length(people) = 0 OR people[1].name = 'ann'", []*osmiav1.Row{values(int64Value(1)), values(int64Value(2))}},
			} {
				cl.checkBoth(t, "SELECT id FROM docs WHERE "+q.where+" ORDER BY id", nil, ids, q.want, true)
			}

			// A first name of both the table and a column fails, and an
			// alias of the table resolves it.
			cl.checkBoth(t, "SELECT p.point.x AS a, p.x AS b, point.x AS c FROM point AS p", nil,
				[]*osmiav1.Column{{Name: "a", Type: "INT64"}, {Name: "b", Type: "INT64"}, {Name: "c", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(3), int64Value(2), int64Value(3))}, true)
			// update comes before each failing statement of a batch: the
			// failed batch writes nothing.
			update := sqlStep("UPDATE docs SET attrs = MAP['changed' => 'x']")
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("SELECT point.x FROM point"))

			outOfRange := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, sql := range []string{
				"SELECT tags[0] AS v FROM docs WHERE id = 1",
				"SELECT tags[3] AS v FROM docs WHERE id = 1",
				"SELECT tags[-1] AS v FROM docs WHERE id = 1",
				"SELECT tags[1] AS v FROM docs WHERE id = 2",
				"UPDATE docs SET tags = ARRAY['x'] WHERE people[2].name = 'bob'",
			} {
				cl.fails(t, outOfRange, update, sqlStep(sql))
			}
			const prefix = "SELECT "
			for _, cs := range []struct{ expr, at string }{
				{"addr.nope", "nope"},
				{"docs.addr.geo.nope", "nope"},
				{"(addr).nope", "nope"},
				{"STRUCT(1 AS a).b", "b"},
				{"addr.city.x", "x"},
				{"tags[1].x", "x"},
				{"id.x", "x"},
				{"tags['a']", "'a'"},
				{"tags[CAST(1 AS UINT64)]", "CAST"},
				{"attrs[1]", "1"},
				{"addr[1]", "["},
				{"has(tags, 1)", "1"},
				{"has_any(tags, lists['k'])", "lists"},
				{"length(addr)", "addr"},
			} {
				at := len(prefix) + strings.Index(cs.expr, cs.at)
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(at)}},
					update, sqlStep(prefix+cs.expr+" AS v FROM docs"))
			}
			for _, expr := range []string{"length(tags, 1)", "has(tags)"} {
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(len(prefix))}},
					update, sqlStep(prefix+expr+" AS v FROM docs"))
			}
			cl.checkBoth(t, "SELECT attrs, tags FROM docs ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "attrs", Type: "Map(STRING, STRING)"}, {Name: "tags", Type: "Array(STRING)"}},
				[]*osmiav1.Row{
					values(mapValue(stringValue("color"), stringValue("red")), arrayValue(stringValue("a"), stringValue("b"))),
					values(mapValue(), arrayValue()),
				}, true)
		},
	})
}

// length counts the keys of a Map, map_contains_key finds a key as m[k]
// does, and map_keys gives the keys in their ascending order. A NULL
// argument, also a NULL Map, gives NULL. An argument of another type fails with TYPE_MISMATCH
// at the argument. A CHECK constraint can limit the number of the keys with
// length.
func TestMapFunctionsReadTheKeys(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createDocs),
				sqlStep("CREATE TABLE limited (id INT64, attrs Map(STRING, INT64), CHECK (length(attrs) <= 2), PRIMARY KEY (id))"))
			cl.batch(t, sqlStep(insertDocs))
			yes, no, null := boolValue(true), boolValue(false), nullValue()
			cl.checkBoth(t, "SELECT id, length(attrs) AS n, map_contains_key(attrs, 'color') AS c, map_contains_key(lists, $p1) AS k, map_keys(alt.extra) AS e, map_keys(attrs) AS a FROM docs ORDER BY id",
				[]*osmiav1.Value{stringValue("k")},
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "n", Type: "INT64"}, {Name: "c", Type: "BOOL"}, {Name: "k", Type: "Nullable(BOOL)"}, {Name: "e", Type: "Nullable(Array(STRING))"}, {Name: "a", Type: "Array(STRING)"}},
				[]*osmiav1.Row{
					values(int64Value(1), int64Value(1), yes, yes, arrayValue(stringValue("q")), arrayValue(stringValue("color"))),
					values(int64Value(2), int64Value(0), no, no, null, arrayValue()),
				}, true)
			cl.checkBoth(t, "SELECT map_keys(MAP[3 => 'c', 1 => 'a', 2 => 'b']) AS k, length(MAP[1.5 => 1, 2.5 => 2]) AS n, "+
				"map_contains_key(MAP[1.50 => 'x'], 1.5) AS d, map_contains_key(MAP['a' => 1], NULL) AS kn, map_contains_key(NULL, 1) AS mn",
				nil,
				[]*osmiav1.Column{{Name: "k", Type: "Array(INT64)"}, {Name: "n", Type: "INT64"}, {Name: "d", Type: "BOOL"}, {Name: "kn", Type: "Nullable(BOOL)"}, {Name: "mn", Type: "Nullable(BOOL)"}},
				[]*osmiav1.Row{values(arrayValue(int64Value(1), int64Value(2), int64Value(3)), int64Value(2), yes, null, null)}, true)
			cl.checkBoth(t, "SELECT id FROM docs WHERE map_contains_key(attrs, 'color') ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, true)

			// The CHECK constraint refuses a Map with more keys than it
			// allows, and the failed batch writes nothing.
			cl.batch(t, sqlStep("INSERT INTO limited (id, attrs) VALUES (1, MAP['a' => 1, 'b' => 2])"))
			cl.failsAs(t, violation("CHECK_VIOLATION"), "INSERT INTO limited (id, attrs) VALUES (2, MAP['a' => 1, 'b' => 2, 'c' => 3])")

			const prefix = "SELECT "
			for _, cs := range []struct{ expr, at string }{
				{"map_contains_key(attrs, 1)", "1"},
				{"map_contains_key(tags, 'a')", "tags"},
				{"map_keys(tags)", "tags"},
			} {
				at := len(prefix) + strings.Index(cs.expr, cs.at)
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(at)}},
					sqlStep(prefix+cs.expr+" AS v FROM docs"))
			}
			cl.checkBoth(t, "SELECT id, attrs FROM limited", nil,
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "attrs", Type: "Map(STRING, INT64)"}},
				[]*osmiav1.Row{values(int64Value(1), mapValue(stringValue("a"), int64Value(1), stringValue("b"), int64Value(2)))}, true)
		},
	})
}

// A column, and a field of a Struct in a column, cannot be of
// Nullable(Array(T)) or Nullable(Map(K, V)): CREATE TABLE, ADD COLUMN, SET
// DATA TYPE, and ADD FIELD fail with INVALID_REQUEST. A stored Array and Map
// hold no elements in one way, the empty value. A parameter that writes a
// column of an Array or a Map has a Nullable type, and its null_value fails
// with NOT_NULL_VIOLATION, while an empty array_value and map_value write
// the empty values, which read back as they are, not as NULL.
func TestAStoredColumnHoldsNoNullArrayOrMap(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE bag (id INT64, tags Array(STRING), attrs Map(STRING, INT64), meta Nullable(Struct(a INT64)), PRIMARY KEY (id))"))
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"CREATE TABLE bad (id INT64, tags Nullable(Array(STRING)), PRIMARY KEY (id))",
				"CREATE TABLE bad (id INT64, attrs Nullable(Map(STRING, INT64)), PRIMARY KEY (id))",
				"CREATE TABLE bad (id INT64, s Struct(tags Nullable(Array(STRING))), PRIMARY KEY (id))",
				"CREATE TABLE bad (id INT64, s Array(Struct(m Nullable(Map(STRING, INT64)))), PRIMARY KEY (id))",
				"ALTER TABLE bag ADD COLUMN more Nullable(Array(INT64))",
				"ALTER TABLE bag ALTER COLUMN tags SET DATA TYPE Nullable(Array(STRING))",
				"ALTER TABLE bag ALTER COLUMN attrs SET DATA TYPE Nullable(Map(STRING, INT64))",
				"ALTER TABLE bag ALTER COLUMN meta ADD FIELD xs Nullable(Array(INT64))",
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}
			insert := "INSERT INTO bag (id, tags, attrs) VALUES ($p1, $p2, $p3)"
			notNull := violation("NOT_NULL_VIOLATION")
			for _, ps := range [][]*osmiav1.Value{
				{int64Value(9), nullValue(), mapValue()},
				{int64Value(9), arrayValue(), nullValue()},
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(insert, ps...)}})
				if got.code != notNull.code || got.reason != notNull.reason {
					t.Errorf("ExecuteTx of %s with a null_value = %v, want %s", insert, got, notNull.reason)
				}
			}
			cl.batch(t, sqlStep(insert, int64Value(1), arrayValue(), mapValue()))
			cl.checkBoth(t, "SELECT tags, attrs, meta.a AS a, CAST(NULL AS Array(STRING)) AS none FROM bag", nil,
				[]*osmiav1.Column{{Name: "tags", Type: "Array(STRING)"}, {Name: "attrs", Type: "Map(STRING, INT64)"}, {Name: "a", Type: "Nullable(INT64)"}, {Name: "none", Type: "Nullable(Array(STRING))"}},
				[]*osmiav1.Row{values(arrayValue(), mapValue(), nullValue(), nullValue())}, true)
		},
	})
}
