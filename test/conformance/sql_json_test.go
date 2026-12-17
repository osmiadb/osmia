package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The table of the tests of JSON. The row 1 has a document with each kind
// of value, and the row 2 a NULL document.
const (
	createJSONDocs = "CREATE TABLE jdocs (id INT64, doc Nullable(JSON), p Nullable(STRING), PRIMARY KEY (id))"
	jsonDoc        = `{"a":{"b":[10,{"c":"x"}],"d.e":"dot"},"arr":[],"f":false,"n":1.50,"o":{},"s":"q\"\n","t":true,"z":null}`
)

// jsonItem is an item of a SELECT: its expression, the type of its column,
// and its value.
type jsonItem struct {
	expr, typ string
	want      *osmiav1.Value
}

// checkJSONItems checks the items of SELECT ... FROM from on the one row
// that it reads, in a batch and with Query.
func checkJSONItems(t *testing.T, cl *client, from string, params []*osmiav1.Value, items []jsonItem) {
	t.Helper()
	var exprs []string
	var columns []*osmiav1.Column
	var row []*osmiav1.Value
	for i, it := range items {
		name := "v" + strconv.Itoa(i)
		exprs = append(exprs, it.expr+" AS "+name)
		columns = append(columns, &osmiav1.Column{Name: name, Type: it.typ})
		row = append(row, it.want)
	}
	cl.checkBoth(t, "SELECT "+strings.Join(exprs, ", ")+from, params, columns, []*osmiav1.Row{values(row...)}, true)
}

// ->'k' and ->>'k' read the value of one key, and the key is not a path.
// json_value, json_query, and json_exists give the results of their table
// for each kind of value at the path, and for no match. A path follows the
// document as it is. A NULL document or path gives NULL.
func TestJSONReadsTheValueAtAPath(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			yes, no, null := boolValue(true), boolValue(false), nullValue()
			const (
				nJSON   = "Nullable(JSON)"
				nString = "Nullable(STRING)"
				nBool   = "Nullable(BOOL)"
			)
			checkJSONItems(t, cl, " FROM jdocs WHERE id = 1", nil, []jsonItem{
				{"doc->'a'", nJSON, jsonValue(`{"b":[10,{"c":"x"}],"d.e":"dot"}`)},
				{"doc->'a'->'d.e'", nJSON, jsonValue(`"dot"`)},
				{"doc->'a'->>'d.e'", nString, stringValue("dot")},
				{"doc->'a'->'b'", nJSON, jsonValue(`[10,{"c":"x"}]`)},
				{"doc->'a.b'", nJSON, null},
				{"doc->'nope'", nJSON, null},
				{"doc->'s'->'x'", nJSON, null},
				{"doc->>'s'", nString, stringValue("q\"\n")},
				{"doc->>'n'", nString, stringValue("1.50")},
				{"doc->>'t'", nString, stringValue("true")},
				{"doc->>'f'", nString, stringValue("false")},
				{"doc->>'z'", nString, null},
				{"doc->'z'", nJSON, jsonValue("null")},
				{"doc->>'o'", nString, null},
				{"doc->>'arr'", nString, null},
				// The table of the results.
				{"json_value(doc, '$.s')", nString, stringValue("q\"\n")},
				{"json_query(doc, '$.s')", nJSON, jsonValue(`"q\"\n"`)},
				{"json_exists(doc, '$.s')", nBool, yes},
				{"json_value(doc, '$.n')", nString, stringValue("1.50")},
				{"json_query(doc, '$.n')", nJSON, jsonValue("1.50")},
				{"json_exists(doc, '$.n')", nBool, yes},
				{"json_value(doc, '$.t')", nString, stringValue("true")},
				{"json_value(doc, '$.f')", nString, stringValue("false")},
				{"json_query(doc, '$.t')", nJSON, jsonValue("true")},
				{"json_exists(doc, '$.f')", nBool, yes},
				{"json_value(doc, '$.z')", nString, null},
				{"json_query(doc, '$.z')", nJSON, jsonValue("null")},
				{"json_exists(doc, '$.z')", nBool, yes},
				{"json_value(doc, '$.o')", nString, null},
				{"json_value(doc, '$.arr')", nString, null},
				{"json_query(doc, '$.o')", nJSON, jsonValue("{}")},
				{"json_query(doc, '$.arr')", nJSON, jsonValue("[]")},
				{"json_exists(doc, '$.o')", nBool, yes},
				{"json_value(doc, '$.nope')", nString, null},
				{"json_query(doc, '$.nope')", nJSON, null},
				{"json_exists(doc, '$.nope')", nBool, no},
				// The steps of a path.
				{"json_query(doc, '$')", nJSON, jsonValue(jsonDoc)},
				{"json_value(doc, '$.a.b[0]')", nString, stringValue("10")},
				{"json_value(doc, '$.a.b[1].c')", nString, stringValue("x")},
				{`json_value(doc, '$.a."d.e"')`, nString, stringValue("dot")},
				{`json_value(doc, '$."a"."d.e"')`, nString, stringValue("dot")},
				{"json_value(doc, p)", nString, stringValue("x")},
				// No match, and no error: a key of a value that is not an
				// object, a missing key, an element of a value that is not
				// an array, and an element past the end. No array is
				// unwrapped.
				{"json_exists(doc, '$.s.x')", nBool, no},
				{"json_exists(doc, '$.a.x')", nBool, no},
				{"json_exists(doc, '$.a[0]')", nBool, no},
				{"json_exists(doc, '$.a.b[2]')", nBool, no},
				{"json_exists(doc, '$.a.b.c')", nBool, no},
				{"json_exists(doc, '$.n[0]')", nBool, no},
				{"json_exists(doc, '$.a.b[99999999999999999999]')", nBool, no},
				// A NULL path.
				{"json_value(doc, NULL)", nString, null},
				{"json_exists(doc, NULL)", nBool, null},
			})
			checkJSONItems(t, cl, " FROM jdocs WHERE id = 2", nil, []jsonItem{
				{"doc->'a'", nJSON, null},
				{"doc->>'a'", nString, null},
				{"json_value(doc, '$')", nString, null},
				{"json_query(doc, '$')", nJSON, null},
				{"json_exists(doc, '$')", nBool, null},
				// A path that is not valid fails only when it is read.
				{"json_exists(doc, p)", nBool, null},
			})
			checkJSONItems(t, cl, "", []*osmiav1.Value{jsonValue(`{"k":[1]}`), stringValue("$.k[0]")}, []jsonItem{
				{"json_value($p1, $p2)", nString, stringValue("1")},
				{`json_exists(JSON '{"k":1}', '$.k')`, "BOOL", yes},
				{`json_exists('{"k":1}', '$.j')`, "BOOL", no},
				{"json_value(NULL, '$')", nString, null},
				{`JSON '{"k":"v"}'->>'k'`, nString, stringValue("v")},
				{"NULL->'k'", nJSON, null},
			})
			ids := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			cl.checkBoth(t, "SELECT id FROM jdocs WHERE doc->>'s' = 'q\"\n' OR json_exists(doc, '$.a.b')", nil, ids, []*osmiav1.Row{values(int64Value(1))}, true)
			// A path that is not valid fails only where it is evaluated.
			cl.checkBoth(t, "SELECT id FROM jdocs WHERE id = 3 AND json_exists(doc, '$[*]')", nil, ids, nil, true)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createJSONDocs))
		admin.batch(t, sqlStep("INSERT INTO jdocs (id, doc, p) VALUES (1, $p1, '$.a.b[1].c'), (2, NULL, NULL)", jsonValue(jsonDoc)))
	})
}

// json_object and json_array build a value from SQL values. A NULL value is
// null, and each type has its value of JSON. json_contains follows the
// table of containment, json_set the table of json_set, and json_remove its
// rules.
func TestJSONBuildsAndChangesDocuments(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createJSONDocs))
			cl.batch(t, sqlStep("INSERT INTO jdocs (id, doc, p) VALUES (1, $p1, NULL), (2, NULL, NULL)", jsonValue(`{"items":[{"n":1,"sku":"x"},{"sku":"y"}]}`)))
			yes, no, null := boolValue(true), boolValue(false), nullValue()
			checkJSONItems(t, cl, "", nil, []jsonItem{
				// json_object puts the keys in their order, and a NULL value
				// is null.
				{"json_object('b', 1, 'a', 'x', 'c', NULL)", "JSON", jsonValue(`{"a":"x","b":1,"c":null}`)},
				{"json_object()", "JSON", jsonValue("{}")},
				{"json_array(1, 'x', NULL, TRUE)", "JSON", jsonValue(`[1,"x",null,true]`)},
				{"json_array()", "JSON", jsonValue("[]")},
				{"json_array(json_array(), json_object('k', json_array(1)))", "JSON", jsonValue(`[[],{"k":[1]}]`)},
				// The value of JSON of each type.
				{"json_array(FALSE, -7, CAST('18446744073709551615' AS UINT64), CAST('1.50' AS DECIMAL(5, 2)), CAST('0.5' AS FLOAT64))", "JSON",
					jsonValue(`[false,-7,18446744073709551615,1.50,0.5]`)},
				{"json_array(X'00ff10', JSON '{\"k\": [1, 2]}', 'a\"b')", "JSON", jsonValue(`["AP8Q",{"k":[1,2]},"a\"b"]`)},
				{"json_array(ARRAY[1, 2], CAST(ARRAY[] AS Array(INT64)), STRUCT(1 AS b, 'x' AS a), MAP['k' => TRUE], CAST(MAP[] AS Map(STRING, INT64)))", "JSON",
					jsonValue(`[[1,2],[],{"a":"x","b":1},{"k":true},{}]`)},
				{"json_value(json_array(UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'), '$[0]') = CAST(UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091' AS STRING)", "Nullable(BOOL)", yes},
				{"json_value(json_array(TIMESTAMP '2026-01-15T09:00:00.5+09:00'), '$[0]') = CAST(TIMESTAMP '2026-01-15T09:00:00.5+09:00' AS STRING)", "Nullable(BOOL)", yes},
				{"json_value(json_array(DATE '2026-01-02'), '$[0]') = CAST(DATE '2026-01-02' AS STRING)", "Nullable(BOOL)", yes},
				{"json_value(json_array(INTERVAL '1 day 2 hours'), '$[0]') = CAST(INTERVAL '1 day 2 hours' AS STRING)", "Nullable(BOOL)", yes},
				// The table of containment and its examples.
				{`json_contains(JSON '{"a":1,"b":{"c":2,"d":3}}', '{"b":{"d":3.0}}')`, "BOOL", yes},
				{`json_contains(JSON '{"a":1}', '{"a":1,"b":2}')`, "BOOL", no},
				{`json_contains(JSON '{"a":1}', '{}')`, "BOOL", yes},
				{`json_contains(JSON '[1,2]', '[2]')`, "BOOL", yes},
				{`json_contains(JSON '[1,2]', '[2,2,1]')`, "BOOL", yes},
				{`json_contains(JSON '[1,2]', '[3]')`, "BOOL", no},
				{`json_contains(JSON '[1,2]', '[]')`, "BOOL", yes},
				{`json_contains(JSON '[1,2]', '2')`, "BOOL", no},
				{`json_contains(JSON '"a"', '"a"')`, "BOOL", yes},
				{`json_contains(JSON '1', '1.0')`, "BOOL", yes},
				{`json_contains(JSON 'null', 'null')`, "BOOL", yes},
				{`json_contains(JSON 'true', 'false')`, "BOOL", no},
				{`json_contains(JSON '{}', '[]')`, "BOOL", no},
				{`json_contains(JSON '[{}]', '{}')`, "BOOL", no},
				{`json_contains(JSON 'null', '{}')`, "BOOL", no},
				{"json_contains(NULL, '1')", "Nullable(BOOL)", null},
				// The table of json_set and its example.
				{"json_set(JSON '{}', '$.a.b', 1)", "JSON", jsonValue(`{"a":{"b":1}}`)},
				{`json_set(JSON '{"a":{"x":1}}', '$.a.x', 2)`, "JSON", jsonValue(`{"a":{"x":2}}`)},
				{`json_set(JSON '{"a":{"x":1}}', '$.a.y', 'v')`, "JSON", jsonValue(`{"a":{"x":1,"y":"v"}}`)},
				{`json_set(JSON '{"c":1}', '$.b.a', NULL)`, "JSON", jsonValue(`{"b":{"a":null},"c":1}`)},
				{`json_set(JSON '[[1],[2]]', '$[1][0]', ARRAY[3])`, "JSON", jsonValue(`[[1],[[3]]]`)},
				{`json_set(JSON '[1,2]', '$[0]', JSON '{"k":null}')`, "JSON", jsonValue(`[{"k":null},2]`)},
				{`json_set(JSON '[1]', '$', 'x')`, "JSON", jsonValue(`"x"`)},
				{"json_set(NULL, '$.a', 1)", "Nullable(JSON)", null},
				{"json_set(JSON '{}', NULL, 1)", "Nullable(JSON)", null},
				// json_remove and its examples.
				{`json_remove(JSON '{"a":1,"b":2}', '$.a')`, "JSON", jsonValue(`{"b":2}`)},
				{`json_remove(JSON '["a","b","c"]', '$[1]')`, "JSON", jsonValue(`["a","c"]`)},
				{`json_remove(JSON '{"a":[1,{"b":2,"c":3}]}', '$.a[1].b')`, "JSON", jsonValue(`{"a":[1,{"c":3}]}`)},
				{`json_remove(JSON '{"a":1}', '$.b')`, "JSON", jsonValue(`{"a":1}`)},
				{`json_remove(JSON '{"a":1}', '$.a.b')`, "JSON", jsonValue(`{"a":1}`)},
				{`json_remove(JSON '[1]', '$[1]')`, "JSON", jsonValue(`[1]`)},
				{"json_remove(NULL, '$.a')", "Nullable(JSON)", null},
			})
			checkJSONItems(t, cl, " FROM jdocs WHERE id = 1", nil, []jsonItem{
				{`json_contains(doc, '{"items":[{"sku":"x"}]}')`, "Nullable(BOOL)", yes},
				{`json_contains(doc, '{"items":[{"sku":"z"}]}')`, "Nullable(BOOL)", no},
				{"json_set(doc, '$.items[1].n', 2)", "Nullable(JSON)", jsonValue(`{"items":[{"n":1,"sku":"x"},{"n":2,"sku":"y"}]}`)},
			})
			// A generated value is written, and read back.
			cl.batch(t, sqlStep("UPDATE jdocs SET doc = json_set(json_remove(doc, '$.items[0]'), '$.count', 1) WHERE id = 1"))
			cl.checkBoth(t, "SELECT doc FROM jdocs WHERE id = 1", nil, []*osmiav1.Column{{Name: "doc", Type: "Nullable(JSON)"}},
				[]*osmiav1.Row{values(jsonValue(`{"count":1,"items":[{"sku":"y"}]}`))}, true)
		},
	})
}

// The errors of the operators and the functions of JSON: each form of a
// path that is not valid, the errors of json_object, json_set, and
// json_remove, the size limit of a computed value, the limit of the
// nesting of JSON, the types of the arguments, and their number. A failed
// statement fails its batch, which writes nothing.
func TestJSONErrors(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			update := sqlStep("UPDATE jdocs SET p = 'changed'")
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			for _, path := range []string{
				"", "a", ".a", " $", "$ ", "$. a", "$.a b", "lax $.a", "strict $.a",
				"$[*]", "$.*", "$..a", "$[last]", "$[1 to 3]", "$[0,1]", "$.a?(@ == 1)", "$.a.size()",
				"$.1a", "$.é", "$.a-b", "$.", "$[", "$[]", "$[-1]", "$[1", "$[1.0]",
				`$."a`, `$."\x"`, `$."\ud800"`,
			} {
				for _, call := range []string{"json_value(doc, $p1)", "json_query(doc, $p1)", "json_exists(doc, $p1)", "json_set(doc, $p1, 1)", "json_remove(doc, $p1)"} {
					cl.fails(t, invalid, update, sqlStep("SELECT "+call+" AS v FROM jdocs", stringValue(path)))
				}
			}
			for _, sql := range []string{
				// A path literal.
				"SELECT json_value(doc, '$[*]') AS v FROM jdocs",
				// json_object: a NULL key, and a key twice.
				"SELECT json_object('a', 1, NULL, 2) AS v",
				"SELECT json_object('a', 1, 'b', 2, 'a', 3) AS v",
				"SELECT json_object(json_value(doc, '$.nope'), 1) AS v FROM jdocs",
				// json_set: a missing element, a key of a value that is not an
				// object, and an element of a value that is not an array.
				"SELECT json_set(JSON '[1]', '$[1]', 2) AS v",
				"SELECT json_set(JSON '[1]', '$.a', 2) AS v",
				`SELECT json_set(JSON '{"a":null}', '$.a.b', 2) AS v`,
				`SELECT json_set(JSON '{"a":1}', '$[0]', 2) AS v`,
				`SELECT json_set(JSON '{"a":null}', '$.a[0]', 2) AS v`,
				"SELECT json_set(JSON '{}', '$.a[0]', 2) AS v",
				// json_remove of $ alone.
				"SELECT json_remove(doc, '$') AS v FROM jdocs",
				// The nesting of a built value.
				"SELECT json_array(CAST($p1 AS JSON)) AS v",
				"SELECT json_object('k', CAST($p1 AS JSON)) AS v",
				"SELECT json_set(JSON '{}', '$.a.b', CAST($p1 AS JSON)) AS v",
			} {
				deep := jsonValue(strings.Repeat("[", 100) + strings.Repeat("]", 100))
				var params []*osmiav1.Value
				if strings.Contains(sql, "$p1") {
					params = append(params, deep)
				}
				cl.fails(t, invalid, update, sqlStep(sql, params...))
			}
			// Each value is under the limit, and the result is over it.
			big := stringValue(strings.Repeat("x", 11<<20))
			sizeLimit := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "computed_value"}}
			for _, sql := range []string{
				"SELECT json_array(CAST($p1 AS STRING), CAST($p2 AS STRING), CAST($p3 AS STRING)) AS v",
				"SELECT json_object('a', CAST($p1 AS STRING), 'b', CAST($p2 AS STRING), 'c', CAST($p3 AS STRING)) AS v",
				"SELECT json_set(json_object('a', CAST($p1 AS STRING), 'b', CAST($p2 AS STRING)), '$.c', CAST($p3 AS STRING)) AS v",
			} {
				cl.fails(t, sizeLimit, update, sqlStep(sql, big, big, big))
			}
			const prefix = "SELECT "
			for _, cs := range []struct{ expr, at string }{
				{"id->'k'", "->"},
				{"p->>'k'", "->>"},
				{`'{"k":1}'->'k'`, "->"},
				{"json_value(p, '$')", "p"},
				{"json_query(doc, 1)", "1"},
				{"json_exists(doc, doc)", "doc)"},
				{"json_contains(doc, 1)", "1"},
				{"json_object(1, 2)", "1"},
				{"json_object('k', MAP[1 => 2])", "MAP"},
				{"json_array(MAP[1 => 2])", "MAP"},
				{"json_set(doc, '$.a', ARRAY[MAP[TRUE => 1]])", "ARRAY"},
				{"json_remove(1, '$')", "1"},
			} {
				at := len(prefix) + strings.Index(cs.expr, cs.at)
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(at)}},
					update, sqlStep(prefix+cs.expr+" AS v FROM jdocs"))
			}
			for _, expr := range []string{"json_value(doc)", "json_query(doc, '$', 1)", "json_exists()", "json_contains(doc)", "json_set(doc, '$')", "json_remove(doc)", "json_object('k')"} {
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(len(prefix))}},
					update, sqlStep(prefix+expr+" AS v FROM jdocs"))
			}
			cl.checkBoth(t, "SELECT p FROM jdocs", nil, []*osmiav1.Column{{Name: "p", Type: "Nullable(STRING)"}}, []*osmiav1.Row{values(nullValue())}, true)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createJSONDocs))
		admin.batch(t, sqlStep(`INSERT INTO jdocs (id, doc, p) VALUES (1, '{"a":[1]}', NULL)`))
	})
}
