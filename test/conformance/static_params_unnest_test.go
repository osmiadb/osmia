package conformance

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// Static parameter type inference resolves '?' bidirectionally from SQL and
// schema context, rejects unresolved '?' even when given a non-empty wire
// array, checks parameter counts before binding, and enforces CAST(? AS T)
// direct typing and nullability rules.
func TestStaticParameterInferenceAndCastRules(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, str, null := int64Value, stringValue, nullValue()

			// Bidirectional comparisons, UNION both directions, collections, JSON postfix, IN subquery.
			cl.checkBoth(t, "SELECT id FROM sp_items WHERE $p1 = id", []*osmiav1.Value{i(2)},
				cols("id", "INT64"), []*osmiav1.Row{values(i(2))}, true)
			cl.checkBoth(t, "SELECT id FROM sp_items UNION SELECT $p1 ORDER BY id", []*osmiav1.Value{i(9)},
				cols("id", "Nullable(INT64)"), []*osmiav1.Row{values(i(1)), values(i(2)), values(i(9))}, true)
			cl.checkBoth(t, "SELECT $p1 AS id UNION SELECT id FROM sp_items ORDER BY id", []*osmiav1.Value{i(0)},
				cols("id", "Nullable(INT64)"), []*osmiav1.Row{values(i(0)), values(i(1)), values(i(2))}, true)
			cl.checkBoth(t, "SELECT has($p1, 'b') AS h, $p2->'k' AS j, COALESCE($p3, 'fallback') AS c",
				[]*osmiav1.Value{arrayValue(str("a"), str("b")), jsonValue(`{"k":1}`), null},
				cols("h", "Nullable(BOOL)", "j", "Nullable(JSON)", "c", "STRING"),
				[]*osmiav1.Row{values(boolValue(true), jsonValue("1"), str("fallback"))}, true)
			// A parameter of an Array or a Map in an expression is Nullable, as
			// a parameter of each other type is: its null_value is NULL.
			cl.checkBoth(t, "SELECT has($p1, 'a') AS h, has_any($p1, ARRAY['a']) AS n, COALESCE($p1, ARRAY['z']) AS z", []*osmiav1.Value{null},
				cols("h", "Nullable(BOOL)", "n", "Nullable(BOOL)", "z", "Array(STRING)"), []*osmiav1.Row{values(null, null, arrayValue(str("z")))}, true)
			cl.checkBoth(t, "SELECT id FROM sp_items WHERE tags = $p1", []*osmiav1.Value{null}, cols("id", "INT64"), nil, true)
			cl.checkBoth(t, "SELECT id FROM sp_items WHERE id IN (SELECT $p1)", []*osmiav1.Value{i(1)},
				cols("id", "INT64"), []*osmiav1.Row{values(i(1))}, true)

			// CAST(? AS T) fixes static type directly (including non-Nullable vs Nullable) and
			// requires inner CAST for wire-to-SQL conversions.
			cl.checkBoth(t, "SELECT CAST($p1 AS INT64) AS a, CAST($p2 AS Nullable(INT64)) AS b, CAST(CAST($p3 AS STRING) AS BYTES) AS c",
				[]*osmiav1.Value{i(7), null, str("hi")},
				cols("a", "INT64", "b", "Nullable(INT64)", "c", "BYTES"),
				[]*osmiav1.Row{values(i(7), null, bytesValue('h', 'i'))}, true)

			// Non-empty array sent to unresolved '?' fails at bind time with TYPE_MISMATCH and sqlOffset.
			nonEmpty := arrayValue(i(1), i(2))
			for _, cs := range []struct {
				sql    string
				params []*osmiav1.Value
				off    int
			}{
				{"SELECT $p1", []*osmiav1.Value{nonEmpty}, 7},
				{"SELECT $p1 = $p2", []*osmiav1.Value{i(1), i(1)}, 7},
				{"SELECT ARRAY[$p1]", []*osmiav1.Value{i(1)}, 13},
				{"SELECT $p1 UNION SELECT $p2", []*osmiav1.Value{i(1), i(2)}, 7},
				{"SELECT id * $p1 FROM sp_items", []*osmiav1.Value{i(2)}, 12},
				{"SELECT d + $p1 FROM sp_items", []*osmiav1.Value{decimalValue("1.00")}, 11},
				{"SELECT * FROM unnest($p1) AS u", []*osmiav1.Value{nonEmpty}, 21},
			} {
				want := failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(cs.off)}}
				cl.fails(t, want, sqlStep(cs.sql, cs.params...))
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: cs.sql, Params: paramsOf(cs.params...)})
				checkFailure(t, "Query of "+cs.sql, got, want)
			}

			// A required parameter that the request leaves out fails with INVALID_REQUEST.
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("SELECT id FROM sp_items WHERE id = $p1"))

			// Non-Nullable CAST(? AS T), wire mismatch on CAST(? AS BYTES), and NULL for the
			// Array of a standalone unnest all fail with TYPE_MISMATCH and sqlOffset at '?'.
			for _, cs := range []struct {
				sql   string
				param *osmiav1.Value
			}{
				{"SELECT CAST($p1 AS INT64) AS v", null},
				{"SELECT CAST($p1 AS BYTES) AS v", str("hi")},
				{"SELECT CAST($p1 AS Array(STRING)) AS v", null},
				{"SELECT u FROM unnest($p1) AS u(u STRING)", null},
			} {
				off := strconv.Itoa(strings.Index(cs.sql, "$p1"))
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": off}},
					sqlStep(cs.sql, cs.param))
			}

			// NULL written to a non-Nullable column via '?' fails with NOT_NULL_VIOLATION carrying table/column metadata.
			cl.fails(t, failure{
				code:     connect.CodeFailedPrecondition,
				reason:   "NOT_NULL_VIOLATION",
				metadata: map[string]string{"objectType": "TABLE", "objectName": "public.sp_items", "column": "name"},
			}, sqlStep("INSERT INTO sp_items (id, name, d, tags) VALUES (99, $p1, 1.00, ARRAY[])", null))
			cl.fails(t, failure{
				code:     connect.CodeFailedPrecondition,
				reason:   "NOT_NULL_VIOLATION",
				metadata: map[string]string{"objectType": "TABLE", "objectName": "public.sp_items", "column": "tags"},
			}, sqlStep("INSERT INTO sp_items (id, name, d, tags) VALUES (99, 'x', 1.00, $p1)", null))
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE sp_items (id INT64, name STRING, d DECIMAL(8, 2), tags Array(STRING), PRIMARY KEY (id))"))
		admin.batch(t, sqlStep("INSERT INTO sp_items (id, name, d, tags) VALUES (1, 'one', 1.50, ARRAY['a']), (2, 'two', 2.50, ARRAY['b'])"))
	})
}

// non_null removes Nullable from its argument's type, fails with
// NOT_NULL_VIOLATION carrying no table/column metadata when evaluated on NULL,
// and respects short-circuit evaluation order in WHERE, AND, OR, CASE, and
// COALESCE.
func TestNonNullFunctionAndShortCircuit(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, str := int64Value, stringValue

			cl.checkBoth(t, "SELECT id, non_null(note) AS note FROM nn_items WHERE note IS NOT NULL ORDER BY id", nil,
				cols("id", "INT64", "note", "STRING"), []*osmiav1.Row{values(i(1), str("ok"))}, true)
			cl.checkBoth(t, "SELECT id FROM nn_items WHERE val IS NOT NULL AND non_null(val) > 5 ORDER BY id", nil,
				cols("id", "INT64"), []*osmiav1.Row{values(i(1))}, true)
			cl.checkBoth(t, "SELECT id FROM nn_items WHERE val IS NULL OR non_null(val) > 5 ORDER BY id", nil,
				cols("id", "INT64"), []*osmiav1.Row{values(i(1)), values(i(2))}, true)
			cl.checkBoth(t, "SELECT CASE WHEN val IS NOT NULL THEN non_null(val) ELSE -1 END AS v FROM nn_items ORDER BY id", nil,
				cols("v", "INT64"), []*osmiav1.Row{values(i(10)), values(i(-1))}, true)
			cl.checkBoth(t, "SELECT COALESCE(CAST(7 AS Nullable(INT64)), non_null(val)) AS v FROM nn_items ORDER BY id", nil,
				cols("v", "INT64"), []*osmiav1.Row{values(i(7)), values(i(7))}, true)

			// Bind-time rejections: non-Nullable expression and bare NULL.
			for _, cs := range []struct{ sql, mark string }{
				{"SELECT non_null(id) FROM nn_items", "id"},
				{"SELECT non_null(NULL)", "NULL"},
			} {
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: offsetOf(t, cs.sql, cs.mark)}, sqlStep(cs.sql))
			}

			// Runtime NULL raises NOT_NULL_VIOLATION with no table/column metadata and rolls back prior writes.
			update := sqlStep("UPDATE nn_items SET note = 'changed' WHERE id = 1")
			cl.fails(t, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION"}, update, sqlStep("SELECT non_null(note) AS v FROM nn_items ORDER BY id"))
			cl.checkBoth(t, "SELECT note FROM nn_items WHERE id = 1", nil, cols("note", "Nullable(STRING)"), []*osmiav1.Row{values(str("ok"))}, true)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE nn_items (id INT64, note Nullable(STRING), val Nullable(INT64), PRIMARY KEY (id))"))
		admin.batch(t, sqlStep("INSERT INTO nn_items (id, note, val) VALUES (1, 'ok', 10), (2, NULL, NULL)"))
	})
}

// 2+-column scalar subqueries return Nullable(Struct(<col> <T>, ...)),
// yielding NULL on 0 rows, a Struct on 1 row with direct field access,
// VALUE_OUT_OF_RANGE on 2+ rows, INVALID_REQUEST for unnamed or duplicate
// columns, INVALID_VALUE past MaxFields/MaxDepth, and SIZE_LIMIT_EXCEEDED past
// the 32 MiB computed_value limit.
func TestMultiColumnScalarSubqueries(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, str, null := int64Value, stringValue, nullValue()

			// 0 rows -> NULL; 1 row -> Struct; field access -> Nullable(field type).
			cl.checkBoth(t,
				"SELECT (SELECT id, label FROM mc_items WHERE id = 99) AS miss, "+
					"(SELECT id, label FROM mc_items WHERE id = 1) AS hit, "+
					"(SELECT id, label FROM mc_items WHERE id = 1).label AS hit_label",
				nil,
				cols("miss", "Nullable(Struct(id INT64, label STRING))", "hit", "Nullable(Struct(id INT64, label STRING))", "hit_label", "Nullable(STRING)"),
				[]*osmiav1.Row{values(null, structValue(i(1), str("alpha")), str("alpha"))}, true)

			// Correlated 2-column scalar subquery across matching and non-matching rows.
			cl.checkBoth(t,
				"SELECT p.id, (SELECT m.label, m.qty FROM mc_items AS m WHERE m.id = p.id) AS info FROM mc_probes AS p ORDER BY p.id",
				nil,
				cols("id", "INT64", "info", "Nullable(Struct(label STRING, qty INT64))"),
				[]*osmiav1.Row{
					values(i(1), structValue(str("alpha"), i(10))),
					values(i(99), null),
				}, true)

			// 2+ rows -> VALUE_OUT_OF_RANGE and rolls back prior writes.
			update := sqlStep("UPDATE mc_items SET label = 'changed' WHERE id = 1")
			cl.fails(t, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}, update, sqlStep("SELECT (SELECT id, label FROM mc_items) AS v"))
			cl.checkBoth(t, "SELECT label FROM mc_items WHERE id = 1", nil, cols("label", "STRING"), []*osmiav1.Row{values(str("alpha"))}, true)

			// Missing or duplicate column names -> INVALID_REQUEST.
			for _, sql := range []string{
				"SELECT (SELECT 1, 2) AS v",
				"SELECT (SELECT id AS x, qty AS x FROM mc_items LIMIT 1) AS v",
			} {
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep(sql))
			}

			// MaxFields (257) and MaxDepth (17) -> INVALID_VALUE.
			var cols257 []string
			for k := range 257 {
				cols257 = append(cols257, fmt.Sprintf("1 AS c%d", k))
			}
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"},
				sqlStep("SELECT (SELECT "+strings.Join(cols257, ", ")+") AS v"))
			deep16 := strings.Repeat("Struct(x ", 16) + "INT64" + strings.Repeat(")", 16)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"},
				sqlStep(fmt.Sprintf("SELECT (SELECT CAST($p1 AS %s) AS a, 1 AS b) AS v", deep16), null))

			// 32 MiB computed_value limit -> SIZE_LIMIT_EXCEEDED(limit=computed_value).
			big17 := str(strings.Repeat("a", 17<<20))
			cl.fails(t, failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "computed_value"}},
				sqlStep("SELECT (SELECT CAST($p1 AS STRING) AS a, CAST($p2 AS STRING) AS b) AS v", big17, big17))
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t,
			sqlStep("CREATE TABLE mc_items (id INT64, label STRING, qty INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE mc_probes (id INT64, PRIMARY KEY (id))"),
		)
		admin.batch(t,
			sqlStep("INSERT INTO mc_items (id, label, qty) VALUES (1, 'alpha', 10), (2, 'beta', 20)"),
			sqlStep("INSERT INTO mc_probes (id) VALUES (1), (99)"),
		)
	})
}

// Standalone FROM unnest(?) AS u(...) supports 1-column scalar arrays, 1-field
// struct arrays, 2+-column struct arrays, empty arrays, and top-level batch
// INSERT ... SELECT with omitted column types, while rejecting pagination,
// START JOB, uninferred omitted types, MaxFields/MaxDepth violations, and a
// Nullable Array: a NULL parameter and a scalar subquery fail with
// TYPE_MISMATCH.
func TestStandaloneFromUnnest(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE unnest_rows (id INT64, code STRING, note Nullable(STRING), PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE unnest_tags (id INT64, tags Array(STRING), PRIMARY KEY (id))"))
			i, str, null := int64Value, stringValue, nullValue()

			// 1-col flat scalar array (non-empty and empty).
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x INT64) ORDER BY u.x",
				[]*osmiav1.Value{arrayValue(i(3), i(1), i(2))},
				cols("x", "INT64"), []*osmiav1.Row{values(i(1)), values(i(2)), values(i(3))}, true)
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x INT64)",
				[]*osmiav1.Value{arrayValue()}, cols("x", "INT64"), nil, true)

			// 1-field Array(Struct) unpacks its single field.
			cl.checkBoth(t, "SELECT u.x FROM unnest(ARRAY[STRUCT(10 AS x), STRUCT(20 AS x)]) AS u(x) ORDER BY u.x DESC",
				nil, cols("x", "INT64"), []*osmiav1.Row{values(i(20)), values(i(10))}, true)

			// 2+-col struct array with WHERE, ORDER BY, LIMIT, GROUP BY, and empty array.
			rowsParam := arrayValue(
				structValue(i(1), str("a"), str("first")),
				structValue(i(2), str("a"), null),
				structValue(i(3), str("b"), str("third")),
			)
			cl.checkBoth(t, "SELECT u.id, u.code, u.note FROM unnest($p1) AS u(id INT64, code STRING, note Nullable(STRING)) WHERE u.id >= 2 ORDER BY u.id DESC LIMIT 2",
				[]*osmiav1.Value{rowsParam},
				cols("id", "INT64", "code", "STRING", "note", "Nullable(STRING)"),
				[]*osmiav1.Row{values(i(3), str("b"), str("third")), values(i(2), str("a"), null)}, true)
			cl.checkBoth(t, "SELECT u.code, count(*) AS n FROM unnest($p1) AS u(id INT64, code STRING, note Nullable(STRING)) GROUP BY u.code ORDER BY u.code",
				[]*osmiav1.Value{rowsParam},
				cols("code", "STRING", "n", "INT64"),
				[]*osmiav1.Row{values(str("a"), i(2)), values(str("b"), i(1))}, true)
			cl.checkBoth(t, "SELECT u.id, u.code FROM unnest($p1) AS u(id INT64, code STRING)",
				[]*osmiav1.Value{arrayValue()}, cols("id", "INT64", "code", "STRING"), nil, true)

			// Batch INSERT ... SELECT ... FROM unnest(?) AS u(...) with omitted types: empty then non-empty, plus ON CONFLICT & RETURNING.
			const insertBatch = "INSERT INTO unnest_rows (id, code, note) SELECT u.id, u.code, u.note FROM unnest($p1) AS u(id, code, note)"
			// The parameter of unnest is an Array that is not Nullable: its
			// null_value fails, and does not insert no rows.
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(insertBatch, "$p1")}},
				sqlStep(insertBatch, nullValue()))
			// An Array that can be NULL, such as a scalar subquery, fails with
			// TYPE_MISMATCH, and COALESCE expands NULL to no rows.
			emptyOrNull := "SELECT u FROM unnest((SELECT tags FROM unnest_tags WHERE id = 0)) AS u"
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(emptyOrNull, "(SELECT")}},
				sqlStep(emptyOrNull))
			cl.checkBoth(t, "SELECT u FROM unnest(COALESCE((SELECT tags FROM unnest_tags WHERE id = 0), ARRAY[])) AS u", nil,
				cols("u", "STRING"), nil, false)
			res := cl.batch(t, sqlStep(insertBatch, arrayValue()))
			if res[0].GetChangedCount() != 0 {
				t.Fatalf("empty unnest INSERT changed_count = %d, want 0", res[0].GetChangedCount())
			}
			res = cl.batch(t, sqlStep(insertBatch+" RETURNING id, code", rowsParam))
			if res[0].GetChangedCount() != 3 || len(res[0].GetRows().GetRows()) != 3 {
				t.Fatalf("non-empty unnest INSERT changed_count = %d, rows = %d, want 3", res[0].GetChangedCount(), len(res[0].GetRows().GetRows()))
			}
			cl.checkBoth(t, "SELECT id, code, note FROM unnest_rows ORDER BY id", nil,
				cols("id", "INT64", "code", "STRING", "note", "Nullable(STRING)"),
				[]*osmiav1.Row{values(i(1), str("a"), str("first")), values(i(2), str("a"), null), values(i(3), str("b"), str("third"))}, true)

			// Upsert with reordered target columns.
			cl.batch(t, sqlStep(
				"INSERT INTO unnest_rows (code, id, note) SELECT u.c, u.i, u.n FROM unnest($p1) AS u(c, i, n) ON CONFLICT (id) DO UPDATE SET code = excluded.code, note = excluded.note",
				arrayValue(structValue(str("a2"), i(1), str("updated")), structValue(str("d"), i(4), null)),
			))
			cl.checkBoth(t, "SELECT id, code, note FROM unnest_rows WHERE id IN (1, 4) ORDER BY id", nil,
				cols("id", "INT64", "code", "STRING", "note", "Nullable(STRING)"),
				[]*osmiav1.Row{values(i(1), str("a2"), str("updated")), values(i(4), str("d"), null)}, true)

			// Rejections: pagination (INVALID_REQUEST), START JOB (INVALID_REQUEST),
			// omitted types outside INSERT ... SELECT (TYPE_MISMATCH), MaxFields/MaxDepth (INVALID_VALUE).
			gotPage, _ := cl.query(t, &osmiav1.QueryRequest{
				Sql:      "SELECT u.x FROM unnest($p1) AS u(x INT64) ORDER BY u.x",
				Params:   paramsOf(arrayValue(i(1), i(2))),
				PageSize: 1,
			})
			checkFailure(t, "paginated standalone unnest", gotPage, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"})

			jobRes, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
				Sql:    "START JOB INSERT INTO unnest_rows (id, code, note) SELECT u.id, u.code, u.note FROM unnest($p1) AS u(id, code, note)",
				Params: paramsOf(rowsParam),
			})
			checkFailure(t, "START JOB of a standalone unnest", record(t, "StartJob", jobRes, err), failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"})
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "28"}},
				sqlStep("SELECT u.a, u.b FROM unnest($p1) AS u(a, b)", arrayValue(structValue(i(1), i(2)))))

			var cols257 []string
			for k := range 257 {
				cols257 = append(cols257, fmt.Sprintf("c%d INT64", k))
			}
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"},
				sqlStep("SELECT * FROM unnest($p1) AS u("+strings.Join(cols257, ", ")+")", arrayValue()))
			deep15 := strings.Repeat("Struct(x ", 15) + "INT64" + strings.Repeat(")", 15)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"},
				sqlStep(fmt.Sprintf("SELECT u.a, u.b FROM unnest($p1) AS u(a %s, b INT64)", deep15), arrayValue()))
		},
	})
}

// Standalone 1-column FROM unnest($p) infers and unpacks a 1-field
// Array(Struct(<col> <T>)) when <T> is Nullable, Array, or JSON, preserves
// quoted SQL output aliases when inferring with no column list, keeps flat
// Array(T) for non-null Struct/Map/Nominal, enforces MaxDepth = 16 vs 17, and
// preserves RowIndexed rowIndex metadata and returned_row_indices under
// ON ROW ERROR SKIP.
func TestStandaloneOneColWrappedUnnest(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TYPE code_t AS STRING"),
				sqlStep("CREATE TABLE u1_items (id INT64, note Nullable(STRING), code Nullable(code_t), info Nullable(Struct(k STRING, v INT64)), payload JSON, tags Array(STRING), flat_info Struct(k STRING, v INT64), PRIMARY KEY (id))"),
				sqlStep("CREATE STREAM u1_stream (id INT64, note Nullable(STRING), payload JSON, tags Array(STRING), CHECK (id >= 0))"),
			)
			i, str, null := int64Value, stringValue, nullValue()
			wrap := func(vals ...*osmiav1.Value) *osmiav1.Value {
				elems := make([]*osmiav1.Value, len(vals))
				for idx, v := range vals {
					elems[idx] = structValue(v)
				}
				return arrayValue(elems...)
			}

			// Explicit 1-col Nullable(INT64), Nullable(Nominal), Nullable(Struct), JSON, and Array(STRING).
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x Nullable(INT64))",
				[]*osmiav1.Value{wrap(i(10), null, i(20))},
				cols("x", "Nullable(INT64)"),
				[]*osmiav1.Row{values(i(10)), values(null), values(i(20))}, true)
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x Nullable(code_t))",
				[]*osmiav1.Value{wrap(str("a"), null)},
				cols("x", "Nullable(public.code_t)"),
				[]*osmiav1.Row{values(str("a")), values(null)}, true)
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x Nullable(Struct(k STRING, v INT64)))",
				[]*osmiav1.Value{wrap(structValue(str("p"), i(1)), null)},
				cols("x", "Nullable(Struct(k STRING, v INT64))"),
				[]*osmiav1.Row{values(structValue(str("p"), i(1))), values(null)}, true)
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x JSON)",
				[]*osmiav1.Value{wrap(jsonValue(`{"a":1}`), jsonValue(`"ok"`))},
				cols("x", "JSON"),
				[]*osmiav1.Row{values(jsonValue(`{"a":1}`)), values(jsonValue(`"ok"`))}, true)
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x Array(STRING))",
				[]*osmiav1.Value{wrap(arrayValue(str("a"), str("b")), arrayValue())},
				cols("x", "Array(STRING)"),
				[]*osmiav1.Row{values(arrayValue(str("a"), str("b"))), values(arrayValue())}, true)

			// Non-null flat Struct, Map, and Nominal stay flat Array(T).
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x Struct(k STRING, v INT64))",
				[]*osmiav1.Value{arrayValue(structValue(str("x"), i(7)))},
				cols("x", "Struct(k STRING, v INT64)"),
				[]*osmiav1.Row{values(structValue(str("x"), i(7)))}, true)
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x Map(STRING, INT64))",
				[]*osmiav1.Value{arrayValue(mapValue(str("k"), i(3)))},
				cols("x", "Map(STRING, INT64)"),
				[]*osmiav1.Row{values(mapValue(str("k"), i(3)))}, true)
			cl.checkBoth(t, "SELECT u.x FROM unnest($p1) AS u(x code_t)",
				[]*osmiav1.Value{arrayValue(str("c1"), str("c2"))},
				cols("x", "public.code_t"),
				[]*osmiav1.Row{values(str("c1")), values(str("c2"))}, true)

			// No-column-list INSERT with quoted uppercase alias AS "BadAlias".
			res := cl.batch(t, sqlStep(`INSERT INTO u1_items (id, note, info, payload, tags, flat_info) SELECT 1, "BadAlias", NULL, JSON '{}', ARRAY[], STRUCT('k' AS k, 1 AS v) FROM unnest($p1) AS "BadAlias"`, wrap(str("hi"))))
			if res[0].GetChangedCount() != 1 {
				t.Fatalf("BadAlias unnest insert changed_count = %d, want 1", res[0].GetChangedCount())
			}

			// MaxDepth = 16 succeeds; depth 17 fails with INVALID_VALUE.
			deep14 := strings.Repeat("Struct(x ", 14) + "INT64" + strings.Repeat(")", 14)
			deep15 := strings.Repeat("Struct(x ", 15) + "INT64" + strings.Repeat(")", 15)
			cl.checkBoth(t, fmt.Sprintf("SELECT u.x FROM unnest($p1) AS u(x Nullable(%s))", deep14),
				[]*osmiav1.Value{arrayValue()},
				cols("x", fmt.Sprintf("Nullable(%s)", deep14)), nil, true)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"},
				sqlStep(fmt.Sprintf("SELECT u.x FROM unnest($p1) AS u(x Nullable(%s))", deep15), arrayValue()))

			// ON ROW ERROR SKIP Row-Indexed INSERT and EMIT over 1-column wrapped unnest($p).
			checkSkip := func(label string, got *osmiav1.StepResult, wantCount uint64, wantReturned []uint32, wantErrRow uint32, wantErrReason string) {
				t.Helper()
				if got.GetChangedCount() != wantCount {
					t.Errorf("%s: changed_count = %d, want %d", label, got.GetChangedCount(), wantCount)
				}
				if gotIdx := got.GetReturnedRowIndices(); !slices.Equal(gotIdx, wantReturned) {
					t.Errorf("%s: returned_row_indices = %v, want %v", label, gotIdx, wantReturned)
				}
				errs := got.GetRowErrors()
				if len(errs) != 1 || errs[0].GetRowIndex() != wantErrRow || errs[0].GetReason() != wantErrReason {
					t.Errorf("%s: row_errors = %v, want [{rowIndex:%d reason:%s}]", label, errs, wantErrRow, wantErrReason)
				}
			}

			insNull := cl.batch(t, sqlStep(
				"INSERT INTO u1_items (id, note, info, payload, tags, flat_info) SELECT CASE WHEN u.note IS NULL THEN 1 WHEN u.note = 'ok' THEN 20 ELSE 21 END, u.note, NULL, JSON '{}', ARRAY[], STRUCT('k' AS k, 1 AS v) FROM unnest($p1) AS u(note) ON ROW ERROR SKIP RETURNING id",
				wrap(str("ok"), null, str("ok2")),
			))
			checkSkip("INSERT Nullable ON ROW ERROR SKIP", insNull[0], 2, []uint32{0, 2}, 1, "UNIQUE_VIOLATION")

			insJSON := cl.batch(t, sqlStep(
				"INSERT INTO u1_items (id, note, info, payload, tags, flat_info) SELECT non_null(CAST(u.payload->'id' AS Nullable(INT64))), NULL, NULL, u.payload, ARRAY[], STRUCT('k' AS k, 1 AS v) FROM unnest($p1) AS u(payload) ON ROW ERROR SKIP RETURNING id",
				wrap(jsonValue(`{"id":30}`), jsonValue(`{"id":null}`), jsonValue(`{"id":31}`)),
			))
			checkSkip("INSERT JSON ON ROW ERROR SKIP", insJSON[0], 2, []uint32{0, 2}, 1, "NOT_NULL_VIOLATION")

			emitArr := cl.batch(t, sqlStep(
				"EMIT INTO u1_stream (id, payload, tags) VALUES (CASE WHEN has(u.tags, 'bad') THEN -1 ELSE length(u.tags) END, JSON '{}', u.tags) FROM unnest($p1) AS u(tags) ON ROW ERROR SKIP RETURNING id",
				wrap(arrayValue(str("a")), arrayValue(str("bad")), arrayValue(str("c"), str("d"))),
			))
			checkSkip("EMIT Array ON ROW ERROR SKIP", emitArr[0], 2, []uint32{0, 2}, 1, "CHECK_VIOLATION")

			// Validation error inside a wrapped 1-col RowIndexed element carries rowIndex metadata.
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{"rowIndex": "1"}},
				sqlStep("EMIT INTO u1_stream (id, payload, tags) VALUES (1, u.payload, ARRAY[]) FROM unnest($p1) AS u(payload)",
					wrap(jsonValue(`{}`), null)))
		},
	})
}
