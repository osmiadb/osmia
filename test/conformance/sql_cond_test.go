package conformance

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check the conditional expressions (CASE, COALESCE,
// NULLIF), the predicates BETWEEN, IN, and LIKE, the operator ||, and the
// order in which an expression evaluates its parts.

// selectCase is one item of a SELECT, with the type of its column and its
// value in each row.
type selectCase struct {
	expr string
	typ  string
	want []*osmiav1.Value
}

// checkItems runs SELECT with the items of cases, after the clause from,
// and fails the test when a column does not have its type or a row its
// values. The items are columns v0, v1, and so on, and the rows are in
// their order.
func (c *client) checkItems(t *testing.T, from string, params []*osmiav1.Value, cases []selectCase) {
	t.Helper()
	var items []string
	var columns []*osmiav1.Column
	var rows []*osmiav1.Row
	next := 0
	for i, cs := range cases {
		name := "v" + strconv.Itoa(i)
		expr, n := numbered(cs.expr, next)
		next += n
		items = append(items, expr+" AS "+name)
		columns = append(columns, &osmiav1.Column{Name: name, Type: cs.typ})
		for r, v := range cs.want {
			if r == len(rows) {
				rows = append(rows, values())
			}
			rows[r].Values = append(rows[r].Values, v)
		}
	}
	c.checkValues(t, "SELECT "+strings.Join(items, ", ")+from, params, columns, rows)
}

// CASE returns the value of the first branch whose WHEN is TRUE, or of
// ELSE, or NULL without ELSE. CASE <operand> compares the operand with each
// WHEN by =, so NULL matches nothing. COALESCE returns its first argument
// that is not NULL. NULLIF returns NULL when its arguments are equal, and
// its first argument otherwise. A literal in a branch or an argument takes
// the type of the others: a number a UINT64, and a string a DATE.
func TestConditionalExpressionsGiveTheirValues(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, u, str, null := int64Value, uint64Value, stringValue, nullValue()
			cl.checkItems(t, " FROM conds ORDER BY id", nil, []selectCase{
				{"CASE WHEN n = 1 THEN 'one' WHEN n > 1 THEN 'many' END", "Nullable(STRING)", []*osmiav1.Value{str("one"), null, str("many")}},
				{"CASE WHEN n > 0 THEN 'pos' WHEN n > 2 THEN 'big' ELSE 'none' END", "STRING", []*osmiav1.Value{str("pos"), str("none"), str("pos")}},
				{"CASE n WHEN 1 THEN 'one' WHEN 3 THEN 'three' ELSE 'other' END", "STRING", []*osmiav1.Value{str("one"), str("other"), str("three")}},
				{"CASE NULL WHEN NULL THEN 1 ELSE 2 END", "INT64", []*osmiav1.Value{i(2), i(2), i(2)}},
				{"CASE WHEN n IS NULL THEN u ELSE 0 END", "UINT64", []*osmiav1.Value{u(0), u(20), u(0)}},
				{"COALESCE(n, 0)", "INT64", []*osmiav1.Value{i(1), i(0), i(3)}},
				{"COALESCE(n, n, NULL)", "Nullable(INT64)", []*osmiav1.Value{i(1), null, i(3)}},
				{"COALESCE(NULL, s, 'z')", "STRING", []*osmiav1.Value{str("a"), str("z"), str("b")}},
				{"COALESCE(d, '2000-01-01')", "DATE", []*osmiav1.Value{dateValue(2026, 1, 15), dateValue(2000, 1, 1), dateValue(2000, 1, 1)}},
				{"NULLIF(n, 1)", "Nullable(INT64)", []*osmiav1.Value{null, null, i(3)}},
				{"NULLIF(u, 20)", "Nullable(UINT64)", []*osmiav1.Value{u(10), null, u(30)}},
				{"NULLIF(s, 'b')", "Nullable(STRING)", []*osmiav1.Value{str("a"), null, null}},
			})
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE conds (id INT64, n Nullable(INT64), u UINT64, d Nullable(DATE), s Nullable(STRING), PRIMARY KEY (id))"))
		admin.batch(t, sqlStep("INSERT INTO conds (id, n, u, d, s) VALUES (1, 1, 10, DATE '2026-01-15', 'a'), (2, NULL, 20, NULL, NULL), (3, 3, 30, NULL, 'b')"))
	})
}

// BETWEEN is TRUE when the value is at or between its ends, and IN when the
// value equals an element of the list. IN follows the three-valued logic of
// =, and the other predicates and || are NULL when an operand is NULL. LIKE
// matches % with any characters and _ with one character, a code point,
// in their case. Only the character of ESCAPE escapes another: a backslash
// matches itself. || joins two STRING values, or two BYTES values.
func TestPredicatesAndConcatenationGiveTheirValues(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			yes, no, null := []*osmiav1.Value{boolValue(true)}, []*osmiav1.Value{boolValue(false)}, []*osmiav1.Value{nullValue()}
			const boolType, nullableBool = "BOOL", "Nullable(BOOL)"
			cl.checkItems(t, "", nil, []selectCase{
				{"2 BETWEEN 1 AND 3", boolType, yes},
				{"1 BETWEEN 1 AND 1", boolType, yes},
				{"3 BETWEEN 1 AND 2", boolType, no},
				{"2 BETWEEN 3 AND 1", boolType, no},
				{"2 NOT BETWEEN 1 AND 3", boolType, no},
				{"'b' BETWEEN 'a' AND 'c'", boolType, yes},
				{"5 BETWEEN NULL AND 3", nullableBool, null},
				{"5 NOT BETWEEN NULL AND 3", nullableBool, null},
				{"NULL BETWEEN 1 AND 3", nullableBool, null},
				{"2 IN (1, 2, 3)", boolType, yes},
				{"4 IN (1, 2, 3)", boolType, no},
				{"4 NOT IN (1, 2, 3)", boolType, yes},
				{"1 IN (1, NULL)", nullableBool, yes},
				{"1 IN (2, NULL)", nullableBool, null},
				{"1 NOT IN (2, NULL)", nullableBool, null},
				{"1 NOT IN (1, NULL)", nullableBool, no},
				{"NULL IN (1)", nullableBool, null},
				{"STRUCT(1 AS a, CAST(NULL AS Nullable(INT64)) AS b) IN (STRUCT(1 AS a, 2 AS b))", nullableBool, null},
				{"STRUCT(1 AS a, CAST(NULL AS Nullable(INT64)) AS b) IN (STRUCT(2 AS a, 2 AS b))", nullableBool, no},
				{"ARRAY[1, 2] IN (ARRAY[2, 1], ARRAY[1, 2])", boolType, yes},
				{"'abc' LIKE 'a%'", boolType, yes},
				{"'abc' LIKE 'A%'", boolType, no},
				{"'abc' LIKE '%c'", boolType, yes},
				{"'abc' LIKE '_b_'", boolType, yes},
				{"'abc' LIKE '__'", boolType, no},
				{"'abc' NOT LIKE 'a%'", boolType, no},
				{"'日本語' LIKE '日_語'", boolType, yes},
				{"'日本語' LIKE '___'", boolType, yes},
				{"'' LIKE '%'", boolType, yes},
				{"'' LIKE '_'", boolType, no},
				{"'a\\b' LIKE 'a\\b'", boolType, yes},
				{"'a_' LIKE 'a\\_'", boolType, no},
				{"'a%' LIKE 'a!%' ESCAPE '!'", boolType, yes},
				{"'ab' LIKE 'a!%' ESCAPE '!'", boolType, no},
				{"'a_' LIKE 'a!_' ESCAPE '!'", boolType, yes},
				{"'a!' LIKE 'a!!' ESCAPE '!'", boolType, yes},
				{"'a%' LIKE 'aé%' ESCAPE 'é'", boolType, yes},
				{"'a%b' LIKE 'a%%b' ESCAPE '%'", boolType, yes},
				{"NULL LIKE 'a'", nullableBool, null},
				{"'a' LIKE NULL", nullableBool, null},
				{"'a' LIKE 'a' ESCAPE NULL", nullableBool, null},
				{"'ab' || 'cd'", "STRING", []*osmiav1.Value{stringValue("abcd")}},
				{"'a' || '' || 'é'", "STRING", []*osmiav1.Value{stringValue("aé")}},
				{"X'01' || X'0203'", "BYTES", []*osmiav1.Value{bytesValue(1, 2, 3)}},
				{"'a' || NULL", "Nullable(STRING)", null},
				{"NULL || X'01'", "Nullable(BYTES)", null},
			})
			// The same operators on the values of columns and parameters.
			b := boolValue
			cl.checkItems(t, " FROM preds ORDER BY id", []*osmiav1.Value{int64Value(3), stringValue("x"), stringValue("\\")}, []selectCase{
				{"n BETWEEN 1 AND $p1", nullableBool, []*osmiav1.Value{b(true), nullValue(), b(true)}},
				{"n IN (2, 3)", nullableBool, []*osmiav1.Value{b(false), nullValue(), b(true)}},
				{"s LIKE $p1 || '%'", nullableBool, []*osmiav1.Value{b(true), b(false), b(true)}},
				{"s LIKE '_\\%_' ESCAPE $p1", nullableBool, []*osmiav1.Value{b(false), b(true), b(true)}},
				{"s || '!'", "STRING", []*osmiav1.Value{stringValue("x_1!"), stringValue("y%2!"), stringValue("x%3!")}},
			})
			idColumn := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			cl.checkBoth(t, "SELECT id FROM preds WHERE id BETWEEN 2 AND 3 AND s NOT LIKE 'y%'", nil, idColumn, int64Rows(3), false)
			cl.checkBoth(t, "SELECT id FROM preds WHERE id NOT IN (1, 3)", nil, idColumn, int64Rows(2), false)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE preds (id INT64, n Nullable(INT64), s STRING, PRIMARY KEY (id))"))
		admin.batch(t, sqlStep("INSERT INTO preds (id, n, s) VALUES (1, 1, 'x_1'), (2, NULL, 'y%2'), (3, 3, 'x%3')"))
	})
}

// Each predicate and conditional expression refuses its operands when
// their types do not match, with TYPE_MISMATCH and sqlOffset at the operand.
// A call of COALESCE or NULLIF with the wrong number of arguments fails with
// SQL_SYNTAX. A string literal that takes the type DATE from the other
// branches and is not a date fails with INVALID_VALUE, and a number that the
// type UINT64 does not hold with VALUE_OUT_OF_RANGE. An ESCAPE that is not
// one character, and a pattern with the escape character at its end or
// before another character than %, _, and itself, fail with INVALID_VALUE
// when LIKE is evaluated.
func TestPredicatesAndConditionalsRefuseWrongOperands(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, cs := range []struct {
				sql, reason string
				// at is the text at sqlOffset: its last occurrence in the
				// statement. It is "" for an error without sqlOffset.
				at string
			}{
				{"SELECT 1 || 'a' AS v", "TYPE_MISMATCH", "1"},
				{"SELECT 'a' || X'01' AS v", "TYPE_MISMATCH", "X'01'"},
				{"SELECT name || id AS v FROM items", "TYPE_MISMATCH", "id"},
				{"SELECT 1 LIKE 'a' AS v", "TYPE_MISMATCH", "1"},
				{"SELECT X'61' LIKE 'a' AS v", "TYPE_MISMATCH", "X'61'"},
				{"SELECT 'a' LIKE 'a' ESCAPE 1 AS v", "TYPE_MISMATCH", "1"},
				{"SELECT 1 BETWEEN 'a' AND 2 AS v", "TYPE_MISMATCH", "'a'"},
				{"SELECT ARRAY[1] BETWEEN ARRAY[0] AND ARRAY[2] AS v", "TYPE_MISMATCH", "ARRAY[1]"},
				{"SELECT id FROM items WHERE id IN (1, 'a')", "TYPE_MISMATCH", "'a'"},
				{"SELECT CASE WHEN 1 THEN 2 END AS v", "TYPE_MISMATCH", "1"},
				{"SELECT CASE WHEN TRUE THEN 1 ELSE 'a' END AS v", "TYPE_MISMATCH", "'a'"},
				{"SELECT CASE id WHEN 'a' THEN 1 END AS v FROM items", "TYPE_MISMATCH", "'a'"},
				{"SELECT COALESCE(qty, name) AS v FROM items", "TYPE_MISMATCH", "name"},
				{"SELECT NULLIF(name, id) AS v FROM items", "TYPE_MISMATCH", "id"},
				{"SELECT COALESCE() AS v", "SQL_SYNTAX", "COALESCE"},
				{"SELECT NULLIF(1) AS v", "SQL_SYNTAX", "NULLIF"},
				{"SELECT nullif(1, 2, 3) AS v", "SQL_SYNTAX", "nullif"},
				{"SELECT CASE WHEN TRUE THEN DATE '2026-01-01' ELSE '2026-13-01' END AS v", "INVALID_VALUE", ""},
				{"SELECT COALESCE(CAST(1 AS UINT64), -1) AS v", "VALUE_OUT_OF_RANGE", ""},
				{"SELECT name LIKE 'a' ESCAPE '' AS v FROM items", "INVALID_VALUE", ""},
				{"SELECT name LIKE 'a' ESCAPE '!!' AS v FROM items", "INVALID_VALUE", ""},
				{"SELECT name LIKE 'a!' ESCAPE '!' AS v FROM items", "INVALID_VALUE", ""},
				{"SELECT name LIKE '!a' ESCAPE '!' AS v FROM items", "INVALID_VALUE", ""},
			} {
				want := failure{code: connect.CodeInvalidArgument, reason: cs.reason}
				switch {
				case cs.reason == "VALUE_OUT_OF_RANGE":
					want.code = connect.CodeOutOfRange
				case cs.at != "":
					want.metadata = map[string]string{"sqlOffset": strconv.Itoa(strings.LastIndex(cs.sql, cs.at))}
				}
				cl.fails(t, want, sqlStep(cs.sql))
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createItems))
		admin.batch(t, sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'a', NULL)"))
	})
}

// An expression that the order of the evaluation does not reach causes no
// error: the branches of CASE after the one that it chooses, the arguments
// of COALESCE after the first that is not NULL, the right operand of AND
// after FALSE and of OR after TRUE, the expressions of a row that WHERE
// leaves out, and an expression of constants alone, which follows the same
// rules. The same expression fails with VALUE_OUT_OF_RANGE where the order
// reaches it. The failing expression is 9223372036854775807 + x, which
// leaves the range of INT64 for each x > 0.
func TestAnExpressionThatIsNotEvaluatedCausesNoError(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE ev (id INT64, x INT64, n Nullable(INT64), PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO ev (id, x, n) VALUES (1, 1, 5), (2, 0, NULL), (3, -1, NULL)"))
			const f = "9223372036854775807 + x"
			const overflow = "9223372036854775807 + 1"
			i, b := int64Value, boolValue
			top := int64(math.MaxInt64)
			cl.checkItems(t, " FROM ev ORDER BY id", nil, []selectCase{
				{"CASE WHEN x > 0 THEN 0 ELSE " + f + " END", "INT64", []*osmiav1.Value{i(0), i(top), i(top - 1)}},
				{"CASE WHEN x <= 0 THEN " + f + " ELSE 0 END", "INT64", []*osmiav1.Value{i(0), i(top), i(top - 1)}},
				{"CASE WHEN x > 0 THEN 1 WHEN " + f + " > 0 THEN 2 END", "Nullable(INT64)", []*osmiav1.Value{i(1), i(2), i(2)}},
				{"CASE x WHEN 1 THEN 0 WHEN " + f + " THEN 1 ELSE 2 END", "INT64", []*osmiav1.Value{i(0), i(2), i(2)}},
				{"COALESCE(n, " + f + ")", "INT64", []*osmiav1.Value{i(5), i(top), i(top - 1)}},
				{"x <= 0 AND " + f + " > 0", "BOOL", []*osmiav1.Value{b(false), b(true), b(true)}},
				{"x > 0 OR " + f + " > 0", "BOOL", []*osmiav1.Value{b(true), b(true), b(true)}},
				{"CASE WHEN x > -5 THEN x ELSE " + overflow + " END", "INT64", []*osmiav1.Value{i(1), i(0), i(-1)}},
				{"COALESCE(x, " + overflow + ")", "INT64", []*osmiav1.Value{i(1), i(0), i(-1)}},
				{"x > -5 OR " + overflow + " > 0", "BOOL", []*osmiav1.Value{b(true), b(true), b(true)}},
			})
			cl.checkItems(t, "", nil, []selectCase{
				{"CASE WHEN TRUE THEN 1 ELSE " + overflow + " END", "INT64", []*osmiav1.Value{i(1)}},
				{"CASE 1 WHEN 1 THEN 1 WHEN " + overflow + " THEN 2 END", "Nullable(INT64)", []*osmiav1.Value{i(1)}},
				{"COALESCE(1, " + overflow + ")", "INT64", []*osmiav1.Value{i(1)}},
				{"FALSE AND " + overflow + " > 0", "BOOL", []*osmiav1.Value{b(false)}},
				{"TRUE OR " + overflow + " > 0", "BOOL", []*osmiav1.Value{b(true)}},
			})
			// WHERE leaves out the rows where the expressions of the other
			// clauses fail.
			v := []*osmiav1.Column{{Name: "v", Type: "INT64"}}
			idColumn := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
			cl.checkBoth(t, "SELECT "+f+" AS v FROM ev WHERE x <= 0", nil, v, []*osmiav1.Row{values(i(top)), values(i(top - 1))}, false)
			cl.checkBoth(t, "SELECT "+overflow+" AS v FROM ev WHERE x > 5", nil, v, nil, false)
			cl.checkBoth(t, "SELECT id FROM ev WHERE x <= 0 ORDER BY "+f, nil, idColumn, int64Rows(3, 2), true)
			cl.checkBoth(t, "SELECT id FROM ev WHERE x <= 0 AND "+f+" > 0", nil, idColumn, int64Rows(2, 3), false)

			want := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, sql := range []string{
				"SELECT CASE WHEN x >= 0 THEN " + f + " ELSE 0 END AS v FROM ev",
				"SELECT CASE WHEN x < 0 THEN 1 WHEN " + f + " > 0 THEN 2 END AS v FROM ev",
				"SELECT COALESCE(NULL, " + f + ") AS v FROM ev",
				"SELECT x >= 0 AND " + f + " > 0 AS v FROM ev",
				"SELECT x < 0 OR " + f + " > 0 AS v FROM ev",
				"SELECT CASE WHEN x > 0 THEN x ELSE " + overflow + " END AS v FROM ev",
				"SELECT " + f + " AS v FROM ev",
				"SELECT id FROM ev ORDER BY " + f,
				"UPDATE ev SET n = " + f,
			} {
				cl.fails(t, want, sqlStep(sql))
			}
			if r := cl.batch(t, sqlStep("UPDATE ev SET n = "+f+" WHERE x <= 0"))[0]; r.GetMatchedCount() != 2 {
				t.Errorf("the UPDATE of the rows where x <= 0 has matched_count %d, want 2", r.GetMatchedCount())
			}
		},
	})
}

// A value that || computes has at most 32 MiB, counted as the bytes of the
// value in a row without the ID of its column. A value of exactly 32 MiB
// is computed, and a value with one byte more fails with
// SIZE_LIMIT_EXCEEDED and limit=computed_value, also when it is a step in
// the middle of a chain, and for BYTES. A chain after NULL computes no
// value. The value of a column is not a computed value.
func TestAConcatenationOverTheComputedValueLimitFails(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			extraRows := cl.queryNotRecorded(t, "", "SELECT extra FROM blobs_meta")
			extra := extraRows[0].GetValues()[0].GetStringValue()
			ok := []*osmiav1.Column{{Name: "ok", Type: "BOOL"}}
			for _, sql := range []string{
				"SELECT body || body IS NOT NULL AS ok FROM blobs",
				"SELECT CAST(body AS BYTES) || CAST(body AS BYTES) IS NOT NULL AS ok FROM blobs",
				"SELECT body || body || NULL IS NULL AS ok FROM blobs",
				"SELECT NULL || body || body || '" + extra + "' IS NULL AS ok FROM blobs",
			} {
				cl.checkBoth(t, sql, nil, ok, []*osmiav1.Row{values(boolValue(true))}, false)
			}
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "computed_value"}}
			extraHex := "X'00'"
			if len(extra) == 2 {
				extraHex = "X'0000'"
			}
			for _, sql := range []string{
				"SELECT body || body || '" + extra + "' IS NOT NULL AS ok FROM blobs",
				"SELECT body || '" + extra + "' || body IS NOT NULL AS ok FROM blobs",
				"SELECT body || body || '" + extra + "' || NULL IS NULL AS ok FROM blobs",
				"SELECT CAST(body AS BYTES) || CAST(body AS BYTES) || " + extraHex + " IS NOT NULL AS ok FROM blobs",
				"UPDATE blobs SET body = body || body || '" + extra + "'",
			} {
				cl.fails(t, want, sqlStep(sql))
			}
		},
	}, func(t *testing.T, admin *client) {
		maxStr := maxComputedStrBytes(t, admin)
		half := maxStr / 2
		extra := "a"
		if 2*half < maxStr {
			extra = "aa"
		}
		admin.execDDL(t, sqlStep(createBlobs), sqlStep("CREATE TABLE blobs_meta (id INT64, extra STRING, PRIMARY KEY (id))"))
		admin.batch(t,
			sqlStep(sqlRepeatInsert("blobs", "id", "body", 1, 'a', half)),
			sqlStep("INSERT INTO blobs_meta (id, extra) VALUES (1, $p1)", stringValue(extra)),
		)
	})
}

// BETWEEN on a column of the primary key narrows the range that a batch
// reads to its ends. So a batch that commits while the batch that read
// waits at the hold point conflicts with it only when it writes a key in
// that range.
func TestBetweenNarrowsTheRangeThatABatchReads(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (10)"))
			conflicts := 0.0
			for _, cc := range []struct {
				insert   int64
				conflict bool
			}{{30, false}, {5, false}, {20, true}} {
				a := sqlBatch("SELECT * FROM t WHERE id BETWEEN 10 AND 20", "INSERT INTO u (id) VALUES ("+strconv.FormatInt(cc.insert, 10)+")")
				got, _ := heldBatch(t, cl, control, a, func() {
					if got := cl.executeTx(t, sqlBatch("INSERT INTO t (id) VALUES ("+strconv.FormatInt(cc.insert, 10)+")")); got.code != 0 {
						t.Fatalf("batch B = %v, want its results", got)
					}
				})
				if got.code != 0 {
					t.Fatalf("batch A with an insert of %d into t = %v, want its results", cc.insert, got)
				}
				if cc.conflict {
					conflicts++
				}
				if got := batchTxCounts(t, s).conflicts; got != conflicts {
					t.Errorf("after an insert of %d into t, the metrics count %v conflicts, want %v", cc.insert, got, conflicts)
				}
			}
		},
	})
}
