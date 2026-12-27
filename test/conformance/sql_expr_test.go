package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check the operators and the types of the
// expressions, and the errors of the values that a statement writes.

// The operators give their values, with NULL as UNKNOWN in the three-valued
// logic of SQL. STRING compares as bytes, and FALSE is less than TRUE. AND
// and OR do not evaluate the operands after the one that decides the result.
func TestOperatorsGiveTheirValues(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const (
				boolType     = "BOOL"
				nullableBool = "Nullable(BOOL)"
				int64Type    = "INT64"
				nullableInt  = "Nullable(INT64)"
			)
			yes, no, null := boolValue(true), boolValue(false), nullValue()
			cases := []struct {
				expr string
				typ  string
				want *osmiav1.Value
			}{
				{"1 + 2", int64Type, int64Value(3)},
				{"5 - 7", int64Type, int64Value(-2)},
				{"9223372036854775806 + 1", int64Type, int64Value(9223372036854775807)},
				{"-9223372036854775807 - 1", int64Type, int64Value(-9223372036854775808)},
				{"-9223372036854775808", int64Type, int64Value(-9223372036854775808)},
				{"1 + NULL", nullableInt, null},
				{"1 = 1", boolType, yes},
				{"1 = 2", boolType, no},
				{"1 != 2", boolType, yes},
				{"1 <> 1", boolType, no},
				{"1 < 2", boolType, yes},
				{"2 < 1", boolType, no},
				{"2 <= 2", boolType, yes},
				{"3 <= 2", boolType, no},
				{"2 > 1", boolType, yes},
				{"1 > 1", boolType, no},
				{"1 >= 1", boolType, yes},
				{"0 >= 1", boolType, no},
				{"'a' = 'a'", boolType, yes},
				{`'it''s \n'`, "STRING", stringValue(`it's \n`)},
				{"'B' < 'a'", boolType, yes},
				{"'a' < 'ab'", boolType, yes},
				{"'é' > 'z'", boolType, yes},
				{"FALSE < TRUE", boolType, yes},
				{"TRUE = TRUE", boolType, yes},
				{"1 = NULL", nullableBool, null},
				{"NULL != 1", nullableBool, null},
				{"NULL = NULL", nullableBool, null},
				{"TRUE AND TRUE", boolType, yes},
				{"TRUE AND FALSE", boolType, no},
				{"FALSE AND NULL", nullableBool, no},
				{"TRUE AND NULL", nullableBool, null},
				{"FALSE OR FALSE", boolType, no},
				{"TRUE OR NULL", nullableBool, yes},
				{"FALSE OR NULL", nullableBool, null},
				{"NOT FALSE", boolType, yes},
				{"NOT TRUE", boolType, no},
				{"NOT NULL", nullableBool, null},
				{"FALSE AND 9223372036854775807 + 1 > 0", boolType, no},
				{"TRUE OR 9223372036854775807 + 1 > 0", boolType, yes},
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

			// The same operators on the values of columns and parameters.
			tri := []*osmiav1.Value{yes, no, null}
			var rows []*osmiav1.Row
			id := int64(0)
			for _, a := range tri {
				for _, b := range tri {
					id++
					rows = append(rows, values(int64Value(id), and(a, b), or(a, b), not(a)))
				}
			}
			cl.checkBoth(t, "SELECT id, a AND b AS x, a OR b AS y, NOT a AS z FROM logic ORDER BY id", nil,
				[]*osmiav1.Column{{Name: "id", Type: int64Type}, {Name: "x", Type: nullableBool}, {Name: "y", Type: nullableBool}, {Name: "z", Type: nullableBool}},
				rows, true)
			// WHERE passes only the rows for which the condition is TRUE.
			idColumn := []*osmiav1.Column{{Name: "id", Type: int64Type}}
			cl.checkBoth(t, "SELECT id FROM logic WHERE a AND b", nil, idColumn, []*osmiav1.Row{values(int64Value(1))}, false)
			cl.checkBoth(t, "SELECT id FROM logic WHERE NOT (a OR b)", nil, idColumn, []*osmiav1.Row{values(int64Value(5))}, false)
			cl.checkBoth(t, "SELECT id FROM logic WHERE a = $p1 AND b != $p2", []*osmiav1.Value{boolValue(false), boolValue(false)}, idColumn, []*osmiav1.Row{values(int64Value(4))}, false)
			cl.checkBoth(t, "SELECT id + $p1 AS n FROM logic WHERE id - 1 > 7", []*osmiav1.Value{int64Value(-9)},
				[]*osmiav1.Column{{Name: "n", Type: "Nullable(INT64)"}}, []*osmiav1.Row{values(int64Value(0))}, false)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep("CREATE TABLE logic (id INT64, a Nullable(BOOL), b Nullable(BOOL), PRIMARY KEY (id))"))
		tri := []*osmiav1.Value{boolValue(true), boolValue(false), nullValue()}
		var steps []*osmiav1.SqlStep
		id := int64(0)
		for _, a := range tri {
			for _, b := range tri {
				id++
				steps = append(steps, sqlStep("INSERT INTO logic (id, a, b) VALUES ($p1, $p2, $p3)", int64Value(id), a, b))
			}
		}
		admin.batch(t, steps...)
	})
}

// and, or, and not return the result of the operators on a and b, with
// NULL as UNKNOWN.
func and(a, b *osmiav1.Value) *osmiav1.Value {
	switch {
	case isFalse(a) || isFalse(b):
		return boolValue(false)
	case isNull(a) || isNull(b):
		return nullValue()
	}
	return boolValue(true)
}

func or(a, b *osmiav1.Value) *osmiav1.Value {
	switch {
	case isTrue(a) || isTrue(b):
		return boolValue(true)
	case isNull(a) || isNull(b):
		return nullValue()
	}
	return boolValue(false)
}

func not(a *osmiav1.Value) *osmiav1.Value {
	if isNull(a) {
		return a
	}
	return boolValue(!a.GetBoolValue())
}

func isNull(v *osmiav1.Value) bool {
	_, ok := v.GetKind().(*osmiav1.Value_Null)
	return ok
}
func isTrue(v *osmiav1.Value) bool  { return !isNull(v) && v.GetBoolValue() }
func isFalse(v *osmiav1.Value) bool { return !isNull(v) && !v.GetBoolValue() }

// An integer that leaves the range of INT64 fails with VALUE_OUT_OF_RANGE:
// a literal, and the result of '+', '-', and unary '-'. The statement fails
// only for a value that it computes: a row that WHERE leaves out does not
// fail. The failed batch writes nothing.
func TestAnIntegerOutOfRangeFails(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			want := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, step := range []*osmiav1.SqlStep{
				sqlStep("SELECT 9223372036854775808 AS n"),
				sqlStep("SELECT 9223372036854775807 + 1 AS n"),
				sqlStep("SELECT -9223372036854775808 - 1 AS n"),
				sqlStep("SELECT -(-9223372036854775808) AS n"),
				sqlStep("SELECT -CAST($p1 AS INT64) AS n", int64Value(-9223372036854775808)),
				sqlStep("SELECT qty + 1 AS n FROM items"),
				sqlStep("UPDATE items SET qty = qty + $p1", int64Value(1)),
				sqlStep("INSERT INTO items (id, name, qty) VALUES (3, 'c', $p1 - 1)", int64Value(-9223372036854775808)),
			} {
				cl.fails(t, want, sqlStep("UPDATE items SET name = 'changed'"), step)
			}
			cl.checkBoth(t, "SELECT qty + 1 AS n FROM items WHERE qty < 1", nil,
				[]*osmiav1.Column{{Name: "n", Type: "Nullable(INT64)"}}, []*osmiav1.Row{values(int64Value(1))}, false)
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns,
				[]*osmiav1.Row{item(1, "a", ptr(9223372036854775807)), item(2, "b", ptr(0))}, false)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createItems))
		admin.batch(t, sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'a', 9223372036854775807), (2, 'b', 0)"))
	})
}

// An operator, a column, or a clause that gets a value of another type than
// the type it takes fails with TYPE_MISMATCH, with sqlOffset at the
// operator or at the expression. The value is not converted. The check comes
// before the statement reads a row, so it fails on an empty table too.
func TestAValueOfAnotherTypeIsATypeMismatch(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, cs := range []struct {
				sql string
				// at is the text at sqlOffset: its first occurrence in the
				// statement.
				at     string
				params []*osmiav1.Value
			}{
				{"SELECT id FROM items WHERE id = '1'", "=", nil},
				{"SELECT 1 + TRUE AS n", "+", nil},
				{"SELECT 'a' - 'b' AS n", "-", nil},
				{"SELECT NOT 1 AS n", "NOT", nil},
				{"SELECT id FROM items WHERE name", "name", nil},
				{"SELECT id FROM items WHERE TRUE AND qty", "qty", nil},
				{"SELECT id FROM items WHERE name < $p1", "$p1", []*osmiav1.Value{int64Value(1)}},
				{"SELECT id FROM items LIMIT 'a'", "'a'", nil},
				{"INSERT INTO items (id, name, qty) VALUES ('1', 'a', NULL)", "'1'", nil},
				{"INSERT INTO items (id, name, qty) VALUES ($p1, 'a', NULL)", "$p1", []*osmiav1.Value{stringValue(markerParameter)}},
				{"UPDATE items SET name = 1", "1", nil},
				{"DELETE FROM items WHERE qty = TRUE", "=", nil},
			} {
				want := failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(cs.sql, cs.at))}}
				cl.fails(t, want, sqlStep(cs.sql, cs.params...))
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createItems))
	})
}

// A statement that writes NULL to a column that does not allow NULL fails
// with NOT_NULL_VIOLATION, with the table and the column. A statement that
// gives a row the primary key of another row fails with UNIQUE_VIOLATION,
// with the table and the name of the primary key. The failed batch writes
// nothing.
func TestConstraintsRefuseTheirViolations(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			notNull := failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.items", "column": "name"}}
			for _, step := range []*osmiav1.SqlStep{
				sqlStep("INSERT INTO items (id) VALUES (3)"),
				sqlStep("INSERT INTO items (id, name, qty) VALUES (3, NULL, NULL)"),
				sqlStep("INSERT INTO items (id, name, qty) VALUES (3, $p1, NULL)", nullValue()),
				sqlStep("UPDATE items SET name = NULL WHERE id = 2"),
			} {
				cl.fails(t, notNull, sqlStep("INSERT INTO items (id, name, qty) VALUES (9, 'z', NULL)"), step)
			}
			unique := failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.items", "constraint": "_pkey"}}
			cl.fails(t, unique, sqlStep("INSERT INTO items (id, name, qty) VALUES (9, 'z', NULL)"), sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'c', NULL)"))
			cl.fails(t, atRow(unique, 1), sqlStep("INSERT INTO items (id, name, qty) VALUES (9, 'z', NULL)"), sqlStep("INSERT INTO items (id, name, qty) VALUES (3, 'c', NULL), (3, 'd', NULL)"))
			cl.fails(t, failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.named", "constraint": "named_key"}},
				sqlStep("INSERT INTO named (k) VALUES ('x')"))
			cl.checkBoth(t, "SELECT * FROM items", nil, itemsColumns, []*osmiav1.Row{item(1, "a", nil), item(2, "b", ptr(1))}, false)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createItems), sqlStep("CREATE TABLE named (k STRING, CONSTRAINT named_key PRIMARY KEY (k))"))
		admin.batch(t, sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'a', NULL), (2, 'b', 1)"), sqlStep("INSERT INTO named (k) VALUES ('x')"))
	})
}

// A form of a statement or an expression that the server does not build
// fails with UNIMPLEMENTED.
func TestAnUnbuiltFormOfAStatementIsUnimplemented(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			want := failure{code: connect.CodeUnimplemented}
			cl.fails(t, want, sqlStep("SELECT id FROM items ORDER BY 1"))
			cl.startJobFails(t, want, "START JOB ALTER TABLE items ADD ON DELETE EMIT INTO unbuilt_q (id) VALUES (id)")
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createItems), sqlStep("CREATE QUEUE unbuilt_q (id INT64)"))
	})
}

// A name in double quotes after AS keeps its uppercase letters in the
// column of the result, of a SELECT and of RETURNING. ORDER BY, GROUP BY,
// and a query that reads a query of WITH name the column in quotes, in its
// case. A name without quotes that has an uppercase letter, a name of more
// than 63 bytes, and a name in quotes that becomes the name of a field of a
// Struct with an uppercase letter fail with INVALID_VALUE. A name in another
// case, or the same name without quotes, names no column.
func TestAnOutputNameInQuotesKeepsItsCase(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createItems))
			cl.batch(t, sqlStep("INSERT INTO items (id, name, qty) VALUES (1, 'a', NULL), (2, 'b', 1)"))
			userID := []*osmiav1.Column{{Name: "userId", Type: "INT64"}}
			cl.checkBoth(t, `SELECT id AS "userId" FROM items ORDER BY "userId" DESC`, nil, userID, int64Rows(2, 1), true)
			cl.checkBoth(t, `WITH w AS (SELECT id AS "userId" FROM items) SELECT "userId" FROM w ORDER BY "userId"`, nil, userID, int64Rows(1, 2), true)
			long := strings.Repeat("N", 63)
			cl.checkBoth(t, `SELECT name AS "`+long+`", count(*) AS "N" FROM items GROUP BY "`+long+`" ORDER BY "`+long+`"`, nil,
				[]*osmiav1.Column{{Name: long, Type: "STRING"}, {Name: "N", Type: "INT64"}},
				[]*osmiav1.Row{values(stringValue("a"), int64Value(1)), values(stringValue("b"), int64Value(1))}, true)
			res := cl.batch(t, sqlStep(`INSERT INTO items (id, name) VALUES (3, 'c') RETURNING id AS "newId", name`))
			checkResult(t, "INSERT with RETURNING", res[0], []*osmiav1.Column{{Name: "newId", Type: "INT64"}, {Name: "name", Type: "STRING"}},
				[]*osmiav1.Row{values(int64Value(3), stringValue("c"))}, true)

			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			for _, sql := range []string{
				"SELECT id AS userId FROM items",
				`SELECT id AS "` + long + `N" FROM items`,
				`SELECT (SELECT id AS "userId", name FROM items WHERE id = 1) AS s`,
				`DELETE FROM items WHERE id = 3 RETURNING id AS newId`,
			} {
				cl.fails(t, invalidValue, sqlStep(sql))
			}
			cl.checkBoth(t, `SELECT DISTINCT id AS "userId" FROM items ORDER BY "userId"`, nil, userID, int64Rows(1, 2, 3), true)
			cl.checkBoth(t, `WITH w AS (SELECT id AS "userId" FROM items) SELECT w."userId" FROM w ORDER BY w."userId"`, nil, userID, int64Rows(1, 2, 3), true)
			cl.checkBoth(t, `SELECT id AS n FROM items ORDER BY "n"`, nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}}, int64Rows(1, 2, 3), true)
			// An expression of GROUP BY names the column in quotes, in its
			// case, and the same expression elsewhere reads the key.
			k := []*osmiav1.Column{{Name: "k", Type: "INT64"}}
			cl.checkBoth(t, `WITH w AS (SELECT id AS "userId" FROM items) SELECT "userId" + 1 AS k, count(*) AS n FROM w GROUP BY "userId" + 1 HAVING "userId" + 1 > 2 ORDER BY "userId" + 1`, nil,
				[]*osmiav1.Column{{Name: "k", Type: "INT64"}, {Name: "n", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(3), int64Value(1)), values(int64Value(4), int64Value(1))}, true)
			cl.checkBoth(t, `WITH w AS (SELECT id AS "userId" FROM items) SELECT w."userId" + 1 AS k FROM w GROUP BY w."userId" + 1 ORDER BY w."userId" + 1`, nil, k, int64Rows(2, 3, 4), true)
			cl.checkBoth(t, `SELECT id + 1 AS k FROM items GROUP BY "id" + 1 HAVING id + 1 > 0 ORDER BY id + 1`, nil, k, int64Rows(2, 3, 4), true)

			// A name without quotes keeps its case, and names no column whose
			// name in quotes has uppercase letters.
			column := func(name string) map[string]string {
				return map[string]string{"objectType": "COLUMN", "objectName": name}
			}
			at := func(offset string) map[string]string {
				return map[string]string{"objectType": "COLUMN", "sqlOffset": offset}
			}
			for _, q := range []struct {
				sql      string
				metadata map[string]string
			}{
				{`SELECT id AS "userId" FROM items ORDER BY userid`, column("public.items.userid")},
				{`SELECT id AS "userId" FROM items ORDER BY userId`, column("public.items.userId")},
				{`SELECT name AS "Name", count(*) AS "N" FROM items GROUP BY Name`, column("public.items.Name")},
				{`WITH w AS (SELECT id AS "userId" FROM items) SELECT userId FROM w ORDER BY userId`, at("52")},
				{`WITH w AS (SELECT id AS "userId" FROM items) SELECT "userId" FROM w ORDER BY userId`, at("77")},
				{`WITH w AS (SELECT id AS "userId" FROM items) SELECT w.userId FROM w`, at("54")},
				{`SELECT DISTINCT id AS "userId" FROM items ORDER BY userId`, at("51")},
				{`WITH w AS (SELECT id AS "userId" FROM items) SELECT userId + 1, count(*) FROM w GROUP BY "userId" + 1`, at("52")},
				{`WITH w AS (SELECT id AS "userId" FROM items) SELECT count(*) FROM w GROUP BY "userId" + 1 HAVING userId + 1 > 0`, at("97")},
				{`WITH w AS (SELECT id AS "userId" FROM items) SELECT count(*) FROM w GROUP BY "userId" + 1 ORDER BY userId + 1`, at("99")},
				{`WITH w AS (SELECT id AS "userId" FROM items) SELECT w.userId + 1 FROM w GROUP BY w."userId" + 1`, at("54")},
			} {
				cl.fails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: q.metadata}, sqlStep(q.sql))
			}
		},
	})
}
