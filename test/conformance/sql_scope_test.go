package conformance

import (
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/defs/reservedwords"
)

// The tests in this file check the syntax that the DB does not have, and the
// lexical rules: the reserved words, the case of the names, and the end of a
// statement.

// The parse of a statement does not depend on the send mode, so the tests of
// this file send their batches in the batch mode only.
const parseOnly = "it checks the parse of statements, which does not depend on the send mode"

// isSQLSyntax reports whether got is the error SQL_SYNTAX, at any offset.
func isSQLSyntax(got outcome) bool {
	return got.code == connect.CodeInvalidArgument && got.reason == "SQL_SYNTAX" && got.metadata["sqlOffset"] != ""
}

// A form of SQL that the DB does not have fails with SQL_SYNTAX at the word
// where the form leaves the grammar, in a batch and with Query. These forms
// are JOIN of each kind, a second item of FROM other than unnest after a
// comma, WITH RECURSIVE, window functions, MERGE, UPDATE
// ... FROM, DELETE ... USING, a lock of rows with SKIP LOCKED, views,
// triggers, stored procedures, user-defined functions, temporary tables,
// sequences, and foreign keys. A batch with such a statement commits none of
// its statements.
func TestSQLScopeSyntaxTheDBDoesNotHaveFails(t *testing.T) {
	parallel(t)
	forms := []struct {
		sql, at string
		query   bool
	}{
		{sql: "SELECT * FROM accounts AS a JOIN accounts AS b ON a.id = b.id", at: "JOIN", query: true},
		{sql: "SELECT * FROM accounts AS a INNER JOIN accounts AS b ON a.id = b.id", at: "INNER", query: true},
		{sql: "SELECT * FROM accounts AS a LEFT JOIN accounts AS b ON a.id = b.id", at: "LEFT", query: true},
		{sql: "SELECT * FROM accounts AS a CROSS JOIN accounts AS b", at: "CROSS", query: true},
		{sql: "SELECT * FROM accounts AS a, accounts AS b", at: ", accounts AS b", query: true},
		{sql: "SELECT * FROM accounts AS a RIGHT JOIN accounts AS b ON a.id = b.id", at: "RIGHT", query: true},
		{sql: "SELECT * FROM accounts AS a RIGHT OUTER JOIN accounts AS b ON a.id = b.id", at: "RIGHT", query: true},
		{sql: "SELECT * FROM accounts AS a FULL JOIN accounts AS b ON a.id = b.id", at: "FULL", query: true},
		{sql: "SELECT * FROM accounts AS a FULL OUTER JOIN accounts AS b ON a.id = b.id", at: "FULL", query: true},
		{sql: "WITH RECURSIVE r AS (SELECT 1 AS n) SELECT n FROM r", at: "r AS", query: true},
		{sql: "SELECT count(*) OVER () FROM accounts", at: "OVER", query: true},
		{sql: "SELECT id, row_number() OVER (PARTITION BY owner ORDER BY id) FROM accounts", at: "OVER", query: true},
		{sql: "MERGE INTO accounts AS a USING accounts AS b ON a.id = b.id WHEN MATCHED THEN DELETE", at: "MERGE"},
		{sql: "UPDATE accounts SET owner = b.owner FROM accounts AS b WHERE accounts.id = b.id", at: "FROM"},
		{sql: "DELETE FROM accounts USING accounts AS b WHERE accounts.id = b.id", at: "USING"},
		{sql: "SELECT * FROM accounts FOR UPDATE SKIP LOCKED", at: "FOR", query: true},
		{sql: "SELECT * FROM accounts SKIP LOCKED", at: "SKIP", query: true},
		{sql: "CREATE VIEW owners AS SELECT owner FROM accounts", at: "VIEW"},
		{sql: "CREATE TRIGGER audit AFTER INSERT ON accounts", at: "TRIGGER"},
		{sql: "CREATE PROCEDURE close_all() AS DELETE FROM accounts", at: "PROCEDURE"},
		{sql: "CREATE FUNCTION one() RETURNS INT64 AS 1", at: "FUNCTION"},
		{sql: "CREATE TEMPORARY TABLE scratch (id INT64, PRIMARY KEY (id))", at: "TEMPORARY"},
		{sql: "CREATE SEQUENCE ids", at: "SEQUENCE"},
		{sql: "CREATE TABLE cards (id INT64, account_id INT64 REFERENCES accounts (id), PRIMARY KEY (id))", at: "REFERENCES"},
		{sql: "CREATE TABLE cards (id INT64, account_id INT64, PRIMARY KEY (id), CONSTRAINT cards_account FOREIGN KEY (account_id) REFERENCES accounts (id))", at: "FOREIGN"},
		// FOREIGN alone is the name of a column, and the type is missing
		// after it.
		{sql: "CREATE TABLE cards (id INT64, account_id INT64, PRIMARY KEY (id), FOREIGN KEY (account_id) REFERENCES accounts (id))", at: "KEY (account_id)"},
	}
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly(parseOnly),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, f := range forms {
				at := strings.Index(f.sql, f.at)
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: sqlSteps("INSERT INTO accounts (id, owner, active) VALUES (1, 'a', NULL)", f.sql)})
				if !isSyntaxError(got, at) {
					t.Errorf("ExecuteTx of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", f.sql, got, at)
				}
				if !f.query {
					continue
				}
				if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: f.sql}); !isSyntaxError(got, at) {
					t.Errorf("Query of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", f.sql, got, at)
				}
			}
			cl.checkBoth(t, "SELECT * FROM accounts", nil, accountsColumns, nil, false)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createAccounts))
	})
}

// Each reserved word, unquoted, fails with SQL_SYNTAX as the name of a
// table, of a column, of a CTE, and as an alias of a column and of a table.
// In quotes, it is a name in each of these places. The test takes the words
// from the list of reserved words.
func TestAReservedWordIsANameOnlyInQuotes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly(parseOnly),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, word := range reservedwords.All() {
				n := strings.ToLower(word)
				// The error is at the word.
				table := "CREATE TABLE " + n + " (a INT64, PRIMARY KEY (a))"
				if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: sqlSteps(table)}); !isSyntaxError(got, len("CREATE TABLE ")) {
					t.Errorf("ExecuteTx of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", table, got, len("CREATE TABLE "))
				}
				// A word that begins a constraint, in the place of a column,
				// is an error later in the definition.
				column := "CREATE TABLE t (" + n + " INT64, PRIMARY KEY (" + n + "))"
				if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: sqlSteps(column)}); !isSQLSyntax(got) {
					t.Errorf("ExecuteTx of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX", column, got)
				}
				for _, sql := range []string{
					"SELECT 1 AS " + n,
					"SELECT a FROM t AS " + n,
					"WITH " + n + " AS (SELECT 1 AS a) SELECT a FROM " + n,
				} {
					got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
					if at := strings.Index(sql+" ", " "+n+" ") + 1; !isSyntaxError(got, at) {
						t.Errorf("Query of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", sql, got, at)
					}
				}

				// A name that is both a table and a column is an error of its
				// own, so the word names a table and a column in different
				// statements.
				q := `"` + n + `"`
				one := []*osmiav1.Row{values(int64Value(1))}
				// The CTE comes before the table of the same name, so that
				// the name in FROM names only the CTE.
				cl.checkBoth(t, "WITH "+q+" AS (SELECT 1 AS a) SELECT a AS "+q+" FROM "+q, nil, cols(n, "INT64"), one, false)
				cl.execDDL(t,
					sqlStep("CREATE TABLE "+q+" (a INT64, PRIMARY KEY (a))"),
					sqlStep("CREATE TABLE c_"+n+" ("+q+" INT64, PRIMARY KEY ("+q+"))"),
				)
				cl.batch(t,
					sqlStep("INSERT INTO "+q+" (a) VALUES (1)"),
					sqlStep("INSERT INTO c_"+n+" ("+q+") VALUES (1)"),
				)
				cl.checkBoth(t, "SELECT "+q+".a FROM "+q+" AS "+q, nil, cols("a", "INT64"), one, false)
				cl.checkBoth(t, "SELECT x."+q+" FROM c_"+n+" AS x WHERE "+q+" = 1", nil, cols(n, "INT64"), one, false)
			}
		},
	})
}

// A keyword that is not reserved is a name without quotes: the keywords of
// the statements of the DB, such as EMIT, STREAM, TYPE, and TENANT, and the
// keywords of standard SQL that are not reserved, such as KEY and VALUES. A
// statement tells the keyword from the name by its place.
func TestAKeywordThatIsNotReservedIsAName(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly(parseOnly),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE emit (type INT64, stream STRING, tenant STRING, key INT64, values INT64, PRIMARY KEY (type))"),
				sqlStep("CREATE TABLE stream (consumer INT64, PRIMARY KEY (consumer))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO emit (type, stream, tenant, key, values) VALUES (1, 's', 't', 2, 3)"),
				sqlStep("INSERT INTO stream (consumer) VALUES (4)"),
			)
			cl.checkBoth(t, "SELECT emit.type, stream, tenant, key, values FROM emit WHERE key = 2", nil,
				cols("type", "INT64", "stream", "STRING", "tenant", "STRING", "key", "INT64", "values", "INT64"),
				[]*osmiav1.Row{values(int64Value(1), stringValue("s"), stringValue("t"), int64Value(2), int64Value(3))}, false)
			cl.checkBoth(t, "WITH type AS (SELECT consumer AS emit FROM stream AS tenant) SELECT emit FROM type", nil,
				cols("emit", "INT64"), []*osmiav1.Row{values(int64Value(4))}, false)
		},
	})
}

// The names of the built-in functions and of the types match in any case,
// as keywords do. The name of an object does not: the test of the rule of
// the names of objects shows that.
func TestFunctionAndTypeNamesMatchInAnyCase(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly(parseOnly),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("create table cased (id int64, tags array(string), price Decimal(10, 2), note nullable(String), primary key (id))"))
			cl.batch(t, sqlStep("insert into cased (id, tags, price, note) values (1, array['a'], 1.50, null)"))
			cl.checkBoth(t, "SELECT * FROM cased", nil,
				cols("id", "INT64", "tags", "Array(STRING)", "price", "DECIMAL(10, 2)", "note", "Nullable(STRING)"),
				[]*osmiav1.Row{values(int64Value(1), arrayValue(stringValue("a")), decimalValue("1.50"), nullValue())}, false)
			str := func(s string) *osmiav1.Value { return stringValue(s) }
			cl.checkExprs(t, []exprCase{
				{expr: "lower('Ab')", typ: "STRING", want: str("ab")},
				{expr: "LOWER('Ab')", typ: "STRING", want: str("ab")},
				{expr: "Lower('Ab')", typ: "STRING", want: str("ab")},
				{expr: "ABS(-2)", typ: "INT64", want: int64Value(2)},
				{expr: "Coalesce(NULL, 'x')", typ: "STRING", want: str("x")},
				{expr: "cast(7 as uint64)", typ: "UINT64", want: uint64Value(7)},
				{expr: "CAST(7 AS Uint64)", typ: "UINT64", want: uint64Value(7)},
				{expr: "CAST(NULL AS nullable(int64))", typ: "Nullable(INT64)", want: nullValue()},
			})
		},
	})
}

// A ';' at the end of a statement may be there or not, with spaces and a
// comment around it. A text with more than one statement fails with
// INVALID_REQUEST: each step holds one statement, and an empty statement
// after a ';' is also a statement.
func TestASemicolonMayEndTheOneStatementOfAStep(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly(parseOnly),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createAccounts+";"))
			cl.batch(t, sqlStep("INSERT INTO accounts (id, owner, active) VALUES (1, 'a', NULL) ; -- the end\n"))
			row := []*osmiav1.Row{values(int64Value(1), stringValue("a"), nullValue())}
			for _, sql := range []string{"SELECT * FROM accounts", "SELECT * FROM accounts;", "SELECT * FROM accounts ;\n", "SELECT * FROM accounts; /* the end */"} {
				cl.checkBoth(t, sql, nil, accountsColumns, row, false)
			}
			for _, sql := range []string{
				"SELECT * FROM accounts; SELECT * FROM accounts",
				"SELECT * FROM accounts;;",
				"INSERT INTO accounts (id, owner, active) VALUES (2, 'b', NULL); DELETE FROM accounts",
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: sqlSteps(sql)})
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("ExecuteTx of %s = %v, want INVALID_ARGUMENT with INVALID_REQUEST", sql, got)
				}
				if strings.HasPrefix(sql, "SELECT") {
					if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql}); got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
						t.Errorf("Query of %s = %v, want INVALID_ARGUMENT with INVALID_REQUEST", sql, got)
					}
				}
			}
			cl.checkBoth(t, "SELECT * FROM accounts", nil, accountsColumns, row, false)
		},
	})
}
