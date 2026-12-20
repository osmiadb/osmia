package conformance

import (
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check the errors in the SQL text of a statement,
// and the limits on the size and the nesting of a statement.

// statementMaxBytes is the limit of the size of a statement, in bytes.
const statementMaxBytes = 1 << 20

// statementMaxDepth is the limit of the nesting of a statement, in levels.
const statementMaxDepth = 1000

// syntaxError is a statement with an error in its SQL text, and the byte
// offset of the error in the statement.
type syntaxError struct {
	what string
	sql  string
	at   int
}

// syntaxErrors returns the statements of the syntax tests. Each statement
// can go to ExecuteTx and to Query.
func syntaxErrors() []syntaxError {
	// The multibyte letters before the error make the offset in bytes
	// differ from the offset in letters. The literal after them holds the
	// marker of a data value, so the output check finds the literal if an
	// error repeats the text of the token at the offset.
	const head = "SELECT * FROM accounts WHERE owner = 'äöü'"
	return []syntaxError{
		{what: "a statement that ends after WHERE", sql: "SELECT * FROM accounts WHERE", at: len("SELECT * FROM accounts WHERE")},
		{what: "a token after the end of the statement", sql: head + " '" + markerSQLLiteral + "'", at: len(head) + 1},
		{what: "a lock of the rows", sql: "SELECT * FROM accounts FOR UPDATE", at: len("SELECT * FROM accounts ")},
		{what: "a choice of an isolation level", sql: "SET TRANSACTION ISOLATION LEVEL READ COMMITTED", at: len("SET ")},
		{what: "a word that is not a statement", sql: "SELEC * FROM accounts", at: 0},
		{what: "two comparisons without parentheses", sql: "SELECT * FROM accounts WHERE id < 1 < 2", at: len("SELECT * FROM accounts WHERE id < 1 ")},
	}
}

// isSyntaxError reports whether got is the error SQL_SYNTAX with the field
// sqlOffset at the byte offset at.
func isSyntaxError(got outcome, at int) bool {
	return got.code == connect.CodeInvalidArgument && got.reason == "SQL_SYNTAX" && got.metadata["sqlOffset"] == strconv.Itoa(at)
}

// A statement with an error in its SQL text fails with SQL_SYNTAX. The field
// sqlOffset of the metadata is the byte offset of the error in the UTF-8
// text of the statement, counted from 0. A batch with such a statement
// commits none of its statements. A type that the specification does not
// have, a lock of rows, a choice of an isolation level, and a comparison
// after a comparison without parentheses are errors in the SQL text, as the
// grammar has none of them. The message names the kind of the token at the
// offset, and not its text: the output check finds no marker in the errors.
func TestASyntaxErrorHasTheOffsetInTheStatement(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, e := range syntaxErrors() {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
					{Sql: "INSERT INTO accounts (id, owner, active) VALUES (1, 'a', NULL)"},
					{Sql: e.sql},
				}})
				if !isSyntaxError(got, e.at) {
					t.Errorf("ExecuteTx of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", e.what, got, e.at)
				}
				got, _ = cl.query(t, &osmiav1.QueryRequest{Sql: e.sql})
				if !isSyntaxError(got, e.at) {
					t.Errorf("Query of %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", e.what, got, e.at)
				}
			}
			const unknownType = "CREATE TABLE prices (id INT64, price VARCHAR(255), PRIMARY KEY (id))"
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: unknownType}}}); !isSyntaxError(got, strings.Index(unknownType, "VARCHAR")) {
				t.Errorf("ExecuteTx of a type that the specification does not have = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", got, strings.Index(unknownType, "VARCHAR"))
			}
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(res.GetRows()) != 0 {
				t.Errorf("Query after the batches with a syntax error = %v, want no row", got)
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createAccounts))
	})
}

// A Nullable type that holds a Nullable type, an Array type that holds a
// Nullable, an Array, or a JSON type, and a Map type whose
// keys are Nullable or of a type without an order, or whose values are
// Nullable, fail with SQL_SYNTAX. The DB has no such type. sqlOffset is the
// offset of the type inside that breaks the rule. A column of CREATE TABLE and the type of a CAST fail in
// the same way, and a batch with such a statement commits none of its
// statements.
func TestANestedTypeThatTheDBDoesNotHaveIsASyntaxError(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("CREATE TABLE DDL statements run in ExecuteTx batches"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, nt := range []struct{ typ, at string }{
				{"Nullable(Nullable(INT64))", "Nullable(INT64)"},
				{"Nullable(Nullable(Array(INT64)))", "Nullable(Array"},
				{"Array(Nullable(INT64))", "Nullable"},
				{"Nullable(Map(STRING, Nullable(INT64)))", "Nullable(INT64)"},
				{"Array(Array(INT64))", "Array(INT64)"},
				{"Array(JSON)", "JSON"},
				{"Map(JSON, INT64)", "JSON"},
				{"Map(Array(INT64), INT64)", "Array"},
				{"Map(STRING, Nullable(INT64))", "Nullable"},
				{"Struct(a Map(Nullable(DATE), INT64))", "Nullable"},
			} {
				typ := nt.typ
				// inner is the offset of the type inside, in typ.
				inner := strings.Index(typ, nt.at)
				create := "CREATE TABLE prices (id INT64, price " + typ + ", PRIMARY KEY (id))"
				cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(create, typ) + inner)}},
					sqlStep("CREATE TABLE others (id INT64, PRIMARY KEY (id))"),
					sqlStep(create))
				cast := "SELECT CAST(NULL AS " + typ + ")"
				if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: cast}); !isSyntaxError(got, strings.Index(cast, typ)+inner) {
					t.Errorf("Query of a CAST to %s = %v, want INVALID_ARGUMENT with SQL_SYNTAX and sqlOffset=%d", typ, got, strings.Index(cast, typ)+inner)
				}
			}
			for _, table := range []string{"prices", "others"} {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM " + table})
				checkFailure(t, "Query of "+table+" after the batches with a nested type", got, missingTable(table))
			}
		},
	}, nil)
}

// paddedSelect returns a statement of n bytes that reads the table accounts:
// the SQL, and spaces after it.
func paddedSelect(n int) string {
	const sql = "SELECT * FROM accounts"
	return sql + strings.Repeat(" ", n-len(sql))
}

// A statement of exactly 1 MiB runs. A statement of one byte more fails with
// INVALID_VALUE, in a batch and in a Query. The server then serves the next
// request.
func TestAStatementOverTheSizeLimitFails(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			at, over := paddedSelect(statementMaxBytes), paddedSelect(statementMaxBytes+1)
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: at}}})
			if got.code != 0 || len(res.GetResults()) != 1 {
				t.Errorf("ExecuteTx of a statement of %d bytes = %v, want one result", statementMaxBytes, got)
			}
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: at}); got.code != 0 {
				t.Errorf("Query of a statement of %d bytes = %v, want the rows", statementMaxBytes, got)
			}
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: over}}})
			if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" {
				t.Errorf("ExecuteTx of a statement of %d bytes = %v, want INVALID_ARGUMENT with INVALID_VALUE", statementMaxBytes+1, got)
			}
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: over}); got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" {
				t.Errorf("Query of a statement of %d bytes = %v, want INVALID_ARGUMENT with INVALID_VALUE", statementMaxBytes+1, got)
			}
			if got := cl.getServerInfo(t); got.code != 0 {
				t.Errorf("GetServerInfo after the large statements = %v, want a response", got)
			}
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, sqlStep(createAccounts))
	})
}

// nestedInsert returns an INSERT of one row into the table accounts whose
// statement nests n levels: the parentheses of the row of VALUES, and n-1
// pairs of parentheses around the value of id.
func nestedInsert(id, n int) string {
	return "INSERT INTO accounts (id, owner, active) VALUES (" + strings.Repeat("(", n-1) + strconv.Itoa(id) + strings.Repeat(")", n-1) + ", 'a', NULL)"
}

// mixedWhere returns a Query of the table accounts that nests n levels: the
// item of its FROM, and n-1 levels of its condition, of each kind in turn:
// parentheses, a unary minus, the arguments of a function, and a subquery.
func mixedWhere(n int) string {
	var open, close strings.Builder
	for i := range n - 1 {
		switch i % 4 {
		case 0:
			open.WriteString("(")
		case 1:
			open.WriteString("- ")
		case 2:
			open.WriteString("abs(")
		case 3:
			open.WriteString("(SELECT ")
		}
	}
	for i := n - 2; i >= 0; i-- {
		if i%4 != 1 {
			close.WriteString(")")
		}
	}
	return "SELECT * FROM accounts WHERE id = " + open.String() + "1" + close.String()
}

// A statement that nests exactly 1000 levels runs. A statement that nests
// one level more fails with INVALID_VALUE, in a batch and in a Query. One
// number counts the levels of every kind: parentheses, unary operators, the
// arguments of functions, subqueries, and the items of FROM. A chain of AND
// or OR adds no level. The server then serves the next request.
func TestAStatementOverTheNestingLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createAccounts))
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: nestedInsert(1, statementMaxDepth)}}})
			if got.code != 0 || len(res.GetResults()) != 1 || res.GetResults()[0].GetChangedCount() != 1 {
				t.Errorf("ExecuteTx of an INSERT that nests %d levels = %v, want the count 1", statementMaxDepth, got)
			}

			// The parser counts the levels before the server runs the
			// statement, so a statement at the limit gets no INVALID_VALUE,
			// whether or not the server runs the rest of it.
			for _, sql := range []string{
				mixedWhere(statementMaxDepth),
				"SELECT * FROM accounts WHERE " + strings.Repeat("(", statementMaxDepth-1) + strings.Repeat("id = 1 OR ", statementMaxDepth) + "id = 2 AND " + strings.Repeat("id = 3 AND ", statementMaxDepth) + "TRUE" + strings.Repeat(")", statementMaxDepth-1),
			} {
				if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql}); got.reason == "INVALID_VALUE" {
					t.Errorf("Query that nests %d levels = %v, want no INVALID_VALUE", statementMaxDepth, got)
				}
			}

			over := []string{nestedInsert(2, statementMaxDepth+1), mixedWhere(statementMaxDepth + 1)}
			for _, sql := range over {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: sql}}})
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" {
					t.Errorf("ExecuteTx of a statement that nests %d levels = %v, want INVALID_ARGUMENT with INVALID_VALUE", statementMaxDepth+1, got)
				}
			}
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: over[1]}); got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" {
				t.Errorf("Query that nests %d levels = %v, want INVALID_ARGUMENT with INVALID_VALUE", statementMaxDepth+1, got)
			}
			got, qres := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(qres.GetRows()) != 1 {
				t.Errorf("Query after the nested statements = %v, want the one row that the INSERT at the limit wrote", got)
			}
		},
	})
}
