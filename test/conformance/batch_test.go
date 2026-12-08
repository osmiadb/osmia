package conformance

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// The tests in this file check the path of a batch transaction from the
// request to the commit, and the path of a Query.

// Values of osmia.v1, for the requests and the responses of the tests.
func int64Value(v int64) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: v}}
}

func stringValue(v string) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: v}}
}

func boolValue(v bool) *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: v}}
}

func nullValue() *osmiav1.Value {
	return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
}

// The table of the batch tests, and the rows that the tests insert.
const createAccounts = "CREATE TABLE accounts (id INT64, owner STRING, active Nullable(BOOL), PRIMARY KEY (id))"

var (
	accountsColumns = []*osmiav1.Column{
		{Name: "id", Type: "INT64"},
		{Name: "owner", Type: "STRING"},
		{Name: "active", Type: "Nullable(BOOL)"},
	}
	accountsRows = []*osmiav1.Row{
		{Values: []*osmiav1.Value{int64Value(1), stringValue(markerSQLLiteral), nullValue()}},
		{Values: []*osmiav1.Value{int64Value(2), stringValue(markerParameter), boolValue(true)}},
	}
)

// checkRows fails the test when columns are not the columns of the table
// accounts, or rows are not the rows want. The rows can come in any order.
func checkRows(t *testing.T, what string, columns []*osmiav1.Column, rows, want []*osmiav1.Row) {
	t.Helper()
	if !slices.EqualFunc(columns, accountsColumns, func(a, b *osmiav1.Column) bool { return proto.Equal(a, b) }) {
		t.Errorf("%s has the columns %v, want %v", what, columns, accountsColumns)
	}
	if got, want := rowSet(t, rows), rowSet(t, want); !slices.Equal(got, want) {
		t.Errorf("%s has the rows %q, want %q in any order", what, got, want)
	}
}

// rowSet returns each row in the form of Protobuf JSON, in sorted order.
func rowSet(t *testing.T, rows []*osmiav1.Row) []string {
	t.Helper()
	out := make([]string, len(rows))
	for i, r := range rows {
		b, err := protojson.Marshal(r)
		if err != nil {
			t.Fatalf("encode a row: %v", err)
		}
		out[i] = string(b)
	}
	slices.Sort(out)
	return out
}

// checkSelect fails the test when the outcome of a batch of one SELECT of
// the table accounts did not return its rows.
func checkSelect(t *testing.T, what string, got outcome, res *osmiav1.ExecuteTxResponse) {
	t.Helper()
	if got.code != 0 || len(res.GetResults()) != 1 {
		t.Fatalf("%s = %v, want one result", what, got)
	}
	r := res.GetResults()[0]
	if r.GetCount() != uint64(len(accountsRows)) {
		t.Errorf("%s has the count %d, want %d", what, r.GetCount(), len(accountsRows))
	}
	checkRows(t, what, r.GetRows().GetColumns(), r.GetRows().GetRows(), accountsRows)
}

// checkQuery fails the test when a Query of the table accounts did not
// return its rows.
func checkQuery(t *testing.T, what string, cl *client) {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
	if got.code != 0 {
		t.Fatalf("%s = %v, want the rows", what, got)
	}
	checkRows(t, what, res.GetColumns(), res.GetRows(), accountsRows)
}

// A batch creates a table, inserts rows, and reads them, also the rows that
// it inserted. A later batch and a Query read the committed rows. A server
// that keeps its data on the disk reads them again after it starts again.
func TestBatchesAndQueriesReadTheCommittedRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			resDDL := cl.execDDL(t, sqlStep(createAccounts))
			if r := resDDL[0]; !proto.Equal(r, &osmiav1.StepResult{}) {
				t.Errorf("the result of CREATE TABLE is %v, want the count 0 and no rows", r)
			}
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{
				{
					Sql:    "INSERT INTO accounts (id, owner, active) VALUES (?, ?, ?), (1, '" + markerSQLLiteral + "', ?)",
					Params: []*osmiav1.Value{int64Value(2), stringValue(markerParameter), boolValue(true), nullValue()},
				},
				{Sql: "SELECT * FROM accounts"},
			}})
			if got.code != 0 || len(res.GetResults()) != 2 {
				t.Fatalf("ExecuteTx = %v, want two results", got)
			}
			if r := res.GetResults()[0]; !proto.Equal(r, &osmiav1.StepResult{Count: 2}) {
				t.Errorf("the result of INSERT is %v, want the count 2 and no rows", r)
			}
			r := res.GetResults()[1]
			if r.GetCount() != 2 {
				t.Errorf("the result of SELECT has the count %d, want 2", r.GetCount())
			}
			checkRows(t, "the SELECT after the INSERT in the batch", r.GetRows().GetColumns(), r.GetRows().GetRows(), accountsRows)

			got, res = cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{Sql: "SELECT * FROM accounts"}}})
			checkSelect(t, "a later batch", got, res)
			checkQuery(t, "a later Query", cl)

			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				got, res = cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{Sql: "SELECT * FROM accounts"}}})
				checkSelect(t, "a batch after the restart", got, res)
				checkQuery(t, "a Query after the restart", cl)
			}
		},
	})
}

// A Query of a table with no row returns the columns and no row.
func TestAQueryOfAnEmptyTableReturnsTheColumns(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it checks Query, and its transactions only write the rows that the Query reads"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{Sql: createAccounts}}}); got.code != 0 {
				t.Fatalf("ExecuteTx of CREATE TABLE = %v, want a response", got)
			}
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 {
				t.Fatalf("Query of an empty table = %v, want a response", got)
			}
			checkRows(t, "Query of an empty table", res.GetColumns(), res.GetRows(), nil)
		},
	})
}

// A batch with no statement, no emit, and no settlement fails with
// INVALID_REQUEST. So does a statement whose request sends more or fewer
// values than the statement has parameters, in a batch and in a Query.
func TestAnEmptyBatchAndAWrongNumberOfValuesAreInvalidRequests(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a batch with no statement is invalid, and an interactive transaction with no statement commits"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{Sql: createAccounts}}}); got.code != 0 {
				t.Fatalf("ExecuteTx of CREATE TABLE = %v, want a response", got)
			}
			query, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts", Params: []*osmiav1.Value{int64Value(1)}})
			for _, got := range []outcome{
				cl.executeTx(t, &osmiav1.ExecuteTxRequest{}),
				cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{
					Sql:    "INSERT INTO accounts (id, owner, active) VALUES (?, ?, ?)",
					Params: []*osmiav1.Value{int64Value(1), stringValue(markerParameter)},
				}}}),
				cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{{
					Sql:    "SELECT * FROM accounts",
					Params: []*osmiav1.Value{int64Value(1)},
				}}}),
				query,
			} {
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("%v, want INVALID_ARGUMENT with INVALID_REQUEST", got)
				}
			}
			got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(res.GetRows()) != 0 {
				t.Errorf("Query after the refused batches = %v, want no row", got)
			}
		},
	})
}
