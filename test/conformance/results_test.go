package conformance

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/proto"
)

// The tests in this file check the results of the statements of a batch:
// the count and the rows of each statement, in the order sent, and the error
// alone when the batch fails.

// sqlSteps returns a step for each statement, with no parameter.
func sqlSteps(sqls ...string) []*osmiav1.SqlStep {
	out := make([]*osmiav1.SqlStep, len(sqls))
	for i, s := range sqls {
		out[i] = &osmiav1.SqlStep{Sql: s}
	}
	return out
}

// wantError fails the test when got is not the error with the code, the
// reason, and the metadata want.
func wantError(t *testing.T, what string, got outcome, code connect.Code, reason string, want map[string]string) {
	t.Helper()
	if got.code != code || got.reason != reason || !maps.Equal(got.metadata, want) {
		t.Errorf("%s = %v, want %s with %s and the metadata %v", what, got, code, reason, want)
	}
}

// wantStepError fails the test when got is not the error with the code and
// the reason, and the stepIndex step. It does not look at the other fields
// of the metadata.
func wantStepError(t *testing.T, what string, got outcome, code connect.Code, reason, step string) {
	t.Helper()
	if got.code != code || got.reason != reason || got.metadata["stepIndex"] != step {
		t.Errorf("%s = %v, want %s with %s and stepIndex=%s", what, got, code, reason, step)
	}
}

// The third row of the table accounts that the tests of results insert.
var thirdAccount = &osmiav1.Row{Values: []*osmiav1.Value{int64Value(3), stringValue(markerSQLLiteral), boolValue(false)}}

// Each statement of a batch returns its count, and a SELECT also returns its
// rows with the names and the types of the columns. The results come in the
// order of the statements. A SELECT reads the writes of the earlier
// statements of the batch, and not those of the later ones. DDL returns the
// count 0 and no rows, and INSERT returns no rows.
func TestEachStatementOfABatchReturnsItsCountAndRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createAccounts))
			steps := sqlSteps(
				"SELECT * FROM accounts",
				"INSERT INTO accounts (id, owner, active) VALUES ($p1, $p2, $p3), (1, '"+markerSQLLiteral+"', $p4)",
				"SELECT * FROM accounts",
				"INSERT INTO accounts (id, owner, active) VALUES (3, '"+markerSQLLiteral+"', FALSE)",
				"SELECT * FROM accounts",
			)
			steps[1].Params = paramsOf(int64Value(2), stringValue(markerParameter), boolValue(true), nullValue())
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: steps})
			if got.code != 0 || len(res.GetResults()) != len(steps) {
				t.Fatalf("ExecuteTx = %v, want %d results", got, len(steps))
			}
			r := res.GetResults()
			for i, want := range map[int]uint64{1: 2, 3: 1} {
				if !proto.Equal(r[i], &osmiav1.StepResult{ChangedCount: want}) {
					t.Errorf("the result of the INSERT at %d is %v, want changed_count %d and no rows", i, r[i], want)
				}
			}
			for i, want := range map[int][]*osmiav1.Row{0: nil, 2: accountsRows, 4: append(accountsRows[:2:2], thirdAccount)} {
				if r[i].GetMatchedCount() != uint64(len(want)) {
					t.Errorf("the result of the SELECT at %d has matched_count %d, want %d", i, r[i].GetMatchedCount(), len(want))
				}
				checkRows(t, fmt.Sprintf("the SELECT at %d", i), r[i].GetRows().GetColumns(), r[i].GetRows().GetRows(), want)
			}
		},
	})
}

// UPDATE counts each row that its WHERE matched, also a row whose values do
// not change, and DELETE counts each row that it deleted. Neither returns
// rows. A count of 0 is a count, so assert can check it.
func TestUpdateAndDeleteCountTheirRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createAccounts))
			steps := sqlSteps(
				"INSERT INTO accounts (id, owner, active) VALUES (1, '"+markerSQLLiteral+"', NULL), (2, '"+markerSQLLiteral+"', TRUE), (3, '"+markerSQLLiteral+"', FALSE)",
				// The row 2 already has TRUE, and is counted.
				"UPDATE accounts SET active = TRUE WHERE id >= 2",
				"UPDATE accounts SET active = TRUE WHERE id = 2",
				"UPDATE accounts SET active = FALSE WHERE id = 9",
				"DELETE FROM accounts WHERE id = 1",
				"DELETE FROM accounts WHERE id = 1",
				"SELECT * FROM accounts",
				"DELETE FROM accounts",
			)
			steps[3].Assert = matchedEq(0)
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: steps})
			if got.code != 0 || len(res.GetResults()) != len(steps) {
				t.Fatalf("ExecuteTx = %v, want %d results", got, len(steps))
			}
			for i, want := range map[int]*osmiav1.StepResult{
				1: {MatchedCount: 2, ChangedCount: 1},
				2: {MatchedCount: 1, ChangedCount: 0},
				3: {MatchedCount: 0, ChangedCount: 0},
				4: {MatchedCount: 1, ChangedCount: 1},
				5: {MatchedCount: 0, ChangedCount: 0},
				7: {MatchedCount: 2, ChangedCount: 2},
			} {
				if r := res.GetResults()[i]; !proto.Equal(r, want) {
					t.Errorf("the result of %q is %v, want %v", steps[i].GetSql(), r, want)
				}
			}
			after := []*osmiav1.Row{
				{Values: []*osmiav1.Value{int64Value(2), stringValue(markerSQLLiteral), boolValue(true)}},
				{Values: []*osmiav1.Value{int64Value(3), stringValue(markerSQLLiteral), boolValue(true)}},
			}
			r := res.GetResults()[6]
			checkRows(t, "the SELECT after UPDATE and DELETE", r.GetRows().GetColumns(), r.GetRows().GetRows(), after)
			got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM accounts"})
			if got.code != 0 || len(rows.GetRows()) != 0 {
				t.Errorf("Query after the batch = %v with %d rows, want no row", got, len(rows.GetRows()))
			}
		},
	})
}

// manyStatements is the number of the statements of the batch that shows
// that a batch has no limit on the number of its statements. It is far more
// than a batch of an application has.
const manyStatements = 10000

// A batch has no limit on the number of its statements: a batch of many
// statements returns a result for each one, in the order sent.
func TestABatchOfManyStatementsReturnsEachResult(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it checks the number of the statements of one ExecuteTx request"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createAccounts))
			var steps []*osmiav1.SqlStep
			for i := range manyStatements {
				steps = append(steps, &osmiav1.SqlStep{
					Sql:    "INSERT INTO accounts (id, owner, active) VALUES ($p1, '" + markerSQLLiteral + "', NULL)",
					Params: paramsOf(int64Value(int64(i))),
				})
			}
			steps = append(steps, &osmiav1.SqlStep{Sql: "SELECT * FROM accounts", Assert: matchedEq(manyStatements)})
			got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: steps})
			if got.code != 0 || len(res.GetResults()) != len(steps) {
				t.Fatalf("ExecuteTx of %d statements = %d results, %v, want %d results", len(steps), len(res.GetResults()), got.code, len(steps))
			}
			for i, r := range res.GetResults()[:len(steps)-1] {
				if !proto.Equal(r, &osmiav1.StepResult{ChangedCount: 1}) {
					t.Fatalf("the result of the INSERT at %d is %v, want changed_count 1 and no rows", i, r)
				}
			}
			if n := res.GetResults()[len(steps)-1].GetMatchedCount(); n != manyStatements {
				t.Errorf("the SELECT after the INSERTs counts %d rows, want %d", n, manyStatements)
			}
		},
	})
}

// A batch that fails returns the error alone, with the number of the
// statement that failed in stepIndex. It applies nothing: not the DDL, and
// not the rows that its statements before the failure wrote.
func TestAFailedBatchReturnsTheErrorAloneAndAppliesNothing(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createAccounts))
			setup := sqlSteps("INSERT INTO accounts (id, owner, active) VALUES ($p1, $p2, $p3), (1, '" + markerSQLLiteral + "', $p4)")
			setup[0].Params = paramsOf(int64Value(2), stringValue(markerParameter), boolValue(true), nullValue())
			cl.batch(t, setup...)
			badValue := sqlSteps("SELECT * FROM accounts", "SELECT * FROM accounts", "INSERT INTO accounts (id, owner, active) VALUES ($p1, $p2, $p3)")
			badValue[2].Params = paramsOf(int64Value(4), &osmiav1.Value{}, nullValue())
			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.accounts"}},
				sqlStep("CREATE TABLE others (id INT64, PRIMARY KEY (id))"), sqlStep(createAccounts))
			for _, c := range []struct {
				name   string
				steps  []*osmiav1.SqlStep
				code   connect.Code
				reason string
				step   string
			}{
				{
					"a primary key that exists",
					sqlSteps(
						"INSERT INTO accounts (id, owner, active) VALUES (3, '"+markerSQLLiteral+"', FALSE)",
						"SELECT * FROM accounts",
						"INSERT INTO accounts (id, owner, active) VALUES (1, '"+markerSQLLiteral+"', NULL)",
						"SELECT * FROM accounts",
					),
					connect.CodeAlreadyExists, "UNIQUE_VIOLATION", "2",
				},
				{"a syntax error", sqlSteps("INSERT INTO accounts (id, owner, active) VALUES (3, '"+markerSQLLiteral+"', FALSE)", "SELEC * FROM accounts"), connect.CodeInvalidArgument, "SQL_SYNTAX", "1"},
				{"a missing table", sqlSteps("INSERT INTO accounts (id, owner, active) VALUES (3, '"+markerSQLLiteral+"', FALSE)", "SELECT * FROM missing"), connect.CodeNotFound, "OBJECT_NOT_FOUND", "1"},
				{"a parameter with no value", badValue, connect.CodeInvalidArgument, "INVALID_REQUEST", "2"},
			} {
				got, res := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: c.steps})
				wantStepError(t, "ExecuteTx with "+c.name, got, c.code, c.reason, c.step)
				if res != nil {
					t.Errorf("ExecuteTx with %s returned the response %v, want the error alone", c.name, res)
				}
			}
			checkQuery(t, "Query after the failed batches", cl)
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM others"})
			wantError(t, "Query of the table that a failed batch created", got, connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "TABLE", "objectName": "public.others"})
		},
	})
}

// responseMaxBytes is the limit of the size of the response of ExecuteTx,
// counted in the bytes of its Protobuf encoding.
const responseMaxBytes = 64 << 20

// The tables of the test of the response size: big has one row with a long
// value, and small gets one row whose value makes the size of the response
// exact.
const (
	createBig      = "CREATE TABLE big (id INT64, v STRING, PRIMARY KEY (id))"
	createSmall    = "CREATE TABLE small (id INT64, v STRING, PRIMARY KEY (id))"
	bigCopies      = 4
	bigValueBytes  = responseMaxBytes/bigCopies - 1<<10
	sizedPadLength = 1 << 9
)

// sizedResponse returns the request and its response, whose Protobuf
// encoding (including watermark sampleWM and stamp sampleStamp) has n bytes:
// the batch inserts a row into small, reads the row of big bigCopies times,
// and reads small. big holds the row (1, big).
func sizedResponse(t *testing.T, big string, n int, sampleWM, sampleStamp string) (*osmiav1.ExecuteTxRequest, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "v", Type: "STRING"}}
	result := func(v string) *osmiav1.StepResult {
		return &osmiav1.StepResult{MatchedCount: 1, Rows: &osmiav1.ResultSet{
			Columns: columns,
			Rows:    []*osmiav1.Row{{Values: []*osmiav1.Value{int64Value(1), stringValue(v)}}},
		}}
	}
	res := &osmiav1.ExecuteTxResponse{
		Results:   []*osmiav1.StepResult{{ChangedCount: 1}},
		Watermark: sampleWM,
		Stamp:     sampleStamp,
	}
	for range bigCopies {
		res.Results = append(res.Results, result(big))
	}
	small := result("")
	res.Results = append(res.Results, small)
	pad := sizedPadLength
	for size := 0; size != n; size = proto.Size(res) {
		if size != 0 {
			pad -= size - n
		}
		if pad < 0 {
			t.Fatalf("no response of %d bytes: the row of small cannot lose %d bytes", n, size-n)
		}
		small.Rows.Rows[0].Values[1] = stringValue(strings.Repeat("s", pad))
	}
	steps := []*osmiav1.SqlStep{{Sql: "INSERT INTO small (id, v) VALUES (1, $p1)", Params: paramsOf(small.Rows.Rows[0].Values[1])}}
	for range bigCopies {
		steps = append(steps, &osmiav1.SqlStep{Sql: "SELECT * FROM big"})
	}
	steps = append(steps, &osmiav1.SqlStep{Sql: "SELECT * FROM small"})
	return &osmiav1.ExecuteTxRequest{Steps: steps}, res
}

// A response of ExecuteTx whose Protobuf encoding has exactly 64 MiB comes
// back. A batch whose response would have a byte more fails with
// SIZE_LIMIT_EXCEEDED and limit=response, and applies nothing, on both entry
// points, as both count the Protobuf encoding.
func TestAResponseOverTheSizeLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it checks the limit of the size of the response of ExecuteTx, which holds the results of every statement"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			big := strings.Repeat("b", bigValueBytes)
			cl.execDDL(t, sqlStep(createBig), sqlStep(createSmall))
			cl.batch(t, &osmiav1.SqlStep{Sql: "INSERT INTO big (id, v) VALUES (1, $p1)", Params: paramsOf(stringValue(big))})
			_, sample := cl.executeTxResponse(t, sqlBatch("SELECT 1"))
			sampleWM := sample.GetWatermark()
			checkOpaqueWatermark(t, "ExecuteTx", sampleWM)
			sampleStamp := sample.GetStamp()
			checkOpaqueStamp(t, "ExecuteTx", sampleStamp)

			over, _ := sizedResponse(t, big, responseMaxBytes+1, sampleWM, sampleStamp)
			got := cl.executeTx(t, over)
			wantError(t, "ExecuteTx with a response of a byte over the limit", got, connect.CodeResourceExhausted, "SIZE_LIMIT_EXCEEDED", map[string]string{"limit": "response"})
			got, rows := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM small"})
			if got.code != 0 || len(rows.GetRows()) != 0 {
				t.Errorf("Query of small after the refused batch = %v with %d rows, want no row", got, len(rows.GetRows()))
			}

			// The response of 64 MiB is not recorded: the comparison of the
			// entry points would hold its JSON for each combination.
			at, want := sizedResponse(t, big, responseMaxBytes, sampleWM, sampleStamp)
			res, err := cl.rawTx(t.Context(), at)
			if err != nil {
				t.Fatalf("ExecuteTx with a response of %d bytes = %v, want the response", responseMaxBytes, err)
			}
			checkOpaqueWatermark(t, "ExecuteTx", res.GetWatermark())
			checkOpaqueStamp(t, "ExecuteTx", res.GetStamp())
			gotClone := proto.CloneOf(res)
			gotClone.Watermark = want.GetWatermark()
			gotClone.Stamp = want.GetStamp()
			if n := proto.Size(res); n != responseMaxBytes || !proto.Equal(gotClone, want) {
				t.Errorf("ExecuteTx with a response of %d bytes returned a response of %d bytes that differs from the one wanted: %t", responseMaxBytes, n, !proto.Equal(gotClone, want))
			}
		},
	})
}
