package conformance

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file give the SQL statements marker values in their
// literals, their parameters, and the rows that they write and read. Each
// statement fails, and the output check looks for the markers in each error
// and in each log line.

// createMarked creates the table that holds the marker values. Its primary
// key is a STRING, so that a duplicate key is a marker value.
const createMarked = "CREATE TABLE marked (k STRING, n INT64, note Nullable(STRING), PRIMARY KEY (k))"

// markerIntegerSQL is markerInteger as an integer literal of SQL.
var markerIntegerSQL = strconv.FormatInt(markerInteger, 10)

// callError sends the statement step through method, ExecuteTx or Query, and
// returns the error that the client got. It records the outcome, so that the
// output check checks the error. It fails the test when the call does not
// fail.
func callError(t *testing.T, cl *client, method string, step *osmiav1.SqlStep) wireError {
	t.Helper()
	var err error
	switch method {
	case "ExecuteDDL":
		var res *osmiav1.ExecuteTxResponse
		res, err = cl.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{step}})
		record(t, "ExecuteTx", res, err)
	case "ExecuteTx":
		var res *osmiav1.ExecuteTxResponse
		res, err = cl.send(t.Context(), &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{step}})
		record(t, method, res, err)
	case "Query":
		err = queryError(t, cl, &osmiav1.QueryRequest{
			Sql:       step.GetSql(),
			Params:    step.GetParams(),
			PageSize:  step.GetPageSize(),
			PageToken: step.GetPageToken(),
		})
		record(t, method, nil, err)
	default:
		t.Fatalf("callError has no method %q", method)
	}
	if err == nil {
		t.Fatalf("%s of %q succeeded, want an error", method, step.GetSql())
	}
	return decodeError(t, err)
}

// queryError sends req through Query and reads the parts of the result. It
// returns the error of the call, or nil when every part arrived.
func queryError(t *testing.T, cl *client, req *osmiav1.QueryRequest) error {
	t.Helper()
	stream, err := cl.db.Query(t.Context(), req)
	if err != nil {
		return err
	}
	for {
		_, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if cerr := stream.Close(); cerr != nil {
				t.Fatalf("close the stream of Query: %v", cerr)
			}
			return err
		}
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close the stream of Query: %v", err)
	}
	return nil
}

// reasonOf returns the reason of the ErrorInfo of w, or "" when w has none.
func reasonOf(w wireError) string {
	if len(w.infos) == 0 {
		return ""
	}
	return w.infos[0].GetReason()
}

// Each SQL statement below fails, and has marker values in its literals, in
// its parameters, or in the rows that it reads. The output check finds none
// of them in the errors that the client gets, and in the log lines at the
// level debug. A TYPE_MISMATCH names the types, which the rule allows.
func TestMarkedDataValuesStayOutOfSQLErrorsAndLogs(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			// At the level debug, the server writes a line for each request.
			// The rule covers every level.
			s := startIn(t, c.configuration, "--log-level", "debug")
			cl := newClient(t, s, c.entryPoint)
			lit := "'" + markerSQLLiteral + "'"
			str := stringValue(markerParameter)
			num := int64Value(markerInteger)
			cl.execDDL(t,
				sqlStep(createMarked),
				sqlStep("CREATE TABLE marked_idx (k STRING, n INT64, note Nullable(STRING), tags Array(STRING), PRIMARY KEY (k), INDEX (n), INDEX (note), INDEX (tags))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO marked (k, n, note) VALUES ("+lit+", "+markerIntegerSQL+", "+lit+"), (?, ?, ?)", str, num, str),
				sqlStep("INSERT INTO marked_idx (k, n, note, tags) VALUES ("+lit+", "+markerIntegerSQL+", "+lit+", ARRAY["+lit+"]), (?, ?, ?, ARRAY[?])", str, num, str, str),
			)

			both := []string{"ExecuteTx", "Query"}
			execOnly := []string{"ExecuteTx"}
			ddlOnly := []string{"ExecuteDDL"}
			overKeyLit := markerSQLLiteral + strings.Repeat("k", keyMaxBytes)
			overKeyParam := markerParameter + strings.Repeat("p", keyMaxBytes)
			var over64 strings.Builder
			over64.WriteString("CREATE TABLE too_many_idx (id INT64, d STRING DEFAULT " + lit)
			for i := range 65 {
				fmt.Fprintf(&over64, ", c%d INT64", i)
			}
			over64.WriteString(", PRIMARY KEY (id)")
			for i := range 65 {
				fmt.Fprintf(&over64, ", INDEX (c%d)", i)
			}
			over64.WriteString(")")

			for _, cs := range []struct {
				what    string
				step    *osmiav1.SqlStep
				reason  string
				methods []string
			}{
				{"a key of a literal that a row has", sqlStep("INSERT INTO marked (k, n, note) VALUES (" + lit + ", 1, NULL)"), "UNIQUE_VIOLATION", execOnly},
				{"a key of a parameter that a row has", sqlStep("INSERT INTO marked (k, n, note) VALUES (?, ?, NULL)", str, num), "UNIQUE_VIOLATION", execOnly},
				{"a key that an update gives two rows", sqlStep("UPDATE marked SET k = " + lit), "UNIQUE_VIOLATION", execOnly},
				{"NULL in a column that does not allow NULL", sqlStep("INSERT INTO marked (k, note) VALUES (?, "+lit+")", stringValue(markerParameter+"x")), "NOT_NULL_VIOLATION", execOnly},
				{"a parameter of another type", sqlStep("INSERT INTO marked (k, n, note) VALUES (?, 1, NULL)", num), "TYPE_MISMATCH", execOnly},
				{"a literal of another type", sqlStep("SELECT k FROM marked WHERE n = " + lit), "TYPE_MISMATCH", both},
				{"a parameter of another type in WHERE", sqlStep("SELECT k FROM marked WHERE k = ?", num), "TYPE_MISMATCH", both},
				{"an integer literal out of range", sqlStep("SELECT " + markerIntegerSQL + "000000000 AS n"), "VALUE_OUT_OF_RANGE", both},
				{"a parameter that leaves the range", sqlStep("SELECT ? + 9223372036854775807 AS n", num), "VALUE_OUT_OF_RANGE", both},
				{"a value of a row that leaves the range", sqlStep("SELECT n + 9223372036854775807 AS s FROM marked"), "VALUE_OUT_OF_RANGE", both},
				{"a negative LIMIT", sqlStep("SELECT k FROM marked ORDER BY k LIMIT ?", int64Value(-markerInteger)), "INVALID_VALUE", both},
				{"two literals in a row", sqlStep("SELECT " + lit + " " + lit + " AS v"), "SQL_SYNTAX", both},
				{"a literal that does not end", sqlStep("SELECT k FROM marked WHERE k = " + lit[:len(lit)-1]), "SQL_SYNTAX", both},
				{"two integers in a row", sqlStep("SELECT " + markerIntegerSQL + " " + markerIntegerSQL + " AS v"), "SQL_SYNTAX", both},
				{"more values than parameters", sqlStep("SELECT k FROM marked WHERE k = ?", str, num), "INVALID_REQUEST", both},
				{"a missing column", sqlStep("SELECT k FROM marked WHERE nope = " + lit), "OBJECT_NOT_FOUND", both},
				{"a subquery of one value with two rows", sqlStep("SELECT k FROM marked WHERE n = (SELECT n FROM marked WHERE k = "+lit+" OR k = ?)", str), "VALUE_OUT_OF_RANGE", both},
				{"a malformed page_token", &osmiav1.SqlStep{Sql: "SELECT k FROM marked ORDER BY k", PageSize: 1, PageToken: markerPageToken}, "INVALID_VALUE", both},
				{"a page_token without page_size", &osmiav1.SqlStep{Sql: "SELECT k FROM marked ORDER BY k", PageToken: markerPageToken}, "INVALID_REQUEST", both},
				// Inline INDEX (<column>) validation failure paths with marker literals/defaults.
				{"duplicate inline INDEX", sqlStep("CREATE TABLE bad_dup (id INT64, s STRING DEFAULT " + lit + ", PRIMARY KEY (id), INDEX (s), INDEX (s))"), "INVALID_REQUEST", ddlOnly},
				{"inline INDEX on single-column PK", sqlStep("CREATE TABLE bad_pk (id INT64 DEFAULT " + markerIntegerSQL + ", PRIMARY KEY (id), INDEX (id))"), "INVALID_REQUEST", ddlOnly},
				{"inline INDEX on non-indexable type", sqlStep("CREATE TABLE bad_type (id INT64, j JSON, s STRING DEFAULT " + lit + ", PRIMARY KEY (id), INDEX (j))"), "INVALID_REQUEST", ddlOnly},
				{"inline INDEX on missing column", sqlStep("CREATE TABLE bad_miss (id INT64, s STRING DEFAULT " + lit + ", PRIMARY KEY (id), INDEX (nope))"), "OBJECT_NOT_FOUND", ddlOnly},
				{"over 64 inline INDEX limit", sqlStep(over64.String()), "INVALID_VALUE", ddlOnly},
				{"retired CREATE INDEX statement", sqlStep("CREATE INDEX bad_i ON marked_idx (n) -- " + markerSQLLiteral), "SQL_SYNTAX", ddlOnly},
				// Bitmap index entry key size limit (4 KiB) with marker values in scalar and Array(STRING) columns.
				{"scalar bitmap index key over 4 KiB literal", sqlStep("INSERT INTO marked_idx (k, n, note, tags) VALUES ('over1', 1, '" + overKeyLit + "', ARRAY[])"), "INVALID_VALUE", execOnly},
				{"scalar bitmap index key over 4 KiB parameter", sqlStep("INSERT INTO marked_idx (k, n, note, tags) VALUES ('over2', 1, ?, ARRAY[])", stringValue(overKeyParam)), "INVALID_VALUE", execOnly},
				{"array bitmap index key over 4 KiB parameter", sqlStep("INSERT INTO marked_idx (k, n, note, tags) VALUES ('over3', 1, NULL, ARRAY[?])", stringValue(overKeyParam)), "INVALID_VALUE", execOnly},
				// Multi-index bitmap query failure paths with marker values.
				{"bitmap WHERE type mismatch", sqlStep("SELECT k FROM marked_idx WHERE n = " + lit + " AND note = ?", str), "TYPE_MISMATCH", both},
				{"bitmap Array has type mismatch", sqlStep("SELECT k FROM marked_idx WHERE has(tags, ?) AND note = "+lit, num), "TYPE_MISMATCH", both},
				{"bitmap scan value overflow", sqlStep("SELECT n + 9223372036854775807 AS s FROM marked_idx WHERE note = ? AND has(tags, ?)", str, str), "VALUE_OUT_OF_RANGE", both},
			} {
				for _, method := range cs.methods {
					w := callError(t, cl, method, cs.step)
					reason := reasonOf(w)
					if reason != cs.reason {
						t.Errorf("%s of %s = %v %q %q, want the reason %s", method, cs.what, w.code, reason, w.message, cs.reason)
					}
					if cs.reason == "TYPE_MISMATCH" && !strings.Contains(w.message, "INT64") {
						t.Errorf("%s of %s has the message %q, want the type INT64", method, cs.what, w.message)
					}
				}
			}

			// Paginate over rows containing marker values (so next_page_token encodes
			// a marker boundary value) and verify both succeeding continuation and
			// mismatched-query rejection leak neither the token nor the boundary value.
			page1Res := cl.batch(t, &osmiav1.SqlStep{Sql: "SELECT k, n FROM marked ORDER BY k", PageSize: 1})
			if len(page1Res) != 1 || page1Res[0].GetNextPageToken() == "" {
				t.Fatalf("paginated marked query returned %+v, want non-empty next_page_token", page1Res)
			}
			validTok := page1Res[0].GetNextPageToken()
			_ = cl.batch(t, &osmiav1.SqlStep{Sql: "SELECT k, n FROM marked ORDER BY k", PageSize: 1, PageToken: validTok})
			mismatchStep := &osmiav1.SqlStep{Sql: "SELECT k, n FROM marked ORDER BY k DESC", PageSize: 1, PageToken: validTok}
			for _, method := range both {
				w := callError(t, cl, method, mismatchStep)
				if r := reasonOf(w); r != "INVALID_VALUE" {
					t.Errorf("%s of mismatched page_token = %v %q %q, want INVALID_VALUE", method, w.code, r, w.message)
				}
				if strings.Contains(w.message, validTok) {
					t.Errorf("%s of mismatched page_token leaked token in message: %q", method, w.message)
				}
			}

			// The rows still hold the marker values: the server read them for
			// the statements above.
			cl.checkBoth(t, "SELECT k, n FROM marked ORDER BY k", nil,
				[]*osmiav1.Column{{Name: "k", Type: "STRING"}, {Name: "n", Type: "INT64"}},
				[]*osmiav1.Row{values(str, num), values(stringValue(markerSQLLiteral), num)}, true)

			if code := s.stop(t); code != 0 {
				t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
			}
			debug := 0
			for _, l := range s.p.logLines() {
				if l.fields["level"] == "debug" {
					debug++
				}
			}
			if debug == 0 {
				t.Errorf("osmia wrote no debug line at the level debug: %q", s.p.logLines())
			}
			secretsCheckLines(t, s.p)
		},
	})
}

// longName is a name of 3,000 bytes, longer than the limit of one error.
// Each block of ten letters has its number, so that a start of the name
// differs from a later part of it.
var longName = func() string {
	var b strings.Builder
	b.WriteString("long")
	for i := 0; b.Len() < 3000; i++ {
		b.WriteString("_" + strconv.Itoa(i) + "abcdefgh")
	}
	return b.String()
}()

// nameMaxBytes is the limit on the bytes of the name of an object.
const nameMaxBytes = 63

// A CREATE TABLE that gives a new table, column, or constraint a name
// longer than the limit of one error fails with INVALID_VALUE. The error has
// at most that limit, and names the object by the start of its name, cut to
// the limit of a name: the whole name is not in it.
func TestALongNameIsCutInTheError(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, sql := range []string{
				"CREATE TABLE " + longName + " (k STRING, PRIMARY KEY (k))",
				"CREATE TABLE long_column (" + longName + " STRING, PRIMARY KEY (" + longName + "))",
				"CREATE TABLE long_constraint (k STRING, CONSTRAINT " + longName + " PRIMARY KEY (k))",
				"CREATE TABLE long_index (k STRING, " + longName + " STRING, PRIMARY KEY (k), INDEX (" + longName + "))",
			} {
				what := "ExecuteTx of " + sql[:min(len(sql), 40)] + "..."
				w := callError(t, cl, "ExecuteDDL", sqlStep(sql))
				if r := reasonOf(w); r != "INVALID_VALUE" {
					t.Errorf("%s = %v %q %q, want INVALID_VALUE", what, w.code, r, w.message[:min(len(w.message), 200)])
				}
				if size := errorSize(w); size > errorSizeLimit {
					t.Errorf("%s has %d bytes of message and metadata, want at most %d", what, size, errorSizeLimit)
				}
				texts := []string{w.message}
				for _, info := range w.infos {
					for _, v := range info.GetMetadata() {
						texts = append(texts, v)
					}
				}
				for _, text := range texts {
					if strings.Contains(text, longName[:nameMaxBytes+1]) {
						t.Errorf("%s holds more than %d bytes of the name: %q", what, nameMaxBytes, text[:min(len(text), 200)])
					}
				}
				if !strings.Contains(w.message, longName[:nameMaxBytes]) {
					t.Errorf("%s has the message %q, want the first %d bytes of the name", what, w.message[:min(len(w.message), 200)], nameMaxBytes)
				}
			}
		},
	})
}
