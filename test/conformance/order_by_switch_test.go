package conformance

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
)

// The table of the tests of ORDER BY SWITCH, with an index on score, and its
// rows.
const (
	createRanked = "CREATE TABLE ranked (id INT64, score Nullable(INT64), name STRING, PRIMARY KEY (id), INDEX (score))"
	insertRanked = "INSERT INTO ranked (id, score, name) VALUES (1, 5, 'p'), (2, NULL, 'q'), (3, 5, 'r'), (4, 1, 'p'), (5, NULL, 's'), (6, 9, 'q')"
	// switchRanked has a branch that reads in the order of the primary key,
	// one that reads in the order of the index on score, and one that sorts.
	switchRanked = "SELECT id FROM ranked ORDER BY SWITCH $sort DEFAULT 'newest' WHEN 'newest' THEN id DESC WHEN 'oldest' THEN id ASC WHEN 'score' THEN score ASC NULLS LAST WHEN 'name' THEN name DESC END"
)

// rankedOrder holds the rows of ranked in the order of each branch of
// switchRanked, with the primary key after the order of the branch, in the
// direction of its last item.
var rankedOrder = map[string][]int64{
	"newest": {6, 5, 4, 3, 2, 1},
	"oldest": {1, 2, 3, 4, 5, 6},
	"score":  {4, 1, 3, 6, 2, 5},
	"name":   {5, 3, 6, 2, 4, 1},
}

// sortParams returns the parameters of switchRanked that send label, or
// that omit $sort when label is empty.
func sortParams(label string) map[string]*osmiav1.Value {
	if label == "" {
		return nil
	}
	return map[string]*osmiav1.Value{"sort": stringValue(label)}
}

// ORDER BY SWITCH sorts the rows by the branch whose label the parameter
// holds, and by the DEFAULT branch when the request omits the parameter. A
// NULL parameter and a value that is no label fail with INVALID_VALUE, and a
// switch without DEFAULT requires its parameter. An item of the query can be
// the parameter, and a branch can sort by that item.
func TestOrderBySwitchSortsByTheBranchThatTheParameterNames(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it compares Query with a batch, and both read committed rows"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createRanked))
			cl.batch(t, sqlStep(insertRanked))
			for _, label := range []string{"newest", "oldest", ""} {
				want := rankedOrder[label]
				if label == "" {
					want = rankedOrder["newest"]
				}
				if got := cl.queryIDs(t, switchRanked, sortParams(label)); !slices.Equal(got, want) {
					t.Errorf("%s with $sort %q = %v, want %v", switchRanked, label, got, want)
				}
			}
			const union = "SELECT id FROM ranked WHERE id < 3 UNION ALL SELECT id FROM ranked WHERE id > 4 ORDER BY SWITCH $dir WHEN 'up' THEN id WHEN 'down' THEN id DESC END"
			if got := cl.queryIDs(t, union, map[string]*osmiav1.Value{"dir": stringValue("down")}); !slices.Equal(got, []int64{6, 5, 2, 1}) {
				t.Errorf("%s with $dir 'down' = %v, want [6 5 2 1]", union, got)
			}
			const echo = "SELECT id, $sort AS s FROM ranked ORDER BY SWITCH $sort WHEN 'oldest' THEN id WHEN 'newest' THEN s, id DESC END"
			for _, label := range []string{"oldest", "newest"} {
				if got := cl.queryIDs(t, echo, sortParams(label)); !slices.Equal(got, rankedOrder[label]) {
					t.Errorf("%s with $sort %q = %v, want %v", echo, label, got, rankedOrder[label])
				}
			}
			fail := func(what, sql string, p map[string]*osmiav1.Value, reason string) {
				t.Helper()
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Params: p})
				if got.code != connect.CodeInvalidArgument || got.reason != reason {
					t.Errorf("Query with %s = %v, want %s", what, got, reason)
				}
				wantStepError(t, "ExecuteTx with "+what, cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{named(sql, p)}}), connect.CodeInvalidArgument, reason, "0")
			}
			fail("a NULL label", switchRanked, map[string]*osmiav1.Value{"sort": nullValue()}, "INVALID_VALUE")
			fail("an unknown label", switchRanked, sortParams("highest"), "INVALID_VALUE")
			fail("a label in another case", switchRanked, sortParams("Newest"), "INVALID_VALUE")
			fail("the parameter of a switch without DEFAULT left out", union, nil, "INVALID_REQUEST")
		},
	})
}

// manyBranches returns a SELECT of ranked with ORDER BY SWITCH of n branches.
func manyBranches(n int) string {
	var b strings.Builder
	b.WriteString("SELECT id FROM ranked ORDER BY SWITCH $s")
	for i := range n {
		fmt.Fprintf(&b, " WHEN 'b%d' THEN id", i)
	}
	b.WriteString(" END")
	return b.String()
}

// ORDER BY SWITCH has 1 to 64 branches with distinct labels that follow the
// rule of the names of objects, or fails with INVALID_VALUE. A DEFAULT that
// names no branch, and a switch outside the top-level query of a SELECT, as
// in EMIT ... FROM, fail with INVALID_REQUEST.
func TestOrderBySwitchChecksItsBranches(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the statements fail when they bind, before any transaction reads"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createRanked), sqlStep("CREATE STREAM ranked_events (type Nullable(STRING), payload Nullable(BYTES))"))
			if got := cl.queryIDs(t, manyBranches(64), map[string]*osmiav1.Value{"s": stringValue("b63")}); len(got) != 0 {
				t.Errorf("a switch of 64 branches on an empty table = %v, want no row", got)
			}
			for _, tc := range []struct {
				what, sql, reason string
			}{
				{"65 branches", manyBranches(65), "INVALID_VALUE"},
				{"an uppercase label", "SELECT id FROM ranked ORDER BY SWITCH $s WHEN 'Up' THEN id END", "INVALID_VALUE"},
				{"an empty label", "SELECT id FROM ranked ORDER BY SWITCH $s WHEN '' THEN id END", "INVALID_VALUE"},
				{"a label of 64 bytes", "SELECT id FROM ranked ORDER BY SWITCH $s WHEN '" + strings.Repeat("x", 64) + "' THEN id END", "INVALID_VALUE"},
				{"a label of two branches", "SELECT id FROM ranked ORDER BY SWITCH $s WHEN 'a' THEN id WHEN 'a' THEN name END", "INVALID_VALUE"},
				{"a DEFAULT of no branch", "SELECT id FROM ranked ORDER BY SWITCH $s DEFAULT 'b' WHEN 'a' THEN id END", "INVALID_REQUEST"},
				{"a switch in a subquery", "SELECT id FROM ranked WHERE id IN (SELECT r.id FROM ranked AS r ORDER BY SWITCH $s WHEN 'a' THEN r.id END)", "INVALID_REQUEST"},
				{"a switch in WITH", "WITH w AS (SELECT id FROM ranked ORDER BY SWITCH $s WHEN 'a' THEN id END) SELECT id FROM w", "INVALID_REQUEST"},
				{"a switch in INSERT ... SELECT", "INSERT INTO ranked (id, score, name) SELECT id + 10, score, name FROM ranked ORDER BY SWITCH $s WHEN 'a' THEN id END", "INVALID_REQUEST"},
				{"a switch in EMIT ... FROM", "EMIT INTO ranked_events (type, payload) VALUES (name, X'') FROM ranked ORDER BY SWITCH $s WHEN 'a' THEN id END", "INVALID_REQUEST"},
			} {
				p := map[string]*osmiav1.Value{"s": stringValue("a")}
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: tc.sql, Params: p})
				if got.code != connect.CodeInvalidArgument || got.reason != tc.reason {
					t.Errorf("Query with %s = %v, want %s", tc.what, got, tc.reason)
				}
				wantStepError(t, "ExecuteTx with "+tc.what, cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{named(tc.sql, p)}}), connect.CodeInvalidArgument, tc.reason, "0")
			}
		},
	})
}

// switchLabelSecret is a label of ORDER BY SWITCH that follows the rule of
// the names of objects. The marker values of the output check have
// uppercase letters, so a label of two branches cannot be one of them.
const switchLabelSecret = "mk_switch_label_h7q2"

// queryErrorText sends the Query sql with params and returns the message and
// the metadata of its error, or fails the test when the Query does not fail.
func queryErrorText(t *testing.T, cl *client, sql string, params map[string]*osmiav1.Value) string {
	t.Helper()
	stream, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: sql, Params: params})
	if err == nil {
		for err == nil {
			_, err = stream.Receive()
		}
		if errors.Is(err, io.EOF) {
			err = nil
		}
		err = errors.Join(err, stream.Close())
	}
	if err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("Query of %s succeeded, want an error", sql)
	}
	record(t, "Query", nil, err)
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("Query of %s failed outside the RPC protocol: %v", sql, err)
	}
	text := ce.Message()
	for _, d := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(d)
		if derr != nil {
			t.Fatalf("decode a detail of the error of Query: %v", derr)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			for k, v := range info.GetMetadata() {
				text += " " + k + "=" + v
			}
		}
	}
	return text
}

// The errors of ORDER BY SWITCH never hold a label of the statement or the
// value of its parameter: a label is a literal of the statement, and the
// value is data of the request. This holds for a label that breaks the rule
// of the names of objects, a label of two branches, a DEFAULT that names no
// branch, and a value of the parameter that names no branch.
func TestOrderBySwitchErrorsHoldNoLabelAndNoValue(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the test reads the errors of Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createRanked))
			label := map[string]*osmiav1.Value{"s": stringValue("a")}
			for _, tc := range []struct {
				what, sql, secret string
				params            map[string]*osmiav1.Value
			}{
				{"a label that breaks the rule", "SELECT id FROM ranked ORDER BY SWITCH $s WHEN '" + markerSQLLiteral + "' THEN id END", markerSQLLiteral, label},
				{"a label of two branches", "SELECT id FROM ranked ORDER BY SWITCH $s WHEN '" + switchLabelSecret + "' THEN id WHEN '" + switchLabelSecret + "' THEN name END", switchLabelSecret, label},
				{"a DEFAULT of no branch", "SELECT id FROM ranked ORDER BY SWITCH $s DEFAULT '" + switchLabelSecret + "' WHEN 'a' THEN id END", switchLabelSecret, label},
				{"a DEFAULT of no branch that breaks the rule", "SELECT id FROM ranked ORDER BY SWITCH $s DEFAULT '" + markerSQLLiteral + "' WHEN 'a' THEN id END", markerSQLLiteral, label},
				{"a value of no branch", "SELECT id FROM ranked ORDER BY SWITCH $sort WHEN 'a' THEN id END", markerParameter, map[string]*osmiav1.Value{"sort": stringValue(markerParameter)}},
				{"a value of no branch that follows the rule", "SELECT id FROM ranked ORDER BY SWITCH $sort WHEN 'a' THEN id END", switchLabelSecret, map[string]*osmiav1.Value{"sort": stringValue(switchLabelSecret)}},
			} {
				if text := queryErrorText(t, cl, tc.sql, tc.params); strings.Contains(text, tc.secret) {
					t.Errorf("the error of Query with %s holds the label or the value: %q", tc.what, text)
				}
			}
		},
	})
}
