package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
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
// switch without DEFAULT requires its parameter.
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
// names no branch, and a switch outside the top-level query of a SELECT,
// fail with INVALID_REQUEST.
func TestOrderBySwitchChecksItsBranches(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the statements fail when they bind, before any transaction reads"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createRanked))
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
