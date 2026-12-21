package check

import (
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func stepResultRules(s syntax.Statement, params []history.Value, got history.StepResult) string {
	return probecheck.StepResultRules(s, params, got)
}

// stepResultRules finds each result that breaks a rule of the results of
// a statement whose input rows have positions, and none in a result that
// keeps them.
func TestStepResultRulesFindTheResultsThatBreakTheirRules(t *testing.T) {
	parse := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	skip := parse("INSERT INTO t (id) VALUES ($p1), ($p2), ($p3) ON ROW ERROR SKIP RETURNING id")
	params := []history.Value{history.Int64Value(1), history.Int64Value(2), history.Int64Value(3)}
	unique := history.RowError{RowIndex: 1, Reason: "UNIQUE_VIOLATION", Message: "m", Metadata: map[string]string{"constraint": "pk"}}
	good := history.StepResult{ChangedCount: 2, Rows: [][]history.Value{{history.Int64Value(1)}, {history.Int64Value(3)}}, RowErrors: []history.RowError{unique}, ReturnedRowIndices: []uint32{0, 2}}
	if why := stepResultRules(skip, params, good); why != "" {
		t.Fatalf("stepResultRules(%+v) = %q, want none", good, why)
	}
	for _, limit := range []string{"computed_value", "row", "event"} {
		r := good
		r.RowErrors = []history.RowError{{RowIndex: 1, Reason: "SIZE_LIMIT_EXCEEDED", Message: "m", Metadata: map[string]string{"limit": limit}}}
		if why := stepResultRules(skip, params, r); why != "" {
			t.Errorf("stepResultRules(%+v) = %q, want none", r, why)
		}
	}
	with := func(edit func(*history.StepResult)) history.StepResult {
		r := good
		r.RowErrors = []history.RowError{unique}
		edit(&r)
		return r
	}
	for _, tc := range []struct {
		s    syntax.Statement
		got  history.StepResult
		want string
	}{
		{skip, with(func(r *history.StepResult) {
			r.RowErrors[0].Metadata = map[string]string{"constraint": "pk", "stepIndex": "0"}
		}), "whose metadata has stepIndex"},
		{skip, with(func(r *history.StepResult) {
			r.RowErrors[0].Metadata = map[string]string{"constraint": "pk", "rowIndex": "1"}
		}), "whose metadata has rowIndex"},
		{skip, with(func(r *history.StepResult) {
			r.RowErrors[0].Metadata = map[string]string{"constraint": "pk", "link": "l"}
		}), "which is no field of UNIQUE_VIOLATION"},
		{skip, with(func(r *history.StepResult) { r.RowErrors[0].Metadata = nil }), "which names no constraint"},
		{skip, with(func(r *history.StepResult) { r.RowErrors[0].Message = strings.Repeat("m", 2040) }), "more than 2048"},
		{skip, with(func(r *history.StepResult) { r.RowErrors[0].Reason = "TX_CONFLICT" }), "which ON ROW ERROR SKIP does not catch"},
		{skip, with(func(r *history.StepResult) {
			r.RowErrors[0] = history.RowError{RowIndex: 1, Reason: "SIZE_LIMIT_EXCEEDED", Message: "m", Metadata: map[string]string{"limit": "statement_memory"}}
		}), `whose limit "statement_memory" is no limit of the values of one input row`},
		{skip, with(func(r *history.StepResult) { r.RowErrors[0].Message = "m\xff" }), "whose message is not valid UTF-8"},
		{skip, with(func(r *history.StepResult) { r.RowErrors[0].Metadata = map[string]string{"constraint": "pk\xff"} }), "which are not valid UTF-8"},
		{skip, with(func(r *history.StepResult) {
			r.RowErrors[0].Metadata = map[string]string{"constraint": "pk", "\xff": "v"}
		}), "which are not valid UTF-8"},
		{skip, with(func(r *history.StepResult) { r.RowErrors = append(r.RowErrors, unique) }), "after the input row 1"},
		{skip, with(func(r *history.StepResult) { r.RowErrors[0].RowIndex = 3 }), "the statement has 3 input rows"},
		{skip, with(func(r *history.StepResult) { r.ReturnedRowIndices = []uint32{0} }), "gives 1 returned_row_indices for 2 rows"},
		{skip, with(func(r *history.StepResult) { r.ReturnedRowIndices = []uint32{2, 0} }), "after a row of the input row 2"},
		{skip, with(func(r *history.StepResult) { r.ReturnedRowIndices = []uint32{0, 1} }), "which it skips"},
		{skip, with(func(r *history.StepResult) { r.ChangedCount = 1 }), "each of which it writes or skips"},
		{parse("INSERT INTO t (id) VALUES ($p1), ($p2), ($p3) RETURNING id"), with(func(*history.StepResult) {}), "the statement has no ON ROW ERROR SKIP"},
		{parse("INSERT INTO t (id) SELECT id FROM s RETURNING id"), history.StepResult{ChangedCount: 1, Rows: [][]history.Value{{history.Int64Value(1)}}, ReturnedRowIndices: []uint32{0}}, "have no positions, or it has no RETURNING"},
	} {
		if why := stepResultRules(tc.s, params, tc.got); !strings.Contains(why, tc.want) {
			t.Errorf("stepResultRules(%+v) = %q, want %q", tc.got, why, tc.want)
		}
	}
}

func TestStepResultRulesUnconditionalDoUpdate(t *testing.T) {
	parse := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	upsert := parse("INSERT INTO t (id, v) VALUES ($p1, $p2) ON CONFLICT (id) DO UPDATE SET v = excluded.v")
	upsertRet := parse("INSERT INTO t (id, v) VALUES ($p1, $p2) ON CONFLICT (id) DO UPDATE SET v = excluded.v RETURNING id")
	upsertSkip := parse("INSERT INTO t (id, v) VALUES ($p1, $p2), ($p3, $p4) ON CONFLICT (id) DO UPDATE SET v = excluded.v ON ROW ERROR SKIP")
	one := []history.Value{history.Int64Value(1), history.Int64Value(10)}
	two := []history.Value{history.Int64Value(1), history.Int64Value(10), history.Int64Value(2), history.Int64Value(20)}
	unique := history.RowError{RowIndex: 1, Reason: "UNIQUE_VIOLATION", Message: "m", Metadata: map[string]string{"constraint": "pk"}}

	for _, tc := range []struct {
		name   string
		s      syntax.Statement
		params []history.Value
		got    history.StepResult
		want   string
	}{
		{"unchanged accepted", upsert, one, history.StepResult{MatchedCount: 1, ChangedCount: 0}, ""},
		{"changed accepted", upsert, one, history.StepResult{MatchedCount: 1, ChangedCount: 1}, ""},
		{"inserted accepted", upsert, one, history.StepResult{MatchedCount: 0, ChangedCount: 1}, ""},
		{"missing row rejected", upsert, one, history.StepResult{MatchedCount: 0, ChangedCount: 0}, "inserts, updates, matches unchanged, or skips"},
		{"matched exceeds input rejected", upsert, one, history.StepResult{MatchedCount: 2, ChangedCount: 0}, "inserts, updates, matches unchanged, or skips"},
		{"changed exceeds input rejected", upsert, one, history.StepResult{MatchedCount: 0, ChangedCount: 2}, "inserts, updates, matches unchanged, or skips"},
		{"overflow matched rejected", upsert, one, history.StepResult{MatchedCount: math.MaxUint64, ChangedCount: 1}, "inserts, updates, matches unchanged, or skips"},
		{"returning unchanged accepted", upsertRet, one, history.StepResult{MatchedCount: 1, ChangedCount: 0, Rows: [][]history.Value{{history.Int64Value(1)}}, ReturnedRowIndices: []uint32{0}}, ""},
		{"returning missing row rejected", upsertRet, one, history.StepResult{MatchedCount: 1, ChangedCount: 0}, "each of which it returns or skips"},
		{"skip with unchanged accepted", upsertSkip, two, history.StepResult{MatchedCount: 1, ChangedCount: 0, RowErrors: []history.RowError{unique}}, ""},
		{"skip with missing row rejected", upsertSkip, two, history.StepResult{MatchedCount: 0, ChangedCount: 0, RowErrors: []history.RowError{unique}}, "inserts, updates, matches unchanged, or skips"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			why := stepResultRules(tc.s, tc.params, tc.got)
			if tc.want == "" {
				if why != "" {
					t.Errorf("stepResultRules(%+v) = %q, want none", tc.got, why)
				}
				return
			}
			if !strings.Contains(why, tc.want) {
				t.Errorf("stepResultRules(%+v) = %q, want substring %q", tc.got, why, tc.want)
			}
		})
	}
}
