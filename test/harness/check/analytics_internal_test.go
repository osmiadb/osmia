package check

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestAnalyticsCheckReportsTheWrongAnswersOfRefusedAndPairedReads(t *testing.T) {
	refusedOp := func(o history.Outcome, reason string) history.Op {
		return history.Op{ID: 1, Outcome: o, Reason: reason, Request: &history.Request{Body: history.QueryRequest{Step: history.Step{
			SQL:    "SELECT date_trunc('hour', e.at, 'UTC') AS b, count(*) AS c FROM an_g AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC'",
			Params: []history.Value{history.TimestampValue(1.7e9, 0), history.TimestampValue(1.7e9+86400, 0)},
		}}}}
	}
	if vs := CheckAnalytics([]history.Op{refusedOp(history.Fail, "INVALID_REQUEST")}); len(vs) > 0 {
		t.Errorf("CheckAnalytics reported %v on a refusal with INVALID_REQUEST", vs)
	}
	for _, tc := range []struct {
		op   history.Op
		inv  string
		word string
	}{
		{refusedOp(history.OK, ""), "TX-3", "succeeded"},
		{refusedOp(history.Fail, "INVALID_VALUE"), "TX-4", "INVALID_REQUEST"},
	} {
		vs := CheckAnalytics([]history.Op{tc.op})
		if len(vs) != 1 || vs[0].Invariant != tc.inv || !strings.Contains(vs[0].Message, tc.word) {
			t.Errorf("CheckAnalytics reported %v, want a violation of %s that says %q", vs, tc.inv, tc.word)
		}
	}
	size := refusedOp(history.OK, "")
	steps := size.Request.Steps()
	steps[0].SQL = "SELECT time_bucket(INTERVAL '1 second', e.at) AS b, count(*) AS c FROM an_g AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 second'"
	steps[0].Params[1] = history.TimestampValue(1.7e9+sqlmodel.MaxFillBuckets+1, 0)
	*size.Request = replaceSteps(*size.Request, steps)
	if vs := CheckAnalytics([]history.Op{size}); len(vs) != 1 || !strings.Contains(vs[0].Message, "SIZE_LIMIT_EXCEEDED") {
		t.Errorf("CheckAnalytics reported %v on a FILL of %d buckets that succeeded, want SIZE_LIMIT_EXCEEDED", vs, sqlmodel.MaxFillBuckets+1)
	}
	pair := history.Op{ID: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Probe: opt.Some(history.FoldPairExecuteTxProbe()), ReadOnly: true, Steps: []history.Step{{SQL: "SELECT 1"}, {SQL: "SELECT 1"}}}},
		Response: &history.Response{Results: []history.StepResult{{Rows: [][]history.Value{{history.Int64Value(1)}}}, {Rows: [][]history.Value{{history.Int64Value(1)}}}}}}
	if vs := CheckAnalytics([]history.Op{pair}); len(vs) > 0 {
		t.Errorf("CheckAnalytics reported %v on a pair of the same rows", vs)
	}
	pair.Response.Results[1].Rows = nil
	if vs := CheckAnalytics([]history.Op{pair}); len(vs) != 1 || vs[0].Invariant != "TX-5" {
		t.Errorf("CheckAnalytics reported %v on a pair of other rows, want a violation of TX-5", vs)
	}
	untaggedComment := history.Op{ID: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{ReadOnly: true, Steps: []history.Step{{SQL: "/* fold pair */ SELECT 1"}, {SQL: "/* fold pair */ SELECT 1"}}}},
		Response: &history.Response{Results: []history.StepResult{{Rows: [][]history.Value{{history.Int64Value(1)}}}, {Rows: nil}}}}
	if vs := CheckAnalytics([]history.Op{untaggedComment}); len(vs) > 0 {
		t.Errorf("CheckAnalytics treated SQL comment without FoldPairExecuteTxProbe as a fold pair: %v", vs)
	}
	otherProbe := history.Op{ID: 4, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Probe: opt.Some(history.BoundaryExecuteTxProbe()), ReadOnly: true, Steps: []history.Step{{SQL: "SELECT 1"}, {SQL: "SELECT 1"}}}},
		Response: &history.Response{Results: []history.StepResult{{Rows: [][]history.Value{{history.Int64Value(1)}}}, {Rows: nil}}}}
	if vs := CheckAnalytics([]history.Op{otherProbe}); len(vs) > 0 {
		t.Errorf("CheckAnalytics treated BoundaryExecuteTxProbe as a fold pair: %v", vs)
	}
	truncatedOps, err := history.Ops([]history.Event{{
		Index: 0, Op: 0, Worker: 0,
		Kind: history.InvokeRequestEvent{Request: history.Request{EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{Probe: opt.Some(history.FoldPairExecuteTxProbe()), ReadOnly: true, Steps: []history.Step{{SQL: "SELECT 1"}, {SQL: "SELECT 1"}}}}},
	}})
	if err != nil {
		t.Fatalf("history.Ops truncated FoldPair: %v", err)
	}
	if vs := CheckAnalytics(truncatedOps); len(vs) > 0 {
		t.Errorf("CheckAnalytics reported %v on truncated invoke-only FoldPairExecuteTxProbe, want none", vs)
	}
}
