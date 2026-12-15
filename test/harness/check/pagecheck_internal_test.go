package check

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func TestCheckOutputLeaksReportsAPageToken(t *testing.T) {
	const realTok = "AQAYrealTokenSampleValue1234567890"
	baseOps := []history.Op{
		{
			ID: 0,
			Request: &history.Request{
				Method: history.MethodQuery,
				Steps:  []history.Step{{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 2, PageToken: PageTokenMarker}},
			},
			Outcome: history.Fail,
			Reason:  reasons.InvalidValue.Reason(),
			Error:   "invalid_argument: invalid page_token",
		},
		{
			ID: 1,
			Request: &history.Request{
				Method: history.MethodQuery,
				Steps:  []history.Step{{SQL: "SELECT k FROM t0 ORDER BY k", PageSize: 2}},
			},
			Outcome: history.OK,
			Response: &history.Response{
				Results: []history.StepResult{{NextPageToken: realTok}},
			},
		},
	}
	cleanLogs := []LogLine{{Level: "info", Event: "server_started", Text: `{"level":"info","event":"server_started"}`}}
	if vs := CheckOutputLeaks(baseOps, nil, cleanLogs); len(vs) > 0 {
		t.Fatalf("clean ops/logs reported %v, want none", vs)
	}

	// Leak marker token in client error.
	leakedErrOps := slices.Clone(baseOps)
	leakedErrOps[0].Error = "invalid_argument: bad token " + PageTokenMarker
	vs := CheckOutputLeaks(leakedErrOps, nil, cleanLogs)
	if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "operation 0") {
		t.Errorf("leaked error token = %v, want 1 EL-1 violation on operation 0", vs)
	}

	// Leak real next_page_token in server log line.
	leakedLogs := append(slices.Clone(cleanLogs), LogLine{
		Level: "debug",
		Event: "query_done",
		Text:  `{"level":"debug","event":"query_done","token":"` + realTok + `"}`,
	})
	vs = CheckOutputLeaks(baseOps, nil, leakedLogs)
	if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "server log line 1") || !strings.Contains(vs[0].Message, "a page_token") {
		t.Errorf("leaked log token = %v, want 1 EL-1 violation on server log line 1", vs)
	}
}
