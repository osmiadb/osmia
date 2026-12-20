package check

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// EL-1 finds a value of the load in the message and in the metadata of a
// RowError of a result, and nothing in a RowError without one.
func TestCheckOutputLeaksReportsARowError(t *testing.T) {
	ops := func(re history.RowError) []history.Op {
		return []history.Op{{ID: 4, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}, {RowErrors: []history.RowError{{RowIndex: 0, Reason: "CHECK_VIOLATION", Message: "the row breaks c"}, re}}}}}}
	}
	clean := history.RowError{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "the row breaks the UNIQUE constraint u", Metadata: map[string]string{"constraint": "u"}}
	if vs := CheckOutputLeaks(ops(clean), nil, nil); len(vs) > 0 {
		t.Fatalf("a RowError without a value of the load reported %v, want none", vs)
	}
	for _, re := range []history.RowError{
		{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "the name " + workload.MarkerEventName + "-7 is taken"},
		{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "m", Metadata: map[string]string{"constraint": "u", "objectName": workload.MarkerReceipt + "x"}},
	} {
		vs := CheckOutputLeaks(ops(re), nil, nil)
		if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "input row 3 of the statement 1 of operation 4") {
			t.Errorf("a RowError %+v reported %v, want 1 EL-1 violation on the input row 3 of the statement 1 of operation 4", re, vs)
		}
	}
}
