package harness

import (
	"maps"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// stepResultOf keeps the RowErrors and the input rows of the returned rows
// of a result, with its count, its rows, and its page tokens.
func TestStepResultOfKeepsTheRowErrors(t *testing.T) {
	sr, err := stepResultOf(&osmiav1.StepResult{
		Count:         1,
		NextPageToken: "n",
		RowErrors: []*osmiav1.RowError{
			{RowIndex: 0, Reason: "CHECK_VIOLATION", Message: "the row breaks c", Metadata: map[string]string{"constraint": "c"}},
			{RowIndex: 2, Reason: "DIVISION_BY_ZERO", Message: "the division divides by 0"},
		},
		ReturnedRowIndices: []uint32{1},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []RowError{
		{RowIndex: 0, Reason: "CHECK_VIOLATION", Message: "the row breaks c", Metadata: map[string]string{"constraint": "c"}},
		{RowIndex: 2, Reason: "DIVISION_BY_ZERO", Message: "the division divides by 0"},
	}
	same := slices.EqualFunc(sr.RowErrors, want, func(a, b RowError) bool {
		return a.RowIndex == b.RowIndex && a.Reason == b.Reason && a.Message == b.Message && maps.Equal(a.Metadata, b.Metadata)
	})
	if sr.Count != 1 || sr.NextPageToken != "n" || !same || !slices.Equal(sr.ReturnedRowIndices, []uint32{1}) {
		t.Errorf("stepResultOf = %+v, want the count, the token, the RowErrors %+v, and the returned row 1", sr, want)
	}
}

// EL-1 finds a value of the load in the message and in the metadata of a
// RowError of a result, and nothing in a RowError without one.
func TestCheckOutputLeaksReportsARowError(t *testing.T) {
	ops := func(re RowError) []Op {
		return []Op{{ID: 4, Request: &Request{Method: MethodExecuteTx}, Outcome: OK, Response: &Response{Results: []StepResult{{Count: 1}, {RowErrors: []RowError{{RowIndex: 0, Reason: "CHECK_VIOLATION", Message: "the row breaks c"}, re}}}}}}
	}
	clean := RowError{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "the row breaks the UNIQUE constraint u", Metadata: map[string]string{"constraint": "u"}}
	if vs := CheckOutputLeaks(ops(clean), nil); len(vs) > 0 {
		t.Fatalf("a RowError without a value of the load reported %v, want none", vs)
	}
	for _, re := range []RowError{
		{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "the name " + markerEventName + "-7 is taken"},
		{RowIndex: 3, Reason: "UNIQUE_VIOLATION", Message: "m", Metadata: map[string]string{"constraint": "u", "objectName": markerReceipt + "x"}},
	} {
		vs := CheckOutputLeaks(ops(re), nil)
		if len(vs) != 1 || vs[0].Invariant != "EL-1" || !strings.Contains(vs[0].Message, "input row 3 of the statement 1 of operation 4") {
			t.Errorf("a RowError %+v reported %v, want 1 EL-1 violation on the input row 3 of the statement 1 of operation 4", re, vs)
		}
	}
}
