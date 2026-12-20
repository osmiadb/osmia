package harness

import (
	"maps"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// stepResultOf keeps the RowErrors and the input rows of the returned rows
// of a result, with its count, its rows, and its page tokens.
func TestStepResultOfKeepsTheRowErrors(t *testing.T) {
	sr, err := stepResultOf(&osmiav1.StepResult{
		ChangedCount:  1,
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
	want := []history.RowError{
		{RowIndex: 0, Reason: "CHECK_VIOLATION", Message: "the row breaks c", Metadata: map[string]string{"constraint": "c"}},
		{RowIndex: 2, Reason: "DIVISION_BY_ZERO", Message: "the division divides by 0"},
	}
	same := slices.EqualFunc(sr.RowErrors, want, func(a, b history.RowError) bool {
		return a.RowIndex == b.RowIndex && a.Reason == b.Reason && a.Message == b.Message && maps.Equal(a.Metadata, b.Metadata)
	})
	if sr.ChangedCount != 1 || sr.NextPageToken != "n" || !same || !slices.Equal(sr.ReturnedRowIndices, []uint32{1}) {
		t.Errorf("stepResultOf = %+v, want the count, the token, the RowErrors %+v, and the returned row 1", sr, want)
	}
}
