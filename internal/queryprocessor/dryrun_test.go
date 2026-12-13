package queryprocessor

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// A statement of a dry run whose RETURNING reads seq, emitted_at, or
// visible_at, which only the commit gives, fails with INVALID_REQUEST at its
// step: a dry run does not commit. A RETURNING of a value of the statement
// runs.
func TestADryRunCannotReturnTheValuesOfTheCommit(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE STREAM s"))
	for _, col := range []string{"seq", "emitted_at", "visible_at"} {
		_, _, err := l.ExecuteBatch(t.Context(), Batch{DryRun: true, Steps: []Step{step("SELECT 1"), step("EMIT INTO s TYPE 'e' RETURNING " + col)}})
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.InvalidRequest || stepIndex(t, de) != "1" {
			t.Errorf("the dry run of an EMIT with RETURNING %s = %v, want INVALID_REQUEST at the step 1", col, err)
		}
	}
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{DryRun: true, Steps: []Step{step("EMIT INTO s TYPE 'e' RETURNING type")}}); err != nil {
		t.Errorf("the dry run of an EMIT with RETURNING type = %v, want its result", err)
	}
}
