package queryprocessor

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
)

// Condition is the kind of the condition of an Assertion.
type Condition uint8

// The conditions of an Assertion.
const (
	// NoCondition is the condition of a statement with no assert. It always
	// holds.
	NoCondition Condition = iota
	// CountEq holds when the count is N.
	CountEq
	// CountMin holds when the count is N or more.
	CountMin
	// CountMax holds when the count is N or less.
	CountMax
)

// Assertion is a condition on the count of a statement. The zero Assertion
// has no condition.
type Assertion struct {
	Condition Condition
	N         uint64
}

// check returns nil when the result res of a statement of the kind meets a.
// It returns INVALID_REQUEST when a has a condition and the kind has no
// count, and ASSERTION_FAILED when the count does not meet the condition.
func (a Assertion) check(kind statements.Kind, res exec.Result) error {
	if a.Condition != NoCondition && !kind.HasCount() {
		return dberr.New(reasons.InvalidRequest, "the statement has assert, and has no count; assert is a condition on the count of a statement")
	}
	var (
		holds bool
		want  dberr.Msg
	)
	switch a.Condition {
	case NoCondition:
		return nil
	case CountEq:
		holds, want = res.Count == a.N, dberr.Sprintf("exactly")
	case CountMin:
		holds, want = res.Count >= a.N, dberr.Sprintf("at least")
	case CountMax:
		holds, want = res.Count <= a.N, dberr.Sprintf("at most")
	default:
		return dberr.Internal(fmt.Errorf("the assertion has the condition %d, which has no meaning", a.Condition))
	}
	if holds {
		return nil
	}
	return dberr.NewMsg(reasons.AssertionFailed, dberr.Sprintf("the statement has the count %d, and assert wants %s %d", res.Count, want, a.N))
}
