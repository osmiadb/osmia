package queryprocessor

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// BoundOp is the comparison operator of a CountBound.
type BoundOp uint8

// The operators of a CountBound.
const (
	// BoundEq holds when the count equals N.
	BoundEq BoundOp = iota + 1
	// BoundMin holds when the count is N or more.
	BoundMin
	// BoundMax holds when the count is N or less.
	BoundMax
)

// CountBound is a condition on one count axis of a statement.
type CountBound struct {
	Op BoundOp
	N  uint64
}

// Assertion holds optional conditions on matched_count and changed_count of a
// statement. The zero Assertion has no condition.
type Assertion struct {
	Matched opt.Val[CountBound]
	Changed opt.Val[CountBound]
}

// check returns nil when the result res of stmt meets a. It returns
// INVALID_REQUEST when a constrains an axis that stmt does not produce, and
// ASSERTION_FAILED when a count does not meet its bound (checking matched
// before changed).
func (a Assertion) check(stmt syntax.Statement, res exec.Result) error {
	mb, hasMB := a.Matched.Get()
	cb, hasCB := a.Changed.Get()
	if !hasMB && !hasCB {
		return nil
	}
	hasMatched, hasChanged := syntax.CountAxes(stmt)
	if hasMB && !hasMatched {
		return dberr.New(reasons.InvalidRequest, "the statement has a matched condition in assert, and has no matched_count")
	}
	if hasCB && !hasChanged {
		return dberr.New(reasons.InvalidRequest, "the statement has a changed condition in assert, and has no changed_count")
	}
	if hasMB {
		if err := checkBound(mb, dberr.Sprintf("matched_count"), res.MatchedCount, res); err != nil {
			return err
		}
	}
	if hasCB {
		if err := checkBound(cb, dberr.Sprintf("changed_count"), res.ChangedCount, res); err != nil {
			return err
		}
	}
	return nil
}

func checkBound(b CountBound, axis dberr.Msg, got opt.Val[uint64], res exec.Result) error {
	actual, ok := got.Get()
	if !ok {
		return dberr.Internal(fmt.Errorf("the statement result is missing %s", axis))
	}
	var (
		holds bool
		want  dberr.Msg
	)
	switch b.Op {
	case BoundEq:
		holds, want = actual == b.N, dberr.Sprintf("exactly")
	case BoundMin:
		holds, want = actual >= b.N, dberr.Sprintf("at least")
	case BoundMax:
		holds, want = actual <= b.N, dberr.Sprintf("at most")
	default:
		return dberr.Internal(fmt.Errorf("the assertion has the bound operator %d, which has no meaning", b.Op))
	}
	if holds {
		return nil
	}
	var fields []dberr.FieldValue
	if m, hasM := res.MatchedCount.Get(); hasM {
		fields = append(fields, dberr.FieldUint(reasons.MetadataMatchedCount, m))
	}
	if ch, hasC := res.ChangedCount.Get(); hasC {
		fields = append(fields, dberr.FieldUint(reasons.MetadataChangedCount, ch))
	}
	return dberr.NewMsg(reasons.AssertionFailed, dberr.Sprintf("the statement has %s %d, and assert wants %s %d", axis, actual, want, b.N), fields...)
}
