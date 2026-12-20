package queryprocessor

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BoundOp is the comparison operator of a CountBound.
type BoundOp uint8

// The operators of a CountBound.
const (
	// BoundEq holds when the count equals the target.
	BoundEq BoundOp = iota + 1
	// BoundMin holds when the count is the target or more.
	BoundMin
	// BoundMax holds when the count is the target or less.
	BoundMax
)

type boundTargetKind uint8

const (
	boundTargetFixed boundTargetKind = iota + 1
	boundTargetParam
	boundTargetParamLen
)

// BoundTarget identifies the target count of a CountBound: a fixed uint64,
// the non-negative integer value of a named parameter, or the element or
// entry count of an Array or Map parameter. Only the constructors produce a
// valid BoundTarget.
type BoundTarget struct {
	kind  boundTargetKind
	count uint64
	param string
}

// FixedCount returns a BoundTarget holding the fixed non-negative count n.
func FixedCount(n uint64) BoundTarget {
	return BoundTarget{kind: boundTargetFixed, count: n}
}

// ParamCount returns a BoundTarget resolved from the INT64 or UINT64 value
// of the named parameter name.
func ParamCount(name string) BoundTarget {
	return BoundTarget{kind: boundTargetParam, param: name}
}

// ParamLenCount returns a BoundTarget resolved from the element count of an
// Array or the entry count of a Map named parameter name.
func ParamLenCount(name string) BoundTarget {
	return BoundTarget{kind: boundTargetParamLen, param: name}
}

// BoundTargetCases holds one handler for each BoundTarget variant.
//
//exhaustruct:enforce
type BoundTargetCases[R any] struct {
	Fixed    func(n uint64) R
	Param    func(name string) R
	ParamLen func(name string) R
}

// Match runs the handler in c matching the variant of t.
func (t BoundTarget) Match[R any](c BoundTargetCases[R]) R {
	switch t.kind {
	case boundTargetFixed:
		return c.Fixed(t.count)
	case boundTargetParam:
		return c.Param(t.param)
	case boundTargetParamLen:
		return c.ParamLen(t.param)
	}
	// Precondition: only FixedCount, ParamCount, and ParamLenCount construct
	// valid BoundTarget values; the zero value is invalid.
	panic(fmt.Sprintf("queryprocessor: invalid BoundTarget kind %d", t.kind))
}

// CountBound is a condition on one count axis of a statement.
type CountBound struct {
	Op     BoundOp
	Target BoundTarget
}

// Assertion holds optional conditions on matched_count and changed_count of a
// statement. The zero Assertion has no condition.
type Assertion struct {
	Matched opt.Val[CountBound]
	Changed opt.Val[CountBound]
}

type resolvedBound struct {
	op      BoundOp
	target  uint64
	dynamic bool
}

type resolvedAssertion struct {
	matched opt.Val[resolvedBound]
	changed opt.Val[resolvedBound]
}

// resolve validates a against stmt, the bound parameter table, and params
// before execution and returns the resolved bounds. When ready is false, no
// error was raised by a yet, and parameter validation must run to report a
// runtime value mismatch on an asserted parameter slot.
//
// Axis applicability is checked first (INVALID_REQUEST). For each dynamic
// target, lookup and ParamOmitted yield INVALID_REQUEST without echoing raw
// wire bytes, static type checks yield TYPE_MISMATCH with sqlOffset, and
// ParamNull or negative INT64 yields INVALID_VALUE before checkParam can
// reject NULL on exact slots as TYPE_MISMATCH. Cross-axis contradiction when
// changed_count <= matched_count holds yields INVALID_REQUEST for two fixed
// targets and INVALID_VALUE when either target is dynamic.
func (a Assertion) resolve(stmt syntax.Statement, table bind.ParamTable, params ParamMap) (resolvedAssertion, bool, error) {
	mb, hasMB := a.Matched.Get()
	cb, hasCB := a.Changed.Get()
	if !hasMB && !hasCB {
		return resolvedAssertion{}, true, nil
	}
	hasMatched, hasChanged := syntax.CountAxes(stmt)
	if hasMB && !hasMatched {
		return resolvedAssertion{}, false, dberr.New(reasons.InvalidRequest, "the statement has a matched condition in assert, and has no matched_count")
	}
	if hasCB && !hasChanged {
		return resolvedAssertion{}, false, dberr.New(reasons.InvalidRequest, "the statement has a changed condition in assert, and has no changed_count")
	}
	var (
		out    resolvedAssertion
		rm, rc resolvedBound
		rmOK   = true
		rcOK   = true
		err    error
	)
	if hasMB {
		rm, rmOK, err = resolveBound(mb, dberr.Sprintf("matched"), table, params)
		if err != nil {
			return resolvedAssertion{}, false, err
		}
		if rmOK {
			out.matched = opt.Some(rm)
		}
	}
	if hasCB {
		rc, rcOK, err = resolveBound(cb, dberr.Sprintf("changed"), table, params)
		if err != nil {
			return resolvedAssertion{}, false, err
		}
		if rcOK {
			out.changed = opt.Some(rc)
		}
	}
	if hasMB && hasCB && hasMatched && hasChanged && stmt.Kind() != statements.Insert && rmOK && rcOK {
		if err := checkCrossAxis(stmt.Kind(), rm, rc); err != nil {
			return resolvedAssertion{}, false, err
		}
	}
	return out, rmOK && rcOK, nil
}

func resolveBound(b CountBound, axis dberr.Msg, table bind.ParamTable, params ParamMap) (resolvedBound, bool, error) {
	switch b.Op {
	case BoundEq, BoundMin, BoundMax:
	default:
		return resolvedBound{}, false, dberr.Internal(fmt.Errorf("the assertion has the bound operator %d, which has no meaning", b.Op))
	}
	type targetResult struct {
		n       uint64
		dynamic bool
		ok      bool
		err     error
	}
	res := b.Target.Match(BoundTargetCases[targetResult]{
		Fixed: func(n uint64) targetResult {
			return targetResult{n: n, ok: true}
		},
		Param: func(name string) targetResult {
			n, ok, err := resolveParamTarget(name, false, axis, table, params)
			return targetResult{n: n, dynamic: true, ok: ok, err: err}
		},
		ParamLen: func(name string) targetResult {
			n, ok, err := resolveParamTarget(name, true, axis, table, params)
			return targetResult{n: n, dynamic: true, ok: ok, err: err}
		},
	})
	if res.err != nil {
		return resolvedBound{}, false, res.err
	}
	if !res.ok {
		return resolvedBound{}, false, nil
	}
	return resolvedBound{op: b.Op, target: res.n, dynamic: res.dynamic}, true, nil
}

func resolveParamTarget(name string, lenMode bool, axis dberr.Msg, table bind.ParamTable, params ParamMap) (uint64, bool, error) {
	idx := slices.IndexFunc(table, func(e bind.ParamEntry) bool { return e.Name == name })
	if idx < 0 {
		return 0, false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the %s bound in assert names a parameter (%d bytes) that the statement does not have", axis, len(name)))
	}
	e := table[idx]
	slot := params[e.Name]
	if slot.State == bind.ParamOmitted {
		return 0, false, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the %s bound in assert uses the parameter $%s, which the request omits", axis, e.Ident))
	}
	t := e.Type.NonNull()
	if !lenMode {
		if t.Kind() != types.Int64 && t.Kind() != types.Uint64 {
			return 0, false, dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the parameter $%s in the %s bound of assert has the type %s; a param target requires INT64 or UINT64", e.Ident, axis, dberr.IdentOf(e.Type)), dberr.FieldInt(reasons.MetadataSqlOffset, int64(e.Pos)))
		}
		if slot.State == bind.ParamNull {
			return 0, false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the parameter $%s in the %s bound of assert is NULL; a param target requires a non-negative integer", e.Ident, axis))
		}
		if slot.State != bind.ParamValue || slot.Value.IsNull() || slot.Value.Kind() != t.Kind() {
			return 0, false, nil
		}
		if t.Kind() == types.Int64 {
			n := slot.Value.AsInt64()
			if n < 0 {
				return 0, false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the parameter $%s in the %s bound of assert is negative; a param target requires a non-negative integer", e.Ident, axis))
			}
			return uint64(n), true, nil
		}
		return slot.Value.AsUint64(), true, nil
	}
	if t.Kind() != types.Array && t.Kind() != types.Map {
		return 0, false, dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the parameter $%s in the %s bound of assert has the type %s; a param_len target requires Array or Map", e.Ident, axis, dberr.IdentOf(e.Type)), dberr.FieldInt(reasons.MetadataSqlOffset, int64(e.Pos)))
	}
	if slot.State == bind.ParamNull {
		return 0, false, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the parameter $%s in the %s bound of assert is NULL; a param_len target requires a non-NULL Array or Map", e.Ident, axis))
	}
	if slot.State != bind.ParamValue || slot.Value.IsNull() || slot.Value.Kind() != t.Kind() {
		return 0, false, nil
	}
	var n int
	if t.Kind() == types.Array {
		n = len(slot.Value.Elems())
	} else {
		n = slot.Value.Entries()
	}
	if n < 0 {
		return 0, false, dberr.Internal(errors.New("negative composite length"))
	}
	return uint64(n), true, nil
}

func checkCrossAxis(kind statements.Kind, rm, rc resolvedBound) error {
	hasMaxM := rm.op == BoundEq || rm.op == BoundMax
	hasMinC := rc.op == BoundEq || rc.op == BoundMin
	if !hasMaxM || !hasMinC || rc.target <= rm.target {
		return nil
	}
	reason := reasons.InvalidValue
	if !rm.dynamic && !rc.dynamic {
		reason = reasons.InvalidRequest
	}
	return dberr.NewMsg(reason, dberr.Sprintf("the assert of %s requires changed_count to exceed matched_count, which cannot hold", dberr.IdentOf(kind)))
}

// check returns nil when the result res meets r. On failure it returns
// ASSERTION_FAILED (checking matched before changed) with observed count
// metadata and without formatting the resolved target integer.
func (r resolvedAssertion) check(res exec.Result) error {
	if mb, hasMB := r.matched.Get(); hasMB {
		if err := checkBound(mb, dberr.Sprintf("matched_count"), res.MatchedCount, res); err != nil {
			return err
		}
	}
	if cb, hasCB := r.changed.Get(); hasCB {
		if err := checkBound(cb, dberr.Sprintf("changed_count"), res.ChangedCount, res); err != nil {
			return err
		}
	}
	return nil
}

func checkBound(b resolvedBound, axis dberr.Msg, got opt.Val[uint64], res exec.Result) error {
	actual, ok := got.Get()
	if !ok {
		return dberr.Internal(fmt.Errorf("the statement result is missing %s", axis))
	}
	var (
		holds  bool
		opWord dberr.Msg
	)
	switch b.op {
	case BoundEq:
		holds, opWord = actual == b.target, dberr.Sprintf("eq")
	case BoundMin:
		holds, opWord = actual >= b.target, dberr.Sprintf("min")
	case BoundMax:
		holds, opWord = actual <= b.target, dberr.Sprintf("max")
	default:
		return dberr.Internal(fmt.Errorf("the assertion has the bound operator %d, which has no meaning", b.op))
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
	return dberr.NewMsg(reasons.AssertionFailed, dberr.Sprintf("the statement has %s %d, which does not satisfy the %s assert bound", axis, actual, opWord), fields...)
}
