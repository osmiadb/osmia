package history

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
)

// BoundTarget is the sealed set of target shapes for a CountBound:
// CountTarget, ParamTarget, or ParamLenTarget.
type BoundTarget interface {
	accept(boundTargetVisitor)
}

// BoundTargetCases holds one function for each BoundTarget variant.
//
//exhaustruct:enforce
type BoundTargetCases[R any] struct {
	Count    func(CountTarget) R
	Param    func(ParamTarget) R
	ParamLen func(ParamLenTarget) R
}

type boundTargetVisitor interface {
	count(CountTarget)
	param(ParamTarget)
	paramLen(ParamLenTarget)
}

type boundTargetMatcher[R any] struct {
	cases BoundTargetCases[R]
	out   R
}

func (m *boundTargetMatcher[R]) count(t CountTarget)       { m.out = m.cases.Count(t) }
func (m *boundTargetMatcher[R]) param(t ParamTarget)       { m.out = m.cases.Param(t) }
func (m *boundTargetMatcher[R]) paramLen(t ParamLenTarget) { m.out = m.cases.ParamLen(t) }

// CountTarget is a fixed non-negative count target.
type CountTarget struct {
	N uint64
}

func (t CountTarget) accept(v boundTargetVisitor) { v.count(t) }

// ParamTarget resolves its target from a non-negative INT64 or UINT64 parameter.
type ParamTarget struct {
	Name string
}

func (t ParamTarget) accept(v boundTargetVisitor) { v.param(t) }

// ParamLenTarget resolves its target from the length of an Array or Map parameter.
type ParamLenTarget struct {
	Name string
}

func (t ParamLenTarget) accept(v boundTargetVisitor) { v.paramLen(t) }

// CountBound is a condition on one count axis of a statement comparing the
// actual count against Target with Op.
type CountBound struct {
	Op     string
	Target BoundTarget
}

// Match runs the handler in c matching b.Target.
func (b CountBound) Match[R any](c BoundTargetCases[R]) R {
	m := &boundTargetMatcher[R]{cases: c}
	b.Target.accept(m)
	return m.out
}

// Assert is the assert of a statement on matched_count and/or changed_count.
// At least one of Matched and Changed must be set.
type Assert struct {
	Matched opt.Val[CountBound] `json:"matched,omitzero"`
	Changed opt.Val[CountBound] `json:"changed,omitzero"`
}

// The operators of a CountBound.
const (
	AssertEq  = "eq"
	AssertMin = "min"
	AssertMax = "max"
)

func validBoundOp(op string) bool {
	return op == AssertEq || op == AssertMin || op == AssertMax
}

// BoundHolds reports whether actual satisfies target under op.
func BoundHolds(op string, actual, target uint64) bool {
	switch op {
	case AssertEq:
		return actual == target
	case AssertMin:
		return actual >= target
	case AssertMax:
		return actual <= target
	}
	return false
}

// MarshalJSON validates b and encodes it with its single target field (n,
// param, or param_len).
func (b CountBound) MarshalJSON() ([]byte, error) {
	if !validBoundOp(b.Op) {
		return nil, fmt.Errorf("count_bound has invalid op %q", b.Op)
	}
	if b.Target == nil {
		return nil, errors.New("count_bound has no target")
	}
	return b.Match(BoundTargetCases[func() ([]byte, error)]{
		Count: func(t CountTarget) func() ([]byte, error) {
			return func() ([]byte, error) {
				return json.Marshal(struct {
					Op string `json:"op"`
					N  uint64 `json:"n"`
				}{Op: b.Op, N: t.N}, json.Deterministic(true))
			}
		},
		Param: func(t ParamTarget) func() ([]byte, error) {
			return func() ([]byte, error) {
				if t.Name == "" {
					return nil, errors.New("count_bound param must not be empty")
				}
				return json.Marshal(struct {
					Op    string `json:"op"`
					Param string `json:"param"`
				}{Op: b.Op, Param: t.Name}, json.Deterministic(true))
			}
		},
		ParamLen: func(t ParamLenTarget) func() ([]byte, error) {
			return func() ([]byte, error) {
				if t.Name == "" {
					return nil, errors.New("count_bound param_len must not be empty")
				}
				return json.Marshal(struct {
					Op       string `json:"op"`
					ParamLen string `json:"param_len"`
				}{Op: b.Op, ParamLen: t.Name}, json.Deterministic(true))
			}
		},
	})()
}

// UnmarshalJSON decodes a CountBound object, rejecting unknown fields, missing
// or invalid op, null target values, empty parameter names, and missing or
// multiple targets.
func (b *CountBound) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("count_bound cannot be null")
	}
	var raw map[string]jsontext.Value
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var (
		op          string
		hasOp       bool
		targetCount int
		target      BoundTarget
	)
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		v := raw[k]
		isNull := bytes.Equal(bytes.TrimSpace(v), []byte("null"))
		switch k {
		case "op":
			if isNull {
				return errors.New("count_bound op cannot be null")
			}
			hasOp = true
			if err := json.Unmarshal(v, &op); err != nil {
				return err
			}
		case "n":
			if isNull {
				return errors.New("count_bound n cannot be null")
			}
			var n uint64
			if err := json.Unmarshal(v, &n); err != nil {
				return err
			}
			targetCount++
			target = CountTarget{N: n}
		case "param":
			if isNull {
				return errors.New("count_bound param cannot be null")
			}
			var name string
			if err := json.Unmarshal(v, &name); err != nil {
				return err
			}
			if name == "" {
				return errors.New("count_bound param must not be empty")
			}
			targetCount++
			target = ParamTarget{Name: name}
		case "param_len":
			if isNull {
				return errors.New("count_bound param_len cannot be null")
			}
			var name string
			if err := json.Unmarshal(v, &name); err != nil {
				return err
			}
			if name == "" {
				return errors.New("count_bound param_len must not be empty")
			}
			targetCount++
			target = ParamLenTarget{Name: name}
		default:
			return fmt.Errorf("count_bound has unknown field %q", k)
		}
	}
	if !hasOp || !validBoundOp(op) {
		return fmt.Errorf("count_bound has invalid op %q", op)
	}
	if targetCount != 1 {
		return fmt.Errorf("count_bound must have exactly 1 of n, param, and param_len, got %d", targetCount)
	}
	*b = CountBound{Op: op, Target: target}
	return nil
}

// MarshalJSON validates a and encodes its axes.
func (a Assert) MarshalJSON() ([]byte, error) {
	if !a.Matched.IsSome() && !a.Changed.IsSome() {
		return nil, errors.New("assert has neither matched nor changed")
	}
	type assertWire struct {
		Matched opt.Val[CountBound] `json:"matched,omitzero"`
		Changed opt.Val[CountBound] `json:"changed,omitzero"`
	}
	return json.Marshal(assertWire(a), json.Deterministic(true))
}

// UnmarshalJSON decodes an Assert object, rejecting unknown fields, missing
// axes, null bounds, and invalid CountBound values.
func (a *Assert) UnmarshalJSON(data []byte) error {
	var raw map[string]jsontext.Value
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if len(raw) == 0 {
		return errors.New("assert has neither matched nor changed")
	}
	decode := func(axis string, val jsontext.Value) (CountBound, error) {
		if bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
			return CountBound{}, fmt.Errorf("assert %s cannot be null", axis)
		}
		var b CountBound
		if err := json.Unmarshal(val, &b); err != nil {
			return CountBound{}, fmt.Errorf("assert %s: %w", axis, err)
		}
		return b, nil
	}
	var out Assert
	for _, k := range slices.Sorted(maps.Keys(raw)) {
		v := raw[k]
		switch k {
		case "matched":
			b, err := decode("matched", v)
			if err != nil {
				return err
			}
			out.Matched = opt.Some(b)
		case "changed":
			b, err := decode("changed", v)
			if err != nil {
				return err
			}
			out.Changed = opt.Some(b)
		default:
			return fmt.Errorf("assert has unknown field %q", k)
		}
	}
	*a = out
	return nil
}

// MatchedBound returns an Assert constraining only matched_count to constant n.
func MatchedBound(op string, n uint64) opt.Val[Assert] {
	return opt.Some(Assert{Matched: opt.Some(CountBound{Op: op, Target: CountTarget{N: n}})})
}

// ChangedBound returns an Assert constraining only changed_count to constant n.
func ChangedBound(op string, n uint64) opt.Val[Assert] {
	return opt.Some(Assert{Changed: opt.Some(CountBound{Op: op, Target: CountTarget{N: n}})})
}

// MatchedParamBound returns an Assert constraining matched_count to $<name>.
func MatchedParamBound(op, name string) opt.Val[Assert] {
	return opt.Some(Assert{Matched: opt.Some(CountBound{Op: op, Target: ParamTarget{Name: name}})})
}

// ChangedParamBound returns an Assert constraining changed_count to $<name>.
func ChangedParamBound(op, name string) opt.Val[Assert] {
	return opt.Some(Assert{Changed: opt.Some(CountBound{Op: op, Target: ParamTarget{Name: name}})})
}

// MatchedParamLenBound returns an Assert constraining matched_count to len($<name>).
func MatchedParamLenBound(op, name string) opt.Val[Assert] {
	return opt.Some(Assert{Matched: opt.Some(CountBound{Op: op, Target: ParamLenTarget{Name: name}})})
}

// ChangedParamLenBound returns an Assert constraining changed_count to len($<name>).
func ChangedParamLenBound(op, name string) opt.Val[Assert] {
	return opt.Some(Assert{Changed: opt.Some(CountBound{Op: op, Target: ParamLenTarget{Name: name}})})
}
