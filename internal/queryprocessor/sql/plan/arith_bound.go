package plan

import (
	"math"
	"math/bits"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// A comparison <col> + K op R, K + <col> op R, <col> - K op R, or
// K - <col> op R, where K and R bound a range of the scan, bounds the values
// of <col> too: <col> + K moves with <col> in one direction, so the values of
// <col> for which the comparison is TRUE are one interval. The evaluation of
// <col> + K can also fail, such as by an overflow, for the values of <col> at
// either end of the range of its type. A row with such a value fails the
// statement when the statement evaluates the comparison on it, also when the
// comparison is NULL for each other value, so the scan reads these values
// too: the range holds the interval of TRUE, and the intervals of failure,
// and nothing else.
//
// The scan finds the ends of these intervals by a binary search over the
// values of the type of <col> in their order, with the evaluation of the
// expression <col> + K itself, so that the ends are the ends that the
// evaluation of the comparison on each row gives. The comparison stays in
// WHERE, and the statement evaluates it on each row of the range.

// ArithBound is a comparison Sum Op Other of WHERE, where Sum is a chain of
// one + or one - of a column of the table of a scan and an operand that
// bounds a range of the scan, as Other does.
type ArithBound struct {
	Sum, Other bind.EvalExpr
	Op         syntax.BinaryOp
	// Slot is the slot of the column in the row of the query, and Type its
	// type.
	Slot int
	Type types.Type
	// Rising is true when Sum rises with the column, and false when it
	// falls: K - <col>.
	Rising bool
	// PlainOperands is true when the operands of Sum and Other other than
	// the column at Slot read no row and are neither Volatile nor Queries.
	PlainOperands bool
	// HasMoreTerms is true when the top-level AND of WHERE has terms after
	// this bound's term.
	HasMoreTerms bool
}

// Interval is the values of a column from Lo up to Hi, both in it.
type Interval struct {
	Lo, Hi types.Value
}

// arithPlainOperands reports whether the operands of sum and other other than
// the column at slot read no row and are neither Volatile nor Queries.
func arithPlainOperands(sum, other *bind.Expr, slot int) bool {
	var reads func(x *bind.Expr) bool
	reads = func(x *bind.Expr) bool {
		if s, ok := x.LocalSlot(); ok && s == slot {
			return false
		}
		if x.Deps.None() && !x.Volatile && !x.Queries {
			return false
		}
		ops := x.Operands()
		if len(ops) == 0 {
			return true
		}
		return slices.ContainsFunc(ops, reads)
	}
	return !reads(sum) && !reads(other)
}

// arithBound returns the position of the column and the ArithBound of the
// comparison x when x is a comparison of arithmetic that bounds a column of
// t, in a scan at at.
func arithBound(x *bind.Expr, t *bind.Table, at Place) (catalog.ColPos, *ArithBound, bool) {
	type res struct {
		pos catalog.ColPos
		ab  *ArithBound
		ok  bool
	}
	r := bind.MatchExprForm(x.Form(), bind.ExprFormCases[res]{
		Compare: func(f bind.CompareForm) res {
			other, ok := flipped[f.Op]
			if !ok {
				return res{}
			}
			sides := [2]struct {
				sum, other *bind.Expr
				op         syntax.BinaryOp
			}{{f.Left, f.Right, f.Op}, {f.Right, f.Left, other}}
			for _, s := range sides {
				add, ok := s.sum.Additive().Get()
				if !ok || !boundExprs(t, at, s.other) {
					continue
				}
				var pos catalog.ColPos
				rising := true
				switch {
				case colOf(add.X, t, at, &pos) && boundExprs(t, at, add.Y):
				case add.Op == syntax.OpAdd && colOf(add.Y, t, at, &pos) && boundExprs(t, at, add.X):
				case add.Op == syntax.OpSub && colOf(add.Y, t, at, &pos) && boundExprs(t, at, add.X):
					rising = false
				default:
					continue
				}
				typ := t.Def.Columns[pos].Type
				if _, ok := domainOf(typ); !ok {
					continue
				}
				slot := at.Offset + int(pos)
				return res{pos: pos, ab: &ArithBound{
					Sum:           s.sum.AsEval(),
					Other:         s.other.AsEval(),
					Op:            s.op,
					Slot:          slot,
					Type:          typ,
					Rising:        rising,
					PlainOperands: arithPlainOperands(s.sum, s.other, slot),
				}, ok: true}
			}
			return res{}
		},
		Other:        func(bind.OtherForm) res { return res{} },
		And:          func(bind.AndForm) res { return res{} },
		Or:           func(bind.OrForm) res { return res{} },
		Not:          func(bind.NotForm) res { return res{} },
		Between:      func(bind.BetweenForm) res { return res{} },
		In:           func(bind.InForm) res { return res{} },
		IsNull:       func(bind.IsNullForm) res { return res{} },
		Negated:      func(bind.NegatedForm) res { return res{} },
		Has:          func(bind.HasForm) res { return res{} },
		Optional:     func(bind.OptionalForm) res { return res{} },
		TupleIn:      func(bind.TupleInForm) res { return res{} },
		InQuery:      func(bind.InQueryForm) res { return res{} },
		TupleInQuery: func(bind.TupleInQueryForm) res { return res{} },
		Exists:       func(bind.ExistsForm) res { return res{} },
		Subquery:     func(bind.SubqueryForm) res { return res{} },
		Const:        func(bind.ConstLeaf) res { return res{} },
		Param:        func(bind.ParamLeaf) res { return res{} },
	})
	return r.pos, r.ab, r.ok
}

// colOf reports whether x is a column of t alone, and puts its position in
// pos.
func colOf(x *bind.Expr, t *bind.Table, at Place, pos *catalog.ColPos) bool {
	p, ok := colPos(x, t, at)
	if ok {
		*pos = p
	}
	return ok
}

// Solve returns the intervals of the values of the column of b that the
// scan reads, in the order of the values, for the row row of the query,
// which holds a slot for the column, in the environment env. The intervals
// hold each value for which Sum Op Other is TRUE, and each value for which
// the evaluation of Sum fails. ok is false when Solve finds no such
// intervals, so that the column is not narrowed: the evaluation of Other
// fails, or the evaluation of Sum fails at both ends of the type and in its
// middle. When Other or Sum is NULL, the intervals hold only the values for
// which the evaluation of Sum fails, and no interval with ok means that no
// row meets the comparison or fails it. Solve changes no value of row.
func (b *ArithBound) Solve(row []types.Value, env *bind.Env) (ivs []Interval, ok bool) {
	r, err := b.Other.Eval(row, env)
	if err != nil {
		return nil, false
	}
	d, _ := domainOf(b.Type)
	scratch := make([]types.Value, len(row))
	copy(scratch, row)
	sum := func(p u128) (types.Value, error) {
		scratch[b.Slot] = d.value(p)
		return b.Sum.Eval(scratch, env)
	}
	fails := func(p u128) bool {
		_, err := sum(p)
		return err != nil
	}
	// The evaluation of Sum fails on a run of positions at each end, and
	// not at pivot, which is between them.
	lo, hi := u128{}, d.last
	failLo, failHi := fails(lo), fails(hi)
	pivot := lo
	switch {
	case failLo && failHi:
		pivot = lo.mid(hi)
		if fails(pivot) {
			return nil, false
		}
	case failLo:
		pivot = hi
	}
	first, last := lo, hi
	if failLo {
		first = search(lo, pivot, not(fails))
	}
	if failHi {
		last = search(pivot, hi, fails).dec()
	}
	from, to, ok := b.trueRun(first, last, r, sum)
	if !ok {
		return nil, false
	}
	var parts [][2]u128 // closed intervals of positions, in order
	add := func(a, z u128) {
		if n := len(parts); n > 0 && parts[n-1][1].inc() == a {
			parts[n-1][1] = z
			return
		}
		parts = append(parts, [2]u128{a, z})
	}
	if failLo {
		add(lo, first.dec())
	}
	if from.less(to) {
		add(from, to.dec())
	}
	if failHi {
		add(last.inc(), hi)
	}
	ivs = make([]Interval, len(parts))
	for i, p := range parts {
		ivs[i] = Interval{Lo: d.value(p[0]), Hi: d.value(p[1])}
	}
	return ivs, true
}

// trueRun returns the positions [from, to) from first up to last at which
// Sum Op r is TRUE, with sum the evaluation of Sum at a position, which
// fails at no position from first up to last. The run is empty when r or
// Sum is NULL. ok is false when the values of Sum do not compare with r.
func (b *ArithBound) trueRun(first, last u128, r types.Value, sum func(u128) (types.Value, error)) (from, to u128, ok bool) {
	v, err := sum(first)
	switch {
	case err != nil:
		return u128{}, u128{}, false
	case r.IsNull() || v.IsNull():
		return first, first, true
	case v.Kind() != r.Kind() || !v.Kind().Ordered():
		return u128{}, u128{}, false
	}
	broken := false
	// below and atMost compare Sum with Other at p; a failure inside the
	// interval breaks the premise of the search.
	compare := func(p u128) int {
		v, err := sum(p)
		if err != nil || v.IsNull() || v.Kind() != r.Kind() {
			broken = true
			return 0
		}
		return types.Compare(v, r)
	}
	below := func(p u128) bool { return compare(p) < 0 }
	atMost := func(p u128) bool { return compare(p) <= 0 }
	end := last.inc()
	// Op is an operator of flipped, and the default is '='.
	if b.Rising {
		switch b.Op {
		case syntax.OpLt:
			from, to = first, search(first, last, not(below))
		case syntax.OpLe:
			from, to = first, search(first, last, not(atMost))
		case syntax.OpGt:
			from, to = search(first, last, not(atMost)), end
		case syntax.OpGe:
			from, to = search(first, last, not(below)), end
		case syntax.OpEq, syntax.OpNe, syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
			syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex,
			syntax.OpField, syntax.OpProject:
			from, to = search(first, last, not(below)), search(first, last, not(atMost))
		}
	} else {
		switch b.Op {
		case syntax.OpLt:
			from, to = search(first, last, below), end
		case syntax.OpLe:
			from, to = search(first, last, atMost), end
		case syntax.OpGt:
			from, to = first, search(first, last, atMost)
		case syntax.OpGe:
			from, to = first, search(first, last, below)
		case syntax.OpEq, syntax.OpNe, syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
			syntax.OpDistinct, syntax.OpNotDistinct, syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex,
			syntax.OpField, syntax.OpProject:
			from, to = search(first, last, atMost), search(first, last, below)
		}
	}
	if broken {
		return u128{}, u128{}, false
	}
	return from, to, true
}

// not returns the negation of f.
func not(f func(u128) bool) func(u128) bool { return func(p u128) bool { return !f(p) } }

// search returns the first position p from lo up to hi for which f holds,
// or hi + 1 when f holds for none. f holds for each position after one for
// which it holds.
func search(lo, hi u128, f func(u128) bool) u128 {
	end := hi.inc()
	for lo.less(end) {
		mid := lo.mid(end)
		if f(mid) {
			end = mid
		} else {
			lo = mid.inc()
		}
	}
	return lo
}

// domain is the values of a type that a column can hold, but NULL, in their
// order: the value at each position from 0 up to last.
type domain struct {
	last  u128
	value func(u128) types.Value
}

// domainOf returns the domain of the type t of a column, and false for a
// type that an ArithBound does not bound.
func domainOf(t types.Type) (domain, bool) {
	vt := t.ValueType()
	// The other kinds have no arithmetic of + and - that an ArithBound bounds.
	switch vt.Kind() {
	case types.Int64:
		return domain{last: u128{lo: math.MaxUint64}, value: func(p u128) types.Value {
			return types.Int64Value(int64(p.lo ^ 1<<63))
		}}, true
	case types.Uint64:
		return domain{last: u128{lo: math.MaxUint64}, value: func(p u128) types.Value { return types.Uint64Value(p.lo) }}, true
	case types.Float64:
		lo, hi := orderedFloat(-math.MaxFloat64), orderedFloat(math.MaxFloat64)
		return domain{last: u128{lo: hi - lo}, value: func(p u128) types.Value {
			return types.Float64Value(floatOrdered(lo + p.lo))
		}}, true
	case types.Timestamp:
		first := int64(firstDay) * microsPerDay
		return domain{last: u128{lo: uint64(timeval.MaxTimestampMicros - first)}, value: func(p u128) types.Value {
			ts, _ := timeval.TimestampFromMicros(first + int64(p.lo))
			return types.TimestampValue(ts)
		}}, true
	case types.Date:
		return domain{last: u128{lo: uint64(lastDay - firstDay)}, value: func(p u128) types.Value {
			d, _ := timeval.DateFromDays(int64(firstDay) + int64(p.lo))
			return types.DateValue(d)
		}}, true
	case types.Interval:
		return domain{last: u128{lo: 2 * timeval.MaxIntervalMicros}, value: func(p u128) types.Value {
			iv, _ := timeval.IntervalFromMicros(int64(p.lo) - timeval.MaxIntervalMicros)
			return types.IntervalValue(iv)
		}}, true
	case types.Decimal:
		// The unscaled values of DECIMAL(p, s) are -(10^p - 1) up to 10^p - 1.
		top := pow10(vt.Precision()).dec()
		scale := vt.Scale()
		return domain{last: top.add(top), value: func(p u128) types.Value {
			// p - top as a 128-bit integer in two's complement.
			v := p.sub(top)
			d, _ := decimal.FromUnscaled(int64(v.hi), v.lo, scale)
			return types.DecimalValue(d)
		}}, true
	case types.Bool, types.String, types.Bytes, types.UUID, types.JSON,
		types.Array, types.Struct, types.Map, types.Nominal:
	}
	return domain{}, false
}

const microsPerDay = 86_400_000_000

// firstDay and lastDay are the days of 0001-01-01 and 9999-12-31 after
// 1970-01-01.
var firstDay, lastDay = civilDay(1, 1, 1), civilDay(9999, 12, 31)

func civilDay(y, m, d int64) int32 {
	day, err := timeval.DateFromCivil(y, m, d)
	if err != nil {
		panic("plan: the DATE " + err.Error()) // unreachable: called only with constant dates (1,1,1) and (9999,12,31) at init
	}
	return day.Days()
}

// orderedFloat returns the bits of the finite f as an unsigned integer in
// the order of the values, and floatOrdered the value back.
func orderedFloat(f float64) uint64 {
	b := math.Float64bits(f)
	if b>>63 == 1 {
		return ^b
	}
	return b | 1<<63
}

func floatOrdered(b uint64) float64 {
	if b>>63 == 1 {
		return math.Float64frombits(b &^ (1 << 63))
	}
	return math.Float64frombits(^b)
}

// u128 is an unsigned 128-bit integer: a position in a domain.
type u128 struct{ hi, lo uint64 }

func (a u128) less(b u128) bool { return a.hi < b.hi || a.hi == b.hi && a.lo < b.lo }

func (a u128) add(b u128) u128 {
	lo, c := bits.Add64(a.lo, b.lo, 0)
	hi, _ := bits.Add64(a.hi, b.hi, c)
	return u128{hi, lo}
}

func (a u128) sub(b u128) u128 {
	lo, c := bits.Sub64(a.lo, b.lo, 0)
	hi, _ := bits.Sub64(a.hi, b.hi, c)
	return u128{hi, lo}
}

func (a u128) inc() u128 { return a.add(u128{lo: 1}) }
func (a u128) dec() u128 { return a.sub(u128{lo: 1}) }

// mid returns the position halfway from a up to b, rounded down.
func (a u128) mid(b u128) u128 {
	d := b.sub(a)
	return a.add(u128{hi: d.hi >> 1, lo: d.lo>>1 | d.hi<<63})
}

// pow10 returns 10^n, for n up to 38.
func pow10(n int) u128 {
	p := u128{lo: 1}
	for range n {
		hi, lo := bits.Mul64(p.lo, 10)
		p = u128{hi: p.hi*10 + hi, lo: lo}
	}
	return p
}
