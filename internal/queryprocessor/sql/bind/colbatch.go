package bind

import (
	"bytes"
	"cmp"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A columnar scan evaluates a part of the condition of a query on a batch
// of rows of a .cpart file at a time, on the values of a column, before it
// makes rows of them. The part is the run of the first terms of the
// top-level AND of the condition that no row can fail: comparisons, IS
// [NOT] DISTINCT FROM, IN, BETWEEN, and IS NULL of a column with values that
// do not read the row,
// and AND, OR, and NOT of such terms. The terms are evaluated from left to
// right, and a term that is FALSE stops the evaluation of a row. So a row
// for which the batch terms are FALSE fails the condition without an
// evaluation of a later term, as the evaluation of the condition on the row
// does: the batch drops it, and no error of a later term is lost. A row for
// which they are TRUE or UNKNOWN goes on: the scan evaluates the whole
// condition on it when the condition has terms after the batch terms. A row
// for which they are UNKNOWN fails a condition of no other term.
//
// The values of the first term can also read the row through its tenant
// column alone, in a scan of one tenant: they have one value for each row
// of the tenant, which the scan gives as fold. The scan evaluates them only
// when the tenant has a row, which reaches the first term, so that they
// read what the evaluation of the condition on its rows reads. So fold
// gives no value of an operand of AND or OR after the first: the
// evaluation of a row can stop before it.
//
// A batch term cannot evaluate a row whose value the file does not hold:
// a STRING value over the limit of the projection, or a column that the
// file does not have. Such a row goes on as UNKNOWN does, and the scan
// evaluates the whole condition on it.

// BatchColumns gives a batch term the values of the columns of a batch.
type BatchColumns interface {
	// Vec returns the values of the column at the slot slot of a row, or
	// false when the batch does not hold them.
	Vec(slot int) (*colpart.Vec, bool)
}

// BatchFilter is the part of a condition that a columnar scan evaluates on
// a batch of rows. Rest is true when the condition has terms after the
// batch terms.
type BatchFilter struct {
	terms []batchTerm
	Rest  bool
}

// batchTruth is the value of a batch term for the rows of a batch: the rows
// for which it is TRUE, those for which it is FALSE, and those that it did
// not evaluate. It is UNKNOWN for the other rows.
type batchTruth struct {
	t, f, skip colpart.Bitset
}

// batchTerm is a term that a columnar scan evaluates on a batch.
type batchTerm interface {
	// eval sets out to the value of the term for the rows of sel of b.
	eval(b BatchColumns, sel colpart.Selection, out *batchTruth)
}

// CompileBatchFilter returns the batch part of the condition cond of a
// query, which reads the columns of one table, in the environment env.
// projected reports whether a .cpart file can hold the values of the column
// at a slot of the row. It returns nil when the first term of cond is no
// batch term. The values of the terms are evaluated once, here: they read
// no row, and are not Volatile, or, in the first term, fold gives them, and
// false for an expression that it does not give. fold can be nil.
func CompileBatchFilter(cond EvalExpr, env *Env, projected func(slot int) bool, fold func(x EvalExpr) (types.Value, bool)) *BatchFilter {
	terms := andTerms(cond.expr)
	f := &BatchFilter{}
	for i, x := range terms {
		c := batchCompiler{env: env, projected: projected}
		if i == 0 {
			c.fold = fold
		}
		bt, ok := c.term(x)
		if !ok {
			f.Rest = true
			break
		}
		f.terms = append(f.terms, bt)
	}
	if len(f.terms) == 0 {
		return nil
	}
	return f
}

// Terms returns the number of the batch terms of f: the first terms of the
// top-level AND of its condition.
func (f *BatchFilter) Terms() int { return len(f.terms) }

// Apply narrows the Sel of a batch to the rows for which no batch term of f
// is FALSE, and returns, for each row that stays, whether the scan must
// evaluate the condition on it: the condition has terms after the batch
// terms, or the batch terms are not TRUE for the row. A row for which the
// batch terms are UNKNOWN goes when the condition has no other term.
func (f *BatchFilter) Apply(b BatchColumns, sel *colpart.Selection, eval *colpart.Bitset) {
	*eval = colpart.Bitset{}
	var all batchTruth
	for _, i := range *sel {
		all.t.Set(int(i))
	}
	for _, bt := range f.terms {
		var out batchTruth
		bt.eval(b, *sel, &out)
		and(&all, &out, *sel)
	}
	sel.Keep(func(row uint16) bool {
		i := int(row)
		switch {
		case all.f.Test(i):
			return false
		case all.t.Test(i):
			if f.Rest {
				eval.Set(i)
			}
			return true
		case all.skip.Test(i) || f.Rest:
			eval.Set(i)
			return true
		}
		return false
	})
}

// batchTruthState is the 4-valued truth state of one row in a batchTruth.
type batchTruthState uint8

const (
	truthUnknown batchTruthState = iota
	truthTrue
	truthFalse
	truthSkip
)

// and sets a to the value of a AND b for the rows of sel: FALSE when one is
// FALSE, else not evaluated when one is not evaluated, else TRUE when both
// are TRUE, and UNKNOWN otherwise.
func and(a, b *batchTruth, sel colpart.Selection) {
	for _, row := range sel {
		i := int(row)
		var state batchTruthState
		switch {
		case a.f.Test(i) || b.f.Test(i):
			state = truthFalse
		case a.skip.Test(i) || b.skip.Test(i):
			state = truthSkip
		case a.t.Test(i) && b.t.Test(i):
			state = truthTrue
		default:
			state = truthUnknown
		}
		setTruth(a, i, state)
	}
}

// or sets a to the value of a OR b for the rows of sel.
func or(a, b *batchTruth, sel colpart.Selection) {
	for _, row := range sel {
		i := int(row)
		var state batchTruthState
		switch {
		case a.t.Test(i) || b.t.Test(i):
			state = truthTrue
		case a.skip.Test(i) || b.skip.Test(i):
			state = truthSkip
		case a.f.Test(i) && b.f.Test(i):
			state = truthFalse
		default:
			state = truthUnknown
		}
		setTruth(a, i, state)
	}
}

// setTruth sets the value of the row i of a.
func setTruth(a *batchTruth, i int, state batchTruthState) {
	clear := func(s *colpart.Bitset) { s[i>>6] &^= 1 << (i & 63) }
	clear(&a.t)
	clear(&a.f)
	clear(&a.skip)
	switch state {
	case truthUnknown:
	case truthTrue:
		a.t.Set(i)
	case truthFalse:
		a.f.Set(i)
	case truthSkip:
		a.skip.Set(i)
	}
}

// batchCompiler compiles the batch terms of a term of a condition.
type batchCompiler struct {
	env       *Env
	projected func(slot int) bool
	fold      func(x EvalExpr) (types.Value, bool)
}

// term returns the batch term of x, and false when x is no batch term.
func (c batchCompiler) term(x *Expr) (batchTerm, bool) {
	env := c.env
	type res struct {
		t  batchTerm
		ok bool
	}
	logic := func(or bool, args []*Expr) res {
		terms := make([]batchTerm, len(args))
		for i, a := range args {
			if i == 1 {
				// The evaluation of a row stops at an operand that settles
				// the AND or the OR, so it may evaluate no operand after
				// the first on any row: fold does not give their values.
				c.fold = nil
			}
			bt, ok := c.term(a)
			if !ok {
				return res{}
			}
			terms[i] = bt
		}
		return res{logicTerm{or: or, terms: terms}, true}
	}
	r := MatchExprForm(x.Form(), ExprFormCases[res]{
		Negated: func(f NegatedForm) res {
			inner := MatchNegatableKind(f.Of, NegatableKindCases[res]{
				IsNull: func() res {
					t, ok := c.isNull(f.Args[0])
					return res{t, ok}
				},
				Between: func() res {
					t, ok := c.between(f.Args[0], f.Args[1], f.Args[2])
					return res{t, ok}
				},
				In: func() res {
					t, ok := c.inList(f.Args[0], f.Args[1:])
					return res{t, ok}
				},
			})
			return res{notTerm{inner.t}, inner.ok}
		},
		Optional: func(f OptionalForm) res {
			if env.Omitted.Omitted(f.Item) {
				return res{constTerm{true}, true}
			}
			t, ok := c.term(f.Cond)
			return res{t, ok}
		},
		And: func(f AndForm) res { return logic(false, f.Terms) },
		Or:  func(f OrForm) res { return logic(true, f.Terms) },
		Not: func(f NotForm) res {
			bt, ok := c.term(f.X)
			return res{notTerm{bt}, ok}
		},
		IsNull: func(f IsNullForm) res {
			t, ok := c.isNull(f.X)
			return res{t, ok}
		},
		Compare: func(f CompareForm) res {
			t, ok := c.compare(f.Op, f.Left, f.Right)
			return res{t, ok}
		},
		Between: func(f BetweenForm) res {
			t, ok := c.between(f.X, f.Low, f.High)
			return res{t, ok}
		},
		In: func(f InForm) res {
			t, ok := c.inList(f.X, f.List)
			return res{t, ok}
		},
		Other:        func(OtherForm) res { return res{} },
		Has:          func(HasForm) res { return res{} },
		TupleIn:      func(TupleInForm) res { return res{} },
		InQuery:      func(InQueryForm) res { return res{} },
		TupleInQuery: func(TupleInQueryForm) res { return res{} },
		Exists:       func(ExistsForm) res { return res{} },
		Subquery:     func(SubqueryForm) res { return res{} },
		Const:        func(ConstLeaf) res { return res{} },
		Param:        func(ParamLeaf) res { return res{} },
	})
	return r.t, r.ok
}

func (c batchCompiler) isNull(x *Expr) (nullTerm, bool) {
	slot, ok := batchColumn(x, c.projected)
	if !ok {
		return nullTerm{}, false
	}
	return nullTerm{slot: slot}, true
}

func (c batchCompiler) compare(op syntax.BinaryOp, col, val *Expr) (compareTerm, bool) {
	op, ok := batchOps[op]
	if !ok {
		return compareTerm{}, false
	}
	if _, ok := batchColumn(col, c.projected); !ok {
		col, val, op = val, col, flippedOps[op]
	}
	slot, ok := batchColumn(col, c.projected)
	if !ok {
		return compareTerm{}, false
	}
	v, ok := c.value(val, col)
	if !ok {
		return compareTerm{}, false
	}
	return compareTerm{slot: slot, op: op, v: v}, true
}

func (c batchCompiler) between(x, loExpr, hiExpr *Expr) (logicTerm, bool) {
	slot, ok := batchColumn(x, c.projected)
	if !ok {
		return logicTerm{}, false
	}
	lo, ok1 := c.value(loExpr, x)
	hi, ok2 := c.value(hiExpr, x)
	if !ok1 || !ok2 {
		return logicTerm{}, false
	}
	if lo.IsNull() || hi.IsNull() {
		return logicTerm{terms: []batchTerm{compareTerm{slot: slot, op: syntax.OpGe, v: types.Null()}}}, true
	}
	return logicTerm{terms: []batchTerm{compareTerm{slot: slot, op: syntax.OpGe, v: lo}, compareTerm{slot: slot, op: syntax.OpLe, v: hi}}}, true
}

func (c batchCompiler) inList(x *Expr, list []*Expr) (logicTerm, bool) {
	slot, ok := batchColumn(x, c.projected)
	if !ok {
		return logicTerm{}, false
	}
	terms := make([]batchTerm, 0, len(list))
	for _, a := range list {
		v, ok := c.value(a, x)
		if !ok {
			return logicTerm{}, false
		}
		terms = append(terms, compareTerm{slot: slot, op: syntax.OpEq, v: v})
	}
	return logicTerm{or: true, terms: terms}, true
}

// batchColumn returns the slot of x when x is a column of the row whose
// values a file can hold.
func batchColumn(x *Expr, projected func(slot int) bool) (int, bool) {
	slot, ok := x.LocalSlot()
	if !ok || x.Queries || x.Volatile || !projected(slot) {
		return 0, false
	}
	return slot, true
}

// value returns the value of x for a comparison with the column col: NULL,
// or a value of the kind of the values of col. x reads no row, or fold
// gives its value. It returns false when x reads the row otherwise, is
// Volatile, or fails.
func (c batchCompiler) value(x, col *Expr) (types.Value, bool) {
	var v types.Value
	switch {
	case x.Deps.None() && !x.Volatile && !x.Queries:
		var err error
		if v, err = x.Eval(nil, c.env); err != nil {
			return types.Value{}, false
		}
	case c.fold != nil:
		var ok bool
		if v, ok = c.fold(x.AsEval()); !ok {
			return types.Value{}, false
		}
	default:
		return types.Value{}, false
	}
	if !v.IsNull() && v.Kind() != col.typ.ValueType().Kind() {
		return types.Value{}, false
	}
	return v, true
}

// batchOps holds the comparisons that a batch term evaluates.
var batchOps = map[syntax.BinaryOp]syntax.BinaryOp{
	syntax.OpEq: syntax.OpEq, syntax.OpNe: syntax.OpNe,
	syntax.OpLt: syntax.OpLt, syntax.OpLe: syntax.OpLe,
	syntax.OpGt: syntax.OpGt, syntax.OpGe: syntax.OpGe,
	syntax.OpDistinct: syntax.OpDistinct, syntax.OpNotDistinct: syntax.OpNotDistinct,
}

// flippedOps holds the comparison of b with a for each comparison of a with
// b.
var flippedOps = map[syntax.BinaryOp]syntax.BinaryOp{
	syntax.OpEq: syntax.OpEq, syntax.OpNe: syntax.OpNe,
	syntax.OpLt: syntax.OpGt, syntax.OpLe: syntax.OpGe,
	syntax.OpGt: syntax.OpLt, syntax.OpGe: syntax.OpLe,
	syntax.OpDistinct: syntax.OpDistinct, syntax.OpNotDistinct: syntax.OpNotDistinct,
}

// constTerm is TRUE or FALSE for each row.
type constTerm struct{ v bool }

func (c constTerm) eval(_ BatchColumns, sel colpart.Selection, out *batchTruth) {
	for _, i := range sel {
		if c.v {
			out.t.Set(int(i))
		} else {
			out.f.Set(int(i))
		}
	}
}

// notTerm is NOT of a term.
type notTerm struct{ x batchTerm }

func (n notTerm) eval(b BatchColumns, sel colpart.Selection, out *batchTruth) {
	n.x.eval(b, sel, out)
	out.t, out.f = out.f, out.t
}

// logicTerm is AND, or OR, of terms.
type logicTerm struct {
	or    bool
	terms []batchTerm
}

func (l logicTerm) eval(b BatchColumns, sel colpart.Selection, out *batchTruth) {
	for k, x := range l.terms {
		if k == 0 {
			x.eval(b, sel, out)
			continue
		}
		var next batchTruth
		x.eval(b, sel, &next)
		if l.or {
			or(out, &next, sel)
		} else {
			and(out, &next, sel)
		}
	}
}

// nullTerm is IS NULL of a column.
type nullTerm struct{ slot int }

func (n nullTerm) eval(b BatchColumns, sel colpart.Selection, out *batchTruth) {
	v, ok := b.Vec(n.slot)
	for _, row := range sel {
		i := int(row)
		switch {
		case !ok:
			out.skip.Set(i)
		case v.Nulls.Test(i):
			out.t.Set(i)
		default:
			out.f.Set(i)
		}
	}
}

// compareTerm is a comparison of a column with a value.
type compareTerm struct {
	slot int
	op   syntax.BinaryOp
	v    types.Value
}

func (c compareTerm) eval(b BatchColumns, sel colpart.Selection, out *batchTruth) {
	v, ok := b.Vec(c.slot)
	if !ok {
		for _, i := range sel {
			out.skip.Set(int(i))
		}
		return
	}
	compare, ok := vecCompare(v, c.v)
	distinct := c.op == syntax.OpDistinct || c.op == syntax.OpNotDistinct
	for _, row := range sel {
		i := int(row)
		switch {
		case distinct && (c.v.IsNull() || v.Nulls.Test(i)):
			// IS [NOT] DISTINCT FROM is never UNKNOWN: NULL is the same as
			// NULL alone.
			if (c.v.IsNull() && v.Nulls.Test(i)) == (c.op == syntax.OpNotDistinct) {
				out.t.Set(i)
			} else {
				out.f.Set(i)
			}
		case c.v.IsNull() || v.Nulls.Test(i):
		case !ok || v.Kind == colpart.KindString && v.Oversized.Test(i):
			out.skip.Set(i)
		case holdsOp(c.op, compare(i)):
			out.t.Set(i)
		default:
			out.f.Set(i)
		}
	}
}

// holdsOp reports whether the comparison op holds for the result c of a
// comparison of its operands.
func holdsOp(op syntax.BinaryOp, c int) bool {
	switch op {
	case syntax.OpEq, syntax.OpNotDistinct:
		return c == 0
	case syntax.OpNe, syntax.OpDistinct:
		return c != 0
	case syntax.OpLt:
		return c < 0
	case syntax.OpLe:
		return c <= 0
	case syntax.OpGt:
		return c > 0
	case syntax.OpGe:
		return c >= 0
	case syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
		syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex, syntax.OpField, syntax.OpProject:
	}
	return false
}

// vecCompare returns the function that compares the value of a row of v,
// which is not NULL, with w, as types.Compare does, and false when it
// cannot compare them: w is NULL, or of another layout.
func vecCompare(v *colpart.Vec, w types.Value) (func(i int) int, bool) {
	if w.IsNull() {
		return nil, false
	}
	switch v.Kind {
	case colpart.KindInvalid:
		return nil, false
	case colpart.KindBool:
		if w.Kind() != types.Bool {
			return nil, false
		}
		x := w.AsBool()
		return func(i int) int { return boolCompare(v.Bools[i], x) }, true
	case colpart.KindInt64:
		var x int64
		switch w.Kind() {
		case types.Int64:
			x = w.AsInt64()
		case types.Timestamp:
			x = w.AsTimestamp().Micros()
		case types.Date:
			x = int64(w.AsDate().Days())
		case types.Interval:
			x = w.AsInterval().Micros()
		case types.Bool, types.Uint64, types.Decimal, types.Float64, types.String,
			types.Bytes, types.UUID, types.JSON, types.Array, types.Struct,
			types.Map, types.Nominal:
			return nil, false
		}
		return func(i int) int { return cmp.Compare(v.Int64s[i], x) }, true
	case colpart.KindUint64:
		if w.Kind() != types.Uint64 {
			return nil, false
		}
		x := w.AsUint64()
		return func(i int) int { return cmp.Compare(v.Uint64s[i], x) }, true
	case colpart.KindFloat64:
		if w.Kind() != types.Float64 {
			return nil, false
		}
		x := w.AsFloat64()
		return func(i int) int { return cmp.Compare(v.Float64s[i], x) }, true
	case colpart.KindBytes16:
		if w.Kind() != types.UUID {
			return nil, false
		}
		x := [16]byte(w.AsUUID())
		return func(i int) int { return bytes.Compare(v.Bytes16[i][:], x[:]) }, true
	case colpart.KindString:
		if w.Kind() != types.String {
			return nil, false
		}
		x := []byte(w.AsString())
		return func(i int) int { return bytes.Compare(v.Strings.At(i), x) }, true
	case colpart.KindDecimal:
		if w.Kind() != types.Decimal {
			return nil, false
		}
		d := w.AsDecimal()
		hi, lo, ok := d.Unscaled(int(v.Scale))
		if !ok {
			// The value has more digits after the point than the column.
			return nil, false
		}
		return func(i int) int { return compare128(v.Decimals[i], colpart.Decimal128{Hi: hi, Lo: lo}) }, true
	}
	return nil, false
}

// boolCompare compares a and b: false is before true.
func boolCompare(a, b bool) int {
	switch {
	case a == b:
		return 0
	case !a:
		return -1
	}
	return 1
}

// compare128 compares two signed 128-bit integers.
func compare128(a, b colpart.Decimal128) int {
	if c := cmp.Compare(a.Hi, b.Hi); c != 0 {
		return c
	}
	return cmp.Compare(a.Lo, b.Lo)
}

// BatchBound is a bound of the values of the column at a slot of the row
// that a batch term of the top-level AND keeps: Lo and Hi, or nil for no
// bound. A row whose value is out of the bound, and not NULL, fails the
// term.
type BatchBound struct {
	Slot           int
	Lo, Hi         *types.Value
	LoIncl, HiIncl bool
}

// Bounds returns the bounds of the values of the columns that the batch
// terms of the top-level AND of f keep.
func (f *BatchFilter) Bounds() []BatchBound {
	var out []BatchBound
	add := func(c compareTerm) {
		if c.v.IsNull() {
			return
		}
		v := c.v
		b := BatchBound{Slot: c.slot}
		switch c.op {
		case syntax.OpEq, syntax.OpNotDistinct:
			b.Lo, b.Hi, b.LoIncl, b.HiIncl = &v, &v, true, true
		case syntax.OpLt, syntax.OpLe:
			b.Hi, b.HiIncl = &v, c.op == syntax.OpLe
		case syntax.OpGt, syntax.OpGe:
			b.Lo, b.LoIncl = &v, c.op == syntax.OpGe
		case syntax.OpNe, syntax.OpDistinct, syntax.OpAdd, syntax.OpSub, syntax.OpMul, syntax.OpDiv, syntax.OpMod,
			syntax.OpJSON, syntax.OpJSONText, syntax.OpIndex, syntax.OpField, syntax.OpProject:
			return
		}
		out = append(out, b)
	}
	for _, bt := range f.terms {
		switch bt := bt.(type) {
		case compareTerm:
			add(bt)
		case logicTerm:
			if bt.or {
				continue
			}
			for _, x := range bt.terms {
				if c, ok := x.(compareTerm); ok {
					add(c)
				}
			}
		}
	}
	return out
}
