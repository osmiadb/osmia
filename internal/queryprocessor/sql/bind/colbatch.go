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
// top-level AND of the condition that no row can fail: comparisons, IN,
// BETWEEN, and IS NULL of a column with values that do not read the row,
// and AND, OR, and NOT of such terms. The terms are evaluated from left to
// right, and a term that is FALSE stops the evaluation of a row. So a row
// for which the batch terms are FALSE fails the condition without an
// evaluation of a later term, as the evaluation of the condition on the row
// does: the batch drops it, and no error of a later term is lost. A row for
// which they are TRUE or UNKNOWN goes on: the scan evaluates the whole
// condition on it when the condition has terms after the batch terms. A row
// for which they are UNKNOWN fails a condition of no other term.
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
// no row, and are not Volatile.
func CompileBatchFilter(cond *Expr, env *Env, projected func(slot int) bool) *BatchFilter {
	terms := []*Expr{cond}
	if cond.Form == FormAnd {
		terms = cond.Args
	}
	f := &BatchFilter{}
	for _, x := range terms {
		bt, ok := compileBatchTerm(x, env, projected)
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

// and sets a to the value of a AND b for the rows of sel: FALSE when one is
// FALSE, else not evaluated when one is not evaluated, else TRUE when both
// are TRUE, and UNKNOWN otherwise.
func and(a, b *batchTruth, sel colpart.Selection) {
	for _, row := range sel {
		i := int(row)
		f := a.f.Test(i) || b.f.Test(i)
		skip := !f && (a.skip.Test(i) || b.skip.Test(i))
		t := !f && !skip && a.t.Test(i) && b.t.Test(i)
		setTruth(a, i, t, f, skip)
	}
}

// or sets a to the value of a OR b for the rows of sel.
func or(a, b *batchTruth, sel colpart.Selection) {
	for _, row := range sel {
		i := int(row)
		t := a.t.Test(i) || b.t.Test(i)
		skip := !t && (a.skip.Test(i) || b.skip.Test(i))
		f := !t && !skip && a.f.Test(i) && b.f.Test(i)
		setTruth(a, i, t, f, skip)
	}
}

// setTruth sets the value of the row i of a.
func setTruth(a *batchTruth, i int, t, f, skip bool) {
	clear := func(s *colpart.Bitset) { s[i>>6] &^= 1 << (i & 63) }
	clear(&a.t)
	clear(&a.f)
	clear(&a.skip)
	switch {
	case t:
		a.t.Set(i)
	case f:
		a.f.Set(i)
	case skip:
		a.skip.Set(i)
	}
}

// compileBatchTerm returns the batch term of x, and false when x is no
// batch term.
func compileBatchTerm(x *Expr, env *Env, projected func(slot int) bool) (batchTerm, bool) {
	if form, args, ok := x.Negates(); ok {
		inner := &Expr{Form: form, Args: args}
		bt, ok := compileBatchTerm(inner, env, projected)
		return notTerm{bt}, ok
	}
	//exhaustive:ignore
	switch x.Form {
	case FormOptional:
		if env.Omitted.Omitted(x.Optional - 1) {
			return constTerm{true}, true
		}
		return compileBatchTerm(x.Args[0], env, projected)
	case FormAnd, FormOr:
		terms := make([]batchTerm, len(x.Args))
		for i, a := range x.Args {
			bt, ok := compileBatchTerm(a, env, projected)
			if !ok {
				return nil, false
			}
			terms[i] = bt
		}
		return logicTerm{or: x.Form == FormOr, terms: terms}, true
	case FormNot:
		bt, ok := compileBatchTerm(x.Args[0], env, projected)
		return notTerm{bt}, ok
	case FormIsNull:
		slot, ok := batchColumn(x.Args[0], projected)
		return nullTerm{slot: slot}, ok
	case FormCompare:
		op, ok := batchOps[x.Op]
		if !ok {
			return nil, false
		}
		col, val := x.Args[0], x.Args[1]
		if _, ok := batchColumn(col, projected); !ok {
			col, val, op = val, col, flippedOps[op]
		}
		slot, ok := batchColumn(col, projected)
		if !ok {
			return nil, false
		}
		v, ok := batchValue(val, col, env)
		if !ok {
			return nil, false
		}
		return compareTerm{slot: slot, op: op, v: v}, true
	case FormBetween:
		slot, ok := batchColumn(x.Args[0], projected)
		if !ok {
			return nil, false
		}
		lo, ok1 := batchValue(x.Args[1], x.Args[0], env)
		hi, ok2 := batchValue(x.Args[2], x.Args[0], env)
		if !ok1 || !ok2 {
			return nil, false
		}
		if lo.IsNull() || hi.IsNull() {
			return compareTerm{slot: slot, op: syntax.OpGe, v: types.Null()}, true
		}
		return logicTerm{terms: []batchTerm{compareTerm{slot: slot, op: syntax.OpGe, v: lo}, compareTerm{slot: slot, op: syntax.OpLe, v: hi}}}, true
	case FormIn:
		slot, ok := batchColumn(x.Args[0], projected)
		if !ok {
			return nil, false
		}
		terms := make([]batchTerm, 0, len(x.Args)-1)
		for _, a := range x.Args[1:] {
			v, ok := batchValue(a, x.Args[0], env)
			if !ok {
				return nil, false
			}
			terms = append(terms, compareTerm{slot: slot, op: syntax.OpEq, v: v})
		}
		return logicTerm{or: true, terms: terms}, true
	}
	return nil, false
}

// batchColumn returns the slot of x when x is a column of the row whose
// values a file can hold.
func batchColumn(x *Expr, projected func(slot int) bool) (int, bool) {
	if x.Slot < 0 || x.LinkCol != nil || x.Queries || x.Volatile || !projected(x.Slot) {
		return 0, false
	}
	return x.Slot, true
}

// batchValue returns the value of x, which reads no row, for a comparison
// with the column col: NULL, or a value of the kind of the values of col.
// It returns false when x reads the row, is Volatile, or fails.
func batchValue(x, col *Expr, env *Env) (types.Value, bool) {
	if !x.Deps.None() || x.Volatile || x.Queries {
		return types.Value{}, false
	}
	v, err := x.Eval(nil, env)
	if err != nil || !v.IsNull() && v.Kind() != col.typ.ValueType().Kind() {
		return types.Value{}, false
	}
	return v, true
}

// batchOps holds the comparisons that a batch term evaluates.
var batchOps = map[syntax.BinaryOp]syntax.BinaryOp{
	syntax.OpEq: syntax.OpEq, syntax.OpNe: syntax.OpNe,
	syntax.OpLt: syntax.OpLt, syntax.OpLe: syntax.OpLe,
	syntax.OpGt: syntax.OpGt, syntax.OpGe: syntax.OpGe,
}

// flippedOps holds the comparison of b with a for each comparison of a with
// b.
var flippedOps = map[syntax.BinaryOp]syntax.BinaryOp{
	syntax.OpEq: syntax.OpEq, syntax.OpNe: syntax.OpNe,
	syntax.OpLt: syntax.OpGt, syntax.OpLe: syntax.OpGe,
	syntax.OpGt: syntax.OpLt, syntax.OpGe: syntax.OpLe,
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
	for _, row := range sel {
		i := int(row)
		switch {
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
	//exhaustive:ignore
	switch op {
	case syntax.OpEq:
		return c == 0
	case syntax.OpNe:
		return c != 0
	case syntax.OpLt:
		return c < 0
	case syntax.OpLe:
		return c <= 0
	case syntax.OpGt:
		return c > 0
	case syntax.OpGe:
		return c >= 0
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
	//exhaustive:ignore
	switch v.Kind {
	case colpart.KindBool:
		if w.Kind() != types.Bool {
			return nil, false
		}
		x := w.AsBool()
		return func(i int) int { return boolCompare(v.Bools[i], x) }, true
	case colpart.KindInt64:
		var x int64
		//exhaustive:ignore
		switch w.Kind() {
		case types.Int64:
			x = w.AsInt64()
		case types.Timestamp:
			x = w.AsTimestamp().Micros()
		case types.Date:
			x = int64(w.AsDate().Days())
		case types.Interval:
			x = w.AsInterval().Micros()
		default:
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
		//exhaustive:ignore
		switch c.op {
		case syntax.OpEq:
			b.Lo, b.Hi, b.LoIncl, b.HiIncl = &v, &v, true, true
		case syntax.OpLt, syntax.OpLe:
			b.Hi, b.HiIncl = &v, c.op == syntax.OpLe
		case syntax.OpGt, syntax.OpGe:
			b.Lo, b.LoIncl = &v, c.op == syntax.OpGe
		default:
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
