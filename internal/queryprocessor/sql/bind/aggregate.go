package bind

import (
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
)

// aggregateKernel is the kernel of a signature of an aggregate function. It
// takes the call c after its check, and returns the accumulator specification
// of the aggregate over one group of rows.
type aggregateKernel func(c *call) (accumulatorSpec, error)

// accumulatorSpec holds an accumulator factory, whether its state keeps
// argument values, and how partial states merge.
type accumulatorSpec struct {
	start func() accumulator
	keeps bool
	merge mergeMode
}

// mergeableAccumulator is the closed set of concrete accumulator types whose
// partial states merge.
type mergeableAccumulator interface {
	accumulator
	*percentile | *counter | *exactSum | *fixedExtreme | *distinctSketch | *percentileSketch
}

// keptReport binds whether an accumulator keeps argument values to the byte
// count of those values so the two cannot disagree.
type keptReport interface {
	kept() (bytes int, keeps bool)
}

type noKeptValues struct{}

func (noKeptValues) kept() (int, bool) { return 0, false }

type keptByteCount int

func (n keptByteCount) kept() (int, bool) { return int(n), true }

type mergeMode interface {
	merger() (Merger, bool)
}

type unmergeable struct{}

func (unmergeable) merger() (Merger, bool) { return Merger{}, false }

type typedMerger[T mergeableAccumulator] struct {
	fn func(dst, src T) error
}

func (m typedMerger[T]) merger() (Merger, bool) {
	return Merger{merge: func(dst, src accumulator) error {
		return m.fn(dst.(T), src.(T))
	}}, true
}

func mergeableSpec[T mergeableAccumulator](start func() T, fn func(dst, src T) error) accumulatorSpec {
	_, keeps := start().kept().kept()
	return accumulatorSpec{
		start: func() accumulator { return start() },
		keeps: keeps,
		merge: typedMerger[T]{fn: fn},
	}
}

func unmergeableSpec[T accumulator](start func() T) accumulatorSpec {
	_, keeps := start().kept().kept()
	return accumulatorSpec{
		start: func() accumulator { return start() },
		keeps: keeps,
		merge: unmergeable{},
	}
}

// accumulator is the state of an aggregate function over one group of rows.
// The caller of add gives it the values that the function reads: the values
// of the argument that are not NULL, as each aggregate function with an
// argument ignores NULL, and once only each value for DISTINCT. A call with
// * has no argument, and add takes NULL for each row. A group without a
// value has the result that the form gives for no rows, functions.Form.Empty,
// and calls no method.
type accumulator interface {
	// add takes the value v of one row of the group.
	add(v types.Value, env *Env) error
	// result returns the value of the function over the values that add
	// took, of the type of the call, counting its work in env.
	result(env *Env) (types.Value, error)
	// kept reports whether the state keeps values of its argument and their
	// byte size.
	kept() keptReport
}

// aggregates holds the kernels of the signatures of the aggregate functions.
type aggregates struct{}

// aggregateKernels holds the kernel of each signature of the aggregate
// functions.
var aggregateKernels = functions.AggregateKernels[aggregateKernel](aggregates{})

// AggregateOp holds the runtime accumulator factory and properties of an
// aggregate function call without exposing its bound argument or filter *Expr.
type AggregateOp struct {
	// Distinct is true when the call takes each value of its argument once,
	// as count(DISTINCT x) does.
	Distinct bool
	// start makes the state of the call over one group.
	start func() accumulator
	// empty is the value of the call over a group in which it took no
	// value.
	empty types.Value
	// keeps reports whether the state keeps values of its argument.
	keeps bool
	// merge specifies whether and how partial states of the call merge.
	merge mergeMode
	// Optional is the 0-based OPTIONAL item that has the call, or None for a
	// call outside every item. A run that omits the item neither evaluates
	// the argument nor feeds the state.
	Optional opt.Val[OptionalID]
}

// Keeps reports whether the state of a keeps values of its argument, as
// min, max, and percentile do: State.KeptBytes returns their size.
func (a AggregateOp) Keeps() bool { return a.keeps }

// Mergeable reports whether the states of a over parts of the rows of a
// group combine via a Merger into its state over all of them, and the
// state over a part fails only when the state over all of them fails, and
// keeps no more bytes: for the calls without DISTINCT of count, sum and avg
// of an exact type, min and max of a type of account.FixedSize, percentile,
// approx_count_distinct, and approx_percentile. A sum of FLOAT64 over a part
// can overflow when the sum over all the rows does not, and the value that
// min or max keeps over a part can be larger than the value over all of them.
func (a AggregateOp) Mergeable() bool {
	_, ok := a.Merger()
	return ok
}

// Merger combines partial States produced by the same mergeable AggregateOp.
// Obtain a Merger from AggregateOp.Merger.
type Merger struct {
	merge func(dst, src accumulator) error
}

// Merge adds to dst the values that src, the state of the same Mergeable
// call over other rows of the group, took. dst then is the state of the
// call over the rows of both, and has the result that one state over them
// has. The state of min and max keeps the value of dst when the values of
// dst and src are equal. src is not used after.
func (m Merger) Merge(dst, src *State) error {
	if !src.took {
		return nil
	}
	dst.took = true
	return m.merge(dst.acc, src.acc)
}

// Merger returns the Merger for a when its states can merge across partial
// inputs, and false otherwise.
func (a AggregateOp) Merger() (Merger, bool) {
	if a.Distinct {
		return Merger{}, false
	}
	return a.merge.merger()
}

// Start returns the state of a over a group with no row.
func (a AggregateOp) Start() State {
	return State{acc: a.start(), empty: a.empty}
}

// Aggregate is a call of an aggregate function in a grouped query.
type Aggregate struct {
	AggregateOp
	// Arg is the argument of the call, which reads the row of FROM, or nil
	// for count(*).
	Arg *Expr
	// Filter is the condition of FILTER (WHERE ...), which reads the row of
	// FROM, or nil for a call without FILTER. A row for which it is not TRUE
	// neither evaluates Arg nor feeds the state.
	Filter *Expr
}

// State is the state of an aggregate over the rows of one group.
type State struct {
	acc   accumulator
	empty types.Value
	took  bool
}

// Add takes the value v of the argument of the call for a row of the
// group. The caller gives it each value that is not NULL, once only each
// value for DISTINCT, and NULL for each row for count(*).
func (s *State) Add(v types.Value, env *Env) error {
	s.took = true
	return s.acc.add(v, env)
}

// KeptBytes returns the size of the values of the argument that the state
// keeps, when its call Keeps and it took a value, and 0 otherwise:
// account.ValueMemorySize of the value that min or max keeps, 8 bytes for
// each value that percentile keeps, and the size of the sketch of
// approx_count_distinct and approx_percentile.
func (s *State) KeptBytes() int {
	if s.took {
		n, _ := s.acc.kept().kept()
		return n
	}
	return 0
}

// Result returns the value of the call over the values that Add took, or
// the value of the function for no rows when Add took none.
func (s *State) Result(env *Env) (types.Value, error) {
	if !s.took {
		return s.empty, nil
	}
	return s.acc.result(env)
}

// compileAggregate checks the call e of an aggregate function, whose form is
// form, in the scope sc. Its argument reads the row of FROM of the grouped
// query of sc, and the query takes the call as one of its aggregates. The
// expression of the call reads the value of the aggregate from the row of a
// group. The result is Nullable when the function returns NULL for no
// rows: a group can have no value that is not NULL.
//
// A call in a scope of no grouped query fails with INVALID_REQUEST: in
// WHERE, in ON, in GROUP BY, in the argument of another aggregate, and in a
// statement that is no query. So does a call whose argument and FILTER read
// the rows of the queries that enclose its query, and no row of its query.
// FILTER takes a condition, as WHERE does, and calls no aggregate function.
func (b callBinder) compileAggregate(form functions.Form, e *syntax.Call, sc *scope) (*Expr, error) {
	name := dberr.IdentOf(form.Function())
	g := sc.group
	if g == nil {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the aggregate function %s at the offset %d is in a place that takes none; an aggregate function is in the items of a SELECT, in HAVING, or in ORDER BY, and not in the argument of another", name, e.Pos()))
	}
	c, err := b.bindCall(form, e, g.rows)
	if err != nil {
		return nil, err
	}
	spec, err := aggregateKernels.Of(c.sig)(c)
	if err != nil {
		return nil, err
	}
	a := &Aggregate{AggregateOp: AggregateOp{
		Distinct: e.Distinct,
		start:    spec.start,
		keeps:    spec.keeps,
		merge:    spec.merge,
		Optional: b.s.ec.optional,
	}}
	var deps Deps
	if len(c.args) > 0 {
		a.Arg = c.args[0]
		deps = a.Arg.Deps
	}
	if e.Filter != nil {
		if a.Filter, err = exprBinder(b).condition(e.Filter, g.rows, "FILTER"); err != nil {
			return nil, err
		}
		deps = deps.and(a.Filter.Deps)
	}
	if deps.Items == 0 && deps.Outer {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the argument or FILTER of the aggregate function %s at the offset %d reads columns of a query that encloses its query, and no column of its query; the call aggregates the rows of its query, so write it in the query of the columns", name, e.Pos()))
	}
	typ := c.typ
	switch form.Empty() {
	case functions.EmptyResultZero:
		// count is the function with this result, and it returns INT64.
		a.empty = types.Int64Value(0)
	case functions.EmptyResultNull:
		if !typerule.IsNull(typ) && !typ.Nullable() {
			// The types of the results of sum and avg can be Nullable.
			typ, _ = types.NullableOf(typ)
		}
		a.empty = types.Null()
	}
	slot := len(g.query.Keys) + len(g.query.Aggregates)
	g.query.Aggregates = append(g.query.Aggregates, a)
	return column(slot, 0, "", dberr.Ident{}, typ), nil
}

// The kernels of the aggregate functions.

func (aggregates) CountStar(functions.Signature) aggregateKernel { return counting }
func (aggregates) CountAny(functions.Signature) aggregateKernel  { return counting }

func (aggregates) SumInt64(functions.Signature) aggregateKernel {
	return exactKernel(func(_ *call, s *exactSum) (types.Value, bool) {
		d, ok := s.sum.Total()
		hi, lo, fits := d.Unscaled(0)
		return types.Int64Value(int64(lo)), ok && fits && hi == int64(lo)>>63
	})
}

func (aggregates) SumUint64(functions.Signature) aggregateKernel {
	return exactKernel(func(_ *call, s *exactSum) (types.Value, bool) {
		d, ok := s.sum.Total()
		hi, lo, fits := d.Unscaled(0)
		return types.Uint64Value(lo), ok && fits && hi == 0
	})
}

func (aggregates) SumDecimal(functions.Signature) aggregateKernel {
	return exactKernel(func(c *call, s *exactSum) (types.Value, bool) {
		d, ok := s.sum.Total()
		return types.DecimalValue(d), ok && d.FitsIn(c.typ.Precision(), c.typ.Scale())
	})
}

func (aggregates) SumFloat64(functions.Signature) aggregateKernel { return floatKernel(false) }

func (aggregates) AvgInt64(functions.Signature) aggregateKernel   { return exactKernel(mean) }
func (aggregates) AvgUint64(functions.Signature) aggregateKernel  { return exactKernel(mean) }
func (aggregates) AvgDecimal(functions.Signature) aggregateKernel { return exactKernel(mean) }
func (aggregates) AvgFloat64(functions.Signature) aggregateKernel { return floatKernel(true) }

func (aggregates) PercentileInt64Float64Literal(functions.Signature) aggregateKernel {
	return percentileKernel(func(v types.Value) float64 { return numeric.Int64ToFloat64(v.AsInt64()) })
}

func (aggregates) PercentileUint64Float64Literal(functions.Signature) aggregateKernel {
	return percentileKernel(func(v types.Value) float64 { return numeric.Uint64ToFloat64(v.AsUint64()) })
}

func (aggregates) PercentileDecimalFloat64Literal(functions.Signature) aggregateKernel {
	return percentileKernel(func(v types.Value) float64 { return numeric.DecimalToFloat64(v.AsDecimal()) })
}

func (aggregates) PercentileFloat64Float64Literal(functions.Signature) aggregateKernel {
	return percentileKernel(types.Value.AsFloat64)
}

// percentileKernel returns the kernel of percentile(x, p), whose state keeps
// each value of x as the FLOAT64 that toFloat gives. The literal p, from 0
// to 1, is a constant, so a p out of that range fails at the check of the
// call, with VALUE_OUT_OF_RANGE.
func percentileKernel(toFloat func(types.Value) float64) aggregateKernel {
	return func(c *call) (accumulatorSpec, error) {
		p, err := quantileOf(c)
		if err != nil {
			return accumulatorSpec{}, err
		}
		return mergeableSpec(
			func() *percentile { return &percentile{p: p, toFloat: toFloat} },
			(*percentile).merge,
		), nil
	}
}

// quantileOf returns the quantile of the call c of percentile or
// approx_percentile: its literal argument 2. It fails with
// VALUE_OUT_OF_RANGE when the literal is out of the range 0 to 1.
func quantileOf(c *call) (float64, error) {
	v, _ := c.args[1].eval(nil, nil)
	p := v.AsFloat64()
	if !(0 <= p && p <= 1) {
		return 0, dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("the quantile of the function %s at the offset %d is out of the range 0.0 to 1.0", dberr.IdentOf(c.fn), c.written[1].Pos()))
	}
	return p, nil
}

// percentile is the state of percentile: every value that it took. Its
// result is percentile_cont of the SQL standard: the values in their order
// v[0] to v[n-1], at the position rn = p*(n-1) between v[lo] and v[hi], the
// integers next to rn. It is (1-f)*v[lo] + f*v[hi], where f = rn - lo, and
// v[lo] when the two values are equal. Each term is a part of a finite
// value, so neither overflows, also where v[hi] - v[lo] would, as from the
// least FLOAT64 to the largest.
type percentile struct {
	values  []float64
	p       float64
	toFloat func(types.Value) float64
}

func (s *percentile) add(v types.Value, _ *Env) error {
	s.values = append(s.values, s.toFloat(v))
	return nil
}

// The values of FLOAT64 have a total order: no NaN, and no -0.0. So the
// order of the values, and the result, do not depend on the order of the
// rows.
func (s *percentile) result(env *Env) (types.Value, error) {
	if err := sortFloats(s.values, env); err != nil {
		return types.Value{}, err
	}
	rn := s.p * float64(len(s.values)-1)
	lo, hi := math.Floor(rn), math.Ceil(rn)
	a, b := s.values[int(lo)], s.values[int(hi)]
	if a == b {
		return types.Float64Value(a), nil
	}
	f := rn - lo
	return types.Float64Value((1-f)*a + f*b), nil
}

// sortFloats sorts vs in ascending order in place without allocating extra
// memory, passing each sift step to env.Work.Pass so cancellation stops the
// sort promptly instead of running slices.Sort unchecked.
func sortFloats(vs []float64, env *Env) error {
	n := len(vs)
	for i := n/2 - 1; i >= 0; i-- {
		if err := env.Work.Pass(0); err != nil {
			return err
		}
		siftDown(vs, i, n)
	}
	for end := n - 1; end > 0; end-- {
		if err := env.Work.Pass(0); err != nil {
			return err
		}
		vs[0], vs[end] = vs[end], vs[0]
		siftDown(vs, 0, end)
	}
	return nil
}

func siftDown(vs []float64, root, n int) {
	for {
		child := 2*root + 1
		if child >= n {
			return
		}
		if child+1 < n && vs[child] < vs[child+1] {
			child++
		}
		if vs[root] >= vs[child] {
			return
		}
		vs[root], vs[child] = vs[child], vs[root]
		root = child
	}
}

// kept reports 8 bytes for each value that the state keeps.
func (s *percentile) kept() keptReport { return keptByteCount(8 * len(s.values)) }

func (s *percentile) merge(o *percentile) error {
	s.values = append(s.values, o.values...)
	return nil
}

func (aggregates) Min(functions.Signature) aggregateKernel { return extremeKernel(-1) }
func (aggregates) Max(functions.Signature) aggregateKernel { return extremeKernel(1) }

// counting is the kernel of count: it counts the values that it takes.
func counting(*call) (accumulatorSpec, error) {
	return mergeableSpec(func() *counter { return new(counter) }, (*counter).merge), nil
}

type counter struct{ n int64 }

func (s *counter) add(types.Value, *Env) error      { s.n++; return nil }
func (s *counter) result(*Env) (types.Value, error) { return types.Int64Value(s.n), nil }
func (*counter) kept() keptReport                   { return noKeptValues{} }
func (s *counter) merge(o *counter) error           { s.n += o.n; return nil }

// exactKernel returns the kernel of sum or avg of INT64, UINT64, or DECIMAL.
// Its state is the exact sum of the values and their number, so the result
// does not depend on the order of the rows, and a sum fails only when its
// result is out of the range of its type. out returns the result of the call
// c, and whether its type holds it.
func exactKernel(out func(c *call, s *exactSum) (types.Value, bool)) aggregateKernel {
	return func(c *call) (accumulatorSpec, error) {
		return mergeableSpec(
			func() *exactSum { return &exactSum{call: c, out: out} },
			(*exactSum).merge,
		), nil
	}
}

type exactSum struct {
	sum  decimal.Sum
	n    uint64
	call *call
	out  func(c *call, s *exactSum) (types.Value, bool)
}

func (s *exactSum) add(v types.Value, _ *Env) error {
	var d decimal.Decimal
	// The other kinds are not arguments of sum and avg.
	switch v.Kind() {
	case types.Int64:
		// An INT64 has fewer than 38 digits, which a Decimal holds.
		x := v.AsInt64()
		d, _ = decimal.FromUnscaled(x>>63, uint64(x), 0)
	case types.Uint64:
		d, _ = decimal.FromUnscaled(0, v.AsUint64(), 0)
	case types.Decimal:
		d = v.AsDecimal()
	case types.Bool, types.Float64, types.String, types.Bytes, types.UUID,
		types.Timestamp, types.Date, types.Interval, types.JSON,
		types.Array, types.Struct, types.Map, types.Nominal:
		panic(fmt.Sprintf("bind: non-decimal sum value kind %s", v.Kind())) // unreachable: exactKernel is registered only for INT64, UINT64, and DECIMAL
	}
	s.sum.Add(d)
	s.n++
	return nil
}

func (*exactSum) kept() keptReport { return noKeptValues{} }

func (s *exactSum) merge(o *exactSum) error {
	s.sum.Merge(o.sum)
	s.n += o.n
	return nil
}

func (s *exactSum) result(*Env) (types.Value, error) {
	v, ok := s.out(s.call, s)
	if !ok {
		return types.Value{}, opkernel.Site{What: dberr.Sprintf("the function %s", dberr.IdentOf(s.call.fn)), At: s.call.at, Typ: s.call.typ}.Err(opkernel.Outside)
	}
	return v, nil
}

// mean is the result of avg of INT64, UINT64, and DECIMAL: the mean at the
// scale of the type of the call, rounded half away from 0.
func mean(c *call, s *exactSum) (types.Value, bool) {
	d, ok := s.sum.Mean(s.n, c.typ.Scale())
	return types.DecimalValue(d), ok
}

// floatKernel returns the kernel of sum of FLOAT64, or of avg when avg is
// true. Its state is the sum of the values in FLOAT64, which depends on the
// order of the values by the rounding of each step. A sum that is out of
// the range of FLOAT64 fails, for avg too.
func floatKernel(avg bool) aggregateKernel {
	return func(c *call) (accumulatorSpec, error) {
		where := opkernel.Site{What: dberr.Sprintf("the function %s", dberr.IdentOf(c.fn)), At: c.at, Typ: c.typ}
		return unmergeableSpec(
			func() *floatSum { return &floatSum{avg: avg, where: where} },
		), nil
	}
}

type floatSum struct {
	sum   float64
	n     float64
	avg   bool
	where opkernel.Site
}

func (s *floatSum) add(v types.Value, _ *Env) error {
	s.sum += v.AsFloat64()
	s.n++
	// The values are finite, so the sum is infinite only when it overflows.
	if math.IsInf(s.sum, 0) {
		return s.where.Err(opkernel.Outside)
	}
	return nil
}

func (*floatSum) kept() keptReport { return noKeptValues{} }

func (s *floatSum) result(*Env) (types.Value, error) {
	if s.avg {
		return types.Float64Value(s.sum / s.n), nil
	}
	return types.Float64Value(s.sum), nil
}

// extremeKernel returns the kernel of min when want is -1, and of max when
// want is +1: its state is the first value of the values that it took for
// which types.Compare finds no value before it in the order of want. The
// state merges only for a type of account.FixedSize.
func extremeKernel(want int) aggregateKernel {
	return func(c *call) (accumulatorSpec, error) {
		if account.FixedSize(c.typ) {
			return mergeableSpec(
				func() *fixedExtreme { return &fixedExtreme{extreme{want: want}} },
				(*fixedExtreme).merge,
			), nil
		}
		return unmergeableSpec(
			func() *extreme { return &extreme{want: want} },
		), nil
	}
}

type extreme struct {
	v    types.Value
	want int
}

func (s *extreme) add(v types.Value, env *Env) error {
	if !s.v.IsNull() {
		if err := env.Step(v.Len() + s.v.Len()); err != nil {
			return err
		}
		if types.Compare(v, s.v) != s.want {
			return nil
		}
	}
	s.v = v
	return nil
}

func (s *extreme) result(*Env) (types.Value, error) { return s.v, nil }

func (s *extreme) kept() keptReport { return keptByteCount(account.ValueMemorySize(s.v)) }

// fixedExtreme is the state of min or max over the values of a type of
// account.FixedSize, which merges.
type fixedExtreme struct{ extreme }

// merge keeps the value of o when it is before the value of s in the order
// of want, or s has none.
func (s *fixedExtreme) merge(o *fixedExtreme) error {
	if s.v.IsNull() || types.Compare(o.v, s.v) == s.want {
		s.v = o.v
	}
	return nil
}
