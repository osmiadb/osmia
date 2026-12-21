package bind

import (
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/sketch"
)

func (aggregates) ApproxCountDistinct(functions.Signature) aggregateKernel {
	return func(*call) (accumulatorSpec, error) {
		return newAccumulatorSpec(
			func() *distinctSketch { return new(distinctSketch) },
			true,
			typedMerger[*distinctSketch]{fn: (*distinctSketch).merge},
		), nil
	}
}

func (aggregates) ApproxPercentileInt64Float64Literal(functions.Signature) aggregateKernel {
	return approxPercentileKernel(func(v types.Value) float64 { return numeric.Int64ToFloat64(v.AsInt64()) })
}

func (aggregates) ApproxPercentileUint64Float64Literal(functions.Signature) aggregateKernel {
	return approxPercentileKernel(func(v types.Value) float64 { return numeric.Uint64ToFloat64(v.AsUint64()) })
}

func (aggregates) ApproxPercentileDecimalFloat64Literal(functions.Signature) aggregateKernel {
	return approxPercentileKernel(func(v types.Value) float64 { return numeric.DecimalToFloat64(v.AsDecimal()) })
}

func (aggregates) ApproxPercentileFloat64Float64Literal(functions.Signature) aggregateKernel {
	return approxPercentileKernel(types.Value.AsFloat64)
}

// distinctSketch is the state of approx_count_distinct: the HyperLogLog of
// the values that it took.
type distinctSketch struct{ h sketch.HLL }

// add hashes the canonical encoding of v, whose work grows with the size
// of v.
func (s *distinctSketch) add(v types.Value, env *Env) error {
	if err := env.Step(v.Len()); err != nil {
		return err
	}
	s.h.Add(v)
	return nil
}

func (s *distinctSketch) result() (types.Value, error) {
	return types.Int64Value(s.h.Estimate()), nil
}

func (s *distinctSketch) merge(o *distinctSketch) error {
	s.h.Merge(&o.h)
	return nil
}

func (s *distinctSketch) keptBytes() int { return s.h.KeptBytes() }

// approxPercentileKernel returns the kernel of approx_percentile(x, p),
// whose state is the histogram of each value of x as the FLOAT64 that
// toFloat gives. The literal p is checked as percentile checks it.
func approxPercentileKernel(toFloat func(types.Value) float64) aggregateKernel {
	return func(c *call) (accumulatorSpec, error) {
		p, err := quantileOf(c)
		if err != nil {
			return accumulatorSpec{}, err
		}
		return newAccumulatorSpec(
			func() *percentileSketch { return &percentileSketch{p: p, toFloat: toFloat, call: c} },
			true,
			typedMerger[*percentileSketch]{fn: (*percentileSketch).merge},
		), nil
	}
}

// percentileSketch is the state of approx_percentile: the histogram of the
// values that it took.
type percentileSketch struct {
	h       sketch.Percentile
	p       float64
	toFloat func(types.Value) float64
	call    *call
}

func (s *percentileSketch) add(v types.Value, _ *Env) error {
	if !s.h.Add(s.toFloat(v)) {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the argument of the function %s at the offset %d is NaN or an infinity, which has no quantile", dberr.IdentOf(s.call.fn), s.call.at))
	}
	return nil
}

func (s *percentileSketch) result() (types.Value, error) {
	return types.Float64Value(s.h.Quantile(s.p)), nil
}

func (s *percentileSketch) merge(o *percentileSketch) error {
	s.h.Merge(&o.h)
	return nil
}

func (s *percentileSketch) keptBytes() int { return s.h.KeptBytes() }
