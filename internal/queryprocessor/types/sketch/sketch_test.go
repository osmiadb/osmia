package sketch

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// splits are the numbers of the parts into which the tests split values,
// as a CROSS TENANT query splits its rows over the shards.
var splits = []int{1, 2, 4, 8}

// hllOfParts returns the HLL of the values hashes: split at random into n
// parts, each in its own sketch, and merged in a random order.
func hllOfParts(r *rand.Rand, hashes []uint64, n int) *HLL {
	parts := make([]HLL, n)
	for _, x := range hashes {
		parts[r.IntN(n)].AddHash(x)
	}
	var h HLL
	for _, i := range r.Perm(n) {
		h.Merge(&parts[i])
	}
	return &h
}

// percentileOfParts returns the Percentile of the values, as hllOfParts
// does for an HLL.
func percentileOfParts(t *testing.T, r *rand.Rand, values []float64, n int) *Percentile {
	t.Helper()
	parts := make([]Percentile, n)
	for _, f := range values {
		if !parts[r.IntN(n)].Add(f) {
			t.Fatalf("Add(%g) refused a finite value", f)
		}
	}
	var p Percentile
	for _, i := range r.Perm(n) {
		p.Merge(&parts[i])
	}
	return &p
}

// The sketch of 50,000 values in any order, split into 1, 2, 4, or 8 parts
// that merge in any order, has the state, the estimate, the quantiles, and
// the size of the sketch that took them one by one in their first order,
// bit for bit. The HLL passes from the sparse form to the dense form on the
// way.
func TestSketchesDoNotDependOnTheOrderOrTheSplit(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	hashes := make([]uint64, 50000)
	values := make([]float64, 50000)
	for i := range hashes {
		hashes[i] = r.Uint64() >> r.IntN(8)
		values[i] = math.Exp(r.NormFloat64()*2) * float64(1-2*r.IntN(2))
		if i%97 == 0 {
			values[i] = 0
		}
	}
	var wantH HLL
	var wantP Percentile
	for i := range hashes {
		wantH.AddHash(hashes[i])
		wantP.Add(values[i])
	}
	if wantH.Sparse() {
		t.Fatal("the sketch of 50,000 values is in the sparse form")
	}
	quantiles := []float64{0, 0.001, 0.1, 0.25, 0.5, 0.75, 0.9, 0.999, 1}
	for round := range 4 {
		r.Shuffle(len(hashes), func(i, j int) {
			hashes[i], hashes[j] = hashes[j], hashes[i]
			values[i], values[j] = values[j], values[i]
		})
		for _, n := range splits {
			h := hllOfParts(r, hashes, n)
			if !slices.Equal(h.dense, wantH.dense) || h.Estimate() != wantH.Estimate() || h.KeptBytes() != wantH.KeptBytes() {
				t.Fatalf("round %d: the HLL of %d parts has the estimate %d and %d bytes, want %d and %d", round, n, h.Estimate(), h.KeptBytes(), wantH.Estimate(), wantH.KeptBytes())
			}
			p := percentileOfParts(t, r, values, n)
			if !slices.Equal(p.buckets, wantP.buckets) || p.KeptBytes() != wantP.KeptBytes() {
				t.Fatalf("round %d: the Percentile of %d parts has %d bytes, want %d", round, n, p.KeptBytes(), wantP.KeptBytes())
			}
			for _, q := range quantiles {
				if got, want := p.Quantile(q), wantP.Quantile(q); math.Float64bits(got) != math.Float64bits(want) {
					t.Fatalf("round %d: the quantile %g of %d parts is %g, want %g", round, q, n, got, want)
				}
			}
		}
	}
}

// A small set of values stays in the sparse form for every split, with the
// tokens of the sketch that took them one by one.
func TestHLLSparseFormDoesNotDependOnTheSplit(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	hashes := make([]uint64, 1500)
	for i := range hashes {
		hashes[i] = r.Uint64()
	}
	var want HLL
	for _, x := range hashes {
		want.AddHash(x)
	}
	for _, n := range splits {
		h := hllOfParts(r, hashes, n)
		if !h.Sparse() || !slices.Equal(h.tokens, want.tokens) || h.Estimate() != want.Estimate() {
			t.Fatalf("the HLL of %d parts has other tokens or another estimate (%d, want %d)", n, h.Estimate(), want.Estimate())
		}
	}
}

// hashOfRegister returns a hash that hits the register reg with the rank
// rho.
func hashOfRegister(reg uint32, rho uint8) uint64 {
	x := uint64(reg) << (64 - Precision)
	if rho < rhoMax {
		x |= 1 << (64 - Precision - int(rho))
	}
	return x
}

// The sketch stays sparse while 2,048 registers have values, and counts 64
// bytes and 4 bytes for each, whatever the ranks and the repeats. The
// 2,049th register makes it dense, of 16,448 bytes, by Add and by Merge
// alike, and the estimate does not change with the form.
func TestHLLTakesTheDenseFormAtTheRegister2049(t *testing.T) {
	var h HLL
	for reg := range uint32(MaxSparseTokens) {
		h.AddHash(hashOfRegister(reg*3, 1))
		h.AddHash(hashOfRegister(reg*3, uint8(1+reg%rhoMax)))
		h.AddHash(hashOfRegister(reg*3, 1))
	}
	if !h.Sparse() || h.KeptBytes() != 64+4*2048 || h.KeptBytes() != 8256 {
		t.Fatalf("the sketch of 2,048 registers is sparse: %t, with %d bytes, want true and 8256", h.Sparse(), h.KeptBytes())
	}
	before := h.Estimate()
	var asDense HLL
	asDense.Merge(&h)
	asDense.toDense()
	if asDense.Estimate() != before {
		t.Fatalf("the dense form of the same registers estimates %d, the sparse form %d", asDense.Estimate(), before)
	}
	added := h
	added.tokens = slices.Clone(h.tokens)
	added.AddHash(hashOfRegister(1, 7))
	if added.Sparse() || added.KeptBytes() != DenseBytes || DenseBytes != 16448 {
		t.Fatalf("the sketch of 2,049 registers is sparse: %t, with %d bytes, want false and 16448", added.Sparse(), added.KeptBytes())
	}
	var one HLL
	one.AddHash(hashOfRegister(1, 7))
	merged := h
	merged.tokens = slices.Clone(h.tokens)
	merged.Merge(&one)
	if merged.Sparse() || !slices.Equal(merged.dense, added.dense) {
		t.Fatal("the merge of 2,048 and 1 registers is not the dense sketch that Add makes")
	}
}

// The estimate of no value is 0, of one value 1, and of n values within 4
// standard errors of n, for n from 10 to 1,000,000.
func TestHLLEstimate(t *testing.T) {
	var h HLL
	if got := h.Estimate(); got != 0 {
		t.Fatalf("the estimate of no value is %d", got)
	}
	h.Add(types.Int64Value(42))
	h.Add(types.Int64Value(42))
	if got := h.Estimate(); got != 1 {
		t.Fatalf("the estimate of one value is %d", got)
	}
	for _, n := range []int{10, 100, 1000, 10000, 100000, 1000000} {
		var h HLL
		for i := range n {
			h.Add(types.Int64Value(int64(i) * 7919))
		}
		got := float64(h.Estimate())
		if rel := math.Abs(got-float64(n)) / float64(n); rel > 4*0.0081 {
			t.Errorf("the estimate of %d values is %g, off by %.2f%%", n, got, 100*rel)
		}
	}
}

// The estimate grows with the ranks of the registers up to math.MaxInt64,
// and never wraps to a negative number: with each register at the rank 50
// or 51, the estimate is over math.MaxInt64.
func TestHLLEstimateOfTheHighestRanks(t *testing.T) {
	last := int64(0)
	for rho := uint8(rhoMax - 4); rho <= rhoMax; rho++ {
		var h HLL
		for reg := range uint32(Registers) {
			h.AddHash(hashOfRegister(reg, rho))
		}
		got := h.Estimate()
		if got < last || rho >= rhoMax-1 && got != math.MaxInt64 {
			t.Fatalf("the estimate with each register at the rank %d is %d, after %d", rho, got, last)
		}
		last = got
	}
}

// mustDecimal returns the DECIMAL value of the text s.
func mustDecimal(t *testing.T, s string) types.Value {
	t.Helper()
	d, err := decimal.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return types.DecimalValue(d)
}

// mustJSON returns the JSON value of the text s.
func mustJSON(t *testing.T, s string) types.Value {
	t.Helper()
	form, err := jsonvalue.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return types.JSONValue(form)
}

// mustMap returns the Map of the keys and the values, in their order.
func mustMap(t *testing.T, keys, values []types.Value) types.Value {
	t.Helper()
	m, err := types.MapValue(keys, values)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// Values that = finds equal have one canonical encoding, so an HLL counts
// them as one value.
func TestCanonicalEncodingOfEqualValues(t *testing.T) {
	i := types.Int64Value
	s := types.StringValue
	for _, c := range []struct {
		name string
		a, b types.Value
	}{
		{"DECIMAL", mustDecimal(t, "42.5"), mustDecimal(t, "42.5000")},
		{"DECIMAL 0", mustDecimal(t, "-0.00"), mustDecimal(t, "0")},
		{"JSON", mustJSON(t, `{"a":1.50,"b":2}`), mustJSON(t, `{"b":2.0,"a":1.5}`)},
		{"FLOAT64", types.Float64Value(math.Copysign(0, -1)), types.Float64Value(0)},
		{"Map", mustMap(t, []types.Value{s("b"), s("a")}, []types.Value{i(2), i(1)}), mustMap(t, []types.Value{s("a"), s("b")}, []types.Value{i(1), i(2)})},
		{"Array", types.ArrayValue([]types.Value{mustDecimal(t, "1.10")}), types.ArrayValue([]types.Value{mustDecimal(t, "1.1")})},
		{"Struct", types.StructValue([]types.Value{types.Null(), mustJSON(t, `[1.0]`)}), types.StructValue([]types.Value{types.Null(), mustJSON(t, `[1]`)})},
	} {
		if string(AppendCanonicalValue(nil, c.a)) != string(AppendCanonicalValue(nil, c.b)) {
			t.Errorf("%s: two equal values have different encodings", c.name)
		}
		var h HLL
		h.Add(c.a)
		h.Add(c.b)
		if got := h.Estimate(); got != 1 {
			t.Errorf("%s: the estimate of two equal values is %d", c.name, got)
		}
	}
}

// Two values of one type have the same canonical encoding exactly when
// types.Equal finds them equal, for values of random types at the edges of
// their ranges.
func TestCanonicalEncodingAgreesWithEqual(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	for range 2000 {
		typ := typestest.Type(r, 2)
		values := make([]types.Value, 8)
		for i := range values {
			values[i] = typestest.Value(r, typ)
		}
		for _, a := range values {
			for _, b := range values {
				same := string(AppendCanonicalValue(nil, a)) == string(AppendCanonicalValue(nil, b))
				if same != types.Equal(a, b) {
					t.Fatalf("two values of %s: equal encodings %t, Equal %t", typ, same, types.Equal(a, b))
				}
			}
		}
	}
}

// The buckets keep the order of the values, from the least FLOAT64 to the
// largest, within [-MaxBucket, MaxBucket]. 0 has its own bucket, apart from
// the least subnormal values.
func TestBucketOfKeepsTheOrder(t *testing.T) {
	edges := []float64{-math.MaxFloat64, -1e300, -2, -1.5, -1, -math.SmallestNonzeroFloat64, 0, math.SmallestNonzeroFloat64, 1e-310, 0x1p-1022, 1, 1.0156249, 1.015625, 2, 1e300, math.MaxFloat64}
	r := rand.New(rand.NewPCG(7, 8))
	for range 10000 {
		f := math.Float64frombits(r.Uint64())
		if !math.IsNaN(f) && !math.IsInf(f, 0) {
			edges = append(edges, f)
		}
	}
	slices.Sort(edges)
	for i, f := range edges {
		id := BucketOf(f)
		if id < -MaxBucket || id > MaxBucket {
			t.Fatalf("BucketOf(%g) = %d, out of the range", f, id)
		}
		if i > 0 && BucketOf(edges[i-1]) > id {
			t.Fatalf("BucketOf(%g) = %d, before BucketOf(%g) = %d", f, id, edges[i-1], BucketOf(edges[i-1]))
		}
		if (id == 0) != (f == 0) {
			t.Fatalf("BucketOf(%g) = %d", f, id)
		}
	}
	if BucketOf(math.MaxFloat64) != 131008 || BucketOf(-math.MaxFloat64) != -131008 || BucketOf(math.SmallestNonzeroFloat64) != 1 {
		t.Fatal("the buckets of the largest and the least values moved")
	}
	if BucketOf(1) != 1+1023<<6 || BucketOf(1.015625) != 2+1023<<6 || BucketOf(1.0156249) != 1+1023<<6 {
		t.Fatal("the buckets of 1 do not have the width 1/64")
	}
}

// The midpoint of a bucket is in the bucket, also for the subnormal values
// and the largest values, where the end of the bucket is not a FLOAT64.
func TestMidpointIsInItsBucket(t *testing.T) {
	ids := []int32{1, 2, 64, 65, 1 + 1023<<6, MaxBucket - 63, 131008, -1, -131008}
	r := rand.New(rand.NewPCG(9, 10))
	for range 10000 {
		ids = append(ids, int32(r.IntN(2*131008+1))-131008)
	}
	for _, id := range ids {
		if id == 0 || id > 131008 || id < -131008 {
			continue
		}
		mid := midpoint(id)
		if math.IsInf(mid, 0) || BucketOf(mid) != id {
			t.Fatalf("the midpoint %g of the bucket %d is in the bucket %d", mid, id, BucketOf(mid))
		}
	}
}

// A quantile is the exact minimum for 0, the exact maximum for 1, and the
// one value of a sketch whose values are equal. Other quantiles are within
// the minimum and the maximum. NaN and the infinities have no bucket.
func TestPercentileQuantiles(t *testing.T) {
	var p Percentile
	if p.KeptBytes() != 0 {
		t.Fatalf("an empty Percentile keeps %d bytes", p.KeptBytes())
	}
	for _, f := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if p.Add(f) || p.Total() != 0 {
			t.Fatalf("Add(%g) took the value", f)
		}
	}
	for _, f := range []float64{3.3, 3.3, 3.3} {
		p.Add(f)
	}
	for _, q := range []float64{0, 0.3, 0.5, 1} {
		if got := p.Quantile(q); got != 3.3 {
			t.Fatalf("the quantile %g of 3.3 alone is %g", q, got)
		}
	}
	p.Add(1.01)
	p.Add(1000.123)
	p.Add(math.Copysign(0, -1))
	if got := p.Quantile(0); got != 0 || math.Signbit(got) {
		t.Fatalf("the quantile 0 is %g, want 0", got)
	}
	if got := p.Quantile(1); got != 1000.123 {
		t.Fatalf("the quantile 1 is %g, want 1000.123", got)
	}
	if got := p.KeptBytes(); got != 96+12*4 {
		t.Fatalf("the Percentile of 4 buckets keeps %d bytes, want %d", got, 96+12*4)
	}
	var q Percentile
	q.Add(1.01)
	q.Add(1.011)
	if got := q.Quantile(0.5); got < 1.01 || got > 1.011 {
		t.Fatalf("the quantile 0.5 of 1.01 and 1.011 is %g, outside them", got)
	}
}

// The quantiles of a log-normal distribution of 100,000 values are within
// 2.5% of the exact quantiles, as percentile computes them.
func TestPercentileAccuracy(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	values := make([]float64, 100000)
	var p Percentile
	for i := range values {
		values[i] = math.Exp(3 + r.NormFloat64())
		p.Add(values[i])
	}
	slices.Sort(values)
	for _, q := range []float64{0.01, 0.1, 0.5, 0.9, 0.99, 0.999} {
		want := values[int(q*float64(len(values)-1))]
		got := p.Quantile(q)
		if rel := math.Abs(got-want) / want; rel > 0.025 {
			t.Errorf("the quantile %g is %g, want %g, off by %.2f%%", q, got, want, 100*rel)
		}
	}
}
