package bind

import (
	"errors"
	"math"
	"math/big"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The tests of the aggregate functions compare the results of sum and avg
// with the exact values that math/big computes, which is another
// implementation of the arithmetic.

// aggregatesOf returns the aggregates of the SELECT sql of the table t (id
// INT64, c typ).
func aggregatesOf(t *testing.T, typ, sql string) []*Aggregate {
	t.Helper()
	var n int
	cat := oneTable{t: tableOf(t, [][2]string{{"id", "INT64"}, {"c", typ}}), reads: &n}
	return selectIn(t, sql, cat).Aggregates
}

// over returns the result of a over the values vs, which it takes as the
// grouping code gives them: the values that are not NULL.
func over(t *testing.T, a *Aggregate, vs []types.Value) (types.Value, error) {
	t.Helper()
	s := a.Start()
	env := &Env{Work: unlimited{}}
	for _, v := range vs {
		if v.IsNull() {
			continue
		}
		if err := s.Add(v, env); err != nil {
			return types.Value{}, err
		}
	}
	return s.Result(env)
}

// ratOf returns the exact value of the DECIMAL, INT64, or UINT64 v.
func ratOf(t *testing.T, v types.Value) *big.Rat {
	t.Helper()
	var text string
	switch v.Kind() {
	case types.Int64:
		text = strconv.FormatInt(v.AsInt64(), 10)
	case types.Uint64:
		text = strconv.FormatUint(v.AsUint64(), 10)
	case types.Decimal:
		text = v.AsDecimal().Format(v.AsDecimal().Scale())
	case types.Bool, types.Float64, types.String, types.Bytes, types.UUID,
		types.Timestamp, types.Date, types.Interval, types.JSON,
		types.Array, types.Struct, types.Map, types.Nominal:
		panic("bind: unexpected aggregate test value kind " + v.Kind().String())
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		t.Fatalf("the text %q is no number", text)
	}
	return r
}

// roundAway returns v rounded to s digits after the point, with a value
// halfway between two such numbers rounded away from 0.
func roundAway(v *big.Rat, s int) *big.Rat {
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(s)), nil)
	x := new(big.Rat).Mul(new(big.Rat).Abs(v), new(big.Rat).SetInt(scale))
	q, r := new(big.Int).QuoRem(x.Num(), x.Denom(), new(big.Int))
	if new(big.Int).Mul(r, big.NewInt(2)).Cmp(x.Denom()) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	out := new(big.Rat).SetFrac(q, scale)
	if v.Sign() < 0 {
		out.Neg(out)
	}
	return out
}

// below reports whether |v| times 10^s is less than limit.
func below(v *big.Rat, s int, limit *big.Int) bool {
	x := new(big.Rat).Mul(new(big.Rat).Abs(v), new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(s)), nil)))
	return x.Cmp(new(big.Rat).SetInt(limit)) < 0
}

// tenTo38 is 10^38: a DECIMAL(38, s) holds the values v with |v| times 10^s
// less than it.
var tenTo38 = new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil)

// checkAgainst fails the test when the result got, err of what is not the
// value want when fits is true, or VALUE_OUT_OF_RANGE when it is false.
func checkAgainst(t *testing.T, what string, got types.Value, err error, want *big.Rat, fits bool) {
	t.Helper()
	switch {
	case !fits && reasonOf(err) != reasons.ValueOutOfRange:
		t.Errorf("%s = %v, want VALUE_OUT_OF_RANGE for %s", what, err, want.RatString())
	case fits && err != nil:
		t.Errorf("%s = %v, want %s", what, err, want.RatString())
	case fits && ratOf(t, got).Cmp(want) != 0:
		t.Errorf("%s = %s, want %s", what, ratOf(t, got).RatString(), want.RatString())
	}
}

// decimalText returns the text of a value of DECIMAL(p, s). A quarter of
// the values have every digit 9, so that sums often pass 38 digits.
func decimalText(r *rand.Rand, p, s int) string {
	digits := func(n int) string {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte('0' + r.IntN(10))
		}
		return string(b)
	}
	whole, frac := digits(r.IntN(p-s+1)), digits(r.IntN(s+1))
	if r.IntN(4) == 0 {
		whole, frac = strings.Repeat("9", p-s), strings.Repeat("9", s)
	}
	sign := ""
	if r.IntN(3) == 0 {
		sign = "-"
	}
	return sign + "0" + whole + "." + frac + "0"
}

// sum and avg of generated values of DECIMAL(p, s), with NULLs among them,
// are the exact sum, of the type DECIMAL(38, s), and the mean rounded half
// away from 0 at the scale max(s, 9), of the type DECIMAL(38, max(s, 9)).
// A result that its type does not hold fails with VALUE_OUT_OF_RANGE.
func TestSumAndAvgOfDecimalAgreeWithMathBig(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 300 {
		p := 1 + r.IntN(decimal.MaxDigits)
		s := r.IntN(p + 1)
		typ := "DECIMAL(" + strconv.Itoa(p) + ", " + strconv.Itoa(s) + ")"
		aggs := aggregatesOf(t, typ, "SELECT sum(c) AS s, avg(c) AS a FROM t")
		vs := make([]types.Value, 1+r.IntN(100))
		sum, n := new(big.Rat), 0
		for i := range vs {
			if r.IntN(10) == 0 {
				vs[i] = types.Null()
				continue
			}
			text := decimalText(r, p, s)
			d, err := decimal.Parse(text)
			if err != nil {
				t.Fatal(err)
			}
			vs[i] = types.DecimalValue(d)
			x, _ := new(big.Rat).SetString(text)
			sum.Add(sum, x)
			n++
		}
		got, err := over(t, aggs[0], vs)
		what := "sum of " + strconv.Itoa(n) + " values of " + typ
		if n == 0 {
			if err != nil || !got.IsNull() {
				t.Errorf("%s = %v, %v, want NULL", what, got, err)
			}
			continue
		}
		checkAgainst(t, what, got, err, sum, below(sum, s, tenTo38))
		scale := max(s, 9)
		mean := roundAway(new(big.Rat).Quo(sum, big.NewRat(int64(n), 1)), scale)
		got, err = over(t, aggs[1], vs)
		checkAgainst(t, "avg of "+strconv.Itoa(n)+" values of "+typ, got, err, mean, below(mean, scale, tenTo38))
	}
}

// sum of INT64 and of UINT64 is the exact sum when its type holds it, also
// when a sum before the last value does not, and fails with
// VALUE_OUT_OF_RANGE otherwise. avg is the exact mean rounded half away
// from 0 at the scale 9.
func TestSumAndAvgOfIntegersAgreeWithMathBig(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	limits := map[string][2]*big.Int{
		"INT64":  {big.NewInt(math.MinInt64), big.NewInt(math.MaxInt64)},
		"UINT64": {big.NewInt(0), new(big.Int).SetUint64(math.MaxUint64)},
	}
	for typ, limit := range limits {
		aggs := aggregatesOf(t, typ, "SELECT sum(c) AS s, avg(c) AS a FROM t")
		for range 500 {
			vs := make([]types.Value, 1+r.IntN(8))
			sum := new(big.Rat)
			for i := range vs {
				var x *big.Int
				switch typ {
				case "INT64":
					v := r.Int64() >> (r.IntN(2) * r.IntN(64))
					if r.IntN(2) == 0 {
						v = -v
					}
					vs[i], x = types.Int64Value(v), big.NewInt(v)
				default:
					v := r.Uint64() >> (r.IntN(2) * r.IntN(64))
					vs[i], x = types.Uint64Value(v), new(big.Int).SetUint64(v)
				}
				sum.Add(sum, new(big.Rat).SetInt(x))
			}
			what := typ + " sum of " + strconv.Itoa(len(vs)) + " values"
			got, err := over(t, aggs[0], vs)
			fits := sum.Cmp(new(big.Rat).SetInt(limit[0])) >= 0 && sum.Cmp(new(big.Rat).SetInt(limit[1])) <= 0
			checkAgainst(t, what, got, err, sum, fits)
			got, err = over(t, aggs[1], vs)
			mean := roundAway(new(big.Rat).Quo(sum, big.NewRat(int64(len(vs)), 1)), 9)
			checkAgainst(t, typ+" avg of "+strconv.Itoa(len(vs))+" values", got, err, mean, true)
		}
	}
}

// sum of FLOAT64 adds in FLOAT64, and fails with VALUE_OUT_OF_RANGE when
// the sum overflows, for avg too; avg divides the sum by the number of the
// values. min and max take the first of the least and the greatest values,
// count counts the values, and count(*) each row. A call that took no value
// has the result of the function for no rows.
func TestTheAggregateFunctionsOfOtherTypes(t *testing.T) {
	f := types.Float64Value
	aggs := aggregatesOf(t, "FLOAT64", "SELECT sum(c) AS s, avg(c) AS a, min(c) AS lo, max(c) AS hi, count(c) AS n, count(*) AS r FROM t")
	vs := []types.Value{f(1.5), types.Null(), f(-4), f(0.25)}
	for i, want := range []types.Value{f(-2.25), f(-0.75), f(-4), f(1.5), types.Int64Value(3), types.Int64Value(4)} {
		in := vs
		if i == 5 {
			// count(*) takes NULL for each row.
			in = []types.Value{types.Null(), types.Null(), types.Null(), types.Null()}
			s := aggs[i].Start()
			for _, v := range in {
				if err := s.Add(v, &Env{Work: unlimited{}}); err != nil {
					t.Fatal(err)
				}
			}
			if got, err := s.Result(&Env{Work: unlimited{}}); err != nil || !types.Equal(got, want) {
				t.Errorf("count(*) of 4 rows = %v, %v, want 4", got, err)
			}
			continue
		}
		if got, err := over(t, aggs[i], in); err != nil || !types.Equal(got, want) {
			t.Errorf("the aggregate %d of FLOAT64 = %v, %v, want %v", i, got, err, want)
		}
	}
	for i := range 2 {
		if _, err := over(t, aggs[i], []types.Value{f(math.MaxFloat64), f(math.MaxFloat64), f(-math.MaxFloat64)}); reasonOf(err) != reasons.ValueOutOfRange {
			t.Errorf("the aggregate %d of FLOAT64 values over the range = %v, want VALUE_OUT_OF_RANGE", i, err)
		}
	}
	for i, want := range []types.Value{types.Null(), types.Null(), types.Null(), types.Null(), types.Int64Value(0), types.Int64Value(0)} {
		st := aggs[i].Start()
		if got, err := st.Result(&Env{Work: unlimited{}}); err != nil || !types.Equal(got, want) {
			t.Errorf("the aggregate %d of no value = %v, %v, want %v", i, got, err, want)
		}
	}
	str := types.StringValue
	aggs = aggregatesOf(t, "STRING", "SELECT min(c) AS lo, max(c) AS hi FROM t")
	words := []types.Value{str("pear"), str("apple"), types.Null(), str("zoo"), str("apple")}
	for i, want := range []types.Value{str("apple"), str("zoo")} {
		if got, err := over(t, aggs[i], words); err != nil || !types.Equal(got, want) {
			t.Errorf("the aggregate %d of STRING = %v, %v, want %v", i, got, err, want)
		}
	}
	// A comparison of long values counts its work, so an account that
	// stops the statement stops min.
	long := str(strings.Repeat("a", 2*smallStep))
	s := aggs[0].Start()
	w := &stopAt{at: 1}
	if err := s.Add(long, &Env{Work: w}); err != nil {
		t.Fatal(err)
	}
	if err := s.Add(long, &Env{Work: w}); !errors.Is(err, errStopped) {
		t.Errorf("min of long values in a stopped statement = %v, want the error of the account", err)
	}
}

// percentile of generated values is percentile_cont of the SQL standard:
// at the position rn = p*(n-1) of the values in their order, between the
// values a and b next to it, the value a + (rn-lo)*(b-a), which math/big
// computes exactly. The result is a FLOAT64 between a and b, and is within
// a few units in the last place of the exact value. It does not depend on
// the order of the values, and the state counts 8 bytes for each value.
func TestPercentileAgreesWithMathBig(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 803))
	aggs := aggregatesOf(t, "FLOAT64", "SELECT percentile(c, 0) AS a, percentile(c, 0.25) AS b, percentile(c, 0.5) AS c, percentile(c, 0.95) AS d, percentile(c, 1) AS e, percentile(c, 0.123456789) AS f FROM t")
	ps := []float64{0, 0.25, 0.5, 0.95, 1, 0.123456789}
	for range 2000 {
		vs := make([]types.Value, 1+r.IntN(20))
		for i := range vs {
			switch r.IntN(4) {
			case 0:
				vs[i] = types.Float64Value(float64(r.IntN(5)))
			case 1:
				vs[i] = types.Float64Value(math.MaxFloat64 * (2*r.Float64() - 1))
			default:
				vs[i] = types.Float64Value(r.NormFloat64() * 1e6)
			}
		}
		sorted := make([]float64, len(vs))
		for i, v := range vs {
			sorted[i] = v.AsFloat64()
		}
		slices.Sort(sorted)
		for i, a := range aggs {
			got, err := over(t, a, vs)
			if err != nil {
				t.Fatal(err)
			}
			rn := ps[i] * float64(len(vs)-1)
			lo, hi := sorted[int(math.Floor(rn))], sorted[int(math.Ceil(rn))]
			f := new(big.Rat).SetFloat64(rn - math.Floor(rn))
			exact := new(big.Rat).Sub(new(big.Rat).SetFloat64(hi), new(big.Rat).SetFloat64(lo))
			exact.Add(new(big.Rat).SetFloat64(lo), exact.Mul(exact, f))
			g := got.AsFloat64()
			diff := new(big.Rat).Abs(new(big.Rat).Sub(new(big.Rat).SetFloat64(g), exact))
			ulp := new(big.Rat).SetFloat64(4 * (math.Nextafter(max(math.Abs(lo), math.Abs(hi)), math.Inf(1)) - max(math.Abs(lo), math.Abs(hi))))
			if g < lo || g > hi || diff.Cmp(ulp) > 0 {
				t.Fatalf("percentile(c, %v) of %v = %v, want %s, between %v and %v", ps[i], sorted, g, exact.FloatString(10), lo, hi)
			}
			shuffled := slices.Clone(vs)
			r.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			if again, _ := over(t, a, shuffled); !types.Equal(again, got) {
				t.Fatalf("percentile(c, %v) of %v = %v, and of the same values in another order %v", ps[i], sorted, g, again.AsFloat64())
			}
		}
		s := aggs[0].Start()
		for _, v := range vs {
			if err := s.Add(v, &Env{Work: unlimited{}}); err != nil {
				t.Fatal(err)
			}
		}
		if s.KeptBytes() != 8*len(vs) || !aggs[0].Keeps() {
			t.Fatalf("percentile keeps %d bytes for %d values, want %d", s.KeptBytes(), len(vs), 8*len(vs))
		}
	}
}

// percentile at the ends of FLOAT64 does not overflow: the result between
// the least and the largest FLOAT64 is finite, and stays at the largest
// FLOAT64 between two values next to it. percentile takes INT64, UINT64,
// and DECIMAL as their nearest FLOAT64.
func TestPercentileAtTheEndsOfTheRanges(t *testing.T) {
	f := types.Float64Value
	maxF, below := math.MaxFloat64, math.Nextafter(math.MaxFloat64, 0)
	for _, c := range []struct {
		typ, p string
		vs     []types.Value
		want   float64
	}{
		{"FLOAT64", "0.5", []types.Value{f(maxF), f(-maxF)}, 0},
		{"FLOAT64", "1", []types.Value{f(maxF), f(-maxF)}, maxF},
		{"FLOAT64", "0.5", []types.Value{f(maxF), f(below)}, below + (maxF-below)/2},
		{"FLOAT64", "0.999999", []types.Value{f(below), f(maxF)}, maxF},
		{"FLOAT64", "0.000001", []types.Value{f(-below), f(-maxF)}, -maxF},
		{"FLOAT64", "0.5", []types.Value{f(maxF), f(maxF)}, maxF},
		{"INT64", "0.5", []types.Value{types.Int64Value(math.MinInt64), types.Int64Value(math.MaxInt64)}, 0},
		{"INT64", "-0.0", []types.Value{types.Int64Value(3), types.Int64Value(-7)}, -7},
		{"UINT64", "1", []types.Value{types.Uint64Value(math.MaxUint64), types.Uint64Value(0)}, 18446744073709551615},
		{"DECIMAL(38, 0)", "1", []types.Value{types.DecimalValue(decimalOf38(t, strings.Repeat("9", 38))), types.DecimalValue(decimalOf38(t, "1"))}, 1e38},
	} {
		aggs := aggregatesOf(t, c.typ, "SELECT percentile(c, "+c.p+") AS v FROM t")
		got, err := over(t, aggs[0], c.vs)
		if err != nil || got.AsFloat64() != c.want {
			t.Errorf("percentile(c, %s) of %s = %v, %v, want %v", c.p, c.typ, got.AsFloat64(), err, c.want)
		}
	}
}

// decimalOf38 returns the DECIMAL(38, 0) of the digits s.
func decimalOf38(t *testing.T, s string) decimal.Decimal {
	t.Helper()
	d, err := decimal.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// The quantile of percentile is a numeric literal, with an optional sign,
// from 0 to 1: a literal out of that range fails with VALUE_OUT_OF_RANGE,
// and another expression with TYPE_MISMATCH.
func TestTheQuantileOfPercentileIsALiteral(t *testing.T) {
	var n int
	cat := oneTable{t: tableOf(t, [][2]string{{"id", "INT64"}, {"c", "FLOAT64"}, {"s", "STRING"}}), reads: &n}
	for p, want := range map[string]reasons.Error{
		"0": {}, "1": {}, "0.5": {}, "5e-1": {}, "-0": {}, "1.000": {},
		"1.5": reasons.ValueOutOfRange, "-0.1": reasons.ValueOutOfRange, "2": reasons.ValueOutOfRange, "-1": reasons.ValueOutOfRange,
		"1.0000000000000001e0": {}, "1e400": reasons.ValueOutOfRange,
		"c": reasons.TypeMismatch, "$p1": reasons.TypeMismatch, "'0.5'": reasons.TypeMismatch, "NULL": reasons.TypeMismatch,
		"0.5 + 0": reasons.TypeMismatch, "CAST(0.5 AS FLOAT64)": reasons.TypeMismatch,
	} {
		_, err := bindIn(t, "SELECT percentile(c, "+p+") AS v FROM t", cat, cat)
		if got := reasonOf(err); got != want {
			t.Errorf("percentile(c, %s) fails with %v, want %v", p, got, want)
		}
	}
}

func TestPercentileResultAbortsWhenSnapshotExpires(t *testing.T) {
	const count = 50_000
	expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	var end error
	checks := 0
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		checks++
		return end
	}).Statement()
	env := &Env{Work: acct}
	agg := aggregatesOf(t, "FLOAT64", "SELECT percentile(c, 0.5) AS v FROM t")[0]
	st := agg.Start()
	r := rand.New(rand.NewPCG(42, 7))
	for range count {
		if err := st.Add(types.Float64Value(r.Float64()*1000), env); err != nil {
			t.Fatal(err)
		}
	}
	end = expired
	if _, err := st.Result(env); !errors.Is(err, expired) {
		t.Fatalf("percentile.Result after expiry = %v, want %v", err, expired)
	}
	if checks == 0 {
		t.Fatal("percentile.Result performed 0 expiry checks")
	}
}

func TestSortFloatsMatchesSlicesSort(t *testing.T) {
	r := rand.New(rand.NewPCG(99, 13))
	cases := [][]float64{
		{},
		{1},
		{2, 1},
		{1, 1, 1, 1, 1},
		{1, 2, 3, 4, 5, 6, 7},
		{7, 6, 5, 4, 3, 2, 1},
		{-math.MaxFloat64, math.MaxFloat64, 0, -1, 1, 0, math.SmallestNonzeroFloat64},
	}
	bigSlice := make([]float64, 50_000)
	for i := range bigSlice {
		bigSlice[i] = r.NormFloat64() * 1e6
	}
	cases = append(cases, bigSlice)
	for i, input := range cases {
		got := slices.Clone(input)
		want := slices.Clone(input)
		slices.Sort(want)
		spy := &stopAt{at: math.MaxInt}
		if err := sortFloats(got, &Env{Work: spy}); err != nil {
			t.Fatalf("case %d: sortFloats err = %v", i, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("case %d: sortFloats disagreed with slices.Sort", i)
		}
		if len(input) == 50_000 && spy.passes < 50_000 {
			t.Errorf("50k sortFloats made %d Pass calls, want >= 50000", spy.passes)
		}
	}
}
