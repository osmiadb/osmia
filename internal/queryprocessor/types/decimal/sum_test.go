package decimal_test

import (
	"math/big"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// columnSample returns the text of a value of DECIMAL(p, s): at most p - s
// digits before the point, and at most s after it. Some values have every
// digit 9, so that their sums carry past 38 digits.
func columnSample(r *rand.Rand, p, s int) string {
	whole, frac := randomDigits(r, r.IntN(p-s+1)), randomDigits(r, r.IntN(s+1))
	if r.IntN(4) == 0 {
		whole, frac = strings.Repeat("9", p-s), strings.Repeat("9", s)
	}
	text := "0" + whole + "." + frac + "0"
	if r.IntN(2) == 0 {
		text = "-" + text
	}
	return text
}

// The sum of generated values of one column type, DECIMAL(p, s), is the
// exact sum that math/big.Rat computes, when 38 digits hold it, and no
// Decimal otherwise. The mean at each scale from s up is the exact quotient
// rounded half away from 0, when DECIMAL(38, scale) holds it. The values
// are many, so that the sums before the last value often have more than 38
// digits.
func TestSumAgreesWithMathBig(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 30))
	for range 3000 {
		p := 1 + r.IntN(decimal.MaxDigits)
		s := r.IntN(p + 1)
		n := 1 + r.IntN(200)
		var sum decimal.Sum
		want := new(big.Rat)
		texts := make([]string, n)
		for i := range texts {
			texts[i] = columnSample(r, p, s)
			sum.Add(mustParse(t, texts[i]))
			want.Add(want, mustRat(t, texts[i]))
		}
		what := "the sum of " + itoa(n) + " values of DECIMAL(" + itoa(p) + ", " + itoa(s) + ")"
		got, ok := sum.Total()
		exactSum, fits := exact(t, want)
		checkResult(t, what, got, ok, exactSum, fits)
		scale := s + r.IntN(decimal.MaxDigits-s+1)
		mean, ok := sum.Mean(uint64(n), scale)
		wantMean := roundHalfAwayFromZero(new(big.Rat).Quo(want, big.NewRat(int64(n), 1)), scale)
		checkResult(t, "the mean at the scale "+itoa(scale)+" of "+what, mean, ok, wantMean, fitsIn(wantMean, scale))
	}
}

// The edges of a sum: values of different scales, a sum that returns to 0,
// a sum over 38 digits that comes back under them, a mean exactly halfway
// with each sign, a mean to a scale under the scale of the sum, and a sum
// that does not fit in 256 bits.
func TestSumAtTheEdges(t *testing.T) {
	nines := strings.Repeat("9", 38)
	sumOf := func(texts ...string) decimal.Sum {
		var s decimal.Sum
		for _, text := range texts {
			s.Add(mustParse(t, text))
		}
		return s
	}
	for _, tt := range []struct {
		values []string
		want   string
	}{
		{nil, "0"},
		{[]string{"1.5", "-1.5"}, "0"},
		{[]string{"-1.5", "1.5", "-0.25"}, "-0.25"},
		{[]string{"1", "0.01", "-0.001"}, "1.009"},
		{[]string{nines, "1", "-2"}, strings.Repeat("9", 37) + "8"},
		{[]string{nines, nines}, ""},
		{[]string{"-" + nines, "-1"}, ""},
		{[]string{"0." + nines, "0." + nines}, ""},
		{[]string{"0." + nines, "-0." + nines, "0." + strings.Repeat("0", 37) + "1"}, "0." + strings.Repeat("0", 37) + "1"},
	} {
		got, ok := sumOf(tt.values...).Total()
		what := "the sum of " + strings.Join(tt.values, ", ")
		if tt.want == "" {
			if ok {
				t.Errorf("%s = %s, want no Decimal", what, ratOf(t, got).RatString())
			}
			continue
		}
		checkResult(t, what, got, ok, mustRat(t, tt.want), true)
		if want := mustParse(t, tt.want); got != want {
			t.Errorf("%s is not the Decimal that Parse gives for %s", what, tt.want)
		}
	}
	for _, tt := range []struct {
		values []string
		n      uint64
		scale  int
		want   string
	}{
		{[]string{"1", "2"}, 2, 0, "2"},
		{[]string{"-1", "-2"}, 2, 0, "-2"},
		{[]string{"1", "2", "2"}, 3, 9, "1.666666667"},
		{[]string{"-1", "-2", "-2"}, 3, 9, "-1.666666667"},
		{[]string{"0.25"}, 1, 1, "0.3"},
		{[]string{"-0.25"}, 1, 1, "-0.3"},
		{[]string{"0.24"}, 1, 1, "0.2"},
		{[]string{nines, nines}, 2, 0, nines},
		{[]string{nines, nines}, 3, 0, "6" + strings.Repeat("6", 37)},
		{[]string{nines}, 1, 1, ""},
		{[]string{"1" + strings.Repeat("0", 29)}, 1, 9, ""},
		{[]string{"1" + strings.Repeat("0", 28)}, 1, 9, "1" + strings.Repeat("0", 28)},
	} {
		got, ok := sumOf(tt.values...).Mean(tt.n, tt.scale)
		what := "the mean of " + strings.Join(tt.values, ", ") + " over " + itoa(int(tt.n)) + " at the scale " + itoa(tt.scale)
		if tt.want == "" {
			if ok {
				t.Errorf("%s = %s, want no Decimal", what, ratOf(t, got).RatString())
			}
			continue
		}
		checkResult(t, what, got, ok, mustRat(t, tt.want), true)
	}
	// 200 values of 10^37 at the scale 0, and then a value at the scale 38:
	// the sum at the scale 38 is 2 times 10^77, more than 2^256.
	var over decimal.Sum
	for range 200 {
		over.Add(mustParse(t, "1"+strings.Repeat("0", 37)))
	}
	over.Add(mustParse(t, "0."+strings.Repeat("0", 37)+"1"))
	over.Add(mustParse(t, "-1"))
	if got, ok := over.Total(); ok {
		t.Errorf("the sum over 256 bits = %s, want no Decimal", ratOf(t, got).RatString())
	}
	if got, ok := over.Mean(1<<63, 0); ok {
		t.Errorf("the mean of the sum over 256 bits = %s, want no Decimal", ratOf(t, got).RatString())
	}
}

// Mean panics for no values, and for a scale out of the range 0 to 38.
func TestMeanPanicsForNoValuesAndAScaleOutOfRange(t *testing.T) {
	for _, tt := range []struct {
		n     uint64
		scale int
	}{{0, 0}, {1, -1}, {1, decimal.MaxDigits + 1}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Mean(%d, %d) returned, want a panic", tt.n, tt.scale)
				}
			}()
			var s decimal.Sum
			s.Mean(tt.n, tt.scale)
		}()
	}
}

// A Sum that merges the sums of the parts of a list of values, split at
// random and merged in a random order, has the Total and the Mean of the
// Sum that took all of them, also when the sum of a part has more than 38
// digits or no Decimal holds it.
func TestSumMergeOfPartsIsTheSumOfAll(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 31))
	for range 2000 {
		p := 1 + r.IntN(decimal.MaxDigits)
		s := r.IntN(p + 1)
		n := 1 + r.IntN(100)
		parts := make([]decimal.Sum, 1+r.IntN(8))
		var all decimal.Sum
		for range n {
			// Each part takes values of its own scale, so the merge
			// scales the sums.
			d := mustParse(t, columnSample(r, p, r.IntN(s+1)))
			all.Add(d)
			parts[r.IntN(len(parts))].Add(d)
		}
		var merged decimal.Sum
		for _, i := range r.Perm(len(parts)) {
			merged.Merge(parts[i])
		}
		wantTotal, wantOK := all.Total()
		gotTotal, gotOK := merged.Total()
		if gotOK != wantOK || gotOK && gotTotal.Compare(wantTotal) != 0 {
			t.Fatalf("the merged sum of %d values in %d parts is %s (%t), want %s (%t)", n, len(parts), gotTotal.Format(gotTotal.Scale()), gotOK, wantTotal.Format(wantTotal.Scale()), wantOK)
		}
		wantMean, wantOK := all.Mean(uint64(n), s)
		gotMean, gotOK := merged.Mean(uint64(n), s)
		if gotOK != wantOK || gotOK && gotMean.Compare(wantMean) != 0 {
			t.Fatalf("the merged mean of %d values in %d parts differs from the mean of the one sum", n, len(parts))
		}
	}
}
