package columnar

import (
	"bytes"
	"math"
	"math/rand/v2"
	"testing"
)

// floatCases are lists of FLOAT64 values that ALP must give back bit for
// bit. They include no NaN and no infinity, which a FLOAT64 column does not
// store, but the encoding takes them too.
func floatCases() map[string][]float64 {
	decimals := make([]float64, 0, 999999)
	for c := 1; c <= 999999; c += 7 {
		decimals = append(decimals, float64(c)/100)
	}
	r := rand.New(rand.NewPCG(1, 2))
	random := make([]float64, 500)
	for i := range random {
		random[i] = math.Float64frombits(r.Uint64() &^ (0x7ff << 52)) // finite
	}
	fewExceptions := make([]float64, 0, 800)
	for i := range 800 {
		if i%10 == 0 {
			fewExceptions = append(fewExceptions, math.Float64frombits(r.Uint64()&^(0x7ff<<52)))
		} else {
			fewExceptions = append(fewExceptions, float64(i)/4)
		}
	}
	return map[string][]float64{
		"empty":            nil,
		"one":              {1.5},
		"zeros":            {0, math.Copysign(0, -1), 0, math.Copysign(0, -1)},
		"decimals":         decimals[:8192],
		"prices":           {19.99, 5.01, 100, 0.07, 3.3, 3.3, 3.3, 1e6, 0.1, 0.2},
		"integers":         {1, 2, 3, 4, -5, 1e15, -1e15},
		"edges":            {math.MaxFloat64, -math.MaxFloat64, math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.Copysign(0, -1)},
		"subnormals":       {math.Float64frombits(1), math.Float64frombits(2), math.Float64frombits(0x000f_ffff_ffff_ffff), math.Float64frombits(0x8000_0000_0000_0005)},
		"random bits":      random,
		"few exceptions":   fewExceptions,
		"same value":       {42.42, 42.42, 42.42, 42.42},
		"specials":         {math.NaN(), math.Inf(1), math.Inf(-1), math.Float64frombits(0x7ff8_0000_dead_beef)},
		"at the bound":     {45035.99627370496, -45035.99627370496, 45035.99627370496, -45035.99627370496},
		"cent to 9999.99":  centsTo(999999),
		"negative decimal": {-0.01, -0.02, -9999.99, -1234.56},
	}
}

func centsTo(n int) []float64 {
	out := make([]float64, 0, 8192)
	for c := 1; c <= n && len(out) < 8192; c += n / 8192 {
		out = append(out, float64(c)/100)
	}
	return out
}

// TestALPGivesBackEachBitPattern encodes lists of FLOAT64 values, and checks
// that the decoding gives back the same bits for each value, and that a
// second encoding gives the same bytes.
func TestALPGivesBackEachBitPattern(t *testing.T) {
	for name, vs := range floatCases() {
		t.Run(name, func(t *testing.T) {
			enc := appendFloats(nil, vs)
			got, err := decodeFloats(enc, len(vs), len(vs), nil)
			if err != nil {
				t.Fatalf("decodeFloats: %v", err)
			}
			for i := range vs {
				if math.Float64bits(got[i]) != math.Float64bits(vs[i]) {
					t.Fatalf("the value %d comes back as the bits %#x, want %#x", i, math.Float64bits(got[i]), math.Float64bits(vs[i]))
				}
			}
			if again := appendFloats(nil, vs); !bytes.Equal(again, enc) {
				t.Error("a second encoding of the same values gives other bytes")
			}
		})
	}
}

// TestALPScalesDecimalsAndPatchesExceptions checks the choice of the
// encoding: decimals take the scaled encoding with few bits, -0 is an
// exception with its sign, and values with more than one exception in eight
// take the raw bits.
func TestALPScalesDecimalsAndPatchesExceptions(t *testing.T) {
	cents := centsTo(999999)
	enc := appendFloats(nil, cents)
	if enc[0] != alpScaled {
		t.Fatalf("the decimals 0.01 to 9999.99 take the mode %d, want the scaled mode", enc[0])
	}
	if size, raw := len(enc), 8*len(cents); size*2 > raw {
		t.Errorf("the scaled decimals take %d bytes, more than half of the %d raw bytes", size, raw)
	}

	negZero := []float64{1.5, math.Copysign(0, -1), 2.5, 3.5, 4.5, 5.5, 6.5, 7.5, 8.5}
	enc = appendFloats(nil, negZero)
	if enc[0] != alpScaled {
		t.Fatalf("one -0 in nine values takes the mode %d, want the scaled mode", enc[0])
	}
	if count := int(enc[len(enc)-10-2]) | int(enc[len(enc)-10-1])<<8; count != 1 {
		t.Errorf("one -0 in nine values gives %d exceptions, want 1", count)
	}
	got, err := decodeFloats(enc, len(negZero), len(negZero), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !math.Signbit(got[1]) || got[1] != 0 {
		t.Errorf("-0 comes back as %v with the sign bit %v", got[1], math.Signbit(got[1]))
	}

	// Two exceptions in nine values are more than one in eight.
	twoOfNine := []float64{1.5, math.Copysign(0, -1), 2.5, 3.5, 4.5, math.SmallestNonzeroFloat64, 6.5, 7.5, 8.5}
	if enc := appendFloats(nil, twoOfNine); enc[0] != alpRaw {
		t.Errorf("two exceptions in nine values take the mode %d, want the raw mode", enc[0])
	}
	// One exception in eight values is not more than one in eight.
	oneOfEight := []float64{1.5, math.Copysign(0, -1), 2.5, 3.5, 4.5, 5.5, 6.5, 7.5}
	if enc := appendFloats(nil, oneOfEight); enc[0] != alpScaled {
		t.Errorf("one exception in eight values takes the mode %d, want the scaled mode", enc[0])
	}
}

// TestALPRefusesAnotherEncodingOfTheSameValues changes one part of a good
// encoding at a time to another encoding that still decodes, and checks that
// the decoder refuses it.
func TestALPRefusesAnotherEncodingOfTheSameValues(t *testing.T) {
	vs := []float64{1.25, 2.5, 3.75, 5}
	good := appendFloats(nil, vs)
	if _, err := decodeFloats(good, len(vs), len(vs), nil); err != nil {
		t.Fatal(err)
	}
	raw := []byte{alpRaw}
	for _, v := range vs {
		raw = appendUint64LE(raw, math.Float64bits(v))
	}
	if _, err := decodeFloats(raw, len(vs), len(vs), nil); err == nil {
		t.Error("the decoder takes the raw bits of values that the scaled mode holds")
	}
	// The same values at a larger scale: e is one more, so each integer is
	// ten times larger.
	e, f := good[1], good[2]
	if e >= alpMaxExp {
		t.Fatalf("the values take the exponent %d", e)
	}
	digits := make([]uint64, len(vs))
	base := int64(math.MaxInt64)
	for _, v := range vs {
		d, ok := alpEncode(v, e+1, f)
		if !ok {
			t.Fatalf("%v is an exception at the scale %d, %d", v, e+1, f)
		}
		base = min(base, d)
	}
	hi := uint64(0)
	for i, v := range vs {
		d, _ := alpEncode(v, e+1, f)
		digits[i] = uint64(d - base)
		hi = max(hi, digits[i])
	}
	other := []byte{alpScaled, e + 1, f}
	other = appendUint64LE(other, uint64(base))
	other = append(other, widthOf(hi))
	other = appendPacked(other, digits, widthOf(hi))
	other = append(other, 0, 0)
	if _, err := decodeFloats(other, len(vs), len(vs), nil); err == nil {
		t.Error("the decoder takes the values at a scale that the encoder does not choose")
	}
}
