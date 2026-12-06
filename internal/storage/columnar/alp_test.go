package columnar

import (
	"bytes"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
)

// floatCases are lists of FLOAT64 bits that the ALP encoding must give back
// bit for bit.
func floatCases() map[string][]uint64 {
	bitsOf := func(fs ...float64) []uint64 {
		out := make([]uint64, len(fs))
		for i, f := range fs {
			out[i] = math.Float64bits(f)
		}
		return out
	}
	decimals := make([]float64, 300)
	for i := range decimals {
		decimals[i] = float64(i*37%1000)/100 + 12.5
	}
	r := rand.New(rand.NewPCG(1, 2))
	random := make([]uint64, 500)
	for i := range random {
		random[i] = r.Uint64()
	}
	mixed := bitsOf(decimals[:50]...)
	mixed = append(mixed, math.Float64bits(math.NaN()), 0x7ff8_0000_dead_beef, 0xfff0_0000_0000_0001, math.Float64bits(math.Inf(1)), math.Float64bits(math.Inf(-1)), math.Float64bits(math.Copysign(0, -1)), 1, 0x8000_0000_0000_0001, math.Float64bits(math.SmallestNonzeroFloat64))
	return map[string][]uint64{
		"empty":        nil,
		"one":          bitsOf(1.5),
		"decimals":     bitsOf(decimals...),
		"prices":       bitsOf(19.99, 5.01, 100, 0.07, 3.3, 3.3, 3.3, 1e6, 0.1, 0.2),
		"integers":     bitsOf(1, 2, 3, 4, -5, 1e15, -1e15),
		"specials":     bitsOf(math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1), 0, math.SmallestNonzeroFloat64, math.MaxFloat64, -math.MaxFloat64),
		"nan payloads": {0x7ff8_0000_0000_0001, 0xfff8_0000_0000_0000, 0x7ff0_0000_0000_0001, 0x7fff_ffff_ffff_ffff, 0xffff_ffff_ffff_ffff},
		"subnormals":   {1, 2, 3, 0x000f_ffff_ffff_ffff, 0x8000_0000_0000_0005},
		"random bits":  random,
		"mixed":        mixed,
		"same value":   bitsOf(42.42, 42.42, 42.42, 42.42),
	}
}

// TestALPGivesBackEachBitPattern encodes lists of FLOAT64 values, and checks
// that the decoding gives back the same bits for each value, with NaN
// payloads, ±Inf, -0, subnormal values, decimals, and random bit patterns.
func TestALPGivesBackEachBitPattern(t *testing.T) {
	for name, vs := range floatCases() {
		t.Run(name, func(t *testing.T) {
			enc := appendFloats(nil, vs)
			got, err := readFloats(enc, len(vs), nil)
			if err != nil {
				t.Fatalf("readFloats: %v", err)
			}
			if len(got) != len(vs) {
				t.Fatalf("readFloats gave %d values, want %d", len(got), len(vs))
			}
			for i := range vs {
				if got[i] != vs[i] {
					t.Fatalf("value %d comes back as the bits %#x, want %#x", i, got[i], vs[i])
				}
			}
			if again := appendFloats(nil, vs); !bytes.Equal(again, enc) {
				t.Errorf("a second encoding of the same values gives other bytes")
			}
		})
	}
}

// TestALPScalesDecimalsAndKeepsExceptions checks that the encoding of
// decimals uses the scale, which is smaller than the raw bits, and that a
// NaN among them is an exception.
func TestALPScalesDecimalsAndKeepsExceptions(t *testing.T) {
	vs := floatCases()["mixed"]
	enc := appendFloats(nil, vs)
	if enc[0] != alpScaled {
		t.Fatalf("the decimals have the mode %d, want the scaled mode", enc[0])
	}
	if len(enc) >= 1+8*len(vs) {
		t.Errorf("the scaled encoding has %d bytes, not fewer than the %d of the raw bits", len(enc), 1+8*len(vs))
	}
	if raw := appendFloats(nil, floatCases()["random bits"]); raw[0] != alpRaw {
		t.Errorf("random bits have the mode %d, want the raw mode", raw[0])
	}
}

// TestALPRefusesAnotherEncoding checks that the decoder refuses bytes that
// the encoder does not give for their values: a scale that is not the one
// that the encoder chooses, and bytes after the end.
func TestALPRefusesAnotherEncoding(t *testing.T) {
	vs := floatCases()["prices"]
	enc := appendFloats(nil, vs)
	for _, bad := range [][]byte{
		append(append([]byte{}, enc...), 0),
		enc[:len(enc)-1],
		append([]byte{9}, enc[1:]...),
	} {
		if _, err := readFloatValues(bad, len(vs)); err == nil {
			t.Errorf("the decoder took the bytes %x", bad)
		}
	}
	other := append([]byte{}, enc...)
	other[1]++
	if _, err := readFloatValues(other, len(vs)); err == nil {
		t.Errorf("the decoder took another scale for the same values")
	}
}

// readFloatValues reads n FLOAT64 values as a column chunk reads them: it
// refuses an encoding that the encoder does not give.
func readFloatValues(b []byte, n int) ([][]byte, error) { return readValues(kindFloat64, b, n) }

// FuzzDecodeALP decodes bytes as the encoding of the FLOAT64 values of a
// row group. A decoding that succeeds encodes again to the same bytes, and
// the decoder allocates within a bound of the input and of the number of
// the rows, which a row group bounds.
func FuzzDecodeALP(f *testing.F) {
	for _, vs := range floatCases() {
		f.Add(appendFloats(nil, vs), uint16(len(vs)))
	}
	f.Fuzz(func(t *testing.T, b []byte, rows uint16) {
		n := int(rows) % (rowGroupRowsMax + 1)
		ps, err := readValues(kindFloat64, b, n)
		if err == nil {
			fuzzcheck.SameBytes(t, "FLOAT64 values", b, appendValues(nil, kindFloat64, ps))
			return
		}
		fuzzcheck.Alloc(t, len(b)+32*n, func() { _, _ = readFloats(b, n, nil) })
	})
}
