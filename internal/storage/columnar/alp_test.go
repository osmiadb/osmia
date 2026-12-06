package columnar

import (
	"bytes"
	"encoding/binary"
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
	// 45035.99627370496 is exactly 2^52 at the scale e=11, f=0, so with
	// both signs the integers span 2^53.
	var bound []uint64
	for range 8 {
		bound = append(bound, 0x40e5fd7fe1796495, 0xc0e5fd7fe1796495)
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
		"at the bound": bound,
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

// TestALPKeepsEachIntegerWithinItsWidth searches each scale for the values
// whose integers are at the bound of the encoding, ±2^52, and the values
// next to them. An integer that the encoder gives is within the bound, and
// the values of both signs come back from their encoding, whose packed
// integers have at most alpWidthMax bits.
func TestALPKeepsEachIntegerWithinItsWidth(t *testing.T) {
	for e := range uint8(alpMaxExp + 1) {
		for f := range e + 1 {
			for _, d := range []int64{alpLimit, alpLimit - 1, -alpLimit, -alpLimit + 1} {
				x := alpDecode(d, e, f)
				for dx := int64(-4); dx <= 4; dx++ {
					v := uint64(int64(x) + dx)
					if got, ok := alpEncode(v, e, f); ok && (got >= alpLimit || got <= -alpLimit) {
						t.Fatalf("at e=%d f=%d, the value %#x has the integer %d, outside the bound", e, f, v, got)
					}
					vs := []uint64{v, v ^ 1<<63, v, v ^ 1<<63, v, v ^ 1<<63, v, v ^ 1<<63}
					enc := appendFloats(nil, vs)
					if enc[0] == alpScaled && enc[11] > alpWidthMax {
						t.Fatalf("the values %#x of both signs have integers of %d bits", v, enc[11])
					}
					got, err := readValues(kindFloat64, enc, len(vs))
					if err != nil {
						t.Fatalf("the values %#x of both signs do not come back: %v", v, err)
					}
					for i := range vs {
						if binary.BigEndian.Uint64(got[i]) != vs[i] {
							t.Fatalf("value %d comes back as %x, want %#x", i, got[i], vs[i])
						}
					}
				}
			}
		}
	}
}

// TestALPGivesBackRandomLists encodes random lists of values of many shapes,
// with repeats, and checks that each comes back, and that the strict
// decoder of a column chunk takes the encoding.
func TestALPGivesBackRandomLists(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 9))
	gen := func() uint64 {
		switch r.IntN(8) {
		case 0:
			return r.Uint64()
		case 1:
			return []uint64{0x7ff8000000000001, 0xfff0000000000001, 0x7ff0000000000000, 0xfff0000000000000, 0x8000000000000000, 0, 1, 0x800fffffffffffff}[r.IntN(8)]
		case 2:
			return math.Float64bits(float64(r.Int64N(1<<53)-(1<<52)) / math.Pow10(r.IntN(19)))
		case 3:
			return math.Float64bits(float64(r.Int64N(100000)) / 100)
		case 4:
			return math.Float64bits((r.Float64() - 0.5) * math.Pow10(r.IntN(40)-20))
		case 5:
			return math.Float64bits(float64(r.Int64N(1 << 53)))
		default:
			return math.Float64bits(float64(r.Int64N(2000000)-1000000) / math.Pow10(r.IntN(6)))
		}
	}
	for i := range 3000 {
		vs := make([]uint64, 1+r.IntN(300))
		for j := range vs {
			if j > 0 && r.IntN(3) == 0 {
				vs[j] = vs[r.IntN(j)]
				continue
			}
			vs[j] = gen()
		}
		got, err := readValues(kindFloat64, appendFloats(nil, vs), len(vs))
		if err != nil {
			t.Fatalf("list %d: the decoder refuses the encoding: %v", i, err)
		}
		for j := range vs {
			if binary.BigEndian.Uint64(got[j]) != vs[j] {
				t.Fatalf("list %d: value %d %#x comes back as %x", i, j, vs[j], got[j])
			}
		}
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
