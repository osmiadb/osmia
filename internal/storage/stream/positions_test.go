package stream_test

import (
	"encoding/binary"
	"hash/crc32"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/stream"
)

// TestPositionsAgreeWithASetOfPositions adds random ranges to a Positions
// and to a plain set, and checks that both hold the same positions, that the
// runs are maximal, and that the encoding reads back to the same set.
func TestPositionsAgreeWithASetOfPositions(t *testing.T) {
	for seed := range uint64(50) {
		rng := rand.New(rand.NewPCG(seed, 1))
		want := map[uint64]bool{}
		var ranges [][2]uint64
		for range 1 + rng.IntN(20) {
			start := rng.Uint64N(200)
			end := start + 1 + rng.Uint64N(10)
			ranges = append(ranges, [2]uint64{start, end})
			for p := start; p < end; p++ {
				want[p] = true
			}
		}
		p, err := stream.NewPositions(ranges...)
		if err != nil {
			t.Fatalf("seed %d: NewPositions: %v", seed, err)
		}
		for pos := range uint64(220) {
			if p.Contains(pos) != want[pos] {
				t.Fatalf("seed %d: Contains(%d) = %v, want %v", seed, pos, p.Contains(pos), want[pos])
			}
		}
		if p.Count() != uint64(len(want)) {
			t.Errorf("seed %d: Count = %d, want %d", seed, p.Count(), len(want))
		}
		lo, hi := rng.Uint64N(220), rng.Uint64N(220)
		var in uint64
		for pos := lo; pos < hi; pos++ {
			if want[pos] {
				in++
			}
		}
		if got := p.CountIn(lo, hi); got != in {
			t.Errorf("seed %d: CountIn(%d, %d) = %d, want %d", seed, lo, hi, got, in)
		}
		rs := p.Ranges()
		for i := 1; i < len(rs); i++ {
			if rs[i][0] <= rs[i-1][1] {
				t.Errorf("seed %d: runs %v and %v overlap or touch", seed, rs[i-1], rs[i])
			}
		}
		back, err := stream.DecodePositions(p.AppendEncoding(nil))
		if err != nil || !back.Equal(p) {
			t.Errorf("seed %d: the encoding reads back as %v, %v, want %v", seed, back.Ranges(), err, rs)
		}
	}
}

// TestPositionsHaveOneEncoding builds one set in two orders. The two sets
// have the same encoding.
func TestPositionsHaveOneEncoding(t *testing.T) {
	a, err := stream.NewPositions([2]uint64{0, 5}, [2]uint64{10, 12}, [2]uint64{5, 10}, [2]uint64{20, 21})
	if err != nil {
		t.Fatal(err)
	}
	b, err := stream.NewPositions([2]uint64{20, 21}, [2]uint64{0, 12})
	if err != nil {
		t.Fatal(err)
	}
	if ea, eb := a.AppendEncoding(nil), b.AppendEncoding(nil); !slices.Equal(ea, eb) {
		t.Errorf("one set has the encodings %x and %x", ea, eb)
	}
	if a.Runs() != 2 {
		t.Errorf("the set has %d runs, want 2", a.Runs())
	}
	if got := (stream.Positions{}).AppendEncoding(nil); len(got) != 0 {
		t.Errorf("the empty set encodes as %x, want no bytes", got)
	}
}

// TestDecodePositionsRefusesOtherBytes decodes bytes that AppendEncoding
// does not make.
func TestDecodePositionsRefusesOtherBytes(t *testing.T) {
	for name, data := range map[string][]byte{
		"no run":                 {0},
		"a run that is cut":      {1, 0},
		"a count of runs past":   {2, 0, 0},
		"runs that touch":        {2, 0, 0, 0, 0},
		"a byte after the runs":  {1, 0, 0, 0},
		"a varint that is long":  {0x81, 0x00, 0, 0},
		"a run past the highest": append(append([]byte{1}, maxUvarint()...), 0),
	} {
		if p, err := stream.DecodePositions(data); err == nil {
			t.Errorf("%s: DecodePositions(%x) = %v, want an error", name, data, p.Ranges())
		}
	}
	if _, err := stream.NewPositions([2]uint64{3, 3}); err == nil {
		t.Error("NewPositions of an empty range succeeded, want an error")
	}
}

// maxUvarint returns the varint of the highest position.
func maxUvarint() []byte {
	return []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
}

// appendRecordForTest appends the record of ev to b, as a segment holds it.
func appendRecordForTest(b []byte, ev string) []byte {
	b = binary.BigEndian.AppendUint64(b, uint64(len(ev)))
	crc := crc32.Update(crc32.Checksum(b[len(b)-8:], crc32.MakeTable(crc32.Castagnoli)), crc32.MakeTable(crc32.Castagnoli), []byte(ev))
	b = binary.BigEndian.AppendUint32(b, crc)
	return append(b, ev...)
}
