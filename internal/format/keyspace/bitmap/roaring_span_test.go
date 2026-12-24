package bitmap

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// interval is the row IDs from lo up to hi of a reference model.
type interval struct{ lo, hi uint64 }

// model is a set of row IDs as sorted intervals that neither overlap nor
// touch. It holds no row ID of math.MaxUint64, so each interval has an end.
type model []interval

func (m model) add(lo, hi uint64) model {
	if lo >= hi {
		return m
	}
	var out model
	for _, iv := range m {
		switch {
		case iv.hi < lo || iv.lo > hi:
			out = append(out, iv)
		default:
			lo, hi = min(lo, iv.lo), max(hi, iv.hi)
		}
	}
	out = append(out, interval{lo, hi})
	slices.SortFunc(out, func(a, b interval) int {
		switch {
		case a.lo < b.lo:
			return -1
		case a.lo > b.lo:
			return 1
		}
		return 0
	})
	return out
}

func (m model) remove(x uint64) model {
	var out model
	for _, iv := range m {
		if x < iv.lo || x >= iv.hi {
			out = append(out, iv)
			continue
		}
		if iv.lo < x {
			out = append(out, interval{iv.lo, x})
		}
		if x+1 < iv.hi {
			out = append(out, interval{x + 1, iv.hi})
		}
	}
	return out
}

func (m model) contains(x uint64) bool {
	for _, iv := range m {
		if iv.lo <= x && x < iv.hi {
			return true
		}
	}
	return false
}

func (m model) count(lo, hi uint64) uint64 {
	var n uint64
	for _, iv := range m {
		if s, e := max(iv.lo, lo), min(iv.hi, hi); s < e {
			n += e - s
		}
	}
	return n
}

func (m model) union(o model) model {
	out := slices.Clone(m)
	for _, iv := range o {
		out = out.add(iv.lo, iv.hi)
	}
	return out
}

func (m model) intersect(o model) model {
	var out model
	for _, a := range m {
		for _, b := range o {
			if s, e := max(a.lo, b.lo), min(a.hi, b.hi); s < e {
				out = out.add(s, e)
			}
		}
	}
	return out
}

func (m model) minus(o model) model {
	out := slices.Clone(m)
	for _, b := range o {
		var next model
		for _, a := range out {
			if a.hi <= b.lo || a.lo >= b.hi {
				next = append(next, a)
				continue
			}
			if a.lo < b.lo {
				next = append(next, interval{a.lo, b.lo})
			}
			if b.hi < a.hi {
				next = append(next, interval{b.hi, a.hi})
			}
		}
		out = next
	}
	return out
}

// checkForm fails the test when b breaks the form that its methods keep:
// entries in the order of the chunks, no empty or full container, no two
// spans that touch, and a ByteSize that matches a recount.
func checkForm(t *testing.T, label string, b *RoaringBitmap) {
	t.Helper()
	var prevEnd uint64
	for i, e := range b.entries {
		if i > 0 && e.high < prevEnd {
			t.Fatalf("%s: entry %d at chunk %d overlaps the entry before it, which ends at %d", label, i, e.high, prevEnd)
		}
		switch {
		case e.c == nil && e.n == 0:
			t.Fatalf("%s: entry %d is a span of no chunk", label, i)
		case e.c == nil && i > 0 && b.entries[i-1].c == nil && e.high == prevEnd:
			t.Fatalf("%s: the span %d touches the span before it", label, i)
		case e.c != nil && (e.c.cardinality() == 0 || e.c.cardinality() == containerBits):
			t.Fatalf("%s: the container %d has %d offsets", label, i, e.c.cardinality())
		}
		prevEnd = e.end()
	}
	saved := b.bytes
	b.recomputeBytes()
	if saved != b.bytes {
		t.Fatalf("%s: ByteSize %d, and a recount gives %d", label, saved, b.bytes)
	}
}

// checkModel fails the test when b does not hold the row IDs of m, by its
// runs, its count, and probes of Contains and CountRange at the edges of
// the intervals. Its encoding equals the encoding of the same set built
// from the intervals, and decodes back to it.
func checkModel(t *testing.T, label string, b *RoaringBitmap, m model) {
	t.Helper()
	checkForm(t, label, b)
	var got model
	for lo, hi := range b.Ranges() {
		got = append(got, interval{lo, hi})
	}
	if !slices.Equal(got, m) {
		t.Fatalf("%s: Ranges = %v, want %v", label, got, m)
	}
	if got, want := b.Cardinality(), m.count(0, math.MaxUint64); got != want {
		t.Fatalf("%s: Cardinality = %d, want %d", label, got, want)
	}
	var probes []uint64
	for _, iv := range m {
		probes = append(probes, iv.lo-1, iv.lo, iv.lo+1, iv.hi-1, iv.hi, iv.hi+1, (iv.lo+iv.hi)/2, iv.lo&^0xffff, iv.hi|0xffff)
	}
	probes = append(probes, 0, 0xffff, 0x10000, math.MaxUint64-1)
	for _, x := range probes {
		if b.Contains(x) != m.contains(x) {
			t.Fatalf("%s: Contains(%d) = %v, want %v", label, x, !m.contains(x), m.contains(x))
		}
	}
	pairs := probes
	if step := len(probes)/48 + 1; step > 1 {
		pairs = nil
		for i := 0; i < len(probes); i += step {
			pairs = append(pairs, probes[i])
		}
	}
	for i, lo := range pairs {
		for _, hi := range pairs[i:] {
			if got, want := b.CountRange(lo, hi), m.count(lo, hi); got != want {
				t.Fatalf("%s: CountRange(%d, %d) = %d, want %d", label, lo, hi, got, want)
			}
		}
	}
	ref := NewRoaring()
	for _, iv := range m {
		ref.AddRange(iv.lo, iv.hi)
	}
	enc := b.Encode()
	if !bytes.Equal(enc, ref.Encode()) {
		t.Fatalf("%s: the encoding differs from the encoding of the same set built from its intervals", label)
	}
	back, err := DecodeRoaring(enc)
	if err != nil {
		t.Fatalf("%s: DecodeRoaring: %v", label, err)
	}
	checkForm(t, label+" decoded", back)
	if !bytes.Equal(back.Encode(), enc) {
		t.Fatalf("%s: the decoded bitmap encodes to other bytes", label)
	}
}

// fuzzValue returns a row ID near the edges of the chunks, of the spans, and
// of the 64-bit row IDs, from two bytes of the program.
func fuzzValue(a, b byte) uint64 {
	highs := []uint64{0, 1, 2, 3, 4, 7, 8, 100, maxChunks - 3, maxChunks - 2, maxChunks - 1}
	lows := []uint64{0, 1, 2, 63, 64, 4095, 4096, 32767, 65533, 65534, 65535}
	v := highs[int(a)%len(highs)]<<16 | lows[int(b)%len(lows)]
	return min(v, math.MaxUint64-1)
}

// FuzzRoaringMatchesAModel runs a program of operations on two bitmaps and
// on two reference models of sorted intervals, and checks after each step
// that each bitmap holds the set of its model, in the one form that its
// methods keep, with an encoding that equals the encoding of the same set
// built another way. CloneRange copies a range of one bitmap into the other.
func FuzzRoaringMatchesAModel(f *testing.F) {
	f.Add([]byte{1, 0, 0, 3, 11, 9, 2, 0, 0, 5})
	f.Add([]byte{1, 0, 0, 2, 10, 2, 0, 3, 10, 4, 1, 0, 6, 6, 8, 7, 10, 10})
	f.Add([]byte{0, 1, 2, 9, 9, 1, 1, 0, 9, 9, 6, 7, 8, 3, 3, 3, 4, 5, 2, 2})
	f.Add([]byte{1, 0, 0, 9, 10, 7, 1, 1, 0, 9, 10, 6, 8, 4, 4, 0, 0, 9, 10})
	f.Fuzz(func(t *testing.T, prog []byte) {
		if len(prog) > 120 {
			prog = prog[:120]
		}
		bms := [2]*RoaringBitmap{NewRoaring(), NewRoaring()}
		models := [2]model{}
		for len(prog) >= 3 {
			op, x, y := prog[0], prog[1], prog[2]
			prog = prog[3:]
			s := int(op>>7) & 1
			b, m := bms[s], models[s]
			o, om := bms[1-s], models[1-s]
			lo, hi := fuzzValue(x>>4, x), fuzzValue(y>>4, y)
			if lo > hi {
				lo, hi = hi, lo
			}
			switch op & 0x0f {
			case 0:
				b.Add(lo)
				m = m.add(lo, lo+1)
			case 1:
				b.AddRange(lo, hi)
				m = m.add(lo, hi)
			case 2:
				b.Remove(lo)
				m = m.remove(lo)
			case 3:
				b.Or(o)
				m = m.union(om)
			case 4:
				b.And(o)
				m = m.intersect(om)
			case 5:
				b.AndNot(o)
				m = m.minus(om)
			case 6:
				b.RunOptimize()
			case 7:
				c := b.Clone()
				b.Add(lo)
				m, bms[s] = model(slices.Clone(m)), c
				b = c
			case 8:
				var ch Chunk
				// Runs of a length from 16 to 79, so the model stays short.
				run := int(x)%64 + 16
				for k := int(y) % run; k < ChunkBits; k++ {
					if (k/run)%2 == 0 {
						ch.Set(uint16(k))
					}
				}
				chunkID := lo >> ChunkShift
				if chunkID == math.MaxUint64>>ChunkShift {
					// The model holds no row ID of math.MaxUint64.
					ch.Clear(ChunkMask)
				}
				b.AddDecodedChunk(chunkID, &ch)
				ch.ForEach(func(off uint16) bool {
					v := chunkID<<ChunkShift | uint64(off)
					m = m.add(v, v+1)
					return true
				})
			case 10:
				// The later steps change the two bitmaps apart, so a
				// container that they share breaks one of the models.
				bms[1-s], models[1-s] = b.CloneRange(lo, hi), m.intersect(model{{lo, hi}})
				checkModel(t, "a range of a bitmap", bms[1-s], models[1-s])
			case 9:
				back, err := DecodeRoaring(b.Encode())
				if err != nil {
					t.Fatalf("DecodeRoaring: %v", err)
				}
				b = back
			}
			bms[s], models[s] = b, m
			checkModel(t, "after an operation", b, m)
		}
		// Iteration agrees with the runs, for a set small enough to list.
		for i, b := range bms {
			if models[i].count(0, math.MaxUint64) > 300_000 {
				continue
			}
			var forward []uint64
			for v := range b.All() {
				forward = append(forward, v)
			}
			var want []uint64
			for _, iv := range models[i] {
				for v := iv.lo; v < iv.hi; v++ {
					want = append(want, v)
				}
			}
			if !slices.Equal(forward, want) {
				t.Fatalf("All gives %d row IDs, want %d", len(forward), len(want))
			}
			var backward []uint64
			for v := range b.Backward() {
				backward = append(backward, v)
			}
			slices.Reverse(want)
			if !slices.Equal(backward, want) {
				t.Fatalf("Backward gives %d row IDs, want %d", len(backward), len(want))
			}
		}
	})
}

// FuzzDecodeRoaring decodes arbitrary bytes. A decode either fails with
// errNotCanonical, or gives a bitmap in the form that the methods keep,
// whose encoding is the same bytes.
func FuzzDecodeRoaring(f *testing.F) {
	b := NewRoaring()
	b.AddRange(5, 1<<20)
	b.Add(3 << 20)
	for v := uint64(4 << 20); v < 4<<20+10_000; v += 3 {
		b.Add(v)
	}
	b.AddRange(5<<20, 5<<20+100)
	b.AddRange(5<<20+200, 5<<20+300)
	f.Add(b.Encode())
	f.Add([]byte{})
	f.Add([]byte{1, 0, roaringTagSpan, 0})
	f.Add([]byte{2, 0, roaringTagSpan, 0, 0, roaringTagSpan, 0})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0x0f, 0, roaringTagArray, 0xff, 0x1f})
	f.Fuzz(func(t *testing.T, data []byte) {
		var got *RoaringBitmap
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 24, func() {
			got, err = DecodeRoaring(data)
		})
		if err != nil {
			if !errors.Is(err, errNotCanonical) {
				t.Fatalf("DecodeRoaring returned %v, want an error with %v", err, errNotCanonical)
			}
			return
		}
		checkForm(t, "decoded", got)
		fuzzcheck.SameBytes(t, "roaring bitmap", data, got.Encode())
	})
}

// TestAddRangeMakesOneSpanOfTheFullChunks adds a range of more than a
// billion row IDs. The bitmap has one span and the two partial chunks at its
// edges, however long the range is, and so does its encoding.
func TestAddRangeMakesOneSpanOfTheFullChunks(t *testing.T) {
	b := NewRoaring()
	b.AddRange(10, 1<<40+7)
	if len(b.entries) != 3 || b.entries[1].c != nil {
		t.Fatalf("the range has %d entries, want a container, a span, and a container", len(b.entries))
	}
	if n := len(b.Encode()); n > 32 {
		t.Errorf("the encoding has %d bytes, want at most 32", n)
	}
	// A range that ends at the end of a chunk joins the span.
	b.AddRange(1<<40+7, 1<<40+1<<16)
	b.AddRange(0, 10)
	if len(b.entries) != 1 || b.entries[0].c != nil || b.entries[0].n != 1<<24+1 {
		t.Fatalf("after the edges are full, the bitmap has %d entries, want one span of %d chunks", len(b.entries), 1<<24+1)
	}
	// A removal in the middle splits the span around one container.
	b.Remove(1 << 30)
	if len(b.entries) != 3 || b.CountRange(0, 1<<41) != 1<<40+1<<16-1 {
		t.Fatalf("after a removal, the bitmap has %d entries and %d row IDs", len(b.entries), b.CountRange(0, 1<<41))
	}
	b.Add(1 << 30)
	if len(b.entries) != 1 {
		t.Fatalf("after the row ID is back, the bitmap has %d entries, want 1", len(b.entries))
	}
	clone := b.Clone()
	clone.AndNot(b)
	if !clone.IsEmpty() {
		t.Error("a span less itself is not empty")
	}
}

// TestAddFillsAChunkIntoASpan adds the row IDs of a chunk one by one between
// two spans. When the chunk is full, the three become one span.
func TestAddFillsAChunkIntoASpan(t *testing.T) {
	b := NewRoaring()
	b.AddRange(0, 1<<16)
	b.AddRange(2<<16, 3<<16)
	for v := uint64(1 << 16); v < 2<<16; v++ {
		b.Add(v)
	}
	checkForm(t, "filled", b)
	if len(b.entries) != 1 || b.entries[0].c != nil || b.entries[0].n != 3 {
		t.Fatalf("the bitmap has %d entries, want one span of 3 chunks", len(b.entries))
	}
}

// TestTheLastRowIDEndsItsRunAtZero adds the last row ID. Its run ends at 0,
// as the end of a run after the last row ID wraps.
func TestTheLastRowIDEndsItsRunAtZero(t *testing.T) {
	b := NewRoaring()
	b.AddRange(math.MaxUint64-(1<<17), math.MaxUint64)
	b.Add(math.MaxUint64)
	checkForm(t, "top", b)
	var got []interval
	for lo, hi := range b.Ranges() {
		got = append(got, interval{lo, hi})
	}
	if want := []interval{{math.MaxUint64 - 1<<17, 0}}; !slices.Equal(got, want) {
		t.Errorf("Ranges = %v, want %v", got, want)
	}
	if !b.Contains(math.MaxUint64) || b.CountRange(0, math.MaxUint64) != 1<<17 {
		t.Errorf("the last row IDs are not all in the bitmap")
	}
	back, err := DecodeRoaring(b.Encode())
	if err != nil || !bytes.Equal(back.Encode(), b.Encode()) {
		t.Errorf("DecodeRoaring of the last row IDs: %v", err)
	}
}

// TestDecodeRoaringRefusesOtherForms decodes encodings that hold a set in
// another form than the canonical one, or that do not hold a set.
func TestDecodeRoaringRefusesOtherForms(t *testing.T) {
	u := func(v uint64) []byte { return binary.AppendUvarint(nil, v) }
	cat := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	full := make([]byte, roaringBitsetWords*8)
	for i := range full {
		full[i] = 0xff
	}
	cases := map[string][]byte{
		"two spans that touch":       cat(u(2), u(0), []byte{roaringTagSpan}, u(0), u(0), []byte{roaringTagSpan}, u(0)),
		"a full run container":       cat(u(1), u(0), []byte{roaringTagRun}, u(0), []byte{0, 0, 0xff, 0xff}),
		"a full bitmap":              cat(u(1), u(0), []byte{roaringTagBitmap}, full),
		"an array that is a run":     cat(u(1), u(0), []byte{roaringTagArray}, u(2), []byte{1, 0, 2, 0, 3, 0}),
		"an array out of order":      cat(u(1), u(0), []byte{roaringTagArray}, u(1), []byte{5, 0, 1, 0}),
		"runs that touch":            cat(u(1), u(0), []byte{roaringTagRun}, u(1), []byte{0, 0, 0, 0, 1, 0, 0, 0}),
		"a varint with a long form":  cat([]byte{0x81, 0x00}, u(0), []byte{roaringTagSpan}, u(0)),
		"a byte after the entries":   cat(u(1), u(0), []byte{roaringTagSpan}, u(0), []byte{0}),
		"a span past the last chunk": cat(u(1), u(maxChunks-1), []byte{roaringTagSpan}, u(1)),
		"a tag with no meaning":      cat(u(1), u(0), []byte{9}, u(0)),
		"no entry":                   u(0),
		"more entries than bytes":    cat(u(1<<40), u(0), []byte{roaringTagSpan}, u(0)),
		"an array of many offsets":   cat(u(1), u(0), []byte{roaringTagArray}, u(1<<30), []byte{0, 0}),
	}
	for name, data := range cases {
		if _, err := DecodeRoaring(data); !errors.Is(err, errNotCanonical) {
			t.Errorf("%s: DecodeRoaring returned %v, want an error with %v", name, err, errNotCanonical)
		}
	}
}

func TestForEachChunkSpan(t *testing.T) {
	type chunkSpan struct{ start, end uint64 }
	collect := func(b *RoaringBitmap, limit int) []chunkSpan {
		var out []chunkSpan
		b.ForEachChunkSpan(func(start, end uint64) bool {
			out = append(out, chunkSpan{start, end})
			return limit <= 0 || len(out) < limit
		})
		return out
	}

	if got := collect(nil, 0); len(got) != 0 {
		t.Fatalf("nil ForEachChunkSpan = %v, want empty", got)
	}
	if got := collect(NewRoaring(), 0); len(got) != 0 {
		t.Fatalf("empty ForEachChunkSpan = %v, want empty", got)
	}

	b := NewRoaring()
	// chunk 0: array container
	b.Add(1)
	b.Add(5)
	b.Add(17)
	// chunk 2: bitset container (32,768 alternating bits)
	for low := uint64(0); low < containerBits; low += 2 {
		b.Add(2<<16 | low)
	}
	// chunk 4: run container
	b.AddRange(4<<16|100, 4<<16|201)
	b.AddRange(4<<16|500, 4<<16|601)
	// chunks 10..15: multi-chunk full span
	b.AddRange(10<<16, 16<<16)
	// chunk 20: single full chunk span
	b.AddRange(20<<16, 21<<16)
	// chunk 2^48-1: partial container holding math.MaxUint64
	b.Add(math.MaxUint64 - 1)
	b.Add(math.MaxUint64)
	b.RunOptimize()

	if _, ok := b.entries[0].c.(*arrayContainer); !ok {
		t.Fatalf("entry 0 = %T, want *arrayContainer", b.entries[0].c)
	}
	if _, ok := b.entries[1].c.(*bitsetContainer); !ok {
		t.Fatalf("entry 1 = %T, want *bitsetContainer", b.entries[1].c)
	}
	if _, ok := b.entries[2].c.(*runContainer); !ok {
		t.Fatalf("entry 2 = %T, want *runContainer", b.entries[2].c)
	}
	if b.entries[3].c != nil || b.entries[3].n != 6 {
		t.Fatalf("entry 3 = %+v, want full span of 6 chunks", b.entries[3])
	}
	if b.entries[4].c != nil || b.entries[4].n != 1 {
		t.Fatalf("entry 4 = %+v, want full span of 1 chunk", b.entries[4])
	}

	want := []chunkSpan{
		{0, 1},
		{2, 3},
		{4, 5},
		{10, 16},
		{20, 21},
		{maxChunks - 1, maxChunks},
	}
	if got := collect(b, 0); !slices.Equal(got, want) {
		t.Fatalf("ForEachChunkSpan = %v, want %v", got, want)
	}
	if got := collect(b, 1); !slices.Equal(got, want[:1]) {
		t.Fatalf("ForEachChunkSpan early stop (1) = %v, want %v", got, want[:1])
	}
	if got := collect(b, 2); !slices.Equal(got, want[:2]) {
		t.Fatalf("ForEachChunkSpan early stop (2) = %v, want %v", got, want[:2])
	}

	top := NewRoaring()
	top.AddRange((maxChunks-3)<<16, math.MaxUint64)
	top.Add(math.MaxUint64)
	wantTop := []chunkSpan{{maxChunks - 3, maxChunks}}
	if got := collect(top, 0); !slices.Equal(got, wantTop) {
		t.Fatalf("top full span ForEachChunkSpan = %v, want %v", got, wantTop)
	}
}
