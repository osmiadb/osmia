package bitmap

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func checkRoaringMatchesModel(t *testing.T, label string, rb *RoaringBitmap, model map[uint64]struct{}) {
	t.Helper()
	// Exact ByteSize invariant.
	savedBytes := rb.ByteSize()
	rb.recomputeBytes()
	if savedBytes != rb.ByteSize() {
		t.Fatalf("%s: tracked ByteSize=%d, recomputed=%d", label, savedBytes, rb.ByteSize())
	}
	if len(model) == 0 {
		if !rb.IsEmpty() || rb.Cardinality() != 0 || rb.ByteSize() != 0 {
			t.Fatalf("%s: empty bitmap state empty=%v card=%d bytes=%d", label, rb.IsEmpty(), rb.Cardinality(), rb.ByteSize())
		}
		return
	}
	if rb.IsEmpty() {
		t.Fatalf("%s: expected non-empty bitmap (%d elems)", label, len(model))
	}
	if rb.Cardinality() != uint64(len(model)) {
		t.Fatalf("%s: Cardinality=%d, want %d", label, rb.Cardinality(), len(model))
	}
	if rb.ByteSize() <= 0 {
		t.Fatalf("%s: non-empty bitmap has ByteSize=%d", label, rb.ByteSize())
	}

	want := make([]uint64, 0, len(model))
	for k := range model {
		want = append(want, k)
	}
	slices.Sort(want)

	// Forward iteration via All().
	got := make([]uint64, 0, len(want))
	for id := range rb.All() {
		got = append(got, id)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s: All() mismatch: got %d elems, want %d", label, len(got), len(want))
	}

	// Reverse iteration via Backward().
	gotRev := make([]uint64, 0, len(want))
	for id := range rb.Backward() {
		gotRev = append(gotRev, id)
	}
	slices.Reverse(want)
	if !slices.Equal(gotRev, want) {
		t.Fatalf("%s: Backward() mismatch: got %d elems, want %d", label, len(gotRev), len(want))
	}
}

// makeTypedRoaring builds a RoaringBitmap whose container at high has the
// requested concrete type ("array", "bitset", or "run") along with its exact model.
func makeTypedRoaring(t *testing.T, kind string, high uint64, seed uint64) (*RoaringBitmap, map[uint64]struct{}) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	rb := NewRoaring()
	model := map[uint64]struct{}{}
	base := high << 16

	switch kind {
	case "array":
		for range 120 {
			v := uint16(rng.IntN(65536))
			rb.Add(base | uint64(v))
			model[base|uint64(v)] = struct{}{}
		}
		if _, ok := rb.entries[0].c.(*arrayContainer); !ok {
			t.Fatalf("expected arrayContainer, got %T", rb.entries[0].c)
		}
	case "bitset":
		// > 4096 scattered bits so it stays a bitsetContainer even after optimization.
		for i := range uint32(65536) {
			if rng.IntN(5) == 0 {
				rb.Add(base | uint64(i))
				model[base|uint64(i)] = struct{}{}
			}
		}
		if _, ok := rb.entries[0].c.(*bitsetContainer); !ok {
			t.Fatalf("expected bitsetContainer, got %T", rb.entries[0].c)
		}
	case "run":
		// 12 disjoint runs of ~300..800 bits each.
		for r := range 12 {
			start := uint32(r*5000 + rng.IntN(500))
			length := uint32(300 + rng.IntN(500))
			for k := range length {
				rb.Add(base | uint64(start+k))
				model[base|uint64(start+k)] = struct{}{}
			}
		}
		rb.RunOptimize()
		if _, ok := rb.entries[0].c.(*runContainer); !ok {
			t.Fatalf("expected runContainer, got %T", rb.entries[0].c)
		}
	default:
		t.Fatalf("unknown kind %q", kind)
	}
	checkRoaringMatchesModel(t, "build-"+kind, rb, model)
	return rb, model
}

func TestRoaringAllContainerPairsAlgebra(t *testing.T) {
	kinds := []string{"array", "bitset", "run"}
	for _, ka := range kinds {
		for _, kb := range kinds {
			t.Run(ka+"_"+kb, func(t *testing.T) {
				a, ma := makeTypedRoaring(t, ka, 5, 101)
				b, mb := makeTypedRoaring(t, kb, 5, 202)

				// Or: a ∪ b (ensure b is not mutated).
				bSnap := b.Clone()
				orBM := a.Clone()
				orBM.Or(b)
				orModel := map[uint64]struct{}{}
				for k := range ma {
					orModel[k] = struct{}{}
				}
				for k := range mb {
					orModel[k] = struct{}{}
				}
				checkRoaringMatchesModel(t, "Or", orBM, orModel)
				checkRoaringMatchesModel(t, "b unchanged after Or", b, mb)
				if b.Cardinality() != bSnap.Cardinality() {
					t.Fatal("Or mutated other bitmap")
				}

				// And: a ∩ b.
				andBM := a.Clone()
				andBM.And(b)
				andModel := map[uint64]struct{}{}
				for k := range ma {
					if _, ok := mb[k]; ok {
						andModel[k] = struct{}{}
					}
				}
				checkRoaringMatchesModel(t, "And", andBM, andModel)
				checkRoaringMatchesModel(t, "b unchanged after And", b, mb)

				// AndNot: a \ b.
				diffBM := a.Clone()
				diffBM.AndNot(b)
				diffModel := map[uint64]struct{}{}
				for k := range ma {
					if _, ok := mb[k]; !ok {
						diffModel[k] = struct{}{}
					}
				}
				checkRoaringMatchesModel(t, "AndNot", diffBM, diffModel)
				checkRoaringMatchesModel(t, "b unchanged after AndNot", b, mb)
			})
		}
	}
}

func TestRoaringChunkIngestionHighRowIDsAndEdgeCases(t *testing.T) {
	rb := NewRoaring()
	model := map[uint64]struct{}{}

	// Ingest disk chunks across multiple 65,536-bit containers including near MaxUint64.
	chunkIDs := []uint64{
		0,
		1,
		15, // last sub-chunk of high=0
		16, // first sub-chunk of high=1
		(1 << 20) + 7,
		(math.MaxUint64 >> ChunkShift), // highest possible 4,096-bit chunk!
	}
	for i, cid := range chunkIDs {
		var c Chunk
		switch i % 3 {
		case 0: // Array chunk
			for _, off := range []uint16{0, 17, 4095} {
				c.Set(off)
				model[(cid<<ChunkShift)|uint64(off)] = struct{}{}
			}
		case 1: // Run chunk
			for off := uint16(100); off < 3500; off++ {
				c.Set(off)
				model[(cid<<ChunkShift)|uint64(off)] = struct{}{}
			}
		case 2: // Bitmap chunk
			for off := uint16(0); off < ChunkBits; off += 7 {
				c.Set(off)
				model[(cid<<ChunkShift)|uint64(off)] = struct{}{}
			}
		}
		if err := rb.AddChunk(cid, c.Encode()); err != nil {
			t.Fatalf("AddChunk(%d): %v", cid, err)
		}
	}
	checkRoaringMatchesModel(t, "after AddChunk", rb, model)

	// Verify Contains for boundary row IDs including math.MaxUint64.
	if !rb.Contains(math.MaxUint64) && (len(chunkIDs)-1)%3 == 0 {
		t.Fatal("expected math.MaxUint64 to be present")
	}
	for id := range model {
		if !rb.Contains(id) {
			t.Fatalf("Contains(%d) = false, want true", id)
		}
	}
	if rb.Contains(123456789) {
		t.Fatal("Contains(absent) = true")
	}

	// Early stop on All() and Backward().
	var first3 []uint64
	for id := range rb.All() {
		first3 = append(first3, id)
		if len(first3) == 3 {
			break
		}
	}
	if len(first3) != 3 || first3[0] >= first3[1] || first3[1] >= first3[2] {
		t.Fatalf("early stop All() = %v", first3)
	}
	var last3 []uint64
	for id := range rb.Backward() {
		last3 = append(last3, id)
		if len(last3) == 3 {
			break
		}
	}
	if len(last3) != 3 || last3[0] <= last3[1] || last3[1] <= last3[2] {
		t.Fatalf("early stop Backward() = %v", last3)
	}

	// Self-aliasing and nil safety.
	beforeCard := rb.Cardinality()
	rb.Or(nil)
	rb.Or(rb)
	rb.And(rb)
	rb.AndNot(nil)
	if rb.Cardinality() != beforeCard {
		t.Fatalf("self/nil no-op changed cardinality from %d to %d", beforeCard, rb.Cardinality())
	}
	cp := rb.Clone()
	cp.AndNot(cp)
	if !cp.IsEmpty() || cp.ByteSize() != 0 {
		t.Fatalf("AndNot(self) did not clear bitmap: empty=%v bytes=%d", cp.IsEmpty(), cp.ByteSize())
	}
	cp2 := rb.Clone()
	cp2.And(nil)
	if !cp2.IsEmpty() || cp2.ByteSize() != 0 {
		t.Fatalf("And(nil) did not clear bitmap: empty=%v bytes=%d", cp2.IsEmpty(), cp2.ByteSize())
	}

	// AddChunk rejects corrupt chunk bytes.
	if err := rb.AddChunk(0, []byte{0xff}); err == nil {
		t.Fatal("AddChunk accepted corrupt chunk")
	}

	// Removing every element drops ByteSize back to 0.
	for id := range model {
		rb.Remove(id)
	}
	checkRoaringMatchesModel(t, "after removing all", rb, nil)
}

func TestRoaringAddRemoveTransitionsAndRunSplit(t *testing.T) {
	rb := NewRoaring()
	model := map[uint64]struct{}{}

	// Promote array -> bitset by adding > 4096 isolated bits, then demote back to array.
	for i := range uint64(4200) {
		id := i * 2
		rb.Add(id)
		model[id] = struct{}{}
	}
	if _, ok := rb.entries[0].c.(*bitsetContainer); !ok {
		t.Fatalf("expected promotion to bitsetContainer, got %T", rb.entries[0].c)
	}
	checkRoaringMatchesModel(t, "promoted bitset", rb, model)

	for i := range uint64(200) {
		id := i * 2
		rb.Remove(id)
		delete(model, id)
	}
	if _, ok := rb.entries[0].c.(*arrayContainer); !ok {
		t.Fatalf("expected demotion to arrayContainer at 4000 bits, got %T", rb.entries[0].c)
	}
	checkRoaringMatchesModel(t, "demoted array", rb, model)

	// Test runContainer split, trim-left, trim-right, merge-left, merge-right, merge-both.
	runBM := NewRoaring()
	runModel := map[uint64]struct{}{}
	for i := uint64(100); i <= 200; i++ {
		runBM.Add(i)
		runModel[i] = struct{}{}
	}
	runBM.RunOptimize()
	if _, ok := runBM.entries[0].c.(*runContainer); !ok {
		t.Fatalf("expected runContainer, got %T", runBM.entries[0].c)
	}
	for _, id := range []uint64{100, 200, 150, 151} {
		runBM.Remove(id)
		delete(runModel, id)
	}
	checkRoaringMatchesModel(t, "run after split/trim", runBM, runModel)
	for _, id := range []uint64{100, 200, 150, 151} {
		runBM.Add(id)
		runModel[id] = struct{}{}
	}
	checkRoaringMatchesModel(t, "run after merge", runBM, runModel)
}
