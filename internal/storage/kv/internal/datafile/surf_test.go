package datafile

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// oracleOverlaps returns whether any sorted key in keys lies in rng.
func oracleOverlaps(keys [][]byte, rng base.Range) bool {
	if rng.IsEmpty() {
		return false
	}
	i, _ := slices.BinarySearchFunc(keys, rng.Lower, bytes.Compare)
	return i < len(keys) && rng.Upper.After(keys[i])
}

func buildDecodedSuRF(t *testing.T, keys [][]byte) (surf, []byte) {
	t.Helper()
	var sb surfBuilder
	for _, k := range keys {
		sb.add(k)
	}
	raw := appendSuRF(nil, sb.build())
	sf, n, err := decodeSuRF(raw)
	if err != nil {
		t.Fatalf("decodeSuRF failed: %v", err)
	}
	if int(n) != len(raw) {
		t.Fatalf("decodeSuRF consumed %d bytes, want %d", n, len(raw))
	}
	if !bytes.Equal(raw, appendSuRF(nil, sf)) {
		t.Fatal("SuRF round-trip bytes mismatch")
	}
	return sf, raw
}

func TestSuRFZeroFalseNegativesAcrossKeyShapes(t *testing.T) {
	rng := rand.New(rand.NewPCG(760, 1))
	checkSet := func(t *testing.T, keys [][]byte) {
		t.Helper()
		sf, _ := buildDecodedSuRF(t, keys)
		// Build a rich set of probe boundaries around every key.
		bounds := [][]byte{nil, {}, {0}, {0xff}, {0xff, 0xff}}
		for _, k := range keys {
			bounds = append(bounds, k, base.KeyAfter(k))
			if len(k) > 0 {
				bounds = append(bounds, k[:len(k)-1])
				dec := slices.Clone(k)
				if dec[len(dec)-1] > 0 {
					dec[len(dec)-1]--
					bounds = append(bounds, dec)
				}
				inc := slices.Clone(k)
				if inc[len(inc)-1] < 0xff {
					inc[len(inc)-1]++
					bounds = append(bounds, inc)
				}
			}
			bounds = append(bounds, append(slices.Clone(k), 'm'))
		}
		// Point ranges for every present key must return true.
		for _, k := range keys {
			r := base.Range{Lower: k, Upper: base.UpperAt(base.KeyAfter(k))}
			if !sf.mayOverlap(r) {
				t.Fatalf("false negative on point range for key %q", k)
			}
		}
		// Check random bounded and unbounded ranges against the exact oracle.
		for range 500 {
			lo := bounds[rng.IntN(len(bounds))]
			up := base.NoUpper()
			if rng.IntN(4) > 0 {
				up = base.UpperAt(bounds[rng.IntN(len(bounds))])
			}
			r := base.Range{Lower: lo, Upper: up}
			want := oracleOverlaps(keys, r)
			got := sf.mayOverlap(r)
			if want && !got {
				t.Fatalf("false negative for range [%q, %v) on %d keys", lo, up, len(keys))
			}
		}
	}

	t.Run("empty key only", func(t *testing.T) {
		checkSet(t, [][]byte{{}})
	})
	t.Run("empty key with siblings and prefix chains", func(t *testing.T) {
		checkSet(t, [][]byte{{}, {0}, {0, 0}, {0, 1}, []byte("a"), []byte("ab"), []byte("abc"), []byte("b"), {0xff}, {0xff, 0xff}})
	})
	t.Run("tiny counts 1..100", func(t *testing.T) {
		for n := 1; n <= 100; n++ {
			its := randomItems(rng, n)
			keys := make([][]byte, len(its))
			for i, it := range its {
				keys[i] = it.Key
			}
			checkSet(t, keys)
		}
	})
	t.Run("64-byte shared prefixes on 4 KiB keys", func(t *testing.T) {
		var keys [][]byte
		// Two 64-byte prefixes sharing 63 bytes force leaves all the way to
		// depth 64; multiple keys under the first 64-byte prefix must clear
		// hasSuffix at depth 64 so keys past the first suffix byte are found.
		p63 := bytes.Repeat([]byte{'P'}, 63)
		for _, b63 := range []byte{'A', 'B'} {
			p64 := append(slices.Clone(p63), b63)
			for s := range 8 {
				k := append(slices.Clone(p64), byte('a'+s))
				k = append(k, bytes.Repeat([]byte{'x'}, 4096-len(k))...)
				keys = append(keys, k)
			}
		}
		// Add a single unique 64-byte-prefix key (exact 64B) and one with suffix.
		keys = append(keys,
			append(slices.Clone(p63), 'C'),
			append(append(slices.Clone(p63), 'D'), 'Z', '1'),
		)
		slices.SortFunc(keys, bytes.Compare)
		checkSet(t, keys)
	})
	t.Run("63-byte shared prefix pairs", func(t *testing.T) {
		var keys [][]byte
		for p := range 50 {
			prefix := append([]byte{byte(p)}, bytes.Repeat([]byte{'M'}, 62)...)
			keys = append(keys,
				append(slices.Clone(prefix), 0x00, 0x10),
				append(slices.Clone(prefix), 0xff, 0x20),
			)
		}
		slices.SortFunc(keys, bytes.Compare)
		checkSet(t, keys)
	})
}

func TestSuRFPrunesAbsentRanges(t *testing.T) {
	// Secondary-index / unique-index / REF back-link style keys with gaps.
	var keys [][]byte
	for i := range 200 {
		keys = append(keys, fmt.Appendf(nil, "idx/t01/k%06d/row%06d", 2*i, i))
	}
	sf, _ := buildDecodedSuRF(t, keys)
	pruned := 0
	for i := range 199 {
		lo := fmt.Appendf(nil, "idx/t01/k%06d/", 2*i+1)
		hi := fmt.Appendf(nil, "idx/t01/k%06d0", 2*i+1)
		if !sf.mayOverlap(base.Range{Lower: lo, Upper: base.UpperAt(hi)}) {
			pruned++
		}
	}
	if pruned < 190 {
		t.Fatalf("SuRF pruned %d / 199 absent prefix ranges, want >= 190", pruned)
	}

	// Verify 8-bit real suffix prunes gaps immediately before/after a leaf's suffix byte.
	sf2, _ := buildDecodedSuRF(t, [][]byte{[]byte("ab5x"), []byte("ad5x")})
	if sf2.mayOverlap(base.Range{Lower: []byte("ab0"), Upper: base.UpperAt([]byte("ab5"))}) {
		t.Fatal("SuRF suffix failed to prune range strictly before suffix byte")
	}
	if sf2.mayOverlap(base.Range{Lower: []byte("ab6"), Upper: base.UpperAt([]byte("ad5"))}) {
		t.Fatal("SuRF suffix failed to prune range strictly after suffix byte")
	}
	if !sf2.mayOverlap(base.Range{Lower: []byte("ab5"), Upper: base.UpperAt([]byte("ab6"))}) {
		t.Fatal("SuRF false negative on range matching suffix byte")
	}
}

func TestFilterSizeStaysWithin48BytesPerItem(t *testing.T) {
	// Worst-case shape: pairs sharing 63-byte prefixes.
	for _, pairs := range []int{10, 100, 500} {
		var fb filterBuilder
		for i := range pairs {
			p63 := append([]byte{byte(i >> 8), byte(i)}, bytes.Repeat([]byte{'p'}, 61)...)
			fb.add(append(slices.Clone(p63), 0, 'a'))
			fb.add(append(slices.Clone(p63), 1, 'b'))
		}
		raw := fb.build()
		n := 2 * pairs
		limit := filterItemOverhead*n + filterFixedSize
		if len(raw) > limit {
			t.Fatalf("filter for %d adversarial keys = %d bytes, exceeds bound %d (%d B/item + %d)", n, len(raw), limit, filterItemOverhead, filterFixedSize)
		}
	}
}

func TestDecodeSuRFRefusesCorruptPayloads(t *testing.T) {
	// Build a high-fanout trie that uses both LOUDS-Dense (root) and LOUDS-Sparse.
	var denseKeys [][]byte
	for i := range 64 {
		denseKeys = append(denseKeys, []byte{byte(i), 'a', '1'})
		if i == 0 {
			denseKeys = append(denseKeys, []byte{byte(i), 'b', '2'})
		}
	}
	sfDense, goodDense := buildDecodedSuRF(t, denseKeys)
	if sfDense.denseLevels != 1 || sfDense.numDenseNodes != 1 || sfDense.numSparseEdges != 2 {
		t.Fatalf("unexpected dense+sparse shape: denseLevels=%d numDenseNodes=%d numSparseEdges=%d", sfDense.denseLevels, sfDense.numDenseNodes, sfDense.numSparseEdges)
	}
	// goodDense layout:
	// [0] denseLevels=1
	// [1..4] numDenseNodes=1
	// [5..8] numSparseEdges=2
	// [9..40] dLabels (32B)
	// [41..72] dHasChild (32B)
	// [73] dIsPrefixKey (1B, 1 bit used)
	// [74..75] sLabels (2B: 'a', 'b')
	// [76] sHasChild (1B, 2 bits used)
	// [77] sLouds (1B, 2 bits used)
	// [78] sIsPrefixKey (1B, 1 bit used)
	// [79..87] hasSuffix (9B, 65 bits used: 63 dense leaves + 2 sparse leaves)
	// [88..] suffixes (65B)
	cases := []struct {
		name string
		mut  func([]byte) []byte
		want string
	}{
		{"short header", func(b []byte) []byte { return b[:surfHeaderSize-1] }, "fewer than"},
		{"denseLevels too large", func(b []byte) []byte { b[0] = maxTrieDepth + 1; return b }, "more than"},
		{"denseLevels mismatch", func(b []byte) []byte { b[0] = 0; return b }, "dense levels"},
		{"empty trie", func(b []byte) []byte { return make([]byte, surfHeaderSize) }, "empty"},
		{"dHasChild without dLabels", func(b []byte) []byte { b[41+31] |= 0x80; return b }, "without a label bit"},
		{"unpadded dIsPrefixKey trailing bit", func(b []byte) []byte { b[73] |= 0x02; return b }, "non-zero trailing bits"},
		{"unpadded sHasChild trailing bit", func(b []byte) []byte { b[76] |= 0x04; return b }, "non-zero trailing bits"},
		{"unpadded sLouds trailing bit", func(b []byte) []byte { b[77] |= 0x04; return b }, "non-zero trailing bits"},
		{"sLouds starts with 0", func(b []byte) []byte { b[77] &^= 1; return b }, "does not start with 1"},
		{"inconsistent sparse node count", func(b []byte) []byte { b[77] |= 0x02; return b }, "sparse nodes"},
		{"unpadded sIsPrefixKey trailing bit", func(b []byte) []byte { b[78] |= 0x02; return b }, "non-zero trailing bits"},
		{"unpadded hasSuffix trailing bit", func(b []byte) []byte { b[87] |= 0x02; return b }, "non-zero trailing bits"},
		{"unsorted sparse labels", func(b []byte) []byte { b[74], b[75] = b[75], b[74]; return b }, "unsorted labels"},
		{"truncated suffixes", func(b []byte) []byte { return b[:len(b)-1] }, "suffixes"},
		{"huge dense node count", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[1:5], 1<<28)
			return b
		}, "too many dense nodes"},
		{"dangling dense child without sparse", func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[5:9], 0)
			return b[:74]
		}, "dangling dense child"},
		{"dense node with no edges and not prefix key", func(b []byte) []byte {
			var z []byte
			z = append(z, 1)
			z = binary.LittleEndian.AppendUint32(z, 1)
			z = binary.LittleEndian.AppendUint32(z, 0)
			z = append(z, make([]byte, 32+32+1)...)
			return z
		}, "has no edges"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := c.mut(slices.Clone(goodDense))
			if _, _, err := decodeSuRF(b); !isCorrupted(err) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("decodeSuRF = %v, want corrupted data containing %q", err, c.want)
			}
		})
	}
}

func TestSuRFActivatesDenseLevelsOnHighFanout(t *testing.T) {
	var keys [][]byte
	for i := range 256 {
		keys = append(keys, []byte{byte(i), 'a', '1'}, []byte{byte(i), 'b', '2'})
	}
	sf, _ := buildDecodedSuRF(t, keys)
	if sf.denseLevels < 1 {
		t.Fatalf("high-fanout trie has denseLevels = %d, want >= 1", sf.denseLevels)
	}
	for _, k := range keys {
		if !sf.mayOverlap(base.Range{Lower: k, Upper: base.UpperAt(base.KeyAfter(k))}) {
			t.Fatalf("false negative on dense+sparse trie for key %x", k)
		}
	}
	// Query absent gap between 'a' and 'b' at depth 1 (in sparse under dense root).
	for i := range 256 {
		lo := []byte{byte(i), 'a', '2'}
		hi := []byte{byte(i), 'b', '2'}
		if sf.mayOverlap(base.Range{Lower: lo, Upper: base.UpperAt(hi)}) {
			t.Fatalf("dense+sparse trie failed to prune absent range [%x, %x)", lo, hi)
		}
	}
}

func TestSuRFBuilderKeyClampsSlice(t *testing.T) {
	var b surfBuilder
	for _, key := range []string{"alpha", "beta", "gamma"} {
		b.add([]byte(key))
	}
	first := b.key(0)
	if cap(first) != len(first) {
		t.Fatalf("cap(b.key(0)) = %d, len = %d, want equal", cap(first), len(first))
	}
	_ = append(first, []byte("ZZZZZ")...)
	if got := string(b.key(1)); got != "beta" {
		t.Fatalf("b.key(1) after append to b.key(0) = %q, want %q", got, "beta")
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = b.key(0) }); allocs != 0 {
		t.Fatalf("b.key(0) allocated %.2f times per run, want 0", allocs)
	}
}
