package datafile

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// maxKey is the largest key that the Table / State layer writes.
const maxKey = 4 << 10

// longKey returns a key of maxKey bytes: head, then the byte 'p', and then
// tail.
func longKey(head, tail []byte) []byte {
	k := append([]byte(nil), head...)
	k = append(k, bytes.Repeat([]byte{'p'}, maxKey-len(head)-len(tail))...)
	return append(k, tail...)
}

// longPrefixCase is a list of items of keys of maxKey bytes whose
// neighbours share long prefixes.
type longPrefixCase struct {
	name  string
	items []base.Item
}

// longPrefixCases returns the cases with empty values, and with values of
// 4 KiB, so that each key fills a data block of the fixed values:
//
//   - keys that share all but their last byte with their neighbours;
//   - keys that share all but their last 2 bytes;
//   - pairs of keys that share all but their last byte, while the pairs
//     differ in their first bytes.
func longPrefixCases() []longPrefixCase {
	shapes := []struct {
		name string
		n    int
		key  func(i int) []byte
	}{
		{"keys that share all but their last byte", 256, func(i int) []byte { return longKey(nil, []byte{byte(i)}) }},
		{"keys that share all but their last 2 bytes", 1000, func(i int) []byte { return longKey(nil, []byte{byte(i >> 8), byte(i)}) }},
		{"pairs that share all but their last byte", 1000, func(i int) []byte {
			return longKey([]byte{byte(i >> 9), byte(i >> 1)}, []byte{byte(i & 1)})
		}},
	}
	var out []longPrefixCase
	for _, s := range shapes {
		for _, size := range []int{0, 4 << 10} {
			var items []base.Item
			for i := range s.n {
				items = append(items, base.Item{Key: s.key(i), Kind: base.KindValue, Value: bytes.Repeat([]byte{'v'}, size)})
			}
			out = append(out, longPrefixCase{fmt.Sprintf("%s, values of %d bytes", s.name, size), items})
		}
	}
	return out
}

// releaseOptions are the options of a writer with the fixed values of the
// release build.
func releaseOptions() Options {
	return Options{Version: FormatVersion1, Fixed: base.LoadFixed(0), Group: firstByte, Generation: 1}
}

// runKeys returns runs of keys whose neighbours share prefixes of p bytes,
// with n keys in each run, and one short key before each run, which shares
// little with it: the case where a merge loses the prefix that the blocks of
// a run share, when the short keys come from another file.
func runKeys(p, n int) (runs, shorts []base.Item) {
	for j := range 30 {
		head := []byte{'q', byte(j >> 8), byte(j)}
		shorts = append(shorts, base.Item{Key: slices.Clone(head), Kind: base.KindValue, Value: []byte{}})
		q := append(slices.Clone(head), bytes.Repeat([]byte{'z'}, p)...)
		for i := range n {
			runs = append(runs, base.Item{Key: append(slices.Clone(q), byte(i>>8), byte(i)), Kind: base.KindValue, Value: []byte{}})
		}
	}
	return runs, shorts
}

// upperLevelKeys returns a short key, and then groups of three keys of
// almost maxKey bytes that share all but their last byte, while the groups
// differ in their first bytes. The first two keys of a group fill a data
// block, which ends at a separator of a whole key, and the next separator is
// short. Two handles fill an index block when one of them has a separator
// of a whole key. An index block that ended after each such long separator
// would put all of them into the level above.
func upperLevelKeys() []base.Item {
	out := []base.Item{{Key: []byte("a"), Kind: base.KindValue, Value: []byte{}}}
	for j := range 200 {
		q := append([]byte{'b', byte(j >> 8), byte(j)}, bytes.Repeat([]byte{'z'}, 4040)...)
		for i := range 3 {
			out = append(out, base.Item{Key: append(slices.Clone(q), byte('1'+i)), Kind: base.KindValue, Value: []byte{}})
		}
	}
	return out
}

// mergedItems returns the items of a and b in the order of their keys.
func mergedItems(a, b []base.Item) []base.Item {
	return sortedUnique(append(slices.Clone(a), b...))
}

// boundCases returns the cases of the bound of a file: the keys of the
// issue, the runs that a merge breaks, the upper levels of the index, keys
// of 4 KiB that differ early, items that are alone in their blocks, values
// in value files, and large values of many groups.
func boundCases() []longPrefixCase {
	out := longPrefixCases()
	for _, c := range []struct{ p, n int }{{700, 5}, {200, 10}, {1000, 20}} {
		runs, shorts := runKeys(c.p, c.n)
		out = append(out, longPrefixCase{fmt.Sprintf("runs of %d keys that share %d bytes, after short keys", c.n, c.p), mergedItems(runs, shorts)})
	}
	out = append(out, longPrefixCase{"groups of three keys of 4 KiB, after a short key", upperLevelKeys()})
	var early, alone, refs, groups, surf63, surf64 []base.Item
	for i := range 500 {
		early = append(early, base.Item{Key: append(fmt.Appendf(nil, "%05d", i), bytes.Repeat([]byte{'y'}, maxKey-5)...), Kind: base.KindValue, Value: []byte{}})
		alone = append(alone, base.Item{Key: fmt.Appendf(nil, "k%09d", i), Kind: base.KindValue, Value: bytes.Repeat([]byte{'v'}, 2040)})
		refs = append(refs, base.Item{Key: fmt.Appendf(nil, "r%09d", i), Kind: base.KindValueRef, Ref: base.ValueRef{File: 1, Ordinal: uint32(i), Size: 1 << 20}})
		groups = append(groups, base.Item{Key: fmt.Appendf(nil, "%c%09d", 'A'+i%50, i), Kind: base.KindValue, Value: bytes.Repeat([]byte{'v'}, 16<<10)})
	}
	// Adversarial SuRF shapes: pairs sharing 63-byte prefixes (max depth-64
	// trie edges per key) and 4 KiB keys sharing 64-byte prefixes.
	for i := range 200 {
		p63 := append([]byte{byte(i >> 8), byte(i)}, bytes.Repeat([]byte{'p'}, 61)...)
		surf63 = append(surf63,
			base.Item{Key: append(slices.Clone(p63), 0, 'x'), Kind: base.KindValue, Value: []byte{}},
			base.Item{Key: append(slices.Clone(p63), 1, 'y'), Kind: base.KindValue, Value: []byte{}},
		)
		p64 := append([]byte{byte(i >> 8), byte(i)}, bytes.Repeat([]byte{'q'}, 62)...)
		for j := range 4 {
			k := append(slices.Clone(p64), byte(j))
			k = append(k, bytes.Repeat([]byte{'z'}, maxKey-len(k))...)
			surf64 = append(surf64, base.Item{Key: k, Kind: base.KindValue, Value: []byte{}})
		}
	}
	return append(out,
		longPrefixCase{"keys of 4 KiB that differ early", early},
		longPrefixCase{"10-byte keys alone in their blocks", alone},
		longPrefixCase{"value references", refs},
		longPrefixCase{"large values of 50 groups", sortedUnique(groups)},
		longPrefixCase{"pairs sharing 63-byte prefixes", surf63},
		longPrefixCase{"4 KiB keys sharing 64-byte prefixes", surf64},
	)
}

// fileBound returns the bound of the bytes of a data file that the writer
// reported in res, with the fixed values f.
func fileBound(f base.Fixed, res Result) int64 {
	return int64(res.Properties.RawBytes) + int64(res.Properties.Items)*ItemOverhead(f) + FileOverhead(f)
}

// rawBytes returns the sum of the raw bytes of the items.
func rawBytes(f base.Fixed, items []base.Item) uint64 {
	n := uint64(0)
	for _, it := range items {
		valueLen := len(it.Value)
		if it.Kind == base.KindValueRef {
			valueLen = base.ValueRefSize
		}
		n += f.RawBytes(len(it.Key), it.Kind, valueLen)
	}
	return n
}

// TestAFileHoldsItsBound writes each case into one data file, with the fixed
// values of the release build, and with small blocks. The file has at most
// the raw bytes of its items, ItemOverhead for each item, and FileOverhead.
// Its properties count the raw bytes of its items.
func TestAFileHoldsItsBound(t *testing.T) {
	small := releaseOptions()
	small.Fixed.DataBlockSizeTarget = 512
	for _, opts := range []Options{releaseOptions(), small} {
		for _, c := range boundCases() {
			w := write(t, c.items, opts)
			if got, want := w.res.Properties.RawBytes, rawBytes(opts.Fixed, c.items); got != want {
				t.Errorf("with %s, the properties count %d raw bytes, want %d", c.name, got, want)
			}
			if size, limit := int64(len(w.bytes)), fileBound(opts.Fixed, w.res); size > limit {
				t.Errorf("with %s and blocks of %d bytes, a data file of %d items has %d bytes, more than its bound %d", c.name, opts.Fixed.DataBlockSizeTarget, len(c.items), size, limit)
			}
			checkFile(t, w, c.items)
		}
	}
}

// TestTheBoundOfAFileFindsAWriterWithoutAGuard leaves out, as a deliberate
// defect, the rule that a data block ends only after a separator that it
// pays for, and then the same rule of an index block. Each defect makes a
// case of TestAFileHoldsItsBound break the bound: the pairs of keys of 4 KiB
// get a separator of a whole key for each pair, and the groups of three keys
// put a separator of a whole key into the level above for each group.
func TestTheBoundOfAFileFindsAWriterWithoutAGuard(t *testing.T) {
	opts := releaseOptions()
	var pairs []base.Item
	for i := range 1000 {
		pairs = append(pairs, base.Item{Key: longKey([]byte{byte(i >> 9), byte(i >> 1)}, []byte{byte(i & 1)}), Kind: base.KindValue, Value: []byte{}})
	}
	for _, c := range []struct {
		name   string
		items  []base.Item
		defect func(w *Writer)
	}{
		{"no rule for the separator of a data block", pairs, func(w *Writer) { w.noBlockGuard = true }},
		{"no rule for the separator of an index block", upperLevelKeys(), func(w *Writer) { w.noIndexGuard = true }},
	} {
		w, err := Create(disk.New(vfs.NewMem(), nil), "f", opts)
		if err != nil {
			t.Fatal(err)
		}
		c.defect(w)
		for _, it := range c.items {
			if err := w.Add(it); err != nil {
				t.Fatal(err)
			}
		}
		res, err := w.Finish()
		if err != nil {
			t.Fatal(err)
		}
		if limit := fileBound(opts.Fixed, res); res.Size <= limit {
			t.Errorf("with %s, the file has %d bytes, within its bound %d", c.name, res.Size, limit)
		} else {
			t.Logf("with %s, the file has %d bytes, more than its bound %d", c.name, res.Size, limit)
		}
	}
}

// checkFile opens the file w, checks its reads against items, and checks its
// cuts.
func checkFile(t *testing.T, w written, items []base.Item) {
	t.Helper()
	r := mustOpen(t, w)
	for _, check := range readChecks(items, rand.New(rand.NewPCG(5, 5))) {
		if err := check(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := checkCuts(r); err != nil {
		t.Fatal(err)
	}
}

// prefixLen returns the length of the prefix that the keys of a block share:
// the whole key of one key, and the common prefix of the first and the last
// of more.
func prefixLen(first, last []byte, n int) int {
	if n == 1 {
		return len(first)
	}
	p := 0
	for p < len(first) && p < len(last) && first[p] == last[p] {
		p++
	}
	return p
}

// checkCuts returns an error unless the blocks of r end as the writer ends
// them: each data block but the last, and each index block but the last of
// its level, pays for its separator. The separator has at most
// freeSeparator bytes more than the bytes that the prefix of the block
// saves. The separator of an index block is its last separator, which the
// level above holds. Each index block holds two handles or more, but the
// last of its level.
func checkCuts(r *Reader) error {
	type cut struct {
		sep     []byte
		n, save int
	}
	// levels[0] are the data blocks, and levels[i] the index blocks i
	// levels above them, each in the order of the keys.
	levels := make([][]cut, r.tail.Height+1)
	var errs []error
	var walk func(x block.Index, level uint32, sep []byte)
	walk = func(x block.Index, level uint32, sep []byte) {
		n := x.Len()
		first, last := x.AppendSeparator(nil, 0), x.AppendSeparator(nil, n-1)
		height := int(r.tail.Height - level + 1)
		levels[height] = append(levels[height], cut{sep: sep, n: n, save: (n - 1) * prefixLen(first, last, n)})
		for i := range n {
			h := x.Handle(i)
			if level == r.tail.Height {
				d, blk, err := r.readData(h, uint64(r.f.Size()), FillCache{})
				if err != nil {
					errs = append(errs, err)
					return
				}
				k := d.Len()
				p := prefixLen(d.AppendKey(nil, 0), d.AppendKey(nil, k-1), k)
				levels[0] = append(levels[0], cut{sep: x.AppendSeparator(nil, i), n: k, save: (k - 1) * p})
				blk.Release()
				continue
			}
			child, blk, err := r.readIndex(h, uint64(r.f.Size()), FillCache{})
			if err != nil {
				errs = append(errs, err)
				return
			}
			walk(child, level+1, x.AppendSeparator(nil, i))
			blk.Release()
		}
	}
	walk(r.root, 1, nil)
	for height, blocks := range levels {
		what := "data block"
		if height > 0 {
			what = fmt.Sprintf("index block %d levels above the data", height)
		}
		for i, b := range blocks[:len(blocks)-1] {
			if len(b.sep) > freeSeparator+b.save {
				errs = append(errs, fmt.Errorf("the %s %d of %d entries ends at a separator of %d bytes, and its prefix saves %d bytes", what, i, b.n, len(b.sep), b.save))
			}
			if height > 0 && b.n < 2 {
				errs = append(errs, fmt.Errorf("the %s %d holds %d handle, and it is not the last of its level", what, i, b.n))
			}
		}
	}
	return errors.Join(errs...)
}

// TestTheCheckOfTheCutsFindsALongSeparator assembles two files by hand. In
// the first, each key of a pair is alone in its block, so the block of the
// first key ends at a separator of a whole key. In the second, a leaf index
// block that is not the last of its level ends at a separator of 102 bytes
// that the block does not pay for, while its data block pays for it. The check of the cuts reports each.
func TestTheCheckOfTheCutsFindsALongSeparator(t *testing.T) {
	a0, a1 := longKey([]byte("a"), []byte{0}), longKey([]byte("a"), []byte{1})
	b0 := longKey([]byte("b"), []byte{0})
	w := assemble(t, leaf([]string{string(a0), "b", string(b0)}, items(string(a0)), items(string(a1)), items(string(b0))), props(3, string(a0), string(b0)))
	err := checkCuts(mustOpen(t, w))
	if err == nil || !strings.Contains(err.Error(), "data block 0 of 1 entries ends at a separator of 4096 bytes") {
		t.Errorf("the check of a data block that ends at a separator of a whole key reports %v", err)
	}
	t.Logf("the check reports: %v", err)

	long := "b" + strings.Repeat("x", 100)
	root := node{seps: []string{long + "2", "c"}, children: []node{leaf([]string{"a", long + "2"}, items("a"), items(long+"1", long+"2")), leaf([]string{"c"}, items("c"))}}
	w = assemble(t, root, props(4, "a", "c"))
	err = checkCuts(mustOpen(t, w))
	if err == nil || !strings.Contains(err.Error(), "index block 1 levels above the data 0 of 2 entries ends at a separator of 102 bytes") {
		t.Errorf("the check of an index block that ends at a separator that it does not pay for reports %v", err)
	}
	t.Logf("the check reports: %v", err)
}

// TestTheWriterCutsAsItsRules writes random items with small blocks, keys of
// random lengths that share prefixes, and long keys, and checks the cuts.
func TestTheWriterCutsAsItsRules(t *testing.T) {
	rng := rand.New(rand.NewPCG(21, 22))
	opts := testOptions()
	for range 20 {
		var its []base.Item
		for _, it := range randomItems(rng, 200) {
			if rng.IntN(4) == 0 {
				it.Key = append(it.Key, bytes.Repeat([]byte{'k'}, 64+rng.IntN(200))...)
			}
			its = append(its, it)
		}
		its = sortedUnique(its)
		checkFile(t, write(t, its, opts), its)
	}
}

// sortedUnique returns the items in the order of their keys, with the first
// item of each key.
func sortedUnique(its []base.Item) []base.Item {
	slices.SortStableFunc(its, func(a, b base.Item) int { return bytes.Compare(a.Key, b.Key) })
	return slices.CompactFunc(its, func(a, b base.Item) bool { return bytes.Equal(a.Key, b.Key) })
}
