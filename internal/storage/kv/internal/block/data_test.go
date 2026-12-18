package block

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// unhex returns the bytes of the hexadecimal parts, which may have spaces.
func unhex(t testing.TB, parts ...string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(strings.Join(parts, ""), " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// storedItems are the items of storedData.
var storedItems = []base.Item{
	{Key: []byte("apple"), Kind: base.KindValue, Value: []byte("x")},
	{Key: []byte("apricot"), Kind: base.KindDelete},
	{Key: []byte("avocado"), Kind: base.KindValueRef, Ref: base.ValueRef{File: 1, Ordinal: 2, Size: 3, Checksum: 4}},
}

// storedData returns the physical data block of storedItems, as the format
// version 1 stores it.
func storedData(t testing.TB) []byte {
	return unhex(t,
		"00", // the compression method: none
		"03000000 01000000 10000000 19000000 00000000", // n, p, s, v, e
		"61",                                 // the prefix "a"
		"01 02 03",                           // the kinds
		"70706c65 70726963 766f6361",         // the heads "pple" "pric" "voca"
		"04000000 0a000000 10000000",         // the ends of the suffixes
		"01000000 01000000 19000000",         // the ends of the values
		"70706c65 707269636f74 766f6361646f", // the suffixes
		"78",                                 // the value "x"
		"0100000000000000 02000000 0300000000000000 04000000", // the value reference
	)
}

// storedDataChecksum is the checksum of storedData.
const storedDataChecksum = 0x5848e9c4

// buildData returns the physical block of items and its checksum.
func buildData(t testing.TB, items []base.Item) ([]byte, uint32) {
	t.Helper()
	var b DataBuilder
	for _, it := range items {
		if err := b.Add(it); err != nil {
			t.Fatal(err)
		}
	}
	return Seal(b.Finish())
}

// decodeData unseals and decodes a physical data block.
func decodeData(t testing.TB, phys []byte, sum uint32) Data {
	t.Helper()
	body, err := Unseal(phys, sum)
	if err != nil {
		t.Fatal(err)
	}
	d, err := DecodeData(body)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// walk returns the items of an iterator from First.
func walk(t testing.TB, it base.Iterator) []base.Item {
	t.Helper()
	var out []base.Item
	for ok := it.First(); ok; ok = it.Next() {
		item := it.Item()
		item.Key, item.Value = bytes.Clone(item.Key), bytes.Clone(item.Value)
		out = append(out, item)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	return out
}

// walkReverse returns the items of an iterator from Last.
func walkReverse(t testing.TB, it base.Iterator) []base.Item {
	t.Helper()
	var out []base.Item
	for ok := it.Last(); ok; ok = it.Prev() {
		item := it.Item()
		item.Key, item.Value = bytes.Clone(item.Key), bytes.Clone(item.Value)
		out = append(out, item)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	return out
}

// sameItems reports whether a and b have the same items. A nil value and an
// empty value are the same.
func sameItems(a, b []base.Item) bool {
	return slices.EqualFunc(a, b, func(x, y base.Item) bool {
		return bytes.Equal(x.Key, y.Key) && x.Kind == y.Kind && bytes.Equal(x.Value, y.Value) && x.Ref == y.Ref
	})
}

func TestDecodeAStoredDataBlock(t *testing.T) {
	phys := storedData(t)
	if sum := Checksum(phys); sum != storedDataChecksum {
		t.Fatalf("the stored block has the checksum %#08x, want %#08x", sum, storedDataChecksum)
	}
	d := decodeData(t, phys, storedDataChecksum)
	if got := walk(t, d.Iter()); !sameItems(got, storedItems) {
		t.Errorf("the stored block has the items %v, want %v", got, storedItems)
	}
	built, sum := buildData(t, storedItems)
	if !bytes.Equal(built, phys) || sum != storedDataChecksum {
		t.Errorf("the builder made %x, want %x", built, phys)
	}
}

// An append to the value of an item writes into an array of its own, and
// leaves the next value of the block as it is.
func TestAnAppendToAValueLeavesTheNextValue(t *testing.T) {
	phys, sum := buildData(t, []base.Item{{Key: []byte("a"), Kind: base.KindValue, Value: []byte("one")}, {Key: []byte("b"), Kind: base.KindValue, Value: []byte("two")}})
	d := decodeData(t, phys, sum)
	if grown := append(d.Item(nil, 0).Value, 'X'); string(grown) != "oneX" {
		t.Fatalf("the append to the value of the item 0 is %q", grown)
	}
	if got := d.Item(nil, 1).Value; string(got) != "two" {
		t.Errorf("the value of the item 1 after an append to the value of the item 0 is %q, want two", got)
	}
}

func TestAnEmptyValueHasNoBytes(t *testing.T) {
	phys, sum := buildData(t, []base.Item{{Key: []byte("a"), Kind: base.KindValue}, {Key: []byte("b"), Kind: base.KindValue, Value: []byte{}}})
	d := decodeData(t, phys, sum)
	if len(d.values) != 0 {
		t.Errorf("a block of two empty values has %d bytes of values", len(d.values))
	}
	if it := d.Item(nil, 1); it.Kind != base.KindValue || len(it.Value) != 0 {
		t.Errorf("the item 1 is %+v, want an empty value", it)
	}
}

func TestTheBuilderRefusesAnItemOutOfOrder(t *testing.T) {
	var b DataBuilder
	if err := b.Add(base.Item{Key: []byte("b"), Kind: base.KindValue}); err != nil {
		t.Fatal(err)
	}
	for _, it := range []base.Item{
		{Key: []byte("b"), Kind: base.KindValue},
		{Key: []byte("a"), Kind: base.KindDelete},
		{Key: []byte("c"), Kind: 0},
		{Key: []byte("c"), Kind: 4},
	} {
		if err := b.Add(it); err == nil {
			t.Errorf("Add(%q, %s) after b succeeded", it.Key, it.Kind)
		}
	}
	if b.Len() != 1 {
		t.Errorf("the builder holds %d items after refused ones, want 1", b.Len())
	}
	body := b.Finish()
	if b.Len() != 0 {
		t.Errorf("the builder holds %d items after Finish", b.Len())
	}
	if _, err := DecodeData(body); err != nil {
		t.Errorf("the block after refused items does not decode: %v", err)
	}
}

func TestFinishOfAnEmptyDataBlockPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Errorf("Finish of an empty data block did not panic")
		}
	}()
	var b DataBuilder
	b.Finish()
}

func TestTheSizeOfTheBuilderIsNotLessThanTheBlock(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 50 {
		items := randomItems(rng, 1+rng.IntN(40))
		var b DataBuilder
		for _, it := range items {
			if err := b.Add(it); err != nil {
				t.Fatal(err)
			}
		}
		size := b.Size()
		if phys, _ := Seal(b.Finish()); len(phys) > size {
			t.Fatalf("Size = %d, but the block has %d bytes", size, len(phys))
		}
	}
}

// randomItems returns n items with random keys in order, from a few bytes,
// so that the keys share prefixes and heads.
func randomItems(rng *rand.Rand, n int) []base.Item {
	seen := map[string]bool{}
	var keys []string
	for len(keys) < n {
		k := make([]byte, rng.IntN(9))
		for i := range k {
			k[i] = "\x00\x01ab"[rng.IntN(4)]
		}
		if !seen[string(k)] {
			seen[string(k)] = true
			keys = append(keys, string(k))
		}
	}
	slices.Sort(keys)
	items := make([]base.Item, n)
	for i, k := range keys {
		items[i].Key = []byte(k)
		switch rng.IntN(3) {
		case 0:
			items[i].Kind = base.KindValue
			items[i].Value = bytes.Repeat([]byte{'v'}, rng.IntN(5))
		case 1:
			items[i].Kind = base.KindDelete
		default:
			items[i].Kind = base.KindValueRef
			items[i].Ref = base.ValueRef{File: base.ValueFileID(rng.Uint64()), Ordinal: rng.Uint32(), Size: rng.Uint64(), Checksum: rng.Uint32()}
		}
	}
	return items
}

// probe returns a random key from the bytes of randomItems, and a few more.
func probe(rng *rand.Rand) []byte {
	k := make([]byte, rng.IntN(10))
	for i := range k {
		k[i] = "\x00\x01\x02ab\xff"[rng.IntN(6)]
	}
	return k
}

func TestASeekAndAWalkOfADataBlockAgreeWithASortedList(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for range 300 {
		items := randomItems(rng, 1+rng.IntN(60))
		phys, sum := buildData(t, items)
		d := decodeData(t, phys, sum)
		if got := walk(t, d.Iter()); !sameItems(got, items) {
			t.Fatalf("the walk gave %v, want %v", got, items)
		}
		it := d.Iter()
		for range 50 {
			key := probe(rng)
			want, _ := slices.BinarySearchFunc(items, key, func(it base.Item, k []byte) int { return bytes.Compare(it.Key, k) })
			if got := d.Search(key); got != want {
				t.Fatalf("Search(%x) = %d, want %d in %v", key, got, want, items)
			}
			ok := it.SeekGE(key)
			if ok != (want < len(items)) {
				t.Fatalf("SeekGE(%x) = %t, want %t", key, ok, want < len(items))
			}
			if ok && !sameItems([]base.Item{it.Item()}, items[want:want+1]) {
				t.Fatalf("SeekGE(%x) is at %v, want %v", key, it.Item(), items[want])
			}
			// Next after SeekGE walks the rest.
			for j := want + 1; j <= len(items); j++ {
				if it.Next() != (j < len(items)) {
					t.Fatalf("Next after SeekGE(%x) to %d", key, j)
				}
			}
			if it.Next() || it.Err() != nil {
				t.Fatalf("Next past the end moved, or failed: %v", it.Err())
			}
		}
		revWant := slices.Clone(items)
		slices.Reverse(revWant)
		if got := walkReverse(t, d.Iter()); !sameItems(got, revWant) {
			t.Fatalf("the reverse walk gave %v, want %v", got, revWant)
		}
		for range 50 {
			key := probe(rng)
			ge, _ := slices.BinarySearchFunc(items, key, func(it base.Item, k []byte) int { return bytes.Compare(it.Key, k) })
			want := ge - 1
			ok := it.SeekLT(key)
			if ok != (want >= 0) {
				t.Fatalf("SeekLT(%x) = %t, want %t", key, ok, want >= 0)
			}
			if ok && !sameItems([]base.Item{it.Item()}, items[want:want+1]) {
				t.Fatalf("SeekLT(%x) is at %v, want %v", key, it.Item(), items[want])
			}
			for j := want - 1; j >= -1; j-- {
				if it.Prev() != (j >= 0) {
					t.Fatalf("Prev after SeekLT(%x) to %d", key, j)
				}
				if j >= 0 && !sameItems([]base.Item{it.Item()}, items[j:j+1]) {
					t.Fatalf("Prev after SeekLT(%x) at %d gave %v, want %v", key, j, it.Item(), items[j])
				}
			}
			if it.Prev() || it.Next() || it.Err() != nil {
				t.Fatalf("Prev/Next past the start moved, or failed: %v", it.Err())
			}
		}
		// Direction switch on a fresh iterator and from middle items.
		fresh := d.Iter()
		if fresh.Next() || fresh.Prev() {
			t.Fatal("Next or Prev on an unpositioned iterator moved")
		}
		if fresh.SeekLT(nil) || fresh.SeekLT([]byte{}) {
			t.Fatal("SeekLT of empty key found an item")
		}
		if !fresh.Last() || !sameItems([]base.Item{fresh.Item()}, items[len(items)-1:]) {
			t.Fatal("Last did not land on the last item")
		}
		if len(items) > 1 {
			if !fresh.Prev() || !sameItems([]base.Item{fresh.Item()}, items[len(items)-2:len(items)-1]) {
				t.Fatal("Prev from Last did not land on the second-to-last item")
			}
			if !fresh.Next() || !sameItems([]base.Item{fresh.Item()}, items[len(items)-1:]) {
				t.Fatal("Next after Prev did not return to the last item")
			}
		}
	}
}

// reencodeData encodes the items and the extension of d again.
func reencodeData(t testing.TB, d *Data) []byte {
	t.Helper()
	var b DataBuilder
	for i := range d.Len() {
		if err := b.Add(d.Item(nil, i)); err != nil {
			t.Fatalf("an item of a decoded block does not encode again: %v", err)
		}
	}
	return appendData(nil, d.ext, &b.keys, b.kinds, b.valueEnds, b.values)
}

func TestADataBlockWithAnExtensionDecodes(t *testing.T) {
	phys, sum := buildData(t, storedItems)
	d := decodeData(t, phys, sum)
	body := reencodeData(t, &Data{keys: d.keys, kinds: d.kinds, valueEnds: d.valueEnds, values: d.values, ext: []byte("later")})
	withExt, err := DecodeData(body)
	if err != nil {
		t.Fatal(err)
	}
	if got := walk(t, withExt.Iter()); !sameItems(got, storedItems) || string(withExt.ext) != "later" {
		t.Errorf("the block with an extension has the items %v and the extension %q", got, withExt.ext)
	}
}

// storedDataBody returns the body of storedData, which a test changes.
func storedDataBody(t *testing.T) []byte { return storedData(t)[1:] }

// put32 writes v at the offset off of b.
func put32(b []byte, off int, v uint32) []byte {
	binary.LittleEndian.PutUint32(b[off:], v)
	return b
}

func TestDecodeDataRefusesABadBlock(t *testing.T) {
	// The offsets in the body of storedData.
	const (
		prefixAt    = 20
		kindsAt     = 21
		headsAt     = 24
		keyEndsAt   = 36
		valueEndsAt = 48
		suffixAt    = 60
	)
	cases := []struct {
		name string
		body func(b []byte) []byte
	}{
		{"no byte", func([]byte) []byte { return nil }},
		{"a header cut short", func(b []byte) []byte { return b[:19] }},
		{"no item", func(b []byte) []byte { return put32(b, 0, 0) }},
		{"more items than its bytes", func(b []byte) []byte { return put32(b, 0, 1<<30) }},
		{"a long extension", func(b []byte) []byte { return put32(b, 16, 0xffffffff) }},
		{"a long prefix", func(b []byte) []byte { return put32(b, 4, 0xffffffff) }},
		{"a body cut short", func(b []byte) []byte { return b[:len(b)-1] }},
		{"a byte after its parts", func(b []byte) []byte { return append(b, 0) }},
		{"a suffix that ends before the one before it", func(b []byte) []byte { return put32(b, keyEndsAt+4, 3) }},
		{"a suffix that ends after the suffixes", func(b []byte) []byte { return put32(b, keyEndsAt+4, 17) }},
		{"suffixes that end before their end", func(b []byte) []byte { return put32(b, keyEndsAt+8, 15) }},
		{"a head that is not of its suffix", func(b []byte) []byte { b[headsAt] = 'q'; return b }},
		{"keys out of order", func(b []byte) []byte {
			copy(b[headsAt:], "voca")
			copy(b[suffixAt:], "voca")
			return b
		}},
		{"a prefix that is not the longest", func(b []byte) []byte {
			// The keys apple, apricot, and aprzado share "ap".
			copy(b[headsAt+8:], "prza")
			copy(b[suffixAt+10:], "prza")
			return b
		}},
		{"a kind that is not a kind", func(b []byte) []byte { b[kindsAt] = 9; return b }},
		{"a kind of 0", func(b []byte) []byte { b[kindsAt] = 0; return b }},
		{"a delete mark with a value", func(b []byte) []byte { b[kindsAt] = byte(base.KindDelete); return b }},
		{"a value reference of a wrong size", func(b []byte) []byte { b[kindsAt] = byte(base.KindValueRef); return b }},
		{"a value that ends before the one before it", func(b []byte) []byte { return put32(b, valueEndsAt+4, 0) }},
		{"a value that ends after the values", func(b []byte) []byte { return put32(b, valueEndsAt+8, 26) }},
		{"values that end before their end", func(b []byte) []byte {
			b[kindsAt+2] = byte(base.KindValue)
			return put32(b, valueEndsAt+8, 24)
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := DecodeData(c.body(storedDataBody(t)))
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Errorf("DecodeData = %v, want corrupted data", err)
			}
		})
	}
	if prefixAt+1 != kindsAt {
		t.Fatal("the offsets of the test are wrong")
	}
}

func TestOneItemHasItsWholeKeyInThePrefix(t *testing.T) {
	phys, sum := buildData(t, storedItems[:1])
	d := decodeData(t, phys, sum)
	if string(d.keys.prefix) != "apple" || len(d.keys.suffix) != 0 {
		t.Errorf("a block of one item has the prefix %q and the suffixes %q", d.keys.prefix, d.keys.suffix)
	}
	body := unhex(t,
		"01000000 04000000 01000000 01000000 00000000", // n, p, s, v, e
		"6170706c", // the prefix "appl"
		"01",       // the kind
		"65000000", // the head "e"
		"01000000", // the end of the suffix
		"01000000", // the end of the value
		"65",       // the suffix "e"
		"78",       // the value "x"
	)
	if _, err := DecodeData(body); !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), "the prefix is the whole key") {
		t.Errorf("DecodeData of one item with a suffix = %v, want corrupted data", err)
	}
}

func TestAViewOfADataBlockIsItsDecode(t *testing.T) {
	rng := rand.New(rand.NewPCG(13, 14))
	for range 100 {
		phys, _ := buildData(t, randomItems(rng, 1+rng.IntN(60)))
		body := phys[1:]
		d, err := DecodeData(body)
		if err != nil {
			t.Fatal(err)
		}
		if v := ViewData(body); !reflect.DeepEqual(v, d) {
			t.Fatalf("ViewData gives %+v, and DecodeData %+v", v, d)
		}
	}
}

func FuzzDecodeData(f *testing.F) {
	stored := storedData(f)[1:]
	f.Add(stored)
	phys, _ := buildData(f, randomItems(rand.New(rand.NewPCG(5, 6)), 20))
	f.Add(phys[1:])
	f.Add(stored[:30])
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, body []byte) {
		var d Data
		var err error
		fuzzcheck.Alloc(t, len(body), func() { d, err = DecodeData(body) })
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("DecodeData failed with no mark of corrupted data: %v", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "data block", body, reencodeData(t, &d))
		if v := ViewData(body); !reflect.DeepEqual(v, d) {
			t.Fatalf("ViewData gives %+v, and DecodeData %+v", v, d)
		}
		for i := range d.Len() {
			key := d.AppendKey(nil, i)
			if got := d.Search(key); got != i {
				t.Fatalf("Search of the key %d gives %d", i, got)
			}
		}
	})
}
