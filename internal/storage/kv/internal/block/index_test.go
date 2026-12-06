package block

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
)

// child is a separator and a handle of an index block.
type child struct {
	sep    []byte
	handle Handle
}

// storedChildren are the children of storedIndex.
var storedChildren = []child{
	{[]byte("apple"), Handle{Offset: 0, Size: 100, Checksum: 0xaabbccdd}},
	{[]byte("avocado"), Handle{Offset: 100, Size: 200, Checksum: 0x11223344}},
}

// storedIndex returns the body of an index block of storedChildren, as the
// format version 1 stores it.
func storedIndex(t testing.TB) []byte {
	return unhex(t,
		"02000000 01000000 0a000000 00000000", // n, p, s, e
		"61",                                  // the prefix "a"
		"70706c65 766f6361",                   // the heads "pple" "voca"
		"04000000 0a000000",                   // the ends of the suffixes
		"0000000000000000 6400000000000000",   // the positions
		"64000000 c8000000",                   // the sizes
		"ddccbbaa 44332211",                   // the checksums
		"70706c65 766f6361646f",               // the suffixes
	)
}

// buildIndex returns the body of an index block of children.
func buildIndex(t testing.TB, children []child) []byte {
	t.Helper()
	var b IndexBuilder
	for _, c := range children {
		if err := b.Add(c.sep, c.handle); err != nil {
			t.Fatal(err)
		}
	}
	return b.Finish()
}

// childrenOf returns the children of x.
func childrenOf(x *Index) []child {
	var out []child
	for i := range x.Len() {
		out = append(out, child{x.AppendSeparator(nil, i), x.Handle(i)})
	}
	return out
}

func sameChildren(a, b []child) bool {
	return slices.EqualFunc(a, b, func(x, y child) bool { return bytes.Equal(x.sep, y.sep) && x.handle == y.handle })
}

func TestDecodeAStoredIndexBlock(t *testing.T) {
	body := storedIndex(t)
	x, err := DecodeIndex(body)
	if err != nil {
		t.Fatal(err)
	}
	if got := childrenOf(&x); !sameChildren(got, storedChildren) {
		t.Errorf("the stored index block has the children %v, want %v", got, storedChildren)
	}
	if built := buildIndex(t, storedChildren); !bytes.Equal(built, body) {
		t.Errorf("the builder made %x, want %x", built, body)
	}
}

func TestTheIndexBuilderRefusesASeparatorOutOfOrder(t *testing.T) {
	var b IndexBuilder
	if err := b.Add([]byte("b"), Handle{}); err != nil {
		t.Fatal(err)
	}
	for _, sep := range []string{"b", "a", ""} {
		if err := b.Add([]byte(sep), Handle{}); err == nil {
			t.Errorf("Add(%q) after b succeeded", sep)
		}
	}
	if b.Len() != 1 {
		t.Errorf("the builder holds %d handles after refused ones, want 1", b.Len())
	}
	size := b.Size()
	if body := b.Finish(); 1+len(body) > size || b.Len() != 0 {
		t.Errorf("Size = %d for a block of %d bytes, and the builder holds %d after Finish", size, 1+len(body), b.Len())
	}
}

func TestFinishOfAnEmptyIndexBlockPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Errorf("Finish of an empty index block did not panic")
		}
	}()
	var b IndexBuilder
	b.Finish()
}

// randomChildren returns n children with random separators in order.
func randomChildren(rng *rand.Rand, n int) []child {
	items := randomItems(rng, n)
	out := make([]child, n)
	for i, it := range items {
		out[i] = child{it.Key, Handle{Offset: rng.Uint64(), Size: rng.Uint32(), Checksum: rng.Uint32()}}
	}
	return out
}

func TestASeekOfAnIndexBlockAgreesWithASortedList(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	for range 300 {
		children := randomChildren(rng, 1+rng.IntN(60))
		x, err := DecodeIndex(buildIndex(t, children))
		if err != nil {
			t.Fatal(err)
		}
		if got := childrenOf(&x); !sameChildren(got, children) {
			t.Fatalf("the walk gave %v, want %v", got, children)
		}
		for range 50 {
			key := probe(rng)
			want, _ := slices.BinarySearchFunc(children, key, func(c child, k []byte) int { return bytes.Compare(c.sep, k) })
			if got := x.Search(key); got != want {
				t.Fatalf("Search(%x) = %d, want %d", key, got, want)
			}
		}
	}
}

// reencodeIndex encodes the children and the extension of x again.
func reencodeIndex(t testing.TB, x *Index) []byte {
	t.Helper()
	var b IndexBuilder
	for _, c := range childrenOf(x) {
		if err := b.Add(c.sep, c.handle); err != nil {
			t.Fatalf("a child of a decoded index block does not encode again: %v", err)
		}
	}
	return appendIndex(nil, x.ext, &b.keys, b.handles)
}

func TestAnIndexBlockWithAnExtensionDecodes(t *testing.T) {
	x, err := DecodeIndex(storedIndex(t))
	if err != nil {
		t.Fatal(err)
	}
	x.ext = []byte("later")
	withExt, err := DecodeIndex(reencodeIndex(t, &x))
	if err != nil {
		t.Fatal(err)
	}
	if got := childrenOf(&withExt); !sameChildren(got, storedChildren) || string(withExt.ext) != "later" {
		t.Errorf("the block with an extension has the children %v and the extension %q", got, withExt.ext)
	}
}

func TestDecodeIndexRefusesABadBlock(t *testing.T) {
	const (
		headsAt  = 17
		endsAt   = 25
		suffixAt = 65
	)
	cases := []struct {
		name string
		body func(b []byte) []byte
	}{
		{"no byte", func([]byte) []byte { return nil }},
		{"a header cut short", func(b []byte) []byte { return b[:15] }},
		{"no handle", func(b []byte) []byte { return put32(b, 0, 0) }},
		{"more handles than its bytes", func(b []byte) []byte { return put32(b, 0, 1<<30) }},
		{"a long extension", func(b []byte) []byte { return put32(b, 12, 0xffffffff) }},
		{"a body cut short", func(b []byte) []byte { return b[:len(b)-1] }},
		{"a byte after its parts", func(b []byte) []byte { return append(b, 0) }},
		{"a suffix that ends after the suffixes", func(b []byte) []byte { return put32(b, endsAt, 11) }},
		{"a head that is not of its suffix", func(b []byte) []byte { b[headsAt] = 'q'; return b }},
		{"separators out of order", func(b []byte) []byte {
			copy(b[headsAt:], "zple")
			copy(b[suffixAt:], "zple")
			return b
		}},
		{"a prefix that is not the longest", func(b []byte) []byte {
			copy(b[headsAt+4:], "pzca")
			copy(b[suffixAt+4:], "pzca")
			return b
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := DecodeIndex(c.body(storedIndex(t)))
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Errorf("DecodeIndex = %v, want corrupted data", err)
			}
		})
	}
}

func FuzzDecodeIndex(f *testing.F) {
	stored := storedIndex(f)
	f.Add(stored)
	f.Add(buildIndex(f, randomChildren(rand.New(rand.NewPCG(9, 10)), 20)))
	f.Add(stored[:20])
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, body []byte) {
		var x Index
		var err error
		fuzzcheck.Alloc(t, len(body), func() { x, err = DecodeIndex(body) })
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("DecodeIndex failed with no mark of corrupted data: %v", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "index block", body, reencodeIndex(t, &x))
		if v := ViewIndex(body); !reflect.DeepEqual(v, x) {
			t.Fatalf("ViewIndex gives %+v, and DecodeIndex %+v", v, x)
		}
	})
}

func TestAViewOfAnIndexBlockIsItsDecode(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 12))
	for range 100 {
		body := buildIndex(t, randomChildren(rng, 1+rng.IntN(60)))
		x, err := DecodeIndex(body)
		if err != nil {
			t.Fatal(err)
		}
		if v := ViewIndex(body); !reflect.DeepEqual(v, x) {
			t.Fatalf("ViewIndex gives %+v, and DecodeIndex %+v", v, x)
		}
	}
}

func TestAViewOfABodyWhosePartsDoNotFitPanics(t *testing.T) {
	for _, view := range []struct {
		name string
		f    func([]byte)
	}{
		{"index", func(b []byte) { ViewIndex(b) }},
		{"data", func(b []byte) { ViewData(b) }},
	} {
		t.Run(view.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Errorf("the view of a body of 3 bytes did not panic")
				}
			}()
			view.f([]byte{1, 0, 0})
		})
	}
}
