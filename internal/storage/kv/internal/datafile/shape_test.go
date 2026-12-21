package datafile

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
)

// node is a block of a file that a test assembles by hand: a data block of
// items, or an index block of children with the separators seps.
type node struct {
	items    []base.Item
	children []node
	seps     []string
	// bound, when it is not 0, is the offset that the handles of the children
	// name instead of their own.
	bound uint64
	// raw, when it is not nil, is the body of the block, at the height
	// rawHeight: 0 for a data block.
	raw       []byte
	rawHeight uint32
}

// assembler writes a file by hand, with valid checksums and any shape.
type assembler struct {
	t   *testing.T
	out []byte
}

func (a *assembler) block(body []byte) block.Handle {
	phys, sum := block.Seal(body)
	h := block.Handle{Offset: uint64(len(a.out)), Size: uint32(len(phys)), Checksum: sum}
	a.out = append(a.out, phys...)
	return h
}

// write writes n and its children, children first, and returns the handle of
// n and its height.
func (a *assembler) write(n node) (block.Handle, uint32) {
	if n.raw != nil {
		return a.block(n.raw), n.rawHeight
	}
	if n.children == nil {
		var b block.DataBuilder
		for _, it := range n.items {
			if err := b.Add(it); err != nil {
				a.t.Fatal(err)
			}
		}
		return a.block(b.Finish()), 0
	}
	var b block.IndexBuilder
	var height uint32
	for i, c := range n.children {
		h, ch := a.write(c)
		height = ch + 1
		if n.bound != 0 {
			h.Offset = n.bound
		}
		if err := b.Add([]byte(n.seps[i]), h); err != nil {
			a.t.Fatal(err)
		}
	}
	return a.block(b.Finish()), height
}

// assemble returns a file with the index root and the properties p, and no
// filter.
func assemble(t *testing.T, root node, p Properties) written {
	return assembleParts(t, root, AppendProperties(nil, p), nil)
}

// assembleParts returns a file with the index root, the body of the
// properties props, and the body of a FuseAndSuRF filter, or no filter when
// filter is nil.
func assembleParts(t *testing.T, root node, props, filter []byte) written {
	a := &assembler{t: t}
	h, height := a.write(root)
	tail := Tail{Root: h, Height: height, Version: FormatVersion1}
	if filter != nil {
		tail.Filter, tail.FilterMethod = a.block(filter), FuseAndSuRF
	}
	tail.Properties = a.block(props)
	tail.Extension = block.Handle{Offset: uint64(len(a.out))}
	tb := AppendTail(nil, tail)
	a.out = append(a.out, tb...)
	return written{bytes: a.out, res: Result{Name: base.NewFileName(base.DataFile, sha256.Sum256(a.out)), TailChecksum: block.Checksum(tb)}}
}

// items returns items with the keys.
func items(keys ...string) []base.Item {
	var out []base.Item
	for _, k := range keys {
		out = append(out, base.Item{Key: []byte(k), Kind: base.KindValue})
	}
	return out
}

// props returns properties of n items from smallest to largest.
func props(n uint64, smallest, largest string) Properties {
	return Properties{Items: n, Smallest: []byte(smallest), Largest: []byte(largest), RawBytes: uint64(len(smallest) + len(largest))}
}

func leaf(seps []string, blocks ...[]base.Item) node {
	n := node{seps: seps}
	for _, b := range blocks {
		n.children = append(n.children, node{items: b})
	}
	return n
}

func TestAReaderRefusesAFileOfTheWrongShape(t *testing.T) {
	for _, c := range []struct {
		name string
		root node
		p    Properties
		want string
	}{
		{
			"a good file",
			node{seps: []string{"b", "d"}, children: []node{leaf([]string{"a", "b"}, items("a"), items("b")), leaf([]string{"d"}, items("c", "d"))}},
			props(4, "a", "d"), "",
		},
		{
			"a root whose last separator is not the largest key",
			leaf([]string{"b"}, items("a", "b")), props(3, "a", "c"),
			"the last separator of the root index block is not the largest key",
		},
		{
			"a data block whose last key is after its separator",
			leaf([]string{"b", "d"}, items("a", "c"), items("d")), props(3, "a", "d"),
			"the last key of a data block is after the separator",
		},
		{
			"a data block whose first key is not after the separator before it",
			leaf([]string{"b", "d"}, items("a", "b"), items("b", "d")), props(4, "a", "d"),
			"the first key of a data block is not after the separator",
		},
		{
			"a first data block whose first key is not the smallest key",
			leaf([]string{"b"}, items("a", "b")), props(2, "0", "b"),
			"the first key of the first data block is not the smallest key",
		},
		{
			"an index block whose last separator is not its separator",
			node{seps: []string{"c", "d"}, children: []node{leaf([]string{"b"}, items("a", "b")), leaf([]string{"d"}, items("d"))}},
			props(3, "a", "d"),
			"the last separator of an index block is not the separator of its handle",
		},
		{
			"an index block whose first separator is not after the separator before it",
			node{seps: []string{"b", "d"}, children: []node{leaf([]string{"b"}, items("a", "b")), leaf([]string{"a", "d"}, items("a"), items("d"))}},
			props(4, "a", "d"),
			"the first separator of an index block is not after the separator",
		},
		{
			"a handle that does not end before its parent",
			node{seps: []string{"b"}, children: []node{leaf([]string{"b"}, items("a", "b"))}, bound: 1 << 20},
			props(2, "a", "b"),
			"does not end before its parent",
		},
		{
			"a root that is not an index block",
			node{raw: []byte("root"), rawHeight: 1}, props(1, "a", "a"),
			"the root index block",
		},
		{
			"an index block that is not an index block",
			node{seps: []string{"a"}, children: []node{{raw: []byte("index"), rawHeight: 1}}}, props(1, "a", "a"),
			"an index block",
		},
		{
			"a data block that is not a data block",
			node{seps: []string{"a"}, children: []node{{raw: []byte("data")}}}, props(1, "a", "a"),
			"a data block",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := assemble(t, c.root, c.p)
			r, d, err := openBytes(t, w.bytes, w, noCache())
			if err == nil {
				it := r.Iter(base.Range{Upper: base.NoUpper()})
				for ok := it.First(); ok; ok = it.Next() {
				}
				err = base.JoinErr(err, it.Close())
			}
			if c.want == "" {
				if err != nil {
					t.Fatalf("the read of a good file = %v", err)
				}
				return
			}
			if !isCorrupted(err) || d.Err() == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("the read = %v, and the disk.FS has %v, want corrupted data that says %q", err, d.Err(), c.want)
			}
		})
	}
}

func TestOpenRefusesTheExtensionOfTheTailWhenItDoesNotEndAtTheTail(t *testing.T) {
	w := assemble(t, leaf([]string{"a"}, items("a")), props(1, "a", "a"))
	tail, err := DecodeTail(w.bytes[len(w.bytes)-TailSize:])
	if err != nil {
		t.Fatal(err)
	}
	tail.Extension.Size = 1
	tb := AppendTail(nil, tail)
	data := append(bytes.Clone(w.bytes[:len(w.bytes)-TailSize]), tb...)
	w.res.TailChecksum = block.Checksum(tb)
	if _, _, err := openBytes(t, data, w, noCache()); !isCorrupted(err) || !strings.Contains(err.Error(), "extension of the tail") {
		t.Fatalf("Open = %v, want corrupted data about the extension of the tail", err)
	}
}

func TestOpenRefusesBadPropertiesAndABadFilter(t *testing.T) {
	root := leaf([]string{"a"}, items("a"))
	good := AppendProperties(nil, props(1, "a", "a"))
	for _, c := range []struct {
		name          string
		props, filter []byte
		want          string
	}{
		{"properties that are not properties", []byte("props"), nil, "properties of a data file"},
		{"a filter that is not a FuseAndSuRF filter", good, []byte("filter"), "filter of a data file"},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := assembleParts(t, root, c.props, c.filter)
			_, d, err := openBytes(t, w.bytes, w, noCache())
			if !isCorrupted(err) || d.Err() == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Open = %v, and the disk.FS has %v, want corrupted data that says %q", err, d.Err(), c.want)
			}
		})
	}
	var fb filterBuilder
	fb.add([]byte("a"))
	w := assembleParts(t, root, good, fb.build())
	r, _, err := openBytes(t, w.bytes, w, noCache())
	if err != nil {
		t.Fatal(err)
	}
	if r.Name() != w.res.Name || !r.HasFilter() {
		t.Fatalf("the reader has the name %s and a filter %t, want %s and true", r.Name(), r.HasFilter(), w.res.Name)
	}
}

func TestOpenRefusesATailOfAMatchingChecksumAndAnotherVersion(t *testing.T) {
	w := assemble(t, leaf([]string{"a"}, items("a")), props(1, "a", "a"))
	tail, err := DecodeTail(w.bytes[len(w.bytes)-TailSize:])
	if err != nil {
		t.Fatal(err)
	}
	tail.Version = 2
	tb := AppendTail(nil, tail)
	data := append(bytes.Clone(w.bytes[:len(w.bytes)-TailSize]), tb...)
	w.res.TailChecksum = block.Checksum(tb)
	if _, _, err := openBytes(t, data, w, noCache()); !isCorrupted(err) || !strings.Contains(err.Error(), "format version 2") {
		t.Fatalf("Open = %v, want corrupted data about the format version", err)
	}
}
