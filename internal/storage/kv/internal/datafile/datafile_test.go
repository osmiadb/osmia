package datafile

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestAFileReadsBackEqualToASortedList(t *testing.T) {
	for _, c := range []struct {
		name     string
		n        int
		noFilter bool
	}{
		{"one item", 1, false},
		{"a few items", 9, false},
		{"many items", 400, false},
		{"many items with no filter", 400, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(uint64(c.n), 1))
			items := randomItems(rng, c.n)
			opts := testOptions()
			opts.NoFilter = c.noFilter
			r := mustOpen(t, write(t, items, opts))
			if r.HasFilter() == c.noFilter {
				t.Errorf("HasFilter = %t, want %t", r.HasFilter(), !c.noFilter)
			}
			for _, check := range readChecks(items, rng) {
				if err := check(r); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestTheIndexOfAManyBlockFileHasSeveralLevels(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(400, 1)), 400)
	r := mustOpen(t, write(t, items, testOptions()))
	if r.tail.Height < 3 {
		t.Fatalf("the index of 400 items in blocks of %d bytes has the height %d, want 3 or more, so that the reads cross levels", testFixed().DataBlockSizeTarget, r.tail.Height)
	}
}

// droppingReads is a data file that loses one item, for the test that shows
// that the checks find a wrong read.
type droppingReads struct {
	*Reader
	drop []byte
}

func (d droppingReads) Get(key []byte) (base.Item, bool, error) {
	if bytes.Equal(key, d.drop) {
		return base.Item{}, false, nil
	}
	return d.Reader.Get(key)
}

func TestTheReadChecksFindAFileThatLostAnItem(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 1))
	items := randomItems(rng, 40)
	lost := slices.Delete(slices.Clone(items), 20, 21)
	r := mustOpen(t, write(t, lost, testOptions()))
	failed := 0
	for _, check := range readChecks(items, rng) {
		if check(r) != nil {
			failed++
		}
	}
	if failed == 0 {
		t.Fatal("no read check found the item that the file lost")
	}
	r = mustOpen(t, write(t, items, testOptions()))
	if err := checkGet(droppingReads{Reader: r, drop: items[20].Key}, items, items[20].Key); err == nil {
		t.Fatal("the check of a get found no difference when the get lost the item")
	}
}

func TestAWalkStaysInItsRange(t *testing.T) {
	items := []base.Item{
		{Key: []byte("a"), Kind: base.KindValue, Value: []byte("1")},
		{Key: []byte("b"), Kind: base.KindValue, Value: []byte("2")},
		{Key: []byte("c"), Kind: base.KindValue, Value: []byte("3")},
	}
	r := mustOpen(t, write(t, items, testOptions()))
	for _, c := range []struct {
		name string
		rng  base.Range
		seek []byte
	}{
		{"an empty range", base.Range{Lower: []byte("b"), Upper: base.UpperAt([]byte("b"))}, nil},
		{"a range whose lower bound is after its upper bound", base.Range{Lower: []byte("c"), Upper: base.UpperAt([]byte("a"))}, nil},
		{"a seek before the lower bound", base.Range{Lower: []byte("b"), Upper: base.NoUpper()}, []byte("a")},
		{"a seek at the upper bound", base.Range{Lower: []byte("a"), Upper: base.UpperAt([]byte("b"))}, []byte("b")},
		{"a range after every key", base.Range{Lower: []byte("d"), Upper: base.NoUpper()}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := checkWalk(r, items, c.rng, c.seek); err != nil {
				t.Fatal(err)
			}
			if err := checkWalkReverse(r, items, c.rng, c.seek, c.seek != nil); err != nil {
				t.Fatal(err)
			}
		})
	}
	// Empty key and single-key ranges with Last / SeekLT / Prev.
	withEmpty := []base.Item{
		{Key: []byte{}, Kind: base.KindValue, Value: []byte("0")},
		{Key: []byte("a"), Kind: base.KindValue, Value: []byte("1")},
		{Key: []byte("b"), Kind: base.KindValue, Value: []byte("2")},
	}
	re := mustOpen(t, write(t, withEmpty, testOptions()))
	for _, c := range []struct {
		name    string
		rng     base.Range
		seek    []byte
		hasSeek bool
	}{
		{"empty key only", base.Range{Lower: nil, Upper: base.UpperAt([]byte{0})}, nil, false},
		{"SeekLT empty key", base.Range{Lower: nil, Upper: base.NoUpper()}, []byte{}, true},
		{"single key range", base.Range{Lower: []byte("a"), Upper: base.UpperAt(base.KeyAfter([]byte("a")))}, nil, false},
		{"SeekLT above range upper", base.Range{Lower: []byte("a"), Upper: base.UpperAt([]byte("b"))}, []byte("z"), true},
		{"SeekLT at range lower", base.Range{Lower: []byte("a"), Upper: base.NoUpper()}, []byte("a"), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			if err := checkWalkReverse(re, withEmpty, c.rng, c.seek, c.hasSeek); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAnIteratorStopsAfterItsLastItemAndAfterClose(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(3, 3)), 30)
	r := mustOpen(t, write(t, items, testOptions()))
	it := r.Iter(base.Range{Upper: base.NoUpper()})
	n := 0
	for ok := it.First(); ok; ok = it.Next() {
		n++
	}
	if n != len(items) || it.Next() || it.Prev() || it.Err() != nil {
		t.Fatalf("the walk has %d items, and then Next, Prev, and Err are %t, %t, and %v, want %d, false, false, and nil", n, it.Next(), it.Prev(), it.Err(), len(items))
	}
	if !it.SeekGE(items[0].Key) || !sameItem(it.Item(), items[0]) {
		t.Fatal("a seek after the end of a walk does not move back to the first item")
	}
	rev := 0
	for ok := it.Last(); ok; ok = it.Prev() {
		rev++
	}
	if rev != len(items) || it.Prev() || it.Next() || it.Err() != nil {
		t.Fatalf("the reverse walk has %d items, and then Prev, Next, and Err are %t, %t, and %v, want %d, false, false, and nil", rev, it.Prev(), it.Next(), it.Err(), len(items))
	}
	if !it.SeekLT(items[len(items)-1].Key) || !sameItem(it.Item(), items[len(items)-2]) {
		t.Fatal("SeekLT after the start of a reverse walk did not move to the second-to-last item")
	}
	if !it.Next() || !sameItem(it.Item(), items[len(items)-1]) {
		t.Fatal("Next after SeekLT did not move to the last item")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if it.Next() || it.Prev() || it.SeekGE(items[0].Key) || it.SeekLT(items[len(items)-1].Key) || it.First() || it.Last() || it.Err() != nil {
		t.Fatal("an iterator moves after Close, or reports an error")
	}
}

// A closed iterator keeps no block of its path, so that the memory of a block
// that the cache dropped can be taken back.
func TestAClosedIteratorKeepsNoBlock(t *testing.T) {
	r := mustOpen(t, write(t, randomItems(rand.New(rand.NewPCG(9, 9)), 200), testOptions()))
	if r.tail.Height < 2 {
		t.Fatalf("the index has the height %d, want 2 or more, so that the path has index blocks under the root", r.tail.Height)
	}
	it := r.Iter(base.Range{Upper: base.NoUpper()})
	if !it.First() {
		t.Fatalf("First returned false, err=%v", it.Err())
	}
	zero := func(v any) bool { return reflect.ValueOf(v).IsZero() }
	for l, f := range it.frames {
		if zero(f.idx) {
			t.Fatalf("the frame %d holds no block before Close", l)
		}
	}
	if zero(it.data) {
		t.Fatal("the iterator holds no data block before Close")
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	for l, f := range it.frames {
		if !zero(f) {
			t.Errorf("the frame %d keeps its block after Close", l)
		}
	}
	if !zero(it.data) {
		t.Error("the iterator keeps its data block after Close")
	}
}

func TestIterClosedIsSeparateFromIOErr(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(7, 7)), 30)
	fsys := newOpFS()
	r, _ := openOn(t, fsys, items, testOptions(), cache.New(0))

	clean := r.Iter(base.Range{Upper: base.NoUpper()})
	for ok := clean.First(); ok; ok = clean.Next() {
	}
	if clean.Err() != nil || clean.closed {
		t.Fatalf("at EOF: closed=%t err=%v, want false and nil", clean.closed, clean.Err())
	}
	if err := clean.Close(); err != nil || !clean.closed || clean.Err() != nil {
		t.Fatalf("first Close: err=%v closed=%t it.Err=%v, want nil, true, nil", err, clean.closed, clean.Err())
	}
	if err := clean.Close(); err != nil || !clean.closed || clean.Err() != nil {
		t.Fatalf("second Close: err=%v closed=%t it.Err=%v, want nil, true, nil", err, clean.closed, clean.Err())
	}
	if clean.Next() || clean.Prev() || clean.First() || clean.Last() || clean.SeekGE(items[0].Key) || clean.SeekLT(items[len(items)-1].Key) {
		t.Fatal("closed iterator moved")
	}

	broken := r.Iter(base.Range{Upper: base.NoUpper()})
	fsys.fail = "read"
	if broken.First() {
		t.Fatal("First succeeded with failing reads")
	}
	ioErr := broken.Err()
	if !errors.Is(ioErr, errDisk) || broken.closed {
		t.Fatalf("after failed First: closed=%t err=%v, want false and %v", broken.closed, ioErr, errDisk)
	}
	if err := broken.Close(); !errors.Is(err, ioErr) || !broken.closed || !errors.Is(broken.Err(), ioErr) {
		t.Fatalf("first Close after I/O error: err=%v closed=%t it.Err=%v, want %v", err, broken.closed, broken.Err(), ioErr)
	}
	if err := broken.Close(); !errors.Is(err, ioErr) || !errors.Is(broken.Err(), ioErr) {
		t.Fatalf("second Close after I/O error: err=%v it.Err=%v, want %v", err, broken.Err(), ioErr)
	}
}

func TestTheSameItemsGenerationAndNumberGiveTheSameBytesAndName(t *testing.T) {
	items := randomItems(rand.New(rand.NewPCG(5, 5)), 60)
	a, b := write(t, items, testOptions()), write(t, items, testOptions())
	if !bytes.Equal(a.bytes, b.bytes) || a.res.Name != b.res.Name || a.res.Size != b.res.Size ||
		a.res.TailChecksum != b.res.TailChecksum || !sameProperties(a.res.Properties, b.res.Properties) {
		t.Fatalf("two files of the same items differ: %d and %d bytes, results %+v and %+v", len(a.bytes), len(b.bytes), a.res, b.res)
	}
	if got := base.FileNameOf(base.DataFile, a.bytes); got != a.res.Name {
		t.Fatalf("the name of the file is %s, want the SHA-256 of its bytes %s", a.res.Name, got)
	}
	if a.res.Size != int64(len(a.bytes)) {
		t.Fatalf("the size of the result is %d, want %d", a.res.Size, len(a.bytes))
	}
	for _, c := range []struct {
		name   string
		change func(*Options)
	}{
		{"another generation", func(o *Options) { o.Generation++ }},
		{"another number", func(o *Options) { o.Number++ }},
	} {
		t.Run(c.name, func(t *testing.T) {
			opts := testOptions()
			c.change(&opts)
			other := write(t, items, opts)
			if other.res.Name == a.res.Name || bytes.Equal(other.bytes, a.bytes) {
				t.Fatalf("the file of %s has the same name %s", c.name, a.res.Name)
			}
		})
	}
}

func TestThePropertiesCountTheItemsTheirRawBytesAndTheLargeValuesOfEachGroup(t *testing.T) {
	// The group of a key is its first two bytes when it starts with "z", and
	// its first byte otherwise, so the groups do not come in the order of
	// their prefixes.
	group := func(key []byte) int {
		if len(key) >= 2 && key[0] == 'z' {
			return 2
		}
		return min(len(key), 1)
	}
	large := bytes.Repeat([]byte("L"), 24)
	items := []base.Item{
		{Key: []byte("a1"), Kind: base.KindValue, Value: large},
		{Key: []byte("a2"), Kind: base.KindValue, Value: large[:23]},
		{Key: []byte("a3"), Kind: base.KindValue, Value: append(large, 'x')},
		{Key: []byte("b1"), Kind: base.KindDelete},
		{Key: []byte("b2"), Kind: base.KindValueRef, Ref: base.ValueRef{File: 1, Size: 1000}},
		{Key: []byte("z"), Kind: base.KindValue, Value: large},
		{Key: []byte("za"), Kind: base.KindValue, Value: large},
	}
	opts := testOptions()
	opts.Group = group
	w := write(t, items, opts)
	want := Properties{
		Version: FormatVersion1, Items: 7, Deletes: 1, ValueRefs: 1, Generation: 7, Number: 3,
		// A large value counts its key twice and the checksum of its one
		// chunk; a reference counts base.ValueRefSize bytes.
		RawBytes: (2*2 + 24 + 4) + (2 + 23) + (2*2 + 25 + 4) + 2 + (2 + base.ValueRefSize) + (2*1 + 24 + 4) + (2*2 + 24 + 4),
		Smallest: []byte("a1"), Largest: []byte("za"),
		Groups: []GroupBytes{{Prefix: []byte("a"), Bytes: 24 + 25}, {Prefix: []byte("z"), Bytes: 24}, {Prefix: []byte("za"), Bytes: 24}},
	}
	got := mustOpen(t, w).Properties()
	for name, p := range map[string]Properties{"the result": w.res.Properties, "the reader": got} {
		if !sameProperties(p, want) {
			t.Errorf("the properties of %s are %+v, want %+v", name, p, want)
		}
	}
}

// sameProperties reports whether a and b are the same properties.
func sameProperties(a, b Properties) bool {
	return a.Version == b.Version && a.Items == b.Items && a.Deletes == b.Deletes && a.ValueRefs == b.ValueRefs && a.RawBytes == b.RawBytes &&
		a.Generation == b.Generation && a.Number == b.Number && bytes.Equal(a.Smallest, b.Smallest) && bytes.Equal(a.Largest, b.Largest) &&
		slices.EqualFunc(a.Groups, b.Groups, func(x, y GroupBytes) bool { return bytes.Equal(x.Prefix, y.Prefix) && x.Bytes == y.Bytes })
}

// dataBlocks returns the handles of the data blocks of r, in order.
func dataBlocks(t *testing.T, r *Reader) []block.Handle {
	t.Helper()
	var out []block.Handle
	var walk func(x block.Index, level uint32)
	walk = func(x block.Index, level uint32) {
		for i := range x.Len() {
			h := x.Handle(i)
			if level == r.tail.Height {
				out = append(out, h)
				continue
			}
			child, err := r.readIndex(h, uint64(r.f.Size()), FillCache{})
			if err != nil {
				t.Fatal(err)
			}
			walk(child, level+1)
		}
	}
	walk(r.root, 1)
	return out
}

// TestWithShortSeparatorsOnlyABlockOfOneItemIsLargerThanTheTarget writes
// short keys, so that each separator is short and a block may end after any
// item. A block larger than the target then holds one item: an item larger
// than the target.
func TestWithShortSeparatorsOnlyABlockOfOneItemIsLargerThanTheTarget(t *testing.T) {
	target := testFixed().DataBlockSizeTarget
	items := []base.Item{
		{Key: []byte("a"), Kind: base.KindValue, Value: []byte("small")},
		{Key: []byte("b"), Kind: base.KindValue, Value: bytes.Repeat([]byte("B"), int(5*target))},
		{Key: []byte("c"), Kind: base.KindValue, Value: []byte("small")},
		{Key: []byte("d"), Kind: base.KindValue, Value: bytes.Repeat([]byte("D"), int(target))},
	}
	for i := range 60 {
		items = append(items, base.Item{Key: []byte{'e', byte(i)}, Kind: base.KindValue, Value: []byte("v")})
	}
	r := mustOpen(t, write(t, items, testOptions()))
	large := 0
	for _, h := range dataBlocks(t, r) {
		d, err := r.readData(h, uint64(r.f.Size()), FillCache{})
		if err != nil {
			t.Fatal(err)
		}
		if int64(h.Size) > target {
			large++
			if d.Len() != 1 {
				t.Errorf("a data block of %d bytes, larger than the target of %d, has %d items, want 1", h.Size, target, d.Len())
			}
		}
	}
	if large != 2 {
		t.Errorf("the file has %d data blocks larger than the target, want 2: one for each large item", large)
	}
	for _, check := range readChecks(items, rand.New(rand.NewPCG(1, 1))) {
		if err := check(r); err != nil {
			t.Fatal(err)
		}
	}
}
