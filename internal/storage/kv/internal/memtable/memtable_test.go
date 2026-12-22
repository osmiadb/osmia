package memtable

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

func key(s string) []byte { return []byte(s) }

func rng(lower, upper string) base.Range {
	return base.Range{Lower: key(lower), Upper: base.UpperAt(key(upper))}
}

func from(lower string) base.Range { return base.Range{Lower: key(lower), Upper: base.NoUpper()} }

func mustInsert(t *testing.T, m *Memtable, seq uint64, ops ...Op) {
	t.Helper()
	if err := m.Insert(seq, ops); err != nil {
		t.Fatalf("Insert(%d, %s): %v", seq, opsString(ops), err)
	}
}

// checkGet fails the test unless a get of k at n gives l, and the value v
// for a value, or "" for a delete mark.
func checkGet(t *testing.T, m *Memtable, k string, n uint64, l Lookup, v string) {
	t.Helper()
	it, got := m.Get(key(k), n)
	if got != l {
		t.Fatalf("Get(%q, %d) = %s, want %s", k, n, got, l)
	}
	if l != Written {
		return
	}
	kind := base.KindValue
	if v == "" {
		kind = base.KindDelete
	}
	if !bytes.Equal(it.Key, key(k)) || it.Kind != kind || string(it.Value) != v {
		t.Fatalf("Get(%q, %d) = %q %s %q, want %q %s %q", k, n, it.Key, it.Kind, it.Value, k, kind, v)
	}
}

// walkString returns the items of a walk as "key=value" and "key-" for a
// delete mark.
func walkString(t *testing.T, it *Iter, bounds base.Range) string {
	t.Helper()
	items, err := walk(it, bounds)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, item := range items {
		if item.Kind == base.KindDelete {
			out = append(out, string(item.Key)+"-")
		} else {
			out = append(out, string(item.Key)+"="+string(item.Value))
		}
	}
	return strings.Join(out, " ")
}

func TestABatchBecomesItsRangeDeletionsAndTheLastWriteOfEachKeyThatNoLaterRangeDeletionHolds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ops    []Op
		writes string
		dels   []base.Range
	}{
		{"a later write replaces an earlier one", []Op{Set(key("a"), key("1")), Set(key("a"), key("2"))}, "a=2", nil},
		{"a delete is a delete mark", []Op{Set(key("a"), key("1")), Delete(key("a"))}, "a-", nil},
		{"a later range deletion removes a write", []Op{Set(key("a"), key("1")), DeleteRange(rng("a", "b"))}, "", []base.Range{rng("a", "b")}},
		{"an earlier range deletion does not remove a write", []Op{DeleteRange(rng("a", "b")), Set(key("a"), key("1"))}, "a=1", []base.Range{rng("a", "b")}},
		{"the last write decides", []Op{Set(key("a"), key("1")), DeleteRange(rng("a", "b")), Set(key("a"), key("2"))}, "a=2", []base.Range{rng("a", "b")}},
		{"a range deletion after the last write removes the key", []Op{DeleteRange(rng("a", "b")), Set(key("a"), key("1")), DeleteRange(rng("", "z"))}, "", []base.Range{rng("a", "b"), rng("", "z")}},
		{"the upper bound is not in the range", []Op{Set(key("a"), key("1")), Set(key("b"), key("2")), DeleteRange(rng("a", "b"))}, "b=2", []base.Range{rng("a", "b")}},
		{"no upper bound is after every key", []Op{Set(key("zz"), key("1")), Delete(key("b")), DeleteRange(from("b"))}, "", []base.Range{from("b")}},
		{"an empty range deletes nothing and is dropped", []Op{Set(key("a"), key("1")), DeleteRange(rng("b", "a")), DeleteRange(rng("a", "a"))}, "a=1", nil},
		{"the writes are in the order of their keys", []Op{Set(key("c"), key("3")), Delete(key("a")), Set(key("b"), key("2"))}, "a- b=2 c=3", nil},
		{"an empty value is a value", []Op{Set(key(""), []byte{})}, "=", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes, dels := normalize(tc.ops)
			var got []string
			for _, w := range writes {
				switch w.kind {
				case base.KindValue:
					got = append(got, string(w.key)+"="+string(w.value))
				case base.KindDelete:
					got = append(got, string(w.key)+"-")
				case base.KindValueRef:
					got = append(got, string(w.key)+" with a value reference")
				}
			}
			if s := strings.Join(got, " "); s != tc.writes {
				t.Errorf("the writes of %s are %q, want %q", opsString(tc.ops), s, tc.writes)
			}
			if !slices.EqualFunc(dels, tc.dels, func(a delOp, b base.Range) bool { return sameRange(a.r, b) }) {
				t.Errorf("the range deletions of %s are %v, want %v", opsString(tc.ops), dels, tc.dels)
			}
		})
	}
}

func sameRange(a, b base.Range) bool {
	return bytes.Equal(a.Lower, b.Lower) && base.CompareUpper(a.Upper, b.Upper) == 0
}

func TestARangeDeletionHidesOnlyTheWritesWithSmallerNumbers(t *testing.T) {
	m := New(modelFixed())
	mustInsert(t, m, 1, Set(key("a"), key("1")), Set(key("b"), key("1")), Set(key("c"), key("1")))
	mustInsert(t, m, 2, Set(key("a"), key("2")), DeleteRange(rng("b", "c")))
	mustInsert(t, m, 3, Delete(key("c")))
	mustInsert(t, m, 4, DeleteRange(rng("a", "b")), Set(key("a"), key("4")))

	checkGet(t, m, "b", 1, Written, "1")
	checkGet(t, m, "b", 2, RangeDeleted, "")
	checkGet(t, m, "b\x00", 2, RangeDeleted, "")
	checkGet(t, m, "c", 2, Written, "1")
	checkGet(t, m, "c", 3, Written, "")
	// The range deletion of the batch 4 does not hide the write of a in its
	// own batch, but hides the keys between a and b.
	checkGet(t, m, "a", 3, Written, "2")
	checkGet(t, m, "a", 4, Written, "4")
	checkGet(t, m, "a\x00", 4, RangeDeleted, "")
	checkGet(t, m, "a\x00", 3, LookBelow, "")
	checkGet(t, m, "d", 4, LookBelow, "")
	checkGet(t, m, "a", 0, LookBelow, "")

	all := base.Range{Upper: base.NoUpper()}
	for n, want := range []string{"", "a=1 b=1 c=1", "a=2 c=1", "a=2 c-", "a=4 c-"} {
		if got := walkString(t, m.Walk(uint64(n), all), all); got != want {
			t.Errorf("the walk at %d gave %q, want %q", n, got, want)
		}
	}
	if got := walkString(t, m.Newest(), all); got != "a=4 c-" {
		t.Errorf("Newest gave %q, want %q", got, "a=4 c-")
	}
	if got := walkString(t, m.Walk(1, rng("b", "c")), rng("b", "c")); got != "b=1" {
		t.Errorf("the walk at 1 over [b, c) gave %q, want %q", got, "b=1")
	}
	if got := walkString(t, m.Walk(1, rng("c", "b")), rng("c", "b")); got != "" {
		t.Errorf("the walk at 1 over an empty range gave %q", got)
	}
	d := m.DeletionsAt(math.MaxUint64)
	var pieces []string
	for i := range d.Len() {
		r, seq := d.At(i)
		pieces = append(pieces, fmt.Sprintf("%s@%d", rangeString(r), seq))
	}
	if got, want := strings.Join(pieces, " "), `["a", "b")@4 ["b", "c")@2`; got != want {
		t.Errorf("the range deletions are %s, want %s", got, want)
	}
}

// piecesString describes the pieces of d with their numbers.
func piecesString(d *Deletions) string {
	var pieces []string
	for i := range d.Len() {
		r, seq := d.At(i)
		pieces = append(pieces, fmt.Sprintf("%s@%d", rangeString(r), seq))
	}
	return strings.Join(pieces, " ")
}

func TestTheOldestDeletionsHoldTheSmallestNumberOfTheRangesThatHoldAKey(t *testing.T) {
	m := New(modelFixed())
	mustInsert(t, m, 1, DeleteRange(rng("b", "d")))
	mustInsert(t, m, 2, DeleteRange(rng("a", "c")), DeleteRange(rng("f", "g")))
	mustInsert(t, m, 3, DeleteRange(rng("c", "e")), DeleteRange(base.Range{Lower: key("x"), Upper: base.NoUpper()}))
	if got, want := piecesString(m.OldestDeletions()), `["a", "b")@2 ["b", "d")@1 ["d", "e")@3 ["f", "g")@2 ["x", none)@3`; got != want {
		t.Errorf("the oldest range deletions are %s, want %s", got, want)
	}
	// The pieces of the newest hold other numbers over the same keys.
	if got, want := piecesString(m.DeletionsAt(math.MaxUint64)), `["a", "c")@2 ["c", "e")@3 ["f", "g")@2 ["x", none)@3`; got != want {
		t.Errorf("the newest range deletions are %s, want %s", got, want)
	}
}

func TestABatchOfOnlyEmptyRangeDeletionsStoresNothingAndDoesNotFillTheMemtable(t *testing.T) {
	f := modelFixed()
	f.MemtableRangeDeletionsMax = 1
	m := New(f)
	mustInsert(t, m, 1, Set(key("a"), key("1")), Set(key("b"), key("2")))
	size := m.Size()
	all := base.Range{Upper: base.NoUpper()}
	before := walkString(t, m.Newest(), all)
	mustInsert(t, m, 2, DeleteRange(rng("b", "a")), DeleteRange(rng("a", "a")), DeleteRange(rng("", "")), DeleteRange(base.Range{Lower: key("c"), Upper: base.UpperAt(key("b"))}))
	if m.RangeDeletions() != 0 || m.Full() {
		t.Errorf("RangeDeletions = %d and Full = %t after a batch of empty range deletions, with at most 1 range deletion", m.RangeDeletions(), m.Full())
	}
	if m.Size() != size {
		t.Errorf("Size grew from %d to %d for a batch of empty range deletions", size, m.Size())
	}
	if d := m.DeletionsAt(2); d.Len() != 0 {
		t.Errorf("DeletionsAt(2) has %d pieces after a batch of empty range deletions", d.Len())
	}
	if after := walkString(t, m.Newest(), all); after != before {
		t.Errorf("the walk gave %q after a batch of empty range deletions, want %q", after, before)
	}
	checkGet(t, m, "a", 2, Written, "1")
	checkGet(t, m, "b", 2, Written, "2")
	checkGet(t, m, "", 2, LookBelow, "")
	if m.Last() != 2 {
		t.Errorf("Last = %d, want 2", m.Last())
	}
}

func TestAnEmptyMemtableKnowsNothing(t *testing.T) {
	m := New(modelFixed())
	checkGet(t, m, "", math.MaxUint64, LookBelow, "")
	if got := walkString(t, m.Newest(), base.Range{Upper: base.NoUpper()}); got != "" {
		t.Errorf("Newest of an empty memtable gave %q", got)
	}
	if _, ok := m.Covering(key("a"), math.MaxUint64); ok || m.DeletionsAt(math.MaxUint64).Len() != 0 {
		t.Error("an empty memtable has a range deletion")
	}
	if m.Last() != 0 || m.RangeDeletions() != 0 || m.Full() || m.Frozen() {
		t.Errorf("an empty memtable has Last %d, RangeDeletions %d, Full %t, Frozen %t", m.Last(), m.RangeDeletions(), m.Full(), m.Frozen())
	}
}

func TestNextBeforeFirstAndAfterTheLastItemDoesNotMove(t *testing.T) {
	m := New(modelFixed())
	mustInsert(t, m, 1, Set(key("a"), key("1")))
	it := m.Walk(1, base.Range{Upper: base.NoUpper()})
	if it.Next() {
		t.Fatal("Next before First moved")
	}
	if !it.First() || it.Next() || it.Next() || it.Item().Key != nil {
		t.Fatalf("a walk of one item did not stop after it: %v", it.Item())
	}
	if !it.SeekGE(key("")) || string(it.Item().Key) != "a" {
		t.Fatalf("SeekGE after the end did not move back: %v", it.Item())
	}
}

func TestALargeValueIsKeptAndTheOtherBytesAreCopied(t *testing.T) {
	f := modelFixed()
	f.LargeValueThreshold = 8
	m := New(f)
	k, small, large := key("k"), key("1234567"), key("12345678")
	lower, upper := key("x"), key("y")
	mustInsert(t, m, 1, Set(k, small), Set(key("l"), large), DeleteRange(base.Range{Lower: lower, Upper: base.UpperAt(upper)}))
	k[0], small[0], lower[0], upper[0] = '!', '!', '!', '!'
	checkGet(t, m, "k", 1, Written, "1234567")
	checkGet(t, m, "x", 1, RangeDeleted, "")
	it, _ := m.Get(key("l"), 1)
	if &it.Value[0] != &large[0] || len(it.Value) != len(large) {
		t.Errorf("the large value of %d bytes was copied", len(large))
	}
}

func TestTheSlicesOfAnItemHaveNoRoomAfterTheirEnd(t *testing.T) {
	m := New(modelFixed())
	mustInsert(t, m, 1, Set(key("a"), key("1")), Set(key("b"), key("2")), DeleteRange(rng("c", "d")))
	it, _ := m.Get(key("a"), 1)
	if cap(it.Key) != len(it.Key) || cap(it.Value) != len(it.Value) {
		t.Fatalf("the item %q has the capacities %d and %d", it.Key, cap(it.Key), cap(it.Value))
	}
	_ = append(it.Value, '!')
	checkGet(t, m, "b", 1, Written, "2")
	r, _ := m.DeletionsAt(1).At(0)
	if cap(r.Lower) != len(r.Lower) {
		t.Fatalf("the lower bound %q has the capacity %d", r.Lower, cap(r.Lower))
	}
}

func TestSizeIsTheBytesOfTheChunksAndOfTheLargeValues(t *testing.T) {
	f := modelFixed()
	f.LargeValueThreshold = 64
	m := New(f)
	if got := m.Size(); got != minWordChunk*8 {
		t.Fatalf("the Size of an empty memtable is %d, want its first chunk of words of %d bytes", got, minWordChunk*8)
	}
	mustInsert(t, m, 1, Set(key("k"), key("v")))
	if got, want := m.Size(), int64(minWordChunk*8+minByteChunk); got != want {
		t.Fatalf("Size = %d after the first small value, want %d", got, want)
	}
	mustInsert(t, m, 2, Set(key("l"), make([]byte, 100)))
	if got, want := m.Size(), int64(minWordChunk*8+minByteChunk+100); got != want {
		t.Fatalf("Size = %d after a large value of 100 bytes, want %d", got, want)
	}
	// The chunks grow with the items: at least the bytes of the keys and
	// the values and 6 words of each node, less the room that the first
	// chunks had, and at most twice the most that the items can use.
	const n, k, v = 2000, 8, 40
	var used int64
	for i := range n {
		mustInsert(t, m, uint64(3+i), Set(fmt.Appendf(nil, "%08d", i), make([]byte, v)))
		used += k + v
	}
	if got := m.Size() - (minWordChunk*8 + minByteChunk + 100); got < used+n*6*8-(minWordChunk*8+minByteChunk) || got > 2*(used+n*(nodeLinks+maxHeight)*8) {
		t.Fatalf("Size grew by %d for %d items of %d bytes", got, n, k+v)
	}
}

func TestAKeyAndAValueOfMoreThan64KiBGetAChunkOfTheirOwn(t *testing.T) {
	m := New(modelFixed())
	long := bytes.Repeat(key("k"), ownByteChunk+1)
	mustInsert(t, m, 1, Set(key("a"), key("1")))
	before := m.Size()
	mustInsert(t, m, 2, DeleteRange(base.Range{Lower: long, Upper: base.UpperAt(append(slices.Clone(long), 0))}), Set(long, key("2")))
	mustInsert(t, m, 3, Set(key("b"), key("3")))
	checkGet(t, m, "a", 3, Written, "1")
	checkGet(t, m, "b", 3, Written, "3")
	checkGet(t, m, string(long), 3, Written, "2")
	if got, want := m.Size()-before, int64(2*len(long)+1+len(long)+1); got != want {
		t.Fatalf("Size grew by %d for a key of %d bytes, want %d: a chunk for each of the item and the range", got, len(long), want)
	}
}

func TestFullAtTheSizeOfAMemtable(t *testing.T) {
	f := modelFixed()
	f.MemtableSize = 64 << 10
	m := New(f)
	for seq := uint64(1); !m.Full(); seq++ {
		if m.Size() >= f.MemtableSize {
			t.Fatalf("a memtable of %d bytes is not full", m.Size())
		}
		mustInsert(t, m, seq, Set(fmt.Appendf(nil, "%08d", seq), make([]byte, 1000)))
	}
	if m.Size() < f.MemtableSize {
		t.Fatalf("a memtable of %d bytes is full", m.Size())
	}
	f.LargeValueThreshold = 1000
	m = New(f)
	mustInsert(t, m, 1, Set(key("a"), make([]byte, f.MemtableSize)))
	if !m.Full() {
		t.Fatalf("a memtable with a large value of %d bytes is not full", f.MemtableSize)
	}
}

func TestFullAtTheMostRangeDeletionsAndABatchGoesInWhole(t *testing.T) {
	f := modelFixed()
	f.MemtableRangeDeletionsMax = 3
	m := New(f)
	mustInsert(t, m, 1, DeleteRange(rng("a", "b")), DeleteRange(rng("b", "a")), DeleteRange(rng("c", "d")))
	if m.RangeDeletions() != 2 || m.Full() {
		t.Fatalf("RangeDeletions = %d and Full = %t after 2 range deletions", m.RangeDeletions(), m.Full())
	}
	var ops []Op
	for i := range 5 {
		ops = append(ops, DeleteRange(rng(fmt.Sprintf("e%d", i), fmt.Sprintf("e%d\x00", i))))
	}
	mustInsert(t, m, 2, ops...)
	if m.RangeDeletions() != 7 || !m.Full() {
		t.Fatalf("RangeDeletions = %d and Full = %t after 7 range deletions", m.RangeDeletions(), m.Full())
	}
	for i := range 5 {
		checkGet(t, m, fmt.Sprintf("e%d", i), 2, RangeDeleted, "")
	}
}

func TestAFrozenMemtableRefusesABatchAndStillReads(t *testing.T) {
	m := New(modelFixed())
	mustInsert(t, m, 1, Set(key("a"), key("1")))
	m.Freeze()
	err := m.Insert(2, []Op{Set(key("b"), key("2"))})
	if err == nil || !strings.Contains(err.Error(), "the batch 2 goes into a frozen memtable") {
		t.Fatalf("Insert into a frozen memtable = %v", err)
	}
	if !m.Frozen() || m.Last() != 1 {
		t.Fatalf("Frozen = %t and Last = %d after a refused batch", m.Frozen(), m.Last())
	}
	checkGet(t, m, "a", 2, Written, "1")
	checkGet(t, m, "b", 2, LookBelow, "")
}

func TestANumberThatIsNotLargerThanTheLastIsRefused(t *testing.T) {
	m := New(modelFixed())
	if err := m.Insert(0, []Op{Set(key("z"), key("0"))}); err == nil || !strings.Contains(err.Error(), "the number 0, which is not larger than the number 0") {
		t.Fatalf("Insert(0) = %v", err)
	}
	mustInsert(t, m, 5, Set(key("a"), key("5")))
	for _, seq := range []uint64{5, 3} {
		err := m.Insert(seq, []Op{Set(key("a"), key("x")), DeleteRange(from(""))})
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("the number %d, which is not larger than the number 5", seq)) {
			t.Fatalf("Insert(%d) after the batch 5 = %v", seq, err)
		}
	}
	if m.Last() != 5 || m.RangeDeletions() != 0 {
		t.Fatalf("Last = %d and RangeDeletions = %d after refused batches", m.Last(), m.RangeDeletions())
	}
	checkGet(t, m, "a", math.MaxUint64, Written, "5")
	checkGet(t, m, "z", math.MaxUint64, LookBelow, "")
}

func TestAnOperationWithNoKindIsRefusedAndNothingGoesIn(t *testing.T) {
	m := New(modelFixed())
	for _, kind := range []OpKind{0, OpDeleteRange + 1} {
		err := m.Insert(1, []Op{Set(key("a"), key("1")), DeleteRange(from("")), {Kind: kind, Key: key("b")}})
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("the operation 2 of the batch 1 has the kind %d, which is not a kind", kind)) {
			t.Fatalf("Insert with an operation of the kind %d = %v", kind, err)
		}
	}
	if m.Last() != 0 || m.RangeDeletions() != 0 {
		t.Fatalf("Last = %d and RangeDeletions = %d after refused batches", m.Last(), m.RangeDeletions())
	}
	checkGet(t, m, "a", math.MaxUint64, LookBelow, "")
	mustInsert(t, m, 1, Set(key("a"), key("1")))
}

func TestTheSameBatchesGiveTheSameChunks(t *testing.T) {
	build := func() *Memtable {
		m := New(modelFixed())
		src := rand.New(rand.NewPCG(7, 425))
		for seq := uint64(1); seq <= 200; seq++ {
			mustInsert(t, m, seq, randomBatch(src, seq)...)
		}
		return m
	}
	a, b := build(), build()
	if !slices.EqualFunc(a.a.cur.words, b.a.cur.words, slices.Equal) ||
		!slices.EqualFunc(a.a.cur.bytes, b.a.cur.bytes, bytes.Equal) ||
		!slices.EqualFunc(a.a.cur.large, b.a.cur.large, bytes.Equal) {
		t.Fatal("the same batches gave different chunks")
	}
	if len(a.a.cur.words) < 3 {
		t.Fatalf("the batches filled %d chunks of words, want at least 3", len(a.a.cur.words))
	}
}

func TestInsertAllocatesNoObjectForEachItem(t *testing.T) {
	m := New(modelFixed())
	ops := make([]Op, 256)
	for i := range ops {
		ops[i] = Set(fmt.Appendf(nil, "%04d", i), key("v"))
	}
	var seq uint64
	allocs := testing.AllocsPerRun(20, func() {
		seq++
		if err := m.Insert(seq, ops); err != nil {
			panic(err)
		}
	})
	if allocs > 32 {
		t.Fatalf("an Insert of %d writes allocated %v objects: the items must be in the chunks", len(ops), allocs)
	}
}

func TestThePiecesHoldTheLargestPriorityOfTheRangesThatHoldAKey(t *testing.T) {
	src := rand.New(rand.NewPCG(11, 425))
	for range 500 {
		spans := make([]span, src.IntN(8))
		for i := range spans {
			r := randomRange(src)
			for r.IsEmpty() {
				r = randomRange(src)
			}
			spans[i] = span{r: r, prio: uint64(src.IntN(5))}
		}
		f := fragment(spans)
		if err := checkPieces(&Deletions{f: f}); err != nil {
			t.Fatalf("the pieces of %v: %v", spans, err)
		}
		for _, k := range probeKeys {
			var want uint64
			wantOK := false
			for _, s := range spans {
				if s.r.Contains(key(k)) && (!wantOK || s.prio > want) {
					want, wantOK = s.prio, true
				}
			}
			if got, ok := f.covering(key(k)); got != want || ok != wantOK {
				t.Fatalf("the pieces of %v give %d, %t for %q, want %d, %t", spans, got, ok, k, want, wantOK)
			}
		}
	}
}
