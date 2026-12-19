package memtable

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// The model test inserts random batches, and reads the memtable at every
// number. A read of the memtable on top of an older state must give the
// state that the model computes: the older state, with each operation of
// each batch applied in its order.

// modelThreshold is the threshold of a large value in the model test, so
// that the values are on both sides of it.
const modelThreshold = 6

// modelFixed returns the fixed values of the model test.
func modelFixed() base.Fixed {
	return base.Fixed{LargeValueThreshold: modelThreshold, MemtableSize: 1 << 30, MemtableRangeDeletionsMax: 1 << 30}
}

// modelKeys are the keys of the batches: the empty key, and the keys of one
// or two of the letters a, b, and c. So the ranges and the writes meet
// often.
var modelKeys = func() []string {
	keys := []string{""}
	for _, a := range "abc" {
		keys = append(keys, string(a))
		for _, b := range "abc" {
			keys = append(keys, string(a)+string(b))
		}
	}
	return keys
}()

// probeKeys are the keys that the reads ask for: the keys of the batches,
// and keys between them and after them.
var probeKeys = append(slices.Clone(modelKeys), "\x00", "a\x00", "aa\x00", "bz", "c\xff", "d")

// source gives the choices of a test: random ones, or the bytes of a fuzz
// input.
type source interface{ IntN(n int) int }

// bytesSource takes the choices from bytes, and gives 0 after the last one.
type bytesSource struct{ b []byte }

func (s *bytesSource) IntN(n int) int {
	if len(s.b) == 0 {
		return 0
	}
	v := int(s.b[0])
	s.b = s.b[1:]
	return v % n
}

// history is the model: the state under the memtable, and the state after
// each batch.
type history struct {
	below   map[string]string
	seqs    []uint64
	states  []map[string]string
	batches [][]Op
}

// at returns the state that a read at the number n sees.
func (h *history) at(n uint64) map[string]string {
	i := sort.Search(len(h.seqs), func(i int) bool { return h.seqs[i] > n })
	if i == 0 {
		return h.below
	}
	return h.states[i-1]
}

// apply applies the operations of the batch seq, one after the other, to a
// copy of the last state.
func (h *history) apply(seq uint64, ops []Op) {
	st := maps.Clone(h.at(math.MaxUint64))
	for _, op := range ops {
		switch op.Kind {
		case OpSet:
			st[string(op.Key)] = string(op.Value)
		case OpDelete:
			delete(st, string(op.Key))
		case OpDeleteRange:
			for k := range st {
				if op.Range.Contains([]byte(k)) {
					delete(st, k)
				}
			}
		}
	}
	h.seqs = append(h.seqs, seq)
	h.states = append(h.states, st)
	h.batches = append(h.batches, ops)
}

// covering returns the largest number not larger than n of the range
// deletions that hold key, from the operations of the batches.
func (h *history) covering(key []byte, n uint64) (seq uint64, ok bool) {
	for i, ops := range h.batches {
		for _, op := range ops {
			if h.seqs[i] <= n && op.Kind == OpDeleteRange && op.Range.Contains(key) {
				seq, ok = h.seqs[i], true
			}
		}
	}
	return seq, ok
}

// randomKey returns one of the keys of the batches, in a new slice.
func randomKey(src source) []byte { return []byte(modelKeys[src.IntN(len(modelKeys))]) }

// randomRange returns a range of two keys of the batches, or with no upper
// bound. About half of them are empty.
func randomRange(src source) base.Range {
	r := base.Range{Lower: randomKey(src), Upper: base.NoUpper()}
	if src.IntN(5) != 0 {
		r.Upper = base.UpperAt(randomKey(src))
	}
	return r
}

// randomBatch returns the operations of a random batch with the number seq.
// Its values name the batch and the operation, and some are empty.
func randomBatch(src source, seq uint64) []Op {
	ops := make([]Op, src.IntN(7))
	for i := range ops {
		switch c := src.IntN(20); {
		case c < 9:
			value := []byte{}
			if src.IntN(6) != 0 {
				value = fmt.Appendf(nil, "%d.%d%s", seq, i, strings.Repeat("x", src.IntN(modelThreshold)))
			}
			ops[i] = Set(randomKey(src), value)
		case c < 13:
			ops[i] = Delete(randomKey(src))
		default:
			ops[i] = DeleteRange(randomRange(src))
		}
	}
	return ops
}

// insertFunc inserts a batch into a memtable: Insert, or a defect of it.
type insertFunc func(m *Memtable, seq uint64, ops []Op) error

// runModel inserts batches from src into a memtable, and checks the reads
// after each batch and, at the end, at every number. It returns the first
// difference from the model.
func runModel(src source, batches int, insert insertFunc) error {
	h := &history{below: map[string]string{}}
	for _, k := range modelKeys {
		if src.IntN(2) == 0 {
			h.below[k] = "below " + k
		}
	}
	m := New(modelFixed())
	var seq uint64
	for range batches {
		seq += 1 + uint64(src.IntN(2))
		ops := randomBatch(src, seq)
		if err := insert(m, seq, ops); err != nil {
			return fmt.Errorf("the batch %d %s: %w", seq, opsString(ops), err)
		}
		h.apply(seq, ops)
		if err := checkReads(m, h, uint64(src.IntN(int(seq)+3)), src); err != nil {
			return err
		}
	}
	for n := range seq + 2 {
		if err := checkReads(m, h, n, src); err != nil {
			return err
		}
	}
	return checkOldest(m, h)
}

// checkOldest checks the pieces of OldestDeletions against the model: each
// probe key is in a piece when a range deletion holds it, and the piece has
// the smallest number of those range deletions.
func checkOldest(m *Memtable, h *history) error {
	dels := m.OldestDeletions()
	if err := checkPieces(dels); err != nil {
		return fmt.Errorf("the oldest range deletions: %w", err)
	}
	for _, k := range probeKeys {
		key := []byte(k)
		var want uint64
		wantOK := false
		for i, ops := range h.batches {
			for _, op := range ops {
				if op.Kind == OpDeleteRange && op.Range.Contains(key) && !wantOK {
					want, wantOK = h.seqs[i], true
				}
			}
		}
		if s, ok := dels.Covering(key); s != want || ok != wantOK {
			return fmt.Errorf("OldestDeletions().Covering(%q) = %d, %t, want %d, %t in %s", key, s, ok, want, wantOK, h.String())
		}
	}
	return nil
}

// checkReads checks the reads of m at n against the model: a get, the
// covering range deletion, and walks.
func checkReads(m *Memtable, h *history, n uint64, src source) error {
	want := h.at(n)
	dels := m.DeletionsAt(n)
	if err := checkPieces(dels); err != nil {
		return fmt.Errorf("the range deletions at %d: %w", n, err)
	}
	for _, k := range probeKeys {
		key := []byte(k)
		wantSeq, wantOK := h.covering(key, n)
		if s, ok := m.Covering(key, n); s != wantSeq || ok != wantOK {
			return fmt.Errorf("Covering(%q, %d) = %d, %t, want %d, %t in %s", key, n, s, ok, wantSeq, wantOK, h.String())
		}
		if s, ok := dels.Covering(key); s != wantSeq || ok != wantOK {
			return fmt.Errorf("DeletionsAt(%d).Covering(%q) = %d, %t, want %d, %t in %s", n, key, s, ok, wantSeq, wantOK, h.String())
		}
		got, gotOK, err := readGet(m, h.below, key, n)
		if err != nil {
			return err
		}
		if w, ok := want[k]; got != w || gotOK != ok {
			return fmt.Errorf("a get of %q at %d gave %q, %t, want %q, %t in %s", key, n, got, gotOK, w, ok, h.String())
		}
	}
	for _, bounds := range []base.Range{{Upper: base.NoUpper()}, probeRange(src)} {
		items, err := walk(m.Walk(n, bounds), bounds)
		if err != nil {
			return fmt.Errorf("a walk at %d over %s: %w", n, rangeString(bounds), err)
		}
		got := map[string]string{}
		seen := map[string]bool{}
		for _, it := range items {
			seen[string(it.Key)] = true
			if it.Kind == base.KindValue {
				got[string(it.Key)] = string(it.Value)
			}
		}
		for k, v := range h.below {
			if _, hidden := dels.Covering([]byte(k)); bounds.Contains([]byte(k)) && !seen[k] && !hidden {
				got[k] = v
			}
		}
		wantIn := map[string]string{}
		for k, v := range want {
			if bounds.Contains([]byte(k)) {
				wantIn[k] = v
			}
		}
		if !maps.Equal(got, wantIn) {
			return fmt.Errorf("a walk at %d over %s gave %v, want %v in %s", n, rangeString(bounds), got, wantIn, h.String())
		}
		if err := checkSeeks(m.Walk(n, bounds), items, src); err != nil {
			return fmt.Errorf("a walk at %d over %s: %w", n, rangeString(bounds), err)
		}
		revItems, err := walkReverse(m.Walk(n, bounds), bounds)
		if err != nil {
			return fmt.Errorf("a reverse walk at %d over %s: %w", n, rangeString(bounds), err)
		}
		wantRev := slices.Clone(items)
		slices.Reverse(wantRev)
		if !slices.EqualFunc(revItems, wantRev, sameItem) {
			return fmt.Errorf("a reverse walk at %d over %s gave %v, want %v in %s", n, rangeString(bounds), revItems, wantRev, h.String())
		}
	}
	return nil
}

// probeRange returns a range of two probe keys, or with no upper bound.
func probeRange(src source) base.Range {
	r := base.Range{Lower: []byte(probeKeys[src.IntN(len(probeKeys))]), Upper: base.NoUpper()}
	if src.IntN(4) != 0 {
		r.Upper = base.UpperAt([]byte(probeKeys[src.IntN(len(probeKeys))]))
	}
	return r
}

// readGet reads key at n from m on top of the older state below.
func readGet(m *Memtable, below map[string]string, key []byte, n uint64) (string, bool, error) {
	it, l := m.Get(key, n)
	switch l {
	case Written:
		if !bytes.Equal(it.Key, key) {
			return "", false, fmt.Errorf("a get of %q at %d gave the key %q", key, n, it.Key)
		}
		switch it.Kind {
		case base.KindValue:
			return string(it.Value), true, nil
		case base.KindDelete:
			return "", false, nil
		case base.KindValueRef:
		}
		return "", false, fmt.Errorf("a get of %q at %d gave the kind %s", key, n, it.Kind)
	case RangeDeleted:
		return "", false, nil
	case LookBelow:
		v, ok := below[string(key)]
		return v, ok, nil
	}
	return "", false, fmt.Errorf("a get of %q at %d gave %s", key, n, l)
}

// walk returns the items of it from First. It checks that the keys grow and
// are in bounds, and that the iterator stays at the end.
func walk(it *Iter, bounds base.Range) ([]base.Item, error) {
	var items []base.Item
	for ok := it.First(); ok; ok = it.Next() {
		item := it.Item()
		if !bounds.Contains(item.Key) {
			return nil, fmt.Errorf("the item %q is out of the bounds", item.Key)
		}
		if l := len(items); l > 0 && bytes.Compare(items[l-1].Key, item.Key) >= 0 {
			return nil, fmt.Errorf("the item %q comes after the item %q", item.Key, items[l-1].Key)
		}
		if item.Kind != base.KindValue && item.Kind != base.KindDelete {
			return nil, fmt.Errorf("the item %q has the kind %s", item.Key, item.Kind)
		}
		items = append(items, item)
	}
	if it.Next() {
		return nil, fmt.Errorf("the iterator moved past its end to %q", it.Item().Key)
	}
	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("the walk failed: %w", err)
	}
	if err := it.Close(); err != nil {
		return nil, fmt.Errorf("the close of the iterator failed: %w", err)
	}
	return items, nil
}

// checkSeeks checks that SeekGE+Next and SeekLT+Prev give the items of a walk
// from/below the key of the seek, and that switching direction moves cleanly.
func checkSeeks(it *Iter, items []base.Item, src source) error {
	for range 3 {
		key := []byte(probeKeys[src.IntN(len(probeKeys))])
		ge := sort.Search(len(items), func(i int) bool { return bytes.Compare(items[i].Key, key) >= 0 })
		ok := it.SeekGE(key)
		for i := ge; i < len(items); i++ {
			if !ok || !sameItem(it.Item(), items[i]) {
				return fmt.Errorf("SeekGE(%q) and Next gave %t, %v, want %v", key, ok, it.Item(), items[i])
			}
			ok = it.Next()
		}
		if ok {
			return fmt.Errorf("SeekGE(%q) and Next gave %v after the last item", key, it.Item())
		}
		lt := ge - 1
		ok = it.SeekLT(key)
		if ok && lt+1 < len(items) {
			if !it.Next() || !sameItem(it.Item(), items[lt+1]) {
				return fmt.Errorf("Next after SeekLT(%q) gave %v, want %v", key, it.Item(), items[lt+1])
			}
			if !it.Prev() || !sameItem(it.Item(), items[lt]) {
				return fmt.Errorf("Prev after Next after SeekLT(%q) gave %v, want %v", key, it.Item(), items[lt])
			}
		}
		for i := lt; i >= 0; i-- {
			if !ok || !sameItem(it.Item(), items[i]) {
				return fmt.Errorf("SeekLT(%q) and Prev gave %t, %v, want %v", key, ok, it.Item(), items[i])
			}
			ok = it.Prev()
		}
		if ok {
			return fmt.Errorf("SeekLT(%q) and Prev gave %v before the first item", key, it.Item())
		}
	}
	return nil
}

// walkReverse returns the items of it from Last. It checks that the keys
// shrink and are in bounds, and that the iterator stays before its start.
func walkReverse(it *Iter, bounds base.Range) ([]base.Item, error) {
	var items []base.Item
	for ok := it.Last(); ok; ok = it.Prev() {
		item := it.Item()
		if !bounds.Contains(item.Key) {
			return nil, fmt.Errorf("the item %q is out of the bounds", item.Key)
		}
		if l := len(items); l > 0 && bytes.Compare(items[l-1].Key, item.Key) <= 0 {
			return nil, fmt.Errorf("the item %q comes before the item %q", item.Key, items[l-1].Key)
		}
		if item.Kind != base.KindValue && item.Kind != base.KindDelete {
			return nil, fmt.Errorf("the item %q has the kind %s", item.Key, item.Kind)
		}
		items = append(items, item)
	}
	if it.Prev() || it.Next() {
		return nil, fmt.Errorf("the iterator moved past its start to %q", it.Item().Key)
	}
	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("the reverse walk failed: %w", err)
	}
	if err := it.Close(); err != nil {
		return nil, fmt.Errorf("the close of the iterator failed: %w", err)
	}
	return items, nil
}

// not empty, and that two pieces that touch have different numbers.
func checkPieces(d *Deletions) error {
	for i := range d.Len() {
		r, seq := d.At(i)
		if r.IsEmpty() {
			return fmt.Errorf("the piece %d %s is empty", i, rangeString(r))
		}
		if i == 0 {
			continue
		}
		prev, prevSeq := d.At(i - 1)
		k, ok := prev.Upper.Key()
		if !ok || bytes.Compare(k, r.Lower) > 0 {
			return fmt.Errorf("the piece %d %s overlaps the piece %s before it", i, rangeString(r), rangeString(prev))
		}
		if bytes.Equal(k, r.Lower) && seq == prevSeq {
			return fmt.Errorf("the piece %d %s touches the piece %s before it, with the same number %d", i, rangeString(r), rangeString(prev), seq)
		}
	}
	return nil
}

func sameItem(a, b base.Item) bool {
	return bytes.Equal(a.Key, b.Key) && a.Kind == b.Kind && bytes.Equal(a.Value, b.Value)
}

func rangeString(r base.Range) string {
	if k, ok := r.Upper.Key(); ok {
		return fmt.Sprintf("[%q, %q)", r.Lower, k)
	}
	return fmt.Sprintf("[%q, none)", r.Lower)
}

func opsString(ops []Op) string {
	var b strings.Builder
	b.WriteString("{")
	for i, op := range ops {
		if i > 0 {
			b.WriteString(", ")
		}
		switch op.Kind {
		case OpSet:
			fmt.Fprintf(&b, "set %q=%q", op.Key, op.Value)
		case OpDelete:
			fmt.Fprintf(&b, "delete %q", op.Key)
		case OpDeleteRange:
			fmt.Fprintf(&b, "delete %s", rangeString(op.Range))
		default:
			fmt.Fprintf(&b, "kind %d", op.Kind)
		}
	}
	b.WriteString("}")
	return b.String()
}

func (h *history) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "below %v", h.below)
	for i, ops := range h.batches {
		fmt.Fprintf(&b, "; %d %s", h.seqs[i], opsString(ops))
	}
	return b.String()
}

// modelSeeds are the seeds of the model test.
var modelSeeds = []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}

// modelBatches is the number of the batches of each seed.
const modelBatches = 30

func TestReadsAtEveryNumberAgreeWithAModelThatKeepsEveryState(t *testing.T) {
	for _, seed := range modelSeeds {
		if err := runModel(rand.New(rand.NewPCG(seed, 425)), modelBatches, (*Memtable).Insert); err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
	}
}

// insertKeepingCoveredWrites is a defect of Insert: the last write of each
// key remains, even when a later range deletion of the batch holds the key.
func insertKeepingCoveredWrites(m *Memtable, seq uint64, ops []Op) error {
	if err := m.check(seq); err != nil {
		return err
	}
	last := map[string]int{}
	for i, op := range ops {
		if op.Kind == OpSet || op.Kind == OpDelete {
			last[string(op.Key)] = i
		}
	}
	var writes []write
	for _, k := range slices.Sorted(maps.Keys(last)) {
		op := ops[last[k]]
		w := write{key: op.Key, kind: base.KindDelete}
		if op.Kind == OpSet {
			w.kind, w.value = base.KindValue, op.Value
		}
		writes = append(writes, w)
	}
	_, dels := normalize(ops)
	m.insert(seq, writes, dels)
	return nil
}

func TestAWriteThatALaterRangeDeletionHoldsFailsTheModelWhenItRemains(t *testing.T) {
	for _, seed := range modelSeeds {
		if err := runModel(rand.New(rand.NewPCG(seed, 425)), modelBatches, insertKeepingCoveredWrites); err == nil {
			t.Errorf("seed %d: the model test passed a memtable that keeps the writes that a later range deletion of their batch holds", seed)
		}
	}
}

func FuzzReadsAgreeWithTheModel(f *testing.F) {
	f.Add([]byte("\x01\x05\x00\x02\x13\x03\x04\x11\x00\x07\x02\x10\x05\x01"))
	f.Add([]byte("\x00\x06\x13\x01\x00\x13\x04\x00\x00\x09\x00\x01\x03\x02\x05\x0e\x01\x08"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if err := runModel(&bytesSource{b: data}, min(len(data)/4, 40), (*Memtable).Insert); err != nil {
			t.Fatal(err)
		}
	})
}
