package heapx

import (
	"cmp"
	"container/heap"
	"math/rand/v2"
	"slices"
	"testing"
)

// item is an item of the tests. Keys repeat, so the heaps hold ties. idx
// is the index that place gave, and ref the index in the reference heap.
type item struct {
	key, id int
	idx     int
	ref     int
}

func itemLess(a, b *item) bool { return a.key < b.key }

func setIdx(x *item, i int) { x.idx = i }

// refHeap is a container/heap adapter of the items, with the index in ref.
type refHeap []*item

func (h refHeap) Len() int           { return len(h) }
func (h refHeap) Less(i, j int) bool { return itemLess(h[i], h[j]) }
func (h refHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].ref, h[j].ref = i, j
}
func (h *refHeap) Push(x any) {
	it := x.(*item)
	it.ref = len(*h)
	*h = append(*h, it)
}
func (h *refHeap) Pop() any {
	old := *h
	it := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	it.ref = -1
	return it
}

// TestHeapMovesAsContainerHeap runs random calls on a Heap and on a
// container/heap adapter of the same items, and checks after each call that
// both hold the items at the same indexes, that both return the same items,
// and that the index that place gave is the index of each item.
func TestHeapMovesAsContainerHeap(t *testing.T) {
	for seed := range uint64(20) {
		r := rand.New(rand.NewPCG(seed, 1))
		h := NewIndexed(itemLess, setIdx)
		var ref refHeap
		var out []*item
		nextID := 0
		for step := range 2000 {
			switch op := r.IntN(6); {
			case op <= 1 || h.Len() == 0:
				it := &item{key: r.IntN(5), id: nextID, idx: -1, ref: -1}
				nextID++
				h.Push(it)
				heap.Push(&ref, it)
			case op == 2:
				got, ok := h.Pop()
				want := heap.Pop(&ref).(*item)
				if !ok || got != want {
					t.Fatalf("seed %d step %d: Pop returned %+v, %v; container/heap returned %+v", seed, step, got, ok, want)
				}
				out = append(out, got)
			case op == 3:
				i := r.IntN(h.Len())
				got := h.Remove(i)
				want := heap.Remove(&ref, i).(*item)
				if got != want {
					t.Fatalf("seed %d step %d: Remove(%d) returned %+v; container/heap returned %+v", seed, step, i, got, want)
				}
				out = append(out, got)
			case op == 4:
				i := r.IntN(h.Len())
				it := ref[i]
				it.key = r.IntN(5)
				h.Fix(it.idx)
				heap.Fix(&ref, it.ref)
			case op == 5:
				i := r.IntN(h.Len())
				it := &item{key: r.IntN(5), id: nextID, idx: -1, ref: -1}
				nextID++
				old := ref[i]
				h.Replace(i, it)
				ref[i], it.ref, old.ref = it, i, -1
				heap.Fix(&ref, i)
				out = append(out, old)
			}
			checkSame(t, &h, ref)
			for _, it := range out {
				if it.idx != -1 {
					t.Fatalf("seed %d step %d: item %d left the heap with the index %d", seed, step, it.id, it.idx)
				}
			}
			out = out[:0]
		}
	}
}

func checkSame(t *testing.T, h *Heap[*item], ref refHeap) {
	t.Helper()
	got := slices.Collect(h.All())
	if !slices.Equal(got, []*item(ref)) {
		t.Fatalf("the heap holds %v; container/heap holds %v", ids(got), ids(ref))
	}
	for i, it := range got {
		if it.idx != i {
			t.Fatalf("item %d is at %d; place gave %d", it.id, i, it.idx)
		}
	}
	if top, ok := h.Peek(); h.Len() != len(ref) || ok != (len(ref) > 0) || (ok && top != ref[0]) {
		t.Fatalf("Len %d and Peek %v, %v; container/heap holds %d items", h.Len(), top, ok, len(ref))
	}
}

func ids(items []*item) []int {
	out := make([]int, len(items))
	for i, it := range items {
		out[i] = it.id
	}
	return out
}

// TestHeapPopsInOrder pushes random numbers and checks that Pop returns
// them sorted.
func TestHeapPopsInOrder(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 7))
	h := New(cmp.Less[int])
	var want []int
	for range 500 {
		v := r.IntN(100)
		h.Push(v)
		want = append(want, v)
	}
	slices.Sort(want)
	var got []int
	for {
		v, ok := h.Pop()
		if !ok {
			break
		}
		got = append(got, v)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Pop returned %v; want %v", got, want)
	}
}

// TestHeapEmpty checks that Peek and Pop of an empty Heap report no item.
func TestHeapEmpty(t *testing.T) {
	h := New(cmp.Less[int])
	if v, ok := h.Peek(); ok {
		t.Fatalf("Peek of an empty heap returned %d", v)
	}
	if v, ok := h.Pop(); ok {
		t.Fatalf("Pop of an empty heap returned %d", v)
	}
	if h.Len() != 0 {
		t.Fatalf("an empty heap has the length %d", h.Len())
	}
}

// TestHeapIndexOutOfRangePanics checks that Fix, Remove, and Replace panic
// on an index that is not in the heap.
func TestHeapIndexOutOfRangePanics(t *testing.T) {
	for _, tc := range []struct {
		name string
		n    int
		call func(h *Heap[int])
	}{
		{"Fix on an empty heap", 0, func(h *Heap[int]) { h.Fix(0) }},
		{"Fix past the end", 2, func(h *Heap[int]) { h.Fix(2) }},
		{"Fix of a negative index", 2, func(h *Heap[int]) { h.Fix(-1) }},
		{"Remove on an empty heap", 0, func(h *Heap[int]) { h.Remove(0) }},
		{"Remove of -1 on an empty heap", 0, func(h *Heap[int]) { h.Remove(-1) }},
		{"Remove past the end", 2, func(h *Heap[int]) { h.Remove(2) }},
		{"Remove of a negative index", 2, func(h *Heap[int]) { h.Remove(-1) }},
		{"Replace on an empty heap", 0, func(h *Heap[int]) { h.Replace(0, 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := New(cmp.Less[int])
			for i := range tc.n {
				h.Push(i)
			}
			defer func() {
				if recover() == nil {
					t.Fatal("the call did not panic")
				}
			}()
			tc.call(&h)
		})
	}
}

// TestHeapClearAndTake checks that Clear and Take empty the heap, give -1
// to each item, and leave a heap that works.
func TestHeapClearAndTake(t *testing.T) {
	for _, tc := range []struct {
		name  string
		empty func(h *Heap[*item]) []*item
	}{
		{"Clear", func(h *Heap[*item]) []*item { h.Clear(); return nil }},
		{"Take", func(h *Heap[*item]) []*item { return h.Take() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewIndexed(itemLess, setIdx)
			items := []*item{{key: 3, id: 0}, {key: 1, id: 1}, {key: 2, id: 2}}
			for _, it := range items {
				h.Push(it)
			}
			want := slices.Collect(h.All())
			if got := tc.empty(&h); got != nil && !slices.Equal(got, want) {
				t.Fatalf("Take returned %v; the heap held %v", ids(got), ids(want))
			}
			if h.Len() != 0 {
				t.Fatalf("the heap holds %d items", h.Len())
			}
			for _, it := range items {
				if it.idx != -1 {
					t.Fatalf("item %d has the index %d", it.id, it.idx)
				}
			}
			h.Push(items[0])
			h.Push(items[2])
			if top, ok := h.Peek(); !ok || top != items[2] {
				t.Fatalf("Peek returned %+v, %v; want item 2", top, ok)
			}
		})
	}
}
