package exec

import (
	"cmp"
	"slices"

	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// held is a row that a statement holds to sort it: the row, the value of
// each item of ORDER BY for the row, and the size of the row.
type held struct {
	row  []types.Value
	keys []types.Value
	size int
}

// sortBuffer holds the rows of a run of one Sort of a statement, and the
// values of their keys, while the run sorts them and passes them. The next
// run of the Sort reuses its slices, unless they grew over sortBufferRows
// rows: what a buffer keeps between the runs is not in the working memory
// of the statement, so it keeps only a few rows.
type sortBuffer struct {
	all, tmp []held
	keys     []types.Value
	// busy is true while a run of the Sort uses the buffer. A run of the
	// same Sort inside it, such as in the query of a WITH that a join
	// reads twice, takes a buffer of its own.
	busy bool
}

// sortBufferRows is the most rows for which a sortBuffer keeps its slices
// for the next run.
const sortBufferRows = 1024

// sortBuffer returns the buffer of a run of the Sort n.
func (r *run) sortBuffer(n *plan.Sort) *sortBuffer {
	b := r.sorts[n]
	if b == nil || b.busy {
		b = &sortBuffer{}
		if r.sorts[n] == nil {
			r.sorts[n] = b
		}
	}
	b.busy = true
	return b
}

// release ends the run that uses b: b keeps no row of the run, and no
// slice that grew over sortBufferRows rows.
func (b *sortBuffer) release() {
	if cap(b.all) > sortBufferRows || cap(b.keys) > sortBufferRows {
		b.all, b.tmp, b.keys = nil, nil, nil
	}
	clear(b.all)
	clear(b.tmp)
	clear(b.keys)
	b.all, b.tmp, b.keys = b.all[:0], b.tmp[:0], b.keys[:0]
	b.busy = false
}

// sort runs the Sort n: it holds the rows of its input, each with the value
// of each key, sorts them, and then passes each row, with its keys after it
// when n stores them. It counts each row that it holds, plus fixed per-row
// sort overhead and the keys of ORDER BY, in the working memory of the
// statement.
func (r *run) sort(n *plan.Sort, env *bind.Env, left []types.Value, out emit) error {
	b := r.sortBuffer(n)
	defer b.release()
	err := r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		at := len(b.keys)
		keySize := 0
		computedKeySize := 0
		for _, k := range n.Keys {
			v, err := k.Expr.Eval(row, env)
			if err != nil {
				clear(b.keys[at:])
				b.keys = b.keys[:at]
				return false, err
			}
			if !k.DirectSlot.IsSome() {
				s := account.ValueMemorySize(v)
				keySize += s
				computedKeySize += s
			} else {
				keySize += account.ValueSlotBytes
			}
			b.keys = append(b.keys, v)
		}
		rowSize := account.RowMemorySize(size, row)
		heldSize := account.SortRowOverhead + rowSize + keySize
		if err := r.acct.Hold(heldSize); err != nil {
			clear(b.keys[at:])
			b.keys = b.keys[:at]
			return false, err
		}
		b.all = append(b.all, held{row: row, keys: b.keys[at:len(b.keys):len(b.keys)], size: rowSize + computedKeySize})
		return true, nil
	})
	if err != nil {
		return err
	}
	b.tmp = slices.Grow(b.tmp[:0], len(b.all))[:len(b.all)]
	err = r.sortStable(b.all, b.tmp, func(a, b held) int {
		return compareTuple(a.keys, b.keys, n.Keys)
	})
	if err != nil {
		return err
	}
	for _, h := range b.all {
		row := h.row
		if n.Store {
			row = slices.Concat(h.row, h.keys)
		}
		more, err := out(row, h.size)
		if err != nil || !more {
			return err
		}
		if err := r.acct.Pass(0); err != nil {
			return err
		}
	}
	return nil
}

// topRow is a row that a topHeap holds: the row as sort holds it, the item
// that came with it, and its place in the input.
type topRow[T any] struct {
	held
	item T
	seq  int64
}

// topHeap holds the first k rows of the order of keys (or its reverse when
// reverse is true) of the rows that a run offers it, each with an item of the
// type T, or every row when k is negative. It is backed by heapx.Heap as a
// max-heap with the worst kept row on top. Rows with equal keys keep the order
// in which they came.
//
// With offer, the working memory of the statement counts in scope the k
// largest rows that came, by the size that sort counts for a row: at least the
// rows of the heap, so the count ends at the same bytes for each input order.
// With offerWithBudget, the caller controls admission and eviction on scope
// (used by paginated heap scans to release evicted rows and stay O(page_size)).
type topHeap[T any] struct {
	r       *run
	keys    []plan.OrderKey
	k       int64
	reverse bool
	scope   *account.Statement
	// sizes is a min-heap of the k largest sizes of the rows that came.
	sizes heapx.Heap[int]
	rows  heapx.Heap[topRow[T]]
	vals  []types.Value
	seq   int64
}

// newTopHeap returns the topHeap of the first k rows of the order of keys,
// or of every row when k is negative, which counts its rows in scope.
func newTopHeap[T any](r *run, keys []plan.OrderKey, k int64, scope *account.Statement) *topHeap[T] {
	return newOrderedTopHeap[T](r, keys, k, false, scope)
}

// newOrderedTopHeap returns a topHeap ordered by keys (or their reverse when
// reverse is true).
func newOrderedTopHeap[T any](r *run, keys []plan.OrderKey, k int64, reverse bool, scope *account.Statement) *topHeap[T] {
	t := &topHeap[T]{
		r:       r,
		keys:    keys,
		k:       k,
		reverse: reverse,
		scope:   scope,
		sizes:   heapx.New(cmp.Less[int]),
		vals:    make([]types.Value, len(keys)),
	}
	t.rows = heapx.New(t.after)
	return t
}

// count counts a row of the size size in the working memory.
func (t *topHeap[T]) count(size int) error {
	if t.k < 0 {
		return t.scope.Hold(size)
	}
	if int64(t.sizes.Len()) < t.k {
		t.sizes.Push(size)
		return t.scope.Hold(size)
	}
	smallest, _ := t.sizes.Peek()
	if size <= smallest {
		return nil
	}
	t.sizes.Replace(0, size)
	return t.scope.Hold(size - smallest)
}

// after reports whether the row a comes after the row b in the heap's order.
func (t *topHeap[T]) after(a, b topRow[T]) bool {
	c := compareTuple(a.keys, b.keys, t.keys)
	if t.reverse {
		c = -c
	}
	if c != 0 {
		return c > 0
	}
	return a.seq > b.seq
}

// offer evaluates the keys for the row row, of the size size, and holds the
// row with item when it is one of the first k rows of those that came.
func (t *topHeap[T]) offer(item T, row []types.Value, size int, env *bind.Env) error {
	if err := t.r.acct.Pass(0); err != nil {
		return err
	}
	t.seq++
	keySize, computedKeySize := 0, 0
	for i, key := range t.keys {
		v, err := key.Expr.Eval(row, env)
		if err != nil {
			return err
		}
		if !key.DirectSlot.IsSome() {
			s := account.ValueMemorySize(v)
			keySize += s
			computedKeySize += s
		} else {
			keySize += account.ValueSlotBytes
		}
		t.vals[i] = v
	}
	rowSize := account.RowMemorySize(size, row)
	if err := t.count(account.SortRowOverhead + rowSize + keySize); err != nil {
		return err
	}
	next := topRow[T]{held: held{row: row, keys: t.vals, size: rowSize + computedKeySize}, item: item, seq: t.seq}
	if t.k >= 0 && int64(t.rows.Len()) == t.k {
		worst, ok := t.rows.Peek()
		if !ok || t.after(next, worst) {
			return nil
		}
		next.keys = append(worst.keys[:0], t.vals...)
		t.rows.Replace(0, next)
		return nil
	}
	next.keys = slices.Clone(t.vals)
	t.rows.Push(next)
	return nil
}

// offerWithBudget offers a row with pre-evaluated keys, invoking admit only
// when the row enters the heap (with replace=true and evictedSize set when it
// displaces the current worst row).
func (t *topHeap[T]) offerWithBudget(item T, row, keys []types.Value, size int, admit func(size int, replace bool, evictedSize int) error) error {
	t.seq++
	next := topRow[T]{held: held{row: row, keys: keys, size: size}, item: item, seq: t.seq}
	if t.k < 0 || int64(t.rows.Len()) < t.k {
		if err := admit(size, false, 0); err != nil {
			return err
		}
		t.rows.Push(next)
		return nil
	}
	worst, ok := t.rows.Peek()
	if !ok || t.after(next, worst) {
		return nil
	}
	if err := admit(size, true, worst.size); err != nil {
		return err
	}
	t.rows.Replace(0, next)
	return nil
}

func (t *topHeap[T]) len() int              { return t.rows.Len() }
func (t *topHeap[T]) pop() (topRow[T], bool) { return t.rows.Pop() }
func (t *topHeap[T]) take() []topRow[T]     { return t.rows.Take() }

// sorted returns the rows that t holds, in the heap's order.
func (t *topHeap[T]) sorted() ([]topRow[T], error) {
	all := make([]topRow[T], t.rows.Len())
	for i := len(all) - 1; i >= 0; i-- {
		if err := t.r.acct.Pass(0); err != nil {
			return nil, err
		}
		all[i], _ = t.rows.Pop()
	}
	return all, nil
}

// sortTop runs the Sort n under a LIMIT of k rows, for k above 0: it passes
// the first k rows of the order of sort, in that order. Rows with equal keys
// keep the order of the input, as sort gives them. It evaluates the keys of
// each row of the input, and holds at most k rows: a max-heap of the first k
// rows of the order of the rows that it read. A row after the last row of
// the heap leaves it at once, and a row before it takes the place of that
// row. A Sort of a CROSS TENANT query whose input reads each Data Shard
// apart runs on the shards at one time, as topShards does.
//
// The working memory of the statement counts the k largest rows that it
// read, by the size that sort counts for a row: at least the rows of the
// heap. The rows of the heap at a time depend on the order of the input,
// which a scan of a columnar projection changes, and the k largest rows do
// not: the count only grows, and ends at the same bytes for each order, so
// the statement fails at the limit for each order of its rows or for none.
func (r *run) sortTop(n *plan.Sort, k int64, env *bind.Env, left []types.Value, out emit) error {
	scope := r.acct.Scope()
	defer scope.Release()
	var rows []held
	var err error
	if views := r.topShardViews(n, env, left); views != nil {
		rows, err = r.topShards(n, k, env, views, scope)
	} else {
		rows, _, err = r.topRows(n, k, env, left, scope)
	}
	if err != nil {
		return err
	}
	for _, h := range rows {
		row := h.row
		if n.Store {
			row = slices.Concat(h.row, h.keys)
		}
		more, err := out(row, h.size)
		if err != nil || !more {
			return err
		}
		if err := r.acct.Pass(0); err != nil {
			return err
		}
	}
	return nil
}

// topRows reads the rows of the input of the Sort n, and returns the first
// k of the order of the sort, in that order, as sortTop says, and the sizes
// of the k largest rows that it read, which it counts in scope.
func (r *run) topRows(n *plan.Sort, k int64, env *bind.Env, left []types.Value, scope *account.Statement) ([]held, []int, error) {
	top := newTopHeap[struct{}](r, n.Keys, k, scope)
	err := r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		return true, top.offer(struct{}{}, row, size, env)
	})
	if err != nil {
		return nil, nil, err
	}
	rows, err := top.sorted()
	if err != nil {
		return nil, nil, err
	}
	out := make([]held, len(rows))
	for i, h := range rows {
		out[i] = h.held
	}
	return out, top.sizes.Take(), nil
}

// sortStable sorts rows by cmp, and keeps the order of the rows that cmp
// finds equal. It is a merge sort, which passes each comparison through the
// account of the statement, and stops at the first failure of the account.
// It uses tmp, a slice of the length of rows, for the merges.
func (r *run) sortStable(rows, tmp []held, cmp func(a, b held) int) error {
	src, dst := rows, tmp
	for width := 1; width < len(rows); width *= 2 {
		for lo := 0; lo < len(rows); lo += 2 * width {
			mid, hi := min(lo+width, len(rows)), min(lo+2*width, len(rows))
			i, j, k := lo, mid, lo
			for ; i < mid && j < hi; k++ {
				if err := r.acct.Pass(0); err != nil {
					return err
				}
				if cmp(src[j], src[i]) < 0 {
					dst[k] = src[j]
					j++
				} else {
					dst[k] = src[i]
					i++
				}
			}
			k += copy(dst[k:], src[i:mid])
			copy(dst[k:], src[j:hi])
		}
		src, dst = dst, src
	}
	copy(rows, src)
	return nil
}

// compareSorted compares a and b for ORDER BY: in the order of
// types.Compare, or its reverse when desc is true. NULL is before every
// value when nullsFirst is true, and after every value otherwise.
func compareSorted(a, b types.Value, desc, nullsFirst bool) int {
	switch {
	case a.IsNull() && b.IsNull():
		return 0
	case a.IsNull() != b.IsNull():
		if a.IsNull() == nullsFirst {
			return -1
		}
		return 1
	case desc:
		return -types.Compare(a, b)
	}
	return types.Compare(a, b)
}

// compareTuple compares two ORDER BY key tuples element by element.
func compareTuple(a, b []types.Value, order []plan.OrderKey) int {
	for i, k := range order {
		if c := compareSorted(a[i], b[i], k.Desc, k.NullsFirst); c != 0 {
			return c
		}
	}
	return 0
}
