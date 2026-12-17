package exec

import (
	"container/heap"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func init() { register((*run).sort) }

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
			v, err := k.Value.Eval(row, env)
			if err != nil {
				clear(b.keys[at:])
				b.keys = b.keys[:at]
				return false, err
			}
			if k.Value.Slot < 0 {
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
		for i, k := range n.Keys {
			if c := compareSorted(a.keys[i], b.keys[i], k.Desc, k.NullsFirst); c != 0 {
				return c
			}
		}
		return 0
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

// topRow is a row that sortTop holds: the row as sort holds it, and its
// place in the input.
type topRow struct {
	held
	seq int64
}

// largest is a min-heap of the k largest sizes of the rows that a sortTop
// read, which the working memory of the statement counts.
type largest []int

func (h largest) Len() int           { return len(h) }
func (h largest) Less(i, j int) bool { return h[i] < h[j] }
func (h largest) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *largest) Push(x any)        { *h = append(*h, x.(int)) }
func (h *largest) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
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
func (r *run) topRows(n *plan.Sort, k int64, env *bind.Env, left []types.Value, scope *account.Statement) ([]held, largest, error) {
	var sizes largest
	count := func(size int) error {
		if int64(len(sizes)) < k {
			heap.Push(&sizes, size)
			return scope.Hold(size)
		}
		if size <= sizes[0] {
			return nil
		}
		grow := size - sizes[0]
		sizes[0] = size
		heap.Fix(&sizes, 0)
		return scope.Hold(grow)
	}
	cmpKeys := func(a, b []types.Value) int {
		for i, key := range n.Keys {
			if c := compareSorted(a[i], b[i], key.Desc, key.NullsFirst); c != 0 {
				return c
			}
		}
		return 0
	}
	// after reports whether the row a comes after the row b in the order of
	// the sort.
	after := func(a, b *topRow) (bool, error) {
		if err := r.acct.Pass(0); err != nil {
			return false, err
		}
		c := cmpKeys(a.keys, b.keys)
		return c > 0 || c == 0 && a.seq > b.seq, nil
	}
	var rows []topRow
	down := func(i int) error {
		for {
			top, l := i, 2*i+1
			for _, c := range []int{l, l + 1} {
				if c >= len(rows) {
					continue
				}
				later, err := after(&rows[c], &rows[top])
				if err != nil {
					return err
				}
				if later {
					top = c
				}
			}
			if top == i {
				return nil
			}
			rows[i], rows[top] = rows[top], rows[i]
			i = top
		}
	}
	up := func(i int) error {
		for i > 0 {
			p := (i - 1) / 2
			later, err := after(&rows[i], &rows[p])
			if err != nil || !later {
				return err
			}
			rows[i], rows[p] = rows[p], rows[i]
			i = p
		}
		return nil
	}
	keys := make([]types.Value, len(n.Keys))
	var seq int64
	err := r.rows(n.Input, env, left, func(row []types.Value, size int) (bool, error) {
		seq++
		keySize, computedKeySize := 0, 0
		for i, key := range n.Keys {
			v, err := key.Value.Eval(row, env)
			if err != nil {
				return false, err
			}
			if key.Value.Slot < 0 {
				s := account.ValueMemorySize(v)
				keySize += s
				computedKeySize += s
			} else {
				keySize += account.ValueSlotBytes
			}
			keys[i] = v
		}
		rowSize := account.RowMemorySize(size, row)
		if err := count(account.SortRowOverhead + rowSize + keySize); err != nil {
			return false, err
		}
		next := topRow{held: held{row: row, keys: keys, size: rowSize + computedKeySize}, seq: seq}
		if int64(len(rows)) == k {
			later, err := after(&next, &rows[0])
			if err != nil || later {
				return err == nil, err
			}
			next.keys = append(rows[0].keys[:0], keys...)
			rows[0] = next
			return true, down(0)
		}
		next.keys = slices.Clone(keys)
		rows = append(rows, next)
		return true, up(len(rows) - 1)
	})
	if err != nil {
		return nil, nil, err
	}
	// Taking the last row of the heap to the end, one row at a time, leaves
	// the rows in the order of the sort.
	for end := len(rows) - 1; end > 0; end-- {
		rows[0], rows[end] = rows[end], rows[0]
		all := rows
		rows = rows[:end]
		if err := down(0); err != nil {
			return nil, nil, err
		}
		rows = all
	}
	out := make([]held, len(rows))
	for i, h := range rows {
		out[i] = h.held
	}
	return out, sizes, nil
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
