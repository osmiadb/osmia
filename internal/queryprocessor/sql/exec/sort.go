package exec

import (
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
