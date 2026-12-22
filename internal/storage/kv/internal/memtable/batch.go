package memtable

import (
	"bytes"
	"cmp"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// OpKind is the kind of an operation of a batch.
type OpKind uint8

// The kinds of an operation. The zero OpKind is not a kind.
const (
	// OpSet sets a key to a value.
	OpSet OpKind = 1
	// OpDelete deletes a key.
	OpDelete OpKind = 2
	// OpDeleteRange deletes the keys of a range.
	OpDeleteRange OpKind = 3
)

// Op is one operation of a batch.
type Op struct {
	Kind OpKind
	// Key is the key of a set and of a delete.
	Key []byte
	// Value is the value of a set.
	Value []byte
	// Range is the range of a delete of a range.
	Range base.Range
	// Elapsed is the time elapsed since the range deletion originated, or 0
	// when it originated with this batch.
	Elapsed time.Duration
}

// Set returns the operation that sets key to value.
func Set(key, value []byte) Op { return Op{Kind: OpSet, Key: key, Value: value} }

// Delete returns the operation that deletes key.
func Delete(key []byte) Op { return Op{Kind: OpDelete, Key: key} }

// DeleteRange returns the operation that deletes the keys of r.
func DeleteRange(r base.Range) Op { return Op{Kind: OpDeleteRange, Range: r} }

// DeleteRangeElapsed returns the operation that deletes the keys of r with
// origin elapsed duration elapsed.
func DeleteRangeElapsed(r base.Range, elapsed time.Duration) Op {
	return Op{Kind: OpDeleteRange, Range: r, Elapsed: elapsed}
}

// Deletion is a stored non-empty range deletion with its batch sequence number
// and origin elapsed duration.
type Deletion struct {
	Seq     uint64
	Range   base.Range
	Elapsed time.Duration
}

type delOp struct {
	r       base.Range
	elapsed time.Duration
}

// write is a write of a batch that remains: a value or a delete mark.
type write struct {
	key   []byte
	kind  base.Kind
	value []byte
}

// normalize changes the operations of a batch into the writes that remain,
// in the order of their keys, and the range deletions that are not empty, in
// their order in ops. A write remains when it is the last write of its key
// in ops, and no range deletion after it in ops holds its key.
func normalize(ops []Op) ([]write, []delOp) {
	at := make([]int, 0, len(ops)) // the positions of the writes in ops
	var spans []span
	var dels []delOp
	for i, op := range ops {
		switch op.Kind {
		case OpSet, OpDelete:
			at = append(at, i)
		case OpDeleteRange:
			if !op.Range.IsEmpty() {
				spans = append(spans, span{r: op.Range, prio: uint64(i)})
				dels = append(dels, delOp{r: op.Range, elapsed: op.Elapsed})
			}
		}
	}
	// For each key, the last write comes first.
	slices.SortFunc(at, func(a, b int) int {
		if c := bytes.Compare(ops[a].Key, ops[b].Key); c != 0 {
			return c
		}
		return cmp.Compare(b, a)
	})
	// Each piece holds the position of the last range deletion that holds
	// its keys.
	last := fragment(spans)
	writes := make([]write, 0, len(at))
	for j, i := range at {
		op := ops[i]
		if j > 0 && bytes.Equal(ops[at[j-1]].Key, op.Key) {
			continue // a later write of the key replaces it
		}
		if p, ok := last.covering(op.Key); ok && p > uint64(i) {
			continue // a later range deletion removes it
		}
		w := write{key: op.Key, kind: base.KindDelete}
		if op.Kind == OpSet {
			w.kind, w.value = base.KindValue, op.Value
		}
		writes = append(writes, w)
	}
	return writes, dels
}
