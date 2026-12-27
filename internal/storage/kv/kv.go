package kv

import (
	"errors"
	"time"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// Store is a sorted key-value store. The keys and the values are byte
// strings, and an empty key and an empty value are valid. The keys are in the
// order of bytes.Compare.
//
// When the Store finds that it cannot keep its data, for example when a
// flush fails, it breaks. Then every method returns the error that broke it,
// also a Flush that waits when the Store breaks. The Store tells
// its owner of the break through the function OnBroken of its options, and
// the owner stops the process.
type Store interface {
	Reader
	// View returns a View of the Store as it is now. The View reads every
	// batch that a Write made before, and no batch that a Write makes after.
	// The caller must close the View.
	View() (View, error)
	// Write makes all the writes of b at once, in the order of b. A later
	// write to a key replaces an earlier one, also in the same batch. When b
	// has an applied record, it replaces the applied record of the Store.
	// Write never waits for a flush.
	Write(b *Batch) error
	// Applied returns the applied record of the last batch that had one, or
	// nil when no batch had one.
	Applied() ([]byte, error)
	// Flush makes every batch that Write made durable.
	Flush() error
	// Close flushes, and then closes the Store and each View of it that is
	// open. After Close, every method of the Store and of its Views returns
	// ErrClosed. Close must not run at the same time as another method of the
	// Store or of a View, except View, and Close of a View.
	Close() error
}

// Reader reads the keys of a Store or of a View.
type Reader interface {
	// Get returns the value at key. found is false when key has no value.
	Get(key []byte) (value []byte, found bool, err error)
	// Scan calls fn with each key from lower up to upper and its value, in
	// the order of the keys. lower is in the range, and upper is not. A nil
	// upper is after every key. fn must not keep key or value after it
	// returns. Scan stops at the first error of fn, and returns it.
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	// ScanReverse calls fn with each key from lower up to upper and its value,
	// in the reverse order of the keys. lower is in the range, and upper is
	// not. A nil upper is after every key. fn must not keep key or value after
	// it returns. ScanReverse stops at the first error of fn, and returns it.
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
}

// View reads a Store as it was when Store.View returned it: the keys, their
// values, and the applied record. A later Write does not change what the View
// reads. This holds for a delete of a range too: the View reads the keys of
// the range as they were before the delete.
//
// Get, Scan, and Applied are safe for concurrent use, also while the Store
// writes. Close must not run at the same time as another method of the View.
// A View that stays open keeps the data that later batches replaced or
// deleted on the disk, so the caller closes it when it no longer reads.
type View interface {
	Reader
	// Cursor returns a RangeCursor of the View. The caller closes the
	// RangeCursor before the View.
	Cursor() (cursor.RangeCursor, error)
	// Applied returns the applied record of the last batch that had one
	// before the View, or nil when no batch had one.
	Applied() ([]byte, error)
	// Close releases the View. After Close, every method of the View returns
	// ErrClosed.
	Close() error
}

// ErrClosed is the error of a Store after Close.
var ErrClosed = errors.New("the key-value store is closed")

// MaxKeySize is the largest key in bytes accepted by the KV storage engine.
const MaxKeySize = base.MaxKeySize

// Batch is a list of writes that a Store makes at once. The zero Batch has no
// writes. A Batch keeps its own copy of each key and value: the keys, the
// values, and the bounds of its writes are in one buffer, and each write holds
// their offsets, so a write makes no allocation of its own. A large value has
// a copy of its own, apart from the buffer, so that a Store that keeps the
// value after Write keeps no other bytes of the batch. A large value has at
// least the bytes of the threshold of a large value of the storage engine.
type Batch struct {
	buf       []byte
	ops       []op
	large     [][]byte
	applied   []byte
	onDurable func()
}

// opKind is the kind of a write of a Batch.
type opKind uint8

const (
	opSet opKind = iota + 1
	opDelete
	opDeleteRange
)

// op is one write of a Batch. key, value, and end are the offsets of their
// bytes in the buffer of the batch: the bytes from the first offset up to the
// second. The value of a large set is the element value[0] of the large
// values of the batch. A delete of a range removes the keys from key up to
// end, and an end whose first offset is noEnd is after every key.
type op struct {
	kind    opKind
	large   bool
	key     [2]int
	value   [2]int
	end     [2]int
	elapsed time.Duration
}

// noEnd is the first offset of the end of a delete of a range with no upper
// bound.
const noEnd = -1

// put copies p into the buffer of the batch, and returns its offsets.
func (b *Batch) put(p []byte) [2]int {
	start := len(b.buf)
	b.buf = append(b.buf, p...)
	return [2]int{start, len(b.buf)}
}

// bytes returns the bytes of the batch at the offsets at. The slice has no
// room after its end, so an append to it does not change the batch.
func (b *Batch) bytes(at [2]int) []byte { return b.buf[at[0]:at[1]:at[1]] }

// keyOf, valueOf, and endOf return the key, the value, and the end of the
// write o of the batch. endOf returns nil for a delete of a range with no
// upper bound.
func (b *Batch) keyOf(o *op) []byte { return b.bytes(o.key) }

func (b *Batch) valueOf(o *op) []byte {
	if o.large {
		return b.large[o.value[0]]
	}
	return b.bytes(o.value)
}

func (b *Batch) endOf(o *op) []byte {
	if o.end[0] == noEnd {
		return nil
	}
	return b.bytes(o.end)
}

// Set writes value at key. It replaces the value that key has.
func (b *Batch) Set(key, value []byte) {
	o := op{kind: opSet, key: b.put(key)}
	if int64(len(value)) >= base.LargeValueThreshold() {
		o.large, o.value = true, [2]int{len(b.large), 0}
		b.large = append(b.large, clone(value))
	} else {
		o.value = b.put(value)
	}
	b.ops = append(b.ops, o)
}

// Delete removes key. A key that has no value stays without one.
func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, op{kind: opDelete, key: b.put(key)})
}

// DeleteRange removes every key from lower up to upper. lower is in the
// range, and upper is not. A nil upper is after every key.
func (b *Batch) DeleteRange(lower, upper []byte) {
	b.DeleteRangeElapsed(lower, upper, 0)
}

// DeleteRangeElapsed removes every key from lower up to upper, carrying the
// elapsed duration since the deletion originated (0 when originating with this
// batch).
func (b *Batch) DeleteRangeElapsed(lower, upper []byte, elapsed time.Duration) {
	o := op{kind: opDeleteRange, key: b.put(lower), end: [2]int{noEnd, noEnd}, elapsed: elapsed}
	if upper != nil {
		o.end = b.put(upper)
	}
	b.ops = append(b.ops, o)
}

// SetApplied gives the batch the applied record. The Store keeps the record
// of the last batch that has one.
func (b *Batch) SetApplied(record []byte) { b.applied = clone(record) }

// SetOnDurable sets the function that the flush that makes the batch durable
// calls once for each Write that takes the batch, after the durable state
// holds the batch and before AfterFlush.
// When Write fails, or the Store breaks before that flush, no one calls fn.
// fn may call Batches, Unflushed, and DurableApplied, and no other method of
// the Store. fn can be nil.
func (b *Batch) SetOnDurable(fn func()) { b.onDurable = fn }

// clone returns a copy of b that is not nil, so that an empty key or value
// stays apart from no value.
func clone(b []byte) []byte { return append([]byte{}, b...) }
