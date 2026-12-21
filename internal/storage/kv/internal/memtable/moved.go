package memtable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// The first byte of the key of each item of a moved memtable.
const (
	// movedMeta starts the key of the header and of each range deletion.
	movedMeta = 0x00
	// movedWrite starts the key of each write.
	movedWrite = 0x01
)

// The bytes that end the key of a write in the key of its item, and the
// bytes of a 0x00 byte of the key.
const (
	escapeByte = 0xff
	endByte    = 0x01
)

// headerKey is the key of the header of a moved memtable.
var headerKey = []byte{movedMeta}

// deletionKeys are the keys of the range deletions of a moved memtable: the
// keys after the header and before the writes.
var deletionKeys = base.Range{Lower: []byte{movedMeta, 0}, Upper: base.UpperAt([]byte{movedWrite})}

// The sizes of the parts of the items of a moved memtable.
const (
	headerSize      = 8     // the value of the header: the number of the range deletions
	deletionKeySize = 1 + 8 // the key of a range deletion: movedMeta and its index
	seqSize         = 8     // the number at the end of the key of a write
)

// ItemWriter takes the items of a moved memtable in the order of their keys.
// It copies the key and the value of each item. *datafile.Writer is an
// ItemWriter.
type ItemWriter interface {
	Add(it base.Item) error
}

// ItemReader returns an iterator over the items of a moved memtable whose
// keys are in rng.
type ItemReader func(rng base.Range) base.Iterator

// appendEscaped appends key with each 0x00 byte as 0x00 0xff, and then 0x00
// 0x01. The bytes keep the order of the keys, and no key gives a prefix of
// the bytes of another key.
func appendEscaped(dst, key []byte) []byte {
	for _, c := range key {
		dst = append(dst, c)
		if c == 0 {
			dst = append(dst, escapeByte)
		}
	}
	return append(dst, 0, endByte)
}

// appendWritePrefix appends the start of the key of each write of key: the
// keys of its writes start with it, and no other key does.
func appendWritePrefix(dst, key []byte) []byte {
	return appendEscaped(append(dst, movedWrite), key)
}

// appendWriteKey appends the key of the item of the write of key with the
// number seq.
func appendWriteKey(dst, key []byte, seq uint64) []byte {
	return binary.BigEndian.AppendUint64(appendWritePrefix(dst, key), ^seq)
}

// appendHeader appends the value of the header of a moved memtable with dels
// range deletions.
func appendHeader(dst []byte, dels uint64) []byte {
	return binary.LittleEndian.AppendUint64(dst, dels)
}

// appendDeletionKey appends the key of the item of the range deletion with
// the index i.
func appendDeletionKey(dst []byte, i uint64) []byte {
	return binary.BigEndian.AppendUint64(append(dst, movedMeta), i)
}

// appendDeletionValue appends the value of the item of the range deletion r
// with the number seq.
func appendDeletionValue(dst []byte, seq uint64, r base.Range) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, seq)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(len(r.Lower)))
	dst = append(dst, r.Lower...)
	if k, ok := r.Upper.Key(); ok {
		return append(append(dst, 1), k...)
	}
	return append(dst, 0)
}

// corrupted returns an error with the mark of corrupted data.
func corrupted(format string, args ...any) error {
	return diskerr.Corrupted(fmt.Errorf(format, args...))
}

// decodeHeader returns the number of the range deletions from the item of
// the header.
func decodeHeader(it base.Item) (uint64, error) {
	if !bytes.Equal(it.Key, headerKey) || it.Kind != base.KindValue || len(it.Value) != headerSize {
		return 0, corrupted("the header of a moved memtable has a key of %d bytes, the kind %s, and a value of %d bytes, want the key 0x00, a value, and %d bytes", len(it.Key), it.Kind, len(it.Value), headerSize)
	}
	return binary.LittleEndian.Uint64(it.Value), nil
}

// decodeDeletion returns the index, the number, and the range of the item of
// a range deletion. The range points into the value of the item.
func decodeDeletion(it base.Item) (index, seq uint64, r base.Range, err error) {
	if len(it.Key) != deletionKeySize || it.Key[0] != movedMeta || it.Kind != base.KindValue {
		return 0, 0, base.Range{}, corrupted("a range deletion of a moved memtable has a key of %d bytes and the kind %s, want %d bytes from 0x00 and a value", len(it.Key), it.Kind, deletionKeySize)
	}
	index = binary.BigEndian.Uint64(it.Key[1:])
	v := it.Value
	if len(v) < 8+8+1 {
		return 0, 0, base.Range{}, corrupted("the range deletion %d of a moved memtable has %d bytes, fewer than the %d bytes of an empty one", index, len(v), 8+8+1)
	}
	seq = binary.LittleEndian.Uint64(v)
	n := binary.LittleEndian.Uint64(v[8:])
	v = v[16:]
	if seq == 0 || n >= uint64(len(v)) {
		return 0, 0, base.Range{}, corrupted("the range deletion %d of a moved memtable has the number %d and a lower bound of %d bytes in %d bytes, want a number from 1 and the bound before the flag of the upper bound", index, seq, n, len(v))
	}
	r.Lower, v = v[:n:n], v[n:]
	switch {
	case v[0] == 0 && len(v) == 1:
		r.Upper = base.NoUpper()
	case v[0] == 1:
		r.Upper = base.UpperAt(v[1:])
	default:
		return 0, 0, base.Range{}, corrupted("the range deletion %d of a moved memtable has the flag %d of its upper bound and %d bytes after it, want 0 and none, or 1", index, v[0], len(v)-1)
	}
	if r.IsEmpty() {
		return 0, 0, base.Range{}, corrupted("the range deletion %d of a moved memtable is empty", index)
	}
	return index, seq, r, nil
}

// decodeWriteKey appends the key of a write to dst, from the key of its
// item, and returns it with the number of the write.
func decodeWriteKey(dst, b []byte) (key []byte, seq uint64, err error) {
	if len(b) == 0 || b[0] != movedWrite {
		return nil, 0, corrupted("a write of a moved memtable has a key of %d bytes that does not start with 0x01", len(b))
	}
	for i := 1; i < len(b); i++ {
		if b[i] != 0 {
			dst = append(dst, b[i])
			continue
		}
		if i+1 == len(b) {
			break
		}
		i++
		switch b[i] {
		case escapeByte:
			dst = append(dst, 0)
			continue
		case endByte:
			rest := b[i+1:]
			if len(rest) != seqSize {
				return nil, 0, corrupted("a write of a moved memtable has %d bytes after the end of its key, want %d", len(rest), seqSize)
			}
			seq = ^binary.BigEndian.Uint64(rest)
			if seq == 0 {
				return nil, 0, corrupted("a write of a moved memtable has the number 0")
			}
			return dst, seq, nil
		}
		return nil, 0, corrupted("a write of a moved memtable has a 0x00 byte at the byte %d of its key that neither 0xff nor 0x01 follows", i-1)
	}
	return nil, 0, corrupted("a write of a moved memtable has a key of %d bytes with no end", len(b))
}

// checkWrite returns an error unless the item of a write is a value or a
// delete mark.
func checkWrite(it base.Item) error {
	if it.Kind != base.KindValue && it.Kind != base.KindDelete {
		return corrupted("a write of a moved memtable has the kind %s, want a value or a delete mark", it.Kind)
	}
	return nil
}

// errNotFrozen is the error of WriteMoved of a memtable that takes batches.
var errNotFrozen = errors.New("a memtable that is not frozen cannot move to a file")

// WriteMoved gives w the items of the moved form of the memtable, in the
// order of their keys: the header, each range deletion from the oldest, and
// each write with its number. The memtable must be frozen. WriteMoved returns
// the first error of w.
func (m *Memtable) WriteMoved(w ItemWriter) error {
	if !m.Frozen() {
		return errNotFrozen
	}
	r := m.reader()
	var dels []uint64
	for d := m.dels.Load(); d != 0; d = r.word(d, delPrev) {
		dels = append(dels, d)
	}
	value := appendHeader(nil, uint64(len(dels)))
	if err := w.Add(base.Item{Key: headerKey, Kind: base.KindValue, Value: value}); err != nil {
		return err
	}
	var key []byte
	for i := range dels {
		seq, rg := r.deletion(dels[len(dels)-1-i])
		key = appendDeletionKey(key[:0], uint64(i))
		value = appendDeletionValue(value[:0], seq, rg)
		if err := w.Add(base.Item{Key: key, Kind: base.KindValue, Value: value}); err != nil {
			return err
		}
	}
	for x := r.link(m.head, 0); x != 0; x = r.link(x, 0) {
		it := r.item(x)
		key = appendWriteKey(key[:0], it.Key, r.word(x, nodeSeq))
		if err := w.Add(base.Item{Key: key, Kind: it.Kind, Value: it.Value}); err != nil {
			return err
		}
	}
	return nil
}

// Moved is a memtable that moved to a file: it reads the items that
// WriteMoved gave, through an ItemReader, and gives the results of the
// memtable at every number. Its methods are safe for concurrent use when the
// iterators of its ItemReader are.
type Moved struct {
	read ItemReader
	fail func(error) error
	// dels is the number of the range deletions.
	dels uint64
}

// joinErr combines err and next with errors.Join, keeping err unchanged when
// next is nil or already matched by err (such as the same sticky disk error).
func joinErr(err, next error) error {
	switch {
	case err == nil:
		return next
	case next == nil || errors.Is(err, next):
		return err
	default:
		return errors.Join(err, next)
	}
}

// OpenMoved returns the moved memtable whose items read gives. It reads the
// header. fail breaks the storage engine with an error that the moved
// memtable finds, and returns the first error of the storage engine. Each
// error of the moved memtable and of its iterators is an error that fail
// returned.
func OpenMoved(read ItemReader, fail func(error) error) (*Moved, error) {
	it := read(base.Range{Lower: headerKey, Upper: base.UpperAt(deletionKeys.Lower)})
	var dels uint64
	var err error
	switch {
	case it.First():
		dels, err = decodeHeader(it.Item())
	case it.Err() == nil:
		err = corrupted("a moved memtable has no header")
	}
	err = joinErr(err, it.Close())
	if err != nil {
		return nil, fail(err)
	}
	return &Moved{read: read, fail: fail, dels: dels}, nil
}

// Get returns what the memtable knows of key at the number n, as
// Memtable.Get does. The slices of the item are the caller's.
func (mv *Moved) Get(key []byte, n uint64) (base.Item, Lookup, error) {
	prefix := appendWritePrefix(nil, key)
	end := slices.Clone(prefix)
	end[len(end)-1]++ // after the key of each write of key
	it := mv.read(base.Range{Lower: prefix, Upper: base.UpperAt(end)})
	var (
		item  base.Item
		seq   uint64
		found bool
		err   error
	)
	// The writes of key are in the descending order of their numbers, so
	// the first one at the key of n or after it is the write at n.
	if it.SeekGE(binary.BigEndian.AppendUint64(slices.Clip(prefix), ^n)) {
		w := it.Item()
		item.Key, seq, err = decodeWriteKey(nil, w.Key)
		if err == nil {
			err = checkWrite(w)
		}
		item.Kind, found = w.Kind, true
		if w.Kind == base.KindValue {
			item.Value = append([]byte{}, w.Value...)
		}
	}
	err = joinErr(err, it.Close())
	if err != nil {
		return base.Item{}, LookBelow, mv.fail(err)
	}
	if mv.dels > 0 {
		hidden := false
		err := mv.deletions(func(s uint64, r base.Range) {
			// A range deletion hides the write when it is newer.
			if s <= n && (!found || s > seq) && r.Contains(key) {
				hidden = true
			}
		})
		if err != nil {
			return base.Item{}, LookBelow, err
		}
		if hidden {
			return base.Item{}, RangeDeleted, nil
		}
	}
	if found {
		return item, Written, nil
	}
	return base.Item{}, LookBelow, nil
}

// deletions calls fn with the number and the range of each range deletion,
// from the oldest. The range is valid until fn returns. It checks that the
// file holds as many as the header says.
func (mv *Moved) deletions(fn func(seq uint64, r base.Range)) error {
	it := mv.read(deletionKeys)
	var count uint64
	var err error
	for ok := it.First(); ok && err == nil; ok = it.Next() {
		var (
			seq uint64
			r   base.Range
		)
		if _, seq, r, err = decodeDeletion(it.Item()); err == nil {
			fn(seq, r)
			count++
		}
	}
	err = joinErr(err, it.Close())
	if err == nil && count != mv.dels {
		err = corrupted("a moved memtable holds %d range deletions, and its header says %d", count, mv.dels)
	}
	if err != nil {
		return mv.fail(err)
	}
	return nil
}

// Walk returns an iterator over the keys of bounds at the number n, as
// Memtable.Walk does.
func (mv *Moved) Walk(n uint64, bounds base.Range) *MovedIter {
	it := &MovedIter{mv: mv, n: n, bounds: bounds, dels: &Deletions{}}
	if mv.dels > 0 {
		var spans []span
		err := mv.deletions(func(s uint64, r base.Range) {
			if s <= n && r.Overlaps(bounds) {
				r.Lower = slices.Clone(r.Lower)
				if k, ok := r.Upper.Key(); ok {
					r.Upper = base.UpperAt(slices.Clone(k))
				}
				spans = append(spans, span{r: r, prio: s})
			}
		})
		if err != nil {
			it.err = err
		}
		it.dels.f = fragment(spans)
	}
	lower := appendWritePrefix(nil, bounds.Lower)
	upper := base.UpperAt([]byte{movedWrite + 1})
	if k, ok := bounds.Upper.Key(); ok {
		upper = base.UpperAt(appendWritePrefix(nil, k))
	}
	it.under = mv.read(base.Range{Lower: lower, Upper: upper})
	return it
}

// MovedIter walks the keys of a range of a moved memtable at a number. It is
// a base.Iterator.
type MovedIter struct {
	mv     *Moved
	n      uint64
	bounds base.Range
	dels   *Deletions
	// under walks the items of the writes in bounds.
	under base.Iterator
	// at reports whether the iterator is at an item. key is the key of the
	// item, and scratch holds a key that the iterator decodes.
	at      bool
	item    base.Item
	key     []byte
	scratch []byte
	err     error
}

var _ base.Iterator = (*MovedIter)(nil)

// Deletions returns the range deletions that overlap the range of the walk,
// at its number, as Iter.Deletions does. After a failed read of the range
// deletions, it has none, and Err returns the failure.
func (it *MovedIter) Deletions() *Deletions { return it.dels }

// First moves to the first item.
func (it *MovedIter) First() bool { return it.SeekGE(it.bounds.Lower) }

// Last moves to the last item.
func (it *MovedIter) Last() bool {
	it.at = false
	if it.err != nil {
		return false
	}
	if it.bounds.IsEmpty() {
		return false
	}
	return it.settleBack(it.under.Last())
}

// SeekGE moves to the first item whose key is not before key.
func (it *MovedIter) SeekGE(key []byte) bool {
	it.at = false
	if it.err != nil {
		return false
	}
	if bytes.Compare(key, it.bounds.Lower) < 0 {
		key = it.bounds.Lower
	}
	it.scratch = appendWritePrefix(it.scratch[:0], key)
	return it.settle(it.under.SeekGE(it.scratch))
}

// SeekLT moves to the last item whose key is before key.
func (it *MovedIter) SeekLT(key []byte) bool {
	it.at = false
	if it.err != nil {
		return false
	}
	if u, ok := it.bounds.Upper.Key(); ok && bytes.Compare(key, u) > 0 {
		key = u
	}
	if bytes.Compare(key, it.bounds.Lower) <= 0 {
		return false
	}
	it.scratch = appendWritePrefix(it.scratch[:0], key)
	return it.settleBack(it.under.SeekLT(it.scratch))
}

// Next moves to the next item.
func (it *MovedIter) Next() bool {
	if !it.at {
		return false
	}
	it.at = false
	return it.settle(it.skipKey())
}

// Prev moves to the previous item.
func (it *MovedIter) Prev() bool {
	if !it.at {
		return false
	}
	it.at = false
	if bytes.Compare(it.key, it.bounds.Lower) <= 0 {
		return false
	}
	it.scratch = appendWritePrefix(it.scratch[:0], it.key)
	return it.settleBack(it.under.SeekLT(it.scratch))
}

// skipKey moves the items past the writes of the key of the item, and
// reports whether they are at an item.
func (it *MovedIter) skipKey() bool {
	for {
		if !it.under.Next() {
			return false
		}
		k, _, err := decodeWriteKey(it.scratch[:0], it.under.Item().Key)
		if err != nil {
			return it.fail(err)
		}
		it.scratch = k
		if !bytes.Equal(k, it.key) {
			return true
		}
	}
}

// settle moves to the first item at the item of the writes or after it. ok
// reports whether the items are at one.
func (it *MovedIter) settle(ok bool) bool {
	for ok {
		w := it.under.Item()
		k, seq, err := decodeWriteKey(it.scratch[:0], w.Key)
		if err == nil {
			err = checkWrite(w)
		}
		if err != nil {
			return it.fail(err)
		}
		it.scratch = k
		if seq > it.n {
			ok = it.under.Next() // a newer write of the key, or of a key after it
			continue
		}
		// The first write of a key at n or before it is the write at n.
		it.key = append(it.key[:0], k...)
		if s, hidden := it.dels.Covering(k); hidden && s > seq {
			ok = it.skipKey() // a newer range deletion hides the write
			continue
		}
		it.item = base.Item{Key: it.key, Kind: w.Kind}
		if w.Kind == base.KindValue {
			it.item.Value = w.Value
		}
		it.at = true
		return true
	}
	if err := it.under.Err(); err != nil {
		return it.fail(err)
	}
	return false
}

// settleBack moves to the last visible item at or before the key of the
// current write of it.under. ok reports whether it.under is at a write.
func (it *MovedIter) settleBack(ok bool) bool {
	for ok {
		w := it.under.Item()
		k, seq, err := decodeWriteKey(it.scratch[:0], w.Key)
		if err == nil {
			err = checkWrite(w)
		}
		if err != nil {
			return it.fail(err)
		}
		it.key = append(it.key[:0], k...)
		// Writes of a key are stored in descending seq order, so the write at
		// which SeekLT or Last landed has the smallest seq for it.key. If it is
		// newer than it.n, no write of it.key is visible.
		if seq > it.n {
			it.scratch = appendWritePrefix(it.scratch[:0], it.key)
			ok = it.under.SeekLT(it.scratch)
			continue
		}
		// Seek to the newest write of it.key with seq <= it.n.
		it.scratch = appendWriteKey(it.scratch[:0], it.key, it.n)
		if !it.under.SeekGE(it.scratch) {
			if err := it.under.Err(); err != nil {
				return it.fail(err)
			}
			return it.fail(corrupted("a moved memtable lost a visible write while seeking backward"))
		}
		w = it.under.Item()
		k2, seq2, err := decodeWriteKey(it.scratch[:0], w.Key)
		if err == nil {
			err = checkWrite(w)
		}
		if err != nil {
			return it.fail(err)
		}
		if !bytes.Equal(k2, it.key) || seq2 > it.n {
			return it.fail(corrupted("a moved memtable write is out of order while seeking backward"))
		}
		if s, hidden := it.dels.Covering(it.key); hidden && s > seq2 {
			it.scratch = appendWritePrefix(it.scratch[:0], it.key)
			ok = it.under.SeekLT(it.scratch)
			continue
		}
		it.item = base.Item{Key: it.key, Kind: w.Kind}
		if w.Kind == base.KindValue {
			it.item.Value = w.Value
		}
		it.at = true
		return true
	}
	if err := it.under.Err(); err != nil {
		return it.fail(err)
	}
	return false
}

// fail keeps the first error of the storage engine for err, and reports that
// the iterator is at no item.
func (it *MovedIter) fail(err error) bool {
	if it.err == nil {
		it.err = it.mv.fail(err)
	}
	it.at = false
	return false
}

// Item returns the item at which the iterator is. Its slices are valid until
// the iterator moves.
func (it *MovedIter) Item() base.Item { return it.item }

// Err returns the error that stopped the iterator, or nil.
func (it *MovedIter) Err() error { return it.err }

// Close releases the iterator, and returns the error of Err.
func (it *MovedIter) Close() error {
	if err := it.under.Close(); err != nil {
		it.err = joinErr(it.err, it.mv.fail(err))
	}
	return it.err
}
