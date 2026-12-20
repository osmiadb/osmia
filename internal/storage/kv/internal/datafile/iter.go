package datafile

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
)

// errClosed is the error of an Iter after Close.
var errClosed = errors.New("the iterator of the data file is closed")

// Iter is a base.Iterator over the items of a data file whose keys are in a
// range. It is for one goroutine. It holds the blocks on its path in the
// cache until it moves off them, and until Close.
type Iter struct {
	r   *Reader
	rng base.Range
	// noFill makes the reads of the blocks keep no block in the cache.
	noFill bool
	// blocks, when non-nil, overrides r.blocks for this iterator's block reads.
	blocks *cache.Cache
	// frames are the index blocks on the path from the root to the data
	// block, one for each level of the index. frames[0] is the root.
	frames []frame
	data   block.Data
	// dblk holds the data block in the cache.
	dblk cache.Handle
	dpos int
	// at reports whether the iterator is at an item.
	at   bool
	err  error
	kbuf []byte
	sep  []byte
}

// frame is an index block on the path of an Iter.
type frame struct {
	idx block.Index
	// blk holds the block in the cache. The root is not in the cache, and
	// its frame holds no block.
	blk cache.Handle
	pos int
	// off is the offset of the block. Its children end at off or before.
	off uint64
	// after is the separator before the block in its parent, or the one
	// before the parent, and so on. The keys of the block are after it. When
	// hasAfter is false, the block is the first of its level.
	after    []byte
	hasAfter bool
	// child is the position in idx of the child that the frame below, or
	// the data block, holds, or -1 when it holds none.
	child int
}

var _ base.Iterator = (*Iter)(nil)

// Iter returns an iterator over the items whose keys are in rng.
func (r *Reader) Iter(rng base.Range) *Iter { return r.iter(rng, false, nil) }

// IterNoFill returns an iterator over the items whose keys are in rng, which
// takes the blocks that the cache holds from the cache, and keeps no block
// that it reads in the cache. So a walk of a whole file for the background
// work drops no block that the reads use.
func (r *Reader) IterNoFill(rng base.Range) *Iter { return r.iter(rng, true, nil) }

func (r *Reader) iter(rng base.Range, noFill bool, blocks *cache.Cache) *Iter {
	it := &Iter{r: r, rng: rng, noFill: noFill, blocks: blocks, frames: make([]frame, r.tail.Height)}
	for l := range it.frames {
		it.frames[l].child = -1
	}
	it.frames[0].idx, it.frames[0].off = r.root, r.tail.Root.Offset
	return it
}

// First moves to the first item in the range.
func (it *Iter) First() bool { return it.SeekGE(it.rng.Lower) }

// Last moves to the last item in the range.
func (it *Iter) Last() bool {
	if it.err != nil {
		return false
	}
	it.at = false
	if it.rng.IsEmpty() {
		return false
	}
	if u, ok := it.rng.Upper.Key(); ok {
		return it.SeekLT(u)
	}
	it.frames[0].pos = it.r.root.Len() - 1
	for l := range it.frames {
		if f := &it.frames[l]; f.child != f.pos && !it.load(l) {
			return false
		}
		if l+1 < len(it.frames) {
			it.frames[l+1].pos = it.frames[l+1].idx.Len() - 1
		} else {
			it.dpos = it.data.Len() - 1
		}
	}
	return it.inRange()
}

// SeekGE moves to the first item in the range whose key is not before key.
// It loads a block only when the search leads to a child other than the one
// that the iterator holds, so a seek near the last one reads, decodes, and
// checks no block again.
func (it *Iter) SeekGE(key []byte) bool {
	if it.err != nil {
		return false
	}
	if bytes.Compare(key, it.rng.Lower) < 0 {
		key = it.rng.Lower
	}
	it.at = false
	if !it.rng.Upper.After(key) {
		return false
	}
	// Every key of the file is before key when the root has no separator
	// that is not before key. Below the root, the search of an index block
	// always finds a separator: load checked that the last separator of the
	// index block is the separator of its handle, and the search of the
	// parent found that separator not before key. The search of a data block
	// finds no key when key is after the largest key of the block and not
	// after the separator of its handle. Then the first key of the next data
	// block is the first key not before key, because it is after that
	// separator.
	it.frames[0].pos = it.r.root.Search(key)
	if it.frames[0].pos == it.r.root.Len() {
		return false
	}
	for l := range it.frames {
		if f := &it.frames[l]; f.child != f.pos && !it.load(l) {
			return false
		}
		if l+1 < len(it.frames) {
			it.frames[l+1].pos = it.frames[l+1].idx.Search(key)
		} else {
			it.dpos = it.data.Search(key)
		}
	}
	if it.dpos == it.data.Len() {
		return it.nextBlock()
	}
	return it.inRange()
}

// SeekLT moves to the last item in the range whose key is before key.
// It loads a block only when the search leads to a child other than the one
// that the iterator holds, so a seek near the last one reads, decodes, and
// checks no block again.
func (it *Iter) SeekLT(key []byte) bool {
	if it.err != nil {
		return false
	}
	it.at = false
	if u, ok := it.rng.Upper.Key(); ok && bytes.Compare(key, u) > 0 {
		key = u
	}
	if bytes.Compare(key, it.rng.Lower) <= 0 {
		return false
	}
	// Search finds the first child whose separator is not before key. When
	// every separator is before key, the last child holds the largest key
	// before key. When the selected child holds only keys not before key, the
	// last key of the previous data block is before the separator before that
	// child, and therefore before key.
	it.frames[0].pos = min(it.r.root.Search(key), it.r.root.Len()-1)
	for l := range it.frames {
		if f := &it.frames[l]; f.child != f.pos && !it.load(l) {
			return false
		}
		if l+1 < len(it.frames) {
			idx := &it.frames[l+1].idx
			it.frames[l+1].pos = min(idx.Search(key), idx.Len()-1)
		} else {
			it.dpos = it.data.Search(key) - 1
		}
	}
	if it.dpos < 0 {
		return it.prevBlock()
	}
	return it.inRange()
}

// SetUpper makes u the upper bound of the range. u is not after the upper
// bound of the range that Iter gave. The iterator is at no item until the
// next seek.
func (it *Iter) SetUpper(u base.Upper) {
	it.rng.Upper = u
	it.at = false
}

// SetBounds makes rng the range of the iterator. The iterator is at no item
// until the next seek.
func (it *Iter) SetBounds(rng base.Range) {
	it.rng = rng
	it.at = false
}

// Next moves to the next item in the range.
func (it *Iter) Next() bool {
	if !it.at {
		return false
	}
	it.dpos++
	if it.dpos < it.data.Len() {
		return it.inRange()
	}
	return it.nextBlock()
}

// Prev moves to the previous item in the range.
func (it *Iter) Prev() bool {
	if !it.at {
		return false
	}
	it.dpos--
	if it.dpos >= 0 {
		return it.inRange()
	}
	return it.prevBlock()
}

// nextBlock moves to the first item of the next data block. It climbs to the
// lowest index block on the path that has a next child, and goes down the
// first children from there.
func (it *Iter) nextBlock() bool {
	it.at = false
	l := len(it.frames) - 1
	for l >= 0 && it.frames[l].pos+1 >= it.frames[l].idx.Len() {
		l--
	}
	if l < 0 {
		return false
	}
	it.frames[l].pos++
	for ; l < len(it.frames); l++ {
		if !it.load(l) {
			return false
		}
		if l+1 < len(it.frames) {
			it.frames[l+1].pos = 0
		}
	}
	it.dpos = 0
	return it.inRange()
}

// prevBlock moves to the last item of the previous data block. It climbs to
// the lowest index block on the path that has a previous child, and goes down
// the last children from there.
func (it *Iter) prevBlock() bool {
	it.at = false
	l := len(it.frames) - 1
	for l >= 0 && it.frames[l].pos == 0 {
		l--
	}
	if l < 0 {
		return false
	}
	it.frames[l].pos--
	for ; l < len(it.frames); l++ {
		if !it.load(l) {
			return false
		}
		if l+1 < len(it.frames) {
			it.frames[l+1].pos = it.frames[l+1].idx.Len() - 1
		}
	}
	it.dpos = it.data.Len() - 1
	return it.inRange()
}

// inRange reports whether the item at dpos is in the range, and keeps the
// answer.
func (it *Iter) inRange() bool {
	it.kbuf = it.data.AppendKey(it.kbuf[:0], it.dpos)
	it.at = it.rng.Contains(it.kbuf)
	return it.at
}

// load reads the child at the position of the frame of the level, into the
// frame below it or into the data block. It checks that the last separator
// of an index block is the separator of its handle, that the largest key of
// a data block is not after the separator of its handle, and that the
// smallest key of the child is after the separator before it.
func (it *Iter) load(level int) bool {
	f := &it.frames[level]
	f.child = -1
	h := f.idx.Handle(f.pos)
	it.sep = f.idx.AppendSeparator(it.sep[:0], f.pos)
	after, hasAfter := f.after, f.hasAfter
	if f.pos > 0 {
		after, hasAfter = f.idx.AppendSeparator(nil, f.pos-1), true
	}
	if level+1 < len(it.frames) {
		c := &it.frames[level+1]
		idx, blk, err := it.r.readIndex(h, f.off, it.noFill, it.blocks)
		if err != nil {
			return it.fail(h, err)
		}
		c.blk.Release()
		c.blk, c.idx, c.child = blk, idx, -1
		c.off, c.after, c.hasAfter = h.Offset, after, hasAfter
		last := c.idx.AppendSeparator(it.kbuf[:0], c.idx.Len()-1)
		if !bytes.Equal(last, it.sep) {
			return it.fail(h, corrupted("the last separator of an index block is not the separator of its handle"))
		}
		if hasAfter {
			first := c.idx.AppendSeparator(it.kbuf[:0], 0)
			if bytes.Compare(first, after) <= 0 {
				return it.fail(h, corrupted("the first separator of an index block is not after the separator before its handle"))
			}
		}
		f.child = f.pos
		return true
	}
	data, blk, err := it.r.readData(h, f.off, it.noFill, it.blocks)
	if err != nil {
		return it.fail(h, err)
	}
	it.dblk.Release()
	it.dblk, it.data = blk, data
	last := it.data.AppendKey(it.kbuf[:0], it.data.Len()-1)
	if bytes.Compare(last, it.sep) > 0 {
		return it.fail(h, corrupted("the last key of a data block is after the separator of its handle"))
	}
	first := it.data.AppendKey(it.kbuf[:0], 0)
	if hasAfter && bytes.Compare(first, after) <= 0 {
		return it.fail(h, corrupted("the first key of a data block is not after the separator before its handle"))
	}
	if !hasAfter && !bytes.Equal(first, it.r.props.Smallest) {
		return it.fail(h, corrupted("the first key of the first data block is not the smallest key of the properties"))
	}
	f.child = f.pos
	return true
}

// fail breaks the disk.FS of the Reader with err, a failure of the block at
// h, and keeps the first error of the disk.FS.
func (it *Iter) fail(h block.Handle, err error) bool {
	it.at = false
	it.err = it.r.d.Fail(fmt.Errorf("read the block at the offset %d of the data file %s: %w", h.Offset, it.r.name, err))
	return false
}

// Item returns the item at which the iterator is.
func (it *Iter) Item() base.Item {
	item := it.data.Item(it.kbuf[:0], it.dpos)
	it.kbuf = item.Key
	return item
}

// Err returns the error that stopped the iterator, or nil.
func (it *Iter) Err() error {
	if errors.Is(it.err, errClosed) {
		return nil
	}
	return it.err
}

// Close releases the iterator and the blocks that it holds in the cache,
// and returns the error of Err.
func (it *Iter) Close() error {
	err := it.Err()
	it.at = false
	if it.err == nil {
		it.err = errClosed
	}
	for i := range it.frames {
		it.frames[i].blk.Release()
	}
	it.dblk.Release()
	it.data = block.Data{}
	return err
}
