package txn

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// kvWriteOverlay holds the buffered KV writes, bitmap edits, range deletes,
// commit-time stamped puts, and pre-BuildAgain baseline table definitions of a
// transaction.
type kvWriteOverlay struct {
	buffer
	// baseRows holds each rebuilt table's original pre-BuildAgain Rows so
	// repeated BuildAgain cycles always diff rules, column visibility, and
	// RebuildReads probes against the snapshot definition rather than the last
	// re-encoded row format.
	baseRows map[catalog.ObjectID]Rows
	// putsOnCommit is true when a statement of the transaction called
	// PutOnCommit. stamps are the values of the puts of PutOnCommit in the
	// mutations of the last request, which Finalize fills.
	putsOnCommit bool
	stamps       []stamp
}

// stamp is the value of a put of PutOnCommit in the mutations of a request,
// and what gives its value at the commit.
type stamp struct {
	value  []byte
	encode func(commitTime time.Time) ([]byte, error)
}

func newKVWriteOverlay(acct *account.Transaction) kvWriteOverlay {
	return kvWriteOverlay{buffer: newBuffer(acct)}
}

// buffer holds the writes of a transaction: for each key, the last value
// that the transaction put there, or its delete, and the ranges of the keys
// that the transaction deleted. A write of a row keeps the table of the row
// too, and a delete of ranges that depend on the catalog keeps what builds
// them. The account of the transaction counts the last write at each key,
// and not the deletes of ranges.
type buffer struct {
	acct   *account.Transaction
	writes map[string]write
	// order holds the keys of writes in order, so that a scan finds the
	// writes of its range without a walk of every write.
	order keyOrder
	// bitmaps holds buffered forward bitmap chunk bit edits per 0x00 chunk key.
	// Keys in bitmaps are disjoint from keys in writes.
	bitmaps     map[string]*bitmapEdit
	bitmapOrder keyOrder
	// deletes are the deletes of ranges of the transaction, in their
	// order.
	deletes []deletion
}

// bitmapEdit holds uncommitted bit sets and clears (offsets 0..4095) for one
// 4,096-bit forward bitmap chunk key. set and clear are strictly ascending and
// disjoint.
type bitmapEdit struct {
	set   []uint16
	clear []uint16
}

// pendingOverlay is one buffered key in writes or bitmaps, in sorted key order.
type pendingOverlay struct {
	key      string
	isBitmap bool
}

// write is the last write of a transaction at one key.
type write struct {
	value   []byte
	deleted bool
	// rows is the table of the row whose key, and value for a put, the
	// write holds. It is nil for a key that is not the key of a row, such
	// as a key of the catalog.
	rows Rows
	// origin is the key at the snapshot of the row that the write of a row
	// comes from: the row that a put changed, also after it moved the row
	// to another key, or that a delete removed. It is nil for a row that
	// the transaction inserted, and for a key that is not the key of a row.
	origin []byte
	// step is the batch statement index that wrote this row, or none when
	// written outside a batch step or by an interactive transaction.
	step opt.Val[int]
	// onCommit gives the value that the commit writes in place of value,
	// for a put of Tx.PutOnCommit. It is nil for any other write.
	onCommit func(commitTime time.Time) ([]byte, error)
}

// newBuffer returns an empty buffer whose writes acct counts.
func newBuffer(acct *account.Transaction) buffer {
	return buffer{acct: acct, writes: map[string]write{}}
}

// putOnCommit writes placeholder at key and records that the overlay holds a
// put whose value Finalize fills from the commit time.
func (o *kvWriteOverlay) putOnCommit(key, placeholder []byte, encode func(commitTime time.Time) ([]byte, error)) error {
	if err := o.set(key, write{value: placeholder, onCommit: encode}); err != nil {
		return err
	}
	o.putsOnCommit = true
	return nil
}

// stampOnCommit gives each put of PutOnCommit in mutations a value of its
// own, a copy of its placeholder, and keeps those values in o.stamps so that
// Finalize fills them in place. The entry then has each such key once, with
// the value of the commit time, and has the size that the account counted.
// stampOnCommit reports whether mutations have such a put.
func (o *kvWriteOverlay) stampOnCommit(mutations []logentry.Mutation) bool {
	o.stamps = o.stamps[:0]
	if !o.putsOnCommit {
		return false
	}
	for i, m := range mutations {
		p, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		encode := o.writes[string(p.Key)].onCommit
		if encode == nil {
			continue
		}
		p.Value = bytes.Clone(p.Value)
		mutations[i] = p
		o.stamps = append(o.stamps, stamp{value: p.Value, encode: encode})
	}
	return len(o.stamps) > 0
}

// fillStamps returns the Finalize that writes the value of the commit time
// into each stamp of o, and then runs next, when it is not nil. It reads
// o.stamps when it runs, so that it fills those of the mutations that
// BuildAgain built again.
func (o *kvWriteOverlay) fillStamps(next func(commitrequest.Finalized) ([]logentry.Mutation, error)) func(commitrequest.Finalized) ([]logentry.Mutation, error) {
	return func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
		for i, s := range o.stamps {
			v, err := s.encode(f.CommitTime)
			if err != nil {
				return nil, err
			}
			if len(v) != len(s.value) {
				return nil, fmt.Errorf("the value of put %d at the commit has %d bytes, and its placeholder %d", i, len(v), len(s.value))
			}
			copy(s.value, v)
		}
		if next == nil {
			return nil, nil
		}
		return next(f)
	}
}

// put records the write of value at key, which is not the key of a row. The
// buffer keeps value. It fails when the account refuses the write, and then
// records nothing.
func (b *buffer) put(key, value []byte) error {
	return b.set(key, write{value: value})
}

// del records the delete of key, which is not the key of a row. It fails as
// put does.
func (b *buffer) del(key []byte) error {
	return b.set(key, write{deleted: true})
}

// origin returns the origin of a row that replaces the row at the key from,
// or of a row that a statement inserts for a nil from: the origin of the
// write of a row at from, or from itself, the key of a row at the snapshot,
// when the transaction did not write a row there.
func (b *buffer) origin(from []byte) []byte {
	if from == nil {
		return nil
	}
	if w, ok := b.writes[string(from)]; ok && w.rows != nil {
		return w.origin
	}
	return from
}

// set makes w the last write at key, when the account counts it.
func (b *buffer) set(key []byte, w write) error {
	k := string(key)
	old, ok := b.writes[k]
	var err error
	if ok {
		err = b.acct.Replace(key, old.value, w.value)
	} else {
		err = b.acct.Write(key, w.value)
	}
	if err != nil {
		return err
	}
	if _, hadBM := b.bitmaps[k]; hadBM {
		delete(b.bitmaps, k)
		b.bitmapOrder.remove(pointSpan(key))
		b.acct.UnwriteOfSize(key, bitmap.ChunkBitmapEncodedBytes)
	}
	if !ok {
		b.order.add(k)
	}
	b.writes[k] = w
	return nil
}

// editBitmap buffers setting (set == true) or clearing (set == false) bit
// offset in the 4,096-bit forward bitmap chunk at chunkKey.
func (b *buffer) editBitmap(chunkKey []byte, offset uint16, set bool) error {
	if len(chunkKey) == 0 {
		return fmt.Errorf("edit a bitmap chunk: empty key")
	}
	if offset >= bitmap.ChunkBits {
		return fmt.Errorf("edit a bitmap chunk: offset %d is out of range 0..%d", offset, bitmap.ChunkBits-1)
	}
	// rebuilt calls editBitmap during BuildAgain after Close, so only acct.Err
	// is checked here; Tx.SetBitmapBit and Tx.ClearBitmapBit check CheckLive first.
	if err := b.acct.Err(); err != nil {
		return err
	}
	k := string(chunkKey)
	if _, conflict := b.writes[k]; conflict {
		return fmt.Errorf("edit a bitmap chunk: key %x already has a direct write in the transaction", chunkKey)
	}
	e, ok := b.bitmaps[k]
	if !ok {
		if err := b.acct.WriteOfSize(chunkKey, bitmap.ChunkBitmapEncodedBytes); err != nil {
			return err
		}
		e = &bitmapEdit{}
		if b.bitmaps == nil {
			b.bitmaps = map[string]*bitmapEdit{}
		}
		b.bitmaps[k] = e
		b.bitmapOrder.add(k)
	}
	if set {
		e.clear = removeUint16(e.clear, offset)
		e.set = insertUint16(e.set, offset)
	} else {
		e.set = removeUint16(e.set, offset)
		e.clear = insertUint16(e.clear, offset)
	}
	return nil
}

func insertUint16(s []uint16, v uint16) []uint16 {
	i, found := slices.BinarySearch(s, v)
	if found {
		return s
	}
	return slices.Insert(s, i, v)
}

func removeUint16(s []uint16, v uint16) []uint16 {
	i, found := slices.BinarySearch(s, v)
	if !found {
		return s
	}
	return slices.Delete(s, i, i+1)
}

// bitmap returns the buffered bitmap edit at key, and false when none exists.
func (b *buffer) bitmap(key []byte) (*bitmapEdit, bool) {
	e, ok := b.bitmaps[string(key)]
	return e, ok
}

// bitmapKeys returns the buffered bitmap chunk keys of s, in order.
func (b *buffer) bitmapKeys(s KeySpan) []string {
	return b.bitmapOrder.span(s)
}

// overlayKeys returns the sorted union of keys in b.writes and b.bitmaps in
// s. Since writes and bitmaps are disjoint, each key appears once.
func (b *buffer) overlayKeys(s KeySpan) []pendingOverlay {
	ws := b.keys(s)
	bs := b.bitmapKeys(s)
	if len(ws) == 0 && len(bs) == 0 {
		return nil
	}
	out := make([]pendingOverlay, 0, len(ws)+len(bs))
	for len(ws) > 0 && len(bs) > 0 {
		if ws[0] < bs[0] {
			out = append(out, pendingOverlay{key: ws[0]})
			ws = ws[1:]
		} else {
			out = append(out, pendingOverlay{key: bs[0], isBitmap: true})
			bs = bs[1:]
		}
	}
	for _, k := range ws {
		out = append(out, pendingOverlay{key: k})
	}
	for _, k := range bs {
		out = append(out, pendingOverlay{key: k, isBitmap: true})
	}
	return out
}

// bitmapEdits returns all buffered bitmap edits sorted by chunk key.
func (b *buffer) bitmapEdits() []commitrequest.BitmapEdit {
	keys := b.bitmapKeys(everyKey)
	if len(keys) == 0 {
		return nil
	}
	out := make([]commitrequest.BitmapEdit, len(keys))
	for i, k := range keys {
		e := b.bitmaps[k]
		out[i] = commitrequest.BitmapEdit{
			Key:   []byte(k),
			Set:   slices.Clone(e.set),
			Clear: slices.Clone(e.clear),
		}
	}
	return out
}

// get returns the last write at key, and false when the transaction did not
// write key.
func (b *buffer) get(key []byte) (write, bool) {
	w, ok := b.writes[string(key)]
	return w, ok
}

// empty reports whether the transaction wrote nothing.
func (b *buffer) empty() bool {
	return len(b.writes) == 0 && len(b.deletes) == 0 && len(b.bitmaps) == 0
}

// keys returns the keys of s that the transaction wrote, in order. The
// caller owns the slice: later writes do not change it.
func (b *buffer) keys(s KeySpan) []string {
	return b.order.span(s)
}

// originWrites returns deduplicated point ranges for every buffered row write,
// including both its snapshot origin key (when non-empty) and its target row
// key. Baseline-relative row_cell mutation elision reads the target row's
// baseline state, so declaring the target row key ensures concurrent
// BackfillWrites trigger BuildAgain.
func (b *buffer) originWrites() []commitrequest.Range {
	var seen map[string]struct{}
	var out []commitrequest.Range
	for _, k := range b.keys(everyKey) {
		w := b.writes[k]
		if w.rows == nil {
			continue
		}
		for _, key := range [2][]byte{w.origin, []byte(k)} {
			if len(key) == 0 {
				continue
			}
			if _, dup := seen[string(key)]; dup {
				continue
			}
			if seen == nil {
				seen = make(map[string]struct{})
			}
			seen[string(key)] = struct{}{}
			out = append(out, commitrequest.Point(key))
		}
	}
	return out
}

// cachedRow holds the baseline table_row lookup result for one row key.
type cachedRow struct {
	key   []byte
	value opt.Val[[]byte]
}

// rowMarkCache caches the last baseline table_row lookup across contiguous
// sorted row_cell keys belonging to the same row.
type rowMarkCache struct {
	before  func([]byte) ([]byte, bool, error)
	entry   opt.Val[cachedRow]
	scratch []byte
}

func (c *rowMarkCache) get(rowKey []byte) (opt.Val[[]byte], error) {
	if e, ok := c.entry.Get(); ok && bytes.Equal(e.key, rowKey) {
		return e.value, nil
	}
	val, found, err := c.before(rowKey)
	if err != nil {
		return opt.None[[]byte](), err
	}
	var prevKey []byte
	if e, ok := c.entry.Get(); ok {
		prevKey = e.key
	}
	value := opt.None[[]byte]()
	if found {
		value = opt.Some(val)
	}
	c.entry = opt.Some(cachedRow{
		key:   append(prevKey[:0], rowKey...),
		value: value,
	})
	return value, nil
}

func markMatchesPayload(m rowvalue.Mark, payload []byte) bool {
	if uint64(len(payload)) != m.EncodedLength {
		return false
	}
	if sha256.Sum256(payload) != m.SHA256 {
		return false
	}
	return !m.HasPrefix || (len(payload) >= rowvalue.MarkStringPrefixBytes && bytes.Equal(payload[:rowvalue.MarkStringPrefixBytes], m.StringPrefix[:]))
}

// shouldEmitCell reports whether the buffered point mutation w at cellKey
// changes the baseline row_cell state seen after the buffer's range deletes.
// It elides only mutations whose owning table_row is also in b.writes so a
// stray row_cell write for an untouched row is never hidden.
func (b *buffer) shouldEmitCell(cellKey []byte, w write, cache *rowMarkCache) (bool, error) {
	var colID uint32
	var err error
	cache.scratch, colID, err = rowvalue.WriteRowKeyFromCellKey(cache.scratch, cellKey)
	if err != nil {
		return false, err
	}
	rowW, rowTouched := b.writes[string(cache.scratch)]
	if !rowTouched {
		return true, nil
	}
	if b.dropped(cellKey) {
		// Range deletes precede point mutations in the committed entry, so a
		// point delete inside a deleted range is redundant while a put must
		// stay to restore the cell.
		return !w.deleted, nil
	}
	baseVal, err := cache.get(cache.scratch)
	if err != nil {
		return false, err
	}
	var baseMark opt.Val[rowvalue.Mark]
	if val, ok := baseVal.Get(); ok {
		baseMark, err = rowvalue.FindMark(val, colID)
		if err != nil {
			return false, err
		}
	}
	bm, hasBaseMark := baseMark.Get()
	if w.deleted {
		return hasBaseMark, nil
	}
	if !hasBaseMark || rowW.deleted || !markMatchesPayload(bm, w.value) {
		return true, nil
	}
	newMark, err := rowvalue.FindMark(rowW.value, colID)
	if err != nil {
		return false, err
	}
	if nm, hasNewMark := newMark.Get(); hasNewMark && nm.EncodedLength == bm.EncodedLength && nm.SHA256 == bm.SHA256 {
		return false, nil
	}
	return true, nil
}

// mutations returns the writes as the mutations of an entry: a
// TableDeleteRange for each range that the transaction deleted, in the order
// of the deletes, and then, in the order of keys, a TablePut for each value
// and a TableDelete for each delete. keys are keys that the transaction
// wrote. The ranges come first, so that they do not remove the keys that the
// transaction wrote after it deleted them.
//
// It also returns the ranges that the transaction wrote, in the same order:
// each range that it deleted, and the point range of each key of keys. The
// key of a mutation and its range share one copy of the key.
//
// mutations does not consult baseline state.
func (b *buffer) mutations(keyList []string) ([]logentry.Mutation, []commitrequest.Range) {
	n := len(keyList)
	for _, d := range b.deletes {
		n += len(d.ranges)
	}
	mutations := make([]logentry.Mutation, 0, n)
	written := make([]commitrequest.Range, 0, n)
	for _, d := range b.deletes {
		for _, r := range d.ranges {
			mutations = append(mutations, r.deleteRange())
			written = append(written, r.writtenRange())
		}
	}
	for _, k := range keyList {
		w := b.writes[k]
		buf := make([]byte, len(k)+1)
		copy(buf, k)
		key := buf[:len(k):len(k)]
		written = append(written, commitrequest.Range{Lower: key, Upper: buf})
		if w.deleted {
			mutations = append(mutations, logentry.TableDelete{Key: key})
		} else {
			mutations = append(mutations, logentry.TablePut{Key: key, Value: w.value})
		}
	}
	return mutations, written
}

// commitMutations filters keyList against the baseline state read by before
// and returns the resulting entry mutations and written ranges. It omits
// row_cell deletes that have no baseline mark (or are already covered by a
// buffered range delete) and row_cell puts whose baseline and final marks both
// match the payload.
func (b *buffer) commitMutations(keyList []string, before func([]byte) ([]byte, bool, error)) ([]logentry.Mutation, []commitrequest.Range, error) {
	kept := make([]string, 0, len(keyList))
	cache := rowMarkCache{before: before}
	for _, k := range keyList {
		if kind, ok := keys.KindOf([]byte(k)); ok && kind == keys.RowCell {
			emit, err := b.shouldEmitCell([]byte(k), b.writes[k], &cache)
			if err != nil {
				return nil, nil, err
			}
			if !emit {
				continue
			}
		}
		kept = append(kept, k)
	}
	muts, written := b.mutations(kept)
	return muts, written, nil
}

// keyOrder is a set of keys in order. It keeps them in two sorted slices: a
// new key goes into recent, and recent merges into base when it holds more
// keys than the square root of the keys of base. An add then moves O(√n)
// keys, amortized, where a single sorted slice moves O(n), and a range is
// two binary searches and the keys in it.
type keyOrder struct {
	base, recent []string
}

// minRecent is the size that recent reaches before it merges into base,
// whatever the size of base.
const minRecent = 64

// add adds k, which the set does not hold.
func (o *keyOrder) add(k string) {
	i, _ := slices.BinarySearch(o.recent, k)
	o.recent = slices.Insert(o.recent, i, k)
	if n := len(o.recent); n > minRecent && n*n > len(o.base) {
		o.merge()
	}
}

// merge moves the keys of recent into base, from the end of both, so that
// base keeps its order and its array when it has room.
func (o *keyOrder) merge() {
	i, j := len(o.base)-1, len(o.recent)-1
	o.base = slices.Grow(o.base, len(o.recent))[:len(o.base)+len(o.recent)]
	for k := len(o.base) - 1; j >= 0; k-- {
		if i >= 0 && o.base[i] > o.recent[j] {
			o.base[k] = o.base[i]
			i--
		} else {
			o.base[k] = o.recent[j]
			j--
		}
	}
	clear(o.recent)
	o.recent = o.recent[:0]
}

// bounds returns the indexes of keys, which are in order, in s: keys[i:j].
func bounds(keys []string, s KeySpan) (i, j int) {
	i, _ = slices.BinarySearch(keys, string(s.lower))
	j = len(keys)
	if upper, ok := s.Upper(); ok {
		j, _ = slices.BinarySearch(keys, string(upper))
	}
	return i, max(i, j)
}

// span returns a new slice of the keys of s, in order.
func (o *keyOrder) span(s KeySpan) []string {
	i, j := bounds(o.base, s)
	a := o.base[i:j]
	i, j = bounds(o.recent, s)
	b := o.recent[i:j]
	if len(a)+len(b) == 0 {
		return nil
	}
	keys := make([]string, 0, len(a)+len(b))
	for len(a) > 0 && len(b) > 0 {
		if a[0] < b[0] {
			keys, a = append(keys, a[0]), a[1:]
		} else {
			keys, b = append(keys, b[0]), b[1:]
		}
	}
	keys = append(keys, a...)
	return append(keys, b...)
}

// remove removes the keys of s.
func (o *keyOrder) remove(s KeySpan) {
	i, j := bounds(o.base, s)
	o.base = slices.Delete(o.base, i, j)
	i, j = bounds(o.recent, s)
	o.recent = slices.Delete(o.recent, i, j)
}

// removeAll removes every key in keys in linear time, scanning recent first
// and compacting base in a single pass only when at least one key was not in
// recent.
func (o *keyOrder) removeAll(keys map[string]struct{}) {
	remaining := len(keys)
	if remaining == 0 {
		return
	}
	n := 0
	for _, k := range o.recent {
		if _, rm := keys[k]; rm {
			remaining--
			continue
		}
		o.recent[n] = k
		n++
	}
	clear(o.recent[n:])
	o.recent = o.recent[:n]
	if remaining == 0 {
		return
	}
	n = 0
	for _, k := range o.base {
		if _, rm := keys[k]; rm {
			continue
		}
		o.base[n] = k
		n++
	}
	clear(o.base[n:])
	o.base = o.base[:n]
}
