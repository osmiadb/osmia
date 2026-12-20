package engine

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// get finds the item of key that the snapshot s reads: the newest write of
// key in the memtables, unless a newer delete of a range holds key, and else
// the first item of key in the places of the state, from the newest. ok is
// false when no place has key or a delete of a range hides it. It looks in
// one place at a time, and stops at the first answer.
func (e *Engine) get(s *Snapshot, key []byte) (it base.Item, ok bool, err error) {
	// The memtables hold disjoint numbers, and a newer memtable holds the
	// larger ones. So the first memtable that knows the key has the write
	// or the delete of a range with the largest number.
	for _, m := range s.mems {
		it, l, err := m.get(key, s.readSeq())
		if err != nil {
			return base.Item{}, false, err
		}
		switch l {
		case memtable.Written:
			return it, true, nil
		case memtable.RangeDeleted:
			return base.Item{}, false, nil
		case memtable.LookBelow:
		}
	}
	runs := s.state.Runs(0)
	for i := len(runs) - 1; i >= 0; i-- {
		if it, ok, err := e.getRun(runs[i], key, s.noFill, s.blocks); err != nil || ok {
			return it, ok, err
		}
	}
	for level := 1; level < manifest.NumLevels; level++ {
		for _, r := range s.state.Runs(level) {
			if it, ok, err := e.getRun(r, key, s.noFill, s.blocks); err != nil || ok {
				return it, ok, err
			}
		}
	}
	return base.Item{}, false, nil
}

// getRun returns the item of key in the run r: the item of the data file of
// the slice that holds key. ok is false when no slice holds key, or its data
// file has no item of key. When blocks is non-nil, it uses blocks instead of
// the shared block cache; otherwise, with noFill, it keeps no block that it
// reads in the cache, as datafile.Reader.GetNoFill does.
func (e *Engine) getRun(r *manifest.Run, key []byte, noFill bool, blocks *cache.Cache) (base.Item, bool, error) {
	s, ok := sliceOf(r, key)
	if !ok {
		return base.Item{}, false, nil
	}
	f, ok := r.File(s.File)
	if !ok {
		return base.Item{}, false, e.fs.Fail(fmt.Errorf("a slice of a run shows the data file %s, which the run does not hold", s.File))
	}
	rd, err := e.reader(f)
	if err != nil {
		return base.Item{}, false, err
	}
	var it base.Item
	switch {
	case blocks != nil:
		it, ok, err = rd.GetIn(key, blocks)
	case noFill:
		it, ok, err = rd.GetNoFill(key)
	default:
		it, ok, err = rd.Get(key)
	}
	if err != nil || !ok {
		return base.Item{}, false, err
	}
	return it, true, nil
}

// scan calls fn with each key of r that the snapshot s reads, and its value,
// in the order of the keys. Each memtable and each run is a source. A walk
// with one source that has a key in r walks that source. A walk with more
// merges them: for a key that several sources hold, the newest source wins.
// A range deletion of a memtable hides the key in each older source. The
// value of a value reference is read from its value file.
func (e *Engine) scan(s *Snapshot, r base.Range, fn func(key, value []byte) error) (err error) {
	var srcs []base.Iterator
	defer func() {
		for _, src := range srcs {
			if cerr := src.Close(); err == nil {
				err = cerr
			}
		}
	}()
	w := &walker{e: e, state: s.state, fn: fn}
	srcs, w.dels = e.sources(s, r)
	m := newMerge(srcs, false)
	for i, src := range srcs {
		if src.First() {
			m.items[i] = src.Item()
			m.h.Push(i)
			continue
		}
		if err := src.Err(); err != nil {
			return err
		}
	}
	return w.walk(m, r.Upper)
}

// scanReverse calls fn with each key of r that the snapshot s reads, and its
// value, in the reverse order of the keys.
func (e *Engine) scanReverse(s *Snapshot, r base.Range, fn func(key, value []byte) error) (err error) {
	if r.IsEmpty() {
		return nil
	}
	var srcs []base.Iterator
	defer func() {
		for _, src := range srcs {
			if cerr := src.Close(); err == nil {
				err = cerr
			}
		}
	}()
	w := &walker{e: e, state: s.state, fn: fn}
	srcs, w.dels = e.sources(s, r)
	m := newMerge(srcs, true)
	for i, src := range srcs {
		if src.Last() {
			m.items[i] = src.Item()
			m.h.Push(i)
			continue
		}
		if err := src.Err(); err != nil {
			return err
		}
	}
	return w.walkReverse(m, r.Lower)
}

// sources returns the sources of a walk of the snapshot s over the range r:
// each memtable, from the newest, and each run, from the newest, with the
// range deletions of each memtable in r. The caller closes the sources.
func (e *Engine) sources(s *Snapshot, r base.Range) (srcs []base.Iterator, dels []*memtable.Deletions) {
	for _, m := range s.mems {
		src, d := m.walk(s.readSeq(), r)
		srcs = append(srcs, src)
		dels = append(dels, d)
	}
	runs := s.state.Runs(0)
	for i := len(runs) - 1; i >= 0; i-- {
		srcs = append(srcs, &runIter{e: e, run: runs[i], bounds: r, noFill: s.noFill})
	}
	for level := 1; level < manifest.NumLevels; level++ {
		for _, run := range s.state.Runs(level) {
			srcs = append(srcs, &runIter{e: e, run: run, bounds: r, noFill: s.noFill})
		}
	}
	return srcs, dels
}

// walker gives the items of the sources of a walk to fn.
type walker struct {
	e *Engine
	// state is the state of the snapshot, whose value files hold the values
	// of the references of its runs.
	state *manifest.State
	fn    func(key, value []byte) error
	// dels are the range deletions of the memtables in the range of the
	// walk: dels[i] belongs to the source i, which is a memtable, from the
	// newest.
	dels []*memtable.Deletions
	// buf holds the value of the last reference that the walk read.
	buf []byte
}

// hidden reports whether a range deletion of a memtable newer than the
// source i holds key. The memtables hold disjoint numbers, and a newer
// memtable holds the larger ones, so such a range deletion hides each item of
// key in the source i.
func (w *walker) hidden(i int, key []byte) bool {
	if walkIgnoresRanges {
		return false
	}
	for _, d := range w.dels[:min(i, len(w.dels))] {
		if _, ok := d.Covering(key); ok {
			return true
		}
	}
	return false
}

// walk calls fn with the items of the sources of m before upper, from the
// items at which the sources in its heap are, which m.items holds. A source
// that has an item at upper or after it stays at that item.
func (w *walker) walk(m *merge, upper base.Upper) error {
	if m.h.Len() == 1 {
		i, _ := m.h.Peek()
		return w.walkOne(i, m.srcs[i], upper)
	}
	return w.walkMerged(m, upper)
}

// walkOne calls fn with each item of src, the source i, before upper that
// has a value and that no newer range deletion hides, from the item at which
// src is.
func (w *walker) walkOne(i int, src base.Iterator, upper base.Upper) error {
	for ok := true; ok; ok = src.Next() {
		it := src.Item()
		if !upper.After(it.Key) {
			return nil
		}
		if err := w.emit(i, it); err != nil {
			return err
		}
	}
	return src.Err()
}

// walkMerged calls fn with the newest item of each key of the sources of m
// before upper, in the order of the keys, when it has a value and no newer
// range deletion hides it.
func (w *walker) walkMerged(m *merge, upper base.Upper) error {
	var key []byte
	for {
		top, ok := m.h.Peek()
		if !ok || !upper.After(m.items[top].Key) {
			return nil
		}
		if err := w.emit(top, m.items[top]); err != nil {
			return err
		}
		// The item of each source is valid until the source moves, so the
		// key stays in a buffer of its own while the sources move.
		key = append(key[:0], m.items[top].Key...)
		for {
			i, ok := m.h.Peek()
			if !ok || !bytes.Equal(m.items[i].Key, key) {
				break
			}
			if m.srcs[i].Next() {
				m.items[i] = m.srcs[i].Item()
				m.h.Fix(0)
				continue
			}
			if err := m.srcs[i].Err(); err != nil {
				return err
			}
			m.h.Pop()
		}
	}
}

// walkReverse calls fn with the items of the sources of m not before lower,
// in the reverse order of their keys, from the items at which the sources in
// its heap are, which m.items holds. A source that has an item before lower
// stays at that item.
func (w *walker) walkReverse(m *merge, lower []byte) error {
	if m.h.Len() == 1 {
		i, _ := m.h.Peek()
		return w.walkOneReverse(i, m.srcs[i], lower)
	}
	return w.walkMergedReverse(m, lower)
}

// walkOneReverse calls fn with each item of src, the source i, not before
// lower that has a value and that no newer range deletion hides, in reverse
// key order, from the item at which src is.
func (w *walker) walkOneReverse(i int, src base.Iterator, lower []byte) error {
	for ok := true; ok; ok = src.Prev() {
		it := src.Item()
		if bytes.Compare(it.Key, lower) < 0 {
			return nil
		}
		if err := w.emit(i, it); err != nil {
			return err
		}
	}
	return src.Err()
}

// walkMergedReverse calls fn with the newest item of each key of the sources
// of m not before lower, in the reverse order of the keys, when it has a value
// and no newer range deletion hides it.
func (w *walker) walkMergedReverse(m *merge, lower []byte) error {
	var key []byte
	for {
		top, ok := m.h.Peek()
		if !ok || bytes.Compare(m.items[top].Key, lower) < 0 {
			return nil
		}
		if err := w.emit(top, m.items[top]); err != nil {
			return err
		}
		// The item of each source is valid until the source moves, so the
		// key stays in a buffer of its own while the sources move.
		key = append(key[:0], m.items[top].Key...)
		for {
			i, ok := m.h.Peek()
			if !ok || !bytes.Equal(m.items[i].Key, key) {
				break
			}
			if m.srcs[i].Prev() {
				m.items[i] = m.srcs[i].Item()
				m.h.Fix(0)
				continue
			}
			if err := m.srcs[i].Err(); err != nil {
				return err
			}
			m.h.Pop()
		}
	}
}

// emit calls fn with the key and the value of it, the item of the source i,
// when it has a value and no newer range deletion hides it. The value of a
// reference is read from its value file.
func (w *walker) emit(i int, it base.Item) error {
	switch it.Kind {
	case base.KindValue:
		if w.hidden(i, it.Key) {
			return nil
		}
		return w.fn(it.Key, it.Value)
	case base.KindValueRef:
		if w.hidden(i, it.Key) {
			return nil
		}
		var err error
		if w.buf, err = w.e.readValue(w.state, it.Ref, w.buf[:0]); err != nil {
			return err
		}
		return w.fn(it.Key, w.buf)
	case base.KindDelete:
		return nil
	}
	return w.e.fs.Fail(fmt.Errorf("a walk met an item of the %v", it.Kind))
}

// merge is a heap of the sources of a walk that are at an item, by the key
// of the item, and then by the age of the source: srcs holds the sources
// from the newest, so the smaller index wins. When rev is true, keys are
// ordered descending while the newer source still wins for equal keys.
type merge struct {
	srcs  []base.Iterator
	items []base.Item     // the item of each source
	h     heapx.Heap[int] // the indexes of the sources that are at an item
	rev   bool
}

// newMerge returns an empty merge of srcs, in the reverse order of the keys
// when rev is true.
func newMerge(srcs []base.Iterator, rev bool) *merge {
	m := &merge{srcs: srcs, items: make([]base.Item, len(srcs)), rev: rev}
	m.h = heapx.New(m.less)
	return m
}

// less reports whether the source i comes before the source j.
func (m *merge) less(i, j int) bool {
	if c := bytes.Compare(m.items[i].Key, m.items[j].Key); c != 0 {
		if m.rev {
			return c > 0
		}
		return c < 0
	}
	return i < j
}

// runIter is a base.Iterator over the items of a run whose keys are in
// bounds: for each slice in the order of the keys, the items of its data
// file in the range of the slice. With noFill, it keeps no block that it
// reads in the cache, as datafile.Reader.IterNoFill does: the background
// work walks with it.
type runIter struct {
	e      *Engine
	run    *manifest.Run
	bounds base.Range
	noFill bool
	// i is the index of the slice of it, and it walks that slice, or is nil.
	i   int
	rd  *datafile.Reader
	it  *datafile.Iter
	at  bool
	err error
}

// mayOverlap reports whether rd may hold a key in probe when the scan or seek
// has at least one bound.
func (r *runIter) mayOverlap(rd *datafile.Reader, probe base.Range, hasSeek bool) bool {
	if len(r.bounds.Lower) == 0 && r.bounds.Upper.IsNone() && !hasSeek {
		return true
	}
	return rd.MayOverlap(probe)
}

var _ base.Iterator = (*runIter)(nil)

// First moves to the first item.
func (r *runIter) First() bool { return r.SeekGE(r.bounds.Lower) }

// Last moves to the last item.
func (r *runIter) Last() bool {
	r.at = false
	if r.err != nil || r.bounds.IsEmpty() {
		return false
	}
	if u, ok := r.bounds.Upper.Key(); ok {
		return r.SeekLT(u)
	}
	ss := r.run.Slices()
	if len(ss) == 0 {
		return false
	}
	i := len(ss) - 1
	if r.it == nil || i != r.i {
		r.i = i
		return r.settleBack(nil, false)
	}
	rng, ok := intersect(ss[r.i].Range, r.bounds)
	if !ok {
		return false
	}
	if !r.mayOverlap(r.rd, rng, false) {
		if r.startsAtLower() {
			return false
		}
		r.i--
		return r.settleBack(nil, false)
	}
	if r.it.Last() {
		r.at = true
		return true
	}
	if err := r.it.Err(); err != nil {
		return r.fail(err)
	}
	if r.startsAtLower() {
		return false
	}
	r.i--
	return r.settleBack(nil, false)
}

// SeekGE moves to the first item whose key is not before key. When key is
// in the slice whose iterator is open, it seeks that iterator, which keeps
// the blocks that it holds.
func (r *runIter) SeekGE(key []byte) bool {
	r.at = false
	if r.err != nil {
		return false
	}
	if bytes.Compare(key, r.bounds.Lower) < 0 {
		key = r.bounds.Lower
	}
	// The upper bounds of the slices grow, so the slices that end after key
	// are the last ones.
	ss := r.run.Slices()
	i := sort.Search(len(ss), func(i int) bool { return ss[i].Range.Upper.After(key) })
	if r.it == nil || i != r.i {
		r.i = i
		return r.settle(key)
	}
	rng, ok := intersect(ss[r.i].Range, r.bounds)
	if !ok {
		return false
	}
	probe := rng
	if bytes.Compare(key, probe.Lower) > 0 {
		probe.Lower = key
	}
	if !r.mayOverlap(r.rd, probe, len(key) > 0) {
		if r.endsAtUpper() {
			return false
		}
		r.i++
		return r.settle(nil)
	}
	if r.it.SeekGE(key) {
		r.at = true
		return true
	}
	if err := r.it.Err(); err != nil {
		return r.fail(err)
	}
	if r.endsAtUpper() {
		return false
	}
	r.i++
	return r.settle(nil)
}

// SeekLT moves to the last item whose key is before key. When key is in the
// slice whose iterator is open, it seeks that iterator, which keeps the blocks
// that it holds.
func (r *runIter) SeekLT(key []byte) bool {
	r.at = false
	if r.err != nil {
		return false
	}
	if u, ok := r.bounds.Upper.Key(); ok && bytes.Compare(key, u) > 0 {
		key = u
	}
	if bytes.Compare(key, r.bounds.Lower) <= 0 {
		return false
	}
	// The lower bounds of the slices grow, so the slices that start before
	// key are the first ones.
	ss := r.run.Slices()
	i := sort.Search(len(ss), func(i int) bool { return bytes.Compare(ss[i].Range.Lower, key) >= 0 }) - 1
	if i < 0 {
		return false
	}
	if r.it == nil || i != r.i {
		r.i = i
		return r.settleBack(key, true)
	}
	rng, ok := intersect(ss[r.i].Range, r.bounds)
	if !ok {
		return false
	}
	probe := rng
	if base.CompareUpper(base.UpperAt(key), probe.Upper) < 0 {
		probe.Upper = base.UpperAt(key)
	}
	if !r.mayOverlap(r.rd, probe, true) {
		if r.startsAtLower() {
			return false
		}
		r.i--
		return r.settleBack(nil, false)
	}
	if r.it.SeekLT(key) {
		r.at = true
		return true
	}
	if err := r.it.Err(); err != nil {
		return r.fail(err)
	}
	if r.startsAtLower() {
		return false
	}
	r.i--
	return r.settleBack(nil, false)
}

// SetUpper makes u the upper bound of the items of r, so that a walk to the
// end of a range loads no block after it. The iterator is at no item until
// the next seek.
func (r *runIter) SetUpper(u base.Upper) {
	r.SetBounds(base.Range{Lower: r.bounds.Lower, Upper: u})
}

// SetBounds makes bounds the range of the items of r, so that a walk loads no
// block outside bounds. The iterator is at no item until the next seek.
func (r *runIter) SetBounds(bounds base.Range) {
	r.bounds = bounds
	r.at = false
	if r.it == nil || r.err != nil {
		return
	}
	if rng, ok := intersect(r.run.Slices()[r.i].Range, r.bounds); ok {
		r.it.SetBounds(rng)
		return
	}
	if err := r.closeIter(); err != nil {
		r.fail(err)
	}
}

// Next moves to the next item.
func (r *runIter) Next() bool {
	if !r.at || r.it == nil || r.err != nil {
		return false
	}
	if r.it.Next() {
		return true
	}
	r.at = false
	if err := r.it.Err(); err != nil {
		return r.fail(err)
	}
	if r.endsAtUpper() {
		return false
	}
	r.i++
	return r.settle(nil)
}

// Prev moves to the previous item.
func (r *runIter) Prev() bool {
	if !r.at || r.it == nil || r.err != nil {
		return false
	}
	if r.it.Prev() {
		return true
	}
	r.at = false
	if err := r.it.Err(); err != nil {
		return r.fail(err)
	}
	if r.startsAtLower() {
		return false
	}
	r.i--
	return r.settleBack(nil, false)
}

// endsAtUpper reports whether the slice i ends after the upper bound of r.
// Then its iterator stopped at the bound, and every slice after it starts
// past the bound, so r keeps the iterator, and the blocks that it holds,
// for a later seek.
func (r *runIter) endsAtUpper() bool {
	return base.CompareUpper(r.bounds.Upper, r.run.Slices()[r.i].Range.Upper) < 0
}

// startsAtLower reports whether the slice i starts at or before the lower
// bound of r. Then every slice before it ends at or before the lower bound,
// so r keeps the iterator, and the blocks that it holds, for a later seek.
func (r *runIter) startsAtLower() bool {
	return bytes.Compare(r.run.Slices()[r.i].Range.Lower, r.bounds.Lower) <= 0
}

// settle opens the slice i, and the slices after it, until one of them has
// an item in bounds not before key. A nil key is the start of the slice.
func (r *runIter) settle(key []byte) bool {
	r.at = false
	ss := r.run.Slices()
	for ; r.i < len(ss); r.i++ {
		// The slices from i on end after the key, so a slice with no key
		// in bounds starts at the upper bound or after it, as each slice
		// after it does.
		rng, ok := intersect(ss[r.i].Range, r.bounds)
		if !ok {
			break
		}
		if err := r.closeIter(); err != nil {
			return r.fail(err)
		}
		f, ok := r.run.File(ss[r.i].File)
		if !ok {
			return r.fail(r.e.fs.Fail(fmt.Errorf("a slice of a run shows the data file %s, which the run does not hold", ss[r.i].File)))
		}
		rd, err := r.e.reader(f)
		if err != nil {
			return r.fail(err)
		}
		probe := rng
		if key != nil && bytes.Compare(key, probe.Lower) > 0 {
			probe.Lower = key
		}
		if !r.mayOverlap(rd, probe, len(key) > 0) {
			if r.endsAtUpper() {
				return false
			}
			key = nil
			continue
		}
		r.rd = rd
		r.it = r.iter(rd, rng)
		var at bool
		if key == nil {
			at = r.it.First()
		} else {
			at = r.it.SeekGE(key)
		}
		if at {
			r.at = true
			return true
		}
		if err := r.it.Err(); err != nil {
			return r.fail(err)
		}
		if r.endsAtUpper() {
			return false
		}
		key = nil
	}
	if err := r.closeIter(); err != nil {
		return r.fail(err)
	}
	return false
}

// settleBack opens the slice i, and the slices before it, until one of them
// has an item in bounds before key (or the last item in bounds when hasKey is
// false).
func (r *runIter) settleBack(key []byte, hasKey bool) bool {
	r.at = false
	ss := r.run.Slices()
	for ; r.i >= 0; r.i-- {
		// The slices up to i start before key, so a slice with no key in
		// bounds ends at the lower bound or before it, as each slice before it
		// does.
		rng, ok := intersect(ss[r.i].Range, r.bounds)
		if !ok {
			break
		}
		if err := r.closeIter(); err != nil {
			return r.fail(err)
		}
		f, ok := r.run.File(ss[r.i].File)
		if !ok {
			return r.fail(r.e.fs.Fail(fmt.Errorf("a slice of a run shows the data file %s, which the run does not hold", ss[r.i].File)))
		}
		rd, err := r.e.reader(f)
		if err != nil {
			return r.fail(err)
		}
		probe := rng
		if hasKey && base.CompareUpper(base.UpperAt(key), probe.Upper) < 0 {
			probe.Upper = base.UpperAt(key)
		}
		if !r.mayOverlap(rd, probe, hasKey) {
			if r.startsAtLower() {
				return false
			}
			hasKey = false
			continue
		}
		r.rd = rd
		r.it = r.iter(rd, rng)
		var at bool
		if !hasKey {
			at = r.it.Last()
		} else {
			at = r.it.SeekLT(key)
		}
		if at {
			r.at = true
			return true
		}
		if err := r.it.Err(); err != nil {
			return r.fail(err)
		}
		if r.startsAtLower() {
			return false
		}
		hasKey = false
	}
	if err := r.closeIter(); err != nil {
		return r.fail(err)
	}
	return false
}

// iter returns the iterator of the keys of rng in the data file that rd
// reads.
func (r *runIter) iter(rd *datafile.Reader, rng base.Range) *datafile.Iter {
	if r.noFill {
		return rd.IterNoFill(rng)
	}
	return rd.Iter(rng)
}

// closeIter closes the iterator of the slice, when there is one.
func (r *runIter) closeIter() error {
	r.at = false
	r.rd = nil
	if r.it == nil {
		return nil
	}
	err := r.it.Close()
	r.it = nil
	return err
}

// fail keeps err, closes the iterator of the slice, and reports that the
// iterator is at no item.
func (r *runIter) fail(err error) bool {
	r.err = err
	if cerr := r.closeIter(); cerr != nil && !errors.Is(err, cerr) {
		r.err = errors.Join(err, cerr)
	}
	return false
}

// Item returns the item at which the iterator is.
func (r *runIter) Item() base.Item { return r.it.Item() }

// Err returns the error that stopped the iterator, or nil.
func (r *runIter) Err() error { return r.err }

// Close releases the iterator, and returns the error of Err.
func (r *runIter) Close() error {
	if err := r.closeIter(); r.err == nil {
		r.err = err
	}
	return r.err
}

// intersect returns the keys that a and b both hold. ok is false when they
// hold no key in common.
func intersect(a, b base.Range) (base.Range, bool) {
	out := a
	if bytes.Compare(b.Lower, out.Lower) > 0 {
		out.Lower = b.Lower
	}
	if base.CompareUpper(b.Upper, out.Upper) < 0 {
		out.Upper = b.Upper
	}
	return out, !out.IsEmpty()
}
