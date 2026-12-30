package kvcache

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/testkit/choice"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

// The model test reads and writes the keys k00 to k29. fixedSpans are the
// ranges that the runs replay, and looseSpans the ranges that they read as
// loose windows: from each key to the end of it, and to the end of the
// fourth key after it.
var (
	modelKeys = func() []string {
		out := make([]string, 30)
		for i := range out {
			out[i] = fmt.Sprintf("k%02d", i)
		}
		return out
	}()
	fixedSpans = []keyspace.Span{
		span("k00", "k08"), span("k05", "k15"), span("k15", "k30"), span("k00", "k30"),
	}
	looseSpans = func() []keyspace.Span {
		var out []keyspace.Span
		for i, k := range modelKeys {
			out = append(out, span(k, k+"~"), span(k, modelKeys[min(i+4, len(modelKeys)-1)]+"~"))
		}
		return append(out, fixedSpans...)
	}()
	readSizes    = []int{1, 2, 4, 8, 64}
	budgets      = []int64{150, 700, 1500, 1 << 20}
	recentLimits = []struct{ entries, keys int }{{2, 6}, {4, 12}, {defaultMaxRecent, defaultMaxRecentKeys}}
	startFloor   = logentry.LSN(5)
)

func span(start, end string) keyspace.Span {
	return keyspace.Span{Start: []byte(start), End: []byte(end)}
}

// state is the KV state at one LSN.
type state map[string]string

func (s state) rangeKeys(sp keyspace.Span, n int) []commitrequest.KeyValue {
	var out []commitrequest.KeyValue
	for _, k := range slices.Sorted(maps.Keys(s)) {
		if sp.Contains([]byte(k)) && len(out) < n {
			out = append(out, commitrequest.KeyValue{Key: []byte(k), Value: []byte(s[k])})
		}
	}
	return out
}

// sameValue reports whether a and b both hold no value, or both hold the
// same bytes: an empty value is not the absence of a value.
func sameValue(a, b opt.Val[[]byte]) bool {
	av, aok := a.Get()
	bv, bok := b.Get()
	return aok == bok && bytes.Equal(av, bv)
}

func sameEntries(a, b []commitrequest.KeyValue) bool {
	return slices.EqualFunc(a, b, func(x, y commitrequest.KeyValue) bool {
		return bytes.Equal(x.Key, y.Key) && bytes.Equal(x.Value, y.Value)
	})
}

// want is a key or a range that a read asks for.
type want struct {
	id    string
	key   string
	span  keyspace.Span
	win   bool
	n     int
	loose bool
}

// read is a read of want from the state at the LSN at.
type read struct {
	w        want
	at       logentry.LSN
	value    opt.Val[[]byte]
	entries  []commitrequest.KeyValue
	complete bool
}

type cacheModel struct {
	src     *choice.Source
	c       *Cache
	max     int64
	states  []state // states[i] is the state at startFloor+i
	pending []read
	floor   logentry.LSN
	loose   logentry.LSN
	cov     cacheCoverage
}

type cacheCoverage struct {
	hits, fills, stale, staleByItem, evicted, oversized, knownReplays, markerReplays, looseDrops, invalidated, recentOverflows int
}

func (m *cacheModel) floorOf(w want) logentry.LSN {
	if w.loose {
		return m.c.LooseFloor(w.span)
	}
	return m.c.Floor()
}

func (m *cacheModel) fresh(w want, at logentry.LSN) bool {
	if w.loose {
		return m.c.FreshLoose(w.id, w.span, at)
	}
	return m.c.Fresh(w.id, at)
}

func (m *cacheModel) last() logentry.LSN { return startFloor + logentry.LSN(len(m.states)-1) }

func (m *cacheModel) at(lsn logentry.LSN) state { return m.states[lsn-startFloor] }

func (m *cacheModel) pickWant() want {
	switch m.src.IntN(6) {
	case 0, 1:
		k := choice.Pick(m.src, modelKeys)
		return want{id: PointID([]byte(k)), key: k}
	case 2, 3, 4:
		sp := choice.Pick(m.src, fixedSpans)
		return want{id: WindowID(sp), span: sp, win: true, n: choice.Pick(m.src, readSizes)}
	default:
		sp := choice.Pick(m.src, looseSpans)
		return want{id: WindowID(sp), span: sp, win: true, n: choice.Pick(m.src, readSizes), loose: true}
	}
}

func (m *cacheModel) readAt(w want, at logentry.LSN) read {
	r := read{w: w, at: at}
	s := m.at(at)
	if w.win {
		r.entries = s.rangeKeys(w.span, w.n)
		r.complete = len(r.entries) < w.n
		return r
	}
	if v, ok := s[w.key]; ok {
		r.value = opt.Some([]byte(v))
	}
	return r
}

// start reads w as preload does: from the cache when it holds w, and from a
// state at the floor or after it otherwise.
func (m *cacheModel) start(w want) (read, bool, error) {
	it := m.c.Get(w.id)
	if it != nil && it.Holds(w.n) {
		m.c.Touch(it)
		if m.c.head != it {
			return read{}, false, fmt.Errorf("touched item %q is not the most recently used", w.id)
		}
		m.cov.hits++
		return read{}, false, nil
	}
	if !m.fresh(w, m.last()) {
		return read{}, false, fmt.Errorf("a read of %q from the last state %d is not fresh", w.id, m.last())
	}
	from := m.floorOf(w)
	if it != nil {
		from = max(from, it.LSN())
	}
	if from > m.last() {
		return read{}, false, fmt.Errorf("a read of %q starts at %d, after the last state %d", w.id, from, m.last())
	}
	at := from + logentry.LSN(m.src.Uint64N(uint64(m.last()-from)+1))
	return m.readAt(w, at), true, nil
}

// finish holds r when it is fresh, and checks that a fresh read holds what
// the last state holds.
func (m *cacheModel) finish(r read) error {
	if !m.fresh(r.w, r.at) {
		m.cov.stale++
		if r.at >= m.floorOf(r.w) {
			m.cov.staleByItem++
		}
		return nil
	}
	now := m.readAt(r.w, m.last())
	if !sameValue(now.value, r.value) || !sameEntries(now.entries, r.entries) || now.complete != r.complete {
		return fmt.Errorf("fresh read of %q at %d differs from the last state %d", r.w.id, r.at, m.last())
	}
	before := len(m.c.items)
	if r.w.win {
		m.c.PutWindow(r.w.span, r.entries, r.complete, r.at, r.w.loose)
	} else {
		m.c.putValue([]byte(r.w.key), r.value, r.at)
	}
	m.cov.fills++
	if m.c.Get(r.w.id) == nil {
		m.cov.oversized++
	} else if len(m.c.items) <= before {
		m.cov.evicted++
	}
	return nil
}

// commit writes an entry at the next LSN, and gives it to the cache as the
// package documentation says.
func (m *cacheModel) commit() {
	lsn := m.last() + 1
	next := maps.Clone(m.at(m.last()))
	var ranges []commitrequest.Range
	var truncated []keyspace.Span
	if m.src.IntN(8) == 0 {
		i := m.src.IntN(len(modelKeys))
		j := i + 1 + m.src.IntN(len(modelKeys)-i)
		end := "k30"
		if j < len(modelKeys) {
			end = modelKeys[j]
		}
		sp := span(modelKeys[i], end)
		truncated = append(truncated, sp)
		ranges = append(ranges, commitrequest.Range{Lower: sp.Start, Upper: sp.End})
		for k := range maps.Clone(next) {
			if sp.Contains([]byte(k)) {
				delete(next, k)
			}
		}
	}
	if m.src.IntN(4) == 0 {
		m.src.Repeat("external", 2, func(int) {
			k := choice.Pick(m.src, modelKeys)
			ranges = append(ranges, commitrequest.Point([]byte(k)))
			if m.src.Bool() {
				next[k] = fmt.Sprintf("x%d", lsn)
			} else {
				delete(next, k)
			}
		})
	}
	type write struct {
		value string
		del   bool
	}
	diff := map[string]write{}
	m.src.Repeat("write", 4, func(int) {
		k := choice.Pick(m.src, modelKeys)
		switch m.src.IntN(4) {
		case 0:
			diff[k] = write{del: true}
		case 1:
			// An empty value is a value: the key exists.
			diff[k] = write{}
		default:
			diff[k] = write{value: fmt.Sprintf("v%d", lsn)}
		}
	})
	written := slices.Sorted(maps.Keys(diff))
	var windows []*Window
	for _, sp := range fixedSpans {
		w := NewWindow(sp)
		for _, t := range truncated {
			if bytes.Compare(t.Start, sp.Start) <= 0 && bytes.Compare(sp.End, t.End) <= 0 {
				w.Truncate()
			}
		}
		for _, k := range written {
			if !sp.Contains([]byte(k)) {
				continue
			}
			_, present := next[k]
			if present {
				w.Remove([]byte(k))
			}
			if d := diff[k]; d.del {
				if !present {
					w.Remove([]byte(k))
				}
			} else {
				w.Insert([]byte(k), []byte(d.value))
			}
		}
		windows = append(windows, w)
	}
	for _, k := range written {
		if d := diff[k]; d.del {
			delete(next, k)
		} else {
			next[k] = d.value
		}
	}
	e := Commit{LSN: lsn, Ranges: ranges, Windows: windows}
	for _, k := range written {
		v := opt.None[[]byte]()
		if d := diff[k]; !d.del {
			v = opt.Some([]byte(d.value))
		}
		e.Points = append(e.Points, Point{Key: []byte(k), Value: v})
	}
	before := maps.Clone(m.c.items)
	known := map[string]bool{}
	for _, w := range windows {
		it := m.c.items[w.ID()]
		known[w.ID()] = it != nil && it.known
	}
	looseBefore := m.c.looseFloor
	m.c.ApplyCommit(e)
	if m.c.looseFloor > looseBefore {
		m.cov.recentOverflows++
	}
	for id, it := range before {
		if m.c.items[id] != nil {
			continue
		}
		if it.loose {
			m.cov.looseDrops++
		} else {
			m.cov.invalidated++
		}
	}
	for _, w := range windows {
		if len(w.log) == 0 {
			continue
		}
		if it := m.c.Get(w.ID()); it != nil && it.known && known[w.ID()] {
			m.cov.knownReplays++
		} else if it != nil {
			m.cov.markerReplays++
		}
	}
	m.states = append(m.states, next)
}

// agree reports whether the states from the LSN from to the last one hold
// the same keys of w.
func (m *cacheModel) agree(w want, from logentry.LSN) bool {
	last := m.readAt(w, m.last())
	for lsn := from; lsn < m.last(); lsn++ {
		r := m.readAt(w, lsn)
		if !sameValue(r.value, last.value) || !sameEntries(r.entries, last.entries) {
			return false
		}
	}
	return true
}

// check returns an error when the cache breaks an invariant of the package
// documentation.
func (m *cacheModel) check() error {
	c := m.c
	if c.floor < m.floor || c.looseFloor < m.loose {
		return fmt.Errorf("floors went down from %d/%d to %d/%d", m.floor, m.loose, c.floor, c.looseFloor)
	}
	m.floor, m.loose = c.floor, c.looseFloor
	if c.floor > m.last() || c.looseFloor > m.last() {
		return fmt.Errorf("floors %d/%d are after the last state %d", c.floor, c.looseFloor, m.last())
	}
	var total int64
	n := 0
	var prev *Item
	for it := c.head; it != nil; it = it.next {
		n++
		if it.prev != prev {
			return fmt.Errorf("item %q does not link back to the item before it", it.id)
		}
		prev = it
		if c.items[it.id] != it {
			return fmt.Errorf("listed item %q is not in the map", it.id)
		}
		if (c.loose[it.id] == it) != it.loose {
			return fmt.Errorf("loose item %q: in the loose map = %v", it.id, c.loose[it.id] == it)
		}
		if it.size != it.sizeOf() {
			return fmt.Errorf("item %q counts %d bytes, has %d", it.id, it.size, it.sizeOf())
		}
		total += it.size
		if it.lsn > m.last() {
			return fmt.Errorf("item %q has the LSN %d, after the last state %d", it.id, it.lsn, m.last())
		}
		w := want{id: it.id, key: string(it.key), span: keyspace.Span{Start: it.key, End: it.end}, win: it.window, n: len(modelKeys) + 1}
		if !m.agree(w, it.lsn) {
			return fmt.Errorf("item %q at %d: a later state changed its key or range", it.id, it.lsn)
		}
		if !it.complete {
			w.n = len(it.entries)
		}
		now := m.readAt(w, m.last())
		switch {
		case !it.window && !sameValue(it.value, now.value):
			return fmt.Errorf("point %q holds %v, the state %v", it.key, it.value, now.value)
		case it.window && it.known && !sameEntries(it.entries, now.entries):
			return fmt.Errorf("window %q holds %d keys that the state does not", it.id, len(it.entries))
		}
	}
	if prev != c.tail || n != len(c.items) {
		return fmt.Errorf("list of %d items ends at %v, the map holds %d", n, prev, len(c.items))
	}
	if len(c.loose) > n {
		return fmt.Errorf("loose map holds %d items, the cache %d", len(c.loose), n)
	}
	var recentTotal int64
	var recentKeys int
	if c.recent == nil && len(c.recent) != 0 {
		return fmt.Errorf("nil recent slice has length %d", len(c.recent))
	}
	if len(c.recent) == 0 && c.recent != nil {
		return fmt.Errorf("empty recent slice is not nil")
	}
	if len(c.recent) > c.maxRecent {
		return fmt.Errorf("recent log holds %d entries, limit %d", len(c.recent), c.maxRecent)
	}
	var prevLSN logentry.LSN
	for i, r := range c.recent {
		if r.lsn <= c.floor || r.lsn > m.last() {
			return fmt.Errorf("recent entry %d has LSN %d outside (%d, %d]", i, r.lsn, c.floor, m.last())
		}
		if i > 0 && r.lsn < prevLSN {
			return fmt.Errorf("recent entry %d LSN %d precedes %d", i, r.lsn, prevLSN)
		}
		prevLSN = r.lsn
		if len(r.keys) == 0 || !slices.IsSorted(r.keys) {
			return fmt.Errorf("recent entry %d has empty or unsorted keys %v", i, r.keys)
		}
		for j := 1; j < len(r.keys); j++ {
			if r.keys[j] == r.keys[j-1] {
				return fmt.Errorf("recent entry %d has duplicate key %q", i, r.keys[j])
			}
		}
		if wantSz := recentWriteSize(r.keys); r.size != wantSz {
			return fmt.Errorf("recent entry %d counts %d bytes, want %d", i, r.size, wantSz)
		}
		recentTotal += r.size
		recentKeys += len(r.keys)
	}
	if recentKeys != c.recentKeys || c.recentKeys > c.maxRecentKeys {
		return fmt.Errorf("recent log counts %d keys, has %d, limit %d", c.recentKeys, recentKeys, c.maxRecentKeys)
	}
	if recentTotal != c.recentBytes || c.recentBytes > c.maxRecentBytes() {
		return fmt.Errorf("recent log counts %d bytes, has %d, limit %d", c.recentBytes, recentTotal, c.maxRecentBytes())
	}
	if total+recentTotal != c.bytes || c.bytes > m.max {
		return fmt.Errorf("cache counts %d bytes, holds %d items + %d log = %d, budget %d", c.bytes, total, recentTotal, total+recentTotal, m.max)
	}
	var wants []want
	for _, k := range modelKeys {
		wants = append(wants, want{id: PointID([]byte(k)), key: k})
	}
	for _, sp := range looseSpans {
		wants = append(wants, want{id: WindowID(sp), span: sp, win: true, n: len(modelKeys) + 1, loose: true})
	}
	for _, sp := range fixedSpans {
		wants = append(wants, want{id: WindowID(sp), span: sp, win: true, n: len(modelKeys) + 1})
	}
	for _, w := range wants {
		if c.items[w.id] == nil && !m.agree(w, m.floorOf(w)) {
			return fmt.Errorf("%q (loose=%v) has no item, and a state after the floor %d changed it", w.id, w.loose, m.floorOf(w))
		}
	}
	return nil
}

func runCacheModel(src *choice.Source, steps int) (cacheCoverage, error) {
	lim := choice.Pick(src, recentLimits)
	m := &cacheModel{src: src, max: choice.Pick(src, budgets)}
	m.c = New(startFloor, m.max)
	m.c.maxRecent, m.c.maxRecentKeys = lim.entries, lim.keys
	m.floor, m.loose = startFloor, startFloor
	first := state{}
	for _, k := range modelKeys[:20] {
		first[k] = "v0"
	}
	m.states = []state{first}
	var err error
	src.Repeat("step", steps, func(i int) {
		if err != nil {
			return
		}
		switch op := src.IntN(10); {
		case op < 4:
			var r read
			var ok bool
			if r, ok, err = m.start(m.pickWant()); ok && err == nil {
				err = m.finish(r)
			}
		case op < 6:
			var r read
			var ok bool
			if r, ok, err = m.start(m.pickWant()); ok && err == nil {
				m.pending = append(m.pending, r)
			}
		case op < 7 && len(m.pending) > 0:
			j := src.IntN(len(m.pending))
			r := m.pending[j]
			m.pending = slices.Delete(m.pending, j, j+1)
			err = m.finish(r)
		default:
			m.commit()
		}
		if err == nil {
			err = m.check()
		}
		if err != nil {
			err = fmt.Errorf("step %d: %w", i, err)
		}
	})
	return m.cov, err
}

func reportShrunk(t *testing.T, name string, input []byte, err error, run func(*choice.Source) error) {
	t.Helper()
	res := choice.Shrink(input, 500, func(s *choice.Source) bool { return run(s) != nil })
	small := run(choice.FromBytes(res.Input))
	t.Fatalf("%s: %v\nit shrinks in %d runs to the input %x, which fails with: %v", name, err, res.Runs, res.Input, small)
}

// The cache keeps its invariants after each read, fill, and commit: each
// item holds what the last state holds and what every state since its LSN
// held, each key and range with no item is the same in every state since
// the floor, a fresh read holds what the last state holds, and the bytes
// are the sum of the items and within the budget.
func TestCacheMatchesAVersionedState(t *testing.T) {
	const steps = 400
	var total cacheCoverage
	for seed := range uint64(24) {
		src := choice.FromSeed(seed)
		cov, err := runCacheModel(src, steps)
		if err != nil {
			reportShrunk(t, fmt.Sprintf("seed %d", seed), src.Encode(), err, func(s *choice.Source) error {
				_, err := runCacheModel(s, steps)
				return err
			})
		}
		total.hits += cov.hits
		total.fills += cov.fills
		total.stale += cov.stale
		total.staleByItem += cov.staleByItem
		total.evicted += cov.evicted
		total.oversized += cov.oversized
		total.knownReplays += cov.knownReplays
		total.markerReplays += cov.markerReplays
		total.looseDrops += cov.looseDrops
		total.invalidated += cov.invalidated
		total.recentOverflows += cov.recentOverflows
	}
	for name, n := range map[string]int{
		"hit": total.hits, "fill": total.fills, "stale read": total.stale, "read older than its item": total.staleByItem, "eviction": total.evicted,
		"oversized item": total.oversized, "replay into a known window": total.knownReplays,
		"replay that marks a range": total.markerReplays, "drop of a loose window": total.looseDrops,
		"invalidated item": total.invalidated, "recent log overflow": total.recentOverflows,
	} {
		if n == 0 {
			t.Errorf("no run reached a %s", name)
		}
	}
}

// FuzzCache runs the model test of the cache with the choices of the fuzz
// input.
func FuzzCache(f *testing.F) {
	f.Add(choice.FromSeed(0).Encode())
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := runCacheModel(choice.FromBytes(data), 200); err != nil {
			t.Fatal(err)
		}
	})
}

// Each item counts the size of the item, its ID, its key, end, and value,
// and the size, key, and value of each entry.
func TestItemBytes(t *testing.T) {
	c := New(1, 1<<20)
	c.PutPoint([]byte("key"), []byte("value"), 2)
	sp := span("a", "z")
	entries := []commitrequest.KeyValue{{Key: []byte("b"), Value: []byte("12")}, {Key: []byte("c")}}
	c.PutWindow(sp, entries, false, 3, false)
	point := sizeOfItem + int64(len(PointID([]byte("key")))+len("key")+len("value"))
	window := sizeOfItem + int64(len(WindowID(sp))+len("a")+len("z")) + 2*sizeOfEntry + 3 + 1
	if c.Bytes() != point+window {
		t.Fatalf("Bytes = %d, want %d + %d", c.Bytes(), point, window)
	}
	c.ApplyCommit(Commit{LSN: 4, Ranges: []commitrequest.Range{commitrequest.Point([]byte("b"))}})
	if c.Bytes() != point || c.Get(WindowID(sp)) != nil || c.Floor() != 4 {
		t.Fatalf("after the invalidation of the window: Bytes = %d, floor %d", c.Bytes(), c.Floor())
	}
}

// A Put that goes over the budget lets go of the least recently used items,
// and raises the floor to their LSNs. An item larger than the budget is not
// held, and raises the floor to its own LSN.
func TestPutEvictsTheLeastRecentlyUsed(t *testing.T) {
	one := sizeOfItem + int64(len(PointID([]byte("a")))+2)
	c := New(1, 3*one)
	c.PutPoint([]byte("a"), []byte("1"), 2)
	c.PutPoint([]byte("b"), []byte("1"), 3)
	c.PutPoint([]byte("c"), []byte("1"), 4)
	c.Touch(c.Get(PointID([]byte("a"))))
	c.PutPoint([]byte("d"), []byte("1"), 5)
	if c.Get(PointID([]byte("b"))) != nil || c.Get(PointID([]byte("a"))) == nil || c.Floor() != 3 {
		t.Fatalf("after a fourth item: b held = %v, a held = %v, floor %d; want b evicted and floor 3",
			c.Get(PointID([]byte("b"))) != nil, c.Get(PointID([]byte("a"))) != nil, c.Floor())
	}
	c.PutPoint([]byte("big"), bytes.Repeat([]byte("x"), int(3*one)), 9)
	if c.Get(PointID([]byte("big"))) != nil || c.Floor() != 9 || c.Bytes() != 3*one {
		t.Fatalf("oversized item: held = %v, floor %d, Bytes = %d", c.Get(PointID([]byte("big"))) != nil, c.Floor(), c.Bytes())
	}
	if c.Fresh(PointID([]byte("e")), 8) || !c.Fresh(PointID([]byte("e")), 9) {
		t.Fatal("a read below the floor is fresh, or a read at it is not")
	}
	if !c.Fresh(PointID([]byte("d")), 9) || !New(1, 10).Fresh(PointID([]byte("d")), 1) {
		t.Fatal("a read after the LSN of the item is not fresh")
	}
}

// ApplyCommit replays the changes of a run to a known window: a key after the
// last key of a window that is not complete stays out of it, and a
// truncation makes it complete. A window that the cache does not know gets a
// marker of the LSN of its change.
func TestReplay(t *testing.T) {
	sp := span("a", "z")
	kv := func(k, v string) commitrequest.KeyValue {
		return commitrequest.KeyValue{Key: []byte(k), Value: []byte(v)}
	}
	for _, c := range []struct {
		name     string
		entries  []commitrequest.KeyValue
		complete bool
		change   func(w *Window)
		want     []commitrequest.KeyValue
		wantDone bool
	}{
		{"insert inside", []commitrequest.KeyValue{kv("b", "1"), kv("f", "1")}, false,
			func(w *Window) { w.Insert([]byte("c"), []byte("2")) }, []commitrequest.KeyValue{kv("b", "1"), kv("c", "2"), kv("f", "1")}, false},
		{"insert past the end", []commitrequest.KeyValue{kv("b", "1"), kv("f", "1")}, false,
			func(w *Window) { w.Insert([]byte("g"), []byte("2")) }, []commitrequest.KeyValue{kv("b", "1"), kv("f", "1")}, false},
		{"insert past the end of a complete window", []commitrequest.KeyValue{kv("b", "1")}, true,
			func(w *Window) { w.Insert([]byte("g"), []byte("2")) }, []commitrequest.KeyValue{kv("b", "1"), kv("g", "2")}, true},
		{"rewrite", []commitrequest.KeyValue{kv("b", "1")}, true,
			func(w *Window) { w.Remove([]byte("b")); w.Insert([]byte("b"), []byte("3")) }, []commitrequest.KeyValue{kv("b", "3")}, true},
		{"remove", []commitrequest.KeyValue{kv("b", "1"), kv("c", "1")}, false,
			func(w *Window) { w.Remove([]byte("b")); w.Remove([]byte("x")) }, []commitrequest.KeyValue{kv("c", "1")}, false},
		{"truncate then insert", []commitrequest.KeyValue{kv("b", "1")}, false,
			func(w *Window) { w.Truncate(); w.Insert([]byte("q"), []byte("4")) }, []commitrequest.KeyValue{kv("q", "4")}, true},
	} {
		cache := New(1, 1<<20)
		cache.PutWindow(sp, c.entries, c.complete, 2, false)
		old := slices.Clone(c.entries)
		w := NewWindow(sp)
		c.change(w)
		cache.ApplyCommit(Commit{LSN: 3, Windows: []*Window{w}})
		it := cache.Get(w.ID())
		if it == nil || !it.known || it.LSN() != 3 || it.Complete() != c.wantDone || !sameEntries(it.Entries(), c.want) {
			t.Errorf("%s: replayed window = %+v", c.name, it)
		}
		if !sameEntries(c.entries, old) {
			t.Errorf("%s: the replay changed the entries of the old item to %q", c.name, c.entries)
		}
	}
	cache := New(1, 1<<20)
	w := NewWindow(sp)
	cache.ApplyCommit(Commit{LSN: 3, Windows: []*Window{w}})
	if cache.Get(w.ID()) != nil {
		t.Fatal("the replay of a window with no change holds an item")
	}
	w.Remove([]byte("b"))
	cache.ApplyCommit(Commit{LSN: 3, Windows: []*Window{w}})
	if it := cache.Get(w.ID()); it == nil || it.known || it.Holds(0) || it.LSN() != 3 {
		t.Fatalf("the replay of an unknown window = %+v, want a marker at 3", it)
	}
}

// dropLoose records written point keys in the recent write log and drops only
// overlapping loose windows without raising the strict floor. LooseFloor and
// FreshLoose reflect only writes touching the queried span, while an
// overlapping range commit raises the strict floor.
func TestDropLoose(t *testing.T) {
	c := New(1, 1<<20)
	bd := span("b", "d")
	fh := span("f", "h")
	jl := span("j", "l")
	c.PutWindow(bd, nil, true, 2, true)
	c.PutWindow(fh, nil, true, 2, true)
	c.PutWindow(bd, nil, true, 2, true)
	c.PutWindow(jl, nil, true, 2, false)
	c.dropLoose(3, nil)
	if c.LooseFloor(bd) != 1 || len(c.loose) != 2 || c.recent != nil {
		t.Fatalf("dropLoose of nothing: LooseFloor(b..d)=%d, %d loose windows, recent=%v", c.LooseFloor(bd), len(c.loose), c.recent)
	}
	c.dropLoose(4, []string{"a", "e", "k"})
	if c.LooseFloor(bd) != 1 || c.LooseFloor(fh) != 1 || c.Floor() != 1 || len(c.loose) != 2 || c.Get(WindowID(jl)) == nil {
		t.Fatalf("dropLoose of keys outside: floor=%d, b..d=%d, f..h=%d, %d loose windows", c.Floor(), c.LooseFloor(bd), c.LooseFloor(fh), len(c.loose))
	}
	if c.LooseFloor(span("a", "b")) != 4 || c.LooseFloor(span("e", "f")) != 4 || c.LooseFloor(span("k", "l")) != 4 {
		t.Fatalf("dropLoose did not scope LooseFloor to written keys: a..b=%d e..f=%d k..l=%d", c.LooseFloor(span("a", "b")), c.LooseFloor(span("e", "f")), c.LooseFloor(span("k", "l")))
	}
	if !c.FreshLoose(WindowID(bd), bd, 2) || c.FreshLoose(WindowID(span("a", "b")), span("a", "b"), 3) || !c.FreshLoose(WindowID(span("a", "b")), span("a", "b"), 4) {
		t.Fatal("FreshLoose did not split at the written key boundary")
	}
	c.dropLoose(5, []string{"c"})
	if c.Get(WindowID(bd)) != nil || c.Get(WindowID(fh)) == nil || c.Get(WindowID(jl)) == nil || c.Floor() != 1 {
		t.Fatalf("overlapping point write: bd=%v fh=%v jl=%v floor=%d, want bd dropped, fh/jl kept, floor 1",
			c.Get(WindowID(bd)) != nil, c.Get(WindowID(fh)) != nil, c.Get(WindowID(jl)) != nil, c.Floor())
	}
	if c.LooseFloor(bd) != 5 || c.LooseFloor(fh) != 1 || c.FreshLoose(WindowID(bd), bd, 4) || !c.FreshLoose(WindowID(fh), fh, 4) {
		t.Fatalf("after overlapping point write: bd floor=%d fh floor=%d", c.LooseFloor(bd), c.LooseFloor(fh))
	}
	c.ApplyCommit(Commit{LSN: 6, Ranges: []commitrequest.Range{{Lower: []byte("g"), Upper: []byte("i")}}})
	if len(c.loose) != 0 || len(c.items) != 1 || c.Floor() != 6 || c.recent != nil {
		t.Fatalf("overlapping range commit: %d loose windows, %d items, floor %d, recent=%v", len(c.loose), len(c.items), c.Floor(), c.recent)
	}
}

// TestRecentLogLimitsAndAccounting covers entry, key, and byte limits,
// memlimit.Account charging, tiny budgets, oversized single-point commits,
// duplicate-key slice compaction, and disjoint range+point commits.
func TestRecentLogLimitsAndAccounting(t *testing.T) {
	t.Run("rangeAndDisjointLoosePoint", func(t *testing.T) {
		c := New(1, 1<<20)
		sp := span("b", "d")
		c.PutWindow(sp, nil, true, 2, true)
		c.ApplyCommit(Commit{
			LSN:    5,
			Ranges: []commitrequest.Range{{Lower: []byte("x"), Upper: []byte("y")}},
			Points: []Point{{Key: []byte("c"), Value: opt.Some([]byte("v"))}},
		})
		if c.Get(WindowID(sp)) != nil || c.Floor() != 5 || c.recent != nil {
			t.Fatalf("range+point commit: loose=%v floor=%d recent=%v, want dropped, floor 5, nil recent",
				c.Get(WindowID(sp)) != nil, c.Floor(), c.recent)
		}
	})

	t.Run("entryLimitOverflow", func(t *testing.T) {
		c := New(1, 1<<20)
		c.maxRecent = 3
		disjoint := span("y", "z")
		for i := range 4 {
			c.ApplyCommit(Commit{
				LSN:    logentry.LSN(i + 2),
				Points: []Point{{Key: fmt.Appendf(nil, "a%d", i), Value: opt.Some([]byte("v"))}},
			})
		}
		if len(c.recent) != 3 || c.LooseFloor(disjoint) != 2 || c.Floor() != 1 {
			t.Fatalf("after maxRecent+1: len=%d LooseFloor=%d Floor=%d, want 3, 2, 1", len(c.recent), c.LooseFloor(disjoint), c.Floor())
		}
		c.clearRecent()
		if c.recent != nil || c.recentBytes != 0 || c.recentKeys != 0 || c.LooseFloor(disjoint) != 5 {
			t.Fatalf("after clearRecent: recent=%v bytes=%d keys=%d LooseFloor=%d", c.recent, c.recentBytes, c.recentKeys, c.LooseFloor(disjoint))
		}
	})

	t.Run("keyLimitOverflow", func(t *testing.T) {
		disjoint := span("y", "z")
		// Summed across commits.
		c := New(1, 1<<20)
		c.maxRecentKeys = 5
		c.ApplyCommit(Commit{LSN: 2, Points: []Point{{Key: []byte("a1")}, {Key: []byte("a2")}, {Key: []byte("a3")}}})
		c.ApplyCommit(Commit{LSN: 3, Points: []Point{{Key: []byte("b1")}, {Key: []byte("b2")}, {Key: []byte("b3")}}})
		if len(c.recent) != 1 || c.recent[0].lsn != 3 || c.recentKeys != 3 || c.LooseFloor(disjoint) != 2 {
			t.Fatalf("summed key overflow: recent=%v keys=%d LooseFloor=%d, want [lsn 3], 3, 2", c.recent, c.recentKeys, c.LooseFloor(disjoint))
		}
		// Single commit over key limit.
		c.ApplyCommit(Commit{LSN: 4, Points: []Point{
			{Key: []byte("c1")}, {Key: []byte("c2")}, {Key: []byte("c3")},
			{Key: []byte("c4")}, {Key: []byte("c5")}, {Key: []byte("c6")},
		}})
		if c.recent != nil || c.recentKeys != 0 || c.recentBytes != 0 || c.LooseFloor(disjoint) != 4 {
			t.Fatalf("single-commit key overflow: recent=%v keys=%d bytes=%d LooseFloor=%d", c.recent, c.recentKeys, c.recentBytes, c.LooseFloor(disjoint))
		}
	})

	t.Run("bytesAccountAndTinyBudget", func(t *testing.T) {
		b := memlimit.NewBudget(64 << 20)
		pool := b.Caches()
		acct := b.Account(memlimit.AdjudicatorCaches)
		defer acct.Close()
		c := New(1, 4096)
		c.Share(pool, acct, everyLSN)
		key := []byte("alpha")
		val := []byte("v")
		c.ApplyCommit(Commit{LSN: 2, Points: []Point{{Key: key, Value: opt.Some(val)}}})
		wantLog := recentWriteSize([]string{string(key)})
		wantItem := sizeOfItem + int64(len(PointID(key))+len(key)+len(val))
		if c.recentBytes != wantLog || c.Bytes() != wantItem+wantLog || pool.Used() != c.Bytes() {
			t.Fatalf("accounting: recentBytes=%d Bytes=%d pool=%d, want log=%d total=%d", c.recentBytes, c.Bytes(), pool.Used(), wantLog, wantItem+wantLog)
		}
		// Single commit exceeding maxBytes/4 overflows and clears the log.
		bigKey := bytes.Repeat([]byte("k"), 1025)
		c.ApplyCommit(Commit{LSN: 3, Points: []Point{{Key: bigKey, Value: opt.Some(val)}}})
		if c.recent != nil || c.recentBytes != 0 || c.LooseFloor(span("y", "z")) != 3 || pool.Used() != c.Bytes() {
			t.Fatalf("byte overflow: recent=%v recentBytes=%d LooseFloor=%d pool=%d Bytes=%d", c.recent, c.recentBytes, c.LooseFloor(span("y", "z")), pool.Used(), c.Bytes())
		}
		// Tiny maxBytes stays within budget with nil log.
		for _, maxB := range []int64{0, 1, 16, sizeOfRecentLog} {
			tc := New(1, maxB)
			tc.ApplyCommit(Commit{LSN: 2, Points: []Point{{Key: []byte("a"), Value: opt.Some([]byte("b"))}}})
			if tc.Bytes() > maxB || tc.recent != nil {
				t.Fatalf("tiny maxBytes=%d: Bytes=%d recent=%v", maxB, tc.Bytes(), tc.recent)
			}
		}
	})

	t.Run("fullCacheOversizedSinglePoint", func(t *testing.T) {
		key := []byte("a")
		val := []byte("1")
		one := sizeOfItem + int64(len(PointID(key))+len(key)+len(val))
		c := New(1, 4*one)
		for i := range 4 {
			c.PutPoint([]byte{byte('a' + i)}, val, logentry.LSN(i+2))
		}
		if c.Bytes() != 4*one {
			t.Fatalf("setup Bytes=%d, want %d", c.Bytes(), 4*one)
		}
		c.ApplyCommit(Commit{LSN: 10, Points: []Point{{Key: []byte("z"), Value: opt.Some(bytes.Repeat([]byte("x"), int(4*one)))}}})
		if c.Bytes() > 4*one || c.Floor() != 10 || c.recent != nil {
			t.Fatalf("oversized single point on full cache: Bytes=%d floor=%d recent=%v", c.Bytes(), c.Floor(), c.recent)
		}
	})

	t.Run("duplicateKeyCompactsCapacity", func(t *testing.T) {
		c := New(1, 8192)
		pts := make([]Point, 8192)
		for i := range pts {
			pts[i] = Point{Key: []byte("same"), Value: opt.Some([]byte("v"))}
		}
		c.ApplyCommit(Commit{LSN: 2, Points: pts})
		if len(c.recent) != 1 || len(c.recent[0].keys) != 1 || cap(c.recent[0].keys) != 1 {
			t.Fatalf("duplicate compaction: entries=%d len=%d cap=%d, want 1, 1, 1",
				len(c.recent), len(c.recent[0].keys), cap(c.recent[0].keys))
		}
		wantLog := recentWriteSize([]string{"same"})
		if c.recentBytes != wantLog {
			t.Fatalf("recentBytes=%d, want %d", c.recentBytes, wantLog)
		}
	})

	t.Run("maxBytesEvictsItemsBeforeLog", func(t *testing.T) {
		val := opt.Some([]byte("1"))
		one := (&Item{id: PointID([]byte("a")), key: []byte("a"), value: val}).sizeOf()
		maxBytes := 8 * one
		c := New(1, maxBytes)
		for i := range 8 {
			c.PutPoint([]byte{byte('a' + i)}, []byte("1"), logentry.LSN(i+2))
		}
		if c.Bytes() != maxBytes || c.Floor() != 1 {
			t.Fatalf("setup invalid: Bytes=%d maxBytes=%d floor=%d", c.Bytes(), maxBytes, c.Floor())
		}
		c.ApplyCommit(Commit{LSN: 20, Points: []Point{{Key: []byte("z"), Value: val}}})
		disjoint := span("m", "n")
		if c.Bytes() > maxBytes || c.Get(PointID([]byte("a"))) != nil {
			t.Fatalf("full cache did not evict LRU item within budget: Bytes=%d maxBytes=%d aHeld=%v",
				c.Bytes(), maxBytes, c.Get(PointID([]byte("a"))) != nil)
		}
		if len(c.recent) != 1 || c.recent[0].lsn != 20 {
			t.Fatalf("full cache dropped recent write log before LRU items: recent=%+v floor=%d", c.recent, c.Floor())
		}
		if got := c.LooseFloor(disjoint); got >= 20 {
			t.Fatalf("LooseFloor(disjoint) = %d, want < 20 (strict floor %d)", got, c.Floor())
		}
		if !c.FreshLoose(WindowID(disjoint), disjoint, 19) || c.LooseFloor(span("z", "z~")) != 20 {
			t.Fatalf("recent write log entry lost: FreshLoose(disjoint, 19)=%v LooseFloor(z..z~)=%d",
				c.FreshLoose(WindowID(disjoint), disjoint, 19), c.LooseFloor(span("z", "z~")))
		}
	})

	t.Run("clearedSlotAndZeroAllocs", func(t *testing.T) {
		c := New(1, 1<<20)
		c.ApplyCommit(Commit{LSN: 2, Points: []Point{{Key: []byte("a")}}})
		c.ApplyCommit(Commit{LSN: 3, Points: []Point{{Key: []byte("b")}}})
		orig := c.recent
		c.dropOldestRecent()
		if orig[0].keys != nil || orig[0].lsn != 0 || orig[0].size != 0 {
			t.Fatalf("dropOldestRecent did not clear removed slot: %+v", orig[0])
		}
		c.dropOldestRecent()
		if c.recent != nil {
			t.Fatalf("empty recent slice is not nil: %#v", c.recent)
		}
		c.ApplyCommit(Commit{LSN: 4, Points: []Point{{Key: []byte("m")}}})
		sp := span("a", "b")
		id := WindowID(sp)
		if allocs := testing.AllocsPerRun(100, func() { _ = c.LooseFloor(sp) }); allocs != 0 {
			t.Fatalf("LooseFloor allocated %v times, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(100, func() { _ = c.FreshLoose(id, sp, 3) }); allocs != 0 {
			t.Fatalf("FreshLoose allocated %v times, want 0", allocs)
		}

		// Exceed Go's 32-byte stack buffer for string/[]byte conversions across
		// a full recent write log, with keys ordered after end so every entry
		// exercises both the Start search and the End comparison.
		full := New(1, 1<<30)
		prefix := bytes.Repeat([]byte("k"), 48)
		for i := range defaultMaxRecent {
			key := fmt.Appendf(slices.Clone(prefix), "z%04d", i)
			full.dropLoose(logentry.LSN(i+2), []string{string(key)})
		}
		if len(full.recent) != defaultMaxRecent {
			t.Fatalf("setup invalid: len(recent)=%d, want %d", len(full.recent), defaultMaxRecent)
		}
		missSpan := keyspace.Span{
			Start: append(slices.Clone(prefix), "a0"...),
			End:   append(slices.Clone(prefix), "a9"...),
		}
		missID := WindowID(missSpan)
		if got := full.LooseFloor(missSpan); got != 1 {
			t.Fatalf("LooseFloor(missSpan) = %d, want 1", got)
		}
		if !full.FreshLoose(missID, missSpan, 1) {
			t.Fatal("FreshLoose(missSpan, 1) = false, want true")
		}
		if allocs := testing.AllocsPerRun(20, func() { _ = full.LooseFloor(missSpan) }); allocs != 0 {
			t.Fatalf("LooseFloor(>32B missSpan, %d entries) allocated %v times, want 0", defaultMaxRecent, allocs)
		}
		if allocs := testing.AllocsPerRun(20, func() { _ = full.FreshLoose(missID, missSpan, 1) }); allocs != 0 {
			t.Fatalf("FreshLoose(>32B missSpan, %d entries) allocated %v times, want 0", defaultMaxRecent, allocs)
		}
		hitSpan := keyspace.Span{
			Start: append(slices.Clone(prefix), "z0000"...),
			End:   append(slices.Clone(prefix), "z0001"...),
		}
		hitID := WindowID(hitSpan)
		if got := full.LooseFloor(hitSpan); got != 2 {
			t.Fatalf("LooseFloor(hitSpan) = %d, want 2", got)
		}
		if full.FreshLoose(hitID, hitSpan, 1) {
			t.Fatal("FreshLoose(hitSpan, 1) = true, want false")
		}
		if allocs := testing.AllocsPerRun(20, func() { _ = full.LooseFloor(hitSpan) }); allocs != 0 {
			t.Fatalf("LooseFloor(>32B hitSpan, %d entries) allocated %v times, want 0", defaultMaxRecent, allocs)
		}
		if allocs := testing.AllocsPerRun(20, func() { _ = full.FreshLoose(hitID, hitSpan, 1) }); allocs != 0 {
			t.Fatalf("FreshLoose(>32B hitSpan, %d entries) allocated %v times, want 0", defaultMaxRecent, allocs)
		}
	})
}

// TestPoolPressureTrimsLogOrderAndUnapplied verifies that under shared pool
// pressure: (1) log entries above part/4 are trimmed first, (2) applied items
// go before remaining log entries once the log is at or below part/4, and
// (3) unapplied log entries and items stay intact.
func TestPoolPressureTrimsLogOrderAndUnapplied(t *testing.T) {
	t.Run("itemsGoBeforeLogAtQuarterPart", func(t *testing.T) {
		b := memlimit.NewBudget(64 << 20)
		pool := b.Caches()
		c := New(0, 1<<30)
		acct := b.Account(memlimit.AdjudicatorCaches)
		defer acct.Close()
		filler := b.Account(memlimit.AdjudicatorCaches)
		defer filler.Close()
		// 32 accounts total -> part = 8 MiB / 32 = 256 KiB, part/4 = 64 KiB.
		for range 30 {
			extra := b.Account(memlimit.AdjudicatorCaches)
			defer extra.Close()
		}
		c.Share(pool, acct, everyLSN)
		part := pool.Limit() / 32
		val := bytes.Repeat([]byte{1}, 32<<10)
		for i := range 10 {
			c.PutPoint(fmt.Appendf(nil, "i%02d", i), val, logentry.LSN(i+1))
		}
		// Add a small log entry well below part/4.
		c.ApplyCommit(Commit{LSN: 20, Points: []Point{{Key: []byte("logkey"), Value: opt.Some([]byte("v"))}}})
		wantLog := c.recentBytes
		if wantLog > part/4 || c.Bytes() <= part {
			t.Fatalf("setup invalid: recentBytes=%d part/4=%d Bytes=%d part=%d", wantLog, part/4, c.Bytes(), part)
		}
		filler.Add(pool.Limit())
		// Trigger pool pressure via a new small put.
		c.PutPoint([]byte("trigger"), []byte("v"), 21)
		if c.Bytes() > part {
			t.Fatalf("Bytes=%d exceeds part=%d after pool trim", c.Bytes(), part)
		}
		if len(c.recent) != 1 || c.recentBytes != wantLog {
			t.Fatalf("log was dropped before items: recent=%v recentBytes=%d want %d", c.recent, c.recentBytes, wantLog)
		}
	})

	t.Run("logOverQuarterPartTrimsFirst", func(t *testing.T) {
		b := memlimit.NewBudget(64 << 20)
		pool := b.Caches()
		c := New(0, 1<<30)
		acct := b.Account(memlimit.AdjudicatorCaches)
		defer acct.Close()
		filler := b.Account(memlimit.AdjudicatorCaches)
		defer filler.Close()
		for range 30 {
			extra := b.Account(memlimit.AdjudicatorCaches)
			defer extra.Close()
		}
		c.Share(pool, acct, everyLSN)
		part := pool.Limit() / 32
		// Put older items first so evicting them does not advance the strict
		// floor past the newer log entries.
		val := bytes.Repeat([]byte{1}, 64<<10)
		for i := range 4 {
			c.PutPoint(fmt.Appendf(nil, "p%d", i), val, logentry.LSN(i+1))
		}
		// Fill log past part/4 (64 KiB) with four 20 KiB entries (80 KiB total).
		for i := range 4 {
			c.ApplyCommit(Commit{
				LSN:    logentry.LSN(10 + i),
				Points: []Point{{Key: bytes.Repeat([]byte{byte('a' + i)}, 20<<10), Value: opt.Some([]byte("v"))}},
			})
		}
		if c.recentBytes <= part/4 || c.Bytes() <= part {
			t.Fatalf("setup invalid: recentBytes=%d part/4=%d Bytes=%d part=%d", c.recentBytes, part/4, c.Bytes(), part)
		}
		filler.Add(pool.Limit())
		c.PutPoint([]byte("trigger"), []byte("v"), 20)
		if c.recentBytes > part/4 || len(c.recent) != 3 || c.Bytes() > part {
			t.Fatalf("log over part/4 not trimmed to <= part/4: recent=%d recentBytes=%d part/4=%d Bytes=%d part=%d",
				len(c.recent), c.recentBytes, part/4, c.Bytes(), part)
		}
	})

	t.Run("unappliedLogAndItemsStay", func(t *testing.T) {
		b := memlimit.NewBudget(64 << 20)
		pool := b.Caches()
		c := New(0, 1<<30)
		acct := b.Account(memlimit.AdjudicatorCaches)
		defer acct.Close()
		filler := b.Account(memlimit.AdjudicatorCaches)
		defer filler.Close()
		applied := logentry.LSN(5)
		c.Share(pool, acct, func(lsn logentry.LSN) bool { return lsn <= applied })
		filler.Add(pool.Limit())
		bigKey := bytes.Repeat([]byte("u"), (1<<20)+(64<<10))
		c.ApplyCommit(Commit{LSN: 6, Points: []Point{{Key: bigKey, Value: opt.Some(bytes.Repeat([]byte{2}, 4<<20))}}})
		if len(c.recent) != 1 || c.recent[0].lsn != 6 || len(c.items) != 1 || c.Floor() != 0 {
			t.Fatalf("unapplied entry was dropped under pool pressure: recent=%d items=%d floor=%d", len(c.recent), len(c.items), c.Floor())
		}
	})
}

// everyLSN reports every entry as applied.
func everyLSN(logentry.LSN) bool { return true }

// TestAPutKeepsThePartOfTheCacheInThePoolOfTheNode fills a Cache within its
// own bound and within its pool of the budget of the node. When another
// owner fills the pool, the next put lets go of the least recently used
// items down to the part of the Cache, which is half of the limit for two
// owners, and raises the floor. The Account of the Cache holds its bytes.
func TestAPutKeepsThePartOfTheCacheInThePoolOfTheNode(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	c := New(0, 1<<30)
	c.Share(pool, b.Account(memlimit.AdjudicatorCaches), everyLSN)
	value := bytes.Repeat([]byte{1}, 64<<10)
	for i := range 64 {
		c.PutPoint(fmt.Appendf(nil, "k%03d", i), value, logentry.LSN(i+1))
	}
	if len(c.items) != 64 || pool.Used() != c.Bytes() {
		t.Fatalf("the cache holds %d items, and the pool %d of its %d bytes, want 64 and all", len(c.items), pool.Used(), c.Bytes())
	}
	b.Account(memlimit.AdjudicatorCaches).Add(pool.Limit())
	c.PutPoint([]byte("k064"), value, 65)
	size := c.head.size
	want := int(pool.Limit() / 2 / size)
	if want >= 64 || len(c.items) != want || c.Get(PointID([]byte("k064"))) == nil || c.Floor() != logentry.LSN(65-want) || pool.Used() != pool.Limit()+c.Bytes() {
		t.Fatalf("under the pressure of the pool the cache holds %d items of %d bytes, floor %d, and the pool %d bytes, want the last %d items, floor %d, and %d",
			len(c.items), size, c.Floor(), pool.Used(), want, 65-want, pool.Limit()+c.Bytes())
	}
}

// TestThePoolKeepsTheNewestItemOverThePart opens enough Accounts that a
// single item is larger than the part of the cache, fills the pool with
// another owner, and checks that the cache keeps its newest item even when
// every entry counts as applied, both through PutPoint and ApplyCommit.
func TestThePoolKeepsTheNewestItemOverThePart(t *testing.T) {
	for _, viaCommit := range []bool{false, true} {
		name := "PutPoint"
		if viaCommit {
			name = "ApplyCommit"
		}
		t.Run(name, func(t *testing.T) {
			const extra = 197
			b := memlimit.NewBudget(64 << 20)
			pool := b.Caches()
			c := New(0, 1<<30)
			c.Share(pool, b.Account(memlimit.AdjudicatorCaches), everyLSN)
			for range extra {
				b.Account(memlimit.AdjudicatorCaches)
			}
			b.Account(memlimit.AdjudicatorCaches).Add(pool.Limit())
			part := pool.Limit() / (extra + 2)
			value := bytes.Repeat([]byte{1}, 64<<10)
			put := func(key string, lsn logentry.LSN) {
				if viaCommit {
					c.ApplyCommit(Commit{LSN: lsn, Points: []Point{{Key: []byte(key), Value: opt.Some(value)}}})
					return
				}
				c.PutPoint([]byte(key), value, lsn)
			}
			put("k1", 1)
			put("k2", 2)
			if len(c.items) != 1 || c.head == nil || c.head.size <= part || c.head.lsn != 2 || c.Floor() != 1 || c.recent != nil || c.bytes != c.head.size {
				t.Fatalf("the cache holds %d items (head present=%t, floor %d, part %d, recent=%v, bytes=%d), want only the newest item (lsn 2, larger than part), floor 1, and nil recent",
					len(c.items), c.head != nil, c.Floor(), part, c.recent, c.bytes)
			}
		})
	}
}

// TestCacheKeepsMaxBytesForUnappliedItems fills the pool with another owner
// and puts items whose entries are not applied past maxBytes. The cache
// still drops the least recently used items to stay within maxBytes, while
// keeping the unapplied items that fit within maxBytes.
func TestCacheKeepsMaxBytesForUnappliedItems(t *testing.T) {
	const extra = 197
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	value := bytes.Repeat([]byte{1}, 64<<10)
	key := []byte("k001")
	sz := (&Item{id: PointID(key), key: key, value: opt.Some(value)}).sizeOf()
	maxBytes := 3 * sz
	c := New(0, maxBytes)
	c.Share(pool, b.Account(memlimit.AdjudicatorCaches), func(logentry.LSN) bool { return false })
	for range extra {
		b.Account(memlimit.AdjudicatorCaches)
	}
	b.Account(memlimit.AdjudicatorCaches).Add(pool.Limit())
	for i := range 5 {
		c.PutPoint(fmt.Appendf(nil, "k%03d", i+1), value, logentry.LSN(i+1))
	}
	if c.Bytes() > maxBytes || len(c.items) != 3 || c.Floor() != 2 {
		t.Fatalf("with unapplied items, the cache holds %d items and %d bytes (floor %d), want 3 items, at most %d bytes, and floor 2",
			len(c.items), c.Bytes(), c.Floor(), maxBytes)
	}
}

// TestThePoolTakesNoItemThatTheShardHasNotApplied fills the pool with
// another owner, and puts items over the part of a Cache while the State
// Machine applied only the first entries. The Cache lets go of the items of
// those entries alone, so its floor stays at the last applied LSN or below
// it, and of the other items over its part once their entries are applied.
func TestThePoolTakesNoItemThatTheShardHasNotApplied(t *testing.T) {
	b := memlimit.NewBudget(64 << 20)
	pool := b.Caches()
	applied := logentry.LSN(10)
	c := New(0, 1<<30)
	c.Share(pool, b.Account(memlimit.AdjudicatorCaches), func(lsn logentry.LSN) bool { return lsn <= applied })
	b.Account(memlimit.AdjudicatorCaches).Add(pool.Limit())
	value := bytes.Repeat([]byte{1}, 64<<10)
	put := func(i int) { c.PutPoint(fmt.Appendf(nil, "k%03d", i), value, logentry.LSN(i)) }
	for i := range 100 {
		put(i + 1)
	}
	if len(c.items) != 90 || c.Floor() != 10 {
		t.Fatalf("with the entries up to LSN 10 applied, the cache holds %d of 100 items, and its floor is %d, want 90 and 10", len(c.items), c.Floor())
	}
	applied = 100
	put(101)
	if want := int(pool.Limit() / 2 / c.head.size); len(c.items) != want {
		t.Fatalf("after the apply of the entries the cache holds %d items, want the %d of its part", len(c.items), want)
	}
}

func TestPutLooseIDRangeTracking(t *testing.T) {
	c := New(1, 1<<20)
	sp := span("b", "d")
	id1 := "s1\x00bd"
	id2 := "s2\x00bd"
	entries := []commitrequest.KeyValue{{Key: []byte("b1"), Value: []byte("v1")}, {Key: []byte("c1"), Value: []byte("v2")}}
	c.PutLooseID(id1, sp, entries, false, 2)
	c.PutLooseID(id2, sp, entries[:1], true, 2)
	if c.Get(id1) == nil || c.Get(id2) == nil || c.Get(WindowID(sp)) != nil {
		t.Fatalf("PutLooseID did not keep distinct IDs disjoint from WindowID")
	}
	if !c.Get(id1).Holds(2) || c.Get(id1).Holds(3) || !c.Get(id2).Holds(99) {
		t.Fatalf("PutLooseID Holds check failed")
	}
	wantBytes := 2*sizeOfItem + int64(len(id1)+len(id2)+2*(len("b")+len("d"))) + 3*sizeOfEntry + int64(2*len("b1")+len("c1")+2*len("v1")+len("v2"))
	if c.Bytes() != wantBytes {
		t.Fatalf("Bytes = %d, want %d", c.Bytes(), wantBytes)
	}

	// Unrelated point-only commit leaves LooseFloor(sp) at 1 and both loose
	// items intact while advancing LooseFloor of the written span.
	c.ApplyCommit(Commit{
		LSN:    3,
		Points: []Point{{Key: []byte("a"), Value: opt.Some([]byte("1"))}, {Key: []byte("d"), Value: opt.Some([]byte("2"))}, {Key: []byte("z"), Value: opt.Some([]byte("3"))}},
	})
	if c.Floor() != 1 || c.LooseFloor(sp) != 1 || !c.FreshLoose(id1, sp, 2) || c.LooseFloor(span("a", "b")) != 3 || c.Get(id1) == nil || c.Get(id2) == nil {
		t.Fatalf("unrelated point commit disturbed PutLooseID items: floor=%d loose(sp)=%d loose(a..b)=%d id1=%v id2=%v",
			c.Floor(), c.LooseFloor(sp), c.LooseFloor(span("a", "b")), c.Get(id1) != nil, c.Get(id2) != nil)
	}

	// Unrelated range [d, f) and Window replay on WindowID(sp) leave both loose
	// items intact and raise the strict floor.
	w := NewWindow(sp)
	w.Insert([]byte("b2"), []byte("x"))
	c.ApplyCommit(Commit{
		LSN:     4,
		Ranges:  []commitrequest.Range{{Lower: []byte("d"), Upper: []byte("f")}},
		Windows: []*Window{w},
	})
	if c.Floor() != 4 || c.Get(id1) == nil || c.Get(id2) == nil {
		t.Fatalf("unrelated range/replay dropped PutLooseID items: floor=%d id1=%v id2=%v", c.Floor(), c.Get(id1) != nil, c.Get(id2) != nil)
	}

	// Overlapping point drops both without raising strict floor, and advances
	// LooseFloor(sp).
	c.ApplyCommit(Commit{LSN: 5, Points: []Point{{Key: []byte("c"), Value: opt.Some([]byte("4"))}}})
	if c.Get(id1) != nil || c.Get(id2) != nil || c.Floor() != 4 || c.LooseFloor(sp) != 5 || c.FreshLoose(id1, sp, 4) {
		t.Fatalf("overlapping point did not handle PutLooseID items: id1=%v id2=%v floor=%d loose(sp)=%d",
			c.Get(id1) != nil, c.Get(id2) != nil, c.Floor(), c.LooseFloor(sp))
	}

	// Overlapping range without points drops both and raises strict floor.
	c.PutLooseID(id1, sp, entries, false, 5)
	c.PutLooseID(id2, sp, entries[:1], true, 5)
	c.ApplyCommit(Commit{LSN: 6, Ranges: []commitrequest.Range{{Lower: []byte("c"), Upper: []byte("e")}}})
	if c.Get(id1) != nil || c.Get(id2) != nil || c.Floor() != 6 {
		t.Fatalf("overlapping range did not drop PutLooseID items: id1=%v id2=%v floor=%d", c.Get(id1) != nil, c.Get(id2) != nil, c.Floor())
	}
}
