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
		return out
	}()
	readSizes  = []int{1, 2, 4, 8, 64}
	budgets    = []int64{150, 700, 1500, 1 << 20}
	startFloor = logentry.LSN(5)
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
	hits, fills, stale, staleByItem, evicted, oversized, knownReplays, markerReplays, looseDrops, invalidated int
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
	if !m.c.Fresh(w.id, m.last(), w.loose) {
		return read{}, false, fmt.Errorf("a read of %q from the last state %d is not fresh", w.id, m.last())
	}
	from := m.c.Floor(w.loose)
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
	if !m.c.Fresh(r.w.id, r.at, r.w.loose) {
		m.cov.stale++
		if r.at >= m.c.Floor(r.w.loose) {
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
	m.c.ApplyCommit(e)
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
	if total != c.bytes || c.bytes > m.max {
		return fmt.Errorf("cache counts %d bytes, holds %d, budget %d", c.bytes, total, m.max)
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
		if c.items[w.id] == nil && !m.agree(w, c.Floor(w.loose)) {
			return fmt.Errorf("%q has no item, and a state after the floor %d changed it", w.id, c.Floor(w.loose))
		}
	}
	return nil
}

func runCacheModel(src *choice.Source, steps int) (cacheCoverage, error) {
	m := &cacheModel{src: src, max: choice.Pick(src, budgets)}
	m.c = New(startFloor, m.max)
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
	}
	for name, n := range map[string]int{
		"hit": total.hits, "fill": total.fills, "stale read": total.stale, "read older than its item": total.staleByItem, "eviction": total.evicted,
		"oversized item": total.oversized, "replay into a known window": total.knownReplays,
		"replay that marks a range": total.markerReplays, "drop of a loose window": total.looseDrops,
		"invalidated item": total.invalidated,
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
	if c.Bytes() != point || c.Get(WindowID(sp)) != nil || c.Floor(false) != 4 {
		t.Fatalf("after the invalidation of the window: Bytes = %d, floor %d", c.Bytes(), c.Floor(false))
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
	if c.Get(PointID([]byte("b"))) != nil || c.Get(PointID([]byte("a"))) == nil || c.Floor(false) != 3 {
		t.Fatalf("after a fourth item: b held = %v, a held = %v, floor %d; want b evicted and floor 3",
			c.Get(PointID([]byte("b"))) != nil, c.Get(PointID([]byte("a"))) != nil, c.Floor(false))
	}
	c.PutPoint([]byte("big"), bytes.Repeat([]byte("x"), int(3*one)), 9)
	if c.Get(PointID([]byte("big"))) != nil || c.Floor(false) != 9 || c.Bytes() != 3*one {
		t.Fatalf("oversized item: held = %v, floor %d, Bytes = %d", c.Get(PointID([]byte("big"))) != nil, c.Floor(false), c.Bytes())
	}
	if c.Fresh(PointID([]byte("e")), 8, false) || !c.Fresh(PointID([]byte("e")), 9, false) {
		t.Fatal("a read below the floor is fresh, or a read at it is not")
	}
	if !c.Fresh(PointID([]byte("d")), 9, false) || !New(1, 10).Fresh(PointID([]byte("d")), 1, false) {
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

// dropLoose drops the loose windows that a written key or range falls in,
// and raises the loose floor, and leaves the floor where it is when it drops
// nothing.
func TestDropLoose(t *testing.T) {
	c := New(1, 1<<20)
	c.PutWindow(span("b", "d"), nil, true, 2, true)
	c.PutWindow(span("f", "h"), nil, true, 2, true)
	c.PutWindow(span("b", "d"), nil, true, 2, true)
	c.PutWindow(span("j", "l"), nil, true, 2, false)
	c.dropLoose(3, nil, nil)
	if c.Floor(true) != 1 || len(c.loose) != 2 {
		t.Fatalf("DropLoose of nothing: loose floor %d, %d loose windows", c.Floor(true), len(c.loose))
	}
	c.dropLoose(4, []string{"a", "e", "k"}, nil)
	if c.Floor(true) != 4 || c.Floor(false) != 1 || len(c.loose) != 2 || c.Get(WindowID(span("j", "l"))) == nil {
		t.Fatalf("DropLoose of keys outside: floors %d/%d, %d loose windows", c.Floor(false), c.Floor(true), len(c.loose))
	}
	c.dropLoose(5, []string{"c"}, []commitrequest.Range{{Lower: []byte("g"), Upper: []byte("i")}})
	if len(c.loose) != 0 || len(c.items) != 1 || c.Floor(false) != 5 {
		t.Fatalf("DropLoose of keys inside: %d loose windows, %d items, floor %d", len(c.loose), len(c.items), c.Floor(false))
	}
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
	if want >= 64 || len(c.items) != want || c.Get(PointID([]byte("k064"))) == nil || c.Floor(false) != logentry.LSN(65-want) || pool.Used() != pool.Limit()+c.Bytes() {
		t.Fatalf("under the pressure of the pool the cache holds %d items of %d bytes, floor %d, and the pool %d bytes, want the last %d items, floor %d, and %d",
			len(c.items), size, c.Floor(false), pool.Used(), want, 65-want, pool.Limit()+c.Bytes())
	}
}

// TestThePoolKeepsTheNewestItemOverThePart opens enough Accounts that a
// single item is larger than the part of the cache, fills the pool with
// another owner, and checks that the cache keeps its newest item even when
// every entry counts as applied.
func TestThePoolKeepsTheNewestItemOverThePart(t *testing.T) {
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
	c.PutPoint([]byte("k1"), value, 1)
	c.PutPoint([]byte("k2"), value, 2)
	if len(c.items) != 1 || c.head == nil || c.head.size <= part || c.head.lsn != 2 || c.Floor(false) != 1 {
		t.Fatalf("the cache holds %d items (head present=%t, floor %d, part %d), want only the newest item (lsn 2, larger than part) and floor 1",
			len(c.items), c.head != nil, c.Floor(false), part)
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
	if c.Bytes() > maxBytes || len(c.items) != 3 || c.Floor(false) != 2 {
		t.Fatalf("with unapplied items, the cache holds %d items and %d bytes (floor %d), want 3 items, at most %d bytes, and floor 2",
			len(c.items), c.Bytes(), c.Floor(false), maxBytes)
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
	if len(c.items) != 90 || c.Floor(false) != 10 {
		t.Fatalf("with the entries up to LSN 10 applied, the cache holds %d of 100 items, and its floor is %d, want 90 and 10", len(c.items), c.Floor(false))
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

	// Unrelated points ("a", exclusive end "d", "z"), unrelated range [d, f),
	// and Window replay on WindowID(sp) leave both loose items intact.
	w := NewWindow(sp)
	w.Insert([]byte("b2"), []byte("x"))
	c.ApplyCommit(Commit{
		LSN:     3,
		Points:  []Point{{Key: []byte("a"), Value: opt.Some([]byte("1"))}, {Key: []byte("d"), Value: opt.Some([]byte("2"))}, {Key: []byte("z"), Value: opt.Some([]byte("3"))}},
		Ranges:  []commitrequest.Range{{Lower: []byte("d"), Upper: []byte("f")}},
		Windows: []*Window{w},
	})
	if c.Floor(true) != 3 || c.Get(id1) == nil || c.Get(id2) == nil {
		t.Fatalf("unrelated commit dropped PutLooseID items: floor(true)=%d id1=%v id2=%v", c.Floor(true), c.Get(id1) != nil, c.Get(id2) != nil)
	}

	// Overlapping point drops both and raises floor.
	c.ApplyCommit(Commit{LSN: 4, Points: []Point{{Key: []byte("c"), Value: opt.Some([]byte("4"))}}})
	if c.Get(id1) != nil || c.Get(id2) != nil || c.Floor(false) != 4 {
		t.Fatalf("overlapping point did not drop PutLooseID items: id1=%v id2=%v floor=%d", c.Get(id1) != nil, c.Get(id2) != nil, c.Floor(false))
	}

	// Overlapping range without points drops both and raises floor.
	c.PutLooseID(id1, sp, entries, false, 4)
	c.PutLooseID(id2, sp, entries[:1], true, 4)
	c.ApplyCommit(Commit{LSN: 5, Ranges: []commitrequest.Range{{Lower: []byte("c"), Upper: []byte("e")}}})
	if c.Get(id1) != nil || c.Get(id2) != nil || c.Floor(false) != 5 {
		t.Fatalf("overlapping range did not drop PutLooseID items: id1=%v id2=%v floor=%d", c.Get(id1) != nil, c.Get(id2) != nil, c.Floor(false))
	}
}
