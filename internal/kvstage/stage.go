package kvstage

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/kvstage/kvcache"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// DefaultWindow is the number of keys of the first read of a range. A
// decision that needs more reads twice as many.
const DefaultWindow = 64

// Cache wraps a kvcache.Cache with its mutex and memory budget.
type Cache struct {
	mu       sync.Mutex
	cache    *kvcache.Cache
	maxBytes int64
}

// NewCache returns a Cache starting at floor with memory budget maxBytes.
func NewCache(floor logentry.LSN, maxBytes int64) *Cache {
	return &Cache{cache: kvcache.New(floor, maxBytes), maxBytes: maxBytes}
}

// Share registers the cache in pool under acct, as kvcache.Cache.Share does.
func (c *Cache) Share(pool *memlimit.Class, acct *memlimit.Account, applied func(logentry.LSN) bool) {
	c.mu.Lock()
	c.cache.Share(pool, acct, applied)
	c.mu.Unlock()
}

// Bytes returns the bytes currently held in the cache.
func (c *Cache) Bytes() int64 {
	c.mu.Lock()
	n := c.cache.Bytes()
	c.mu.Unlock()
	return n
}

// MaxBytes returns the memory budget of the cache.
func (c *Cache) MaxBytes() int64 { return c.maxBytes }

// Floor returns the strict cache floor.
func (c *Cache) Floor() logentry.LSN {
	c.mu.Lock()
	floor := c.cache.Floor()
	c.mu.Unlock()
	return floor
}

// LooseFloor returns the cache floor for a loose window over span.
func (c *Cache) LooseFloor(span keyspace.Span) logentry.LSN {
	c.mu.Lock()
	floor := c.cache.LooseFloor(span)
	c.mu.Unlock()
	return floor
}

// HasPoint reports whether the cache holds an item for key.
func (c *Cache) HasPoint(key []byte) bool {
	c.mu.Lock()
	ok := c.cache.Get(kvcache.PointID(key)) != nil
	c.mu.Unlock()
	return ok
}

// PutPoint stores value at key as of lsn in the cache.
func (c *Cache) PutPoint(key, value []byte, lsn logentry.LSN) {
	c.mu.Lock()
	c.cache.PutPoint(key, value, lsn)
	c.mu.Unlock()
}

// Reset discards cached entries and restarts the cache at floor with the same
// budget.
func (c *Cache) Reset(floor logentry.LSN) {
	c.mu.Lock()
	c.cache = kvcache.New(floor, c.maxBytes)
	c.mu.Unlock()
}

// ApplyCommit updates the cache with the changes in e.
func (c *Cache) ApplyCommit(e kvcache.Commit) {
	c.mu.Lock()
	c.cache.ApplyCommit(e)
	c.mu.Unlock()
}

// NewStage returns a Stage backed by c and loads.
func (c *Cache) NewStage(loads *Loads) *Stage {
	return NewStage(c, loads)
}

// want is a key or a range that a decision needs.
type want struct {
	id       string
	key, end []byte
	window   bool
	// need is the minimum number of leading keys required to satisfy the
	// decision; fill is the lookahead scan size requested from storage.
	need int
	fill int
	// loose is true for a range that no run replays.
	loose bool
}

func (w want) span() keyspace.Span {
	return keyspace.Span{Start: w.key, End: w.end}
}

func (w want) scanLimit() int {
	return max(w.need, w.fill)
}

func wantFloor(c *kvcache.Cache, w want) logentry.LSN {
	if w.loose {
		return c.LooseFloor(w.span())
	}
	return c.Floor()
}

func wantFresh(c *kvcache.Cache, w want, at logentry.LSN) bool {
	if w.loose {
		return c.FreshLoose(w.id, w.span(), at)
	}
	return c.Fresh(w.id, at)
}

// loaded is a key or a range that Preload read from the state at the LSN at:
// the value of a key, which holds no value when the key does not exist, or
// the first keys of a range.
type loaded struct {
	value    opt.Val[[]byte]
	entries  []commitrequest.KeyValue
	complete bool
	at       logentry.LSN
}

func (l loaded) holds(w want) bool {
	return !w.window || l.complete || len(l.entries) >= w.need
}

// Loads holds the keys and ranges that the decisions of one request need, and
// what Preload read of them. It lives across the tries of the request.
type Loads struct {
	wants  []want
	byID   map[string]int
	loaded map[string]loaded
}

// NewLoads returns an empty Loads.
func NewLoads() *Loads {
	return &Loads{byID: map[string]int{}, loaded: map[string]loaded{}}
}

// WantPoint adds key to the preload set.
func (l *Loads) WantPoint(key []byte) {
	id := kvcache.PointID(key)
	if _, ok := l.byID[id]; !ok {
		l.byID[id] = len(l.wants)
		l.wants = append(l.wants, want{id: id, key: key})
	}
}

// WantWindow adds the first n keys of span to the preload set, requiring and
// fetching n keys.
func (l *Loads) WantWindow(span keyspace.Span, n int) {
	l.addWant(span, n, n, false)
}

// WantWindowFill adds span to the preload set, requiring at least need keys
// while fetching max(need, fill) keys from storage on a cache miss.
func (l *Loads) WantWindowFill(span keyspace.Span, need, fill int) {
	l.addWant(span, need, fill, false)
}

// WantLoose adds the first n keys of a range that no run replays.
func (l *Loads) WantLoose(span keyspace.Span, n int) {
	l.addWant(span, n, n, true)
}

func (l *Loads) addWant(span keyspace.Span, need, fill int, loose bool) {
	id := kvcache.WindowID(span)
	fill = max(need, fill)
	if i, ok := l.byID[id]; ok {
		l.wants[i].need = max(l.wants[i].need, need)
		l.wants[i].fill = max(l.wants[i].fill, fill)
		return
	}
	l.byID[id] = len(l.wants)
	l.wants = append(l.wants, want{id: id, key: span.Start, end: span.End, window: true, need: need, fill: fill, loose: loose})
}

// WindowSize returns the required key count of the range with id that the
// decisions asked for.
func (l *Loads) WindowSize(id string) int {
	if i, ok := l.byID[id]; ok {
		return l.wants[i].need
	}
	return DefaultWindow
}

// WindowFill returns the lookahead scan limit of the range with id that the
// decisions asked for.
func (l *Loads) WindowFill(id string) int {
	if i, ok := l.byID[id]; ok {
		return l.wants[i].scanLimit()
	}
	return DefaultWindow
}

// IsLoose reports whether the window with id is loose.
func (l *Loads) IsLoose(id string) bool {
	if i, ok := l.byID[id]; ok {
		return l.wants[i].loose
	}
	return false
}

// WantCount returns the number of distinct keys and ranges requested.
func (l *Loads) WantCount() int { return len(l.wants) }

// Preload reads each key and range that loads wants and that the cache does
// not hold. A key or a range with no item is read at the floor or after it,
// and more keys of a window from its LSN or after it. Each round reads every
// needed key and range from one ReadState snapshot. Any item invalidated by a
// commit after that snapshot retries in the next round.
func (c *Cache) Preload(ctx context.Context, loads *Loads, read commitrequest.ReadState) error {
	if loads == nil {
		return nil
	}
	pending := slices.Clone(loads.wants)
	for {
		var need []want
		var from logentry.LSN
		c.mu.Lock()
		for _, w := range pending {
			it := c.cache.Get(w.id)
			if it != nil && it.Holds(w.need) {
				c.cache.Touch(it)
				continue
			}
			if l, ok := loads.loaded[w.id]; ok && l.holds(w) && wantFresh(c.cache, w, l.at) {
				continue
			}
			from = max(from, wantFloor(c.cache, w))
			if it != nil {
				from = max(from, it.LSN())
			}
			need = append(need, w)
		}
		c.mu.Unlock()
		if len(need) == 0 {
			return nil
		}
		got, at, err := readWants(ctx, read, from, need)
		if err != nil {
			return err
		}
		pending = pending[:0]
		c.mu.Lock()
		for i, w := range need {
			l := got[i]
			switch value, found := l.value.Get(); {
			case w.window && !w.loose:
				replayed, replayedComplete, replayedLSN, ok := c.cache.PutWindowAt(w.span(), l.entries, l.complete, l.at)
				if !ok {
					// A concurrent commit changed the window past what
					// windowLog can replay.
					pending = append(pending, w)
					continue
				}
				l.entries, l.complete, l.at = replayed, replayedComplete, replayedLSN
				loads.loaded[w.id] = l
				if !l.holds(w) {
					pending = append(pending, w)
					continue
				}
			case w.window:
				if !wantFresh(c.cache, w, at) {
					pending = append(pending, w)
					continue
				}
				loads.loaded[w.id] = l
				c.cache.PutWindow(w.span(), l.entries, l.complete, l.at, true)
			case found:
				if !wantFresh(c.cache, w, at) {
					pending = append(pending, w)
					continue
				}
				loads.loaded[w.id] = l
				c.cache.PutPoint(w.key, value, l.at)
			default:
				if !wantFresh(c.cache, w, at) {
					pending = append(pending, w)
					continue
				}
				loads.loaded[w.id] = l
				c.cache.PutAbsent(w.key, l.at)
			}
		}
		c.mu.Unlock()
		if len(pending) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// readWants reads each key and range of wants from one read of read, of a
// state at the LSN from or after it, and returns what it read of each, in
// the order of wants, and the LSN of the state.
func readWants(ctx context.Context, read commitrequest.ReadState, from logentry.LSN, wants []want) ([]loaded, logentry.LSN, error) {
	r, err := read(ctx, from)
	if err != nil {
		return nil, 0, err
	}
	at := r.LSN()
	got := make([]loaded, len(wants))
	for i, w := range wants {
		l := loaded{at: at}
		if w.window {
			limit := w.scanLimit()
			l.entries, err = r.Scan(w.key, w.end, limit)
			l.complete = len(l.entries) < limit
		} else {
			l.value, err = r.Get(w.key)
		}
		if err != nil {
			break
		}
		got[i] = l
	}
	if err = errors.Join(err, r.Close()); err != nil {
		return nil, 0, err
	}
	return got, at, nil
}

// diffValue is the staged write of a key: opt.Some(value) for a put (including
// a zero-byte value), or opt.None for a deletion. fresh is true only for a put
// of a key that no state holds and that this Stage has not previously deleted.
type diffValue struct {
	value opt.Val[[]byte]
	fresh bool
}

// truncatedSpan is a range deletion staged with its elapsed origin duration.
type truncatedSpan struct {
	span    keyspace.Span
	elapsed time.Duration
}

// Stage is the KV view of a run: it reads from cache and loads, and stages
// writes and conflict ranges without mutating the cache until Commit.
type Stage struct {
	cache     *Cache
	loads     *Loads
	diff      map[string]diffValue
	truncated []truncatedSpan
	writes    []commitrequest.Range
}

// NewStage returns an empty Stage reading through cache and loads.
func NewStage(cache *Cache, loads *Loads) *Stage {
	return &Stage{cache: cache, loads: loads, diff: map[string]diffValue{}}
}

// WantPoint records key as needed for preload.
func (k *Stage) WantPoint(key []byte) { k.loads.WantPoint(key) }

// WantWindow records the first n keys of span as needed for preload.
func (k *Stage) WantWindow(span keyspace.Span, n int) { k.loads.WantWindow(span, n) }

// WantWindowFill records span as needing at least need keys while scanning up
// to max(need, fill) keys on a miss.
func (k *Stage) WantWindowFill(span keyspace.Span, need, fill int) {
	k.loads.WantWindowFill(span, need, fill)
}

// WantLoose records the first n keys of a loose range as needed for preload.
func (k *Stage) WantLoose(span keyspace.Span, n int) { k.loads.WantLoose(span, n) }

// Point returns the value of key in the underlying state, which holds no value
// when the key does not exist, or Missing when the run does not have it.
func (k *Stage) Point(key []byte) Step[opt.Val[[]byte]] {
	id := kvcache.PointID(key)
	k.cache.mu.Lock()
	if it := k.cache.cache.Get(id); it != nil {
		v := it.Value()
		k.cache.mu.Unlock()
		return Ready(v)
	}
	l, found := k.loads.loaded[id]
	fresh := found && k.cache.cache.Fresh(id, l.at)
	k.cache.mu.Unlock()
	if fresh {
		return Ready(l.value)
	}
	k.loads.WantPoint(key)
	return Missing[opt.Val[[]byte]]()
}

// Lookup returns the value of key after the staged changes of the run, which
// holds no value when the key does not exist, or Missing when the run does
// not have it.
func (k *Stage) Lookup(key []byte) Step[opt.Val[[]byte]] {
	if d, in := k.diff[string(key)]; in {
		return Ready(d.value)
	}
	for _, t := range k.truncated {
		if t.span.Contains(key) {
			return Ready(opt.None[[]byte]())
		}
	}
	return k.Point(key)
}

// Load populates w with the first keys of its range in the state, as many as
// Loads asked for. It returns Missing when the run does not have them.
func (k *Stage) Load(w *kvcache.Window) Step[struct{}] {
	return k.loadWindow(w, k.loads.WindowSize(w.ID()), k.loads.WindowFill(w.ID()))
}

func (k *Stage) loadWindow(w *kvcache.Window, need, fill int) Step[struct{}] {
	if w.Loaded() || w.Truncated() {
		return Ready(struct{}{})
	}
	k.cache.mu.Lock()
	it := k.cache.cache.Get(w.ID())
	if it != nil && it.Holds(need) {
		base, complete := it.Entries(), it.Complete()
		k.cache.mu.Unlock()
		w.Load(base, complete)
		return Ready(struct{}{})
	}
	l, found := k.loads.loaded[w.ID()]
	usable := false
	if found && (l.complete || len(l.entries) >= need) {
		sp := w.Span()
		usable = wantFresh(k.cache.cache, want{id: w.ID(), key: sp.Start, end: sp.End, loose: k.loads.IsLoose(w.ID())}, l.at)
	}
	k.cache.mu.Unlock()
	if usable {
		w.Load(l.entries, l.complete)
		return Ready(struct{}{})
	}
	k.loads.WantWindowFill(w.Span(), need, fill)
	return Missing[struct{}]()
}

// First returns the first key of the range of w after the staged changes of
// the run, which holds no value when the range is empty, or Missing when the
// run does not have it. It requires at least 1 key while filling DefaultWindow
// keys on a miss, escalating only when intra-run deletions exhaust the base.
func (k *Stage) First(w *kvcache.Window) Step[opt.Val[commitrequest.KeyValue]] {
	need, fill := 1, DefaultWindow
	if _, ok := k.loads.byID[w.ID()]; ok {
		need = max(1, k.loads.WindowSize(w.ID()))
		fill = max(need, k.loads.WindowFill(w.ID()))
	}
	if _, ab, ok := k.loadWindow(w, need, fill).Unwrap(); !ok {
		return ab.Into[opt.Val[commitrequest.KeyValue]]()
	}
	kv, found, holds := w.First()
	if !holds {
		baseLen := len(w.Base())
		k.loads.WantWindowFill(w.Span(), baseLen+1, max(DefaultWindow, 2*baseLen))
		return Missing[opt.Val[commitrequest.KeyValue]]()
	}
	if !found {
		return Ready(opt.None[commitrequest.KeyValue]())
	}
	return Ready(opt.Some(kv))
}

// Put writes value at key in the staged diff. A fresh key is one that no
// state has. A key that the run deleted before is not fresh.
func (k *Stage) Put(key, value []byte, fresh bool) {
	if d, ok := k.diff[string(key)]; ok && !d.fresh {
		fresh = false
	}
	k.diff[string(key)] = diffValue{value: opt.Some(value), fresh: fresh}
}

// Del deletes key in the staged diff. It returns false when it only removes a
// fresh put of key from the diff.
func (k *Stage) Del(key []byte) (staged bool) {
	if d, ok := k.diff[string(key)]; ok && d.fresh {
		delete(k.diff, string(key))
		return false
	}
	k.diff[string(key)] = diffValue{}
	return true
}

// PutConflict is Put of a key that conflicts with readers of key.
func (k *Stage) PutConflict(key, value []byte, fresh bool) {
	k.Put(key, value, fresh)
	k.writes = append(k.writes, commitrequest.Point(key))
}

// DelConflict is Del of a key that conflicts with readers of key.
func (k *Stage) DelConflict(key []byte) (staged bool) {
	staged = k.Del(key)
	k.writes = append(k.writes, commitrequest.Point(key))
	return staged
}

// Unstage removes the staged writes of keys from diff.
func (k *Stage) Unstage(keys []string) {
	for _, key := range keys {
		delete(k.diff, key)
	}
}

// TruncateRange deletes every key of span before staged key writes and
// records the span as a conflict write range.
func (k *Stage) TruncateRange(span keyspace.Span) {
	k.TruncateRangeElapsed(span, 0)
}

// TruncateRangeElapsed deletes every key of span before staged key writes,
// carrying elapsed as the time since the deletion originated (clamped at 0),
// and records the span as a conflict write range.
func (k *Stage) TruncateRangeElapsed(span keyspace.Span, elapsed time.Duration) {
	k.truncated = append(k.truncated, truncatedSpan{span: span, elapsed: max(0, elapsed)})
	k.writes = append(k.writes, commitrequest.Range{Lower: span.Start, Upper: span.End})
}

// ClearRange removes staged writes of keys in span and truncates span.
func (k *Stage) ClearRange(span keyspace.Span) {
	for _, key := range slices.Sorted(maps.Keys(k.diff)) {
		if span.Contains([]byte(key)) {
			delete(k.diff, key)
		}
	}
	k.TruncateRange(span)
}

// WritesState reports whether the Stage has any staged key write or range
// truncation.
func (k *Stage) WritesState() bool { return len(k.diff) > 0 || len(k.truncated) > 0 }

// Writes returns the conflict write ranges recorded by the Stage.
func (k *Stage) Writes() []commitrequest.Range { return k.writes }

// Deletes reports whether the Stage writes a deletion of key.
func (k *Stage) Deletes(key []byte) bool {
	d, in := k.diff[string(key)]
	return in && !d.value.IsSome()
}

// overlayView holds a point-in-time sorted snapshot of a Stage's diff so
// overlaying many spans avoids re-sorting diff per span. It is valid only
// until the Stage is next mutated.
type overlayView struct {
	stage   *Stage
	entries []diffEntry
}

type diffEntry struct {
	key   []byte
	value opt.Val[[]byte]
}

// overlayView returns an overlayView reflecting the Stage's current staged
// writes and range truncations.
func (k *Stage) overlayView() overlayView {
	if len(k.diff) == 0 {
		return overlayView{stage: k}
	}
	keys := slices.Sorted(maps.Keys(k.diff))
	entries := make([]diffEntry, len(keys))
	for i, key := range keys {
		entries[i] = diffEntry{key: []byte(key), value: k.diff[key].value}
	}
	return overlayView{stage: k, entries: entries}
}

func (v overlayView) isTruncated(key []byte) bool {
	for _, t := range v.stage.truncated {
		if t.span.Contains(key) {
			return true
		}
	}
	return false
}

// overlay returns raw, the first keys of span in the state, as the Stage
// changes them: with deleted keys omitted and staged puts applied. When more
// is true, keys added after the last key of raw are omitted.
func (v overlayView) overlay(span keyspace.Span, raw []commitrequest.KeyValue, more bool) (entries []commitrequest.KeyValue) {
	if len(v.stage.diff) == 0 && len(v.stage.truncated) == 0 {
		return raw
	}
	var upper []byte
	if more && len(raw) > 0 {
		upper = append(bytes.Clone(raw[len(raw)-1].Key), 0)
	} else {
		upper = span.End
	}
	ei, _ := slices.BinarySearchFunc(v.entries, span.Start, func(e diffEntry, target []byte) int {
		return bytes.Compare(e.key, target)
	})
	for _, e := range raw {
		for ei < len(v.entries) && bytes.Compare(v.entries[ei].key, e.Key) < 0 && bytes.Compare(v.entries[ei].key, upper) < 0 {
			if val, ok := v.entries[ei].value.Get(); ok {
				entries = append(entries, commitrequest.KeyValue{Key: v.entries[ei].key, Value: val})
			}
			ei++
		}
		if ei < len(v.entries) && bytes.Equal(v.entries[ei].key, e.Key) {
			if val, ok := v.entries[ei].value.Get(); ok {
				entries = append(entries, commitrequest.KeyValue{Key: e.Key, Value: val})
			}
			ei++
			continue
		}
		if !v.isTruncated(e.Key) {
			entries = append(entries, e)
		}
	}
	for ei < len(v.entries) && bytes.Compare(v.entries[ei].key, upper) < 0 {
		if val, ok := v.entries[ei].value.Get(); ok {
			entries = append(entries, commitrequest.KeyValue{Key: v.entries[ei].key, Value: val})
		}
		ei++
	}
	return entries
}

// Overlay returns raw, the first keys of span in the state, as the Stage
// changes them: with deleted keys omitted and staged puts applied. When more
// is true, keys added after the last key of raw are omitted.
func (k *Stage) Overlay(span keyspace.Span, raw []commitrequest.KeyValue, more bool) []commitrequest.KeyValue {
	if len(k.diff) == 0 && len(k.truncated) == 0 {
		return raw
	}
	return k.overlayView().overlay(span, raw, more)
}

// Mutations returns the staged mutations: truncated ranges first, then key
// writes and deletions in sorted key order.
func (k *Stage) Mutations() []logentry.Mutation {
	var out []logentry.Mutation
	for _, t := range k.truncated {
		out = append(out, logentry.TableDeleteRange{Lower: t.span.Start, Upper: t.span.End, Elapsed: t.elapsed})
	}
	for _, key := range slices.Sorted(maps.Keys(k.diff)) {
		if v, ok := k.diff[key].value.Get(); ok {
			out = append(out, logentry.TablePut{Key: []byte(key), Value: v})
		} else {
			out = append(out, logentry.TableDelete{Key: []byte(key)})
		}
	}
	return out
}

// Commit returns what the entry at lsn changes in the cache: a copy of ranges
// followed by truncated ranges, and each staged key write in sorted key
// order. It preserves the spare capacity of ranges.
func (k *Stage) Commit(lsn logentry.LSN, ranges []commitrequest.Range) kvcache.Commit {
	ranges = ranges[:len(ranges):len(ranges)]
	for _, t := range k.truncated {
		ranges = append(ranges, commitrequest.Range{Lower: t.span.Start, Upper: t.span.End})
	}
	e := kvcache.Commit{LSN: lsn, Ranges: ranges}
	for _, key := range slices.Sorted(maps.Keys(k.diff)) {
		e.Points = append(e.Points, kvcache.Point{Key: []byte(key), Value: k.diff[key].value})
	}
	return e
}
