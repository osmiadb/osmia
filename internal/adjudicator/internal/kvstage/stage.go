package kvstage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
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

// SkipRule names a pure skip-scan transition function. Name must be non-empty
// and unique per Next behavior so distinct skip-scans over the same span
// never collide in kvcache.
type SkipRule struct {
	Name string
	Next func(key []byte) ([]byte, bool)
}

func checkSkipRule(rule SkipRule) {
	if rule.Name == "" {
		panic("kvstage: skip rule name must be non-empty")
	}
	if rule.Next == nil {
		panic("kvstage: skip rule next function must be non-nil")
	}
}

// skipID returns the cache and want ID for a skip-scan over span using rule.
// It uses the "s" prefix so it never collides with kvcache.PointID ("p") or
// kvcache.WindowID ("w"), and encodes rule.Name length-prefixed with a NUL
// separator so distinct rules on the same span never collide.
func skipID(rule SkipRule, span keyspace.Span) string {
	checkSkipRule(rule)
	return "s" + string(binary.AppendUvarint(nil, uint64(len(rule.Name)))) + rule.Name + "\x00" +
		string(binary.AppendUvarint(nil, uint64(len(span.Start)))) + string(span.Start) + string(span.End)
}

// want is a key, a range, or a skip-scan that a decision needs.
type want struct {
	id       string
	key, end []byte
	window   bool
	skip     bool
	// n is the number of the first keys of a range or skip-scan.
	n int
	// loose is true for a range that no run replays.
	loose bool
	// next computes the exclusive start key after the group containing key.
	// It must be a pure function whose result depends only on key.
	next func(key []byte) ([]byte, bool)
}

func (w want) span() keyspace.Span {
	return keyspace.Span{Start: w.key, End: w.end}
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
	return (!w.window && !w.skip) || l.complete || len(l.entries) >= w.n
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

// WantWindow adds the first n keys of span to the preload set.
func (l *Loads) WantWindow(span keyspace.Span, n int) {
	l.addWant(span, n, false)
}

// WantLoose adds the first n keys of a range that no run replays.
func (l *Loads) WantLoose(span keyspace.Span, n int) {
	l.addWant(span, n, true)
}

// WantSkip adds a loose skip-scan that loads at least n keys in span unless
// complete. After each scanned key, rule.Next returns the exclusive start key
// of the next group to inspect; returning ok=false or a key <= the scanned key
// ends the scan as complete. Loaded results are stored in kvcache under
// rule.Name and span, and are invalidated only when a commit writes a key or
// range overlapping span.
func (l *Loads) WantSkip(span keyspace.Span, n int, rule SkipRule) {
	id := skipID(rule, span)
	if i, ok := l.byID[id]; ok {
		l.wants[i].n = max(l.wants[i].n, n)
		return
	}
	l.byID[id] = len(l.wants)
	l.wants = append(l.wants, want{id: id, key: span.Start, end: span.End, skip: true, n: n, loose: true, next: rule.Next})
}

func (l *Loads) addWant(span keyspace.Span, n int, loose bool) {
	id := kvcache.WindowID(span)
	if i, ok := l.byID[id]; ok {
		l.wants[i].n = max(l.wants[i].n, n)
		return
	}
	l.byID[id] = len(l.wants)
	l.wants = append(l.wants, want{id: id, key: span.Start, end: span.End, window: true, n: n, loose: loose})
}

// WindowSize returns the number of keys of the range with id that the
// decisions asked for.
func (l *Loads) WindowSize(id string) int {
	if i, ok := l.byID[id]; ok {
		return l.wants[i].n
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
			if it != nil && it.Holds(w.n) {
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
			if !wantFresh(c.cache, w, at) {
				// An entry changed the key or the range after the state
				// that the read saw.
				pending = append(pending, w)
				continue
			}
			l := got[i]
			loads.loaded[w.id] = l
			switch value, found := l.value.Get(); {
			case w.skip:
				c.cache.PutLooseID(w.id, keyspace.Span{Start: w.key, End: w.end}, l.entries, l.complete, l.at)
			case w.window:
				c.cache.PutWindow(keyspace.Span{Start: w.key, End: w.end}, l.entries, l.complete, l.at, w.loose)
			case found:
				c.cache.PutPoint(w.key, value, l.at)
			default:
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
		switch {
		case w.skip:
			cur := w.key
			for {
				if bytes.Compare(cur, w.end) >= 0 {
					l.complete = true
					break
				}
				if len(l.entries) >= w.n {
					break
				}
				var kv []commitrequest.KeyValue
				kv, err = r.Scan(cur, w.end, 1)
				if err != nil {
					break
				}
				if len(kv) == 0 {
					l.complete = true
					break
				}
				l.entries = append(l.entries, kv[0])
				nxt, ok := w.next(kv[0].Key)
				if !ok || bytes.Compare(nxt, kv[0].Key) <= 0 {
					l.complete = true
					break
				}
				cur = nxt
			}
		case w.window:
			l.entries, err = r.Scan(w.key, w.end, w.n)
			l.complete = len(l.entries) < w.n
		default:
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

// WantLoose records the first n keys of a loose range as needed for preload.
func (k *Stage) WantLoose(span keyspace.Span, n int) { k.loads.WantLoose(span, n) }

// WantSkip records a loose skip-scan that loads at least n keys in span
// unless complete, cached by rule.Name and span.
func (k *Stage) WantSkip(span keyspace.Span, n int, rule SkipRule) {
	k.loads.WantSkip(span, n, rule)
}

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
	if w.Loaded() || w.Truncated() {
		return Ready(struct{}{})
	}
	n := k.loads.WindowSize(w.ID())
	k.cache.mu.Lock()
	it := k.cache.cache.Get(w.ID())
	if it != nil && it.Holds(n) {
		base, complete := it.Entries(), it.Complete()
		k.cache.mu.Unlock()
		w.Load(base, complete)
		return Ready(struct{}{})
	}
	l, found := k.loads.loaded[w.ID()]
	usable := false
	if found && (l.complete || len(l.entries) >= n) {
		sp := w.Span()
		usable = wantFresh(k.cache.cache, want{id: w.ID(), key: sp.Start, end: sp.End, loose: k.loads.IsLoose(w.ID())}, l.at)
	}
	k.cache.mu.Unlock()
	if usable {
		w.Load(l.entries, l.complete)
		return Ready(struct{}{})
	}
	k.loads.WantWindow(w.Span(), n)
	return Missing[struct{}]()
}

// First returns the first key of the range of w after the staged changes of
// the run, which holds no value when the range is empty, or Missing when the
// run does not have it.
func (k *Stage) First(w *kvcache.Window) Step[opt.Val[commitrequest.KeyValue]] {
	if _, ab, ok := k.Load(w).Unwrap(); !ok {
		return ab.Into[opt.Val[commitrequest.KeyValue]]()
	}
	kv, found, holds := w.First()
	if !holds {
		k.loads.WantWindow(w.Span(), max(DefaultWindow, 2*len(w.Base())))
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

// OverlayView holds a point-in-time sorted snapshot of a Stage's diff so
// callers overlaying many spans avoid re-sorting diff per span. It is valid
// only until the Stage is next mutated.
type OverlayView struct {
	stage   *Stage
	entries []diffEntry
}

type diffEntry struct {
	key   []byte
	value opt.Val[[]byte]
}

// OverlayView returns an OverlayView reflecting the Stage's current staged
// writes and range truncations.
func (k *Stage) OverlayView() OverlayView {
	if len(k.diff) == 0 {
		return OverlayView{stage: k}
	}
	keys := slices.Sorted(maps.Keys(k.diff))
	entries := make([]diffEntry, len(keys))
	for i, key := range keys {
		entries[i] = diffEntry{key: []byte(key), value: k.diff[key].value}
	}
	return OverlayView{stage: k, entries: entries}
}

func (v OverlayView) isTruncated(key []byte) bool {
	for _, t := range v.stage.truncated {
		if t.span.Contains(key) {
			return true
		}
	}
	return false
}

// Overlay returns raw, the first keys of span in the state, as the Stage
// changes them: with deleted keys omitted and staged puts applied. When more
// is true, keys added after the last key of raw are omitted.
func (v OverlayView) Overlay(span keyspace.Span, raw []commitrequest.KeyValue, more bool) (entries []commitrequest.KeyValue) {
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
	return k.OverlayView().Overlay(span, raw, more)
}

// SkipResult holds the overlaid entries of a skip-scan and whether the scan
// reached the end of its span. When Complete is false and the underlying scan
// returned at least one key, LastBaseKey holds the last key read from the
// underlying snapshot so callers can advance past it on pagination.
type SkipResult struct {
	Entries     []commitrequest.KeyValue
	Complete    bool
	LastBaseKey []byte
}

// SkipOverlay returns the overlaid skip-scan entries from span using rule.
// It uses a loaded skip-scan holding at least limit base entries unless
// complete (an earlier larger load may return more than limit entries, and
// staged deletes may leave fewer), merging it with v's staged puts, deletes,
// and range truncations while advancing via rule.Next. It returns Missing when
// the skip-scan is not cached or loaded with at least limit entries (unless
// complete).
//
// Callers must keep rule.Name unique per pure rule.Next behavior and keep
// each group's lowest key present whenever other keys of that group are staged
// (or delete the whole group via ClearRange), so SkipOverlay neither drops a
// staged body key past LastBaseKey nor misses skipped base keys.
func (v OverlayView) SkipOverlay(span keyspace.Span, limit int, rule SkipRule) Step[SkipResult] {
	k := v.stage
	id := skipID(rule, span)
	k.cache.mu.Lock()
	var (
		raw      []commitrequest.KeyValue
		complete bool
		usable   bool
	)
	if it := k.cache.cache.Get(id); it != nil && it.Holds(limit) {
		raw, complete, usable = it.Entries(), it.Complete(), true
	} else if l, found := k.loads.loaded[id]; found && (l.complete || len(l.entries) >= limit) && k.cache.cache.FreshLoose(id, span, l.at) {
		raw, complete, usable = l.entries, l.complete, true
	}
	k.cache.mu.Unlock()
	if !usable {
		k.loads.WantSkip(span, limit, rule)
		return Missing[SkipResult]()
	}
	more := !complete
	var lastBaseKey []byte
	if more && len(raw) > 0 {
		lastBaseKey = raw[len(raw)-1].Key
	}
	if len(k.diff) == 0 && len(k.truncated) == 0 {
		return Ready(SkipResult{Entries: raw, Complete: complete, LastBaseKey: lastBaseKey})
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
	var (
		cur     = span.Start
		stopped bool
		out     []commitrequest.KeyValue
		ri      int
	)
	emit := func(kv commitrequest.KeyValue) {
		out = append(out, kv)
		nxt, ok := rule.Next(kv.Key)
		if !ok || bytes.Compare(nxt, kv.Key) <= 0 {
			stopped = true
			return
		}
		cur = nxt
	}
	for !stopped {
		for ri < len(raw) && bytes.Compare(raw[ri].Key, cur) < 0 {
			ri++
		}
		for ei < len(v.entries) && bytes.Compare(v.entries[ei].key, cur) < 0 {
			ei++
		}
		hasDiff := ei < len(v.entries) && bytes.Compare(v.entries[ei].key, upper) < 0
		hasRaw := ri < len(raw)
		if !hasDiff && !hasRaw {
			break
		}
		if hasDiff && (!hasRaw || bytes.Compare(v.entries[ei].key, raw[ri].Key) < 0) {
			if val, ok := v.entries[ei].value.Get(); ok {
				emit(commitrequest.KeyValue{Key: v.entries[ei].key, Value: val})
			}
			ei++
			continue
		}
		if hasDiff && bytes.Equal(v.entries[ei].key, raw[ri].Key) {
			if val, ok := v.entries[ei].value.Get(); ok {
				emit(commitrequest.KeyValue{Key: raw[ri].Key, Value: val})
			}
			ei++
			ri++
			continue
		}
		if !v.isTruncated(raw[ri].Key) {
			emit(raw[ri])
		}
		ri++
	}
	complete = complete || stopped || bytes.Compare(cur, span.End) >= 0
	if complete {
		lastBaseKey = nil
	}
	return Ready(SkipResult{Entries: out, Complete: complete, LastBaseKey: lastBaseKey})
}

// SkipOverlay returns the overlaid skip-scan entries from span using rule
// (at least limit base entries unless complete) and the Stage's current staged
// writes and range truncations.
func (k *Stage) SkipOverlay(span keyspace.Span, limit int, rule SkipRule) Step[SkipResult] {
	if len(k.diff) == 0 && len(k.truncated) == 0 {
		return OverlayView{stage: k}.SkipOverlay(span, limit, rule)
	}
	return k.OverlayView().SkipOverlay(span, limit, rule)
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
