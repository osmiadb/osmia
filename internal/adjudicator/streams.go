package adjudicator

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
	"unsafe"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The bounds of the cache of the state of the Streams of one Adjudicator.
const (
	// maxStreamCacheBytes is the memory budget of the cache.
	maxStreamCacheBytes = 16 << 20
	// smallStreamCacheBytes is the budget with the small thresholds of the
	// test-only build.
	smallStreamCacheBytes = 16 << 10
	// streamWindow is the number of keys of the first read of the oldest
	// events of a Stream or of a tenant. A decision that needs more reads
	// twice as many.
	streamWindow = 64
)

// The scenes of the test-only build that the decisions of the Streams count:
// an EMIT that a limit rejects, and an entry that deletes the oldest events
// to make room for an event, or the events that are too old.
const (
	sceneStreamFullRejected  = "stream_full_rejected"
	sceneTenantQuotaRejected = "stream_tenant_quota_rejected"
	sceneDropOldest          = "stream_drop_oldest"
	sceneMaxAgeExpired       = "stream_max_age_expired"
)

// The defects of the test-only build in the decisions of the Streams. With
// defectSeqNotMonotonic, an event after the first of a stream on a shard
// gets the sequence number of the event before it. With
// defectIgnoresMaxSize, an EMIT checks neither max_size nor
// max_size_per_tenant. With defectPurgeKeepsEvents, PURGE TENANT keeps the
// events of the tenant.
const (
	defectSeqNotMonotonic  = "stream_seq_not_monotonic"
	defectIgnoresMaxSize   = "stream_ignores_max_size"
	defectPurgeKeepsEvents = "purge_keeps_stream_events"
)

var (
	sizeOfStreamItem  = int64(unsafe.Sizeof(streamItem{}))
	sizeOfStreamEntry = int64(unsafe.Sizeof(commitrequest.KeyValue{}))
)

// streamCache is a deterministic LRU cache of the state of the Streams,
// bounded at maxBytes. It uses no wall clock, no randomness, and no
// iteration over a map.
//
// An item is a point, the value of one key (nil for a key that does not
// exist), or a window, the first keys of a range. A window that is not
// known holds no keys: it only says when the range last changed.
//
// Invariant: for every item, no entry after item.lsn changed its key or its
// range, except through commit, which updates the item. A point holds the
// value of its key as of item.lsn, and a known window holds the first
// len(entries) keys of its range, or all of them when complete. Every state
// at item.lsn or after it holds the value or the keys of the item. For a
// key or a range with no item, every state at floor or after it holds its
// value or its keys.
type streamCache struct {
	mu       sync.Mutex
	items    map[string]*streamItem
	head     *streamItem // most recently used
	tail     *streamItem // least recently used
	bytes    int64
	maxBytes int64
	floor    logentry.LSN
}

type streamItem struct {
	id string
	// key is the key of a point, and the start of the range of a window.
	// end is the end of the range of a window.
	key, end []byte
	window   bool
	value    []byte
	known    bool
	entries  []commitrequest.KeyValue
	complete bool
	lsn      logentry.LSN
	size     int64
	prev     *streamItem
	next     *streamItem
}

func newStreamCache(floor logentry.LSN, maxBytes int64) streamCache {
	return streamCache{items: map[string]*streamItem{}, maxBytes: maxBytes, floor: floor}
}

// pointID and windowID return the IDs of the item of a key and of a range.
func pointID(key []byte) string          { return "p" + string(key) }
func windowID(span keyspace.Span) string { return "w" + string(span.Start) }

func (it *streamItem) sizeOf() int64 {
	n := sizeOfStreamItem + int64(len(it.id)+len(it.key)+len(it.end)+len(it.value))
	for _, e := range it.entries {
		n += sizeOfStreamEntry + int64(len(e.Key)+len(e.Value))
	}
	return n
}

// holds reports whether it holds the value of its key, or at least n keys of
// its range.
func (it *streamItem) holds(n int) bool {
	return !it.window || (it.known && (it.complete || len(it.entries) >= n))
}

func (c *streamCache) pushFront(it *streamItem) {
	it.prev, it.next = nil, c.head
	if c.head != nil {
		c.head.prev = it
	} else {
		c.tail = it
	}
	c.head = it
}

func (c *streamCache) unlink(it *streamItem) {
	if it.prev != nil {
		it.prev.next = it.next
	} else {
		c.head = it.next
	}
	if it.next != nil {
		it.next.prev = it.prev
	} else {
		c.tail = it.prev
	}
	it.prev, it.next = nil, nil
}

// dropLocked removes it, and raises the floor to its LSN: the states from
// there hold what it held.
func (c *streamCache) dropLocked(it *streamItem) {
	c.unlink(it)
	delete(c.items, it.id)
	c.bytes -= it.size
	c.floor = max(c.floor, it.lsn)
}

// putLocked holds it in place of the item with its ID, and lets go of the
// least recently used items over the budget. An item larger than the budget
// is not held.
func (c *streamCache) putLocked(it *streamItem) {
	if old, ok := c.items[it.id]; ok {
		c.unlink(old)
		delete(c.items, old.id)
		c.bytes -= old.size
	}
	it.size = it.sizeOf()
	if it.size > c.maxBytes {
		c.floor = max(c.floor, it.lsn)
		return
	}
	c.items[it.id] = it
	c.pushFront(it)
	c.bytes += it.size
	for c.bytes > c.maxBytes {
		c.dropLocked(c.tail)
	}
}

// streamWant is a key or a range that a decision needs.
type streamWant struct {
	id       string
	key, end []byte
	window   bool
	// n is the number of the first keys of a range.
	n int
}

// loadedStream is a key or a range that preload read from the state at the
// LSN at.
type loadedStream struct {
	value    []byte
	entries  []commitrequest.KeyValue
	complete bool
	at       logentry.LSN
}

func (l loadedStream) holds(w streamWant) bool {
	return !w.window || l.complete || len(l.entries) >= w.n
}

// streamLoads holds what the decisions of one request need, and what
// preload read of it. It lives across the tries of the request.
type streamLoads struct {
	wants  []streamWant
	byID   map[string]int
	loaded map[string]loadedStream
}

func newStreamLoads() *streamLoads {
	return &streamLoads{byID: map[string]int{}, loaded: map[string]loadedStream{}}
}

// wantPoint and wantWindow add a key, and the first n keys of a range.
func (l *streamLoads) wantPoint(key []byte) {
	id := pointID(key)
	if _, ok := l.byID[id]; !ok {
		l.byID[id] = len(l.wants)
		l.wants = append(l.wants, streamWant{id: id, key: key})
	}
}

func (l *streamLoads) wantWindow(span keyspace.Span, n int) {
	id := windowID(span)
	if i, ok := l.byID[id]; ok {
		l.wants[i].n = max(l.wants[i].n, n)
		return
	}
	l.byID[id] = len(l.wants)
	l.wants = append(l.wants, streamWant{id: id, key: span.Start, end: span.End, window: true, n: n})
}

// windowSize returns the number of keys of the range with the ID id that the
// decisions asked for.
func (l *streamLoads) windowSize(id string) int {
	if i, ok := l.byID[id]; ok {
		return l.wants[i].n
	}
	return streamWindow
}

// tenantOf returns the Tenant of a tenant ID that a request gives.
func tenantOf(has bool, id string) keyspace.Tenant {
	if has {
		return keyspace.ForTenant(id)
	}
	return keyspace.NoTenant()
}

// streamEndValue returns the value of the key of the end of a stream that
// the State Machine writes: the end as 8 bytes, big endian.
func streamEndValue(end uint64) []byte { return binary.BigEndian.AppendUint64(nil, end) }

// decodeStreamEnd returns the end of a stream from the value of its key.
// The positions that the State Machine retired can follow the 8 bytes of
// the end. A stream with no key has the end 0.
func decodeStreamEnd(value []byte) (uint64, error) {
	if value == nil {
		return 0, nil
	}
	if len(value) < 8 {
		return 0, fmt.Errorf("the end of a stream has %d bytes, and an end has at least 8", len(value))
	}
	return binary.BigEndian.Uint64(value), nil
}

// touchesStreams reports whether m writes the state of the Streams that the
// Adjudicator keeps: a key of the kinds stream_event, stream_meta, or
// stream_end, or a stream of the Stream layer.
func touchesStreams(m logentry.Mutation) bool {
	streamKind := func(key []byte) bool {
		k, ok := keys.KindOf(key)
		return ok && (k == keys.StreamEvent || k == keys.StreamMeta || k == keys.StreamEnd)
	}
	switch m := m.(type) {
	case logentry.TablePut:
		return streamKind(m.Key)
	case logentry.TableDelete:
		return streamKind(m.Key)
	case logentry.TableDeleteRange:
		for _, k := range []keys.Kind{keys.StreamEvent, keys.StreamMeta, keys.StreamEnd} {
			if bytes.Compare(m.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), m.Upper) < 0 {
				return true
			}
		}
	case logentry.StreamAppend, logentry.StreamDelete:
		return true
	}
	return false
}

// checkStreamOps fails when a request has StreamOps that the Adjudicator
// cannot decide: it has no reader for the state that it does not hold, an
// operation names no stream, an event is too large to count, an event or a
// tenant has a tenant ID that a key cannot hold, two events of one stream
// have different limits, a limit is not more than 0, or a mutation of the
// request also writes the state of the Streams.
func checkStreamOps(req commitrequest.Request, readPoint commitrequest.ReadChunk, readRange commitrequest.ReadRange) error {
	if len(req.StreamOps) == 0 {
		return nil
	}
	if readPoint == nil || readRange == nil {
		return fmt.Errorf("commit request has %d stream operations, but the Adjudicator has no ReadChunk or ReadRange reader", len(req.StreamOps))
	}
	for i, m := range req.Mutations {
		if touchesStreams(m) {
			return fmt.Errorf("commit request has %d stream operations, and its mutation %d writes the state of the streams too", len(req.StreamOps), i)
		}
	}
	type limitsOf struct {
		stream logentry.StreamID
		limits commitrequest.StreamLimits
	}
	var seen []limitsOf
	for i, op := range req.StreamOps {
		var stream logentry.StreamID
		var tenant keyspace.Tenant
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			stream, tenant = op.Stream, tenantOf(op.Event.HasTenant, op.Event.Tenant)
			l := op.Limits
			if (l.HasMaxAge && l.MaxAgeMicros <= 0) || (l.HasMaxSize && l.MaxSize == 0) || (l.HasMaxSizePerTenant && l.MaxSizePerTenant == 0) {
				return fmt.Errorf("stream operation %d of %d emits to stream %d, which has a limit that is not more than 0", i, len(req.StreamOps), stream)
			}
			if size := op.Event.Size(); size > math.MaxUint32 {
				return fmt.Errorf("stream operation %d of %d emits an event of %d bytes, more than %d", i, len(req.StreamOps), size, uint64(math.MaxUint32))
			}
			j := slices.IndexFunc(seen, func(s limitsOf) bool { return s.stream == stream })
			switch {
			case j < 0:
				seen = append(seen, limitsOf{stream, l})
			case seen[j].limits != l:
				return fmt.Errorf("stream operation %d of %d emits to stream %d with limits that differ from those of an earlier emit to it", i, len(req.StreamOps), stream)
			}
		case commitrequest.StreamTruncate:
			stream, tenant = op.Stream, tenantOf(op.HasTenant, op.Tenant)
		case commitrequest.StreamPurgeTenant:
			stream, tenant = op.Stream, keyspace.ForTenant(op.Tenant)
		case commitrequest.StreamExpire:
			stream, tenant = op.Stream, keyspace.NoTenant()
			if op.MaxAgeMicros <= 0 {
				return fmt.Errorf("stream operation %d of %d expires the events of stream %d with a max_age that is not more than 0", i, len(req.StreamOps), stream)
			}
		default:
			return fmt.Errorf("stream operation %d of %d has the type %T, and the operations are the types StreamEmit, StreamTruncate, StreamPurgeTenant, and StreamExpire", i, len(req.StreamOps), op)
		}
		if stream == 0 {
			return fmt.Errorf("stream operation %d of %d names the stream 0, which is no stream", i, len(req.StreamOps))
		}
		if id, ok := tenant.ID(); ok && id == "" {
			return fmt.Errorf("stream operation %d of %d has an empty tenant ID", i, len(req.StreamOps))
		}
		if _, err := keyspace.StreamTenantStatsKey(uint64(stream), tenant); err != nil {
			return fmt.Errorf("stream operation %d of %d: %w", i, len(req.StreamOps), err)
		}
	}
	return nil
}

// initialWants returns what the decision of the StreamOps of req needs at
// first: the counts and the end of each stream, the counts of each tenant,
// and the oldest events where a limit can delete them.
func initialWants(req commitrequest.Request) *streamLoads {
	if len(req.StreamOps) == 0 {
		return nil
	}
	l := newStreamLoads()
	for _, op := range req.StreamOps {
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			s, tenant := uint64(op.Stream), tenantOf(op.Event.HasTenant, op.Event.Tenant)
			l.wantPoint(keyspace.StreamShardStatsKey(s))
			l.wantPoint(keyspace.StreamEndKey(s))
			if key, err := keyspace.StreamTenantStatsKey(s, tenant); err == nil {
				l.wantPoint(key)
			}
			lim := op.Limits
			if lim.HasMaxAge || (lim.DropOldest && lim.HasMaxSize) {
				l.wantWindow(keyspace.StreamShardAgeSpan(s), streamWindow)
			}
			if lim.DropOldest && lim.HasMaxSizePerTenant && tenant.HasTenant() {
				if span, err := keyspace.StreamByTimeSpan(s, tenant); err == nil {
					l.wantWindow(span, streamWindow)
				}
			}
		case commitrequest.StreamTruncate:
			l.wantPoint(keyspace.StreamShardStatsKey(uint64(op.Stream)))
			if key, err := keyspace.StreamTenantStatsKey(uint64(op.Stream), tenantOf(op.HasTenant, op.Tenant)); err == nil {
				l.wantPoint(key)
			}
		case commitrequest.StreamPurgeTenant:
			l.wantPoint(keyspace.StreamShardStatsKey(uint64(op.Stream)))
			if key, err := keyspace.StreamTenantStatsKey(uint64(op.Stream), keyspace.ForTenant(op.Tenant)); err == nil {
				l.wantPoint(key)
			}
		case commitrequest.StreamExpire:
			l.wantPoint(keyspace.StreamShardStatsKey(uint64(op.Stream)))
			l.wantWindow(keyspace.StreamShardAgeSpan(uint64(op.Stream)), streamWindow)
		}
	}
	return l
}

// preload reads each key and range that loads wants and that the cache does
// not hold, before the caller takes the token of serial, and holds it: a
// key or a range with no item from a state at the floor or after it, and
// more keys of a window from a state at its LSN or after it.
func (c *streamCache) preload(ctx context.Context, loads *streamLoads, readPoint commitrequest.ReadChunk, readRange commitrequest.ReadRange) error {
	if loads == nil {
		return nil
	}
	for _, w := range loads.wants {
		for {
			c.mu.Lock()
			it := c.items[w.id]
			if it != nil && it.holds(w.n) {
				c.unlink(it)
				c.pushFront(it)
				c.mu.Unlock()
				break
			}
			if l, ok := loads.loaded[w.id]; ok && l.holds(w) && l.at >= c.floor && (it == nil || it.lsn <= l.at) {
				c.mu.Unlock()
				break
			}
			from := c.floor
			if it != nil {
				from = max(from, it.lsn)
			}
			c.mu.Unlock()

			var l loadedStream
			var err error
			if w.window {
				var kvs []commitrequest.KeyValue
				kvs, l.at, err = readRange(ctx, w.key, w.end, w.n, from)
				l.entries, l.complete = cloneEntries(kvs), len(kvs) < w.n
			} else {
				var v []byte
				v, l.at, err = readPoint(ctx, w.key, from)
				l.value = bytes.Clone(v)
			}
			if err != nil {
				return err
			}
			c.mu.Lock()
			if it := c.items[w.id]; (it != nil && it.lsn > l.at) || l.at < c.floor {
				// An entry changed the key or the range after the state
				// that the read saw.
				c.mu.Unlock()
				if err := ctx.Err(); err != nil {
					return err
				}
				continue
			}
			loads.loaded[w.id] = l
			c.putLocked(&streamItem{id: w.id, key: w.key, end: w.end, window: w.window, value: l.value, known: true, entries: l.entries, complete: l.complete, lsn: l.at})
			c.mu.Unlock()
			break
		}
	}
	return nil
}

func cloneEntries(kvs []commitrequest.KeyValue) []commitrequest.KeyValue {
	out := make([]commitrequest.KeyValue, len(kvs))
	for i, kv := range kvs {
		out[i] = commitrequest.KeyValue{Key: bytes.Clone(kv.Key), Value: bytes.Clone(kv.Value)}
	}
	return out
}

// streamRun decides the StreamOps of one request on the state after the last
// entry that the Adjudicator appended. It reads that state from the cache
// and from what preload read, and changes nothing of them: it collects the
// writes of the entry. When it needs a key or more keys of a range than it
// has, it sets missing, and the caller reads them and decides the request
// again from its start.
type streamRun struct {
	c       *streamCache
	loads   *streamLoads
	now     int64
	at      time.Time
	missing bool
	err     error

	streams []*runStream
	byID    map[logentry.StreamID]*runStream
	// dropped and expired say that the run deletes the oldest events of a
	// stream to make room for an event, and the events that are too old.
	dropped, expired bool
	// diff holds the value that the entry writes at each key, and
	// truncated the ranges that it deletes first.
	diff      map[string]diffValue
	truncated []keyspace.Span
	writes    []commitrequest.Range
	emits     []commitrequest.AssignedEmit
}

// diffValue is the write of a key: its value, or its deletion. A fresh key
// is the key of an event that the entry adds, which no state has.
type diffValue struct {
	value []byte
	del   bool
	fresh bool
}

type runStream struct {
	id          logentry.StreamID
	shard       keyspace.StreamShardStats
	shardLoaded bool
	shardDirty  bool
	end         uint64
	endLoaded   bool
	firstPos    uint64
	events      [][]byte
	deleted     []uint64
	expiryDone  bool
	ages        *runWindow
	tenants     []*runTenant
	byPart      map[string]*runTenant
}

type runTenant struct {
	tenant     keyspace.Tenant
	part       []byte
	span       keyspace.Span
	statsKey   []byte
	stats      keyspace.StreamTenantStats
	has        bool
	loaded     bool
	statsDirty bool
	byTime     *runWindow
	// keys are the keys of the range of the tenant that diff holds.
	keys []string
}

// runWindow is a range as the run changes it: the first keys of the range
// in the state, and the changes of the run.
type runWindow struct {
	id       string
	span     keyspace.Span
	loaded   bool
	base     []commitrequest.KeyValue
	complete bool
	// skip is the number of the first keys of base that the run removed.
	skip      int
	removed   map[string]bool
	ins       []commitrequest.KeyValue
	truncated bool
	log       []windowOp
}

// windowOp is one change of a range: the write or the deletion of a key, or
// the deletion of every key.
type windowOp struct {
	key, value []byte
	del        bool
	truncate   bool
}

func newRunWindow(span keyspace.Span) *runWindow {
	return &runWindow{id: windowID(span), span: span, removed: map[string]bool{}}
}

// point returns the value of key in the state. ok is false when the run does
// not have it.
func (r *streamRun) point(key []byte) (value []byte, ok bool) {
	id := pointID(key)
	r.c.mu.Lock()
	it := r.c.items[id]
	if it != nil {
		v := it.value
		r.c.mu.Unlock()
		return v, true
	}
	l, found := r.loads.loaded[id]
	floor := r.c.floor
	r.c.mu.Unlock()
	if found && l.at >= floor {
		return l.value, true
	}
	r.loads.wantPoint(key)
	r.missing = true
	return nil, false
}

// load gives w the first keys of its range in the state, as many as the
// decisions of the request asked for. It returns false when the run does not
// have them.
func (r *streamRun) load(w *runWindow) bool {
	if w.loaded || w.truncated {
		return true
	}
	n := r.loads.windowSize(w.id)
	r.c.mu.Lock()
	it := r.c.items[w.id]
	if it != nil && it.holds(n) {
		w.base, w.complete = it.entries, it.complete
		r.c.mu.Unlock()
		w.loaded = true
		return true
	}
	l, found := r.loads.loaded[w.id]
	usable := found && (l.complete || len(l.entries) >= n) && l.at >= r.c.floor && (it == nil || it.lsn <= l.at)
	r.c.mu.Unlock()
	if usable {
		w.base, w.complete, w.loaded = l.entries, l.complete, true
		return true
	}
	r.loads.wantWindow(w.span, n)
	r.missing = true
	return false
}

// first returns the first key of the range of w after the changes of the
// run. found is false when the range is empty, and ok is false when the run
// does not have it.
func (r *streamRun) first(w *runWindow) (kv commitrequest.KeyValue, found, ok bool) {
	if !r.load(w) {
		return commitrequest.KeyValue{}, false, false
	}
	var b *commitrequest.KeyValue
	if !w.truncated {
		for w.skip < len(w.base) && w.removed[string(w.base[w.skip].Key)] {
			w.skip++
		}
		if w.skip < len(w.base) {
			b = &w.base[w.skip]
		} else if !w.complete {
			r.loads.wantWindow(w.span, max(streamWindow, 2*len(w.base)))
			r.missing = true
			return commitrequest.KeyValue{}, false, false
		}
	}
	switch {
	case len(w.ins) > 0 && (b == nil || bytes.Compare(w.ins[0].Key, b.Key) < 0):
		return w.ins[0], true, true
	case b != nil:
		return *b, true, true
	}
	return commitrequest.KeyValue{}, false, true
}

// remove and insert change the range of w. insert takes a key that the range
// does not have.
func (w *runWindow) remove(key []byte) {
	w.log = append(w.log, windowOp{key: key, del: true})
	if i, found := slices.BinarySearchFunc(w.ins, key, compareEntry); found {
		w.ins = slices.Delete(w.ins, i, i+1)
		return
	}
	w.removed[string(key)] = true
}

func (w *runWindow) insert(key, value []byte) {
	w.log = append(w.log, windowOp{key: key, value: value})
	i, _ := slices.BinarySearchFunc(w.ins, key, compareEntry)
	w.ins = slices.Insert(w.ins, i, commitrequest.KeyValue{Key: key, Value: value})
}

func (w *runWindow) truncate() {
	w.log = append(w.log, windowOp{truncate: true})
	w.truncated, w.ins, w.removed = true, nil, map[string]bool{}
}

func compareEntry(e commitrequest.KeyValue, key []byte) int { return bytes.Compare(e.Key, key) }

// put and del write the value of key, or delete it, in the entry. t is the
// tenant whose range holds key, or nil.
func (r *streamRun) put(t *runTenant, key, value []byte, fresh bool) {
	if t != nil {
		t.keys = append(t.keys, string(key))
	}
	r.diff[string(key)] = diffValue{value: value, fresh: fresh}
}

func (r *streamRun) del(t *runTenant, key []byte) {
	if d, ok := r.diff[string(key)]; ok && d.fresh {
		delete(r.diff, string(key))
		return
	}
	if t != nil {
		t.keys = append(t.keys, string(key))
	}
	r.diff[string(key)] = diffValue{del: true}
}

// stream returns the state of the stream id in the run.
func (r *streamRun) stream(id logentry.StreamID) *runStream {
	if s, ok := r.byID[id]; ok {
		return s
	}
	s := &runStream{id: id, ages: newRunWindow(keyspace.StreamShardAgeSpan(uint64(id))), byPart: map[string]*runTenant{}}
	r.byID[id] = s
	r.streams = append(r.streams, s)
	return s
}

// shardStats gives s the counts of the stream on the shard, and streamEnd
// its end. Each returns false when the run does not have it.
func (r *streamRun) shardStats(s *runStream) bool {
	if s.shardLoaded {
		return true
	}
	v, ok := r.point(keyspace.StreamShardStatsKey(uint64(s.id)))
	if !ok {
		return false
	}
	s.shard = keyspace.StreamShardStats{NextSeq: 1}
	if v != nil {
		st, err := keyspace.DecodeStreamShardStats(v)
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return false
		}
		s.shard = st
	}
	s.shardLoaded = true
	return true
}

func (r *streamRun) streamEnd(s *runStream) bool {
	if s.endLoaded {
		return true
	}
	v, ok := r.point(keyspace.StreamEndKey(uint64(s.id)))
	if !ok {
		return false
	}
	end, err := decodeStreamEnd(v)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return false
	}
	s.end, s.firstPos, s.endLoaded = end, end, true
	return true
}

// tenant returns the state of the tenant of s in the run, with its counts.
// ok is false when the run does not have them.
func (r *streamRun) tenant(s *runStream, tenant keyspace.Tenant) (*runTenant, bool) {
	part, err := keyspace.EncodeStreamShardAgeValue(tenant)
	if err != nil {
		r.err = err
		return nil, false
	}
	t, found := s.byPart[string(part)]
	if !found {
		statsKey, err := keyspace.StreamTenantStatsKey(uint64(s.id), tenant)
		if err != nil {
			r.err = err
			return nil, false
		}
		span, err := keyspace.StreamEventSpan(uint64(s.id), tenant.Scope())
		if err != nil {
			r.err = err
			return nil, false
		}
		byTime, err := keyspace.StreamByTimeSpan(uint64(s.id), tenant)
		if err != nil {
			r.err = err
			return nil, false
		}
		t = &runTenant{tenant: tenant, part: part, span: span, statsKey: statsKey, byTime: newRunWindow(byTime)}
		s.byPart[string(part)] = t
		s.tenants = append(s.tenants, t)
	}
	if t.loaded {
		return t, true
	}
	v, ok := r.point(t.statsKey)
	if !ok {
		return nil, false
	}
	if v != nil {
		st, err := keyspace.DecodeStreamTenantStats(v)
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return nil, false
		}
		t.stats, t.has = st, true
	}
	t.loaded = true
	return t, true
}

// ageKey returns the key of t among the oldest events of the tenants of s.
func ageKey(s *runStream, t *runTenant) []byte {
	return keyspace.StreamShardAgeKey(uint64(s.id), t.stats.OldestVisibleAt, t.stats.OldestSeq)
}

// oldestTenant returns the tenant of the oldest event of s, with the
// visible_at of the event. found is false when s has no event.
func (r *streamRun) oldestTenant(s *runStream) (t *runTenant, visibleAt int64, found, ok bool) {
	kv, found, ok := r.first(s.ages)
	if !ok || !found {
		return nil, 0, found, ok
	}
	_, visibleAt, seq, err := keyspace.DecodeStreamShardAgeKey(kv.Key)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return nil, 0, false, false
	}
	tenant, err := keyspace.DecodeStreamShardAgeValue(kv.Value)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return nil, 0, false, false
	}
	t, ok = r.tenant(s, tenant)
	if !ok {
		return nil, 0, false, false
	}
	if !t.has || t.stats.OldestVisibleAt != visibleAt || t.stats.OldestSeq != seq {
		r.err = fmt.Errorf("stream %d has an oldest event of a tenant at the sequence number %d that the counts of the tenant do not name", s.id, seq)
		return nil, 0, false, false
	}
	return t, visibleAt, true, true
}

// removeOldest deletes the oldest event of t, a tenant of s, and moves the
// key of t among the oldest events of the tenants to its next event. It
// returns false when the run does not have what it needs.
func (r *streamRun) removeOldest(s *runStream, t *runTenant) bool {
	kv, found, ok := r.first(t.byTime)
	if !ok {
		return false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a tenant with %d events and no event in its index by time", s.id, t.stats.EventCount)
		return false
	}
	_, _, _, seq, err := keyspace.DecodeStreamByTimeKey(kv.Key)
	if err != nil {
		r.err = err
		return false
	}
	ref, err := keyspace.DecodeStreamByTimeValue(kv.Value)
	if err != nil {
		r.err = err
		return false
	}
	size := uint64(ref.Size)
	if t.stats.EventCount == 0 || t.stats.SizeBytes < size || s.shard.EventCount == 0 || s.shard.SizeBytes < size {
		r.err = fmt.Errorf("stream %d deletes an event of %d bytes, and its counts do not hold it", s.id, size)
		return false
	}
	bySeq, err := keyspace.StreamBySeqKey(uint64(s.id), t.tenant, seq)
	if err != nil {
		r.err = err
		return false
	}
	t.byTime.remove(kv.Key)
	r.del(t, kv.Key)
	r.del(t, bySeq)
	r.writes = append(r.writes, commitrequest.Point(bySeq), commitrequest.Point(kv.Key))
	s.deleted = append(s.deleted, ref.Pos)
	s.shard.EventCount--
	s.shard.SizeBytes -= size
	s.shardDirty = true

	old := ageKey(s, t)
	s.ages.remove(old)
	r.del(nil, old)
	t.stats.EventCount--
	t.stats.SizeBytes -= size
	t.statsDirty = true
	if t.stats.EventCount == 0 {
		t.has, t.stats = false, keyspace.StreamTenantStats{}
		r.del(t, t.statsKey)
		return true
	}
	next, found, ok := r.first(t.byTime)
	if !ok {
		return false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a tenant with %d events and no event in its index by time", s.id, t.stats.EventCount)
		return false
	}
	// Every event is visible from its commit, so the index by
	// time is the order in which the events became visible.
	_, _, visibleAt, nextSeq, err := keyspace.DecodeStreamByTimeKey(next.Key)
	if err != nil {
		r.err = err
		return false
	}
	t.stats.OldestVisibleAt, t.stats.OldestSeq = visibleAt, nextSeq
	r.putAge(s, t)
	r.put(t, t.statsKey, keyspace.EncodeStreamTenantStats(t.stats), false)
	return true
}

// putAge writes the key of t among the oldest events of the tenants of s.
func (r *streamRun) putAge(s *runStream, t *runTenant) {
	key := ageKey(s, t)
	s.ages.insert(key, t.part)
	r.put(nil, key, t.part, false)
}

// expire deletes the events of s that have been visible for maxAge or
// longer, from the oldest, at most limit of them, or all of them when limit
// is negative. It returns false when the run does not have what it needs.
func (r *streamRun) expire(s *runStream, maxAge int64, limit int) bool {
	if !r.shardStats(s) {
		return false
	}
	if r.now < math.MinInt64+maxAge {
		return true
	}
	cutoff := r.now - maxAge
	for removed := 0; removed != limit; removed++ {
		t, visibleAt, found, ok := r.oldestTenant(s)
		if !ok {
			return false
		}
		if !found || visibleAt > cutoff {
			return true
		}
		if !r.removeOldest(s, t) {
			return false
		}
		r.expired = true
	}
	return true
}

// fits reports whether size more bytes fit with used bytes in limit.
func fits(used, size, limit uint64) bool { return size <= limit && used <= limit-size }

// emit adds the event of e, after it makes room for it within the limits of
// its stream. It fails with TENANT_QUOTA_EXCEEDED or STREAM_FULL when a
// limit has no room and the stream rejects the event, and with
// VALUE_OUT_OF_RANGE when the stream has given every sequence number.
func (r *streamRun) emit(e commitrequest.StreamEmit) error {
	s := r.stream(e.Stream)
	if !r.shardStats(s) || !r.streamEnd(s) {
		return nil
	}
	tenant := tenantOf(e.Event.HasTenant, e.Event.Tenant)
	t, ok := r.tenant(s, tenant)
	if !ok {
		return nil
	}
	size, lim := e.Event.Size(), e.Limits
	ignore := testport.Enabled && testport.Defect(defectIgnoresMaxSize)
	if !ignore && lim.HasMaxSizePerTenant && tenant.HasTenant() && !fits(t.stats.SizeBytes, size, lim.MaxSizePerTenant) {
		for lim.DropOldest && t.has && !fits(t.stats.SizeBytes, size, lim.MaxSizePerTenant) {
			if !r.removeOldest(s, t) {
				return nil
			}
			r.dropped = true
		}
		if !fits(t.stats.SizeBytes, size, lim.MaxSizePerTenant) {
			testport.Scene(sceneTenantQuotaRejected)
			return dberr.New(reasons.TenantQuotaExceeded, fmt.Sprintf("the tenant has %d bytes of events in the stream, and an event of %d bytes would pass the max_size_per_tenant of %d bytes", t.stats.SizeBytes, size, lim.MaxSizePerTenant))
		}
	}
	if !ignore && lim.HasMaxSize && !fits(s.shard.SizeBytes, size, lim.MaxSize) {
		for lim.DropOldest && s.shard.EventCount > 0 && !fits(s.shard.SizeBytes, size, lim.MaxSize) {
			u, _, found, ok := r.oldestTenant(s)
			if !ok {
				return nil
			}
			if !found {
				return fmt.Errorf("stream %d has %d events on the shard, and no oldest event of a tenant", s.id, s.shard.EventCount)
			}
			if !r.removeOldest(s, u) {
				return nil
			}
			r.dropped = true
		}
		if !fits(s.shard.SizeBytes, size, lim.MaxSize) {
			testport.Scene(sceneStreamFullRejected)
			return dberr.New(reasons.StreamFull, fmt.Sprintf("the stream has %d bytes of events on the shard, and an event of %d bytes would pass its max_size of %d bytes", s.shard.SizeBytes, size, lim.MaxSize))
		}
	}
	seq := s.shard.NextSeq
	if seq > 1 && testport.Enabled && testport.Defect(defectSeqNotMonotonic) {
		seq--
	}
	if seq == math.MaxUint64 {
		return dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the stream has given every sequence number up to the limit of %d on the shard, so it takes no more events", uint64(math.MaxUint64)))
	}
	if s.end == math.MaxUint64 {
		return fmt.Errorf("stream %d has given every position of the stream layer", s.id)
	}
	ev := e.Event
	ev.Seq, ev.EmittedAt, ev.VisibleAt = seq, r.now, r.now
	record, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		return err
	}
	pos := s.end
	s.end++
	s.events = append(s.events, record)
	s.shard.NextSeq = seq + 1
	s.shard.EventCount++
	s.shard.SizeBytes += size
	s.shardDirty = true

	bySeq, err := keyspace.StreamBySeqKey(uint64(s.id), tenant, seq)
	if err != nil {
		return err
	}
	byTime, err := keyspace.StreamByTimeKey(uint64(s.id), tenant, r.now, seq)
	if err != nil {
		return err
	}
	ref := keyspace.StreamEventRef{Pos: pos, Size: uint32(size)}
	timeValue := keyspace.EncodeStreamByTimeValue(ref)
	r.put(t, bySeq, keyspace.EncodeStreamBySeqValue(keyspace.StreamBySeqValue{StreamEventRef: ref, EmittedAt: r.now}), true)
	r.put(t, byTime, timeValue, true)
	t.byTime.insert(byTime, timeValue)
	r.writes = append(r.writes, commitrequest.Point(bySeq), commitrequest.Point(byTime))
	if !t.has {
		t.has = true
		t.stats = keyspace.StreamTenantStats{OldestVisibleAt: r.now, OldestSeq: seq}
		r.putAge(s, t)
	}
	t.stats.EventCount++
	t.stats.SizeBytes += size
	t.statsDirty = true
	r.put(t, t.statsKey, keyspace.EncodeStreamTenantStats(t.stats), false)
	r.emits = append(r.emits, commitrequest.AssignedEmit{EventID: ev.EventID, Seq: seq, EmittedAt: r.at, VisibleAt: r.at})
	return nil
}

// truncate deletes the events of the tenant of s, and every key of its
// range. It keeps the next sequence number of s.
func (r *streamRun) truncate(id logentry.StreamID, tenant keyspace.Tenant) {
	s := r.stream(id)
	if !r.shardStats(s) {
		return
	}
	t, ok := r.tenant(s, tenant)
	if !ok {
		return
	}
	if t.has {
		if s.shard.EventCount < t.stats.EventCount || s.shard.SizeBytes < t.stats.SizeBytes {
			r.err = fmt.Errorf("stream %d has %d events on the shard, fewer than the %d events of a tenant", s.id, s.shard.EventCount, t.stats.EventCount)
			return
		}
		s.shard.EventCount -= t.stats.EventCount
		s.shard.SizeBytes -= t.stats.SizeBytes
		s.shardDirty = true
		old := ageKey(s, t)
		s.ages.remove(old)
		r.del(nil, old)
	}
	for _, k := range t.keys {
		delete(r.diff, k)
	}
	t.keys = nil
	t.byTime.truncate()
	t.has, t.stats, t.statsDirty = false, keyspace.StreamTenantStats{}, true
	r.truncated = append(r.truncated, t.span)
	r.writes = append(r.writes, commitrequest.Range{Lower: t.span.Start, Upper: t.span.End})
}

// noStreamRun is the run of a request with no StreamOps. It writes nothing.
var noStreamRun streamRun

// prepare decides the StreamOps of req at the leader time now, without
// changing the cache: it deletes the events that are too old in each stream
// that gets an event, and then runs the operations in their order. It
// returns a nil run and no error when it does not have what it needs; the
// caller lets go of the token of serial, reads what loads wants, and decides
// the request again.
func (c *streamCache) prepare(req commitrequest.Request, loads *streamLoads, now time.Time) (*streamRun, error) {
	if len(req.StreamOps) == 0 {
		return &noStreamRun, nil
	}
	at := now.Truncate(time.Microsecond)
	r := &streamRun{c: c, loads: loads, now: at.UnixMicro(), at: at, byID: map[logentry.StreamID]*runStream{}, diff: map[string]diffValue{}}
	for _, op := range req.StreamOps {
		e, ok := op.(commitrequest.StreamEmit)
		if !ok {
			continue
		}
		s := r.stream(e.Stream)
		if s.expiryDone {
			continue
		}
		s.expiryDone = true
		if e.Limits.HasMaxAge && !r.expire(s, e.Limits.MaxAgeMicros, -1) {
			return r.result()
		}
	}
	for _, op := range req.StreamOps {
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			if err := r.emit(op); err != nil {
				return nil, err
			}
		case commitrequest.StreamTruncate:
			r.truncate(op.Stream, tenantOf(op.HasTenant, op.Tenant))
		case commitrequest.StreamPurgeTenant:
			if !testport.Enabled || !testport.Defect(defectPurgeKeepsEvents) {
				r.truncate(op.Stream, keyspace.ForTenant(op.Tenant))
			}
		case commitrequest.StreamExpire:
			r.expire(r.stream(op.Stream), op.MaxAgeMicros, commitrequest.MaxExpiredEvents)
		}
		if r.missing || r.err != nil {
			return r.result()
		}
	}
	return r.result()
}

// result returns r when it decided every operation, nil when it does not
// have what it needs, and the error of a state that breaks its rules.
func (r *streamRun) result() (*streamRun, error) {
	switch {
	case r.err != nil:
		return nil, r.err
	case r.missing:
		return nil, nil
	}
	return r, nil
}

// mutations returns the writes of the entry: the deletion of the range of
// each truncated tenant, the write of each key in the order of the keys,
// and then, for each stream, its events and the positions that it deletes.
func (r *streamRun) mutations() []logentry.Mutation {
	if len(r.streams) == 0 {
		return nil
	}
	var out []logentry.Mutation
	for _, span := range r.truncated {
		out = append(out, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	}
	written := make([]string, 0, len(r.diff))
	for k := range r.diff {
		written = append(written, k)
	}
	slices.Sort(written)
	for _, k := range written {
		if d := r.diff[k]; d.del {
			out = append(out, logentry.TableDelete{Key: []byte(k)})
		} else {
			out = append(out, logentry.TablePut{Key: []byte(k), Value: d.value})
		}
	}
	for _, s := range r.streams {
		if s.shardDirty {
			out = append(out, logentry.TablePut{Key: keyspace.StreamShardStatsKey(uint64(s.id)), Value: keyspace.EncodeStreamShardStats(s.shard)})
		}
	}
	for _, s := range r.streams {
		if len(s.events) > 0 {
			out = append(out, logentry.StreamAppend{Stream: s.id, Position: s.firstPos, Events: s.events})
		}
		if len(s.deleted) > 0 {
			out = append(out, logentry.StreamDelete{Stream: s.id, Ranges: positionRanges(s.deleted)})
		}
	}
	return out
}

// expiryOnly reports whether req does nothing but StreamExpire: its entry is
// empty when no event is expired, and then it makes no entry.
func expiryOnly(req commitrequest.Request) bool {
	if len(req.StreamOps) == 0 || len(req.Mutations) > 0 || len(req.Marks) > 0 || len(req.BitmapEdits) > 0 ||
		len(req.ColumnarDeletes) > 0 || len(req.ExpireColumnarParts) > 0 || len(req.ColumnarAppends) > 0 ||
		req.Finalize != nil || req.ChangesCatalog {
		return false
	}
	for _, op := range req.StreamOps {
		if _, ok := op.(commitrequest.StreamExpire); !ok {
			return false
		}
	}
	return true
}

// positionRanges returns the positions as ranges in increasing order that do
// not overlap and do not touch.
func positionRanges(positions []uint64) []logentry.StreamPosRange {
	ps := slices.Clone(positions)
	slices.Sort(ps)
	ps = slices.Compact(ps)
	var out []logentry.StreamPosRange
	for _, p := range ps {
		if n := len(out); n > 0 && out[n-1].End == p {
			out[n-1].End++
			continue
		}
		out = append(out, logentry.StreamPosRange{Start: p, End: p + 1})
	}
	return out
}

// commit records the entry at lsn, which the Journal took: it drops each
// item that a mutation of mutations writes, and then holds the state that
// the run r wrote.
func (c *streamCache) commit(lsn logentry.LSN, mutations []logentry.Mutation, r *streamRun) {
	if r.dropped {
		testport.Scene(sceneDropOldest)
	}
	if r.expired {
		testport.Scene(sceneMaxAgeExpired)
	}
	if len(r.streams) == 0 && !slices.ContainsFunc(mutations, touchesStreams) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.invalidateLocked(lsn, mutations)
	for _, s := range r.streams {
		for _, t := range s.tenants {
			if t.statsDirty {
				var v []byte
				if t.has {
					v = keyspace.EncodeStreamTenantStats(t.stats)
				}
				c.putLocked(&streamItem{id: pointID(t.statsKey), key: t.statsKey, value: v, lsn: lsn})
			}
			c.replayLocked(t.byTime, lsn)
		}
		if s.shardDirty {
			key := keyspace.StreamShardStatsKey(uint64(s.id))
			c.putLocked(&streamItem{id: pointID(key), key: key, value: keyspace.EncodeStreamShardStats(s.shard), lsn: lsn})
		}
		if len(s.events) > 0 {
			key := keyspace.StreamEndKey(uint64(s.id))
			c.putLocked(&streamItem{id: pointID(key), key: key, value: streamEndValue(s.end), lsn: lsn})
		}
		c.replayLocked(s.ages, lsn)
	}
}

// replayLocked applies the changes of the run to the range of w at lsn: to
// the keys of its window when the cache knows them, and to the LSN of its
// last change otherwise.
func (c *streamCache) replayLocked(w *runWindow, lsn logentry.LSN) {
	if len(w.log) == 0 {
		return
	}
	it, ok := c.items[w.id]
	if !ok || !it.known {
		c.putLocked(&streamItem{id: w.id, key: w.span.Start, end: w.span.End, window: true, lsn: lsn})
		return
	}
	entries, complete := slices.Clone(it.entries), it.complete
	for _, op := range w.log {
		switch {
		case op.truncate:
			entries, complete = entries[:0], true
		case op.del:
			if i, found := slices.BinarySearchFunc(entries, op.key, compareEntry); found {
				entries = slices.Delete(entries, i, i+1)
			}
		default:
			i, found := slices.BinarySearchFunc(entries, op.key, compareEntry)
			switch {
			case found:
				entries[i].Value = op.value
			case complete || i < len(entries):
				// A key after the last key of a window that is not complete
				// can have keys of the state before it, so the window does
				// not take it.
				entries = slices.Insert(entries, i, commitrequest.KeyValue{Key: op.key, Value: op.value})
			}
		}
	}
	c.putLocked(&streamItem{id: w.id, key: w.span.Start, end: w.span.End, window: true, known: true, entries: entries, complete: complete, lsn: lsn})
}

// invalidateLocked drops each item whose key or range a mutation of
// mutations writes, and raises the floor to lsn.
func (c *streamCache) invalidateLocked(lsn logentry.LSN, mutations []logentry.Mutation) {
	var ranges []commitrequest.Range
	for _, m := range mutations {
		if !touchesStreams(m) {
			continue
		}
		switch m := m.(type) {
		case logentry.TablePut:
			ranges = append(ranges, commitrequest.Point(m.Key))
		case logentry.TableDelete:
			ranges = append(ranges, commitrequest.Point(m.Key))
		case logentry.TableDeleteRange:
			ranges = append(ranges, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
		case logentry.StreamAppend:
			ranges = append(ranges, commitrequest.Point(keyspace.StreamEndKey(uint64(m.Stream))))
		case logentry.StreamDelete:
			ranges = append(ranges, commitrequest.Point(keyspace.StreamEndKey(uint64(m.Stream))))
		}
	}
	if len(ranges) == 0 {
		return
	}
	for cur := c.head; cur != nil; {
		next := cur.next
		for _, rg := range ranges {
			lower, upper := cur.key, cur.end
			if !cur.window {
				upper = append(bytes.Clone(cur.key), 0)
			}
			if bytes.Compare(lower, rg.Upper) < 0 && bytes.Compare(rg.Lower, upper) < 0 {
				c.unlink(cur)
				delete(c.items, cur.id)
				c.bytes -= cur.size
				break
			}
		}
		cur = next
	}
	c.floor = max(c.floor, lsn)
}
