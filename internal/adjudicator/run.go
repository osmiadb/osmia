package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvcache"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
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

// streamCache holds the state of the Streams of the shard that the
// decisions read: a kvcache.Cache of its points and windows, bounded at
// maxBytes, and the Consumers of the shard. mu guards cache across the read
// of an item and the decision that depends on it.
type streamCache struct {
	mu       sync.Mutex
	cache    *kvcache.Cache
	maxBytes int64
	// cons holds the Consumers of the shard. Only the holder of the token
	// of serial uses it.
	cons consumers
	// newID gives the event IDs of the ticks of the automatic firing of the
	// Schedules: UUIDs of version 7 of the leader clock.
	newID func() uuid.UUID
	// outbox is what the operations of EMIT ASYNC INTO need of the shard.
	outbox outboxConfig
}

func newStreamCache(floor logentry.LSN, maxBytes int64) streamCache {
	return streamCache{cache: kvcache.New(floor, maxBytes), maxBytes: maxBytes}
}

// streamWant is a key or a range that a decision needs.
type streamWant struct {
	id       string
	key, end []byte
	window   bool
	// n is the number of the first keys of a range.
	n int
	// loose is true for a window that no run replays.
	loose bool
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
	// streams are the Streams that the request references.
	streams []logentry.StreamID
	wants   []streamWant
	byID    map[string]int
	loaded  map[string]loadedStream
	// catalog is the catalog version whose ConsumerSet the decision needs,
	// needSet is true when the cache does not hold it, and set is the set
	// that preload read.
	catalog logentry.LSN
	needSet bool
	set     ConsumerSet
}

func newStreamLoads() *streamLoads {
	return &streamLoads{byID: map[string]int{}, loaded: map[string]loadedStream{}}
}

// wantPoint and wantWindow add a key, and the first n keys of a range.
func (l *streamLoads) wantPoint(key []byte) {
	id := kvcache.PointID(key)
	if _, ok := l.byID[id]; !ok {
		l.byID[id] = len(l.wants)
		l.wants = append(l.wants, streamWant{id: id, key: key})
	}
}

func (l *streamLoads) wantWindow(span keyspace.Span, n int) {
	l.want(span, n, false)
}

// wantLoose adds the first n keys of a range that no run replays.
func (l *streamLoads) wantLoose(span keyspace.Span, n int) {
	l.want(span, n, true)
}

func (l *streamLoads) want(span keyspace.Span, n int, loose bool) {
	id := kvcache.WindowID(span)
	if i, ok := l.byID[id]; ok {
		l.wants[i].n = max(l.wants[i].n, n)
		return
	}
	l.byID[id] = len(l.wants)
	l.wants = append(l.wants, streamWant{id: id, key: span.Start, end: span.End, window: true, n: n, loose: loose})
}

// windowSize returns the number of keys of the range with the ID id that the
// decisions asked for.
func (l *streamLoads) windowSize(id string) int {
	if i, ok := l.byID[id]; ok {
		return l.wants[i].n
	}
	return streamWindow
}

func (l *streamLoads) isLoose(id string) bool {
	if i, ok := l.byID[id]; ok {
		return l.wants[i].loose
	}
	return false
}

// preload reads each key and range that loads wants and that the cache does
// not hold, before the caller takes the token of serial, and holds it: a
// key or a range with no item from a state at the floor or after it, and
// more keys of a window from a state at its LSN or after it. Each round
// reads every such key and range from one read of read, of a state at the
// latest of those LSNs or after it. A key or a range that an entry changed
// after that state goes to the next round.
func (c *streamCache) preload(ctx context.Context, loads *streamLoads, read commitrequest.ReadState) error {
	if loads == nil {
		return nil
	}
	if loads.needSet && c.cons.source != nil {
		set, err := c.cons.source(ctx, loads.catalog)
		if err != nil {
			return err
		}
		loads.set, loads.needSet = set, false
	}
	pending := slices.Clone(loads.wants)
	for {
		var need []streamWant
		var from logentry.LSN
		c.mu.Lock()
		for _, w := range pending {
			it := c.cache.Get(w.id)
			if it != nil && it.Holds(w.n) {
				c.cache.Touch(it)
				continue
			}
			if l, ok := loads.loaded[w.id]; ok && l.holds(w) && c.cache.Fresh(w.id, l.at, w.loose) {
				continue
			}
			from = max(from, c.cache.Floor(w.loose))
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
			if !c.cache.Fresh(w.id, at, w.loose) {
				// An entry changed the key or the range after the state
				// that the read saw.
				pending = append(pending, w)
				continue
			}
			l := got[i]
			loads.loaded[w.id] = l
			if w.window {
				c.cache.PutWindow(keyspace.Span{Start: w.key, End: w.end}, l.entries, l.complete, l.at, w.loose)
			} else {
				c.cache.PutPoint(w.key, l.value, l.at)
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
func readWants(ctx context.Context, read commitrequest.ReadState, from logentry.LSN, wants []streamWant) ([]loadedStream, logentry.LSN, error) {
	r, err := read(ctx, from)
	if err != nil {
		return nil, 0, err
	}
	at := r.LSN()
	got := make([]loadedStream, len(wants))
	for i, w := range wants {
		l := loadedStream{at: at}
		if w.window {
			l.entries, err = r.Scan(w.key, w.end, w.n)
			l.complete = len(l.entries) < w.n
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

// streamRun decides the StreamOps of one request on the state after the last
// entry that the Adjudicator appended. It reads that state through kv, and
// changes nothing of it: kv collects the writes of the entry. When it needs
// a key or more keys of a range than it has, kv says so, and the caller
// reads them and decides the request again from its start.
//
// Its state has three parts. kv is the KV view of the run, str the state of
// the Streams, and con the state of the Consumers and the Queues. A
// decision of the Streams changes str, a decision of the Consumers changes
// con, and both write the state only through kv.
type streamRun struct {
	// c holds the Consumers of the shard and the IDs of the ticks.
	c   *streamCache
	kv  kvStage
	now ids.EpochMicros
	at  time.Time
	err error

	str runStreams
	con runConsumers
	ob  runOutbox

	// more is true when the operation of the run left work for a next run.
	// next is the earliest deadline that the operation of the run left.
	more bool
	next opt.Val[ids.EpochMicros]
	// firings are the states of the firings of the Schedules that the run
	// read, by object ID, and skipped the times that the run skipped of
	// each. tickGone is true when a tick of a Schedule left the ticks that
	// are not settled.
	firings  map[ids.ObjectID]*runFiring
	skipped  map[ids.ObjectID]ScheduleSkips
	tickGone bool
}

// kvStage is the KV view of a run: it reads the state of the Streams from
// the cache and from what preload read, and stages the writes of the entry.
// It sets missing when the run needs a key or a range that it does not
// have, and loads then says what to read.
type kvStage struct {
	c       *streamCache
	loads   *streamLoads
	missing bool
	// diff holds the value that the entry writes at each key, and
	// truncated the ranges that it deletes first. writes are the ranges
	// that the entry writes, for the conflicts of the requests.
	diff      map[string]diffValue
	truncated []keyspace.Span
	writes    []commitrequest.Range
}

// runStreams is the state of the Streams in a run.
type runStreams struct {
	streams []*runStream
	byID    map[logentry.StreamID]*runStream
	// dropped and expired say that the run deletes the oldest events of a
	// stream to make room for an event, and the events that are too old.
	dropped, expired bool
	emits            []commitrequest.AssignedEmit
}

// runConsumers is the state of the Consumers and the Queues in a run.
type runConsumers struct {
	// set is the ConsumerSet of the run, and cons the Consumers of the run,
	// in consList in the order in which the run first used them.
	set      ConsumerSet
	cons     map[ids.ObjectID]*runConsumer
	consList []*runConsumer
	// deliveries are the deliveries of a ConsumerDeliver, and scanned
	// counts the keys of the events that the run read for a decision of the
	// Consumers.
	deliveries []commitrequest.Delivery
	scanned    int
	// fence is the change of the fence of a tenant that the run makes, or
	// nil.
	fence *runFence
}

// leave records that the operation of the run left a deadline of the kind
// kind at, in microseconds since the Unix epoch.
func (r *streamRun) leave(_ DeadlineKind, at ids.EpochMicros) {
	if next, ok := r.next.Get(); !ok || at < next {
		r.next = opt.Some(at)
	}
}

// leaveExpiry leaves the time at which an event that became visible at
// visibleAt expires, in a stream with the limits lim, when it has a
// max_age.
func (r *streamRun) leaveExpiry(lim commitrequest.StreamLimits, visibleAt ids.EpochMicros) {
	if maxAge, ok := lim.MaxAge.Get(); ok && visibleAt <= ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
		r.leave(DeadlineMaxAge, visibleAt.Add(maxAge))
	}
}

// diffValue is the write of a key: its value, or its deletion. A fresh key
// is a key that the entry adds, which no state has.
type diffValue struct {
	value []byte
	del   bool
	fresh bool
}

// point returns the value of key in the state. ok is false when the run does
// not have it.
func (k *kvStage) point(key []byte) (value []byte, ok bool) {
	id := kvcache.PointID(key)
	k.c.mu.Lock()
	if it := k.c.cache.Get(id); it != nil {
		v := it.Value()
		k.c.mu.Unlock()
		return v, true
	}
	l, found := k.loads.loaded[id]
	fresh := found && k.c.cache.Fresh(id, l.at, false)
	k.c.mu.Unlock()
	if fresh {
		return l.value, true
	}
	k.loads.wantPoint(key)
	k.missing = true
	return nil, false
}

// lookup returns the value of key after the changes of the run. found is
// false when the key has no value, and ok is false when the run does not
// have it.
func (k *kvStage) lookup(key []byte) (value []byte, found, ok bool) {
	if d, in := k.diff[string(key)]; in {
		return d.value, !d.del, true
	}
	for _, span := range k.truncated {
		if span.Contains(key) {
			return nil, false, true
		}
	}
	v, ok := k.point(key)
	return v, v != nil, ok
}

// load gives w the first keys of its range in the state, as many as the
// decisions of the request asked for. It returns false when the run does not
// have them.
func (k *kvStage) load(w *kvcache.Window) bool {
	if w.Loaded() || w.Truncated() {
		return true
	}
	n := k.loads.windowSize(w.ID())
	k.c.mu.Lock()
	it := k.c.cache.Get(w.ID())
	if it != nil && it.Holds(n) {
		base, complete := it.Entries(), it.Complete()
		k.c.mu.Unlock()
		w.Load(base, complete)
		return true
	}
	l, found := k.loads.loaded[w.ID()]
	usable := found && (l.complete || len(l.entries) >= n) && k.c.cache.Fresh(w.ID(), l.at, k.loads.isLoose(w.ID()))
	k.c.mu.Unlock()
	if usable {
		w.Load(l.entries, l.complete)
		return true
	}
	k.loads.wantWindow(w.Span(), n)
	k.missing = true
	return false
}

// first returns the first key of the range of w after the changes of the
// run. found is false when the range is empty, and ok is false when the run
// does not have it.
func (k *kvStage) first(w *kvcache.Window) (kv commitrequest.KeyValue, found, ok bool) {
	if !k.load(w) {
		return commitrequest.KeyValue{}, false, false
	}
	kv, found, holds := w.First()
	if !holds {
		k.loads.wantWindow(w.Span(), max(streamWindow, 2*len(w.Base())))
		k.missing = true
		return commitrequest.KeyValue{}, false, false
	}
	return kv, found, true
}

func compareEntry(e commitrequest.KeyValue, key []byte) int { return bytes.Compare(e.Key, key) }

// put and del write the value of key, or delete it, in the entry. A fresh
// key is one that no state has. A key that the run deleted before is not
// fresh: the state can have it, as the name of a scheduled event that the
// run canceled before it emitted another event with that name. del returns
// false when it only takes the write of a fresh key out of the entry.
func (k *kvStage) put(key, value []byte, fresh bool) {
	if d, ok := k.diff[string(key)]; ok && !d.fresh {
		fresh = false
	}
	k.diff[string(key)] = diffValue{value: value, fresh: fresh}
}

func (k *kvStage) del(key []byte) (staged bool) {
	if d, ok := k.diff[string(key)]; ok && d.fresh {
		delete(k.diff, string(key))
		return false
	}
	k.diff[string(key)] = diffValue{del: true}
	return true
}

// putConflict and delConflict are put and del of a key that a reader of the
// key conflicts with.
func (k *kvStage) putConflict(key, value []byte, fresh bool) {
	k.put(key, value, fresh)
	k.writes = append(k.writes, commitrequest.Point(key))
}

func (k *kvStage) delConflict(key []byte) (staged bool) {
	staged = k.del(key)
	k.writes = append(k.writes, commitrequest.Point(key))
	return staged
}

// unstage takes the writes of keys out of the entry.
func (k *kvStage) unstage(keys []string) {
	for _, key := range keys {
		delete(k.diff, key)
	}
}

// truncateRange deletes every key of span in the entry, before its writes
// of keys. It conflicts with a reader of a key of span.
func (k *kvStage) truncateRange(span keyspace.Span) {
	k.truncated = append(k.truncated, span)
	k.writes = append(k.writes, commitrequest.Range{Lower: span.Start, Upper: span.End})
}

// clearRange takes the writes of the keys of span out of the entry, and
// deletes every key of span.
func (k *kvStage) clearRange(span keyspace.Span) {
	for _, key := range slices.Sorted(maps.Keys(k.diff)) {
		if span.Contains([]byte(key)) {
			delete(k.diff, key)
		}
	}
	k.truncateRange(span)
}

// writesState reports whether the entry writes a key or deletes a range.
func (k *kvStage) writesState() bool { return len(k.diff) > 0 || len(k.truncated) > 0 }

// deletes reports whether the entry writes the deletion of key.
func (k *kvStage) deletes(key []byte) bool {
	d, in := k.diff[string(key)]
	return in && d.del
}

// overlay returns raw, the first keys of the range span in the state, as
// the entry changes them: with the keys that it deletes left out, and with
// the values that it writes. more is true when the range can have keys
// after raw, and the keys that the entry adds after the last key of raw
// are then left out.
func (k *kvStage) overlay(span keyspace.Span, raw []commitrequest.KeyValue, more bool) (entries []commitrequest.KeyValue) {
	if len(k.diff) == 0 && len(k.truncated) == 0 {
		return raw
	}
	var upper []byte
	if more && len(raw) > 0 {
		upper = append(bytes.Clone(raw[len(raw)-1].Key), 0)
	} else {
		upper = span.End
	}
	isTrunc := func(key []byte) bool {
		for _, sp := range k.truncated {
			if sp.Contains(key) {
				return true
			}
		}
		return false
	}
	for _, e := range raw {
		if d, in := k.diff[string(e.Key)]; in {
			if !d.del {
				entries = append(entries, commitrequest.KeyValue{Key: e.Key, Value: d.value})
			}
			continue
		}
		if !isTrunc(e.Key) {
			entries = append(entries, e)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(k.diff)) {
		d := k.diff[key]
		if d.del {
			continue
		}
		kb := []byte(key)
		if bytes.Compare(kb, span.Start) < 0 || bytes.Compare(kb, upper) >= 0 {
			continue
		}
		i, found := slices.BinarySearchFunc(entries, kb, compareEntry)
		if !found {
			entries = slices.Insert(entries, i, commitrequest.KeyValue{Key: kb, Value: d.value})
		}
	}
	return entries
}

// mutations returns the writes of the entry that k holds: the deletion of
// each truncated range, and then the write of each key in the order of the
// keys.
func (k *kvStage) mutations() []logentry.Mutation {
	var out []logentry.Mutation
	for _, span := range k.truncated {
		out = append(out, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
	}
	for _, key := range slices.Sorted(maps.Keys(k.diff)) {
		if d := k.diff[key]; d.del {
			out = append(out, logentry.TableDelete{Key: []byte(key)})
		} else {
			out = append(out, logentry.TablePut{Key: []byte(key), Value: d.value})
		}
	}
	return out
}

// commit records in cache the writes of the entry at lsn that k holds, and
// ranges, the other ranges of the state of the Streams that the entry
// writes: it drops each item in a range that the entry writes, and holds
// the value of each key that k writes. The caller holds the lock of the
// cache.
func (k *kvStage) commit(cache *kvcache.Cache, lsn logentry.LSN, ranges []commitrequest.Range) {
	for _, span := range k.truncated {
		ranges = append(ranges, commitrequest.Range{Lower: span.Start, Upper: span.End})
	}
	cache.Invalidate(lsn, ranges)
	written := slices.Sorted(maps.Keys(k.diff))
	cache.DropLoose(lsn, written, ranges)
	for _, key := range written {
		var v []byte
		if d := k.diff[key]; !d.del {
			v = d.value
			if v == nil {
				v = []byte{}
			}
		}
		cache.PutPoint([]byte(key), v, lsn)
	}
}

// noStreamRun is the run of a request with no StreamOps. It writes nothing.
var noStreamRun streamRun

// outboxStep is what the operations of EMIT ASYNC INTO of a request need of
// it: the LSN that its entry gets, and its tenant, the sender of the events
// of its OutboxEmits.
type outboxStep struct {
	next   logentry.LSN
	sender keyspace.Tenant
}

// prepare decides the operations ops at the leader time now, without
// changing the cache: it sets the new fence of fence first, so that the
// operations find the deliveries of the tenant given back, deletes the
// events that are too old in each stream that gets an event, runs the
// operations in their order, and removes the fence of fence last. It
// returns a nil run and no error when it does not have what it needs; the
// caller lets go of the token of serial, reads what loads wants, and decides
// the request again.
func (c *streamCache) prepare(ops []commitrequest.StreamOp, loads *streamLoads, now time.Time, fence fenceStep, ob outboxStep) (*streamRun, error) {
	if len(ops) == 0 && !fence.out.Writes() {
		return &noStreamRun, nil
	}
	if loads == nil {
		return nil, errors.New("a request that changes the fence of its tenant has no reads of the state of the Streams")
	}
	r, ok := c.newRun(loads, now)
	if !ok {
		return nil, nil
	}
	r.ob.next = ob.next
	if fence.out.Fenced {
		r.fenceTenant(fence.tenant)
		if r.kv.missing || r.err != nil {
			return r.result()
		}
	}
	for _, op := range ops {
		var id logentry.StreamID
		var lim commitrequest.StreamLimits
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			id, lim = op.Stream, op.Limits
		case commitrequest.OutboxDeliver:
			id, lim = logentry.StreamID(op.Group.Target), op.Limits
		default:
			continue
		}
		s := r.stream(id)
		if s.expiryDone {
			continue
		}
		s.expiryDone = true
		if maxAge, ok := lim.MaxAge.Get(); ok {
			if _, _, ok := r.expire(s, maxAge, -1); !ok {
				return r.result()
			}
		}
	}
	for _, op := range ops {
		var err error
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			err = r.emit(op)
		case commitrequest.StreamTruncate:
			r.truncate(op.Stream, op.Tenant, false)
		case commitrequest.TenantPurge:
			err = r.tenantPurge(op, purgedStreams(ops, op))
		case commitrequest.StreamPurgeTenant:
			if !defectOn(defectPurgeKeepsEvents) {
				r.truncate(op.Stream, keyspace.ForTenant(op.TenantTypeID, op.Tenant), defectOn(defectPurgeKeepsConsumerState))
			}
		case commitrequest.StreamExpire:
			if at, stays, _ := r.expire(r.stream(op.Stream), op.MaxAgeMicros, commitrequest.MaxExpiredEvents); stays && at <= ids.EpochMicros(math.MaxInt64).Sub(op.MaxAgeMicros) {
				r.leave(DeadlineMaxAge, at.Add(op.MaxAgeMicros))
			}
		case commitrequest.StreamPromote:
			r.promote(r.stream(op.Stream), commitrequest.MaxPromotedEvents)
		case commitrequest.StreamCancel:
			err = r.cancel(op)
		case commitrequest.StreamExtend:
			err = r.extend(op)
		case commitrequest.ConsumerDeliver:
			r.deliver(op)
		case commitrequest.ConsumerSettle:
			err = r.settle(op)
		case commitrequest.ConsumerExpire:
			r.expireConsumer(op)
		case commitrequest.ConsumerBackfill:
			r.backfill(op)
		case commitrequest.ConsumerRedrive:
			err = r.redrive(op)
		case commitrequest.ConsumerDeleteDLQ:
			r.deleteDLQ(op)
		case commitrequest.ConsumerSeek:
			err = r.seek(op)
		case commitrequest.ConsumerInsertDLQ:
			err = r.insertDLQ(op)
		case commitrequest.ScheduleFire:
			err = r.fire(op)
		case commitrequest.ScheduleLiquidate:
			err = r.liquidate(op)
		case commitrequest.OutboxEmit:
			err = r.outboxEmit(op, ob.sender)
		case commitrequest.OutboxDeliver:
			err = r.outboxDeliver(op)
		case commitrequest.OutboxAck:
			r.outboxAck(op)
		case commitrequest.OutboxRetireDedup:
			r.outboxRetireDedup(op)
		case commitrequest.OutboxClearPendingRetire:
			r.outboxClearPendingRetire(op)
		case commitrequest.OutboxDiscard:
			r.outboxDiscard(op)
		case commitrequest.OutboxDrop:
			r.outboxDrop(op)
		case commitrequest.OutboxRecordCutoff:
			r.outboxRecordCutoff(op)
		case commitrequest.OutboxSweep:
			r.outboxSweep()
		}
		if err != nil {
			return nil, err
		}
		if r.kv.missing || r.err != nil {
			return r.result()
		}
	}
	if fence.out.Unfenced {
		r.unfenceTenant(fence.tenant)
	}
	if r.kv.missing || r.err != nil {
		return r.result()
	}
	r.finish()
	return r.result()
}

// newRun returns a run on the state after the last entry at the leader time
// now, with the ConsumerSet of the catalog version that loads names. ok is
// false when the cache does not hold that set: loads then asks preload for
// it.
func (c *streamCache) newRun(loads *streamLoads, now time.Time) (*streamRun, bool) {
	set := c.cons.set
	if loads != nil && (set == nil || set.Catalog() != loads.catalog) {
		switch {
		case c.cons.source == nil:
			set = noConsumers{catalog: loads.catalog}
			c.cons.set = set
		case loads.set != nil && loads.set.Catalog() == loads.catalog:
			c.cons.adopt(loads.set)
			set = loads.set
		default:
			loads.set, loads.needSet = nil, true
			return nil, false
		}
	}
	if set == nil {
		set = noConsumers{}
	}
	at := now.Truncate(time.Microsecond)
	return &streamRun{
		c: c, kv: kvStage{c: c, loads: loads, diff: map[string]diffValue{}}, now: ids.EpochMicrosOf(at), at: at,
		str: runStreams{byID: map[logentry.StreamID]*runStream{}},
		con: runConsumers{set: set, cons: map[ids.ObjectID]*runConsumer{}},
	}, true
}

// prepareDetach decides a step of the drop of the Consumer id at the leader
// time now, as prepare decides operations. done is true when the step leaves
// no state of the Consumer to return.
func (c *streamCache) prepareDetach(id ids.ObjectID, loads *streamLoads, now time.Time, droppedStreams []ids.ObjectID) (run *streamRun, done bool, err error) {
	r, ok := c.newRun(loads, now)
	if !ok {
		return nil, false, nil
	}
	def, found := r.con.set.Consumer(id)
	if !found || slices.Contains(droppedStreams, def.Stream) {
		return r, true, nil
	}
	r.c.cons.sched(id).dropping = true
	done = r.detach(id)
	if r.kv.missing || r.err != nil {
		run, err := r.result()
		return run, false, err
	}
	r.finish()
	run, err = r.result()
	return run, done, err
}

// result returns r when it decided every operation, nil when it does not
// have what it needs, and the error of a state that breaks its rules.
func (r *streamRun) result() (*streamRun, error) {
	switch {
	case r.err != nil:
		return nil, r.err
	case r.kv.missing:
		return nil, nil
	}
	return r, nil
}

// mutations returns the writes of the entry: the deletion of the range of
// each truncated tenant, the write of each key in the order of the keys,
// and then, for each stream, its events and the positions that it deletes.
func (r *streamRun) mutations() []logentry.Mutation {
	if len(r.str.streams) == 0 && !r.kv.writesState() {
		return nil
	}
	out := r.kv.mutations()
	for _, s := range r.str.streams {
		if s.shardDirty {
			out = append(out, logentry.TablePut{Key: streamkey.StreamShardStatsKey(s.id), Value: streamkey.EncodeStreamShardStats(s.shard)})
		}
	}
	for _, s := range r.str.streams {
		if len(s.events) > 0 {
			out = append(out, logentry.StreamAppend{Stream: s.id, Position: s.firstPos, Events: s.events})
		}
		if len(s.deleted) > 0 {
			out = append(out, logentry.StreamDelete{Stream: s.id, Ranges: positionRanges(s.deleted)})
		}
	}
	return out
}

// transitionOnly reports whether req does nothing but the changes over time
// of the Streams, the Consumers, and the Schedules: StreamExpire,
// StreamPromote, ConsumerDeliver, ConsumerExpire, ConsumerBackfill, and
// ScheduleFire, or an operation of EMIT ASYNC INTO that runs alone. Its
// entry is empty when nothing changes, and then it makes no entry.
func transitionOnly(req commitrequest.Request) bool {
	if len(req.StreamOps) == 0 || len(req.Mutations) > 0 || len(req.Marks) > 0 || len(req.BitmapEdits) > 0 ||
		req.Finalize != nil || req.ChangesCatalog {
		return false
	}
	for _, op := range req.StreamOps {
		if outboxAlone(op) {
			continue
		}
		switch op.(type) {
		case commitrequest.StreamExpire, commitrequest.StreamPromote,
			commitrequest.ConsumerDeliver, commitrequest.ConsumerExpire, commitrequest.ConsumerBackfill,
			commitrequest.ScheduleFire:
		default:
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
// item that a mutation of mutations writes and each item in a range that
// the run r truncated, and then holds the state that r wrote.
func (c *streamCache) commit(lsn logentry.LSN, mutations []logentry.Mutation, r *streamRun) {
	if r.str.dropped {
		testport.Scene(sceneDropOldest)
	}
	if r.str.expired {
		testport.Scene(sceneMaxAgeExpired)
	}
	for _, s := range r.str.streams {
		if s.emitted > 0 {
			c.cons.metrics.StreamEmitted(s.id, s.emitted)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(r.skipped)) {
		c.cons.metrics.ScheduleSkipped(id, r.skipped[id])
	}
	if r.ob.delivered > 0 {
		c.cons.metrics.OutboxDelivered(r.ob.delivered)
	}
	if r.ob.discarded > 0 {
		c.cons.metrics.OutboxDiscarded(r.ob.cause, r.ob.discarded)
	}
	if len(r.str.streams) == 0 && !r.kv.writesState() && !slices.ContainsFunc(mutations, touchesStreams) {
		c.applyConsumers(r)
		return
	}
	c.mu.Lock()
	r.kv.commit(c.cache, lsn, writtenRanges(mutations))
	for _, s := range r.str.streams {
		for _, t := range s.tenants {
			if t.statsDirty {
				var v []byte
				if t.has {
					v = streamkey.EncodeStreamTenantStats(t.stats)
				}
				c.cache.PutPoint(t.statsKey, v, lsn)
			}
			for _, w := range t.windows {
				if w != nil {
					c.cache.Replay(w, lsn)
				}
			}
		}
		if s.shardDirty {
			key := streamkey.StreamShardStatsKey(s.id)
			c.cache.PutPoint(key, streamkey.EncodeStreamShardStats(s.shard), lsn)
		}
		if len(s.events) > 0 {
			key := streamkey.StreamEndKey(s.id)
			c.cache.PutPoint(key, streamEndValue(s.end), lsn)
		}
		c.cache.Replay(s.ages, lsn)
		c.cache.Replay(s.scheds, lsn)
	}
	for _, rc := range r.con.consList {
		for _, t := range rc.tenants {
			for _, w := range t.windows {
				if w != nil {
					c.cache.Replay(w, lsn)
				}
			}
		}
		c.cache.Replay(rc.dlqAge, lsn)
	}
	c.mu.Unlock()
	c.applyConsumers(r)
}

// writtenRanges returns the ranges of the state of the Streams that the
// mutations write.
func writtenRanges(mutations []logentry.Mutation) []commitrequest.Range {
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
			ranges = append(ranges, commitrequest.Point(streamkey.StreamEndKey(m.Stream)))
		case logentry.StreamDelete:
			ranges = append(ranges, commitrequest.Point(streamkey.StreamEndKey(m.Stream)))
		}
	}
	return ranges
}
