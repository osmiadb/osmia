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
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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
// LSN at: the value of a key, which holds no value when the key does not
// exist, or the first keys of a range.
type loadedStream struct {
	value    opt.Val[[]byte]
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
			switch value, found := l.value.Get(); {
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

	str runStreams
	con runConsumers
	ob  runOutbox

	// sched is what the operation of the run left for the transitions over
	// time.
	sched TransitionSchedule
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
// When the run needs a key or a range that it does not have, its reads
// return Missing and record what to read in loads.
type kvStage struct {
	c     *streamCache
	loads *streamLoads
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

// TransitionSchedule is what the operation of a run left for the
// transitions over time: More is true when it left work that a next request
// of the same operation does now, and NextDue is the earliest deadline that
// it left, in microseconds since the Unix epoch.
type TransitionSchedule struct {
	More    bool
	NextDue opt.Val[ids.EpochMicros]
}

// leave records that the operation of the run left a deadline of the kind
// kind at, in microseconds since the Unix epoch.
func (r *streamRun) leave(_ DeadlineKind, at ids.EpochMicros) {
	if next, ok := r.sched.NextDue.Get(); !ok || at < next {
		r.sched.NextDue = opt.Some(at)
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

// point returns the value of key in the state, which holds no value when the
// key does not exist, or Missing when the run does not have it.
func (k *kvStage) point(key []byte) Step[opt.Val[[]byte]] {
	id := kvcache.PointID(key)
	k.c.mu.Lock()
	if it := k.c.cache.Get(id); it != nil {
		v := it.Value()
		k.c.mu.Unlock()
		return Ready(v)
	}
	l, found := k.loads.loaded[id]
	fresh := found && k.c.cache.Fresh(id, l.at, false)
	k.c.mu.Unlock()
	if fresh {
		return Ready(l.value)
	}
	k.loads.wantPoint(key)
	return Missing[opt.Val[[]byte]]()
}

// lookup returns the value of key after the changes of the run, which holds
// no value when the key does not exist, or Missing when the run does not
// have it.
func (k *kvStage) lookup(key []byte) Step[opt.Val[[]byte]] {
	if d, in := k.diff[string(key)]; in {
		if d.del {
			return Ready(opt.None[[]byte]())
		}
		return Ready(opt.Some(d.value))
	}
	for _, span := range k.truncated {
		if span.Contains(key) {
			return Ready(opt.None[[]byte]())
		}
	}
	return k.point(key)
}

// load gives w the first keys of its range in the state, as many as the
// decisions of the request asked for. It returns Missing when the run does
// not have them.
func (k *kvStage) load(w *kvcache.Window) Step[struct{}] {
	if w.Loaded() || w.Truncated() {
		return Ready(struct{}{})
	}
	n := k.loads.windowSize(w.ID())
	k.c.mu.Lock()
	it := k.c.cache.Get(w.ID())
	if it != nil && it.Holds(n) {
		base, complete := it.Entries(), it.Complete()
		k.c.mu.Unlock()
		w.Load(base, complete)
		return Ready(struct{}{})
	}
	l, found := k.loads.loaded[w.ID()]
	usable := found && (l.complete || len(l.entries) >= n) && k.c.cache.Fresh(w.ID(), l.at, k.loads.isLoose(w.ID()))
	k.c.mu.Unlock()
	if usable {
		w.Load(l.entries, l.complete)
		return Ready(struct{}{})
	}
	k.loads.wantWindow(w.Span(), n)
	return Missing[struct{}]()
}

// first returns the first key of the range of w after the changes of the
// run, which holds no value when the range is empty, or Missing when the run
// does not have it.
func (k *kvStage) first(w *kvcache.Window) Step[opt.Val[commitrequest.KeyValue]] {
	if _, ab, ok := k.load(w).Unwrap(); !ok {
		return ab.Into[opt.Val[commitrequest.KeyValue]]()
	}
	kv, found, holds := w.First()
	if !holds {
		k.loads.wantWindow(w.Span(), max(streamWindow, 2*len(w.Base())))
		return Missing[opt.Val[commitrequest.KeyValue]]()
	}
	if !found {
		return Ready(opt.None[commitrequest.KeyValue]())
	}
	return Ready(opt.Some(kv))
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

// commit returns what the entry at lsn changes in the cache: ranges, the
// other ranges of the state of the Streams that the entry writes, then the
// ranges that k truncated, and the value of each key that k writes, in the
// order of the keys. It appends to a copy of ranges, so the spare capacity
// of the slice of the caller keeps what it held.
func (k *kvStage) commit(lsn logentry.LSN, ranges []commitrequest.Range) kvcache.Commit {
	ranges = ranges[:len(ranges):len(ranges)]
	for _, span := range k.truncated {
		ranges = append(ranges, commitrequest.Range{Lower: span.Start, Upper: span.End})
	}
	e := kvcache.Commit{LSN: lsn, Ranges: ranges}
	for _, key := range slices.Sorted(maps.Keys(k.diff)) {
		v := opt.None[[]byte]()
		if d := k.diff[key]; !d.del {
			v = opt.Some(d.value)
		}
		e.Points = append(e.Points, kvcache.Point{Key: []byte(key), Value: v})
	}
	return e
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
		if _, ab, ok := r.fenceTenant(fence.tenant).Unwrap(); !ok {
			return nil, ab.Err()
		}
	}
	var expiryG PreloadGather
	for _, op := range ops {
		lim, ok := op.PreEmitExpiry()
		id, named := op.StreamID()
		if !ok || !named {
			continue
		}
		s := r.stream(id)
		if s.expiryDone {
			continue
		}
		s.expiryDone = true
		if maxAge, ok := lim.MaxAge.Get(); ok {
			if _, ab, ok := Gather(&expiryG, r.expire(s, maxAge, -1)); !ok && ab.IsFault() {
				return nil, ab.Err()
			}
		}
	}
	if _, ab, ok := expiryG.Done().Unwrap(); !ok {
		return nil, ab.Err()
	}
	var opG PreloadGather
	var tainted []logentry.StreamID
	run := opRun{r: r, ops: ops, sender: ob.sender}
	for _, op := range ops {
		id, named := op.StreamID()
		if named && slices.Contains(tainted, id) {
			continue
		}
		if !named && len(tainted) > 0 {
			continue
		}
		run.step = Missing[struct{}]()
		if err := op.AcceptStreamOp(&run); err != nil {
			return nil, err
		}
		if _, ab, ok := run.step.Unwrap(); !ok {
			if ab.IsFault() {
				// Return corruption and internal faults immediately so a
				// preload miss never masks them. Defer user errors behind
				// an earlier miss so operations report errors in order.
				if _, isUser := errors.AsType[*dberr.Error](ab.Err()); !isUser || len(tainted) == 0 {
					return nil, ab.Err()
				}
				tainted = append(tainted, id)
				continue
			}
			_, _, _ = Gather(&opG, run.step)
			if !named {
				return nil, nil
			}
			tainted = append(tainted, id)
		}
	}
	if _, ab, ok := opG.Done().Unwrap(); !ok {
		return nil, ab.Err()
	}
	if fence.out.Unfenced {
		if _, ab, ok := r.unfenceTenant(fence.tenant).Unwrap(); !ok {
			return nil, ab.Err()
		}
	}
	if _, ab, ok := r.finish().Unwrap(); !ok {
		return nil, ab.Err()
	}
	return r, nil
}

// opRun decides each operation of the request ops in the run r. sender is
// the tenant of the request, the sender of the events of its OutboxEmits.
// step carries the Step outcome of the single visited operation back to
// prepare.
type opRun struct {
	r      *streamRun
	ops    []commitrequest.StreamOp
	sender keyspace.Tenant
	step   Step[struct{}]
}

func (o *opRun) set(s Step[struct{}]) error {
	o.step = s
	return nil
}

func (o *opRun) VisitStreamEmit(op commitrequest.StreamEmit) error { return o.set(o.r.emit(op)) }

func (o *opRun) VisitStreamTruncate(op commitrequest.StreamTruncate) error {
	return o.set(o.r.truncate(op.Stream, op.Tenant, false))
}

func (o *opRun) VisitStreamPurgeTenant(op commitrequest.StreamPurgeTenant) error {
	if !defectOn(defectPurgeKeepsEvents) {
		return o.set(o.r.truncate(op.Stream, keyspace.ForTenant(op.TenantTypeID, op.Tenant), defectOn(defectPurgeKeepsConsumerState)))
	}
	return o.set(Ready(struct{}{}))
}

func (o *opRun) VisitStreamExpire(op commitrequest.StreamExpire) error {
	stay, ab, ok := o.r.expire(o.r.stream(op.Stream), op.MaxAgeMicros, commitrequest.MaxExpiredEvents).Unwrap()
	if !ok {
		return o.set(ab.Into[struct{}]())
	}
	if at, stays := stay.Get(); stays && at <= ids.EpochMicros(math.MaxInt64).Sub(op.MaxAgeMicros) {
		o.r.leave(DeadlineMaxAge, at.Add(op.MaxAgeMicros))
	}
	return o.set(Ready(struct{}{}))
}

func (o *opRun) VisitStreamPromote(op commitrequest.StreamPromote) error {
	return o.set(o.r.promote(o.r.stream(op.Stream), commitrequest.MaxPromotedEvents))
}

func (o *opRun) VisitStreamCancel(op commitrequest.StreamCancel) error {
	return o.set(o.r.cancel(op))
}
func (o *opRun) VisitStreamExtend(op commitrequest.StreamExtend) error {
	return o.set(o.r.extend(op))
}

func (o *opRun) VisitConsumerDeliver(op commitrequest.ConsumerDeliver) error {
	return o.set(o.r.deliver(op))
}

func (o *opRun) VisitConsumerSettle(op commitrequest.ConsumerSettle) error {
	return o.set(o.r.settle(op))
}

func (o *opRun) VisitConsumerExpire(op commitrequest.ConsumerExpire) error {
	return o.set(o.r.expireConsumer(op))
}

func (o *opRun) VisitConsumerBackfill(op commitrequest.ConsumerBackfill) error {
	return o.set(o.r.backfill(op))
}

func (o *opRun) VisitConsumerRedrive(op commitrequest.ConsumerRedrive) error {
	return o.set(o.r.redrive(op))
}

func (o *opRun) VisitConsumerDeleteDLQ(op commitrequest.ConsumerDeleteDLQ) error {
	return o.set(o.r.deleteDLQ(op))
}

func (o *opRun) VisitConsumerSeek(op commitrequest.ConsumerSeek) error { return o.set(o.r.seek(op)) }

func (o *opRun) VisitConsumerInsertDLQ(op commitrequest.ConsumerInsertDLQ) error {
	return o.set(o.r.insertDLQ(op))
}

func (o *opRun) VisitScheduleFire(op commitrequest.ScheduleFire) error { return o.set(o.r.fire(op)) }

func (o *opRun) VisitScheduleLiquidate(op commitrequest.ScheduleLiquidate) error {
	return o.set(o.r.liquidate(op))
}

func (o *opRun) VisitOutboxEmit(op commitrequest.OutboxEmit) error {
	return o.set(o.r.outboxEmit(op, o.sender))
}

func (o *opRun) VisitOutboxDeliver(op commitrequest.OutboxDeliver) error {
	return o.set(o.r.outboxDeliver(op))
}

func (o *opRun) VisitOutboxAck(op commitrequest.OutboxAck) error {
	return o.set(o.r.outboxAck(op))
}

func (o *opRun) VisitOutboxRetireDedup(op commitrequest.OutboxRetireDedup) error {
	return o.set(o.r.outboxRetireDedup(op))
}

func (o *opRun) VisitOutboxClearPendingRetire(op commitrequest.OutboxClearPendingRetire) error {
	return o.set(o.r.outboxClearPendingRetire(op))
}

func (o *opRun) VisitOutboxDiscard(op commitrequest.OutboxDiscard) error {
	return o.set(o.r.outboxDiscard(op))
}

func (o *opRun) VisitOutboxDrop(op commitrequest.OutboxDrop) error {
	return o.set(o.r.outboxDrop(op))
}

func (o *opRun) VisitOutboxRecordCutoff(op commitrequest.OutboxRecordCutoff) error {
	return o.set(o.r.outboxRecordCutoff(op))
}

func (o *opRun) VisitOutboxSweep(commitrequest.OutboxSweep) error {
	return o.set(o.r.outboxSweep())
}

func (o *opRun) VisitTenantPurge(op commitrequest.TenantPurge) error {
	return o.set(o.r.tenantPurge(op, purgedStreams(o.ops, op)))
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
	done, ab, ok := r.detach(id).Unwrap()
	if !ok {
		return nil, false, ab.Err()
	}
	if _, ab, ok := r.finish().Unwrap(); !ok {
		return nil, false, ab.Err()
	}
	return r, done, nil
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
		if !op.IsTransitionOnly() {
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
	written := writtenRanges(mutations)
	if len(r.str.streams) == 0 && !r.kv.writesState() && len(written) == 0 {
		c.applyConsumers(r)
		return
	}
	e := r.kv.commit(lsn, written)
	for _, s := range r.str.streams {
		for _, t := range s.tenants {
			if t.statsDirty {
				v := opt.None[[]byte]()
				if t.has {
					v = opt.Some(streamkey.EncodeStreamTenantStats(t.stats))
				}
				e.Points = append(e.Points, kvcache.Point{Key: t.statsKey, Value: v})
			}
			for _, w := range t.windows {
				if w != nil {
					e.Windows = append(e.Windows, w)
				}
			}
		}
		if s.shardDirty {
			e.Points = append(e.Points, kvcache.Point{Key: streamkey.StreamShardStatsKey(s.id), Value: opt.Some(streamkey.EncodeStreamShardStats(s.shard))})
		}
		if len(s.events) > 0 {
			e.Points = append(e.Points, kvcache.Point{Key: streamkey.StreamEndKey(s.id), Value: opt.Some(streamEndValue(s.end))})
		}
		e.Windows = append(e.Windows, s.ages, s.scheds)
	}
	for _, rc := range r.con.consList {
		for _, t := range rc.tenants {
			for _, w := range t.windows {
				if w != nil {
					e.Windows = append(e.Windows, w)
				}
			}
		}
		e.Windows = append(e.Windows, rc.dlqAge)
	}
	c.mu.Lock()
	c.cache.ApplyCommit(e)
	c.mu.Unlock()
	c.applyConsumers(r)
}

// writtenRanges returns the ranges of the state of the Streams that the
// mutations write, in the order of the mutations.
func writtenRanges(mutations []logentry.Mutation) []commitrequest.Range {
	w := &streamWrites{}
	for _, m := range mutations {
		m.AcceptMutation(w)
	}
	return w.ranges
}

// streamWrites collects the ranges of the state of the Streams that the
// mutations that it visits write: the key of a write of a key of the kinds
// of streamKinds, a deletion of a range that overlaps such kinds, and the
// end of a stream of the Stream layer that a mutation of the stream changes.
type streamWrites struct{ ranges []commitrequest.Range }

func (w *streamWrites) VisitTablePut(m logentry.TablePut)       { w.key(m.Key) }
func (w *streamWrites) VisitTableDelete(m logentry.TableDelete) { w.key(m.Key) }

func (w *streamWrites) VisitTableDeleteRange(m logentry.TableDeleteRange) {
	for _, k := range streamKinds {
		if bytes.Compare(m.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), m.Upper) < 0 {
			w.ranges = append(w.ranges, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
			return
		}
	}
}

func (w *streamWrites) VisitStreamAppend(m logentry.StreamAppend) {
	w.ranges = append(w.ranges, commitrequest.Point(streamkey.StreamEndKey(m.Stream)))
}

func (w *streamWrites) VisitStreamDelete(m logentry.StreamDelete) {
	w.ranges = append(w.ranges, commitrequest.Point(streamkey.StreamEndKey(m.Stream)))
}

func (w *streamWrites) key(key []byte) {
	if k, ok := keys.KindOf(key); ok && slices.Contains(streamKinds, k) {
		w.ranges = append(w.ranges, commitrequest.Point(key))
	}
}
