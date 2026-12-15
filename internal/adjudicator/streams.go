package adjudicator

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
	"sync"
	"time"
	"unsafe"
	"uuid"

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
// events of the tenant, and with defectPurgeKeepsConsumerState, it keeps the
// state of each Consumer for the tenant. With defectVisibleEarly, a StreamPromote makes each
// scheduled event visible, also before its visible_at. With
// defectCancelMakesVisible, a CANCEL makes its scheduled event visible in
// place of deleting it. With defectCancelAfterVisible, a CANCEL whose
// receipt names no scheduled event succeeds and changes nothing. With
// defectNameNotHeld, a scheduled event writes no key of its name.
const (
	defectSeqNotMonotonic         = "stream_seq_not_monotonic"
	defectIgnoresMaxSize          = "stream_ignores_max_size"
	defectPurgeKeepsEvents        = "purge_keeps_stream_events"
	defectPurgeKeepsConsumerState = "purge_keeps_consumer_state"
	defectVisibleEarly            = "stream_visible_early"
	defectCancelMakesVisible      = "cancel_makes_event_visible"
	defectCancelAfterVisible      = "cancel_after_visible"
	defectNameNotHeld             = "stream_name_not_held"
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
	mu         sync.Mutex
	items      map[string]*streamItem
	head       *streamItem // most recently used
	tail       *streamItem // least recently used
	bytes      int64
	maxBytes   int64
	floor      logentry.LSN
	looseFloor logentry.LSN
	// loose holds the windows of ranges that no run replays: the steps of
	// the walks over the tenants. A commit drops each that a key it writes
	// falls in.
	loose map[string]*streamItem
	// cons holds the Consumers of the shard. Only the holder of the token
	// of serial uses it.
	cons consumers
	// newID gives the event IDs of the ticks of the automatic firing of the
	// Schedules: UUIDs of version 7 of the leader clock.
	newID func() uuid.UUID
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
	loose    bool
	prev     *streamItem
	next     *streamItem
}

func newStreamCache(floor logentry.LSN, maxBytes int64) streamCache {
	return streamCache{items: map[string]*streamItem{}, maxBytes: maxBytes, floor: floor, looseFloor: floor, loose: map[string]*streamItem{}}
}

// pointID and windowID return the IDs of the item of a key and of a range.
func pointID(key []byte) string { return "p" + string(key) }
func windowID(span keyspace.Span) string {
	return "w" + string(binary.AppendUvarint(nil, uint64(len(span.Start)))) + string(span.Start) + string(span.End)
}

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
	delete(c.loose, it.id)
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
		delete(c.loose, old.id)
		c.bytes -= old.size
	}
	it.size = it.sizeOf()
	if it.size > c.maxBytes {
		c.floor = max(c.floor, it.lsn)
		return
	}
	c.items[it.id] = it
	if it.loose {
		c.loose[it.id] = it
	}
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
	id := pointID(key)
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
	id := windowID(span)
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

// tenantOf returns the Tenant of a tenant type ID and a tenant ID that a
// request gives.
func tenantOf(has bool, typeID uint64, id string) keyspace.Tenant {
	if has {
		return keyspace.ForTenant(typeID, id)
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

// streamKinds are the kinds of the keys of the state of the Streams that the
// Adjudicator keeps.
var streamKinds = []keys.Kind{keys.StreamEvent, keys.StreamMeta, keys.StreamEnd, keys.ConsumerState, keys.ScheduleState}

// touchesStreams reports whether m writes the state of the Streams that the
// Adjudicator keeps: a key of the kinds of streamKinds, or a stream of the
// Stream layer.
func touchesStreams(m logentry.Mutation) bool {
	streamKind := func(key []byte) bool {
		k, ok := keys.KindOf(key)
		return ok && slices.Contains(streamKinds, k)
	}
	switch m := m.(type) {
	case logentry.TablePut:
		return streamKind(m.Key)
	case logentry.TableDelete:
		return streamKind(m.Key)
	case logentry.TableDeleteRange:
		for _, k := range streamKinds {
			if bytes.Compare(m.Lower, k.End()) < 0 && bytes.Compare(k.Tag(), m.Upper) < 0 {
				return true
			}
		}
	case logentry.StreamAppend, logentry.StreamDelete:
		return true
	}
	return false
}

// opStream returns the Stream of the operation op.
func opStream(op commitrequest.StreamOp) logentry.StreamID {
	switch op := op.(type) {
	case commitrequest.StreamEmit:
		return op.Stream
	case commitrequest.StreamTruncate:
		return op.Stream
	case commitrequest.StreamPurgeTenant:
		return op.Stream
	case commitrequest.StreamExpire:
		return op.Stream
	case commitrequest.StreamPromote:
		return op.Stream
	case commitrequest.StreamCancel:
		return op.Stream
	case commitrequest.StreamExtend:
		return op.Stream
	case commitrequest.ConsumerDeliver:
		return op.Stream
	case commitrequest.ConsumerSettle:
		return op.Stream
	case commitrequest.ConsumerExpire:
		return op.Stream
	case commitrequest.ConsumerBackfill:
		return op.Stream
	case commitrequest.ConsumerRedrive:
		return op.Stream
	case commitrequest.ConsumerDeleteDLQ:
		return op.Stream
	case commitrequest.ConsumerSeek:
		return op.Stream
	case commitrequest.ConsumerInsertDLQ:
		return op.Stream
	case commitrequest.ScheduleFire:
		return logentry.StreamID(op.Schedule)
	case commitrequest.ScheduleLiquidate:
		return logentry.StreamID(op.Schedule)
	}
	return 0
}

// consumerOp returns the Consumer of an operation that runs alone in its
// request: ConsumerDeliver, ConsumerExpire, ConsumerBackfill, and the
// Schedule of ScheduleFire.
func consumerOp(op commitrequest.StreamOp) (uint64, bool) {
	switch op := op.(type) {
	case commitrequest.ConsumerDeliver:
		return op.Consumer, true
	case commitrequest.ConsumerExpire:
		return op.Consumer, true
	case commitrequest.ConsumerBackfill:
		return op.Consumer, true
	case commitrequest.ScheduleFire:
		return op.Schedule, true
	}
	return 0, false
}

// referencedStreams returns the Streams that req references, in increasing
// order: the Stream of each operation of its StreamOps, and the Stream of
// each of its reads that begins in the keys of the events of a Stream.
func referencedStreams(req commitrequest.Request) []logentry.StreamID {
	var out []logentry.StreamID
	for _, op := range req.StreamOps {
		if id := opStream(op); id != 0 {
			out = append(out, id)
		}
	}
	for _, r := range req.Reads {
		if kind, id, ok := keyspace.GroupID(r.Lower); ok && kind == keys.StreamEvent && id != 0 {
			out = append(out, logentry.StreamID(id))
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// checkStreamOps fails when a request has StreamOps that the Adjudicator
// cannot decide, or references the Streams that streams names while the
// Adjudicator has no reader of the state that it does not hold: an
// operation names no stream, an event is too large to count, an event or a
// tenant has a tenant ID that a key cannot hold, two events of one stream
// have different limits, a limit is not more than 0, an event has a name
// with no Schedule or an empty name, a Schedule has a kind with no meaning,
// or a mutation of the request also writes the state of the Streams.
func checkStreamOps(req commitrequest.Request, streams []logentry.StreamID, readPoint commitrequest.ReadChunk, readRange commitrequest.ReadRange) error {
	if len(streams) > 0 && (readPoint == nil || readRange == nil) {
		return fmt.Errorf("commit request references %d streams, but the Adjudicator has no ReadChunk or ReadRange reader", len(streams))
	}
	if len(req.StreamOps) == 0 {
		return nil
	}
	liquidations := !slices.ContainsFunc(req.StreamOps, func(op commitrequest.StreamOp) bool {
		_, ok := op.(commitrequest.ScheduleLiquidate)
		return !ok
	})
	for i, m := range req.Mutations {
		if touchesStreams(m) && (!liquidations || !req.ChangesCatalog) {
			return fmt.Errorf("commit request has %d stream operations, and its mutation %d writes the state of the streams too", len(req.StreamOps), i)
		}
	}
	type limitsOf struct {
		stream logentry.StreamID
		limits commitrequest.StreamLimits
	}
	var seen []limitsOf
	for i, op := range req.StreamOps {
		stream, tenant := opStream(op), keyspace.NoTenant()
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			tenant = tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
			if err := checkEmit(op); err != nil {
				return fmt.Errorf("stream operation %d of %d emits to stream %d, %w", i, len(req.StreamOps), stream, err)
			}
			j := slices.IndexFunc(seen, func(s limitsOf) bool { return s.stream == stream })
			switch {
			case j < 0:
				seen = append(seen, limitsOf{stream, op.Limits})
			case seen[j].limits != op.Limits:
				return fmt.Errorf("stream operation %d of %d emits to stream %d with limits that differ from those of an earlier emit to it", i, len(req.StreamOps), stream)
			}
		case commitrequest.StreamTruncate:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.StreamPurgeTenant:
			tenant = keyspace.ForTenant(op.TenantTypeID, op.Tenant)
		case commitrequest.StreamExpire:
			if op.MaxAgeMicros <= 0 {
				return fmt.Errorf("stream operation %d of %d expires the events of stream %d with a max_age that is not more than 0", i, len(req.StreamOps), stream)
			}
		case commitrequest.StreamPromote:
		case commitrequest.StreamCancel:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.StreamExtend:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.ConsumerDeliver:
			if op.Max <= 0 || op.Max > commitrequest.MaxDeliveredEvents {
				return fmt.Errorf("stream operation %d of %d delivers %d events, and a delivery takes 1 to %d", i, len(req.StreamOps), op.Max, commitrequest.MaxDeliveredEvents)
			}
			if op.HasTenant {
				tenant = keyspace.ForTenant(op.TenantTypeID, op.Tenant)
			}
		case commitrequest.ConsumerSettle:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			if op.Action < commitrequest.SettleAck || op.Action > commitrequest.SettleDefer {
				return fmt.Errorf("stream operation %d of %d settles with the action %d, which has no meaning", i, len(req.StreamOps), op.Action)
			}
			delayed := op.Action == commitrequest.SettleNak || op.Action == commitrequest.SettleDefer
			if op.HasDelay && (!delayed || op.DelayMicros < 0 || op.DelayMicros > commitrequest.MaxNakDelayMicros) {
				return fmt.Errorf("stream operation %d of %d settles with a delay that a NAK or a DEFER cannot have", i, len(req.StreamOps))
			}
			if op.Action == commitrequest.SettleDefer && !op.HasDelay {
				return fmt.Errorf("stream operation %d of %d defers with no delay", i, len(req.StreamOps))
			}
		case commitrequest.ConsumerExpire, commitrequest.ConsumerBackfill:
		case commitrequest.ConsumerRedrive:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.ConsumerDeleteDLQ:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
		case commitrequest.ConsumerSeek:
			tenant = tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			if op.To < commitrequest.SeekEarliest || op.To > commitrequest.SeekSeq {
				return fmt.Errorf("stream operation %d of %d seeks to the place %d, which has no meaning", i, len(req.StreamOps), op.To)
			}
		case commitrequest.ConsumerInsertDLQ:
			tenant = tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
			switch {
			case op.Reason < keyspace.DeadLetterMaxDeliver || op.Reason > keyspace.DeadLetterMaxDefer:
				return fmt.Errorf("stream operation %d of %d puts an event in a DLQ with the reason %d, which has no meaning", i, len(req.StreamOps), op.Reason)
			case op.Event.Size() > math.MaxUint32:
				return fmt.Errorf("stream operation %d of %d puts an event of %d bytes in a DLQ, more than %d", i, len(req.StreamOps), op.Event.Size(), uint64(math.MaxUint32))
			}
		case commitrequest.ScheduleFire:
		case commitrequest.ScheduleLiquidate:
			if !req.ChangesCatalog {
				return fmt.Errorf("stream operation %d of %d counts the skipped times of a schedule in a request that does not change the catalog", i, len(req.StreamOps))
			}
		default:
			return fmt.Errorf("stream operation %d of %d has the type %T, and the operations are the types StreamEmit, StreamTruncate, StreamPurgeTenant, StreamExpire, StreamPromote, StreamCancel, StreamExtend, ConsumerDeliver, ConsumerSettle, ConsumerExpire, ConsumerBackfill, ConsumerRedrive, ConsumerDeleteDLQ, ConsumerSeek, ConsumerInsertDLQ, ScheduleFire, and ScheduleLiquidate", i, len(req.StreamOps), op)
		}
		if _, alone := consumerOp(op); alone && (len(req.StreamOps) > 1 || len(req.Mutations) > 0 || len(req.Marks) > 0) {
			return fmt.Errorf("stream operation %d of %d is a %T, which runs alone in its request", i, len(req.StreamOps), op)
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

// checkEmit fails when the StreamEmit e cannot be decided.
func checkEmit(e commitrequest.StreamEmit) error {
	l, s := e.Limits, e.Schedule
	switch {
	case (l.HasMaxAge && l.MaxAgeMicros <= 0) || (l.HasMaxSize && l.MaxSize == 0) || (l.HasMaxSizePerTenant && l.MaxSizePerTenant == 0):
		return errors.New("which has a limit that is not more than 0")
	case l.IsQueue && (l.HasMaxAge || l.DropOldest):
		return errors.New("which is a queue with max_age or DROP_OLDEST")
	case l.IsSchedule && !l.IsQueue:
		return errors.New("which is a schedule and not a queue")
	case l.IsSchedule != e.Event.HasTick:
		return fmt.Errorf("an event that is a tick: %v, to a stream that is a schedule: %v", e.Event.HasTick, l.IsSchedule)
	case e.TickAtCommit && !e.Event.HasTick:
		return errors.New("an event that takes the commit time as its scheduled time, and is no tick")
	case l.IsSchedule && (e.Event.HasTenant || e.Event.HasOrderingKey || e.Event.HasName || len(e.Event.Headers) > 0 || len(e.Event.Payload) > 0 || s.Kind != commitrequest.ScheduleNone):
		return errors.New("a tick with a tenant, an ordering key, a name, headers, columns, or a schedule")
	case e.Event.Size() > math.MaxUint32:
		return fmt.Errorf("an event of %d bytes, more than %d", e.Event.Size(), uint64(math.MaxUint32))
	case s.Kind > commitrequest.ScheduleAfter:
		return fmt.Errorf("an event with a schedule of the kind %d, which has no meaning", s.Kind)
	case e.Event.HasName && s.Kind == commitrequest.ScheduleNone:
		return errors.New("an event with a name and no schedule")
	case e.Event.HasName && e.Event.Name == "":
		return errors.New("an event with an empty name")
	case s.IgnoreConflict && !e.Event.HasName:
		return errors.New("an event that ignores a conflict of names and has no name")
	}
	return nil
}

// initialWants returns what the decision of the request req, which
// references the Streams streams, needs at first: the next scheduled events
// of each Stream, the counts and the end of each stream of an operation, the
// counts of each tenant, the oldest visible events where a limit can delete
// them, and the scheduled events that a name or a CANCEL names.
func initialWants(req commitrequest.Request, streams []logentry.StreamID) *streamLoads {
	if dropped, _ := droppedConsumers(req.Mutations); len(streams) == 0 && len(dropped) == 0 {
		return nil
	}
	l := newStreamLoads()
	l.streams = streams
	for _, id := range streams {
		l.wantWindow(keyspace.StreamShardSchedSpan(uint64(id)), streamWindow)
	}
	wantTenant := func(s uint64, tenant keyspace.Tenant) {
		l.wantPoint(keyspace.StreamShardStatsKey(s))
		if key, err := keyspace.StreamTenantStatsKey(s, tenant); err == nil {
			l.wantPoint(key)
		}
	}
	for _, op := range req.StreamOps {
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			s, tenant := uint64(op.Stream), tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
			wantTenant(s, tenant)
			l.wantPoint(keyspace.StreamEndKey(s))
			lim := op.Limits
			if lim.HasMaxAge || (lim.DropOldest && lim.HasMaxSize) {
				l.wantWindow(keyspace.StreamShardAgeSpan(s), streamWindow)
			}
			if lim.DropOldest && lim.HasMaxSizePerTenant && tenant.HasTenant() {
				if span, err := keyspace.StreamByVisibleAtSpan(s, tenant); err == nil {
					l.wantWindow(span, streamWindow)
				}
			}
			if op.Event.HasName {
				if key, err := keyspace.StreamSchedByNameKey(s, tenant, op.Event.Name); err == nil {
					l.wantPoint(key)
				}
			}
		case commitrequest.StreamTruncate:
			wantTenant(uint64(op.Stream), tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant))
		case commitrequest.StreamPurgeTenant:
			wantTenant(uint64(op.Stream), keyspace.ForTenant(op.TenantTypeID, op.Tenant))
		case commitrequest.StreamExpire:
			l.wantPoint(keyspace.StreamShardStatsKey(uint64(op.Stream)))
			l.wantWindow(keyspace.StreamShardAgeSpan(uint64(op.Stream)), streamWindow)
		case commitrequest.StreamPromote:
			l.wantPoint(keyspace.StreamShardStatsKey(uint64(op.Stream)))
		case commitrequest.StreamCancel:
			s, tenant := uint64(op.Stream), tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			wantTenant(s, tenant)
			if key, err := keyspace.StreamSchedByIDKey(s, tenant, op.EventID); err == nil {
				l.wantPoint(key)
			}
		case commitrequest.StreamExtend:
			s, tenant := uint64(op.Stream), tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			wantTenant(s, tenant)
			if key, err := keyspace.StreamSchedByIDKey(s, tenant, op.EventID); err == nil {
				l.wantPoint(key)
			}
		case commitrequest.ConsumerSettle:
			tenant := tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			l.wantPoint(keyspace.ConsumerShardMetaKey(op.Consumer))
			if key, err := keyspace.ConsumerTenantStatsKey(op.Consumer, tenant); err == nil {
				l.wantPoint(key)
			}
			for _, b := range bands {
				if key, err := keyspace.ConsumerActiveKey(op.Consumer, tenant, b, op.EventID); err == nil {
					l.wantPoint(key)
				}
			}
		case commitrequest.ConsumerDeliver, commitrequest.ConsumerExpire, commitrequest.ConsumerBackfill:
			if id, ok := consumerOp(op); ok {
				l.wantPoint(keyspace.ConsumerShardMetaKey(id))
			}
		case commitrequest.ConsumerInsertDLQ:
			s, tenant := uint64(op.Stream), tenantOf(op.Event.HasTenant, op.Event.TenantTypeID, op.Event.Tenant)
			l.wantPoint(keyspace.StreamShardStatsKey(s))
			l.wantPoint(keyspace.StreamEndKey(s))
			wantDLQ(l, op.Consumer, tenant, nil)
		case commitrequest.ConsumerRedrive:
			wantDLQ(l, op.Consumer, tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant), op.Items)
		case commitrequest.ConsumerDeleteDLQ:
			wantDLQ(l, op.Consumer, tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant), op.Items)
		case commitrequest.ConsumerSeek:
			tenant := tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant)
			wantTenant(uint64(op.Stream), tenant)
			wantDLQ(l, op.Consumer, tenant, nil)
		case commitrequest.ScheduleFire:
			l.wantPoint(keyspace.ScheduleStateKey(op.Schedule))
			l.wantPoint(keyspace.StreamShardStatsKey(op.Schedule))
		case commitrequest.ScheduleLiquidate:
			l.wantPoint(keyspace.ScheduleStateKey(op.Schedule))
		}
	}
	return l
}

// wantDLQ adds to l what an operation on the events items of the DLQ of the
// Consumer c for the tenant reads first: the state of the Consumer on the
// shard, the counts of the tenant, and the key of each event.
func wantDLQ(l *streamLoads, c uint64, tenant keyspace.Tenant, items []commitrequest.DeadLetter) {
	l.wantPoint(keyspace.ConsumerShardMetaKey(c))
	if key, err := keyspace.ConsumerTenantStatsKey(c, tenant); err == nil {
		l.wantPoint(key)
	}
	for _, it := range items {
		if key, err := keyspace.ConsumerDLQKey(c, tenant, it.DeadLetteredAt, it.EventID); err == nil {
			l.wantPoint(key)
		}
	}
}

// droppedConsumers returns the Consumers whose state on the shard the
// mutations delete with one range each, as the sync of the catalog writes the
// drop of a Consumer, and the Streams whose events they delete with one range
// each, as it writes the drop of a Stream.
func droppedConsumers(mutations []logentry.Mutation) (out, streams []uint64) {
	for _, m := range mutations {
		r, ok := m.(logentry.TableDeleteRange)
		if !ok {
			continue
		}
		kind, id, ok := keyspace.GroupID(r.Lower)
		if !ok {
			continue
		}
		switch kind {
		case keys.ConsumerState:
			span := keyspace.ConsumerStateGroupSpan(id)
			if bytes.Equal(r.Lower, span.Start) && bytes.Equal(r.Upper, span.End) {
				out = append(out, id)
			}
		case keys.StreamEvent:
			span := keyspace.StreamEventGroupSpan(id)
			if bytes.Equal(r.Lower, span.Start) && bytes.Equal(r.Upper, span.End) {
				streams = append(streams, id)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), streams
}

// preload reads each key and range that loads wants and that the cache does
// not hold, before the caller takes the token of serial, and holds it: a
// key or a range with no item from a state at the floor or after it, and
// more keys of a window from a state at its LSN or after it.
func (c *streamCache) preload(ctx context.Context, loads *streamLoads, readPoint commitrequest.ReadChunk, readRange commitrequest.ReadRange) error {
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
			minLSN := c.floor
			if w.loose {
				minLSN = max(minLSN, c.looseFloor)
			}
			if l, ok := loads.loaded[w.id]; ok && l.holds(w) && l.at >= minLSN && (it == nil || it.lsn <= l.at) {
				c.mu.Unlock()
				break
			}
			from := minLSN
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
			minLSN = c.floor
			if w.loose {
				minLSN = max(minLSN, c.looseFloor)
			}
			if it := c.items[w.id]; (it != nil && it.lsn > l.at) || l.at < minLSN {
				// An entry changed the key or the range after the state
				// that the read saw.
				c.mu.Unlock()
				if err := ctx.Err(); err != nil {
					return err
				}
				continue
			}
			loads.loaded[w.id] = l
			c.putLocked(&streamItem{id: w.id, key: w.key, end: w.end, window: w.window, value: l.value, known: true, entries: l.entries, complete: l.complete, lsn: l.at, loose: w.loose})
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
	// points are the keys that the run writes and that a decision reads as
	// points: the keys of the scheduled events by event ID and by name.
	points []string
	writes []commitrequest.Range
	emits  []commitrequest.AssignedEmit

	// set is the ConsumerSet of the run, and cons the Consumers of the run,
	// in consList in the order in which the run first used them.
	set      ConsumerSet
	cons     map[uint64]*runConsumer
	consList []*runConsumer
	// deliveries are the deliveries of a ConsumerDeliver, more is true when
	// the operation of the run left work for a next run, and scanned counts
	// the keys of the events that the run read for a decision of the
	// Consumers. next is the earliest deadline that the operation of the run
	// left, when hasNext is true.
	deliveries []commitrequest.Delivery
	more       bool
	scanned    int
	next       int64
	hasNext    bool
	// firings are the states of the firings of the Schedules that the run
	// read, by object ID, and skipped the times that the run skipped of
	// each. tickGone is true when a tick of a Schedule left the ticks that
	// are not settled.
	firings  map[uint64]*runFiring
	skipped  map[uint64]ScheduleSkips
	tickGone bool
}

// leave records that the operation of the run left a deadline at, in
// microseconds since the Unix epoch.
func (r *streamRun) leave(at int64) {
	if !r.hasNext || at < r.next {
		r.next, r.hasNext = at, true
	}
}

// diffValue is the write of a key: its value, or its deletion. A fresh key
// is a key that the entry adds, which no state has.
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
	// emitted counts the events of events that an emit added.
	emitted    uint64
	deleted    []uint64
	expiryDone bool
	// ages are the oldest visible events of the tenants, and scheds their
	// next scheduled events.
	ages    *runWindow
	scheds  *runWindow
	tenants []*runTenant
	byPart  map[string]*runTenant
}

type runTenant struct {
	tenant     keyspace.Tenant
	part       []byte
	eventKeys  keyspace.StreamTenantKeys
	statsKey   []byte
	stats      keyspace.StreamTenantStats
	has        bool
	loaded     bool
	statsDirty bool
	// minPosDirty is true when the run deleted the event at the lowest
	// position of the tenant, and finish moves the key of that position.
	minPosDirty bool
	// windows are the ranges of the events of the tenant, by
	// streamWindowKind. A decision reads few of them for most tenants that
	// it touches, so each is made when the run first uses it (window), and
	// nil before.
	windows [numStreamWindowKinds]*runWindow
	// keys are the keys of the range of the tenant that diff holds.
	keys []string
}

// live reports whether t has events, visible or scheduled.
func (t *runTenant) live() bool { return t.stats.VisibleCount+t.stats.ScheduledCount > 0 }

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
	return &runWindow{id: windowID(span), span: span}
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

// lookup returns the value of key after the changes of the run. found is
// false when the key has no value, and ok is false when the run does not
// have it.
func (r *streamRun) lookup(key []byte) (value []byte, found, ok bool) {
	if d, in := r.diff[string(key)]; in {
		return d.value, !d.del, true
	}
	for _, span := range r.truncated {
		if span.Contains(key) {
			return nil, false, true
		}
	}
	v, ok := r.point(key)
	return v, v != nil, ok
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
	minLSN := r.c.floor
	if r.loads.isLoose(w.id) {
		minLSN = max(minLSN, r.c.looseFloor)
	}
	usable := found && (l.complete || len(l.entries) >= n) && l.at >= minLSN && (it == nil || it.lsn <= l.at)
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

// peek returns the first keys of the range of w after the changes of the
// run, at most n of them, from what the run has: it reads nothing, and when
// w is not loaded, keys of the state can come before them.
func (w *runWindow) peek(n int) []commitrequest.KeyValue {
	var out []commitrequest.KeyValue
	bi, ii := w.skip, 0
	for len(out) < n {
		var b *commitrequest.KeyValue
		if w.loaded && !w.truncated {
			for bi < len(w.base) && w.removed[string(w.base[bi].Key)] {
				bi++
			}
			if bi < len(w.base) {
				b = &w.base[bi]
			}
		}
		switch {
		case ii < len(w.ins) && (b == nil || bytes.Compare(w.ins[ii].Key, b.Key) < 0):
			out = append(out, w.ins[ii])
			ii++
		case b != nil:
			out = append(out, *b)
			bi++
		default:
			return out
		}
	}
	return out
}

// remove and insert change the range of w. insert takes a key that the range
// does not have.
func (w *runWindow) remove(key []byte) {
	w.log = append(w.log, windowOp{key: key, del: true})
	if i, found := slices.BinarySearchFunc(w.ins, key, compareEntry); found {
		w.ins = slices.Delete(w.ins, i, i+1)
		return
	}
	if w.removed == nil {
		w.removed = map[string]bool{}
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
	w.truncated, w.ins, w.removed = true, nil, nil
}

func compareEntry(e commitrequest.KeyValue, key []byte) int { return bytes.Compare(e.Key, key) }

// put and del write the value of key, or delete it, in the entry. t is the
// tenant whose range holds key, or nil. A fresh key is one that no state has.
// A key that the run deleted before is not fresh: the state can have it, as
// the name of a scheduled event that the run canceled before it emitted
// another event with that name.
func (r *streamRun) put(t *runTenant, key, value []byte, fresh bool) {
	if t != nil {
		t.keys = append(t.keys, string(key))
	}
	if d, ok := r.diff[string(key)]; ok && !d.fresh {
		fresh = false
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

// putPoint and delPoint are put and del of a key that a decision reads as a
// point. Each is a write of the entry that conflicts with a reader of key.
func (r *streamRun) putPoint(t *runTenant, key, value []byte, fresh bool) {
	r.points = append(r.points, string(key))
	r.put(t, key, value, fresh)
	r.writes = append(r.writes, commitrequest.Point(key))
}

func (r *streamRun) delPoint(t *runTenant, key []byte) {
	r.points = append(r.points, string(key))
	r.del(t, key)
	r.writes = append(r.writes, commitrequest.Point(key))
}

// putEvent and delEvent are put and del of a key of an index of the events,
// which conflicts with a reader of key.
func (r *streamRun) putEvent(t *runTenant, key, value []byte) {
	r.put(t, key, value, true)
	r.writes = append(r.writes, commitrequest.Point(key))
}

func (r *streamRun) delEvent(t *runTenant, key []byte) {
	r.del(t, key)
	r.writes = append(r.writes, commitrequest.Point(key))
}

// stream returns the state of the stream id in the run.
func (r *streamRun) stream(id logentry.StreamID) *runStream {
	if s, ok := r.byID[id]; ok {
		return s
	}
	s := &runStream{
		id:     id,
		ages:   newRunWindow(keyspace.StreamShardAgeSpan(uint64(id))),
		scheds: newRunWindow(keyspace.StreamShardSchedSpan(uint64(id))),
		byPart: map[string]*runTenant{},
	}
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
	part, err := keyspace.EncodeStreamTenantPart(tenant)
	if err != nil {
		r.err = err
		return nil, false
	}
	t, found := s.byPart[string(part)]
	if !found {
		if t, err = newRunTenant(uint64(s.id), tenant, part); err != nil {
			r.err = err
			return nil, false
		}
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

func newRunTenant(stream uint64, tenant keyspace.Tenant, part []byte) (*runTenant, error) {
	keys, err := keyspace.NewStreamTenantKeys(stream, tenant)
	if err != nil {
		return nil, err
	}
	return &runTenant{tenant: tenant, part: part, eventKeys: keys, statsKey: keys.StatsKey()}, nil
}

// streamWindowKind names a range of the events of a tenant.
type streamWindowKind uint8

const (
	// byVisibleWindow and bySeqWindow are the visible events by visible_at
	// and by sequence number, and schedByTimeWindow and schedBySeqWindow the
	// scheduled events by visible_at and by sequence number.
	byVisibleWindow streamWindowKind = iota
	bySeqWindow
	schedByTimeWindow
	schedBySeqWindow
)

// numStreamWindowKinds is the number of the kinds of streamWindowKind.
const numStreamWindowKinds = int(schedBySeqWindow) + 1

// window returns the range k of t, and makes it when the run did not use
// it before.
func (t *runTenant) window(k streamWindowKind) *runWindow {
	if w := t.windows[k]; w != nil {
		return w
	}
	var span keyspace.Span
	switch k {
	case byVisibleWindow:
		span = t.eventKeys.ByVisibleAtSpan()
	case bySeqWindow:
		span = t.eventKeys.BySeqSpan()
	case schedByTimeWindow:
		span = t.eventKeys.SchedByTimeSpan()
	case schedBySeqWindow:
		span = t.eventKeys.SchedBySeqSpan()
	}
	w := newRunWindow(span)
	t.windows[k] = w
	return w
}

func (t *runTenant) byVisible() *runWindow   { return t.window(byVisibleWindow) }
func (t *runTenant) bySeq() *runWindow       { return t.window(bySeqWindow) }
func (t *runTenant) schedByTime() *runWindow { return t.window(schedByTimeWindow) }
func (t *runTenant) schedBySeq() *runWindow  { return t.window(schedBySeqWindow) }

// The keys of t, a tenant of s, among the oldest visible events, the next
// scheduled events, and the lowest positions of the tenants of s.
func ageKey(s *runStream, t *runTenant) []byte {
	return keyspace.StreamShardAgeKey(uint64(s.id), t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq)
}

func schedKey(s *runStream, t *runTenant) []byte {
	return keyspace.StreamShardSchedKey(uint64(s.id), t.stats.NextScheduledAt, t.stats.NextScheduledSeq)
}

func minPosKey(s *runStream, t *runTenant) []byte {
	return keyspace.StreamShardMinPosKey(uint64(s.id), t.stats.MinLivePos, keyspace.StreamOwnerTenant)
}

// putStats writes the counts of t.
func (r *streamRun) putStats(t *runTenant) {
	t.statsDirty = true
	r.put(t, t.statsKey, keyspace.EncodeStreamTenantStats(t.stats), false)
}

// putAge writes the key of t among the oldest visible events of s, and
// dropAge deletes it.
func (r *streamRun) putAge(s *runStream, t *runTenant) {
	key := ageKey(s, t)
	s.ages.insert(key, t.part)
	r.put(nil, key, t.part, false)
}

func (r *streamRun) dropAge(s *runStream, t *runTenant) {
	key := ageKey(s, t)
	s.ages.remove(key)
	r.del(nil, key)
}

// putSched writes the key of t among the next scheduled events of s, and
// dropSched deletes it.
func (r *streamRun) putSched(s *runStream, t *runTenant) {
	key := schedKey(s, t)
	s.scheds.insert(key, t.part)
	r.put(nil, key, t.part, false)
}

func (r *streamRun) dropSched(s *runStream, t *runTenant) {
	key := schedKey(s, t)
	s.scheds.remove(key)
	r.del(nil, key)
}

// emptied deletes the counts of t, and its key among the lowest positions
// of s, after the run deleted the last event of t.
func (r *streamRun) emptied(s *runStream, t *runTenant) {
	r.del(nil, minPosKey(s, t))
	t.has, t.minPosDirty, t.stats, t.statsDirty = false, false, keyspace.StreamTenantStats{}, true
	r.del(t, t.statsKey)
}

// gone records that the event at the position pos of t, a tenant of s,
// is no longer live.
func (r *streamRun) gone(s *runStream, t *runTenant, pos uint64) {
	if !t.live() {
		r.emptied(s, t)
		return
	}
	if pos == t.stats.MinLivePos {
		t.minPosDirty = true
	}
	r.putStats(t)
}

// oldestTenant returns the tenant of the oldest visible event of s, with
// the visible_at of the event. found is false when s has no visible event.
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
	if t, ok = r.partTenant(s, kv.Value); !ok {
		return nil, 0, false, false
	}
	if t.stats.VisibleCount == 0 || t.stats.OldestVisibleAt != visibleAt || t.stats.OldestVisibleSeq != seq {
		r.err = fmt.Errorf("stream %d has an oldest visible event of a tenant at the sequence number %d that the counts of the tenant do not name", s.id, seq)
		return nil, 0, false, false
	}
	return t, visibleAt, true, true
}

// partTenant returns the tenant of s whose tenant part is part.
func (r *streamRun) partTenant(s *runStream, part []byte) (*runTenant, bool) {
	tenant, err := keyspace.DecodeStreamTenantPart(part)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return nil, false
	}
	return r.tenant(s, tenant)
}

// removeOldest deletes the oldest visible event of t, a tenant of s, and the
// state of each Consumer of s that is not in its DLQ. It returns false when
// the run does not have what it needs.
func (r *streamRun) removeOldest(s *runStream, t *runTenant) bool {
	kv, found, ok := r.first(t.byVisible())
	if !ok {
		return false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a tenant with %d visible events and no event in its index by visible_at", s.id, t.stats.VisibleCount)
		return false
	}
	_, _, visibleAt, seq, err := keyspace.DecodeStreamByVisibleAtKey(kv.Key)
	if err != nil {
		r.err = err
		return false
	}
	ev, err := keyspace.DecodeStreamByVisibleAtValue(kv.Value)
	if err != nil {
		r.err = err
		return false
	}
	if visibleAt != t.stats.OldestVisibleAt || seq != t.stats.OldestVisibleSeq {
		r.err = fmt.Errorf("stream %d has a tenant whose oldest visible event is not the first of its index by visible_at", s.id)
		return false
	}
	held, ok := r.purgeConsumers(s, t, kv.Key, ev)
	if !ok {
		return false
	}
	ce, err := consumerEvent(kv.Key, ev)
	if err != nil {
		r.err = err
		return false
	}
	return r.removeVisible(s, t, ce, !held)
}

// removeVisible deletes the visible event ev of t, a tenant of s, and its
// position in the Stream layer when deletePos is true. It moves the key of t
// among the oldest visible events of s when ev was the oldest. It returns
// false when the run does not have what it needs.
func (r *streamRun) removeVisible(s *runStream, t *runTenant, ev keyspace.ConsumerEvent, deletePos bool) bool {
	if !r.shardStats(s) {
		return false
	}
	size := uint64(ev.Size)
	if t.stats.VisibleCount == 0 || t.stats.VisibleBytes < size || s.shard.VisibleCount == 0 || s.shard.VisibleBytes < size {
		r.err = fmt.Errorf("stream %d deletes a visible event of %d bytes, and its counts do not hold it", s.id, size)
		return false
	}
	byVisible, err := keyspace.StreamByVisibleAtKey(uint64(s.id), t.tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	bySeq, err := keyspace.StreamBySeqKey(uint64(s.id), t.tenant, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	byEmitted, err := keyspace.StreamByEmittedAtKey(uint64(s.id), t.tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	t.byVisible().remove(byVisible)
	t.bySeq().remove(bySeq)
	r.delEvent(t, byVisible)
	r.delEvent(t, bySeq)
	r.delEvent(t, byEmitted)
	if deletePos {
		s.deleted = append(s.deleted, ev.Pos)
	}
	s.shard.VisibleCount--
	s.shard.VisibleBytes -= size
	s.shardDirty = true

	oldest := ev.VisibleAt == t.stats.OldestVisibleAt && ev.Seq == t.stats.OldestVisibleSeq
	if oldest {
		r.dropAge(s, t)
	}
	t.stats.VisibleCount--
	t.stats.VisibleBytes -= size
	if oldest {
		t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = 0, 0
		if t.stats.VisibleCount > 0 {
			next, found, ok := r.first(t.byVisible())
			if !ok {
				return false
			}
			if !found {
				r.err = fmt.Errorf("stream %d has a tenant with %d visible events and no event in its index by visible_at", s.id, t.stats.VisibleCount)
				return false
			}
			_, _, at, nextSeq, err := keyspace.DecodeStreamByVisibleAtKey(next.Key)
			if err != nil {
				r.err = err
				return false
			}
			t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = at, nextSeq
			r.putAge(s, t)
		}
	}
	r.gone(s, t, ev.Pos)
	return true
}

// expire deletes the visible events of s that have been visible for maxAge
// or longer, from the oldest, at most limit of them, or all of them when
// limit is negative. When it stops at a visible event that stays, stays is
// true, and stay is the visible_at of that event. ok is false when the run
// does not have what it needs.
func (r *streamRun) expire(s *runStream, maxAge int64, limit int) (stay int64, stays, ok bool) {
	if !r.shardStats(s) {
		return 0, false, false
	}
	if r.now < math.MinInt64+maxAge {
		return 0, false, true
	}
	cutoff := r.now - maxAge
	for removed := 0; removed != limit; removed++ {
		t, visibleAt, found, ok := r.oldestTenant(s)
		if !ok {
			return 0, false, false
		}
		if !found {
			return 0, false, true
		}
		if visibleAt > cutoff {
			return visibleAt, true, true
		}
		if !r.removeOldest(s, t) {
			return 0, false, false
		}
		r.expired = true
	}
	return 0, false, true
}

// scheduledEvent returns the scheduled event of t, a tenant of s, with the
// event ID id, after the changes of the run. found is false when t has no
// such event, and ok is false when the run does not have it.
func (r *streamRun) scheduledEvent(s *runStream, t *runTenant, id [16]byte) (ev keyspace.StreamScheduled, found, ok bool) {
	key, err := keyspace.StreamSchedByIDKey(uint64(s.id), t.tenant, id)
	if err != nil {
		r.err = err
		return ev, false, false
	}
	v, found, ok := r.lookup(key)
	if !ok || !found {
		return ev, false, ok
	}
	if ev, err = keyspace.DecodeStreamScheduled(v); err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return ev, false, false
	}
	return ev, true, true
}

// unschedule deletes the keys of the scheduled event ev of t, a tenant of s,
// with the event ID id, and moves the key of t among the next scheduled
// events of s when ev was the next one. It returns false when the run does
// not have what it needs.
func (r *streamRun) unschedule(s *runStream, t *runTenant, id [16]byte, ev keyspace.StreamScheduled) bool {
	size := uint64(ev.Size)
	if t.stats.ScheduledCount == 0 || t.stats.ScheduledBytes < size || s.shard.ScheduledCount == 0 || s.shard.ScheduledBytes < size {
		r.err = fmt.Errorf("stream %d deletes a scheduled event of %d bytes, and its counts do not hold it", s.id, size)
		return false
	}
	st, tenant := uint64(s.id), t.tenant
	byID, err := keyspace.StreamSchedByIDKey(st, tenant, id)
	if err != nil {
		r.err = err
		return false
	}
	byTime, err := keyspace.StreamSchedByTimeKey(st, tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	bySeq, err := keyspace.StreamSchedBySeqKey(st, tenant, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	byEmitted, err := keyspace.StreamSchedByEmittedAtKey(st, tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	if ev.HasName {
		byName, err := keyspace.StreamSchedByNameKey(st, tenant, ev.Name)
		if err != nil {
			r.err = err
			return false
		}
		r.delPoint(t, byName)
	}
	r.delPoint(t, byID)
	r.delEvent(t, byTime)
	r.delEvent(t, bySeq)
	r.delEvent(t, byEmitted)
	t.schedByTime().remove(byTime)
	t.schedBySeq().remove(bySeq)
	s.shard.ScheduledCount--
	s.shard.ScheduledBytes -= size
	s.shardDirty = true

	next := t.stats.NextScheduledAt == ev.VisibleAt && t.stats.NextScheduledSeq == ev.Seq
	if next {
		r.dropSched(s, t)
		t.stats.NextScheduledAt, t.stats.NextScheduledSeq = 0, 0
	}
	t.stats.ScheduledCount--
	t.stats.ScheduledBytes -= size
	if !next || t.stats.ScheduledCount == 0 {
		return true
	}
	kv, found, ok := r.first(t.schedByTime())
	if !ok {
		return false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a tenant with %d scheduled events and no event in its index by visible_at", s.id, t.stats.ScheduledCount)
		return false
	}
	_, _, at, nextSeq, err := keyspace.DecodeStreamSchedByTimeKey(kv.Key)
	if err != nil {
		r.err = err
		return false
	}
	t.stats.NextScheduledAt, t.stats.NextScheduledSeq = at, nextSeq
	r.putSched(s, t)
	return true
}

// due reports whether a scheduled event with the visible_at at becomes
// visible at the leader time of the run.
func (r *streamRun) due(at int64) bool {
	return at <= r.now || testport.Enabled && testport.Defect(defectVisibleEarly)
}

// promote makes the scheduled events of s whose visible_at is at or before
// the leader time visible, from the earliest, at most limit of them. Their
// bytes stay at their positions.
func (r *streamRun) promote(s *runStream, limit int) {
	for n := 0; n < limit; n++ {
		done, ok := r.promoteNext(s)
		if !ok {
			if r.missing {
				r.prefetchPromotion(s, limit-n)
			}
			return
		}
		if done {
			return
		}
	}
}

// promoteNext makes the next scheduled event of s visible when its
// visible_at is at or before the leader time: the first in the order of
// visible_at and then of seq, across the tenants. done is true when s has
// no such event, and ok is false when the run does not have what it needs.
// When the next scheduled event is not due, the run leaves its visible_at.
func (r *streamRun) promoteNext(s *runStream) (done, ok bool) {
	kv, found, ok := r.first(s.scheds)
	if !ok || !found {
		return true, ok
	}
	_, at, seq, err := keyspace.DecodeStreamShardSchedKey(kv.Key)
	if err != nil {
		r.err = fmt.Errorf("stream %d: %w", s.id, err)
		return false, false
	}
	if !r.due(at) {
		r.leave(at)
		return true, true
	}
	if !r.shardStats(s) {
		return false, false
	}
	t, ok := r.partTenant(s, kv.Value)
	if !ok {
		return false, false
	}
	if t.stats.ScheduledCount == 0 || t.stats.NextScheduledAt != at || t.stats.NextScheduledSeq != seq {
		r.err = fmt.Errorf("stream %d has a next scheduled event of a tenant that the counts of the tenant do not name", s.id)
		return false, false
	}
	first, found, ok := r.first(t.schedByTime())
	if !ok {
		return false, false
	}
	var id [16]byte
	if found {
		var firstAt int64
		var firstSeq uint64
		if _, _, firstAt, firstSeq, err = keyspace.DecodeStreamSchedByTimeKey(first.Key); err == nil {
			id, err = keyspace.DecodeStreamEventIDValue(first.Value)
		}
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return false, false
		}
		found = firstAt == at && firstSeq == seq
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a next scheduled event of a tenant that is not the first of its index by visible_at", s.id)
		return false, false
	}
	ev, found, ok := r.scheduledEvent(s, t, id)
	if !ok {
		return false, false
	}
	if !found {
		r.err = fmt.Errorf("stream %d has a next scheduled event of a tenant with no key by event ID", s.id)
		return false, false
	}
	if !r.unschedule(s, t, id, ev) {
		return false, false
	}
	byVisible := keyspace.StreamByVisibleAtValue{
		StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, EventID: id,
		HasOrderingKey: ev.HasOrderingKey, OrderingKey: ev.OrderingKey,
	}
	if !r.becomeVisible(s, t, ev.Seq, ev.VisibleAt, byVisible) {
		return false, false
	}
	r.putStats(t)
	return false, true
}

// prefetchPromotion asks for what the next n promotions of s need, as far as
// the run knows it: the counts and the scheduled events by visible_at of the
// tenants of the next scheduled events, and the keys by event ID of the
// scheduled events of the tenants that the run has. So the promotion of
// many events reads them in a few rounds, and not in one round for each
// event.
func (r *streamRun) prefetchPromotion(s *runStream, n int) {
	for _, kv := range s.scheds.peek(n) {
		_, at, _, err := keyspace.DecodeStreamShardSchedKey(kv.Key)
		if err != nil || !r.due(at) {
			return
		}
		tenant, err := keyspace.DecodeStreamTenantPart(kv.Value)
		if err != nil {
			return
		}
		st := uint64(s.id)
		if key, err := keyspace.StreamTenantStatsKey(st, tenant); err == nil {
			r.loads.wantPoint(key)
		}
		if span, err := keyspace.StreamSchedByTimeSpan(st, tenant); err == nil {
			r.loads.wantWindow(span, streamWindow)
		}
		t, found := s.byPart[string(kv.Value)]
		if !found {
			continue
		}
		for _, e := range t.schedByTime().peek(n) {
			_, _, eat, _, err := keyspace.DecodeStreamSchedByTimeKey(e.Key)
			if err != nil || !r.due(eat) {
				break
			}
			id, err := keyspace.DecodeStreamEventIDValue(e.Value)
			if err != nil {
				break
			}
			if key, err := keyspace.StreamSchedByIDKey(st, tenant, id); err == nil {
				r.loads.wantPoint(key)
			}
		}
	}
}

// addVisible writes the keys of a visible event of t, a tenant of s, with
// the sequence number seq and the visible_at visibleAt, and counts it. It
// returns false when the run does not have what it needs.
func (r *streamRun) addVisible(s *runStream, t *runTenant, seq uint64, visibleAt int64, ev keyspace.StreamByVisibleAtValue) bool {
	st, tenant := uint64(s.id), t.tenant
	bySeq, err := keyspace.StreamBySeqKey(st, tenant, seq)
	if err != nil {
		r.err = err
		return false
	}
	byEmitted, err := keyspace.StreamByEmittedAtKey(st, tenant, ev.EmittedAt, seq)
	if err != nil {
		r.err = err
		return false
	}
	byVisible, err := keyspace.StreamByVisibleAtKey(st, tenant, visibleAt, seq)
	if err != nil {
		r.err = err
		return false
	}
	seqValue := keyspace.EncodeStreamBySeqValue(keyspace.StreamBySeqValue{StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, VisibleAt: visibleAt})
	visibleValue := keyspace.EncodeStreamByVisibleAtValue(ev)
	r.putEvent(t, bySeq, seqValue)
	r.putEvent(t, byEmitted, keyspace.EncodeStreamByEmittedAtValue(keyspace.StreamByEmittedAtValue{StreamEventRef: ev.StreamEventRef, VisibleAt: visibleAt}))
	r.putEvent(t, byVisible, visibleValue)
	t.bySeq().insert(bySeq, seqValue)
	t.byVisible().insert(byVisible, visibleValue)
	size := uint64(ev.Size)
	s.shard.VisibleCount++
	s.shard.VisibleBytes += size
	s.shardDirty = true
	older := t.stats.VisibleCount == 0 || visibleAt < t.stats.OldestVisibleAt || (visibleAt == t.stats.OldestVisibleAt && seq < t.stats.OldestVisibleSeq)
	if older {
		if t.stats.VisibleCount > 0 {
			r.dropAge(s, t)
		}
		t.stats.OldestVisibleAt, t.stats.OldestVisibleSeq = visibleAt, seq
		r.putAge(s, t)
	}
	t.stats.VisibleCount++
	t.stats.VisibleBytes += size
	return r.routeVisible(s, t, byVisible, ev)
}

// becomeVisible makes the event ev of t, a tenant of s, with the sequence
// number seq, visible at visibleAt: in the indexes of the visible events of
// a Stream, which give it to its Consumers, or straight in the events that
// wait for a delivery by a Queue.
func (r *streamRun) becomeVisible(s *runStream, t *runTenant, seq uint64, visibleAt int64, ev keyspace.StreamByVisibleAtValue) bool {
	if _, ok := queueOf(r.set, s.id); !ok {
		return r.addVisible(s, t, seq, visibleAt, ev)
	}
	return r.routeQueue(s, t, ev.EventID, keyspace.ConsumerEvent{
		StreamEventRef: ev.StreamEventRef, Seq: seq, EmittedAt: ev.EmittedAt, VisibleAt: visibleAt,
		HasOrderingKey: ev.HasOrderingKey, OrderingKey: ev.OrderingKey,
	})
}

// addScheduled writes the keys of the scheduled event ev of t, a tenant of
// s, with the event ID id, and counts it.
func (r *streamRun) addScheduled(s *runStream, t *runTenant, id [16]byte, ev keyspace.StreamScheduled) bool {
	st, tenant := uint64(s.id), t.tenant
	byID, err := keyspace.StreamSchedByIDKey(st, tenant, id)
	if err != nil {
		r.err = err
		return false
	}
	byTime, err := keyspace.StreamSchedByTimeKey(st, tenant, ev.VisibleAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	bySeq, err := keyspace.StreamSchedBySeqKey(st, tenant, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	byEmitted, err := keyspace.StreamSchedByEmittedAtKey(st, tenant, ev.EmittedAt, ev.Seq)
	if err != nil {
		r.err = err
		return false
	}
	idValue := keyspace.EncodeStreamEventIDValue(id)
	if ev.HasName && (!testport.Enabled || !testport.Defect(defectNameNotHeld)) {
		byName, err := keyspace.StreamSchedByNameKey(st, tenant, ev.Name)
		if err != nil {
			r.err = err
			return false
		}
		r.putPoint(t, byName, idValue, true)
	}
	r.putPoint(t, byID, keyspace.EncodeStreamScheduled(ev), true)
	r.putEvent(t, byTime, idValue)
	r.putEvent(t, bySeq, idValue)
	r.putEvent(t, byEmitted, idValue)
	t.schedByTime().insert(byTime, idValue)
	t.schedBySeq().insert(bySeq, idValue)
	size := uint64(ev.Size)
	s.shard.ScheduledCount++
	s.shard.ScheduledBytes += size
	s.shardDirty = true
	if t.stats.ScheduledCount == 0 || ev.VisibleAt < t.stats.NextScheduledAt || (ev.VisibleAt == t.stats.NextScheduledAt && ev.Seq < t.stats.NextScheduledSeq) {
		if t.stats.ScheduledCount > 0 {
			r.dropSched(s, t)
		}
		t.stats.NextScheduledAt, t.stats.NextScheduledSeq = ev.VisibleAt, ev.Seq
		r.putSched(s, t)
	}
	t.stats.ScheduledCount++
	t.stats.ScheduledBytes += size
	return true
}

// fits reports whether size more bytes fit with used bytes in limit.
func fits(used, size, limit uint64) bool { return size <= limit && used <= limit-size }

// visibleAt returns the visible_at of an event with the schedule sch that
// commits at the leader time of the run, and whether the event is scheduled:
// its visible_at is after the commit time. It fails with
// VALUE_OUT_OF_RANGE when the commit time plus the period of VISIBLE AFTER
// is after the end of the range of TIMESTAMP.
func (r *streamRun) visibleAt(sch commitrequest.Schedule) (int64, bool, error) {
	switch sch.Kind {
	case commitrequest.ScheduleNone:
	case commitrequest.ScheduleAt:
		if sch.AtMicros > r.now {
			return sch.AtMicros, true, nil
		}
	case commitrequest.ScheduleAfter:
		if sch.AfterMicros > 0 {
			at, overflow := bits.Add64(uint64(r.now)^1<<63, uint64(sch.AfterMicros), 0)
			if overflow != 0 || int64(at^1<<63) > sch.LatestMicros {
				return 0, false, dberr.New(reasons.ValueOutOfRange, "the commit time plus the period of VISIBLE AFTER is after the end of the range of TIMESTAMP, so the event has no visible_at")
			}
			return int64(at ^ 1<<63), true, nil
		}
	}
	return r.now, false, nil
}

// limitsKind returns the kind of the object of the events whose limits are
// l, as the message and the metadata of an error name it.
func limitsKind(l commitrequest.StreamLimits) (kind, objectType string) {
	switch {
	case l.IsSchedule:
		return "schedule", "SCHEDULE"
	case l.IsQueue:
		return "queue", "QUEUE"
	}
	return "stream", "STREAM"
}

// emit adds the event of e, after it makes room for it within the limits of
// its stream. It fails with NAMED_EVENT_EXISTS when e has a name that a
// scheduled event of its tenant has, unless e ignores the conflict, with
// VALUE_OUT_OF_RANGE when its visible_at is outside the range of TIMESTAMP,
// with TENANT_QUOTA_EXCEEDED or BUFFER_FULL when a limit has no room and the
// stream rejects the event, and with VALUE_OUT_OF_RANGE when the stream has
// given every sequence number.
func (r *streamRun) emit(e commitrequest.StreamEmit) error {
	s := r.stream(e.Stream)
	if !r.shardStats(s) || !r.streamEnd(s) {
		return nil
	}
	if c, queue := queueOf(r.set, s.id); queue != e.Limits.IsQueue || c.Limits.IsSchedule != e.Limits.IsSchedule {
		return fmt.Errorf("an EMIT to the stream %d says that it is a queue: %v, and a schedule: %v, and the catalog of the request says %v and %v", s.id, e.Limits.IsQueue, e.Limits.IsSchedule, queue, c.Limits.IsSchedule)
	}
	tenant := tenantOf(e.Event.HasTenant, e.Event.TenantTypeID, e.Event.Tenant)
	t, ok := r.tenant(s, tenant)
	if !ok {
		return nil
	}
	kind, objectType := limitsKind(e.Limits)
	//msgcheck:allow the type and the name of an object are allowed in an error
	meta := []dberr.FieldValue{dberr.Field(reasons.MetadataObjectType, objectType), dberr.Field(reasons.MetadataObjectName, e.Name)}
	ev := e.Event
	if ev.HasName {
		key, err := keyspace.StreamSchedByNameKey(uint64(s.id), tenant, ev.Name)
		if err != nil {
			return err
		}
		_, found, ok := r.lookup(key)
		switch {
		case !ok:
			return nil
		case found && e.Schedule.IgnoreConflict:
			r.emits = append(r.emits, commitrequest.AssignedEmit{EventID: ev.EventID, Ignored: true})
			return nil
		case found:
			//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
			return dberr.New(reasons.NamedEventExists, fmt.Sprintf("the tenant has a scheduled event with the same name in the %s %s, so the event is not emitted; write ON CONFLICT IGNORE to emit no event then", kind, e.Name), meta...)
		}
	}
	visibleAt, scheduled, err := r.visibleAt(e.Schedule)
	if err != nil {
		return err
	}
	size, lim := ev.Size(), e.Limits
	ignore := testport.Enabled && testport.Defect(defectIgnoresMaxSize)
	tenantBytes := func() uint64 { _, b := t.stats.Events(); return b }
	if !ignore && lim.HasMaxSizePerTenant && tenant.HasTenant() && !fits(tenantBytes(), size, lim.MaxSizePerTenant) {
		for lim.DropOldest && t.stats.VisibleCount > 0 && !fits(tenantBytes(), size, lim.MaxSizePerTenant) {
			if !r.removeOldest(s, t) {
				return nil
			}
			r.dropped = true
		}
		if !fits(tenantBytes(), size, lim.MaxSizePerTenant) {
			testport.Scene(sceneTenantQuotaRejected)
			//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
			return dberr.New(reasons.TenantQuotaExceeded, fmt.Sprintf("the tenant has %d bytes of events in the %s %s, and an event of %d bytes would pass the max_size_per_tenant of %d bytes", tenantBytes(), kind, e.Name, size, lim.MaxSizePerTenant), meta...)
		}
	}
	shardBytes := func() uint64 { _, b := s.shard.Events(); return b }
	if !ignore && lim.HasMaxSize && !fits(shardBytes(), size, lim.MaxSize) {
		for lim.DropOldest && s.shard.VisibleCount > 0 && !fits(shardBytes(), size, lim.MaxSize) {
			u, _, found, ok := r.oldestTenant(s)
			if !ok {
				return nil
			}
			if !found {
				return fmt.Errorf("stream %d has %d visible events on the shard, and no oldest visible event of a tenant", s.id, s.shard.VisibleCount)
			}
			if !r.removeOldest(s, u) {
				return nil
			}
			r.dropped = true
		}
		if !fits(shardBytes(), size, lim.MaxSize) {
			testport.Scene(sceneStreamFullRejected)
			//msgcheck:allow the message holds the kind and the name of an object, which the rule allows
			return dberr.New(reasons.BufferFull, fmt.Sprintf("the %s %s has %d bytes of events on the shard, and an event of %d bytes would pass its max_size of %d bytes", kind, e.Name, shardBytes(), size, lim.MaxSize), meta...)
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
	ev.Seq, ev.EmittedAt, ev.VisibleAt = seq, r.now, visibleAt
	if e.TickAtCommit {
		ev.ScheduledAt = r.now
	}
	record, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		return err
	}
	pos := s.end
	s.end++
	s.events = append(s.events, record)
	s.emitted++
	s.shard.NextSeq = seq + 1
	s.shardDirty = true
	wasLive := t.live()

	ref := keyspace.StreamEventRef{Pos: pos, Size: uint32(size)}
	if scheduled {
		after := int64(0)
		if e.Schedule.Kind == commitrequest.ScheduleAfter {
			after = e.Schedule.AfterMicros
		}
		sched := keyspace.StreamScheduled{
			StreamEventRef: ref, Seq: seq, EmittedAt: r.now, VisibleAt: visibleAt, AfterMicros: after, Token: e.Schedule.Token,
			HasName: ev.HasName, Name: ev.Name, HasOrderingKey: ev.HasOrderingKey, OrderingKey: ev.OrderingKey,
		}
		if !r.addScheduled(s, t, ev.EventID, sched) {
			return nil
		}
	} else {
		visible := keyspace.StreamByVisibleAtValue{
			StreamEventRef: ref, EmittedAt: r.now, EventID: ev.EventID,
			HasOrderingKey: ev.HasOrderingKey, OrderingKey: ev.OrderingKey,
		}
		if !r.becomeVisible(s, t, seq, visibleAt, visible) {
			return nil
		}
	}
	if !wasLive {
		t.has, t.stats.MinLivePos = true, pos
		r.put(nil, minPosKey(s, t), t.part, false)
	}
	r.putStats(t)
	assigned := commitrequest.AssignedEmit{EventID: ev.EventID, Seq: seq, EmittedAt: r.at, VisibleAt: r.at}
	if scheduled {
		assigned.VisibleAt = time.UnixMicro(visibleAt).In(r.at.Location())
	}
	if e.Schedule.Kind != commitrequest.ScheduleNone {
		if assigned.Receipt, err = keyspace.EncodeReceipt(keyspace.Receipt{
			Kind: keyspace.ReceiptScheduled, ObjectID: uint64(s.id), EventID: ev.EventID, Token: e.Schedule.Token, Tenant: tenant,
		}); err != nil {
			return err
		}
	}
	r.emits = append(r.emits, assigned)
	if ev.Trigger == logentry.TickManual {
		r.blockingTick(uint64(s.id), ev.EventID, seq)
	}
	return nil
}

// cancel deletes the scheduled event that c names. It fails with
// RECEIPT_INVALID when the tenant of c has no such scheduled event, or the
// token of c is not the token of its receipt.
func (r *streamRun) cancel(c commitrequest.StreamCancel) error {
	s := r.stream(c.Stream)
	if !r.shardStats(s) {
		return nil
	}
	t, ok := r.tenant(s, tenantOf(c.HasTenant, c.TenantTypeID, c.Tenant))
	if !ok {
		return nil
	}
	ev, found, ok := r.scheduledEvent(s, t, c.EventID)
	switch {
	case !ok:
		return nil
	case !found && testport.Enabled && testport.Defect(defectCancelAfterVisible):
		return nil
	case !found || ev.Token != c.Token:
		return dberr.New(reasons.ReceiptInvalid, "the receipt names no scheduled event of the stream: the event became visible, was canceled or deleted, or the receipt is not a receipt of a scheduled event")
	}
	if !r.unschedule(s, t, c.EventID, ev) {
		return nil
	}
	if testport.Enabled && testport.Defect(defectCancelMakesVisible) {
		byVisible := keyspace.StreamByVisibleAtValue{
			StreamEventRef: ev.StreamEventRef, EmittedAt: ev.EmittedAt, EventID: c.EventID,
			HasOrderingKey: ev.HasOrderingKey, OrderingKey: ev.OrderingKey,
		}
		if r.addVisible(s, t, ev.Seq, ev.VisibleAt, byVisible) {
			r.putStats(t)
		}
		return nil
	}
	s.deleted = append(s.deleted, ev.Pos)
	r.gone(s, t, ev.Pos)
	return nil
}

// extend moves the visible_at of the scheduled event that e names to the
// leader time plus the period of its VISIBLE AFTER. It fails with
// RECEIPT_INVALID when the tenant of e has no such scheduled event, the
// token of e is not the token of its receipt, or the event came from VISIBLE
// AT, and with VALUE_OUT_OF_RANGE when the new visible_at is after the end
// of the range of TIMESTAMP.
func (r *streamRun) extend(e commitrequest.StreamExtend) error {
	s := r.stream(e.Stream)
	if !r.shardStats(s) {
		return nil
	}
	t, ok := r.tenant(s, tenantOf(e.HasTenant, e.TenantTypeID, e.Tenant))
	if !ok {
		return nil
	}
	ev, found, ok := r.scheduledEvent(s, t, e.EventID)
	switch {
	case !ok:
		return nil
	case !found || ev.Token != e.Token || ev.AfterMicros <= 0:
		return dberr.New(reasons.ReceiptInvalid, "the receipt names no scheduled event of VISIBLE AFTER of the stream: the event became visible, was canceled or deleted, came from VISIBLE AT, or the receipt is not a receipt of a scheduled event")
	}
	at, overflow := bits.Add64(uint64(r.now)^1<<63, uint64(ev.AfterMicros), 0)
	if overflow != 0 || int64(at^1<<63) > e.LatestMicros {
		return dberr.New(reasons.ValueOutOfRange, "the time of the extension plus the period of VISIBLE AFTER is after the end of the range of TIMESTAMP, so the event has no visible_at")
	}
	if !r.unschedule(s, t, e.EventID, ev) {
		return nil
	}
	ev.VisibleAt = int64(at ^ 1<<63)
	if r.addScheduled(s, t, e.EventID, ev) {
		r.putStats(t)
	}
	return nil
}

// truncate deletes the events of the tenant of s, and every key of its
// range. It keeps the next sequence number of s. With keepConsumers, it
// keeps the state of the Consumers for the tenant.
func (r *streamRun) truncate(id logentry.StreamID, tenant keyspace.Tenant, keepConsumers bool) {
	s := r.stream(id)
	if !r.shardStats(s) {
		return
	}
	t, ok := r.tenant(s, tenant)
	if !ok {
		return
	}
	if !keepConsumers && !r.truncateConsumers(s, t) {
		return
	}
	if t.has {
		st := t.stats
		if s.shard.VisibleCount < st.VisibleCount || s.shard.VisibleBytes < st.VisibleBytes || s.shard.ScheduledCount < st.ScheduledCount || s.shard.ScheduledBytes < st.ScheduledBytes {
			r.err = fmt.Errorf("stream %d has fewer events on the shard than a tenant has", s.id)
			return
		}
		s.shard.VisibleCount -= st.VisibleCount
		s.shard.VisibleBytes -= st.VisibleBytes
		s.shard.ScheduledCount -= st.ScheduledCount
		s.shard.ScheduledBytes -= st.ScheduledBytes
		s.shardDirty = true
		// The events of a Queue wait in the Queue, with no key among the
		// oldest visible events.
		if _, queue := queueOf(r.set, s.id); st.VisibleCount > 0 && !queue {
			r.dropAge(s, t)
		}
		if st.ScheduledCount > 0 {
			r.dropSched(s, t)
		}
		r.del(nil, minPosKey(s, t))
	}
	for _, k := range t.keys {
		delete(r.diff, k)
	}
	t.keys = nil
	for _, w := range []*runWindow{t.byVisible(), t.bySeq(), t.schedByTime(), t.schedBySeq()} {
		w.truncate()
	}
	t.has, t.minPosDirty, t.stats, t.statsDirty = false, false, keyspace.StreamTenantStats{}, true
	span := t.eventKeys.Span()
	r.truncated = append(r.truncated, span)
	r.writes = append(r.writes, commitrequest.Range{Lower: span.Start, Upper: span.End})
}

// finish moves the key of each tenant whose event at its lowest position
// the run deleted to the lowest position of its events that remain: the
// lower of the first visible event and the first scheduled event by
// sequence number, because the positions of the events of a tenant grow
// with their sequence numbers. It returns false when the run does not have
// what it needs.
func (r *streamRun) finish() bool {
	for _, s := range r.streams {
		for _, t := range s.tenants {
			if !t.minPosDirty {
				continue
			}
			pos, ok := r.lowestPos(s, t)
			if !ok {
				return false
			}
			if pos != t.stats.MinLivePos {
				r.del(nil, minPosKey(s, t))
				t.stats.MinLivePos = pos
				r.put(nil, minPosKey(s, t), t.part, false)
				r.putStats(t)
			}
			t.minPosDirty = false
		}
	}
	return true
}

// lowestPos returns the lowest position of the events of t, a tenant of s
// with events.
func (r *streamRun) lowestPos(s *runStream, t *runTenant) (uint64, bool) {
	pos := uint64(math.MaxUint64)
	if _, queue := queueOf(r.set, s.id); queue && t.stats.VisibleCount > 0 {
		low, ok := r.lowestQueued(s, t)
		if !ok {
			return 0, false
		}
		pos = low
	} else if t.stats.VisibleCount > 0 {
		kv, found, ok := r.first(t.bySeq())
		if !ok {
			return 0, false
		}
		if !found {
			r.err = fmt.Errorf("stream %d has a tenant with %d visible events and no event by sequence number", s.id, t.stats.VisibleCount)
			return 0, false
		}
		v, err := keyspace.DecodeStreamBySeqValue(kv.Value)
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return 0, false
		}
		pos = v.Pos
	}
	if t.stats.ScheduledCount > 0 {
		kv, found, ok := r.first(t.schedBySeq())
		if !ok {
			return 0, false
		}
		if !found {
			r.err = fmt.Errorf("stream %d has a tenant with %d scheduled events and no event by sequence number", s.id, t.stats.ScheduledCount)
			return 0, false
		}
		id, err := keyspace.DecodeStreamEventIDValue(kv.Value)
		if err != nil {
			r.err = fmt.Errorf("stream %d: %w", s.id, err)
			return 0, false
		}
		ev, found, ok := r.scheduledEvent(s, t, id)
		if !ok {
			return 0, false
		}
		if !found {
			r.err = fmt.Errorf("stream %d has a scheduled event by sequence number with no key by event ID", s.id)
			return 0, false
		}
		pos = min(pos, ev.Pos)
	}
	return pos, true
}

// lowestQueued returns the lowest position of the events of t, a tenant of
// the Queue s, that the Queue holds: the first of its events that are not
// settled by sequence number.
func (r *streamRun) lowestQueued(s *runStream, t *runTenant) (uint64, bool) {
	c, ok := r.consumerOf(uint64(s.id), s.id)
	if !ok {
		return 0, false
	}
	if c == nil {
		r.err = fmt.Errorf("queue %d has no definition of a queue in the catalog of the request", s.id)
		return 0, false
	}
	ct, ok := r.ctenant(c, t.tenant)
	if !ok {
		return 0, false
	}
	kv, found, ok := r.first(ct.unsettled(keyspace.BandInStream))
	if !ok {
		return 0, false
	}
	if !found {
		r.err = fmt.Errorf("queue %d has a tenant with %d events and no event that is not settled", s.id, t.stats.VisibleCount)
		return 0, false
	}
	u, err := keyspace.DecodeConsumerUnsettled(kv.Value)
	if err != nil {
		r.err = fmt.Errorf("queue %d: %w", s.id, err)
		return 0, false
	}
	return u.Pos, true
}

// noStreamRun is the run of a request with no StreamOps. It writes nothing.
var noStreamRun streamRun

// prepare decides the operations ops at the leader time now, without
// changing the cache: it deletes the events that are too old in each stream
// that gets an event, and then runs the operations in their order. It
// returns a nil run and no error when it does not have what it needs; the
// caller lets go of the token of serial, reads what loads wants, and decides
// the request again.
func (c *streamCache) prepare(ops []commitrequest.StreamOp, loads *streamLoads, now time.Time) (*streamRun, error) {
	if len(ops) == 0 {
		return &noStreamRun, nil
	}
	r, ok := c.newRun(loads, now)
	if !ok {
		return nil, nil
	}
	for _, op := range ops {
		e, ok := op.(commitrequest.StreamEmit)
		if !ok {
			continue
		}
		s := r.stream(e.Stream)
		if s.expiryDone {
			continue
		}
		s.expiryDone = true
		if e.Limits.HasMaxAge {
			if _, _, ok := r.expire(s, e.Limits.MaxAgeMicros, -1); !ok {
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
			r.truncate(op.Stream, tenantOf(op.HasTenant, op.TenantTypeID, op.Tenant), false)
		case commitrequest.StreamPurgeTenant:
			if !testport.Enabled || !testport.Defect(defectPurgeKeepsEvents) {
				r.truncate(op.Stream, keyspace.ForTenant(op.TenantTypeID, op.Tenant), testport.Enabled && testport.Defect(defectPurgeKeepsConsumerState))
			}
		case commitrequest.StreamExpire:
			if at, stays, _ := r.expire(r.stream(op.Stream), op.MaxAgeMicros, commitrequest.MaxExpiredEvents); stays && at <= math.MaxInt64-op.MaxAgeMicros {
				r.leave(at + op.MaxAgeMicros)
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
		}
		if err != nil {
			return nil, err
		}
		if r.missing || r.err != nil {
			return r.result()
		}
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
		c: c, loads: loads, now: at.UnixMicro(), at: at, byID: map[logentry.StreamID]*runStream{}, diff: map[string]diffValue{},
		set: set, cons: map[uint64]*runConsumer{},
	}, true
}

// prepareDetach decides a step of the drop of the Consumer id at the leader
// time now, as prepare decides operations. done is true when the step leaves
// no state of the Consumer to return.
func (c *streamCache) prepareDetach(id uint64, loads *streamLoads, now time.Time, droppedStreams []uint64) (run *streamRun, done bool, err error) {
	r, ok := c.newRun(loads, now)
	if !ok {
		return nil, false, nil
	}
	def, found := r.set.Consumer(id)
	if !found || slices.Contains(droppedStreams, uint64(def.Stream)) {
		return r, true, nil
	}
	r.c.cons.sched(id).dropping = true
	done = r.detach(id)
	if r.missing || r.err != nil {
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
	written := slices.Sorted(maps.Keys(r.diff))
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

// transitionOnly reports whether req does nothing but the changes over time
// of the Streams, the Consumers, and the Schedules: StreamExpire,
// StreamPromote, ConsumerDeliver, ConsumerExpire, ConsumerBackfill, and
// ScheduleFire. Its entry is empty when nothing changes, and then it makes
// no entry.
func transitionOnly(req commitrequest.Request) bool {
	if len(req.StreamOps) == 0 || len(req.Mutations) > 0 || len(req.Marks) > 0 || len(req.BitmapEdits) > 0 ||
		req.Finalize != nil || req.ChangesCatalog {
		return false
	}
	for _, op := range req.StreamOps {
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
	if r.dropped {
		testport.Scene(sceneDropOldest)
	}
	if r.expired {
		testport.Scene(sceneMaxAgeExpired)
	}
	for _, s := range r.streams {
		if s.emitted > 0 {
			c.cons.metrics.StreamEmitted(uint64(s.id), s.emitted)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(r.skipped)) {
		c.cons.metrics.ScheduleSkipped(id, r.skipped[id])
	}
	if len(r.streams) == 0 && !slices.ContainsFunc(mutations, touchesStreams) {
		c.applyConsumers(r)
		return
	}
	c.mu.Lock()
	ranges := writtenRanges(mutations)
	for _, span := range r.truncated {
		ranges = append(ranges, commitrequest.Range{Lower: span.Start, Upper: span.End})
	}
	c.invalidateLocked(lsn, ranges)
	written := slices.Sorted(maps.Keys(r.diff))
	c.dropLooseLocked(lsn, written, ranges)
	for _, k := range written {
		var v []byte
		if d := r.diff[k]; !d.del {
			v = d.value
			if v == nil {
				v = []byte{}
			}
		}
		c.putLocked(&streamItem{id: pointID([]byte(k)), key: []byte(k), value: v, lsn: lsn})
	}
	for _, s := range r.streams {
		for _, t := range s.tenants {
			if t.statsDirty {
				var v []byte
				if t.has {
					v = keyspace.EncodeStreamTenantStats(t.stats)
				}
				c.putLocked(&streamItem{id: pointID(t.statsKey), key: t.statsKey, value: v, lsn: lsn})
			}
			for _, w := range t.windows {
				if w != nil {
					c.replayLocked(w, lsn)
				}
			}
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
		c.replayLocked(s.scheds, lsn)
	}
	for _, rc := range r.consList {
		for _, t := range rc.tenants {
			for _, w := range t.windows {
				if w != nil {
					c.replayLocked(w, lsn)
				}
			}
		}
		c.replayLocked(rc.dlqAge, lsn)
	}
	c.mu.Unlock()
	c.applyConsumers(r)
}

// dropLooseLocked drops each loose window that a key of written, which is in
// increasing order, or a range of ranges falls in, and raises the floor to
// lsn.
func (c *streamCache) dropLooseLocked(lsn logentry.LSN, written []string, ranges []commitrequest.Range) {
	if len(written) == 0 && len(ranges) == 0 {
		return
	}
	c.looseFloor = max(c.looseFloor, lsn)
	if len(c.loose) == 0 {
		return
	}
	for _, id := range slices.Sorted(maps.Keys(c.loose)) {
		it := c.loose[id]
		i, _ := slices.BinarySearch(written, string(it.key))
		hit := i < len(written) && written[i] < string(it.end)
		for _, rg := range ranges {
			hit = hit || (bytes.Compare(it.key, rg.Upper) < 0 && bytes.Compare(rg.Lower, it.end) < 0)
		}
		if hit {
			c.dropLocked(it)
			c.floor = max(c.floor, lsn)
		}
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
			ranges = append(ranges, commitrequest.Point(keyspace.StreamEndKey(uint64(m.Stream))))
		case logentry.StreamDelete:
			ranges = append(ranges, commitrequest.Point(keyspace.StreamEndKey(uint64(m.Stream))))
		}
	}
	return ranges
}

// invalidateLocked drops each item whose key or range one of ranges holds,
// and raises the floor to lsn.
func (c *streamCache) invalidateLocked(lsn logentry.LSN, ranges []commitrequest.Range) {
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
				c.dropLocked(cur)
				break
			}
		}
		cur = next
	}
	c.floor = max(c.floor, lsn)
}
