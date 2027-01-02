package adjudicator

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

// hasReason reports whether err is an error of the DB with the reason r.
func hasReason(err error, r reasons.Error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == r
}

// streamClock is a clock that a test moves. It counts reads of its wall time.
type streamClock struct {
	mu      sync.Mutex
	now     time.Time
	elapsed time.Duration
	reads   int
	// tick is the advance of the clock at each read of Now.
	tick time.Duration
}

func (c *streamClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reads++
	now := c.now
	c.now = c.now.Add(c.tick)
	return clock.WallOf(now)
}

func (c *streamClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

func (c *streamClock) readCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads
}

func (c *streamClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	c.elapsed += d
}

// readState opens a read of the state after the last entry of the journal,
// at the LSN from or later, and counts it in views. The read holds the lock
// of cs until it closes, so that it reads one state.
func (cs *chunkStore) readState(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
	cs.mu.Lock()
	cs.views++
	if cs.readErr != nil {
		err := cs.readErr
		cs.mu.Unlock()
		return nil, err
	}
	cs.applyLocked()
	return &chunkStateRead{cs: cs, from: from, at: max(cs.applied, from)}, nil
}

// chunkStateRead is a read of the state of a chunkStore, as readState opens
// it.
type chunkStateRead struct {
	cs       *chunkStore
	from, at logentry.LSN
}

func (r *chunkStateRead) LSN() logentry.LSN { return r.at }

func (r *chunkStateRead) Get(key []byte) (opt.Val[[]byte], error) {
	cs := r.cs
	cs.reads = append(cs.reads, chunkRead{key: string(key), from: r.from})
	cs.stateEntries++
	return valueAt(cs.chunks, key), nil
}

func (r *chunkStateRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	cs := r.cs
	cs.reads = append(cs.reads, chunkRead{key: string(lower), from: r.from})
	cs.rangeLimits = append(cs.rangeLimits, limit)
	cs.scans = append(cs.scans, chunkScan{lower: string(lower), upper: string(upper), limit: limit})
	out := []commitrequest.KeyValue{}
	i, _ := slices.BinarySearch(cs.keys, string(lower))
	for ; i < len(cs.keys) && cs.keys[i] < string(upper) && len(out) < limit; i++ {
		out = append(out, commitrequest.KeyValue{Key: []byte(cs.keys[i]), Value: bytes.Clone(cs.chunks[cs.keys[i]])})
	}
	cs.stateEntries += 1 + len(out)
	return out, nil
}

func (r *chunkStateRead) Close() error {
	r.cs.mu.Unlock()
	return nil
}

// viewCount returns the number of the reads that readState opened.
func (cs *chunkStore) viewCount() int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.views
}

// stateEntryCount returns the number of state entries read through readState
// (1 per Get, and 1 plus the returned entries per Scan).
func (cs *chunkStore) stateEntryCount() int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.stateEntries
}

// streamEnv is an Adjudicator over a journal and a state in memory.
type streamEnv struct {
	j   *journal
	cs  *chunkStore
	clk *streamClock
	a   *Adjudicator
	ids uint64
}

// newStreamEnv returns a streamEnv whose cache of the state of the Streams
// has the budget cacheBytes, or the default budget for 0.
func newStreamEnv(cacheBytes int64) *streamEnv {
	j := newJournal(0)
	e := &streamEnv{j: j, cs: newChunkStore(j), clk: &streamClock{now: t0}}
	e.a = Start(Config{Journal: j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: e.cs.readState, MaxStreamCacheBytes: cacheBytes, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.WallNow().Time()) }})
	return e
}

// emit returns an EMIT of an event with a payload of size bytes for the
// tenant of the stream, or for no tenant when tenant is "".
func (e *streamEnv) emit(stream logentry.StreamID, tenant string, size int, lim commitrequest.StreamLimits) commitrequest.StreamEmit {
	e.ids++
	return commitrequest.StreamEmit{Stream: stream, Limits: lim, Event: logentry.StreamEvent{
		EventID: emitID(e.ids), HasTenant: tenant != "", TenantTypeID: testTenantType, Tenant: tenant,
		Headers: []logentry.StreamHeader{{Name: "h", Value: logentry.NewEventText("v")}},
		Payload: logentry.NewEventBytes(bytes.Repeat([]byte{'p'}, size-2)),
	}}
}

// emitID returns the event ID of the nth event that emit gave. The IDs do
// not sort as the events were emitted, so a test sees an order of event IDs
// in place of the order of the sequence numbers.
func emitID(n uint64) [16]byte {
	m := (n * 0x9e3779b1) & 0xffffff
	var id [16]byte
	id[0], id[13], id[14], id[15] = 0x01, byte(m>>16), byte(m>>8), byte(m)
	return id
}

// latestMicros is the end of the range of TIMESTAMP, 9999-12-31T23:59:59.999999Z.
const latestMicros = 253402300799999999

// at returns e with the schedule VISIBLE AT the time at, in microseconds.
func at(e commitrequest.StreamEmit, at int64, token uint64) commitrequest.StreamEmit {
	e.Schedule = commitrequest.Schedule{Kind: commitrequest.ScheduleAt, AtMicros: ids.EpochMicros(at), LatestMicros: latestMicros, Token: token}
	return e
}

// after returns e with the schedule VISIBLE AFTER the period d.
func after(e commitrequest.StreamEmit, d time.Duration, token uint64) commitrequest.StreamEmit {
	e.Schedule = commitrequest.Schedule{Kind: commitrequest.ScheduleAfter, AfterMicros: ids.DurationMicros(d.Microseconds()), LatestMicros: latestMicros, Token: token}
	return e
}

// named returns e with the name name, which ignores a conflict when ignore
// is true.
func named(e commitrequest.StreamEmit, name string, ignore bool) commitrequest.StreamEmit {
	e.Event.HasName, e.Event.Name = true, logentry.NewEventText(name)
	if ignore {
		e.Schedule.NameConflict = commitrequest.NameConflictIgnore
	} else {
		e.Schedule.NameConflict = commitrequest.NameConflictFail
	}
	return e
}

// cancelOf returns a CANCEL of the event of the scheduled EMIT e.
func cancelOf(e commitrequest.StreamEmit) commitrequest.StreamCancel {
	kind := commitrequest.ReceiptObjectStream
	if e.Limits.IsQueue {
		kind = commitrequest.ReceiptObjectQueue
	}
	target, err := commitrequest.NewReceiptTarget(kind, dberr.Qualified(testTargetIdent("public"), testTargetIdent(fmt.Sprintf("s%d", e.Stream))))
	if err != nil {
		panic(err)
	}
	return commitrequest.StreamCancel{Stream: e.Stream, Tenant: tenantOfParts(e.Event.HasTenant, ids.TenantTypeID(e.Event.TenantTypeID), e.Event.Tenant), EventID: e.Event.EventID, Token: e.Schedule.Token, Target: target}
}

// commitOps commits the operations as one request.
func (e *streamEnv) commitOps(t *testing.T, ops ...commitrequest.StreamOp) (Answer, error) {
	t.Helper()
	ans, err := e.a.Commit(t.Context(), Request{Snapshot: e.j.last, StreamOps: ops})
	if err == nil && ans.Kind == Committed && ans.LSN != 0 {
		e.a.Release(ans.Ticket)
	}
	return ans, err
}

func (e *streamEnv) mustCommit(t *testing.T, ops ...commitrequest.StreamOp) Answer {
	t.Helper()
	ans, err := e.commitOps(t, ops...)
	if err != nil || ans.Kind != Committed {
		t.Fatalf("commit of %d stream operations = %+v, %v, want Committed", len(ops), ans, err)
	}
	return ans
}

func (e *streamEnv) nextNow() int64 {
	return e.clk.WallNow().Time().UnixMicro()
}

// streamKeys returns the keys of the kinds stream_event and stream_meta of
// the state, and their values.
func (e *streamEnv) streamKeys() map[string][]byte {
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	out := map[string][]byte{}
	for k, v := range e.cs.chunks {
		if kind, ok := keys.KindOf([]byte(k)); ok && (kind == keys.StreamEvent || kind == keys.StreamMeta) {
			out[k] = v
		}
	}
	return out
}

// modelEvent is an event of the model of the state of the Streams.
type modelEvent struct {
	tenant     string
	seq        uint64
	emitted    int64
	visible    int64
	stamp      int64
	placeStamp int64
	scheduled  bool
	pos        uint64
	size       uint64
	id         [16]byte
	token      uint64
	after      int64
	hasName    bool
	name       string
}

// visibleEvent returns the visible event of the model of the nth EMIT of
// emit, which was emitted and became visible at at.
func visibleEvent(n uint64, tenant string, seq uint64, at int64, pos, size uint64) modelEvent {
	return modelEvent{tenant: tenant, seq: seq, emitted: at, visible: at, stamp: at, placeStamp: at, pos: pos, size: size, id: emitID(n)}
}

// modelStream is a stream of the model: its events in the order of their
// sequence numbers.
type modelStream struct {
	nextSeq     uint64
	end         uint64
	emitted     bool
	diffPending opt.Val[streamkey.DiffPending]
	events      []modelEvent
	deleted     []uint64
	maxDelay    map[string]ids.DurationMicros
}

// streamModel is what the state of the Streams of one shard must be after
// the requests that committed.
type streamModel map[logentry.StreamID]*modelStream

func (m streamModel) clone() streamModel {
	out := streamModel{}
	for id, s := range m {
		c := *s
		c.events, c.deleted = slices.Clone(s.events), slices.Clone(s.deleted)
		c.maxDelay = maps.Clone(s.maxDelay)
		out[id] = &c
	}
	return out
}

func (m streamModel) stream(id logentry.StreamID) *modelStream {
	if s, ok := m[id]; ok {
		return s
	}
	s := &modelStream{nextSeq: 1, maxDelay: map[string]ids.DurationMicros{}}
	m[id] = s
	return s
}

// removeOldest removes the oldest visible event of s that keep accepts, and
// reports whether there was one.
func (s *modelStream) removeOldest(keep func(modelEvent) bool) bool {
	best := -1
	for i, ev := range s.events {
		if ev.scheduled || !keep(ev) {
			continue
		}
		if b := s.events[max(best, 0)]; best < 0 || ev.visible < b.visible || (ev.visible == b.visible && ev.seq < b.seq) {
			best = i
		}
	}
	if best < 0 {
		return false
	}
	tenant := s.events[best].tenant
	s.deleted = append(s.deleted, s.events[best].pos)
	s.events = slices.Delete(s.events, best, best+1)
	if !slices.ContainsFunc(s.events, func(ev modelEvent) bool { return ev.tenant == tenant }) {
		delete(s.maxDelay, tenant)
	}
	return true
}

func (s *modelStream) size(keep func(modelEvent) bool) uint64 {
	var n uint64
	for _, ev := range s.events {
		if keep(ev) {
			n += ev.size
		}
	}
	return n
}

// promoteWithStamps makes the scheduled events of s whose visible_at is at or
// before the entry date now visible in batches of
// commitrequest.MaxPromotedEvents, using stamps[i] for batch i when provided
// (or now + i otherwise), and returns the number of promotion entries written.
func (s *modelStream) promoteWithStamps(now int64, stamps []int64) int {
	var due []int
	for i, ev := range s.events {
		if ev.scheduled && ev.visible <= now {
			due = append(due, i)
		}
	}
	if len(due) == 0 {
		return 0
	}
	slices.SortFunc(due, func(a, b int) int {
		ea, eb := s.events[a], s.events[b]
		if ea.visible != eb.visible {
			return cmp.Compare(ea.visible, eb.visible)
		}
		return cmp.Compare(ea.seq, eb.seq)
	})
	entries := 0
	for len(due) > 0 {
		batch := due[:min(len(due), commitrequest.MaxPromotedEvents)]
		stamp := now + int64(entries)
		if entries < len(stamps) {
			stamp = stamps[entries]
		}
		for _, idx := range batch {
			s.events[idx].scheduled = false
			s.events[idx].placeStamp = stamp
		}
		due = due[len(batch):]
		entries++
	}
	return entries
}

// modelEffect is what the model says a request does: the state after it,
// the number of the entries of the promotions before it, and the reason of
// its rejection when ok is false. promoted is the state after the
// promotions, which a rejected request leaves.
type modelEffect struct {
	next, promoted streamModel
	promotions     int
	ignored        []bool
	reason         reasons.Error
	ok             bool
}

// apply returns what a request with the operations ops that commits at now
// does to the state of m.
func (m streamModel) apply(ops []commitrequest.StreamOp, now int64) modelEffect {
	return m.applyWithStamps(ops, nil, now)
}

// applyActual replays ops against m using the exact LeaderTime recorded on
// each appended promotion entry after beforeLSN and on ans (or fallback when
// no entry was appended).
func (m streamModel) applyActual(t *testing.T, e *streamEnv, ops []commitrequest.StreamOp, beforeLSN logentry.LSN, ans Answer, err error, fallback int64) modelEffect {
	t.Helper()
	last := e.j.last
	promCount := int(last - beforeLSN)
	hasCommit := err == nil && ans.LSN != 0
	if hasCommit {
		allPromote := len(ops) > 0 && !slices.ContainsFunc(ops, func(op commitrequest.StreamOp) bool {
			_, ok := op.(commitrequest.StreamPromote)
			return !ok
		})
		if !allPromote {
			promCount--
		}
	}
	var promStamps []int64
	for i := range promCount {
		promStamps = append(promStamps, e.j.entry(t, beforeLSN+logentry.LSN(i+1)).LeaderTime.Time().UnixMicro())
	}
	commitNow := fallback
	commitStamp := fallback
	if hasCommit && !ans.CommitTime.IsZero() {
		commitNow = ans.CommitTime.UnixMicro()
		commitStamp = ans.CommitStamp.Time().UnixMicro()
	} else if len(promStamps) > 0 {
		commitNow = e.j.entry(t, beforeLSN+logentry.LSN(len(promStamps))).EntryDate().Time().UnixMicro()
		commitStamp = promStamps[len(promStamps)-1]
	}
	return m.applyWithStamp(ops, promStamps, commitStamp, commitNow)
}

// applyWithStamps replays ops against m using the exact WAL stamps of each
// promotion entry (when promStamps is non-empty) and now.
func (m streamModel) applyWithStamps(ops []commitrequest.StreamOp, promStamps []int64, now int64) modelEffect {
	return m.applyWithStamp(ops, promStamps, now, now)
}

// applyWithStamp replays ops against m using promStamps for promotion entries,
// commitStamp as the commit stamp of the request entry, and now as its date.
func (m streamModel) applyWithStamp(ops []commitrequest.StreamOp, promStamps []int64, commitStamp, now int64) modelEffect {
	promoted := m.clone()
	var fx modelEffect
	var seen []logentry.StreamID
	for _, op := range ops {
		id, _ := op.StreamID()
		if !slices.Contains(seen, id) {
			seen = append(seen, id)
		}
	}
	slices.Sort(seen)
	for _, id := range seen {
		if s, ok := promoted[id]; ok {
			var rest []int64
			if fx.promotions < len(promStamps) {
				rest = promStamps[fx.promotions:]
			}
			n := s.promoteWithStamps(now+int64(fx.promotions), rest)
			fx.promotions += n
		}
	}
	if len(promStamps) == 0 && commitStamp == now {
		commitStamp += int64(fx.promotions)
	}
	fx.promoted = promoted
	out := promoted.clone()
	expired := map[logentry.StreamID]bool{}
	for _, op := range ops {
		e, ok := op.(commitrequest.StreamEmit)
		if !ok || expired[e.Stream] {
			continue
		}
		expired[e.Stream] = true
		maxAge, hasMaxAge := e.Limits.MaxAge.Get()
		if !hasMaxAge {
			continue
		}
		s := out.stream(e.Stream)
		for s.removeOldest(func(ev modelEvent) bool { return ev.visible <= now-int64(maxAge) }) {
		}
	}
	reject := func(r reasons.Error) modelEffect {
		fx.reason = r
		return fx
	}
	for _, op := range ops {
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			s, lim, tenant := out.stream(op.Stream), op.Limits, op.Event.Tenant
			ofTenant := func(ev modelEvent) bool { return ev.tenant == tenant }
			if op.Event.HasName && slices.ContainsFunc(s.events, func(ev modelEvent) bool {
				return ev.scheduled && ev.tenant == tenant && ev.hasName && ev.name == op.Event.Name.Raw()
			}) {
				if op.Schedule.NameConflict != commitrequest.NameConflictIgnore {
					return reject(reasons.NamedEventExists)
				}
				fx.ignored = append(fx.ignored, true)
				continue
			}
			fx.ignored = append(fx.ignored, false)
			visible, sch := now, op.Schedule
			switch {
			case sch.Kind == commitrequest.ScheduleAt && sch.AtMicros > ids.EpochMicros(now):
				visible = int64(sch.AtMicros)
			case sch.Kind == commitrequest.ScheduleAfter && sch.AfterMicros > 0:
				if int64(sch.AfterMicros) > int64(sch.LatestMicros)-now {
					return reject(reasons.ValueOutOfRange)
				}
				visible = int64(ids.DurationMicros(now) + sch.AfterMicros)
			}
			size := op.Event.Size()
			all := func(modelEvent) bool { return true }
			if most, ok := lim.MaxSizePerTenant.Get(); ok && op.Event.HasTenant {
				for lim.DropOldest && s.size(ofTenant)+size > most && s.removeOldest(ofTenant) {
				}
				if s.size(ofTenant)+size > most {
					return reject(reasons.TenantQuotaExceeded)
				}
			}
			if most, ok := lim.MaxSize.Get(); ok {
				for lim.DropOldest && s.size(all)+size > most && s.removeOldest(all) {
				}
				if s.size(all)+size > most {
					return reject(reasons.BufferFull)
				}
			}
			ev := modelEvent{
				tenant: tenant, seq: s.nextSeq, emitted: now, visible: visible, stamp: commitStamp, placeStamp: commitStamp, scheduled: visible > now, pos: s.end, size: size,
				id: op.Event.EventID, token: sch.Token, hasName: op.Event.HasName, name: op.Event.Name.Raw(),
			}
			if sch.Kind == commitrequest.ScheduleAfter {
				ev.after = int64(sch.AfterMicros)
			}
			if s.maxDelay == nil {
				s.maxDelay = map[string]ids.DurationMicros{}
			}
			s.maxDelay[tenant] = max(s.maxDelay[tenant], ids.Stamp(commitStamp).DelaySince(ids.EpochMicros(now)))
			s.events = append(s.events, ev)
			s.nextSeq++
			s.end++
			s.emitted = true
		case commitrequest.StreamTruncate:
			s := out.stream(op.Stream)
			tenant := tenantID(op.Tenant)
			if slices.ContainsFunc(s.events, func(ev modelEvent) bool { return ev.tenant == tenant }) {
				s.diffPending = opt.Some(streamkey.NextDiffPending(s.diffPending))
				s.events = slices.DeleteFunc(s.events, func(ev modelEvent) bool { return ev.tenant == tenant })
			}
			delete(s.maxDelay, tenant)
		case commitrequest.StreamPurgeTenant:
			s := out.stream(op.Stream)
			if slices.ContainsFunc(s.events, func(ev modelEvent) bool { return ev.tenant == op.Tenant }) {
				s.diffPending = opt.Some(streamkey.NextDiffPending(s.diffPending))
				s.events = slices.DeleteFunc(s.events, func(ev modelEvent) bool { return ev.tenant == op.Tenant })
			}
			delete(s.maxDelay, op.Tenant)
		case commitrequest.StreamExpire:
			s := out.stream(op.Stream)
			for n := 0; n < commitrequest.MaxExpiredEvents && s.removeOldest(func(ev modelEvent) bool {
				return ids.DurationMicros(ev.visible) <= ids.DurationMicros(now)-op.MaxAgeMicros
			}); n++ {
			}
		case commitrequest.StreamPromote:
			// Due events were promoted before the request ran.
		case commitrequest.StreamCancel:
			s := out.stream(op.Stream)
			i := slices.IndexFunc(s.events, func(ev modelEvent) bool {
				return ev.scheduled && ev.tenant == tenantID(op.Tenant) && ev.id == op.EventID && ev.token == op.Token
			})
			if i < 0 {
				return reject(reasons.ReceiptInvalid)
			}
			tenant := s.events[i].tenant
			s.deleted = append(s.deleted, s.events[i].pos)
			s.events = slices.Delete(s.events, i, i+1)
			if !slices.ContainsFunc(s.events, func(ev modelEvent) bool { return ev.tenant == tenant }) {
				delete(s.maxDelay, tenant)
			}
		}
	}
	fx.next, fx.ok = out, true
	return fx
}

// tenantKey returns the Tenant of a tenant of the model.
func tenantKey(tenant string) keyspace.Tenant { return tenantOf(tenant != "", testTenantType, tenant) }

// keysOf returns the keys of the kinds stream_event and stream_meta that the
// state of m has, and their values.
func (m streamModel) keysOf(t *testing.T) map[string][]byte {
	t.Helper()
	must := func(k []byte, err error) string {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return string(k)
	}
	out := map[string][]byte{}
	for id, s := range m {
		sid := id
		var shard streamkey.StreamShardStats
		stats := map[string]*streamkey.StreamTenantStats{}
		firstPlace := map[string]struct {
			stamp   int64
			visible int64
			seq     uint64
		}{}
		for _, ev := range s.events {
			tn := tenantKey(ev.tenant)
			ref := streamkey.StreamEventRef{Pos: ids.StreamPos(ev.pos), Size: uint32(ev.size)}
			st, ok := stats[ev.tenant]
			if !ok {
				st = &streamkey.StreamTenantStats{MinLivePos: ids.StreamPos(ev.pos)}
				stats[ev.tenant] = st
			}
			st.MinLivePos = min(st.MinLivePos, ids.StreamPos(ev.pos))
			idValue := streamkey.EncodeStreamEventIDValue(ev.id)
			if ev.scheduled {
				out[must(streamkey.StreamSchedByIDKey(sid, tn, ev.id))] = streamkey.EncodeStreamScheduled(streamkey.StreamScheduled{
					StreamEventRef: ref, Seq: ids.StreamSeq(ev.seq), Stamp: ids.Stamp(ev.stamp), EmittedAt: ids.EpochMicros(ev.emitted), VisibleAt: ids.EpochMicros(ev.visible), AfterMicros: ids.DurationMicros(ev.after), Token: ev.token,
					Name: optionalOf(ev.hasName, ev.name),
				})
				out[must(streamkey.StreamSchedByTimeKey(sid, tn, ids.EpochMicros(ev.visible), ids.StreamSeq(ev.seq)))] = idValue
				if ev.hasName {
					out[must(streamkey.StreamSchedByNameKey(sid, tn, ev.name))] = idValue
				}
				out[must(streamkey.StreamSchedBySeqKey(sid, tn, ids.StreamSeq(ev.seq)))] = idValue
				out[must(streamkey.StreamSchedByEmittedAtKey(sid, tn, ids.EpochMicros(ev.emitted), ids.StreamSeq(ev.seq)))] = idValue
				if st.ScheduledCount == 0 || ids.EpochMicros(ev.visible) < st.NextScheduledAt || (ids.EpochMicros(ev.visible) == st.NextScheduledAt && ids.StreamSeq(ev.seq) < st.NextScheduledSeq) {
					st.NextScheduledAt, st.NextScheduledSeq = ids.EpochMicros(ev.visible), ids.StreamSeq(ev.seq)
				}
				st.ScheduledCount++
				st.ScheduledBytes += ev.size
				shard.ScheduledCount++
				shard.ScheduledBytes += ev.size
				continue
			}
			out[must(streamkey.StreamBySeqKey(sid, tn, ids.StreamSeq(ev.seq)))] = streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: ref, Stamp: ids.Stamp(ev.stamp), EmittedAt: ids.EpochMicros(ev.emitted), VisibleAt: ids.EpochMicros(ev.visible)})
			out[must(streamkey.StreamByEmittedAtKey(sid, tn, ids.EpochMicros(ev.emitted), ids.StreamSeq(ev.seq)))] = streamkey.EncodeStreamByEmittedAtValue(streamkey.StreamByEmittedAtValue{StreamEventRef: ref, VisibleAt: ids.EpochMicros(ev.visible)})
			out[must(streamkey.StreamByVisibleAtKey(sid, tn, ids.Stamp(ev.placeStamp), ids.EpochMicros(ev.visible), ids.StreamSeq(ev.seq)))] = streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{StreamEventRef: ref, EmittedAt: ids.EpochMicros(ev.emitted), EventID: ev.id})
			if st.VisibleCount == 0 || ev.placeStamp < firstPlace[ev.tenant].stamp || (ev.placeStamp == firstPlace[ev.tenant].stamp && (ev.visible < firstPlace[ev.tenant].visible || (ev.visible == firstPlace[ev.tenant].visible && ev.seq < firstPlace[ev.tenant].seq))) {
				firstPlace[ev.tenant] = struct {
					stamp   int64
					visible int64
					seq     uint64
				}{ev.placeStamp, ev.visible, ev.seq}
				st.OldestVisibleAt, st.OldestVisibleSeq = ids.EpochMicros(ev.visible), ids.StreamSeq(ev.seq)
			}
			st.VisibleCount++
			st.VisibleBytes += ev.size
			shard.VisibleCount++
			shard.VisibleBytes += ev.size
		}
		if s.emitted {
			shard.NextSeq = ids.StreamSeq(s.nextSeq)
			out[string(streamkey.StreamShardStatsKey(sid))] = streamkey.EncodeStreamShardStats(shard)
		}
		if dp, ok := s.diffPending.Get(); ok {
			out[string(streamkey.StreamDiffPendingKey(sid))] = streamkey.EncodeDiffPending(dp)
		}
		for tenant, st := range stats {
			st.MaxEmitDelay = s.maxDelay[tenant]
			out[must(streamkey.StreamTenantStatsKey(sid, tenantKey(tenant)))] = streamkey.EncodeStreamTenantStats(*st)
			part, err := streamkey.EncodeStreamTenantPart(tenantKey(tenant))
			if err != nil {
				t.Fatal(err)
			}
			if st.VisibleCount > 0 {
				out[string(streamkey.StreamShardAgeKey(sid, st.OldestVisibleAt, st.OldestVisibleSeq))] = part
			}
			if st.ScheduledCount > 0 {
				out[string(streamkey.StreamShardSchedKey(sid, st.NextScheduledAt, st.NextScheduledSeq))] = part
			}
			out[string(streamkey.StreamShardMinPosKey(sid, st.MinLivePos, streamkey.StreamOwnerTenant))] = part
		}
	}
	return out
}

// check fails the test unless the state of e is the state of m: the keys of
// the Streams, their ends, and the events and the deleted positions of the
// Stream layer.
func (e *streamEnv) check(t *testing.T, m streamModel) {
	t.Helper()
	got, want := e.streamKeys(), m.keysOf(t)
	for k, v := range want {
		if g, ok := got[k]; !ok || !bytes.Equal(g, v) {
			t.Fatalf("the key %x is %x (%v), want %x", k, g, ok, v)
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			t.Fatalf("the state has the key %x with the value %x, which the model does not have", k, v)
		}
	}
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	for id, s := range m {
		st := e.cs.streams[id]
		var n uint64
		if st != nil {
			n = uint64(len(st.events))
		}
		if n != s.end {
			t.Fatalf("stream %d has %d events in the Stream layer, want %d", id, n, s.end)
		}
		value, found := e.cs.chunks[string(streamkey.StreamEndKey(id))]
		v := opt.None[[]byte]()
		if found {
			v = opt.Some(value)
		}
		if end, _ := decodeStreamEnd(v); end != s.end {
			t.Fatalf("stream %d has the end %d, want %d", id, end, s.end)
		}
		for _, p := range s.deleted {
			if !st.deleted[p] {
				t.Fatalf("stream %d did not delete the position %d", id, p)
			}
		}
		if st != nil && len(st.deleted) != len(s.deleted) {
			t.Fatalf("stream %d deleted %d positions, want %d", id, len(st.deleted), len(s.deleted))
		}
		for _, ev := range s.events {
			rec, err := logentry.DecodeStreamEvent(st.events[ev.pos])
			if err != nil {
				t.Fatal(err)
			}
			if rec.Seq != ids.StreamSeq(ev.seq) || rec.EmittedAt != ids.EpochMicros(ev.emitted) || rec.VisibleAt != ids.EpochMicros(ev.visible) || rec.Tenant != ev.tenant || rec.Size() != ev.size || rec.HasName != ev.hasName || rec.Name.Raw() != ev.name {
				t.Fatalf("stream %d has the event %+v at the position %d, want %+v", id, rec, ev.pos, ev)
			}
		}
	}
}

// checkEmits fails the test unless the answer ans to the request with the
// operations ops tells what the model gave each EMIT: whether it was
// ignored, and the receipt of each EMIT with a schedule.
func checkEmits(t *testing.T, ops []commitrequest.StreamOp, ans Answer, ignored []bool) {
	t.Helper()
	var emits []commitrequest.StreamEmit
	for _, op := range ops {
		if e, ok := op.(commitrequest.StreamEmit); ok {
			emits = append(emits, e)
		}
	}
	if len(ans.Emits) != len(emits) || len(ignored) != len(emits) {
		t.Fatalf("the answer has %d emits and the model %d, want %d", len(ans.Emits), len(ignored), len(emits))
	}
	for i, e := range emits {
		got := ans.Emits[i]
		if got.EventID != e.Event.EventID || got.Ignored != ignored[i] {
			t.Fatalf("emit %d = %+v, want the event %x ignored %v", i, got, e.Event.EventID, ignored[i])
		}
		if got.Ignored || e.Schedule.Kind == commitrequest.ScheduleNone {
			if got.Receipt != "" {
				t.Fatalf("emit %d has the receipt %q, want none", i, got.Receipt)
			}
			continue
		}
		r, err := streamkey.DecodeReceipt(got.Receipt)
		want := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: e.Stream, EventID: e.Event.EventID, Token: streamkey.NewReceiptToken(e.Schedule.Token), Tenant: tenantKey(e.Event.Tenant)}
		if err != nil || r != want {
			t.Fatalf("emit %d has the receipt %+v, %v, want %+v", i, r, err, want)
		}
	}
}

// The limits of the streams of the tests: one that deletes the oldest events
// at its limits and after 5 seconds, and one that rejects an event at its
// limits.
var (
	dropLimits   = commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](5_000_000), MaxSize: opt.Some[uint64](4000), MaxSizePerTenant: opt.Some[uint64](1500), DropOldest: true}
	rejectLimits = commitrequest.StreamLimits{MaxSize: opt.Some[uint64](5000), MaxSizePerTenant: opt.Some[uint64](2000)}
)

// Random requests of EMIT, scheduled EMIT with and without a name, CANCEL,
// TRUNCATE, PURGE TENANT, and the transitions on two streams leave the state
// that a model of the rules gives: the promotion of the due scheduled events
// before a request, which stays when the request is rejected, the expiry of
// the visible events before the limits, the deletion of the oldest visible
// events of the tenant and then of the shard, the scheduled events that
// count in the limits and that no limit deletes, the rejection of the tenant
// before the stream, the names of the scheduled events, the CANCEL of a
// scheduled event alone, and the sequence numbers that survive the
// deletions. After each request, each tenant with events has one key among
// the lowest positions, one among the oldest visible events when it has
// visible events, and one among the next scheduled events when it has
// scheduled events, and a tenant with no event, and a purged tenant, has
// none. The runs with a tiny cache read the state again for each decision.
func TestStreamOperationsKeepTheModelOfTheStreams(t *testing.T) {
	for _, cache := range []int64{0, 2 << 10, 64} {
		t.Run(fmt.Sprintf("cache %d bytes", cache), func(t *testing.T) {
			e := newStreamEnv(cache)
			rng := rand.New(rand.NewPCG(7, uint64(cache)))
			tenants := []string{"", "a", "b", "c"}
			model := streamModel{}
			var issued []commitrequest.StreamEmit
			seen := map[string]int{}
			for step := range 600 {
				e.clk.add(time.Duration(rng.IntN(1500)) * time.Millisecond)
				now := e.nextNow()
				var ops []commitrequest.StreamOp
				for range 1 + rng.IntN(3) {
					stream := logentry.StreamID(1 + rng.IntN(2))
					lim := dropLimits
					if stream == 2 {
						lim = rejectLimits
					}
					tenant := tenants[rng.IntN(len(tenants))]
					switch r := rng.IntN(30); {
					case r < 14:
						ops = append(ops, e.emit(stream, tenant, 10*(10+rng.IntN(60)), lim))
					case r < 20:
						op := e.emit(stream, tenant, 10*(10+rng.IntN(30)), lim)
						d := time.Duration(rng.IntN(12000)-2000) * time.Millisecond
						if rng.IntN(2) == 0 {
							op = at(op, now+d.Microseconds(), rng.Uint64())
						} else {
							op = after(op, d, rng.Uint64())
						}
						if rng.IntN(2) == 0 {
							op = named(op, fmt.Sprintf("n%d", rng.IntN(2)), rng.IntN(2) == 0)
						}
						issued = append(issued, op)
						ops = append(ops, op)
					case r < 24 && len(issued) > 0:
						// Mostly an event that the model has as scheduled,
						// and sometimes one that became visible, was
						// canceled or deleted, or a wrong token.
						pick := issued[rng.IntN(len(issued))]
						if live := slices.DeleteFunc(slices.Clone(issued), func(op commitrequest.StreamEmit) bool {
							s, ok := model[op.Stream]
							return !ok || !slices.ContainsFunc(s.events, func(ev modelEvent) bool { return ev.scheduled && ev.id == op.Event.EventID })
						}); len(live) > 0 && rng.IntN(4) != 0 {
							pick = live[rng.IntN(len(live))]
						}
						c := cancelOf(pick)
						if rng.IntN(8) == 0 {
							c.Token++
						}
						ops = append(ops, c)
					case r < 25:
						ops = append(ops, commitrequest.StreamTruncate{Stream: stream, Tenant: tenantOfParts(tenant != "", testTenantType, tenant)})
					case r < 26:
						ops = append(ops, commitrequest.StreamExpire{Stream: stream, MaxAgeMicros: 3_000_000})
					case r < 27:
						ops = append(ops, commitrequest.StreamPromote{Stream: stream})
					case tenant != "":
						ops = append(ops, commitrequest.StreamPurgeTenant{Stream: stream, TenantTypeID: testTenantType, Tenant: tenant})
					}
				}
				if len(ops) == 0 {
					continue
				}
				before := e.j.count()
				beforeLSN := e.j.last
				ans, err := e.commitOps(t, ops...)
				fx := model.applyActual(t, e, ops, beforeLSN, ans, err, now)
				seen["promotions"] += fx.promotions
				if !fx.ok {
					if !hasReason(err, fx.reason) || e.j.count() != before+fx.promotions {
						t.Fatalf("step %d: the request = %+v, %v, and %d entries, want %s and %d entries of promotions", step, ans, err, e.j.count()-before, fx.reason.Reason(), fx.promotions)
					}
					seen[fx.reason.Reason()]++
					model = fx.promoted
					e.check(t, model)
					continue
				}
				for _, op := range ops {
					if _, ok := op.(commitrequest.StreamCancel); ok {
						seen["cancel"]++
					}
				}
				for _, ig := range fx.ignored {
					if ig {
						seen["ignored"]++
					}
				}
				if err != nil || ans.Kind != Committed {
					t.Fatalf("step %d: the request = %+v, %v, want Committed", step, ans, err)
				}
				model = fx.next
				checkEmits(t, ops, ans, fx.ignored)
				e.check(t, model)
			}
			if e.a.streams.cache.Bytes() > e.a.streams.cache.MaxBytes() {
				t.Fatalf("the cache holds %d bytes, more than its budget of %d", e.a.streams.cache.Bytes(), e.a.streams.cache.MaxBytes())
			}
			for _, what := range []string{"promotions", "cancel", "ignored", "RECEIPT_INVALID", "NAMED_EVENT_EXISTS", "BUFFER_FULL", "TENANT_QUOTA_EXCEEDED"} {
				if seen[what] == 0 {
					t.Errorf("the requests had no %s: %v", what, seen)
				}
			}
			t.Logf("the requests had %v", seen)
		})
	}
}

// Concurrent EMITs to one stream, of one tenant and of others, all commit:
// an EMIT reads nothing, so it conflicts with no other. In the order of the
// LSNs, the sequence numbers of the stream grow from 1 with no gap, and the
// positions of the events follow each other.
func TestConcurrentEmitsGetIncreasingSequenceNumbers(t *testing.T) {
	e := newStreamEnv(0)
	const workers, steps = 8, 12
	reqs := make([][]Request, workers)
	for id := range workers {
		for step := range steps {
			tenant := []string{"", "a", "b"}[id%3]
			reqs[id] = append(reqs[id], Request{Snapshot: 0, StreamOps: []commitrequest.StreamOp{
				e.emit(9, tenant, 20, commitrequest.StreamLimits{}),
				e.emit(9, "a", 20+step, commitrequest.StreamLimits{}),
			}})
		}
	}
	calls := testworkers.Start(workers, func(id int) error {
		for step, req := range reqs[id] {
			ans, err := e.a.Commit(t.Context(), req)
			if err != nil {
				return fmt.Errorf("worker %d step %d: %w", id, step, err)
			}
			if ans.Kind != Committed || len(ans.Emits) != 2 {
				return fmt.Errorf("worker %d step %d = %+v, want Committed with 2 events", id, step, ans)
			}
			e.a.Release(ans.Ticket)
		}
		return nil
	})
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	var want uint64 = 1
	for lsn := logentry.LSN(1); lsn <= logentry.LSN(workers*steps); lsn++ {
		for _, m := range e.j.entry(t, lsn).Mutations {
			a, ok := m.(logentry.StreamAppend)
			if !ok {
				continue
			}
			if uint64(a.Position) != want-1 {
				t.Fatalf("the entry at LSN %d appends at the position %d, want %d", lsn, a.Position, want-1)
			}
			for _, raw := range a.Events {
				ev, err := logentry.DecodeStreamEvent(raw)
				if err != nil || ev.Seq != ids.StreamSeq(want) {
					t.Fatalf("the entry at LSN %d has the event %+v, %v, want the sequence number %d", lsn, ev, err, want)
				}
				want++
			}
		}
	}
	if want != 2*workers*steps+1 {
		t.Fatalf("the entries have %d events, want %d", want-1, 2*workers*steps)
	}
}

// An EMIT and a TRUNCATE write the keys of their events and the range of the
// tenant into the history, so a transaction that read the events of the
// tenant before them conflicts.
func TestTheWritesOfTheStreamsConflictWithTheirReaders(t *testing.T) {
	e := newStreamEnv(0)
	bySeq, err := streamkey.StreamBySeqSpan(3, keyspace.ForTenant(testTenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}
	read := []Range{{Lower: bySeq.Start, Upper: bySeq.End}}
	for name, op := range map[string]commitrequest.StreamOp{
		"an EMIT":    e.emit(3, "a", 10, commitrequest.StreamLimits{}),
		"a TRUNCATE": commitrequest.StreamTruncate{Stream: 3, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a")},
	} {
		snapshot := e.j.last
		e.mustCommit(t, op)
		ans := commit(t, e.a, Request{Snapshot: snapshot, Reads: read, Mutations: puts("x")})
		if ans.Kind != Aborted || ans.Reason != Conflict {
			t.Errorf("a read of the events of the tenant before %s = %+v, want a conflict", name, ans)
		}
		other := commit(t, e.a, Request{Snapshot: snapshot, Reads: []Range{Point(streamkey.StreamShardStatsKey(3))}, Mutations: puts("y")})
		if other.Kind != Committed {
			t.Errorf("a read of the counts of the shard before %s = %+v, want Committed", name, other)
		}
	}
}

// With REJECT, the limit of the tenant comes before the limit of the stream,
// and a rejected request writes no entry. An event with no tenant has no
// limit of a tenant.
func TestRejectRefusesTheEventBeforeTheEntry(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{MaxSize: opt.Some[uint64](1000), MaxSizePerTenant: opt.Some[uint64](600)}
	e.mustCommit(t, e.emit(1, "a", 500, lim), e.emit(1, "", 400, lim))
	before := e.j.count()
	for _, c := range []struct {
		name   string
		op     commitrequest.StreamEmit
		reason reasons.Error
	}{
		{"past both limits", e.emit(1, "a", 200, lim), reasons.TenantQuotaExceeded},
		{"past the limit of the stream", e.emit(1, "b", 200, lim), reasons.BufferFull},
		{"no tenant past the limit of the stream", e.emit(1, "", 200, lim), reasons.BufferFull},
	} {
		if ans, err := e.commitOps(t, c.op); !hasReason(err, c.reason) {
			t.Errorf("%s: the request = %+v, %v, want %s", c.name, ans, err, c.reason.Reason())
		}
	}
	if e.j.count() != before {
		t.Errorf("the rejected requests wrote %d entries", e.j.count()-before)
	}
	if ans := e.mustCommit(t, e.emit(1, "", 100, lim)); ans.Emits[0].Seq != 3 {
		t.Errorf("the next event got the sequence number %d, want 3", ans.Emits[0].Seq)
	}
}

// A stream that has given the highest sequence number takes no event.
func TestAStreamThatGaveEverySequenceNumberRejectsAnEvent(t *testing.T) {
	e := newStreamEnv(0)
	e.cs.put(string(streamkey.StreamShardStatsKey(4)), streamkey.EncodeStreamShardStats(streamkey.StreamShardStats{NextSeq: math.MaxUint64 - 1}))
	if ans := e.mustCommit(t, e.emit(4, "a", 10, commitrequest.StreamLimits{})); ans.Emits[0].Seq != math.MaxUint64-1 {
		t.Fatalf("the event got the sequence number %d, want %d", ans.Emits[0].Seq, uint64(math.MaxUint64-1))
	}
	if _, err := e.commitOps(t, e.emit(4, "b", 10, commitrequest.StreamLimits{})); !hasReason(err, reasons.ValueOutOfRange) {
		t.Fatalf("the request = %v, want VALUE_OUT_OF_RANGE", err)
	}
}

// The events of a request that are past max_age go before the limits, so an
// EMIT that a full stream would reject commits once the old events expire.
func TestMaxAgeDeletesTheOldEventsBeforeTheLimits(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](10_000_000), MaxSize: opt.Some[uint64](1000)}
	e.mustCommit(t, e.emit(1, "a", 600, lim))
	e.clk.add(5 * time.Second)
	ans2 := e.mustCommit(t, e.emit(1, "b", 300, lim))
	if _, err := e.commitOps(t, e.emit(1, "c", 300, lim)); !hasReason(err, reasons.BufferFull) {
		t.Fatalf("an EMIT to the full stream = %v, want BUFFER_FULL", err)
	}
	e.clk.add(5 * time.Second)
	ans3 := e.mustCommit(t, e.emit(1, "c", 300, lim))
	ev2 := visibleEvent(2, "b", 2, ans2.CommitTime.UnixMicro(), 1, 300)
	ev2.stamp, ev2.placeStamp = ans2.CommitStamp.Time().UnixMicro(), ans2.CommitStamp.Time().UnixMicro()
	ev3 := visibleEvent(4, "c", 3, ans3.CommitTime.UnixMicro(), 2, 300)
	ev3.stamp, ev3.placeStamp = ans3.CommitStamp.Time().UnixMicro(), ans3.CommitStamp.Time().UnixMicro()
	m := streamModel{1: {nextSeq: 4, end: 3, emitted: true, deleted: []uint64{0},
		maxDelay: map[string]ids.DurationMicros{
			"b": ans2.CommitStamp.DelaySince(ids.EpochMicrosOf(ans2.CommitTime)),
			"c": ans3.CommitStamp.DelaySince(ids.EpochMicrosOf(ans3.CommitTime)),
		},
		events: []modelEvent{ev2, ev3},
	}}
	e.check(t, m)
}

// A StreamExpire deletes the events that are past its max_age, oldest first,
// at most MaxExpiredEvents of them in one entry. A StreamExpire that finds
// no event past its max_age writes no entry.
func TestStreamExpireDeletesABoundedNumberOfEvents(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	m := streamModel{}
	const n = 2*commitrequest.MaxExpiredEvents + 500
	for i := range n {
		ops := []commitrequest.StreamOp{e.emit(1, []string{"a", "b", ""}[i%3], 10, none)}
		next := m.apply(ops, e.nextNow()).next
		e.mustCommit(t, ops...)
		m = next
		e.clk.add(time.Microsecond)
	}
	expire := commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: 1_000_000}
	before := e.j.count()
	if ans := e.mustCommit(t, expire); ans.LSN != 0 || e.j.count() != before {
		t.Fatalf("a StreamExpire with no event past its max_age = %+v and %d entries, want no entry", ans, e.j.count()-before)
	}
	if ans := e.mustCommit(t, commitrequest.StreamExpire{Stream: 9, MaxAgeMicros: 1}); ans.LSN != 0 || e.j.count() != before {
		t.Fatalf("a StreamExpire of a stream with no event = %+v, want no entry", ans)
	}
	e.clk.add(2 * time.Second)
	for _, left := range []int{n - commitrequest.MaxExpiredEvents, n - 2*commitrequest.MaxExpiredEvents, 0} {
		next := m.apply([]commitrequest.StreamOp{expire}, e.nextNow()).next
		if ans := e.mustCommit(t, expire); ans.LSN == 0 {
			t.Fatal("a StreamExpire with events past its max_age wrote no entry")
		}
		m = next
		e.check(t, m)
		if got := len(m[1].events); got != left {
			t.Fatalf("after the StreamExpire, the model has %d events, want %d", got, left)
		}
	}
	before = e.j.count()
	if ans := e.mustCommit(t, expire); ans.LSN != 0 || e.j.count() != before {
		t.Fatalf("a StreamExpire after every event expired = %+v and %d entries, want no entry", ans, e.j.count()-before)
	}
	if _, err := e.commitOps(t, commitrequest.StreamExpire{Stream: 1}); err == nil || !strings.Contains(err.Error(), "not more than 0") {
		t.Errorf("a StreamExpire with no max_age = %v, want an error", err)
	}
}

// DROP_OLDEST deletes the oldest events of the tenant for its limit, and then
// the oldest events of the shard, of any tenant, for the limit of the
// stream.
func TestDropOldestDeletesTheOldestEventsOfTheTenantAndThenOfTheShard(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{MaxSize: opt.Some[uint64](1000), MaxSizePerTenant: opt.Some[uint64](500), DropOldest: true}
	var answers []Answer
	for _, tenant := range []string{"x", "a", "a", "y"} {
		e.clk.add(time.Second)
		answers = append(answers, e.mustCommit(t, e.emit(1, tenant, 200, lim)))
	}
	// "a" has 400 bytes; 200 more pass its limit of 500, so its oldest event
	// goes, and not the older event of "x".
	e.clk.add(time.Second)
	ans5 := e.mustCommit(t, e.emit(1, "a", 200, lim))
	// The shard has 800 bytes; 450 more pass its limit of 1000, so the oldest
	// event of the shard, of "x", goes, and then the oldest of the shard
	// after it, of "a".
	e.clk.add(time.Second)
	ans6 := e.mustCommit(t, e.emit(1, "b", 450, lim))
	mk := func(n uint64, tenant string, seq uint64, ans Answer, pos, size uint64) modelEvent {
		ev := visibleEvent(n, tenant, seq, ans.CommitTime.UnixMicro(), pos, size)
		ev.stamp, ev.placeStamp = ans.CommitStamp.Time().UnixMicro(), ans.CommitStamp.Time().UnixMicro()
		return ev
	}
	e.check(t, streamModel{1: {nextSeq: 7, end: 6, emitted: true, deleted: []uint64{1, 0, 2},
		maxDelay: map[string]ids.DurationMicros{
			"y": answers[3].CommitStamp.DelaySince(ids.EpochMicrosOf(answers[3].CommitTime)),
			"a": max(answers[1].CommitStamp.DelaySince(ids.EpochMicrosOf(answers[1].CommitTime)), answers[2].CommitStamp.DelaySince(ids.EpochMicrosOf(answers[2].CommitTime)), ans5.CommitStamp.DelaySince(ids.EpochMicrosOf(ans5.CommitTime))),
			"b": ans6.CommitStamp.DelaySince(ids.EpochMicrosOf(ans6.CommitTime)),
		},
		events: []modelEvent{
			mk(4, "y", 4, answers[3], 3, 200),
			mk(5, "a", 5, ans5, 4, 200),
			mk(6, "b", 6, ans6, 5, 450),
		},
	}})
}

// An EMIT before a TRUNCATE of its tenant in one request leaves no event,
// and an EMIT after it leaves its event. The sequence numbers go on after a
// TRUNCATE and a PURGE TENANT, and a purged tenant leaves no key.
func TestTruncateAndPurgeKeepTheOrderOfTheRequest(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	e.mustCommit(t, e.emit(1, "a", 100, none), e.emit(1, "b", 100, none))
	e.mustCommit(t, e.emit(1, "a", 100, none), commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a")})
	ans := e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "b")}, e.emit(1, "b", 120, none))
	if ans.Emits[0].Seq != 4 {
		t.Fatalf("the event after the TRUNCATE got the sequence number %d, want 4", ans.Emits[0].Seq)
	}
	at := ans.CommitTime.UnixMicro()
	ev := visibleEvent(4, "b", 4, at, 3, 120)
	ev.stamp, ev.placeStamp = ans.CommitStamp.Time().UnixMicro(), ans.CommitStamp.Time().UnixMicro()
	e.check(t, streamModel{1: {nextSeq: 5, end: 4, emitted: true, diffPending: opt.Some(streamkey.DiffPending{}),
		maxDelay: map[string]ids.DurationMicros{"b": ans.CommitStamp.DelaySince(ids.EpochMicrosOf(ans.CommitTime))},
		events:   []modelEvent{ev},
	}})

	e.mustCommit(t, e.emit(1, "a", 100, none), e.emit(2, "a", 100, none))
	e.mustCommit(t, commitrequest.StreamPurgeTenant{Stream: 1, TenantTypeID: testTenantType, Tenant: "a"}, commitrequest.StreamPurgeTenant{Stream: 2, TenantTypeID: testTenantType, Tenant: "a"})
	for k := range e.streamKeys() {
		if kind, _ := keys.KindOf([]byte(k)); kind == keys.StreamEvent {
			if _, tenant, _, err := streamkey.DecodeStreamEventPrefix([]byte(k)); err == nil && tenant == keyspace.ForTenant(testTenantType, "a") {
				t.Errorf("the purged tenant has the key %x", k)
			}
		} else if _, _, _, err := streamkey.DecodeStreamShardAgeKey([]byte(k)); err == nil {
			if tenant, _ := streamkey.DecodeStreamTenantPart(e.streamKeys()[k]); tenant == keyspace.ForTenant(testTenantType, "a") {
				t.Errorf("the purged tenant is in the oldest event %x", k)
			}
		}
	}
	if ans := e.mustCommit(t, e.emit(2, "a", 100, none)); ans.Emits[0].Seq != 2 {
		t.Errorf("the event after the PURGE TENANT got the sequence number %d, want 2", ans.Emits[0].Seq)
	}
}

// EmitCompletion gets the sequence numbers, times, and commit position of the
// events before the entry, and the entry ends with its record put. When it
// fails, the request writes no entry and gives no number away.
func TestEmitCompletionSeesTheEventsBeforeTheEntry(t *testing.T) {
	e := newStreamEnv(0)
	e.clk.add(1500 * time.Nanosecond)
	var got commitrequest.AssignedEmits
	recMark := Mark{Key: []byte("idempotency"), Value: commitrequest.MarkCommitPos}
	suffix := []byte("response")
	ops := []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{}), e.emit(1, "", 10, commitrequest.StreamLimits{})}
	ans, err := e.a.Commit(t.Context(), Request{
		StreamOps: ops,
		EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark, func(_ context.Context, ae commitrequest.AssignedEmits) ([]byte, error) {
			got = ae
			return suffix, nil
		})),
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("Commit = %+v, %v", ans, err)
	}
	e.a.Release(ans.Ticket)
	at := t0.Add(time.Microsecond)
	wantPos := commitrequest.CommitPos{LSN: ans.LSN, Stamp: ids.StampOf(at)}
	want := []commitrequest.AssignedEmit{
		{EventID: ops[0].(commitrequest.StreamEmit).Event.EventID, Seq: 1, EmittedAt: at, VisibleAt: at},
		{EventID: ops[1].(commitrequest.StreamEmit).Event.EventID, Seq: 2, EmittedAt: at, VisibleAt: at},
	}
	if !slices.Equal(got.Emits, want) || !slices.Equal(ans.Emits, want) || got.CommitPos != wantPos || ans.CommitPos != opt.Some(wantPos) || !ans.CommitTime.Equal(at) {
		t.Fatalf("EmitCompletion got %+v and answer has (emits=%+v pos=%+v time=%v), want (emits=%+v pos=%+v time=%v)", got, ans.Emits, ans.CommitPos, ans.CommitTime, want, wantPos, at)
	}
	wantVal := recMark.FillCommitPos(at, wantPos, opt.Some(suffix))
	ms := e.j.entry(t, ans.LSN).Mutations
	if last, ok := ms[len(ms)-1].(logentry.TablePut); !ok || !bytes.Equal(last.Key, recMark.Key) || !bytes.Equal(last.Value, wantVal) {
		t.Fatalf("the entry ends with %+v, want TablePut{%q, %x}", ms[len(ms)-1], recMark.Key, wantVal)
	}

	before := e.j.count()
	tooLarge := dberr.New(reasons.SizeLimitExceeded, "the response is too large")
	_, err = e.a.Commit(t.Context(), Request{
		StreamOps: []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark, func(context.Context, commitrequest.AssignedEmits) ([]byte, error) {
			return nil, tooLarge
		})),
	})
	if !errors.Is(err, tooLarge) || e.j.count() != before {
		t.Fatalf("a failed EmitCompletion gave %v and %d entries, want its error and no entry", err, e.j.count()-before)
	}
	if ans := e.mustCommit(t, e.emit(1, "a", 10, commitrequest.StreamLimits{})); ans.Emits[0].Seq != 3 {
		t.Fatalf("the event after the failed EmitCompletion got the sequence number %d, want 3", ans.Emits[0].Seq)
	}
}

// A decision that needs more of the oldest events than one read reads more,
// and decides again: an expiry of more events than a window deletes them
// all.
func TestAnExpiryReadsMoreThanOneWindowOfTheOldestEvents(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](1_000_000)}
	m := streamModel{}
	for i := range 3 * streamWindow {
		ops := []commitrequest.StreamOp{e.emit(1, []string{"a", "a", "b", ""}[i%4], 10, lim)}
		next := m.apply(ops, e.nextNow()).next
		e.mustCommit(t, ops...)
		m = next
		e.clk.add(time.Microsecond)
	}
	e.a.streams.cache.Reset(e.j.last)
	e.clk.add(2 * time.Second)
	ops := []commitrequest.StreamOp{e.emit(1, "a", 10, lim)}
	reads := e.cs.readCount()
	beforeLSN := e.j.last
	ans := e.mustCommit(t, ops...)
	next := m.applyActual(t, e, ops, beforeLSN, ans, nil, e.nextNow()).next
	e.check(t, next)
	if len(next[1].events) != 1 {
		t.Fatalf("the model has %d events after the expiry, want 1", len(next[1].events))
	}
	e.cs.mu.Lock()
	limits := slices.Clone(e.cs.rangeLimits)
	e.cs.mu.Unlock()
	if slices.Max(limits) <= streamWindow || e.cs.readCount() == reads {
		t.Fatalf("the expiry read ranges of at most %v keys, want more than one window of %d", limits, streamWindow)
	}
}

// The cache keeps its budget: requests of many tenants, with visible and
// scheduled events and their promotions, hold at most its budget of bytes,
// and the state stays right when it drops items.
func TestTheCacheOfTheStreamsKeepsItsBudget(t *testing.T) {
	if got := newStreamEnv(0).a.streams.cache.MaxBytes(); got != maxStreamCacheBytes {
		t.Fatalf("the budget is %d bytes, want %d", got, maxStreamCacheBytes)
	}
	e := newStreamEnv(smallStreamCacheBytes)
	lim := commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](1_000_000), MaxSize: opt.Some[uint64](1 << 20), DropOldest: true}
	m := streamModel{}
	for i := range 600 {
		op := e.emit(logentry.StreamID(1+i%3), fmt.Sprintf("tenant-%03d", i%150), 20, lim)
		if i%3 == 1 {
			op = named(after(op, 25*time.Millisecond, uint64(i)), fmt.Sprintf("n%d", i%7), true)
		}
		ops := []commitrequest.StreamOp{op}
		beforeLSN := e.j.last
		ans := e.mustCommit(t, ops...)
		m = m.applyActual(t, e, ops, beforeLSN, ans, nil, e.nextNow()).next
		e.clk.add(10 * time.Millisecond)
		if e.a.streams.cache.Bytes() > smallStreamCacheBytes {
			t.Fatalf("step %d: the cache holds %d bytes, more than %d", i, e.a.streams.cache.Bytes(), smallStreamCacheBytes)
		}
	}
	e.check(t, m)
	if e.a.streams.cache.Floor() == 0 {
		t.Fatal("the cache dropped no item")
	}
}

// A request with StreamOps that the Adjudicator cannot decide does not run.
func TestCommitRefusesStreamOperationsThatItCannotDecide(t *testing.T) {
	e := newStreamEnv(0)
	ok := e.emit(1, "a", 10, commitrequest.StreamLimits{})
	bad := func(edit func(*commitrequest.StreamEmit)) commitrequest.StreamOp {
		op := ok
		edit(&op)
		return op
	}
	for _, c := range []struct {
		name string
		req  Request
		want string
	}{
		{"no stream", Request{StreamOps: []commitrequest.StreamOp{bad(func(o *commitrequest.StreamEmit) { o.Stream = 0 })}}, "stream 0"},
		{"a limit of 0", Request{StreamOps: []commitrequest.StreamOp{bad(func(o *commitrequest.StreamEmit) { o.Limits.MaxSize = opt.Some[uint64](0) })}}, "not more than 0"},
		{"an empty tenant ID", Request{StreamOps: []commitrequest.StreamOp{commitrequest.StreamPurgeTenant{Stream: 1}}}, "empty tenant ID"},
		{"a tenant ID with the byte 00", Request{StreamOps: []commitrequest.StreamOp{bad(func(o *commitrequest.StreamEmit) { o.Event.Tenant = "a\x00" })}}, "tenant ID"},
		{"a tenant with the tenant type ID 0", Request{StreamOps: []commitrequest.StreamOp{bad(func(o *commitrequest.StreamEmit) { o.Event.TenantTypeID = 0 })}}, "tenant type ID"},
		{"a PURGE TENANT with the tenant type ID 0", Request{StreamOps: []commitrequest.StreamOp{commitrequest.StreamPurgeTenant{Stream: 1, Tenant: "a"}}}, "tenant type ID"},
		{"two limits of one stream", Request{StreamOps: []commitrequest.StreamOp{ok, bad(func(o *commitrequest.StreamEmit) { o.Limits.DropOldest = true })}}, "differ"},
		{"a mutation of the state of the streams", Request{StreamOps: []commitrequest.StreamOp{ok}, Mutations: []logentry.Mutation{logentry.TableDelete{Key: streamkey.StreamShardStatsKey(1)}}}, "writes the state of the streams"},
		{"no operation", Request{StreamOps: []commitrequest.StreamOp{nil}}, "the operations are the types"},
	} {
		if _, err := e.a.Commit(t.Context(), c.req); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: Commit error = %v, want one that says %q", c.name, err, c.want)
		}
	}
	noReader := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, ReadChunk: e.cs.read, DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(fixedClock{}.WallNow().Time()) }})
	if _, err := noReader.Commit(t.Context(), Request{StreamOps: []commitrequest.StreamOp{ok}}); err == nil || !strings.Contains(err.Error(), "no ReadState") {
		t.Errorf("Commit without a ReadState = %v, want an error", err)
	}
	if e.j.count() != 0 {
		t.Errorf("the refused requests wrote %d entries", e.j.count())
	}
}

// A mutation of another request that writes the state of a stream, such as
// the deletion of the keys of a dropped stream, drops what the cache holds
// of it, so the next EMIT reads the state again.
func TestAMutationOfTheStateOfAStreamDropsItFromTheCache(t *testing.T) {
	e := newStreamEnv(0)
	e.mustCommit(t, e.emit(1, "a", 10, commitrequest.StreamLimits{}))
	meta := streamkey.StreamMetaGroupSpan(1)
	events := streamkey.StreamEventGroupSpan(1)
	commit(t, e.a, Request{Snapshot: e.j.last, Mutations: []logentry.Mutation{
		logentry.TableDeleteRange{Lower: meta.Start, Upper: meta.End},
		logentry.TableDeleteRange{Lower: events.Start, Upper: events.End},
	}})
	if ans := e.mustCommit(t, e.emit(1, "a", 10, commitrequest.StreamLimits{})); ans.Emits[0].Seq != 1 {
		t.Fatalf("the event after the deletion got the sequence number %d, want 1 from the state", ans.Emits[0].Seq)
	}
}

func (c *streamClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// micros returns the time d after t0 in microseconds.
func micros(d time.Duration) int64 { return t0.Add(d).UnixMicro() }

// A StreamPromote of more due events than MaxPromotedEvents makes them
// visible in entries of at most MaxPromotedEvents events each, in the order
// of their visible_at across the tenants, before the request that names the
// Stream. The request then finds no due event, writes no entry, and answers
// with the LSN of the last entry of the promotion, for which its caller
// waits. A promotion moves the keys of the events and leaves their bytes.
func TestAPromotionOfManyEventsWritesBoundedEntries(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	const n = 2*commitrequest.MaxPromotedEvents + 500
	m := streamModel{}
	for batch := range n / 100 {
		var ops []commitrequest.StreamOp
		for j := range 100 {
			i := batch*100 + j
			ops = append(ops, at(e.emit(1, []string{"a", "b", "", "c"}[i%4], 10, none), micros(time.Second)+int64(n-i), uint64(i)))
		}
		before := e.j.last
		ans := e.mustCommit(t, ops...)
		m = m.applyActual(t, e, ops, before, ans, nil, e.nextNow()).next
	}
	e.check(t, m)
	ends := e.cs.streams[1].events
	before := e.j.count()
	beforeLSN := e.j.last
	e.clk.add(time.Second + n*time.Microsecond)
	promAns := e.mustCommit(t, commitrequest.StreamPromote{Stream: 1})
	if promAns.LSN != logentry.LSN(before+3) {
		t.Fatalf("the StreamPromote after the promotions = %+v, want the LSN %d of the last promotion", promAns, before+3)
	}
	if got, want := e.j.count()-before, 3; got != want {
		t.Fatalf("the promotion wrote %d entries, want %d", got, want)
	}
	if ans := e.mustCommit(t, commitrequest.StreamPromote{Stream: 1}); ans.LSN != 0 || e.j.count()-before != 3 {
		t.Fatalf("a StreamPromote with no due event = %+v, want no entry", ans)
	}
	m = m.applyActual(t, e, []commitrequest.StreamOp{commitrequest.StreamPromote{Stream: 1}}, beforeLSN, promAns, nil, e.clk.WallNow().Time().UnixMicro()).next
	e.check(t, m)
	var last int64 = math.MinInt64
	for i, want := range []int{commitrequest.MaxPromotedEvents, commitrequest.MaxPromotedEvents, 500} {
		got, first, end := 0, int64(math.MaxInt64), int64(math.MinInt64)
		for _, mu := range e.j.entry(t, logentry.LSN(before+i+1)).Mutations {
			switch mu := mu.(type) {
			case logentry.StreamAppend, logentry.StreamDelete:
				t.Fatalf("the promotion entry %d has %T, want no change of the Stream layer", i, mu)
			case logentry.TablePut:
				if _, _, _, vat, _, err := streamkey.DecodeStreamByVisibleAtKey(mu.Key); err == nil {
					first, end = min(first, int64(vat)), max(end, int64(vat))
					got++
				}
			}
		}
		if got != want || first < last {
			t.Errorf("the promotion entry %d makes %d events visible from %d, want %d after %d", i, got, first, want, last)
		}
		last = end
	}
	if len(e.cs.streams[1].events) != len(ends) {
		t.Errorf("the promotion appended to the Stream layer")
	}
}

// A promotion of more events at one visible_at than one entry takes makes
// them visible in the order of their sequence numbers, across the tenants,
// whatever the order of their event IDs: the first entry has the first
// MaxPromotedEvents of them, and the next entry the rest.
func TestAPromotionKeepsTheOrderOfTheSequenceNumbersAtOneVisibleAt(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	const n = commitrequest.MaxPromotedEvents + 1
	due := micros(time.Second)
	for batch := 0; batch < n; batch += 100 {
		var ops []commitrequest.StreamOp
		for i := batch; i < min(batch+100, n); i++ {
			op := at(e.emit(1, []string{"a", "b"}[i%2], 10, none), due, uint64(i))
			// The event IDs fall as the sequence numbers grow.
			v := 1<<20 - i
			op.Event.EventID = [16]byte{0: 0x02, 13: byte(v >> 16), 14: byte(v >> 8), 15: byte(v)}
			ops = append(ops, op)
		}
		e.mustCommit(t, ops...)
	}
	before := e.j.count()
	e.clk.add(2 * time.Second)
	e.mustCommit(t, commitrequest.StreamPromote{Stream: 1})
	for i, want := range [][2]uint64{{1, commitrequest.MaxPromotedEvents}, {commitrequest.MaxPromotedEvents + 1, n}} {
		var seqs []uint64
		for _, mu := range e.j.entry(t, logentry.LSN(before+i+1)).Mutations {
			if p, ok := mu.(logentry.TablePut); ok {
				if _, _, _, _, seq, err := streamkey.DecodeStreamByVisibleAtKey(p.Key); err == nil {
					seqs = append(seqs, uint64(seq))
				}
			}
		}
		slices.Sort(seqs)
		if len(seqs) == 0 || seqs[0] != want[0] || seqs[len(seqs)-1] != want[1] || uint64(len(seqs)) != want[1]-want[0]+1 {
			t.Fatalf("the promotion entry %d makes %d events visible, want the sequence numbers %d to %d", i, len(seqs), want[0], want[1])
		}
	}
}

// A promotion that the cache holds nothing of reads what the next events
// need in a few rounds, and not in one round for each event: the decisions
// of the request are bounded by the windows of the events, and not by their
// number.
func TestAPromotionReadsWhatItNeedsInFewRounds(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	const n = 2 * commitrequest.MaxPromotedEvents
	for batch := range n / 100 {
		var ops []commitrequest.StreamOp
		for j := range 100 {
			i := batch*100 + j
			ops = append(ops, at(e.emit(1, []string{"a", "b", "", "c"}[i%4], 10, none), micros(time.Second)+int64(i%7), uint64(i)))
		}
		e.mustCommit(t, ops...)
	}
	e.a.streams.cache.Reset(e.j.last)
	e.clk.add(2 * time.Second)
	decisions := e.clk.readCount()
	e.mustCommit(t, commitrequest.StreamPromote{Stream: 1})
	if got, limit := e.clk.readCount()-decisions, 4*n/streamWindow; got > limit {
		t.Fatalf("the promotion of %d events took %d decisions, want at most %d", n, got, limit)
	}
}

// Before a request, the events of its Streams whose visible_at is at or
// before its commit time become visible. So a CANCEL at that time fails
// with RECEIPT_INVALID, and the event is visible after the rejected request,
// and a CANCEL before it deletes the event. A name of an event that became
// visible is free for a new event, and a name of a scheduled event fails
// with NAMED_EVENT_EXISTS, or emits nothing with IGNORE.
func TestTheDueEventsBecomeVisibleBeforeACancelAndAName(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	due := micros(5 * time.Second)
	first := named(at(e.emit(1, "a", 10, none), due, 11), "order:1", false)
	second := named(after(e.emit(1, "a", 10, none), 5*time.Second, 22), "order:2", false)
	before0 := e.j.last
	ans0 := e.mustCommit(t, first, second)
	m := streamModel{}.applyActual(t, e, []commitrequest.StreamOp{first, second}, before0, ans0, nil, e.nextNow()).next

	e.clk.add(5*time.Second - 10*time.Microsecond)
	if _, err := e.commitOps(t, named(at(e.emit(1, "a", 10, none), due, 1), "order:1", false)); !hasReason(err, reasons.NamedEventExists) {
		t.Fatalf("an EMIT with the name of a scheduled event = %v, want NAMED_EVENT_EXISTS", err)
	}
	ignore := named(at(e.emit(1, "a", 10, none), due, 1), "order:1", true)
	beforeIgn := e.j.last
	ansIgn := e.mustCommit(t, ignore)
	if ansIgn.LSN == 0 || len(ansIgn.Emits) != 1 || !ansIgn.Emits[0].Ignored || ansIgn.Emits[0].Receipt != "" {
		t.Fatalf("an EMIT that ignores the conflict of its name = %+v, want an ignored event", ansIgn)
	}
	m = m.applyActual(t, e, []commitrequest.StreamOp{ignore}, beforeIgn, ansIgn, nil, e.nextNow()).next
	e.check(t, m)

	e.clk.set(t0.Add(5 * time.Second))
	before := e.j.count()
	if _, err := e.commitOps(t, cancelOf(first)); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("a CANCEL at the visible_at of the event = %v, want RECEIPT_INVALID", err)
	}
	if e.j.count() != before+1 {
		t.Fatalf("the rejected CANCEL left %d entries, want the 1 entry of the promotion", e.j.count()-before)
	}
	fx := m.applyActual(t, e, []commitrequest.StreamOp{cancelOf(first)}, logentry.LSN(before), Answer{}, errors.New("rejected"), e.clk.WallNow().Time().UnixMicro())
	if fx.ok || fx.promotions != 1 {
		t.Fatalf("the model takes the CANCEL: %+v", fx)
	}
	m = fx.promoted
	e.check(t, m)
	again := named(at(e.emit(1, "a", 10, none), micros(time.Hour), 3), "order:1", false)
	beforeAgain := e.j.last
	againAns := e.mustCommit(t, again)
	if againAns.Emits[0].Ignored || againAns.Emits[0].Receipt == "" {
		t.Fatalf("an EMIT with the name of a visible event = %+v, want a scheduled event", againAns)
	}
	m = m.applyActual(t, e, []commitrequest.StreamOp{again}, beforeAgain, againAns, nil, e.nextNow()).next
	e.check(t, m)

	wrong := cancelOf(again)
	wrong.Token++
	if _, err := e.commitOps(t, wrong); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("a CANCEL with another token = %v, want RECEIPT_INVALID", err)
	}
	beforeCancel := e.j.last
	cancelAns := e.mustCommit(t, cancelOf(again))
	m = m.applyActual(t, e, []commitrequest.StreamOp{cancelOf(again)}, beforeCancel, cancelAns, nil, e.nextNow()).next
	e.check(t, m)
	if _, err := e.commitOps(t, cancelOf(again)); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("a second CANCEL of the event = %v, want RECEIPT_INVALID", err)
	}
	// No one waits for the entries of the promotions of the rejected
	// requests.
	if waiting := e.a.StopWaiting(); len(waiting) != 0 {
		t.Errorf("after every commit, %d commits wait for the Journal", len(waiting))
	}
}

// An EMIT and a CANCEL of one request see each other: a CANCEL of an event
// that the request emitted before it deletes the event, and a name of such
// an event conflicts with a later EMIT of the request until a CANCEL of it.
func TestTheOperationsOfARequestSeeTheScheduledEventsBeforeThem(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	later := micros(time.Hour)
	first := named(at(e.emit(1, "", 10, none), later, 5), "n", false)
	conflict := named(at(e.emit(1, "", 10, none), later, 6), "n", false)
	if _, err := e.commitOps(t, first, conflict); !hasReason(err, reasons.NamedEventExists) {
		t.Fatalf("two EMITs with one name in a request = %v, want NAMED_EVENT_EXISTS", err)
	}
	ops := []commitrequest.StreamOp{first, cancelOf(first), conflict, named(at(e.emit(1, "", 10, none), later, 7), "n", true)}
	before1 := e.j.last
	ans := e.mustCommit(t, ops...)
	m := streamModel{}.applyActual(t, e, ops, before1, ans, nil, e.nextNow()).next
	if !ans.Emits[2].Ignored || ans.Emits[1].Ignored || ans.Emits[0].Ignored {
		t.Fatalf("the emits of the request = %+v, want the last one ignored", ans.Emits)
	}
	e.check(t, m)
	if len(m[1].deleted) != 1 || m[1].deleted[0] != 0 {
		t.Fatalf("the model deleted %v, want the position 0 of the canceled event", m[1].deleted)
	}

	// The name of a scheduled event of the state goes with its CANCEL, also
	// when the request then emits and cancels an event with the same name.
	reuse := named(at(e.emit(1, "", 10, none), later, 8), "n", false)
	ops = []commitrequest.StreamOp{cancelOf(conflict), reuse, cancelOf(reuse)}
	before2 := e.j.last
	ans2 := e.mustCommit(t, ops...)
	m = m.applyActual(t, e, ops, before2, ans2, nil, e.nextNow()).next
	e.check(t, m)
}

// A promotion before a request writes the keys of the events into the
// history, so a request that read the visible events of the tenant before
// it conflicts, also with no write. A request that read another tenant does
// not.
func TestAPromotionBeforeARequestConflictsWithItsReads(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	e.mustCommit(t, at(e.emit(3, "a", 10, none), micros(time.Second), 1), e.emit(3, "b", 10, none))
	snapshot := e.j.last
	span := func(tenant string) []Range {
		s, err := streamkey.StreamBySeqSpan(3, keyspace.ForTenant(testTenantType, tenant))
		if err != nil {
			t.Fatal(err)
		}
		return []Range{{Lower: s.Start, Upper: s.End}}
	}
	other := commit(t, e.a, Request{Snapshot: snapshot, Reads: span("b"), Mutations: puts("x")})
	if other.Kind != Committed {
		t.Fatalf("a request that read the tenant b = %+v, want Committed", other)
	}

	e.clk.add(2 * time.Second)
	snapshot = e.j.last
	before := e.j.count()
	for name, req := range map[string]Request{
		"with a write":  {Snapshot: snapshot, Reads: span("a"), Mutations: puts("z")},
		"with no write": {Snapshot: snapshot, Reads: span("a")},
	} {
		if ans := commit(t, e.a, req); ans.Kind != Aborted || ans.Reason != Conflict {
			t.Errorf("a request %s that read the tenant a before the promotion = %+v, want a conflict", name, ans)
		}
	}
	if e.j.count() != before+1 {
		t.Errorf("the requests wrote %d entries, want the 1 entry of the promotion", e.j.count()-before)
	}
	if ans := commit(t, e.a, Request{Snapshot: e.j.last, Reads: span("a"), Mutations: puts("z")}); ans.Kind != Committed {
		t.Errorf("a request that read the tenant a after the promotion = %+v, want Committed", ans)
	}
	// No one waits for the entry of the promotion before the requests that
	// aborted.
	if waiting := e.a.StopWaiting(); len(waiting) != 0 {
		t.Errorf("after every commit, %d commits wait for the Journal", len(waiting))
	}
}

// A run alone makes the due events of the Streams of its request visible
// in entries before its own, as Commit does: an EMIT of the run comes after
// every event whose visible_at is at or before its commit time in the order
// of the entries. The run still commits when it read those events at its
// snapshot, which is a read of them visible late. A CANCEL of the run of an
// event that became visible fails with RECEIPT_INVALID, after the entry of
// the promotion.
func TestARunAloneMakesTheDueEventsVisibleBeforeItsEntry(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	first, second := at(e.emit(3, "a", 10, none), micros(time.Second), 1), at(e.emit(3, "a", 10, none), micros(time.Second), 2)
	before0 := e.j.last
	ans0 := e.mustCommit(t, first, second)
	m := streamModel{}.applyActual(t, e, []commitrequest.StreamOp{first, second}, before0, ans0, nil, e.nextNow()).next
	bySeq, err := streamkey.StreamBySeqSpan(3, keyspace.ForTenant(testTenantType, "a"))
	if err != nil {
		t.Fatal(err)
	}

	alone, err := e.a.Alone(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	e.clk.add(2 * time.Second)
	emit := e.emit(3, "a", 10, none)
	before := e.j.last
	ans, err := alone.Commit(t.Context(), Request{Snapshot: alone.LSN(), Reads: []Range{{Lower: bySeq.Start, Upper: bySeq.End}}, StreamOps: []commitrequest.StreamOp{emit}})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("a run alone that read and EMITs into the stream after the visible_at of its events = %+v, %v, want Committed", ans, err)
	}
	e.a.Release(ans.Ticket)
	m = m.applyActual(t, e, []commitrequest.StreamOp{emit}, before, ans, nil, e.nextNow()).next
	if ans.LSN != before+2 {
		t.Fatalf("the entry of the run alone is at LSN %d, want %d after the entry of the promotion", ans.LSN, before+2)
	}
	for _, mu := range e.j.entry(t, before+1).Mutations {
		if _, ok := mu.(logentry.StreamAppend); ok {
			t.Fatalf("the entry at LSN %d before the entry of the run alone appends an event, want the promotion alone", before+1)
		}
	}
	e.check(t, m)

	later := at(e.emit(3, "a", 10, none), micros(3*time.Second), 3)
	beforeLater := e.j.last
	laterAns := e.mustCommit(t, later)
	m = m.applyActual(t, e, []commitrequest.StreamOp{later}, beforeLater, laterAns, nil, e.nextNow()).next
	alone, err = e.a.Alone(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	e.clk.add(2 * time.Second)
	count := e.j.count()
	if _, err := alone.Commit(t.Context(), Request{Snapshot: alone.LSN(), StreamOps: []commitrequest.StreamOp{cancelOf(later)}}); !hasReason(err, reasons.ReceiptInvalid) {
		t.Fatalf("a CANCEL of a run alone after the visible_at of its event = %v, want RECEIPT_INVALID", err)
	}
	if e.j.count() != count+1 {
		t.Fatalf("the rejected run alone left %d entries, want the 1 entry of the promotion", e.j.count()-count)
	}
	fx := m.applyActual(t, e, []commitrequest.StreamOp{cancelOf(later)}, logentry.LSN(count), Answer{}, errors.New("rejected"), e.clk.WallNow().Time().UnixMicro())
	if fx.ok || fx.promotions != 1 {
		t.Fatalf("the model takes the CANCEL: %+v", fx)
	}
	e.check(t, fx.promoted)
	if waiting := e.a.StopWaiting(); len(waiting) != 0 {
		t.Errorf("after the runs alone, %d commits wait for the Journal", len(waiting))
	}
}

// The limits count the scheduled events, and no limit deletes them: max_age
// and DROP_OLDEST delete the visible events alone, and an EMIT that the
// scheduled events alone leave no room for fails with TENANT_QUOTA_EXCEEDED
// or BUFFER_FULL.
func TestTheLimitsKeepTheScheduledEvents(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](1_000_000), MaxSize: opt.Some[uint64](1500), MaxSizePerTenant: opt.Some[uint64](1000), DropOldest: true}
	m := streamModel{}
	step := func(ops ...commitrequest.StreamOp) {
		t.Helper()
		before := e.j.last
		ans := e.mustCommit(t, ops...)
		m = m.applyActual(t, e, ops, before, ans, nil, e.nextNow()).next
		e.check(t, m)
	}
	// The scheduled event of a sits at the position 0, before its visible
	// events.
	step(at(e.emit(1, "a", 600, lim), micros(time.Hour), 1))
	step(e.emit(1, "a", 300, lim))
	e.clk.add(2 * time.Second)
	// max_age deletes the visible event of a, and not the scheduled one.
	step(e.emit(1, "b", 300, lim))
	if got := m[1].events; len(got) != 2 || !got[0].scheduled {
		t.Fatalf("after the expiry, the model has %+v, want the scheduled event and the event of b", got)
	}
	// a has 600 bytes; 300 more fit, and 500 more need the scheduled bytes.
	step(e.emit(1, "a", 300, lim))
	// DROP_OLDEST deletes the visible event of 300 bytes for 200 more.
	step(e.emit(1, "a", 200, lim))
	if got := m[1].deleted; len(got) != 2 {
		t.Fatalf("the model deleted the positions %v, want the expired event and the oldest visible event of a", got)
	}
	if _, err := e.commitOps(t, e.emit(1, "a", 500, lim)); !hasReason(err, reasons.TenantQuotaExceeded) {
		t.Fatalf("an EMIT that the scheduled event leaves no room for = %v, want TENANT_QUOTA_EXCEEDED", err)
	}
	step(at(e.emit(1, "c", 600, lim), micros(time.Hour), 2))
	if _, err := e.commitOps(t, e.emit(1, "d", 400, lim)); !hasReason(err, reasons.BufferFull) {
		t.Fatalf("an EMIT that the scheduled events leave no room for on the shard = %v, want BUFFER_FULL", err)
	}
	for _, ev := range m[1].events {
		if ev.scheduled && slices.Contains(m[1].deleted, ev.pos) {
			t.Fatalf("a limit deleted the scheduled event at %d", ev.pos)
		}
	}
}

// A scheduled event becomes visible on the leader time, which does not go
// back with the clock: an event is not visible before its visible_at when
// the clock goes back, and an event that the leader time passed becomes
// visible before a request at the time of the clock that went back.
func TestThePromotionFollowsTheLeaderTimeWhenTheClockGoesBack(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	soon, later := at(e.emit(1, "a", 10, none), micros(10*time.Second), 1), at(e.emit(1, "a", 10, none), micros(20*time.Second), 2)
	before0 := e.j.last
	ans0 := e.mustCommit(t, soon, later)
	m := streamModel{}.applyActual(t, e, []commitrequest.StreamOp{soon, later}, before0, ans0, nil, e.nextNow()).next

	e.clk.set(t0.Add(-time.Hour))
	before := e.j.count()
	if ans := e.mustCommit(t, commitrequest.StreamPromote{Stream: 1}); ans.LSN != 0 || e.j.count() != before {
		t.Fatalf("a promotion while the clock is back = %+v and %d entries, want none", ans, e.j.count()-before)
	}
	e.check(t, m)

	e.clk.set(t0.Add(15 * time.Second))
	beforeProm := e.j.last
	promAns := e.mustCommit(t, commitrequest.StreamPromote{Stream: 1})
	m = m.applyActual(t, e, []commitrequest.StreamOp{commitrequest.StreamPromote{Stream: 1}}, beforeProm, promAns, nil, e.nextNow()).next
	e.check(t, m)

	e.clk.set(t0)
	// The date is back at t0 even though the monotonic stamp stays past 15
	// seconds, so an event VISIBLE AT 12 seconds is scheduled at 12 seconds,
	// with emitted_at at t0.
	now := at(e.emit(1, "a", 10, none), micros(12*time.Second), 3)
	nextDate := e.nextNow()
	beforeNow := e.j.last
	ans := e.mustCommit(t, now)
	if got := ans.Emits[0]; !got.EmittedAt.Equal(time.UnixMicro(nextDate)) || !got.VisibleAt.Equal(time.UnixMicro(micros(12*time.Second))) || got.Receipt == "" {
		t.Fatalf("an EMIT VISIBLE AT a future date while stamp is ahead = %+v, want emitted at %d and scheduled at %d with a receipt", got, nextDate, micros(12*time.Second))
	}
	m = m.applyActual(t, e, []commitrequest.StreamOp{now}, beforeNow, ans, nil, nextDate).next
	e.check(t, m)
	if _, err := e.commitOps(t, cancelOf(now)); err != nil {
		t.Fatalf("a CANCEL of a scheduled event after clock stepped back = %v, want nil", err)
	}
}

// VISIBLE AT a time that passed, and VISIBLE AFTER a period of 0 or less,
// make the event visible at the commit with a receipt. VISIBLE AFTER a
// period that takes the visible_at past the end of the range of TIMESTAMP
// fails with VALUE_OUT_OF_RANGE, and so does a period that overflows.
func TestTheVisibleAtOfAnEventFollowsItsSchedule(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	now := e.nextNow()
	ops := []commitrequest.StreamOp{
		at(e.emit(1, "", 10, none), now, 1),
		at(e.emit(1, "", 10, none), now-1, 2),
		after(e.emit(1, "", 10, none), 0, 3),
		after(e.emit(1, "", 10, none), -time.Hour, 4),
		at(e.emit(1, "", 10, none), now+1, 5),
		after(e.emit(1, "", 10, none), time.Microsecond, 6),
	}
	beforeOps := e.j.last
	ans := e.mustCommit(t, ops...)
	for i, got := range ans.Emits {
		scheduled := i >= 4
		if got.Receipt == "" || got.VisibleAt.After(got.EmittedAt) != scheduled {
			t.Errorf("emit %d = %+v, want a receipt and scheduled %v", i, got, scheduled)
		}
	}
	if got := ans.Emits[5].VisibleAt.UnixMicro(); got != now+1 {
		t.Errorf("the visible_at of VISIBLE AFTER 1 microsecond is %d, want %d", got, now+1)
	}
	e.check(t, streamModel{}.applyActual(t, e, ops, beforeOps, ans, nil, now).next)
	period := func(micros int64, latest int64) commitrequest.StreamEmit {
		op := after(e.emit(1, "", 10, none), 0, 7)
		op.Schedule.AfterMicros, op.Schedule.LatestMicros = ids.DurationMicros(micros), ids.EpochMicros(latest)
		return op
	}
	edgeBase := e.nextNow()
	tooLate, overflow := period(latestMicros-edgeBase+1, latestMicros), period(math.MaxInt64, math.MaxInt64)
	for name, op := range map[string]commitrequest.StreamEmit{"past the end of TIMESTAMP": tooLate, "an overflow": overflow} {
		if _, err := e.commitOps(t, op); !hasReason(err, reasons.ValueOutOfRange) {
			t.Errorf("VISIBLE AFTER %s = %v, want VALUE_OUT_OF_RANGE", name, err)
		}
	}
	edge := period(latestMicros-e.nextNow(), latestMicros)
	if ans := e.mustCommit(t, edge); ans.Emits[0].VisibleAt.UnixMicro() != latestMicros {
		t.Errorf("VISIBLE AFTER up to the end of TIMESTAMP = %+v, want the visible_at %d", ans.Emits[0], int64(latestMicros))
	}
}

// TRUNCATE STREAM and PURGE TENANT of a tenant with visible and scheduled
// events delete its keys among the oldest visible events, the next scheduled
// events, and the lowest positions, and the range of the tenant, so no key
// of the stream holds the tenant.
func TestTruncateAndPurgeDeleteEveryKeyOfTheTenant(t *testing.T) {
	for _, op := range []commitrequest.StreamOp{
		commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(ids.TenantTypeID(testTenantType), "a")},
		commitrequest.StreamPurgeTenant{Stream: 1, TenantTypeID: testTenantType, Tenant: "a"},
	} {
		e := newStreamEnv(0)
		none := commitrequest.StreamLimits{}
		ops := []commitrequest.StreamOp{
			e.emit(1, "a", 10, none), named(at(e.emit(1, "a", 10, none), micros(time.Hour), 1), "n", false),
			e.emit(1, "b", 10, none), at(e.emit(1, "b", 10, none), micros(time.Hour), 2),
		}
		beforeOps := e.j.last
		opsAns := e.mustCommit(t, ops...)
		m := streamModel{}.applyActual(t, e, ops, beforeOps, opsAns, nil, e.nextNow()).next
		beforeOp := e.j.last
		ans := e.mustCommit(t, op)
		m = m.applyActual(t, e, []commitrequest.StreamOp{op}, beforeOp, ans, nil, e.nextNow()).next
		var ranges int
		for _, mu := range e.j.entry(t, ans.LSN).Mutations {
			if _, ok := mu.(logentry.TableDeleteRange); ok {
				ranges++
			}
		}
		if ranges != 1 {
			t.Errorf("%T deletes %d ranges, want the 1 range of the tenant", op, ranges)
		}
		e.check(t, m)
		for k, v := range e.streamKeys() {
			if kind, _ := keys.KindOf([]byte(k)); kind == keys.StreamMeta {
				if tenant, err := streamkey.DecodeStreamTenantPart(v); err == nil && tenant == keyspace.ForTenant(testTenantType, "a") {
					t.Errorf("%T left the key %x that holds the tenant", op, k)
				}
			}
		}
		if ans := e.mustCommit(t, named(at(e.emit(1, "a", 10, none), micros(time.Hour), 3), "n", false)); ans.Emits[0].Ignored {
			t.Errorf("an EMIT with the name of a scheduled event that %T deleted was ignored", op)
		}
	}
}

// The answer of a StreamPromote or a StreamExpire gives the time at which
// the next event that it left is due: the visible_at of the next scheduled
// event, and the time at which the oldest visible event passes the
// max_age. A StreamPromote and a StreamExpire that leave no such event
// give no time. An EMIT into a Stream with a max_age gives the time at
// which its event expires.
func TestAStreamTransitionGivesTheTimeOfTheNextOne(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	e.mustCommit(t, at(e.emit(1, "a", 10, none), micros(2*time.Second), 0), at(e.emit(1, "b", 10, none), micros(3*time.Second), 1))
	next := func(what string, ans Answer, has bool, want int64) {
		t.Helper()
		if ans.NextDue.Date.IsSome() != has || has && ans.NextDue.Date != opt.Some(ids.EpochMicros(want)) {
			t.Errorf("the answer of %s gives the next time %v (%t), want %d (%t)", what, ans.NextDue.Date, ans.NextDue.Date.IsSome(), want, has)
		}
	}
	nextDelete := func(what string, ans Answer, has bool, want int64) {
		t.Helper()
		if ans.NextDue.DeleteDate.IsSome() != has || has && ans.NextDue.DeleteDate != opt.Some(ids.EpochMicros(want)) {
			t.Errorf("the answer of %s gives the next delete time %v (%t), want %d (%t)", what, ans.NextDue.DeleteDate, ans.NextDue.DeleteDate.IsSome(), want, has)
		}
	}
	next("a StreamPromote before the first visible_at", e.mustCommit(t, commitrequest.StreamPromote{Stream: 1}), true, micros(2*time.Second))
	e.clk.add(2 * time.Second)
	next("a StreamPromote of the first event", e.mustCommit(t, commitrequest.StreamPromote{Stream: 1}), true, micros(3*time.Second))
	e.clk.add(time.Second)
	next("a StreamPromote of the last event", e.mustCommit(t, commitrequest.StreamPromote{Stream: 1}), false, 0)
	expire := commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: ids.DurationMicros((2 * time.Second).Microseconds())}
	nextDelete("a StreamExpire before the max_age of the first event", e.mustCommit(t, expire), true, micros(4*time.Second))
	e.clk.add(time.Second)
	nextDelete("a StreamExpire of the first event", e.mustCommit(t, expire), true, micros(5*time.Second))
	e.clk.add(time.Second)
	nextDelete("a StreamExpire of the last event", e.mustCommit(t, expire), false, 0)
	ans := e.mustCommit(t, e.emit(1, "c", 10, commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](ids.DurationMicros(time.Second.Microseconds()))}))
	nextDelete("an EMIT", ans, true, ans.CommitTime.Add(time.Second).UnixMicro())
}

func TestWorkStreamPromoteFlatAcrossIdleQueues(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	run := func(t *testing.T, idleQueues int) (reads, muts uint64) {
		t.Helper()
		const retiredScheduleTag byte = 0x1d
		lim := commitrequest.StreamLimits{IsQueue: true}
		target := testQueue(1, lim)
		set := newTestSet().add(target)
		for i := range idleQueues {
			set = set.add(testQueue(uint64(2+i), lim))
		}
		e := newConsumerEnv(set)
		e.mustCommit(t, after(e.queueEvent(target, ""), 2*time.Second, 1))
		e.clk.add(2 * time.Second)
		e.dropStreamCache()

		beforeReads := e.cs.stateEntryCount()
		beforeLSN := e.j.last
		ans := e.mustCommit(t, commitrequest.StreamPromote{Stream: target.Stream})
		if ans.Kind != commitrequest.Committed || ans.LSN != beforeLSN+1 {
			t.Fatalf("StreamPromote = %+v, want Committed at LSN %d", ans, beforeLSN+1)
		}
		reads = uint64(e.cs.stateEntryCount() - beforeReads)

		raw, ok := e.j.entries[ans.LSN]
		if !ok {
			t.Fatalf("missing journal entry at LSN %d", ans.LSN)
		}
		entry, err := logentry.DecodeEntry(ans.LSN, raw)
		if err != nil {
			t.Fatal(err)
		}
		muts = uint64(len(entry.Mutations))
		if reads == 0 || muts == 0 {
			t.Fatalf("StreamPromote measured reads=%d muts=%d, want both > 0", reads, muts)
		}
		for _, m := range entry.Mutations {
			switch m := m.(type) {
			case logentry.TablePut:
				if len(m.Key) > 0 && m.Key[0] == retiredScheduleTag {
					t.Fatalf("StreamPromote wrote retired 0x1d key %x", m.Key)
				}
			case logentry.TableDelete:
				if len(m.Key) > 0 && m.Key[0] == retiredScheduleTag {
					t.Fatalf("StreamPromote deleted retired 0x1d key %x", m.Key)
				}
			case logentry.TableDeleteRange:
				if len(m.Lower) > 0 && m.Lower[0] == retiredScheduleTag {
					t.Fatalf("StreamPromote ranged retired 0x1d key %x", m.Lower)
				}
			}
		}
		for _, k := range e.cs.keys {
			if len(k) > 0 && k[0] == retiredScheduleTag {
				t.Fatalf("chunkStore holds retired 0x1d key %x", k)
			}
		}
		return reads, muts
	}

	t.Run("reads", func(t *testing.T) {
		workmeter.Check(t, "StreamPromote KV reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			reads, _ := run(t, n)
			return reads
		})
	})
	t.Run("mutations", func(t *testing.T) {
		workmeter.Check(t, "StreamPromote KV mutations", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			_, muts := run(t, n)
			return muts
		})
	})
}

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1

// valueAt returns a copy of the value of key in kv, which holds no value when
// kv has no key.
func valueAt(kv map[string][]byte, key []byte) opt.Val[[]byte] {
	v, ok := kv[string(key)]
	if !ok {
		return opt.None[[]byte]()
	}
	return opt.Some(bytes.Clone(v))
}

// nonEmpty returns v as a value, and no value when v is empty: the value of
// a chunk that a model holds as nil when no key holds it.
func nonEmpty(v []byte) opt.Val[[]byte] {
	if len(v) == 0 {
		return opt.None[[]byte]()
	}
	return opt.Some(bytes.Clone(v))
}
