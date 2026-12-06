package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// hasReason reports whether err is an error of the DB with the reason r.
func hasReason(err error, r reasons.Error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == r
}

// streamClock is a clock that a test moves.
type streamClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *streamClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *streamClock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// readRange reads the first keys of [lower, upper), at most limit, from the
// state after the last entry of the journal.
func (cs *chunkStore) readRange(_ context.Context, lower, upper []byte, limit int, from logentry.LSN) ([]commitrequest.KeyValue, logentry.LSN, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.reads = append(cs.reads, chunkRead{key: string(lower), from: from})
	cs.rangeLimits = append(cs.rangeLimits, limit)
	if cs.readErr != nil {
		return nil, 0, cs.readErr
	}
	cs.applyLocked()
	var ks []string
	for k := range cs.chunks {
		if k >= string(lower) && k < string(upper) {
			ks = append(ks, k)
		}
	}
	slices.Sort(ks)
	out := []commitrequest.KeyValue{}
	for _, k := range ks[:min(len(ks), limit)] {
		out = append(out, commitrequest.KeyValue{Key: []byte(k), Value: bytes.Clone(cs.chunks[k])})
	}
	return out, max(cs.applied, from), nil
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
	e.a = Start(Config{Journal: j, Clock: e.clk, ReadChunk: e.cs.read, ReadRange: e.cs.readRange})
	if cacheBytes > 0 {
		e.a.streams.maxBytes = cacheBytes
	}
	return e
}

// emit returns an EMIT of an event with a payload of size bytes for the
// tenant of the stream, or for no tenant when tenant is "".
func (e *streamEnv) emit(stream logentry.StreamID, tenant string, size int, lim commitrequest.StreamLimits) commitrequest.StreamEmit {
	e.ids++
	var id [16]byte
	id[0], id[15] = 0x01, byte(e.ids)
	id[14] = byte(e.ids >> 8)
	return commitrequest.StreamEmit{Stream: stream, Limits: lim, Event: logentry.StreamEvent{
		EventID: id, Type: "test.event", HasTenant: tenant != "", Tenant: tenant,
		Headers: []logentry.StreamHeader{{Name: "h", Value: "v"}},
		Payload: bytes.Repeat([]byte{'p'}, size-2),
	}}
}

// commitOps commits the operations as one request.
func (e *streamEnv) commitOps(t *testing.T, ops ...commitrequest.StreamOp) (Answer, error) {
	t.Helper()
	ans, err := e.a.Commit(t.Context(), Request{Snapshot: e.j.last, StreamOps: ops})
	if err == nil && ans.Kind == Committed && ans.LSN != 0 {
		e.a.Release(ans.LSN)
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
	tenant string
	seq    uint64
	at     int64
	pos    uint64
	size   uint64
}

// modelStream is a stream of the model: its events in the order of their
// sequence numbers.
type modelStream struct {
	nextSeq uint64
	end     uint64
	emitted bool
	events  []modelEvent
	deleted []uint64
}

// streamModel is what the state of the Streams of one shard must be after
// the requests that committed.
type streamModel map[logentry.StreamID]*modelStream

func (m streamModel) clone() streamModel {
	out := streamModel{}
	for id, s := range m {
		c := *s
		c.events, c.deleted = slices.Clone(s.events), slices.Clone(s.deleted)
		out[id] = &c
	}
	return out
}

func (m streamModel) stream(id logentry.StreamID) *modelStream {
	if s, ok := m[id]; ok {
		return s
	}
	s := &modelStream{nextSeq: 1}
	m[id] = s
	return s
}

// removeOldest removes the oldest event of s that keep accepts, and reports
// whether there was one.
func (s *modelStream) removeOldest(keep func(modelEvent) bool) bool {
	best := -1
	for i, ev := range s.events {
		if keep(ev) && (best < 0 || ev.at < s.events[best].at || (ev.at == s.events[best].at && ev.seq < s.events[best].seq)) {
			best = i
		}
	}
	if best < 0 {
		return false
	}
	s.deleted = append(s.deleted, s.events[best].pos)
	s.events = slices.Delete(s.events, best, best+1)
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

// apply returns the model after a request with the operations ops that
// commits at now, or the reason of its rejection.
func (m streamModel) apply(ops []commitrequest.StreamOp, now int64) (streamModel, reasons.Error, bool) {
	out := m.clone()
	expired := map[logentry.StreamID]bool{}
	for _, op := range ops {
		e, ok := op.(commitrequest.StreamEmit)
		if !ok || expired[e.Stream] {
			continue
		}
		expired[e.Stream] = true
		if !e.Limits.HasMaxAge {
			continue
		}
		s := out.stream(e.Stream)
		for s.removeOldest(func(ev modelEvent) bool { return ev.at <= now-e.Limits.MaxAgeMicros }) {
		}
	}
	for _, op := range ops {
		switch op := op.(type) {
		case commitrequest.StreamEmit:
			s, lim, tenant := out.stream(op.Stream), op.Limits, op.Event.Tenant
			size := op.Event.Size()
			ofTenant := func(ev modelEvent) bool { return ev.tenant == tenant }
			all := func(modelEvent) bool { return true }
			if lim.HasMaxSizePerTenant && op.Event.HasTenant {
				for lim.DropOldest && s.size(ofTenant)+size > lim.MaxSizePerTenant && s.removeOldest(ofTenant) {
				}
				if s.size(ofTenant)+size > lim.MaxSizePerTenant {
					return nil, reasons.TenantQuotaExceeded, false
				}
			}
			if lim.HasMaxSize {
				for lim.DropOldest && s.size(all)+size > lim.MaxSize && s.removeOldest(all) {
				}
				if s.size(all)+size > lim.MaxSize {
					return nil, reasons.StreamFull, false
				}
			}
			s.events = append(s.events, modelEvent{tenant: tenant, seq: s.nextSeq, at: now, pos: s.end, size: size})
			s.nextSeq++
			s.end++
			s.emitted = true
		case commitrequest.StreamTruncate:
			s := out.stream(op.Stream)
			s.events = slices.DeleteFunc(s.events, func(ev modelEvent) bool { return ev.tenant == op.Tenant })
		case commitrequest.StreamPurgeTenant:
			s := out.stream(op.Stream)
			s.events = slices.DeleteFunc(s.events, func(ev modelEvent) bool { return ev.tenant == op.Tenant })
		case commitrequest.StreamExpire:
			s := out.stream(op.Stream)
			for n := 0; n < commitrequest.MaxExpiredEvents && s.removeOldest(func(ev modelEvent) bool { return ev.at <= now-op.MaxAgeMicros }); n++ {
			}
		}
	}
	return out, reasons.Error{}, true
}

// tenantKey returns the Tenant of a tenant of the model.
func tenantKey(tenant string) keyspace.Tenant { return tenantOf(tenant != "", tenant) }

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
		sid := uint64(id)
		if s.emitted {
			var size uint64
			for _, ev := range s.events {
				size += ev.size
			}
			out[string(keyspace.StreamShardStatsKey(sid))] = keyspace.EncodeStreamShardStats(keyspace.StreamShardStats{NextSeq: s.nextSeq, EventCount: uint64(len(s.events)), SizeBytes: size})
		}
		stats := map[string]*keyspace.StreamTenantStats{}
		for _, ev := range s.events {
			tn := tenantKey(ev.tenant)
			ref := keyspace.StreamEventRef{Pos: ev.pos, Size: uint32(ev.size)}
			out[must(keyspace.StreamBySeqKey(sid, tn, ev.seq))] = keyspace.EncodeStreamBySeqValue(keyspace.StreamBySeqValue{StreamEventRef: ref, EmittedAt: ev.at})
			out[must(keyspace.StreamByTimeKey(sid, tn, ev.at, ev.seq))] = keyspace.EncodeStreamByTimeValue(ref)
			st, ok := stats[ev.tenant]
			if !ok || ev.at < st.OldestVisibleAt || (ev.at == st.OldestVisibleAt && ev.seq < st.OldestSeq) {
				if !ok {
					st = &keyspace.StreamTenantStats{}
					stats[ev.tenant] = st
				}
				st.OldestVisibleAt, st.OldestSeq = ev.at, ev.seq
			}
			st.EventCount++
			st.SizeBytes += ev.size
		}
		for tenant, st := range stats {
			out[must(keyspace.StreamTenantStatsKey(sid, tenantKey(tenant)))] = keyspace.EncodeStreamTenantStats(*st)
			part, err := keyspace.EncodeStreamShardAgeValue(tenantKey(tenant))
			if err != nil {
				t.Fatal(err)
			}
			out[string(keyspace.StreamShardAgeKey(sid, st.OldestVisibleAt, st.OldestSeq))] = part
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
		if end, _ := decodeStreamEnd(e.cs.chunks[string(keyspace.StreamEndKey(uint64(id)))]); end != s.end {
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
			if rec.Seq != ev.seq || rec.EmittedAt != ev.at || rec.VisibleAt != ev.at || rec.Tenant != ev.tenant || rec.Size() != ev.size {
				t.Fatalf("stream %d has the event %+v at the position %d, want %+v", id, rec, ev.pos, ev)
			}
		}
	}
}

// The limits of the streams of the tests: one that deletes the oldest events
// at its limits and after 5 seconds, and one that rejects an event at its
// limits.
var (
	dropLimits   = commitrequest.StreamLimits{HasMaxAge: true, MaxAgeMicros: 5_000_000, HasMaxSize: true, MaxSize: 400, HasMaxSizePerTenant: true, MaxSizePerTenant: 150, DropOldest: true}
	rejectLimits = commitrequest.StreamLimits{HasMaxSize: true, MaxSize: 500, HasMaxSizePerTenant: true, MaxSizePerTenant: 200}
)

// Random requests of EMIT, TRUNCATE, and PURGE TENANT on two streams leave
// the state that a model of the rules gives: the expiry before the limits,
// the deletion of the oldest events of the tenant and then of the shard, the
// rejection of the tenant before the stream, and the sequence numbers that
// survive the deletions. After each request, each tenant with events has one
// key among the oldest events, at its oldest event, a tenant with no event
// has none, and a purged tenant has no key. The run with a tiny cache reads
// the state again for each decision.
func TestStreamOperationsKeepTheModelOfTheStreams(t *testing.T) {
	for _, cache := range []int64{0, 2 << 10, 64} {
		t.Run(fmt.Sprintf("cache %d bytes", cache), func(t *testing.T) {
			e := newStreamEnv(cache)
			rng := rand.New(rand.NewPCG(7, uint64(cache)))
			tenants := []string{"", "a", "b", "c"}
			model := streamModel{}
			for step := range 400 {
				e.clk.add(time.Duration(rng.IntN(1500)) * time.Millisecond)
				var ops []commitrequest.StreamOp
				for range 1 + rng.IntN(3) {
					stream := logentry.StreamID(1 + rng.IntN(2))
					lim := dropLimits
					if stream == 2 {
						lim = rejectLimits
					}
					tenant := tenants[rng.IntN(len(tenants))]
					switch r := rng.IntN(20); {
					case r < 17:
						ops = append(ops, e.emit(stream, tenant, 10+rng.IntN(60), lim))
					case r < 18:
						ops = append(ops, commitrequest.StreamTruncate{Stream: stream, HasTenant: tenant != "", Tenant: tenant})
					case r < 19:
						ops = append(ops, commitrequest.StreamExpire{Stream: stream, MaxAgeMicros: 3_000_000})
					case tenant != "":
						ops = append(ops, commitrequest.StreamPurgeTenant{Stream: stream, Tenant: tenant})
					}
				}
				if len(ops) == 0 {
					continue
				}
				next, reason, ok := model.apply(ops, e.clk.Now().UnixMicro())
				before := e.j.count()
				ans, err := e.commitOps(t, ops...)
				if !ok {
					if !hasReason(err, reason) || e.j.count() != before {
						t.Fatalf("step %d: the request = %+v, %v, and %d entries, want %s and no entry", step, ans, err, e.j.count()-before, reason.Reason())
					}
					continue
				}
				if err != nil || ans.Kind != Committed {
					t.Fatalf("step %d: the request = %+v, %v, want Committed", step, ans, err)
				}
				model = next
				e.check(t, model)
			}
			if e.a.streams.bytes > e.a.streams.maxBytes {
				t.Fatalf("the cache holds %d bytes, more than its budget of %d", e.a.streams.bytes, e.a.streams.maxBytes)
			}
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
			e.a.Release(ans.LSN)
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
			if a.Position != want-1 {
				t.Fatalf("the entry at LSN %d appends at the position %d, want %d", lsn, a.Position, want-1)
			}
			for _, raw := range a.Events {
				ev, err := logentry.DecodeStreamEvent(raw)
				if err != nil || ev.Seq != want {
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
	bySeq, err := keyspace.StreamBySeqSpan(3, keyspace.ForTenant("a"))
	if err != nil {
		t.Fatal(err)
	}
	read := []Range{{Lower: bySeq.Start, Upper: bySeq.End}}
	for name, op := range map[string]commitrequest.StreamOp{
		"an EMIT":    e.emit(3, "a", 10, commitrequest.StreamLimits{}),
		"a TRUNCATE": commitrequest.StreamTruncate{Stream: 3, HasTenant: true, Tenant: "a"},
	} {
		snapshot := e.j.last
		e.mustCommit(t, op)
		ans := commit(t, e.a, Request{Snapshot: snapshot, Reads: read, Mutations: puts("x")})
		if ans.Kind != Aborted || ans.Reason != Conflict {
			t.Errorf("a read of the events of the tenant before %s = %+v, want a conflict", name, ans)
		}
		other := commit(t, e.a, Request{Snapshot: snapshot, Reads: []Range{Point(keyspace.StreamShardStatsKey(3))}, Mutations: puts("y")})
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
	lim := commitrequest.StreamLimits{HasMaxSize: true, MaxSize: 100, HasMaxSizePerTenant: true, MaxSizePerTenant: 60}
	e.mustCommit(t, e.emit(1, "a", 50, lim), e.emit(1, "", 40, lim))
	before := e.j.count()
	for _, c := range []struct {
		name   string
		op     commitrequest.StreamEmit
		reason reasons.Error
	}{
		{"past both limits", e.emit(1, "a", 20, lim), reasons.TenantQuotaExceeded},
		{"past the limit of the stream", e.emit(1, "b", 20, lim), reasons.StreamFull},
		{"no tenant past the limit of the stream", e.emit(1, "", 20, lim), reasons.StreamFull},
	} {
		if ans, err := e.commitOps(t, c.op); !hasReason(err, c.reason) {
			t.Errorf("%s: the request = %+v, %v, want %s", c.name, ans, err, c.reason.Reason())
		}
	}
	if e.j.count() != before {
		t.Errorf("the rejected requests wrote %d entries", e.j.count()-before)
	}
	if ans := e.mustCommit(t, e.emit(1, "", 10, lim)); ans.Emits[0].Seq != 3 {
		t.Errorf("the next event got the sequence number %d, want 3", ans.Emits[0].Seq)
	}
}

// A stream that has given the highest sequence number takes no event.
func TestAStreamThatGaveEverySequenceNumberRejectsAnEvent(t *testing.T) {
	e := newStreamEnv(0)
	e.cs.chunks[string(keyspace.StreamShardStatsKey(4))] = keyspace.EncodeStreamShardStats(keyspace.StreamShardStats{NextSeq: math.MaxUint64 - 1})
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
	lim := commitrequest.StreamLimits{HasMaxAge: true, MaxAgeMicros: 10_000_000, HasMaxSize: true, MaxSize: 100}
	e.mustCommit(t, e.emit(1, "a", 60, lim))
	e.clk.add(5 * time.Second)
	e.mustCommit(t, e.emit(1, "b", 30, lim))
	if _, err := e.commitOps(t, e.emit(1, "c", 30, lim)); !hasReason(err, reasons.StreamFull) {
		t.Fatalf("an EMIT to the full stream = %v, want STREAM_FULL", err)
	}
	e.clk.add(5 * time.Second)
	e.mustCommit(t, e.emit(1, "c", 30, lim))
	m := streamModel{1: {nextSeq: 4, end: 3, emitted: true, deleted: []uint64{0}, events: []modelEvent{
		{tenant: "b", seq: 2, at: t0.Add(5 * time.Second).UnixMicro(), pos: 1, size: 30},
		{tenant: "c", seq: 3, at: t0.Add(10 * time.Second).UnixMicro(), pos: 2, size: 30},
	}}}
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
		next, _, _ := m.apply(ops, e.clk.Now().UnixMicro())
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
		next, _, _ := m.apply([]commitrequest.StreamOp{expire}, e.clk.Now().UnixMicro())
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
	lim := commitrequest.StreamLimits{HasMaxSize: true, MaxSize: 100, HasMaxSizePerTenant: true, MaxSizePerTenant: 50, DropOldest: true}
	at := func(s int) int64 { return t0.Add(time.Duration(s) * time.Second).UnixMicro() }
	for _, tenant := range []string{"x", "a", "a", "y"} {
		e.clk.add(time.Second)
		e.mustCommit(t, e.emit(1, tenant, 20, lim))
	}
	// "a" has 40 bytes; 20 more pass its limit of 50, so its oldest event
	// goes, and not the older event of "x".
	e.clk.add(time.Second)
	e.mustCommit(t, e.emit(1, "a", 20, lim))
	// The shard has 80 bytes; 45 more pass its limit of 100, so the oldest
	// event of the shard, of "x", goes, and then the oldest of the shard
	// after it, of "a".
	e.clk.add(time.Second)
	e.mustCommit(t, e.emit(1, "b", 45, lim))
	e.check(t, streamModel{1: {nextSeq: 7, end: 6, emitted: true, deleted: []uint64{1, 0, 2}, events: []modelEvent{
		{tenant: "y", seq: 4, at: at(4), pos: 3, size: 20},
		{tenant: "a", seq: 5, at: at(5), pos: 4, size: 20},
		{tenant: "b", seq: 6, at: at(6), pos: 5, size: 45},
	}}})
}

// An EMIT before a TRUNCATE of its tenant in one request leaves no event,
// and an EMIT after it leaves its event. The sequence numbers go on after a
// TRUNCATE and a PURGE TENANT, and a purged tenant leaves no key.
func TestTruncateAndPurgeKeepTheOrderOfTheRequest(t *testing.T) {
	e := newStreamEnv(0)
	none := commitrequest.StreamLimits{}
	e.mustCommit(t, e.emit(1, "a", 10, none), e.emit(1, "b", 10, none))
	e.mustCommit(t, e.emit(1, "a", 10, none), commitrequest.StreamTruncate{Stream: 1, HasTenant: true, Tenant: "a"})
	ans := e.mustCommit(t, commitrequest.StreamTruncate{Stream: 1, HasTenant: true, Tenant: "b"}, e.emit(1, "b", 12, none))
	if ans.Emits[0].Seq != 4 {
		t.Fatalf("the event after the TRUNCATE got the sequence number %d, want 4", ans.Emits[0].Seq)
	}
	at := t0.UnixMicro()
	e.check(t, streamModel{1: {nextSeq: 5, end: 4, emitted: true, events: []modelEvent{{tenant: "b", seq: 4, at: at, pos: 3, size: 12}}}})

	e.mustCommit(t, e.emit(1, "a", 10, none), e.emit(2, "a", 10, none))
	e.mustCommit(t, commitrequest.StreamPurgeTenant{Stream: 1, Tenant: "a"}, commitrequest.StreamPurgeTenant{Stream: 2, Tenant: "a"})
	for k := range e.streamKeys() {
		if kind, _ := keys.KindOf([]byte(k)); kind == keys.StreamEvent {
			if _, tenant, _, err := keyspace.DecodeStreamEventPrefix([]byte(k)); err == nil && tenant == keyspace.ForTenant("a") {
				t.Errorf("the purged tenant has the key %x", k)
			}
		} else if _, _, _, err := keyspace.DecodeStreamShardAgeKey([]byte(k)); err == nil {
			if tenant, _ := keyspace.DecodeStreamShardAgeValue(e.streamKeys()[k]); tenant == keyspace.ForTenant("a") {
				t.Errorf("the purged tenant is in the oldest event %x", k)
			}
		}
	}
	if ans := e.mustCommit(t, e.emit(2, "a", 10, none)); ans.Emits[0].Seq != 2 {
		t.Errorf("the event after the PURGE TENANT got the sequence number %d, want 2", ans.Emits[0].Seq)
	}
}

// Finalize gets the sequence numbers and the times of the events before the
// entry, and the entry ends with its mutations. When it fails, the request
// writes no entry and gives no number away.
func TestFinalizeSeesTheEventsBeforeTheEntry(t *testing.T) {
	e := newStreamEnv(0)
	e.clk.add(1500 * time.Nanosecond)
	var got commitrequest.Finalized
	record := logentry.TablePut{Key: []byte("idempotency"), Value: []byte("response")}
	ops := []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{}), e.emit(1, "", 10, commitrequest.StreamLimits{})}
	ans, err := e.a.Commit(t.Context(), Request{StreamOps: ops, Finalize: func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
		got = f
		return []logentry.Mutation{record}, nil
	}})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("Commit = %+v, %v", ans, err)
	}
	e.a.Release(ans.LSN)
	at := t0.Add(time.Microsecond)
	want := []commitrequest.AssignedEmit{
		{EventID: ops[0].(commitrequest.StreamEmit).Event.EventID, Seq: 1, EmittedAt: at, VisibleAt: at},
		{EventID: ops[1].(commitrequest.StreamEmit).Event.EventID, Seq: 2, EmittedAt: at, VisibleAt: at},
	}
	if !slices.Equal(got.Emits, want) || !slices.Equal(ans.Emits, want) || !got.CommitTime.Equal(t0.Add(1500*time.Nanosecond)) {
		t.Fatalf("Finalize got %+v and the answer has %+v, want %+v", got, ans.Emits, want)
	}
	ms := e.j.entry(t, ans.LSN).Mutations
	if last, ok := ms[len(ms)-1].(logentry.TablePut); !ok || !bytes.Equal(last.Key, record.Key) {
		t.Fatalf("the entry ends with %+v, want the mutation of Finalize", ms[len(ms)-1])
	}

	before := e.j.count()
	tooLarge := dberr.New(reasons.SizeLimitExceeded, "the response is too large")
	_, err = e.a.Commit(t.Context(), Request{StreamOps: []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})}, Finalize: func(commitrequest.Finalized) ([]logentry.Mutation, error) {
		return nil, tooLarge
	}})
	if !errors.Is(err, tooLarge) || e.j.count() != before {
		t.Fatalf("a failed Finalize gave %v and %d entries, want its error and no entry", err, e.j.count()-before)
	}
	if ans := e.mustCommit(t, e.emit(1, "a", 10, commitrequest.StreamLimits{})); ans.Emits[0].Seq != 3 {
		t.Fatalf("the event after the failed Finalize got the sequence number %d, want 3", ans.Emits[0].Seq)
	}
}

// A decision that needs more of the oldest events than one read reads more,
// and decides again: an expiry of more events than a window deletes them
// all.
func TestAnExpiryReadsMoreThanOneWindowOfTheOldestEvents(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{HasMaxAge: true, MaxAgeMicros: 1_000_000}
	m := streamModel{}
	for i := range 3 * streamWindow {
		ops := []commitrequest.StreamOp{e.emit(1, []string{"a", "a", "b", ""}[i%4], 10, lim)}
		next, _, _ := m.apply(ops, e.clk.Now().UnixMicro())
		e.mustCommit(t, ops...)
		m = next
		e.clk.add(time.Microsecond)
	}
	e.a.streams.mu.Lock()
	e.a.streams.items = map[string]*streamItem{}
	e.a.streams.head, e.a.streams.tail, e.a.streams.bytes = nil, nil, 0
	e.a.streams.floor = e.j.last
	e.a.streams.mu.Unlock()
	e.clk.add(2 * time.Second)
	ops := []commitrequest.StreamOp{e.emit(1, "a", 10, lim)}
	next, _, _ := m.apply(ops, e.clk.Now().UnixMicro())
	reads := e.cs.readCount()
	e.mustCommit(t, ops...)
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

// The cache keeps its budget: requests of many tenants hold at most its
// budget of bytes, and the state stays right when it drops items.
func TestTheCacheOfTheStreamsKeepsItsBudget(t *testing.T) {
	if got := newStreamEnv(0).a.streams.maxBytes; got != maxStreamCacheBytes {
		t.Fatalf("the budget is %d bytes, want %d", got, maxStreamCacheBytes)
	}
	e := newStreamEnv(smallStreamCacheBytes)
	lim := commitrequest.StreamLimits{HasMaxAge: true, MaxAgeMicros: 1_000_000, HasMaxSize: true, MaxSize: 1 << 20, DropOldest: true}
	m := streamModel{}
	for i := range 600 {
		ops := []commitrequest.StreamOp{e.emit(logentry.StreamID(1+i%3), fmt.Sprintf("tenant-%03d", i%150), 20, lim)}
		next, _, _ := m.apply(ops, e.clk.Now().UnixMicro())
		e.mustCommit(t, ops...)
		m = next
		e.clk.add(10 * time.Millisecond)
		if e.a.streams.bytes > smallStreamCacheBytes {
			t.Fatalf("step %d: the cache holds %d bytes, more than %d", i, e.a.streams.bytes, smallStreamCacheBytes)
		}
	}
	e.check(t, m)
	if e.a.streams.floor == 0 {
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
		{"a limit of 0", Request{StreamOps: []commitrequest.StreamOp{bad(func(o *commitrequest.StreamEmit) { o.Limits.HasMaxSize = true })}}, "not more than 0"},
		{"an empty tenant ID", Request{StreamOps: []commitrequest.StreamOp{commitrequest.StreamPurgeTenant{Stream: 1}}}, "empty tenant ID"},
		{"a tenant ID with the byte 00", Request{StreamOps: []commitrequest.StreamOp{bad(func(o *commitrequest.StreamEmit) { o.Event.Tenant = "a\x00" })}}, "tenant ID"},
		{"two limits of one stream", Request{StreamOps: []commitrequest.StreamOp{ok, bad(func(o *commitrequest.StreamEmit) { o.Limits.DropOldest = true })}}, "differ"},
		{"a mutation of the state of the streams", Request{StreamOps: []commitrequest.StreamOp{ok}, Mutations: []logentry.Mutation{logentry.TableDelete{Key: keyspace.StreamShardStatsKey(1)}}}, "writes the state of the streams"},
		{"no operation", Request{StreamOps: []commitrequest.StreamOp{nil}}, "the operations are the types"},
	} {
		if _, err := e.a.Commit(t.Context(), c.req); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: Commit error = %v, want one that says %q", c.name, err, c.want)
		}
	}
	noReader := Start(Config{Journal: newJournal(0), Clock: fixedClock{}, ReadChunk: e.cs.read})
	if _, err := noReader.Commit(t.Context(), Request{StreamOps: []commitrequest.StreamOp{ok}}); err == nil || !strings.Contains(err.Error(), "no ReadChunk or ReadRange") {
		t.Errorf("Commit without a ReadRange = %v, want an error", err)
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
	meta := keyspace.StreamMetaGroupSpan(1)
	events := keyspace.StreamEventGroupSpan(1)
	commit(t, e.a, Request{Snapshot: e.j.last, Mutations: []logentry.Mutation{
		logentry.TableDeleteRange{Lower: meta.Start, Upper: meta.End},
		logentry.TableDeleteRange{Lower: events.Start, Upper: events.End},
	}})
	if ans := e.mustCommit(t, e.emit(1, "a", 10, commitrequest.StreamLimits{})); ans.Emits[0].Seq != 1 {
		t.Fatalf("the event after the deletion got the sequence number %d, want 1 from the state", ans.Emits[0].Seq)
	}
}
