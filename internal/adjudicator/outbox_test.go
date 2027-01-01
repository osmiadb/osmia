package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/outboxstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// outboxEnv is an Adjudicator of one shard, over a journal and a state in
// memory, that sends and receives the events of EMIT ASYNC INTO.
type outboxEnv struct {
	*streamEnv
	shard  string
	epoch  uint64
	idList uint64
}

func newOutboxEnv(shard string, cacheBytes int64) *outboxEnv {
	j := newJournal(0)
	e := &outboxEnv{streamEnv: &streamEnv{j: j, cs: newChunkStore(j), clk: &streamClock{now: t0}}, shard: shard, epoch: 1}
	e.a = Start(Config{
		Journal: j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: e.cs.readState, MaxStreamCacheBytes: cacheBytes,
		ShardID: ids.ShardID(shard), ShardMapEpoch: func() ids.ShardMapEpoch { return ids.ShardMapEpoch(e.epoch) },
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.WallNow().Time()) },
	})
	return e
}

// restart starts a new Adjudicator of the shard over its state, as a new
// term does, with an empty cache.
func (e *outboxEnv) restart(t *testing.T, cacheBytes int64) {
	t.Helper()
	var at opt.Val[ids.Stamp]
	if e.j.last > 0 {
		e.j.mu.Lock()
		data := e.j.entries[e.j.last]
		e.j.mu.Unlock()
		entry, err := logentry.DecodeEntry(e.j.last, data)
		if err != nil {
			t.Fatal(err)
		}
		at = opt.Some(entry.LeaderTime)
	}
	e.a = Start(Config{
		Journal: e.j, Clock: e.clk, ReadChunk: e.cs.read, ReadState: e.cs.readState, MaxStreamCacheBytes: cacheBytes,
		Floor: e.j.last, LeaderTime: at, ShardID: ids.ShardID(e.shard), ShardMapEpoch: func() ids.ShardMapEpoch { return ids.ShardMapEpoch(e.epoch) },
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(e.clk.WallNow().Time()) },
	})
}

// do commits the operations ops as one request of the tenant src, whose
// entry comes at or after floor.
func (e *outboxEnv) do(t *testing.T, src keyspace.Tenant, floor time.Time, ops ...commitrequest.StreamOp) (Answer, error) {
	t.Helper()
	var minStamp opt.Val[ids.Stamp]
	if !floor.IsZero() {
		minStamp = opt.Some(ids.StampOf(floor))
	}
	ans, err := e.a.Commit(t.Context(), Request{Snapshot: e.j.last, Tenant: src, MinCommitTime: minStamp, StreamOps: ops})
	if err == nil && ans.Kind == Committed && ans.LSN != 0 {
		e.a.Release(ans.Ticket)
	}
	return ans, err
}

func (e *outboxEnv) must(t *testing.T, src keyspace.Tenant, floor time.Time, ops ...commitrequest.StreamOp) Answer {
	t.Helper()
	ans, err := e.do(t, src, floor, ops...)
	if err != nil || ans.Kind != Committed {
		t.Fatalf("commit of %d operations of EMIT ASYNC INTO = %+v, %v, want Committed", len(ops), ans, err)
	}
	return ans
}

// emitTo returns an OutboxEmit of a new event to the receiver dst and the
// target, whose typed columns have size bytes.
func testTargetIdent(name string) dberr.Ident {
	id, ok := outboxkey.ParseTargetIdent(name)
	if !ok {
		panic("invalid test ident: " + name)
	}
	return dberr.IdentOf(id)
}

func testQualifiedIdent(schema, name string) dberr.Ident {
	return dberr.Qualified(testTargetIdent(schema), testTargetIdent(name))
}

func (e *outboxEnv) emitTo(dst keyspace.Tenant, target uint64, size int) commitrequest.OutboxEmit {
	e.idList++
	id := emitID(e.idList)
	id[1] = byte(len(e.shard))
	return commitrequest.OutboxEmit{Dst: dst, Target: ids.ObjectID(target), TargetKind: outboxkey.OutboxTargetStream, TargetSchema: testTargetIdent("app"), TargetName: testTargetIdent("s"),
		Payload: outboxkey.OutboxPayload{EventID: id, CatalogVersion: 1, Columns: bytes.Repeat([]byte{'c'}, size)}}
}

// state returns the keys of the kinds of EMIT ASYNC INTO of the state of
// the shard, and their values.
func (e *outboxEnv) state() map[string][]byte {
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	out := map[string][]byte{}
	for k, v := range e.cs.chunks {
		if kind, ok := keys.KindOf([]byte(k)); ok && (kind == keys.OutboxMeta || kind == keys.OutboxPayload || kind == keys.InboxDedup || kind == keys.RetiredDedup) {
			out[k] = v
		}
	}
	return out
}

// allKeys returns every key of the state of the shard, and its value.
func (e *outboxEnv) allKeys() map[string][]byte {
	e.cs.mu.Lock()
	defer e.cs.mu.Unlock()
	e.cs.applyLocked()
	return maps.Clone(e.cs.chunks)
}

// entryOf returns the mutations of the entry at lsn.
func (e *outboxEnv) entryOf(t *testing.T, lsn logentry.LSN) []logentry.Mutation {
	t.Helper()
	e.j.mu.Lock()
	data := e.j.entries[lsn]
	e.j.mu.Unlock()
	entry, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		t.Fatal(err)
	}
	return entry.Mutations
}

// held is an event that the outbox of a sender holds, as its keys say.
type held struct {
	g     outboxkey.OutboxGroup
	pos   outboxkey.OutboxPos
	entry outboxkey.OutboxEntry
}

type outboxCheckKind uint8

const (
	outboxCheckIgnore outboxCheckKind = iota
	outboxCheckPayload
	outboxCheckMeta
)

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var outboxCheckKinds = keys.NewTable(keys.Cases[outboxCheckKind]{
	OutboxPayload:     outboxCheckPayload,
	OutboxMeta:        outboxCheckMeta,
	TableRow:          outboxCheckIgnore,
	IndexEntry:        outboxCheckIgnore,
	UniqueEntry:       outboxCheckIgnore,
	AutoIncrement:     outboxCheckIgnore,
	IdempotencyKey:    outboxCheckIgnore,
	Job:               outboxCheckIgnore,
	StatementStats:    outboxCheckIgnore,
	Descriptor:        outboxCheckIgnore,
	Name:              outboxCheckIgnore,
	IdCounter:         outboxCheckIgnore,
	ConsumerState:     outboxCheckIgnore,
	Role:              outboxCheckIgnore,
	Grant:             outboxCheckIgnore,
	Token:             outboxCheckIgnore,
	Issuer:            outboxCheckIgnore,
	TokenHash:         outboxCheckIgnore,
	ClusterState:      outboxCheckIgnore,
	StreamEnd:         outboxCheckIgnore,
	ColumnarPart:      outboxCheckIgnore,
	ColumnarWatermark: outboxCheckIgnore,
	ShardMap:          outboxCheckIgnore,
	RowIdCounter:      outboxCheckIgnore,
	RowIdMap:          outboxCheckIgnore,
	ColumnarMark:      outboxCheckIgnore,
	StreamEvent:       outboxCheckIgnore,
	StreamMeta:        outboxCheckIgnore,
	ScheduleState:     outboxCheckIgnore,
	TenantFence:       outboxCheckIgnore,
	InboxDedup:        outboxCheckIgnore,
	RetiredDedup:      outboxCheckIgnore,
	ControlState:      outboxCheckIgnore,
	DatabaseId:        outboxCheckIgnore,
	TenantStats:       outboxCheckIgnore,
	JobProgress:       outboxCheckIgnore,
	TenantJob:         outboxCheckIgnore,
	TableJobLease:     outboxCheckIgnore,
	ActiveDmlJob:      outboxCheckIgnore,
	JobData:           outboxCheckIgnore,
	RowCell:           outboxCheckIgnore,
	StampSigningKey:   outboxCheckIgnore,
	EventEntry:        outboxCheckIgnore,
	EventMeta:         outboxCheckIgnore,
})

// checkOutbox checks that the keys of the outbox of the shard agree: every
// key of counts, of a group, of an index of the groups, and of a payload
// follows from the keys of the events that the outbox holds. It returns
// those events in the order of their keys.
func checkOutbox(t *testing.T, kv map[string][]byte) []held {
	t.Helper()
	var events []held
	payloads := map[string]bool{}
	got := map[string][]byte{}
	for k, v := range kv {
		key := []byte(k)
		kind, _ := keys.KindOf(key)
		switch outboxCheckKinds.Get(kind) {
		case outboxCheckIgnore:
		case outboxCheckPayload:
			payloads[k] = true
		case outboxCheckMeta:
			mk, err := outboxkey.DecodeOutboxMetaKey(key)
			if err != nil {
				t.Fatalf("an outbox_meta key %x: %v", key, err)
			}
			switch mk.Kind {
			case outboxkey.OutboxEntryKind:
				ent, err := outboxkey.DecodeOutboxEntry(v)
				if err != nil {
					t.Fatal(err)
				}
				events = append(events, held{g: mk.Group, pos: mk.Pos, entry: ent})
			case outboxkey.OutboxPendingRetire:
			case outboxkey.OutboxSenderStats, outboxkey.OutboxGroupStats, outboxkey.OutboxSenderHourCount,
				outboxkey.OutboxShardStats, outboxkey.OutboxGroupAge, outboxkey.OutboxHourRefCount, outboxkey.OutboxDestIndex:
				got[k] = v
			}
		}
	}
	slices.SortFunc(events, func(a, b held) int {
		ka, _ := outboxkey.OutboxEntryKey(a.g, a.pos)
		kb, _ := outboxkey.OutboxEntryKey(b.g, b.pos)
		return bytes.Compare(ka, kb)
	})
	want := map[string][]byte{}
	add := func(key []byte, err error, size uint64) {
		if err != nil {
			t.Fatal(err)
		}
		var c outboxkey.OutboxStats
		if v, ok := want[string(key)]; ok {
			c, _ = outboxkey.DecodeOutboxStats(v)
		}
		c.Count++
		c.Bytes += size
		want[string(key)] = outboxkey.EncodeOutboxStats(c)
	}
	count := func(key []byte, err error) {
		if err != nil {
			t.Fatal(err)
		}
		var n uint64
		if v, ok := want[string(key)]; ok {
			n, _ = outboxkey.DecodeOutboxCount(v)
		}
		want[string(key)] = outboxkey.EncodeOutboxCount(n + 1)
	}
	groups := map[string]*outboxkey.OutboxGroupMeta{}
	var order []outboxkey.OutboxGroup
	for _, h := range events {
		size := uint64(h.entry.RetainedSize)
		pk, err := outboxkey.OutboxPayloadKey(h.entry.EmitHour, h.g, h.pos)
		if err != nil {
			t.Fatal(err)
		}
		if !payloads[string(pk)] {
			t.Errorf("the outbox holds an event of the group %+v at %+v with no payload", h.g, h.pos)
		}
		delete(payloads, string(pk))
		sk, err := outboxkey.OutboxSenderStatsKey(h.g.Src)
		add(sk, err, size)
		add(outboxkey.OutboxShardStatsKey(), nil, size)
		hk, err := outboxkey.OutboxSenderHourKey(h.g.Src, h.entry.EmitHour)
		count(hk, err)
		count(outboxkey.OutboxHourRefKey(h.entry.EmitHour), nil)
		gk, err := outboxkey.OutboxGroupKey(h.g)
		if err != nil {
			t.Fatal(err)
		}
		m, ok := groups[string(gk)]
		if !ok {
			m = &outboxkey.OutboxGroupMeta{OldestEmittedAtMicros: h.entry.EmittedAtMicros}
			groups[string(gk)] = m
			order = append(order, h.g)
		}
		m.PendingCount++
		m.PendingBytes += size
	}
	for k := range payloads {
		t.Errorf("the outbox has the payload %x of no event", k)
	}
	for _, g := range order {
		gk, _ := outboxkey.OutboxGroupKey(g)
		m := groups[string(gk)]
		v, ok := got[string(gk)]
		if !ok {
			t.Errorf("the group %+v has events and no key", g)
			continue
		}
		have, err := outboxkey.DecodeOutboxGroupMeta(v)
		if err != nil {
			t.Fatal(err)
		}
		if have.PendingCount != m.PendingCount || have.PendingBytes != m.PendingBytes || have.OldestEmittedAtMicros != m.OldestEmittedAtMicros {
			t.Errorf("the group %+v has the counts %+v, and its events %+v", g, have, *m)
		}
		want[string(gk)] = v
		age, _ := outboxkey.OutboxGroupAgeKey(m.OldestEmittedAtMicros, g)
		dest, _ := outboxkey.OutboxDestIndexKey(g)
		want[string(age)], want[string(dest)] = []byte{}, []byte{}
	}
	// The count of an hour of the shard stays at 0 until a sweep.
	for k, v := range got {
		mk, _ := outboxkey.DecodeOutboxMetaKey([]byte(k))
		if _, in := want[k]; !in && mk.Kind == outboxkey.OutboxHourRefCount {
			if n, _ := outboxkey.DecodeOutboxCount(v); n == 0 {
				want[k] = v
			}
		}
	}
	for k, v := range want {
		if g, ok := got[k]; !ok || !bytes.Equal(g, v) {
			t.Errorf("the outbox has %x at the key %x, want %x", g, k, v)
		}
	}
	for k, v := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("the outbox has the key %x with %x, which no event needs", k, v)
		}
	}
	return events
}

// pendingRetire returns the event IDs that the keys of the events to retire
// of the shard hold, in the order of the keys.
func pendingRetire(t *testing.T, kv map[string][]byte) [][16]byte {
	t.Helper()
	var out [][16]byte
	span := outboxkey.OutboxPendingRetireSpan()
	for _, k := range slices.Sorted(maps.Keys(kv)) {
		if !span.Contains([]byte(k)) {
			continue
		}
		r, err := outboxkey.DecodeOutboxRetire(kv[k])
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, r.EventIDs...)
	}
	return out
}

// deliverOf returns the OutboxDeliver of the events that the sender s holds
// in the group g, at most n of them from the head, to a Stream with the
// limits lim.
func deliverOf(t *testing.T, s *outboxEnv, g outboxkey.OutboxGroup, n int, lim commitrequest.StreamLimits) commitrequest.OutboxDeliver {
	t.Helper()
	kv := s.state()
	d := commitrequest.OutboxDeliver{Group: g, Name: opt.Some(testQualifiedIdent("app", "s")), Limits: lim}
	for _, h := range checkOutbox(t, kv) {
		if h.g != g || len(d.Events) == n {
			continue
		}
		pk, _ := outboxkey.OutboxPayloadKey(h.entry.EmitHour, g, h.pos)
		p, err := outboxkey.DecodeOutboxPayload(kv[string(pk)])
		if err != nil {
			t.Fatal(err)
		}
		id, has := g.Dst.ID()
		d.Events = append(d.Events, commitrequest.OutboxDeliverEvent{Pos: h.pos, OriginShardID: p.OriginShardID, EmittedAtStamp: p.EmittedAtMicros, Event: logentry.StreamEvent{
			EventID: p.EventID, EmittedAt: p.Date(), HasTenant: has, TenantTypeID: g.Dst.TypeID(), Tenant: id, Payload: logentry.NewEventBytes(p.Columns),
		}})
	}
	return d
}

// ackOf returns the OutboxAck of the events of d, as the receiver decided
// them in ans.
func ackOf(d commitrequest.OutboxDeliver, ans Answer) commitrequest.OutboxAck {
	a := commitrequest.OutboxAck{Group: d.Group}
	for i, e := range d.Events {
		k := ans.OutboxDeliver[i].Kind
		if k == commitrequest.OutboxDeferredAfterPrefix {
			break
		}
		hour, _ := outboxkey.OutboxHour(e.EmittedAtStamp)
		a.Events = append(a.Events, commitrequest.OutboxAckEvent{Pos: e.Pos, EmitHour: uint64(hour), EventID: e.Event.EventID, Stored: k == commitrequest.OutboxStored || k == commitrequest.OutboxDuplicate})
	}
	return a
}

var (
	acme   = keyspace.ForTenant(testTenantType, "acme")
	beta   = keyspace.ForTenant(testTenantType, "beta")
	shopT  = keyspace.ForTenant(testTenantType+1, "shop-1")
	global = keyspace.NoTenant()
)

const outboxTarget = 7

// The events of EMIT ASYNC INTO keep T1 < T3 < T4 <= T5 under clocks that
// do not move: the receiver stores at T3 after the commit T1 of the emit,
// the sender removes at T4 after T3, and the receiver retires at T5 at or
// after T4. The sender removes the events with deletions of single keys,
// and the stored events keep their emitted_at T1 and get the visible_at T3.
func TestOutboxTimesFollowEachOtherUnderFrozenClocks(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	ans := snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 100), snd.emitTo(shopT, outboxTarget, 10))
	t1 := ans.CommitTime
	t1Stamp := ans.CommitStamp
	if len(ans.Emits) != 2 || !ans.Emits[0].EmittedAt.Equal(t1) {
		t.Fatalf("the emits got %+v, want two events emitted at the commit time %s", ans.Emits, t1)
	}
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	held := checkOutbox(t, snd.state())
	if len(held) != 2 || held[0].pos.SourceLSN != ans.LSN || held[1].pos.EmitOrdinal != 1 || held[0].entry.RetainedSize != 100 || held[1].entry.RetainedSize != 64 {
		t.Fatalf("the outbox holds %+v, want the two events at the LSN %d of the emit, with the sizes 100 and 64", held, ans.LSN)
	}
	d := deliverOf(t, snd, g, 10, commitrequest.StreamLimits{})
	got := rcv.must(t, global, t1Stamp.Time().Add(time.Microsecond), d)
	t3 := got.CommitTime
	t3Stamp := got.CommitStamp
	if t3Stamp <= t1Stamp || !t3.Equal(t1) || len(got.OutboxDeliver) != 2 || got.OutboxDeliver[0].Kind != commitrequest.OutboxStored || got.OutboxDeliver[1].Kind != commitrequest.OutboxStored {
		t.Fatalf("the delivery at (%s, stamp %d) decided %+v, want both stored at date %s with stamp > %d", t3, t3Stamp, got.OutboxDeliver, t1, t1Stamp)
	}
	for _, m := range rcv.entryOf(t, got.LSN) {
		if a, ok := m.(logentry.StreamAppend); ok {
			for _, data := range a.Events {
				ev, err := logentry.DecodeStreamEvent(data)
				if err != nil {
					t.Fatal(err)
				}
				if ev.EmittedAt != ids.EpochMicrosOf(t1) || ev.VisibleAt != ids.EpochMicrosOf(t3) {
					t.Fatalf("a delivered event has the emitted_at %d and the visible_at %d, want T1 %d and T3 %d", ev.EmittedAt, ev.VisibleAt, t1.UnixMicro(), t3.UnixMicro())
				}
			}
		}
	}
	ack := snd.must(t, acme, t3Stamp.Time().Add(time.Microsecond), ackOf(d, got))
	t4 := ack.CommitTime
	t4Stamp := ack.CommitStamp
	if t4Stamp <= t3Stamp || !t4.Equal(t3) {
		t.Fatalf("the ack committed at (%s, stamp %d), want date %s with stamp > %d", t4, t4Stamp, t3, t3Stamp)
	}
	for _, m := range snd.entryOf(t, ack.LSN) {
		if _, ok := m.(logentry.TableDeleteRange); ok {
			t.Fatalf("the entry of an OutboxAck deletes a range: %+v", m)
		}
	}
	if held := checkOutbox(t, snd.state()); len(held) != 0 {
		t.Fatalf("the outbox holds %+v after the ack of every event", held)
	}
	idList := pendingRetire(t, snd.state())
	if len(idList) != 2 || idList[0] != d.Events[0].Event.EventID {
		t.Fatalf("the sender keeps %x to retire, want the two stored events", idList)
	}
	ret := rcv.must(t, global, t4Stamp.Time(), commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: idList})
	if t5Stamp := ret.CommitStamp; t5Stamp < t4Stamp {
		t.Fatalf("the retirement committed at stamp %d, before T4 stamp %d", t5Stamp, t4Stamp)
	}
	hour, _ := outboxkey.OutboxHour(ret.CommitStamp)
	for _, id := range idList {
		inbox, _ := outboxkey.InboxDedupEventKey(shopT, id)
		retired, _ := outboxkey.RetiredDedupKey(hour, shopT, id)
		kv := rcv.state()
		if _, ok := kv[string(inbox)]; ok {
			t.Fatalf("the receiver keeps the record of %x after its retirement", id)
		}
		if v, ok := kv[string(retired)]; !ok || !bytes.Equal(v, outboxkey.EncodeDedupCommittedAt(t3Stamp)) {
			t.Fatalf("the retired record of %x = %x, %v, want T3 stamp %d", id, v, ok, t3Stamp)
		}
	}
	snd.must(t, acme, time.Time{}, commitrequest.OutboxClearPendingRetire{Dst: shopT, AckLSN: uint64(ack.LSN)})
	if idList := pendingRetire(t, snd.state()); len(idList) != 0 {
		t.Fatalf("the sender keeps %x after the clear", idList)
	}
	last := snd.j.last
	snd.must(t, acme, time.Time{}, commitrequest.OutboxClearPendingRetire{Dst: shopT, AckLSN: uint64(ack.LSN)})
	if snd.j.last != last {
		t.Fatalf("a second clear of the same events appended the entry %d", snd.j.last)
	}
}

// A second delivery of a stored event stores nothing: the record of the
// receiver says Duplicate with the commit time of the first store, before
// and after its retirement.
func TestOutboxDeliveryOfAStoredEventIsADuplicate(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	e := snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 80))
	d := deliverOf(t, snd, outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, 1, commitrequest.StreamLimits{})
	first := rcv.must(t, global, e.CommitStamp.Time().Add(time.Microsecond), d)
	before := rcv.allKeys()
	check := func(when string) {
		t.Helper()
		again := rcv.must(t, global, e.CommitStamp.Time().Add(time.Microsecond), d)
		if o := again.OutboxDeliver; len(o) != 1 || o[0].Kind != commitrequest.OutboxDuplicate || o[0].CommittedAt != first.CommitStamp {
			t.Fatalf("a delivery %s of a stored event = %+v, want Duplicate at %s", when, o, first.CommitTime)
		}
	}
	check("before the retirement")
	if after := rcv.allKeys(); !maps.EqualFunc(before, after, bytes.Equal) {
		t.Fatal("a duplicate delivery changed the state of the receiver")
	}
	rcv.must(t, global, time.Time{}, commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: [][16]byte{d.Events[0].Event.EventID}})
	rcv.clk.add(2 * time.Hour)
	check("two hours after the retirement")
	// Two events of one ID in one delivery store the event once.
	d2 := d
	d2.Events = append(slices.Clone(d.Events), d.Events...)
	d2.Events[0].Event.EventID[15]++
	d2.Events[1].Event.EventID = d2.Events[0].Event.EventID
	two := rcv.must(t, global, time.Time{}, d2)
	if o := two.OutboxDeliver; o[0].Kind != commitrequest.OutboxStored || o[1].Kind != commitrequest.OutboxDuplicate || o[1].CommittedAt != two.CommitStamp {
		t.Fatalf("a delivery with one event twice = %+v, want Stored and then Duplicate at the commit", o)
	}
}

// An OutboxRetireDedup retires only the records that the receiver still
// has: after a PURGE TENANT of the receiver deleted them, it writes no
// record of a retired event.
func TestOutboxRetireDedupAfterAPurgeWritesNothing(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	e := snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 80))
	d := deliverOf(t, snd, outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, 1, commitrequest.StreamLimits{})
	rcv.must(t, global, e.CommitStamp.Time().Add(time.Microsecond), d)
	span, err := outboxkey.InboxDedupSpan(shopT.Scope())
	if err != nil {
		t.Fatal(err)
	}
	ans, err := rcv.a.Commit(t.Context(), Request{Snapshot: rcv.j.last, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}}, Writes: []commitrequest.Range{{Lower: span.Start, Upper: span.End}}})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("the purge = %+v, %v", ans, err)
	}
	rcv.a.Release(ans.Ticket)
	before := rcv.state()
	rcv.must(t, global, time.Time{}, commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: [][16]byte{d.Events[0].Event.EventID}})
	if after := rcv.state(); !maps.EqualFunc(before, after, bytes.Equal) || len(after) != 0 {
		t.Fatalf("the retirement after the purge left %d keys, want none", len(after))
	}
}

// An OutboxAck of events that a drop already removed changes no count,
// and still keeps the IDs of the stored events to retire.
func TestOutboxAckAfterADropChangesNoCount(t *testing.T) {
	snd := newOutboxEnv("shard_1", 0)
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 80), snd.emitTo(beta, outboxTarget, 80))
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	d := deliverOf(t, snd, g, 1, commitrequest.StreamLimits{})
	drop := snd.must(t, global, time.Time{}, commitrequest.OutboxDrop{To: true, Tenant: shopT, Max: 10})
	if drop.OutboxDiscarded != 1 || drop.More {
		t.Fatalf("the drop = %+v, want one event discarded and no more", drop)
	}
	before := checkOutbox(t, snd.state())
	hour, _ := outboxkey.OutboxHour(d.Events[0].EmittedAtStamp)
	ack := commitrequest.OutboxAck{Group: g, Events: []commitrequest.OutboxAckEvent{{Pos: d.Events[0].Pos, EmitHour: uint64(hour), EventID: d.Events[0].Event.EventID, Stored: true}}}
	snd.must(t, acme, time.Time{}, ack)
	snd.must(t, acme, time.Time{}, ack)
	if after := checkOutbox(t, snd.state()); !slices.Equal(before, after) || len(after) != 1 {
		t.Fatalf("the acks after the drop left %+v, want %+v", after, before)
	}
	if idList := pendingRetire(t, snd.state()); len(idList) != 3 {
		t.Fatalf("the sender keeps %d events to retire, want the dropped event and the event of each ack", len(idList))
	}
}

// OutboxDiscard and OutboxDrop keep the first 256 events of each group that
// they discard as events to retire, and discard in chunks: More says that a
// next request discards more.
func TestOutboxDiscardAndDropKeepTheHeadOfEachGroupToRetire(t *testing.T) {
	snd := newOutboxEnv("shard_1", 0)
	var ops []commitrequest.StreamOp
	for range 300 {
		ops = append(ops, snd.emitTo(shopT, outboxTarget, 64))
	}
	for range 3 {
		ops = append(ops, snd.emitTo(shopT, outboxTarget+1, 64))
	}
	snd.must(t, acme, time.Time{}, ops...)
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	first := snd.must(t, global, time.Time{}, commitrequest.OutboxDiscard{Group: g, Cause: "target_dropped", Max: 200})
	if first.OutboxDiscarded != 200 || !first.More {
		t.Fatalf("the first discard = %+v, want 200 events and more", first)
	}
	second := snd.must(t, global, time.Time{}, commitrequest.OutboxDiscard{Group: g, Cause: "target_dropped", Max: 200})
	if second.OutboxDiscarded != 100 || second.More {
		t.Fatalf("the second discard = %+v, want 100 events and no more", second)
	}
	idList := pendingRetire(t, snd.state())
	if len(idList) != 300 || idList[0] != ops[0].(commitrequest.OutboxEmit).Payload.EventID || idList[200] != ops[200].(commitrequest.OutboxEmit).Payload.EventID {
		t.Fatalf("the discards keep %d events to retire, want the first 200 and then the first 100 events that each discarded", len(idList))
	}
	if held := checkOutbox(t, snd.state()); len(held) != 3 {
		t.Fatalf("the outbox holds %d events, want the 3 of the other target", len(held))
	}
	snd.must(t, acme, time.Time{}, ops[:300]...)
	drop := snd.must(t, global, time.Time{}, commitrequest.OutboxDrop{Tenant: acme, Max: commitrequest.MaxOutboxDiscardEvents})
	if drop.OutboxDiscarded != 303 || drop.More {
		t.Fatalf("the drop FROM = %+v, want 303 events", drop)
	}
	idList = pendingRetire(t, snd.state())[300:]
	if len(idList) != 256+3 {
		t.Fatalf("the drop keeps %d events to retire, want the first 256 of one group and the 3 of the other", len(idList))
	}
	if held := checkOutbox(t, snd.state()); len(held) != 0 {
		t.Fatalf("the outbox holds %d events after the drop of every event", len(held))
	}
}

// A drop with a cutoff discards only the events at or before the cutoff,
// and a drop with a target only the events to the target.
func TestOutboxDropFollowsItsCutoffAndTarget(t *testing.T) {
	snd := newOutboxEnv("shard_1", 0)
	a := snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64), snd.emitTo(shopT, outboxTarget+1, 64))
	snd.must(t, beta, time.Time{}, snd.emitTo(shopT, outboxTarget, 64))
	snd.epoch = 2
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64))
	got := snd.must(t, global, time.Time{}, commitrequest.OutboxDrop{To: true, Tenant: shopT, Target: opt.Some[ids.ObjectID](outboxTarget), Cutoff: opt.Some(outboxkey.OutboxCutoff{Epoch: 1, LSN: a.LSN + 1}), Max: 10})
	if got.OutboxDiscarded != 2 {
		t.Fatalf("the drop discarded %d events, want the 2 of epoch 1 to the target", got.OutboxDiscarded)
	}
	left := checkOutbox(t, snd.state())
	if len(left) != 2 || left[0].g.Target != outboxTarget || left[0].pos.OriginShardMapEpoch != 2 || left[1].g.Target != outboxTarget+1 {
		t.Fatalf("the outbox holds %+v, want the event of epoch 2 and the event of the other target", left)
	}
}

// A cutoff does not move back, and covers only the events of the sender
// shard that it names: of its target, or of every target for 0.
func TestOutboxCutoffMaxMergesAndMatchesTheShardOfTheEvent(t *testing.T) {
	rcv := newOutboxEnv("shard_2", 0)
	rec := func(target uint64, shard string, c outboxkey.OutboxCutoff) {
		rcv.must(t, global, time.Time{}, commitrequest.OutboxRecordCutoff{Dst: shopT, Target: ids.ObjectID(target), OriginShardID: ids.ShardID(shard), Cutoff: c})
	}
	rec(0, "shard_1", outboxkey.OutboxCutoff{Epoch: 1, LSN: 10})
	rec(0, "shard_1", outboxkey.OutboxCutoff{Epoch: 1, LSN: 5})
	rec(outboxTarget, "shard_3", outboxkey.OutboxCutoff{Epoch: 2, LSN: 1})
	key, _ := outboxkey.InboxDedupCutoffKey(shopT, 0, "shard_1")
	if c, _ := outboxkey.DecodeOutboxCutoff(rcv.state()[string(key)]); c != (outboxkey.OutboxCutoff{Epoch: 1, LSN: 10}) {
		t.Fatalf("the cutoff after an earlier one = %+v, want it to stay at 1/10", c)
	}
	ev := func(shard string, epoch, lsn uint64, n byte) commitrequest.OutboxDeliverEvent {
		id, _ := shopT.ID()
		return commitrequest.OutboxDeliverEvent{Pos: outboxkey.OutboxPos{OriginShardMapEpoch: ids.ShardMapEpoch(epoch), SourceLSN: logentry.LSN(lsn)}, OriginShardID: ids.ShardID(shard),
			Event: logentry.StreamEvent{EventID: [16]byte{9, n}, EmittedAt: ids.EpochMicros(t0.UnixMicro() - 10), HasTenant: true, TenantTypeID: shopT.TypeID(), Tenant: id}}
	}
	d := commitrequest.OutboxDeliver{Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, Name: opt.Some(testQualifiedIdent("app", "s")), Events: []commitrequest.OutboxDeliverEvent{
		ev("shard_1", 1, 8, 1), ev("shard_2", 1, 8, 2), ev("shard_1", 1, 11, 3), ev("shard_3", 1, 99, 4), ev("shard_3", 2, 1, 5), ev("shard_3", 2, 2, 6),
	}}
	got := rcv.must(t, global, time.Time{}, d)
	want := []commitrequest.OutboxDeliverKind{commitrequest.OutboxCutoffDropped, commitrequest.OutboxStored, commitrequest.OutboxStored, commitrequest.OutboxCutoffDropped, commitrequest.OutboxCutoffDropped, commitrequest.OutboxStored}
	for i, o := range got.OutboxDeliver {
		if o.Kind != want[i] {
			t.Fatalf("the delivery decided %+v, want the kinds %v", got.OutboxDeliver, want)
		}
	}
}

// The delivery stores nothing while PAUSE OUTBOX pauses it, and fails with
// TENANT_FENCED while the receiver is fenced.
func TestOutboxDeliveryWaitsWhilePausedAndFailsWhileFenced(t *testing.T) {
	rcv := newOutboxEnv("shard_2", 0)
	set := newTestSet()
	set.outboxPaused = true
	rcv.a.streams.cons.set = set
	rcv.a.streams.cons.source = nil
	id, _ := shopT.ID()
	d := commitrequest.OutboxDeliver{Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, Name: opt.Some(testQualifiedIdent("app", "s")), Events: []commitrequest.OutboxDeliverEvent{{
		OriginShardID: "shard_1", Event: logentry.StreamEvent{EventID: [16]byte{1}, EmittedAt: ids.EpochMicros(t0.UnixMicro() - 1), HasTenant: true, TenantTypeID: shopT.TypeID(), Tenant: id},
	}}}
	last := rcv.j.last
	got := rcv.must(t, global, time.Time{}, d)
	if got.OutboxDeliver[0].Kind != commitrequest.OutboxDeferredAfterPrefix || rcv.j.last != last {
		t.Fatalf("a delivery while paused = %+v, and the journal went from %d to %d, want the event to wait and no entry", got.OutboxDeliver, last, rcv.j.last)
	}
	set.outboxPaused = false
	rcv.a.fences.commit(fenceChange{tenant: shopT, fence: keyspace.TenantFence{FenceID: [16]byte{1}}})
	if _, err := rcv.do(t, global, time.Time{}, d); !hasReason(err, reasons.TenantFenced) {
		t.Fatalf("a delivery to a fenced receiver = %v, want TENANT_FENCED", err)
	}
}

// A delivery stores the events up to the first one that the limits of the
// target have no room for, and leaves the state as a delivery of those
// events alone does: it deletes no visible event for the event that does
// not fit. When the first event does not fit, the delivery fails.
func TestOutboxDeliveryStoresTheFittingPrefixOnly(t *testing.T) {
	for _, dropOldest := range []bool{false, true} {
		t.Run(fmt.Sprintf("drop_oldest=%v", dropOldest), func(t *testing.T) {
			lim := commitrequest.StreamLimits{MaxSize: opt.Some[uint64](400), DropOldest: dropOldest}
			visible, big := 100, 150
			if dropOldest {
				visible, big = 200, 320
			}
			setup := func() *outboxEnv {
				rcv := newOutboxEnv("shard_2", 0)
				old := rcv.emit(outboxTarget, "shop-1", 100, lim)
				old.Event.TenantTypeID = shopT.TypeID()
				rcv.mustCommit(t, at(old, t0.UnixMicro()+int64(time.Hour/time.Microsecond), 1))
				e := rcv.emit(outboxTarget, "shop-1", visible, lim)
				e.Event.TenantTypeID = shopT.TypeID()
				rcv.mustCommit(t, e)
				return rcv
			}
			id, _ := shopT.ID()
			ev := func(n byte, size int) commitrequest.OutboxDeliverEvent {
				return commitrequest.OutboxDeliverEvent{Pos: outboxkey.OutboxPos{SourceLSN: logentry.LSN(n)}, OriginShardID: "shard_1", Event: logentry.StreamEvent{
					EventID: [16]byte{7, n}, EmittedAt: ids.EpochMicros(t0.UnixMicro() - 1), HasTenant: true, TenantTypeID: shopT.TypeID(), Tenant: id, Payload: logentry.NewEventBytes(bytes.Repeat([]byte{'x'}, size)),
				}}
			}
			fit := []commitrequest.OutboxDeliverEvent{ev(1, 100), ev(2, 80)}
			full := setup()
			got := full.must(t, global, time.Time{}, commitrequest.OutboxDeliver{Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, Name: opt.Some(testQualifiedIdent("app", "s")), Limits: lim, Events: append(slices.Clone(fit), ev(3, big), ev(4, 10))})
			kinds := []commitrequest.OutboxDeliverKind{}
			for _, o := range got.OutboxDeliver {
				kinds = append(kinds, o.Kind)
			}
			if !slices.Equal(kinds, []commitrequest.OutboxDeliverKind{commitrequest.OutboxStored, commitrequest.OutboxStored, commitrequest.OutboxDeferredAfterPrefix, commitrequest.OutboxDeferredAfterPrefix}) {
				t.Fatalf("the delivery decided %v, want two stored and two that wait", kinds)
			}
			alone := setup()
			alone.must(t, global, time.Time{}, commitrequest.OutboxDeliver{Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, Name: opt.Some(testQualifiedIdent("app", "s")), Limits: lim, Events: fit})
			if a, b := full.allKeys(), alone.allKeys(); !maps.EqualFunc(a, b, bytes.Equal) {
				t.Fatal("a delivery whose third event does not fit left another state than a delivery of the first two events alone")
			}
			before := full.allKeys()
			_, err := full.do(t, global, time.Time{}, commitrequest.OutboxDeliver{Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, Name: opt.Some(testQualifiedIdent("app", "s")), Limits: lim, Events: []commitrequest.OutboxDeliverEvent{ev(5, 320)}})
			if !hasReason(err, reasons.BufferFull) {
				t.Fatalf("a delivery whose first event does not fit = %v, want BUFFER_FULL", err)
			}
			if after := full.allKeys(); !maps.EqualFunc(before, after, bytes.Equal) {
				t.Fatal("a failed delivery changed the state")
			}
		})
	}
}

// metaOf returns the values of the metadata fields of the error of the DB
// err: the limit, the object type, and the object name.
func metaOf(t *testing.T, err error) map[string]string {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("%v is no error of the DB", err)
	}
	out := map[string]string{}
	for name, f := range map[string]reasons.MetadataField{"limit": reasons.MetadataLimit, "objectType": reasons.MetadataObjectType, "objectName": reasons.MetadataObjectName} {
		if v, ok := e.Value(f); ok {
			out[name] = v
		}
	}
	return out
}

// floorOf returns the earliest commit stamp of a delivery of d: after the
// commit stamp of each of its events.
func floorOf(d commitrequest.OutboxDeliver) time.Time {
	var at ids.Stamp
	for _, e := range d.Events {
		at = max(at, e.EmittedAtStamp)
	}
	return at.Next().Time()
}

// The outbox takes events up to the limit of their group exactly, and up
// to the limit of their sender over all its groups: 64 MiB for each group,
// 256 MiB for a sender tenant, and 1 GiB for the Global Shard. The limits
// of a group and of a sender tenant fail with TENANT_QUOTA_EXCEEDED, the
// limit of the Global Shard with BUFFER_FULL, each with the limit outbox
// and no object. A full group leaves the other groups of its sender room up
// to the limit of the sender, and leaves the groups of other senders all
// their room.
func TestOutboxLimitsOfTheGroupAndTheSender(t *testing.T) {
	release := commitrequest.OutboxLimits{Group: 64 << 20, Sender: 256 << 20, Global: 1 << 30}
	if got := newOutboxEnv("shard_1", 0).a.streams.outbox.Limits(); got != release {
		t.Fatalf("the limits of the outbox are %+v, want %+v", got, release)
	}
	const group = 1 << 10
	lim := commitrequest.OutboxLimits{Group: group, Sender: 4 * group, Global: 16 * group}
	check := func(err error, r reasons.Error) {
		t.Helper()
		if !hasReason(err, r) {
			t.Fatalf("an emit over a limit = %v, want %v", err, r)
		}
		meta := metaOf(t, err)
		if meta["limit"] != "outbox" || meta["objectType"] != "" || meta["objectName"] != "" {
			t.Fatalf("the metadata of the limit = %v, want limit outbox and no object", meta)
		}
	}

	snd := newOutboxEnv("shard_1", 0)
	snd.a.streams.outbox.SetLimitsForTest(lim)
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, group-64), snd.emitTo(shopT, outboxTarget, 64))
	_, err := snd.do(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64))
	check(err, reasons.TenantQuotaExceeded)
	for k := range uint64(3) {
		snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget+1+k, group-64))
	}
	_, err = snd.do(t, acme, time.Time{}, snd.emitTo(global, outboxTarget, 3*64+1))
	check(err, reasons.TenantQuotaExceeded)
	snd.must(t, acme, time.Time{}, snd.emitTo(global, outboxTarget, 3*64))
	_, err = snd.do(t, acme, time.Time{}, snd.emitTo(global, outboxTarget+1, 64))
	check(err, reasons.TenantQuotaExceeded)
	snd.must(t, beta, time.Time{}, snd.emitTo(shopT, outboxTarget, group))
	checkOutbox(t, snd.state())

	gs := newOutboxEnv("global", 0)
	gs.a.streams.outbox.SetLimitsForTest(lim)
	gs.must(t, global, time.Time{}, gs.emitTo(global, outboxTarget, group))
	_, err = gs.do(t, global, time.Time{}, gs.emitTo(global, outboxTarget, 64))
	check(err, reasons.TenantQuotaExceeded)
	for k := range uint64(14) {
		gs.must(t, global, time.Time{}, gs.emitTo(global, outboxTarget+1+k, group))
	}
	gs.must(t, global, time.Time{}, gs.emitTo(shopT, outboxTarget, group-64), gs.emitTo(acme, outboxTarget, 64))
	_, err = gs.do(t, global, time.Time{}, gs.emitTo(beta, outboxTarget, 64))
	check(err, reasons.BufferFull)
	checkOutbox(t, gs.state())
}

// The hours of the outbox go with deletions of ranges: the payloads of an
// hour with no live event once the hour passed, the payloads of the removed
// events of an hour OutboxPartialSweepHours hours old whose other events wait,
// and the records of the retired events 3 hours after the hour of their
// retirement.
func TestOutboxSweepRemovesTheHoursThatNoEventNeeds(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	gA := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	gB := outboxkey.OutboxGroup{Src: beta, Dst: shopT, Target: outboxTarget}
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64), snd.emitTo(shopT, outboxTarget, 64))
	snd.must(t, beta, time.Time{}, snd.emitTo(shopT, outboxTarget, 64))
	snd.clk.add(time.Hour)
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64))
	payloadsOf := func(hour uint64) int {
		n := 0
		for k := range snd.state() {
			if outboxkey.OutboxPayloadGroupSpan(hour).Contains([]byte(k)) {
				n++
			}
		}
		return n
	}
	h0, _ := outboxkey.OutboxHour(ids.Stamp(t0.UnixMicro()))
	deliverAck := func(g outboxkey.OutboxGroup, n int) {
		d := deliverOf(t, snd, g, n, commitrequest.StreamLimits{})
		got := rcv.must(t, global, floorOf(d), d)
		snd.must(t, g.Src, got.CommitTime.Add(time.Microsecond), ackOf(d, got))
	}
	deliverAck(gA, 1)
	snd.clk.add(20 * time.Hour)
	if got := snd.must(t, global, time.Time{}, commitrequest.OutboxSweep{}); got.More {
		t.Fatal("a sweep left more work")
	}
	if n := payloadsOf(uint64(h0)); n != 2 {
		t.Fatalf("the hour of 21 hours ago has %d payloads after the sweep, want the 2 events that wait", n)
	}
	deliverAck(gA, 2)
	deliverAck(gB, 1)
	snd.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
	if n := payloadsOf(uint64(h0)) + payloadsOf(uint64(h0+1)); n != 0 {
		t.Fatalf("the past hours have %d payloads after their events went and a sweep", n)
	}
	checkOutbox(t, snd.state())
	for k := range snd.state() {
		if outboxkey.OutboxHourRefSpan().Contains([]byte(k)) {
			t.Fatalf("the shard keeps the count of an hour %x after the sweep of its payloads", k)
		}
	}

	idList := pendingRetire(t, snd.state())
	rcv.clk.now = snd.clk.now
	ret := rcv.must(t, global, time.Time{}, commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: idList})
	retiredAt, _ := outboxkey.OutboxHour(ids.Stamp(ret.CommitTime.UnixMicro()))
	retired := func() int {
		n := 0
		for k := range rcv.state() {
			if kind, _ := keys.KindOf([]byte(k)); kind == keys.RetiredDedup {
				n++
			}
		}
		return n
	}
	if n := retired(); n != len(idList) {
		t.Fatalf("the receiver has %d retired records, want %d", n, len(idList))
	}
	rcv.clk.add(2 * time.Hour)
	rcv.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
	if n := retired(); n != len(idList) {
		t.Fatalf("a sweep 2 hours after the retirement in the hour %d left %d records, want them all", retiredAt, n)
	}
	rcv.clk.add(time.Hour)
	sweep := rcv.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
	if n := retired(); n != 0 {
		t.Fatalf("a sweep 3 hours after the retirement left %d records", n)
	}
	ranges := 0
	for _, m := range rcv.entryOf(t, sweep.LSN) {
		if _, ok := m.(logentry.TableDeleteRange); ok {
			ranges++
		}
	}
	if ranges != 1 {
		t.Fatalf("the sweep of the retired records deleted %d ranges, want 1", ranges)
	}
}

// Random requests of EMIT ASYNC INTO on a sender and a receiver keep the
// keys of the outbox in agreement, and decide the same with a small cache
// that a new term empties as with a large cache that lasts: the states of
// both pairs of shards end the same.
func TestOutboxRandomRequestsKeepTheStateAndDoNotDependOnTheCache(t *testing.T) {
	for seed := range uint64(4) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			run := func(cacheBytes int64, restartEvery int) (map[string][]byte, map[string][]byte, []string) {
				rng := rand.New(rand.NewPCG(seed, 99))
				snd, rcv := newOutboxEnv("shard_1", cacheBytes), newOutboxEnv("shard_2", cacheBytes)
				srcs := []keyspace.Tenant{acme, beta}
				dsts := []keyspace.Tenant{shopT, keyspace.ForTenant(testTenantType+1, "shop-2")}
				var log []string
				for step := range 120 {
					if restartEvery > 0 && step%restartEvery == 0 {
						snd.restart(t, cacheBytes)
						rcv.restart(t, cacheBytes)
					}
					src := srcs[rng.IntN(2)]
					g := outboxkey.OutboxGroup{Src: src, Dst: dsts[rng.IntN(2)], Target: ids.ObjectID(outboxTarget + uint64(rng.IntN(2)))}
					switch k := rng.IntN(10); {
					case k < 4:
						var ops []commitrequest.StreamOp
						for range 1 + rng.IntN(4) {
							ops = append(ops, snd.emitTo(g.Dst, uint64(g.Target), 1+rng.IntN(200)))
						}
						snd.must(t, src, time.Time{}, ops...)
					case k < 7:
						d := deliverOf(t, snd, g, 1+rng.IntN(5), commitrequest.StreamLimits{MaxSize: opt.Some[uint64](2000), DropOldest: rng.IntN(2) == 0})
						if len(d.Events) == 0 {
							continue
						}
						got, err := rcv.do(t, global, floorOf(d), d)
						if err != nil {
							log = append(log, "deliver: "+err.Error())
							continue
						}
						if rng.IntN(4) > 0 {
							snd.must(t, src, got.CommitTime.Add(time.Microsecond), ackOf(d, got))
						}
					case k < 8:
						ans := snd.must(t, global, time.Time{}, commitrequest.OutboxDiscard{Group: g, Cause: "target_dropped", Max: 1 + rng.IntN(3)})
						log = append(log, fmt.Sprint("discard ", ans.OutboxDiscarded))
					case k < 9:
						if idList := pendingRetire(t, snd.state()); len(idList) > 0 {
							rcv.must(t, global, time.Time{}, commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: idList[:min(len(idList), commitrequest.MaxOutboxEvents)]})
						}
					default:
						snd.clk.add(time.Duration(rng.IntN(5)) * time.Hour)
						rcv.clk.add(time.Duration(rng.IntN(5)) * time.Hour)
						snd.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
						rcv.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
					}
					checkOutbox(t, snd.state())
				}
				return snd.allKeys(), rcv.allKeys(), log
			}
			s1, r1, l1 := run(0, 0)
			s2, r2, l2 := run(16<<10, 7)
			if !slices.Equal(l1, l2) {
				t.Fatalf("the decisions differ:\n%s\n%s", strings.Join(l1, "\n"), strings.Join(l2, "\n"))
			}
			// Cold-cache retries may consume stamps before prepare, so compare
			// both states strictly modulo stamp fields.
			if err := diffOutboxStateModStamp(s1, s2); err != nil {
				t.Fatalf("sender states differ: %v", err)
			}
			if err := diffOutboxStateModStamp(r1, r2); err != nil {
				t.Fatalf("receiver states differ: %v", err)
			}
		})
	}
}

// The entry of a request of EMIT ASYNC INTO writes no more than the
// MaxWrites of its emits, which the writes of the transaction count: for a
// new group, for a group that it adds to, from a tenant and from the Global
// Shard, with the longest tenant ID and headers.
func TestOutboxEmitWritesNoMoreThanItsBound(t *testing.T) {
	long := keyspace.ForTenant(testTenantType, longTenant)
	for _, src := range []keyspace.Tenant{long, global} {
		snd := newOutboxEnv("shard_1", 0)
		e := snd.emitTo(long, outboxTarget, 300)
		e.Payload.OrderingKey = opt.Some(longKey('o'))
		e.Payload.Headers = []outboxkey.OutboxHeader{{Name: "a", Value: "b"}}
		for range 2 {
			ans := snd.must(t, src, time.Time{}, e, e)
			bound, err := e.MaxWrites(src)
			if err != nil {
				t.Fatal(err)
			}
			if got := entryWrites(t, snd.j, ans.LSN); got > 2*bound {
				t.Fatalf("the entry of two emits of the sender %v writes %d bytes, more than twice the bound %d", src, got, bound)
			}
		}
	}
}

// A delivery to a Queue stores the events in the Queue, which delivers them
// to the workers of the receiver tenant with their emitted_at from the
// sender, and its limits reject the events that do not fit.
func TestOutboxDeliveryToAQueue(t *testing.T) {
	q := Consumer{
		ID: outboxTarget, Stream: outboxTarget, Start: ConsumerStartLatest, IsQueue: true, Name: testQualifiedIdent("app", "q"),
		Limits:      commitrequest.StreamLimits{MaxSizePerTenant: opt.Some[uint64](200), IsQueue: true},
		MaxInflight: 4, MaxInflightPerTenant: 4, AckWaitMicros: ids.DurationMicros(time.Hour.Microseconds()), MaxDeliver: 5, MaxDefer: 3, RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 8_000_000,
	}
	e := newConsumerEnv(newTestSet().add(q))
	id, _ := shopT.ID()
	ev := func(n byte, size int) commitrequest.OutboxDeliverEvent {
		return commitrequest.OutboxDeliverEvent{Pos: outboxkey.OutboxPos{SourceLSN: logentry.LSN(n)}, OriginShardID: "shard_1", Event: logentry.StreamEvent{
			EventID: [16]byte{5, n}, EmittedAt: ids.EpochMicros(t0.UnixMicro() - 7), HasTenant: true, TenantTypeID: shopT.TypeID(), Tenant: id, Payload: logentry.NewEventBytes(bytes.Repeat([]byte{'q'}, size)),
		}}
	}
	ans, err := e.a.Commit(t.Context(), Request{Snapshot: e.j.last, StreamOps: []commitrequest.StreamOp{commitrequest.OutboxDeliver{
		Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, Name: opt.Some(testQualifiedIdent("app", "q")), Limits: q.Limits, Events: []commitrequest.OutboxDeliverEvent{ev(1, 100), ev(2, 100), ev(3, 100)},
	}}})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("the delivery to the Queue = %+v, %v", ans, err)
	}
	e.a.Release(ans.Ticket)
	if o := ans.OutboxDeliver; o[0].Kind != commitrequest.OutboxStored || o[1].Kind != commitrequest.OutboxStored || o[2].Kind != commitrequest.OutboxDeferredAfterPrefix {
		t.Fatalf("the delivery to the Queue decided %+v, want two stored and one that waits", o)
	}
	got := e.deliver(t, q, 4)
	if len(got) != 2 || got[0].EmittedAt != ids.EpochMicros(t0.UnixMicro()-7) || got[0].EventID != [16]byte{5, 1} {
		t.Fatalf("the Queue delivered %+v, want the two stored events with the emitted_at of the sender", got)
	}
}

// A delivery that PAUSE OUTBOX or a fence of the receiver holds back
// commits no entry and changes no key: neither the expiry by max_age of
// the old events of its target nor the promotion of its scheduled events
// that are due.
func TestOutboxHeldDeliveryCommitsNothing(t *testing.T) {
	for _, hold := range []string{"paused", "fenced"} {
		for _, due := range []string{"expiry", "promotion"} {
			t.Run(hold+"/"+due, func(t *testing.T) {
				rcv := newOutboxEnv("shard_2", 0)
				var lim commitrequest.StreamLimits
				if due == "expiry" {
					lim = commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](ids.DurationMicros((10 * time.Second).Microseconds()))}
				}
				e := rcv.emit(outboxTarget, "shop-1", 100, lim)
				e.Event.TenantTypeID = shopT.TypeID()
				if due == "promotion" {
					e = at(e, t0.Add(10*time.Second).UnixMicro(), 1)
				}
				rcv.mustCommit(t, e)
				rcv.clk.add(20 * time.Second)
				if hold == "paused" {
					set := newTestSet()
					set.outboxPaused = true
					rcv.a.streams.cons.set = set
					rcv.a.streams.cons.source = nil
				} else {
					rcv.a.fences.commit(fenceChange{tenant: shopT, fence: keyspace.TenantFence{FenceID: [16]byte{1}}})
				}
				id, _ := shopT.ID()
				d := commitrequest.OutboxDeliver{Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}, Name: opt.Some(testQualifiedIdent("app", "s")), Limits: lim, Events: []commitrequest.OutboxDeliverEvent{{
					OriginShardID: "shard_1", Event: logentry.StreamEvent{EventID: [16]byte{1}, EmittedAt: ids.EpochMicros(rcv.clk.now.UnixMicro() - 1), HasTenant: true, TenantTypeID: shopT.TypeID(), Tenant: id},
				}}}
				last, before := rcv.j.last, rcv.allKeys()
				got, err := rcv.do(t, global, time.Time{}, d)
				switch {
				case hold == "paused" && (err != nil || got.OutboxDeliver[0].Kind != commitrequest.OutboxDeferredAfterPrefix):
					t.Fatalf("a delivery while paused = %+v, %v, want the event to wait", got, err)
				case hold == "fenced" && !hasReason(err, reasons.TenantFenced):
					t.Fatalf("a delivery to a fenced receiver = %v, want TENANT_FENCED", err)
				}
				if rcv.j.last != last || !maps.EqualFunc(before, rcv.allKeys(), bytes.Equal) {
					t.Fatalf("a held delivery moved the journal from %d to %d, or changed the state", last, rcv.j.last)
				}
			})
		}
	}
}

// A delivery finds the record of an event that the receiver retired in any
// hour that the sweep has not removed yet, also hours after the sweep would
// have removed it: the event is a duplicate with the commit time of its
// first store.
func TestOutboxDeliveryFindsTheRetiredRecordsThatTheSweepLeft(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64), snd.emitTo(shopT, outboxTarget, 64))
	d := deliverOf(t, snd, g, 2, commitrequest.StreamLimits{})
	first := rcv.must(t, global, floorOf(d), d)
	ack := snd.must(t, acme, first.CommitTime.Add(time.Microsecond), ackOf(d, first))
	idList := pendingRetire(t, snd.state())
	if len(idList) != 2 {
		t.Fatalf("the ack kept %d events to retire, want 2", len(idList))
	}
	// The two records go to two hours, which the delivery finds one after
	// the other.
	rcv.must(t, global, ack.CommitTime, commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: idList[:1]})
	rcv.clk.add(time.Hour)
	rcv.must(t, global, time.Time{}, commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: idList[1:]})
	for _, later := range []time.Duration{4 * time.Hour, 30 * time.Hour} {
		rcv.clk.add(later)
		again := rcv.must(t, global, time.Time{}, d)
		for i, o := range again.OutboxDeliver {
			if o.Kind != commitrequest.OutboxDuplicate || o.CommittedAt != first.CommitStamp {
				t.Fatalf("the delivery %s later decided the event %d as %+v, want a duplicate stored at %s", later, i, o, first.CommitTime)
			}
		}
	}
	rcv.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
	if again := rcv.must(t, global, time.Time{}, d); again.OutboxDeliver[0].Kind != commitrequest.OutboxStored {
		t.Fatalf("a delivery after the sweep of the records decided %+v, want the events stored", again.OutboxDeliver)
	}
}

// An OutboxAck with two events at one position fails and changes nothing,
// so the other events of the group still wait, and the counts agree with
// them.
func TestOutboxAckOfOnePositionTwiceFails(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 100), snd.emitTo(shopT, outboxTarget, 100))
	d := deliverOf(t, snd, g, 1, commitrequest.StreamLimits{})
	got := rcv.must(t, global, floorOf(d), d)
	a := ackOf(d, got)
	twice := commitrequest.OutboxAck{Group: g, Events: []commitrequest.OutboxAckEvent{a.Events[0], a.Events[0]}}
	last, before := snd.j.last, snd.allKeys()
	if ans, err := snd.do(t, acme, got.CommitTime.Add(time.Microsecond), twice); err == nil {
		t.Fatalf("an ack of one position twice = %+v, want an error", ans)
	}
	if snd.j.last != last || !maps.EqualFunc(before, snd.allKeys(), bytes.Equal) {
		t.Fatalf("an ack that failed moved the journal from %d to %d, or changed the state", last, snd.j.last)
	}
	snd.must(t, acme, got.CommitTime.Add(time.Microsecond), a)
	if held := checkOutbox(t, snd.state()); len(held) != 1 {
		t.Fatalf("the outbox holds %d events after the ack of 1 of 2, want 1", len(held))
	}
}

// A sweep removes each past hour with no live event, also when an older
// hour with live events has more runs of removed events than one sweep
// deletes: the older hour does not hold it back, and the sweep ends with
// no More.
func TestOutboxSweepRemovesTheEmptyHoursBeforeThePartialHours(t *testing.T) {
	const groups = outboxstage.MaxSweepRanges + 4
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	var emits []commitrequest.StreamOp
	for target := uint64(1); target <= groups; target++ {
		emits = append(emits, snd.emitTo(shopT, target, 64), snd.emitTo(shopT, target, 64))
	}
	snd.must(t, acme, time.Time{}, emits...)
	h1, _ := outboxkey.OutboxHour(ids.Stamp(snd.clk.now.UnixMicro()))
	snd.clk.add(time.Hour)
	gB := outboxkey.OutboxGroup{Src: beta, Dst: shopT, Target: 1}
	var later []commitrequest.StreamOp
	for range 10 {
		later = append(later, snd.emitTo(shopT, 1, 64))
	}
	snd.must(t, beta, time.Time{}, later...)
	deliverAck := func(g outboxkey.OutboxGroup, n int) {
		d := deliverOf(t, snd, g, n, commitrequest.StreamLimits{})
		got := rcv.must(t, global, floorOf(d), d)
		snd.must(t, g.Src, got.CommitTime.Add(time.Microsecond), ackOf(d, got))
	}
	deliverAck(gB, 10)
	for target := 1; target <= groups; target++ {
		deliverAck(outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: ids.ObjectID(target)}, 1)
	}
	snd.clk.add(1 * time.Hour)
	if now, _ := outboxkey.OutboxHour(ids.Stamp(snd.clk.now.UnixMicro())); now != h1+commitrequest.OutboxPartialSweepHours {
		t.Fatalf("the sweep runs in the hour %d, want %d", now, h1+commitrequest.OutboxPartialSweepHours)
	}
	first := snd.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
	if !first.More || !first.OutboxSweepNext.IsSome() {
		t.Fatalf("first sweep = (More=%t, next=%v), want More=true with continuation cursor", first.More, first.OutboxSweepNext.IsSome())
	}
	firstRanges := 0
	for _, m := range snd.entryOf(t, first.LSN) {
		if _, ok := m.(logentry.TableDeleteRange); ok {
			firstRanges++
		}
	}
	if firstRanges != outboxstage.MaxSweepRanges {
		t.Fatalf("first sweep deleted %d ranges, want %d", firstRanges, outboxstage.MaxSweepRanges)
	}
	if _, found := snd.state()[string(outboxkey.OutboxHourRefKey(h1+1))]; found {
		t.Fatal("first sweep kept the count of the hour with no live event")
	}
	if _, found := snd.state()[string(outboxkey.OutboxHourRefKey(h1))]; !found {
		t.Fatal("first sweep removed the count of the hour with live events")
	}
	second := snd.must(t, global, time.Time{}, commitrequest.OutboxSweep{PartialFrom: first.OutboxSweepNext})
	if second.More || second.OutboxSweepNext.IsSome() {
		t.Fatalf("second sweep = (More=%t, next=%v), want completion with no cursor", second.More, second.OutboxSweepNext.IsSome())
	}
	secondRanges := 0
	for _, m := range snd.entryOf(t, second.LSN) {
		if _, ok := m.(logentry.TableDeleteRange); ok {
			secondRanges++
		}
	}
	if secondRanges != groups+1-(outboxstage.MaxSweepRanges-1) {
		t.Fatalf("second sweep deleted %d ranges, want %d", secondRanges, groups+1-(outboxstage.MaxSweepRanges-1))
	}
	if _, found := snd.state()[string(outboxkey.OutboxHourRefKey(h1))]; !found {
		t.Fatal("second sweep removed the count of the hour with live events")
	}
	if held := checkOutbox(t, snd.state()); len(held) != groups {
		t.Fatalf("the outbox holds %d events after the sweeps, want %d", len(held), groups)
	}
}

// TestOutboxSweepAdvancesAcross300GapsMultipleHoursAndInterleavingEmptyHour
// verifies that a >256-gap partial hour H followed by partial hour H+1
// completes in bounded sweeps even when a newly emptied hour interleaves.
func TestOutboxSweepAdvancesAcross300GapsMultipleHoursAndInterleavingEmptyHour(t *testing.T) {
	const gaps = 300
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	var emitsH []commitrequest.StreamOp
	for target := uint64(1); target <= gaps; target++ {
		emitsH = append(emitsH, snd.emitTo(shopT, target, 64), snd.emitTo(shopT, target, 64))
	}
	snd.must(t, acme, time.Time{}, emitsH...)
	h0, _ := outboxkey.OutboxHour(ids.Stamp(snd.clk.now.UnixMicro()))

	deliverAck := func(g outboxkey.OutboxGroup, n int) {
		d := deliverOf(t, snd, g, n, commitrequest.StreamLimits{})
		got := rcv.must(t, global, floorOf(d), d)
		snd.must(t, g.Src, got.CommitTime.Add(time.Microsecond), ackOf(d, got))
	}
	for target := uint64(1); target <= gaps; target++ {
		deliverAck(outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: ids.ObjectID(target)}, 1)
	}

	// Add partial hour H+1 with 20 gaps.
	snd.clk.add(time.Hour)
	const h1Gaps = 20
	var emitsH1 []commitrequest.StreamOp
	for target := uint64(1); target <= h1Gaps; target++ {
		emitsH1 = append(emitsH1, snd.emitTo(shopT, 1000+target, 64), snd.emitTo(shopT, 1000+target, 64))
	}
	snd.must(t, acme, time.Time{}, emitsH1...)
	for target := uint64(1); target <= h1Gaps; target++ {
		deliverAck(outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: ids.ObjectID(1000 + target)}, 1)
	}

	// Advance so both H and H+1 are at least OutboxPartialSweepHours old.
	snd.clk.add(commitrequest.OutboxPartialSweepHours * time.Hour)
	s1 := snd.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
	if !s1.More || !s1.OutboxSweepNext.IsSome() {
		t.Fatalf("sweep 1 = (More=%t, next=%v), want More=true and cursor", s1.More, s1.OutboxSweepNext.IsSome())
	}
	cur1, _ := s1.OutboxSweepNext.Get()

	// Create and fully empty an interleaving hour before sweep 2.
	snd.clk.add(time.Hour)
	hEmpty, _ := outboxkey.OutboxHour(ids.Stamp(snd.clk.now.UnixMicro()))
	snd.must(t, beta, time.Time{}, snd.emitTo(shopT, 5000, 64))
	deliverAck(outboxkey.OutboxGroup{Src: beta, Dst: shopT, Target: 5000}, 1)
	snd.clk.add(time.Hour)

	s2 := snd.must(t, global, time.Time{}, commitrequest.OutboxSweep{PartialFrom: s1.OutboxSweepNext})
	if s2.More || s2.OutboxSweepNext.IsSome() {
		t.Fatalf("sweep 2 = (More=%t, next=%v), want completion", s2.More, s2.OutboxSweepNext.IsSome())
	}
	if _, found := snd.state()[string(outboxkey.OutboxHourRefKey(hEmpty))]; found {
		t.Fatalf("sweep 2 did not remove interleaving empty hour %d", hEmpty)
	}
	s1Ranges := 0
	for _, m := range snd.entryOf(t, s1.LSN) {
		if _, ok := m.(logentry.TableDeleteRange); ok {
			s1Ranges++
		}
	}
	s2Ranges := 0
	for _, m := range snd.entryOf(t, s2.LSN) {
		dr, ok := m.(logentry.TableDeleteRange)
		if !ok {
			continue
		}
		if s2Ranges > 0 && bytes.Compare(dr.Lower, cur1) < 0 {
			t.Fatalf("sweep 2 partial range lower %x regressed behind cursor %x", dr.Lower, cur1)
		}
		s2Ranges++
	}
	// 1 interleaving empty hour + remaining gaps of H + gaps of H+1
	// (including the PrefixEnd boundary between target 0xff and 0x0100).
	h0Rem := 0
	h1Count := 0
	for _, m := range snd.entryOf(t, s2.LSN) {
		dr, ok := m.(logentry.TableDeleteRange)
		if !ok {
			continue
		}
		switch {
		case outboxkey.OutboxPayloadGroupSpan(uint64(h0)).Contains(dr.Lower):
			h0Rem++
		case outboxkey.OutboxPayloadGroupSpan(uint64(h0 + 1)).Contains(dr.Lower):
			h1Count++
		}
	}
	if s1Ranges != outboxstage.MaxSweepRanges {
		t.Fatalf("sweep 1 deleted %d ranges, want %d", s1Ranges, outboxstage.MaxSweepRanges)
	}
	if wantH0Rem := gaps + 1 - outboxstage.MaxSweepRanges; h0Rem != wantH0Rem {
		t.Fatalf("sweep 2 deleted %d ranges in hour H, want %d", h0Rem, wantH0Rem)
	}
	if h1Count != h1Gaps+3 {
		t.Fatalf("sweep 2 deleted %d ranges in hour H+1, want %d", h1Count, h1Gaps+3)
	}
	if s2Ranges != 1+h0Rem+h1Count {
		t.Fatalf("sweep 2 deleted %d total ranges, want %d", s2Ranges, 1+h0Rem+h1Count)
	}
	if _, found := snd.state()[string(outboxkey.OutboxHourRefKey(h0))]; !found {
		t.Fatal("sweep removed hour H ref while live events remain")
	}
	if _, found := snd.state()[string(outboxkey.OutboxHourRefKey(h0+1))]; !found {
		t.Fatal("sweep removed hour H+1 ref while live events remain")
	}
	if held := checkOutbox(t, snd.state()); len(held) != gaps+h1Gaps {
		t.Fatalf("the outbox holds %d events after sweeps, want %d", len(held), gaps+h1Gaps)
	}
}

// TestOutboxSweepRetiredDedupPropagatesOriginElapsed verifies that sweeping
// retired_dedup stamps TableDeleteRange.Elapsed with d.now minus the oldest
// swept retirement hour bucket start.
func TestOutboxSweepRetiredDedupPropagatesOriginElapsed(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	snd.must(t, acme, time.Time{}, snd.emitTo(shopT, outboxTarget, 64))
	d := deliverOf(t, snd, g, 1, commitrequest.StreamLimits{})
	got := rcv.must(t, global, floorOf(d), d)
	snd.must(t, acme, got.CommitTime.Add(time.Microsecond), ackOf(d, got))
	idsList := pendingRetire(t, snd.state())
	rcv.clk.now = snd.clk.now
	ret := rcv.must(t, global, time.Time{}, commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: idsList})
	retiredHour, _ := outboxkey.OutboxHour(ids.Stamp(ret.CommitTime.UnixMicro()))
	origin := time.UnixMicro(int64(retiredHour) * outboxkey.MicrosPerHour).UTC()

	// Sweep at OutboxRetiredHours + 17m after the retirement hour start.
	sweepAt := origin.Add(commitrequest.OutboxRetiredHours*time.Hour + 17*time.Minute)
	rcv.clk.now = sweepAt
	sweep := rcv.must(t, global, time.Time{}, commitrequest.OutboxSweep{})
	if drift := sweep.CommitTime.Sub(sweepAt); drift < 0 || drift >= time.Millisecond {
		t.Fatalf("sweep commit time %s drifted by %s from %s", sweep.CommitTime, drift, sweepAt)
	}
	wantElapsed := sweep.CommitStamp.Time().Sub(origin)
	found := false
	for _, m := range rcv.entryOf(t, sweep.LSN) {
		dr, ok := m.(logentry.TableDeleteRange)
		if !ok {
			continue
		}
		found = true
		if dr.Elapsed != wantElapsed {
			t.Fatalf("retired_dedup TableDeleteRange.Elapsed = %s, want %s", dr.Elapsed, wantElapsed)
		}
	}
	if !found {
		t.Fatal("retired_dedup sweep emitted no TableDeleteRange")
	}
}

// diffOutboxStateModStamp compares two shard KV snapshots strictly except for
// monotonic stamp fields that may advance when cold-cache retries call Next.
func diffOutboxStateModStamp(a, b map[string][]byte) error {
	norm := func(kv map[string][]byte) (map[string][]byte, error) {
		out := make(map[string][]byte, len(kv))
		for ks, v := range kv {
			k := []byte(ks)
			nk, nv := k, v
			if mk, err := outboxkey.DecodeOutboxMetaKey(k); err == nil {
				switch mk.Kind {
				case outboxkey.OutboxGroupAge:
					if nk, err = outboxkey.OutboxGroupAgeKey(0, mk.Group); err != nil {
						return nil, err
					}
				case outboxkey.OutboxGroupStats:
					if g, err := outboxkey.DecodeOutboxGroupMeta(v); err == nil {
						g.OldestEmittedAtMicros = 0
						if nv, err = outboxkey.EncodeOutboxGroupMeta(g); err != nil {
							return nil, err
						}
					}
				case outboxkey.OutboxEntryKind:
					if _, err := outboxkey.DecodeOutboxEntry(v); err == nil {
						nv = bytes.Clone(v)
						clear(nv[8:16])
					}
				case outboxkey.OutboxPendingRetire:
					if r, err := outboxkey.DecodeOutboxRetire(v); err == nil {
						r.AckTimeMicros = 0
						if nv, err = outboxkey.EncodeOutboxRetire(r); err != nil {
							return nil, err
						}
					}
				case outboxkey.OutboxSenderStats, outboxkey.OutboxShardStats, outboxkey.OutboxSenderHourCount, outboxkey.OutboxHourRefCount, outboxkey.OutboxDestIndex:
				}
			} else if _, _, _, err := outboxkey.DecodeOutboxPayloadKey(k); err == nil {
				if p, err := outboxkey.DecodeOutboxPayload(v); err == nil {
					p.EmittedAtMicros = 0
					if nv, err = outboxkey.EncodeOutboxPayload(p); err != nil {
						return nil, err
					}
				}
			} else if _, err := outboxkey.DecodeInboxDedupKey(k); err == nil {
				if _, err := outboxkey.DecodeDedupCommittedAt(v); err == nil {
					nv = outboxkey.EncodeDedupCommittedAt(0)
				}
			} else if _, _, _, err := outboxkey.DecodeRetiredDedupKey(k); err == nil {
				if _, err := outboxkey.DecodeDedupCommittedAt(v); err == nil {
					nv = outboxkey.EncodeDedupCommittedAt(0)
				}
			} else if sid, kt, seq, err := streamkey.DecodeStreamBySeqKey(k); err == nil {
				_ = sid
				_ = kt
				_ = seq
				if sv, err := streamkey.DecodeStreamBySeqValue(v); err == nil {
					sv.Stamp, sv.EmittedAt, sv.VisibleAt = 0, 0, 0
					nv = streamkey.EncodeStreamBySeqValue(sv)
				}
			} else if sid, kt, _, seq, err := streamkey.DecodeStreamByEmittedAtKey(k); err == nil {
				if nk, err = streamkey.StreamByEmittedAtKey(sid, kt, 0, seq); err != nil {
					return nil, err
				}
				if ev, err := streamkey.DecodeStreamByEmittedAtValue(v); err == nil {
					ev.VisibleAt = 0
					nv = streamkey.EncodeStreamByEmittedAtValue(ev)
				}
			} else if sid, kt, _, _, seq, err := streamkey.DecodeStreamByVisibleAtKey(k); err == nil {
				if nk, err = streamkey.StreamByVisibleAtKey(sid, kt, 0, 0, seq); err != nil {
					return nil, err
				}
				if vv, err := streamkey.DecodeStreamByVisibleAtValue(v); err == nil {
					vv.EmittedAt = 0
					nv = streamkey.EncodeStreamByVisibleAtValue(vv)
				}
			} else if sid, _, seq, err := streamkey.DecodeStreamShardAgeKey(k); err == nil {
				nk = streamkey.StreamShardAgeKey(sid, 0, seq)
			} else if _, _, err := streamkey.DecodeStreamTenantStatsKey(k); err == nil {
				if st, err := streamkey.DecodeStreamTenantStats(v); err == nil {
					st.OldestVisibleAt, st.MaxEmitDelay = 0, 0
					nv = streamkey.EncodeStreamTenantStats(st)
				}
			}
			out[string(nk)] = nv
		}
		return out, nil
	}
	na, err := norm(a)
	if err != nil {
		return err
	}
	nb, err := norm(b)
	if err != nil {
		return err
	}
	if len(na) != len(nb) {
		return fmt.Errorf("normalized key count %d != %d", len(na), len(nb))
	}
	for k, va := range na {
		vb, ok := nb[k]
		if !ok {
			return fmt.Errorf("missing normalized key %x", k)
		}
		if !bytes.Equal(va, vb) {
			return fmt.Errorf("normalized key %x: %x != %x", k, va, vb)
		}
	}
	return nil
}

// Each round of the reads of the state of the Streams of a request reads
// every key and range that it needs from one read of the state: a delivery
// of many events to a receiver whose cache is empty reads more keys than it
// opens reads, and opens one read in each round of preload.
func TestOutboxPreloadReadsEachRoundFromOneState(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	var ops []commitrequest.StreamOp
	for range 40 {
		ops = append(ops, snd.emitTo(shopT, outboxTarget, 64))
	}
	snd.must(t, acme, time.Time{}, ops...)
	d := deliverOf(t, snd, g, 40, commitrequest.StreamLimits{})
	rounds := 0
	rcv.a.afterPreload = func(context.Context) { rounds++ }
	views, reads := rcv.cs.viewCount(), rcv.cs.readCount()
	rcv.must(t, global, floorOf(d), d)
	views, reads = rcv.cs.viewCount()-views, rcv.cs.readCount()-reads
	if views != rounds {
		t.Errorf("the delivery opened %d reads of the state in %d rounds of preload, want one in each", views, rounds)
	}
	if reads < len(d.Events) || reads <= views {
		t.Errorf("the delivery read %d keys and ranges from %d reads of the state, want at least the %d records of its events and more than one in a read", reads, views, len(d.Events))
	}
}

// A delivery reads the records of the hours retired before the hours that
// it reads by their keys in one forward scan, from the first key of the
// records, however many such hours the sweep left.
func TestOutboxDeliveryReadsTheOldRetiredHoursInOneScan(t *testing.T) {
	snd, rcv := newOutboxEnv("shard_1", 0), newOutboxEnv("shard_2", 0)
	g := outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: outboxTarget}
	var ops []commitrequest.StreamOp
	for range 4 {
		ops = append(ops, snd.emitTo(shopT, outboxTarget, 64))
	}
	snd.must(t, acme, time.Time{}, ops...)
	d := deliverOf(t, snd, g, 4, commitrequest.StreamLimits{})
	first := rcv.must(t, global, floorOf(d), d)
	ack := snd.must(t, acme, first.CommitTime.Add(time.Microsecond), ackOf(d, first))
	idList := pendingRetire(t, snd.state())
	for i, id := range idList {
		floor := time.Time{}
		if i == 0 {
			floor = ack.CommitTime
		}
		rcv.must(t, global, floor, commitrequest.OutboxRetireDedup{Dst: shopT, EventIDs: [][16]byte{id}})
		rcv.clk.add(time.Hour)
	}
	rcv.clk.add(10 * time.Hour)
	rcv.restart(t, 0)
	rcv.cs.mu.Lock()
	rcv.cs.scans = nil
	rcv.cs.mu.Unlock()
	again := rcv.must(t, global, time.Time{}, d)
	for i, o := range again.OutboxDeliver {
		if o.Kind != commitrequest.OutboxDuplicate || o.CommittedAt != first.CommitStamp {
			t.Fatalf("the delivery decided the event %d as %+v, want a duplicate stored at %s", i, o, first.CommitTime)
		}
	}
	retired := keyspace.Span{Start: keys.RetiredDedup.Tag(), End: keys.RetiredDedup.End()}
	rcv.cs.mu.Lock()
	defer rcv.cs.mu.Unlock()
	starts := map[string]bool{}
	for _, s := range rcv.cs.scans {
		if retired.Contains([]byte(s.lower)) {
			starts[s.lower] = true
		}
	}
	if len(starts) != 1 || !starts[string(retired.Start)] {
		t.Errorf("the delivery scanned the retired records from %d keys, want one scan from the first key", len(starts))
	}
}

// OutboxDrop reads the keys of the groups in chunks of
// maxOutboxDropScanGroups, and no chunk after the one in which it discarded
// its most events: a drop of 300 events of 600 groups of one event each
// reads the first two chunks, and the next drop discards the rest.
func TestOutboxDropReadsTheGroupsInBoundedChunks(t *testing.T) {
	snd := newOutboxEnv("shard_1", 0)
	const n = 600
	for i := 0; i < n; i += 200 {
		var ops []commitrequest.StreamOp
		for j := range 200 {
			ops = append(ops, snd.emitTo(keyspace.ForTenant(testTenantType+1, fmt.Sprintf("dst-%04d", i+j)), outboxTarget, 16))
		}
		snd.must(t, acme, time.Time{}, ops...)
	}
	snd.restart(t, 0)
	span, err := outboxkey.OutboxGroupSpan(acme)
	if err != nil {
		t.Fatal(err)
	}
	var index []string
	for k := range snd.allKeys() {
		if span.Contains([]byte(k)) {
			index = append(index, k)
		}
	}
	slices.Sort(index)
	if len(index) != n {
		t.Fatalf("the sender has %d groups, want %d", len(index), n)
	}
	snd.cs.mu.Lock()
	snd.cs.scans = nil
	snd.cs.mu.Unlock()
	drop := snd.must(t, global, time.Time{}, commitrequest.OutboxDrop{Tenant: acme, Max: 300})
	if drop.OutboxDiscarded != 300 || !drop.More {
		t.Fatalf("the first drop = %+v, want 300 events and more", drop)
	}
	snd.cs.mu.Lock()
	for _, s := range snd.cs.scans {
		if s.upper != string(span.End) {
			continue
		}
		if s.limit > outboxstage.MaxDropScanGroups {
			t.Errorf("the drop read %d keys of groups at once, want at most %d", s.limit, outboxstage.MaxDropScanGroups)
		}
		if s.lower > index[2*outboxstage.MaxDropScanGroups-1] {
			t.Errorf("the drop read the keys of the groups from the key %d, after the chunk of its last event", slices.Index(index, s.lower))
		}
	}
	snd.cs.mu.Unlock()
	rest := snd.must(t, global, time.Time{}, commitrequest.OutboxDrop{Tenant: acme, Max: 300})
	if rest.OutboxDiscarded != n-300 || rest.More {
		t.Fatalf("the second drop = %+v, want %d events and no more", rest, n-300)
	}
	if held := checkOutbox(t, snd.state()); len(held) != 0 {
		t.Fatalf("the outbox holds %d events after the drops", len(held))
	}
}

// A cutoff of every target deletes the cutoffs of single targets of the
// same sender shard that it covers, and a later cutoff of a single target
// that the cutoff of every target covers is not kept. The deliveries decide
// as a model that keeps every cutoff does: an event is dropped when the
// cutoff of every target or the cutoff of its target covers it.
func TestOutboxCutoffOfEveryTargetCompactsTheCoveredCutoffs(t *testing.T) {
	rcv := newOutboxEnv("shard_2", 0)
	type cutoffKey struct {
		target uint64
		shard  string
	}
	model := map[cutoffKey]uint64{}
	rec := func(target uint64, shard string, lsn uint64) {
		rcv.must(t, global, time.Time{}, commitrequest.OutboxRecordCutoff{Dst: shopT, Target: ids.ObjectID(target), OriginShardID: ids.ShardID(shard), Cutoff: outboxkey.OutboxCutoff{Epoch: 1, LSN: logentry.LSN(lsn)}})
		model[cutoffKey{target, shard}] = max(model[cutoffKey{target, shard}], lsn)
	}
	has := func(target uint64, shard string) bool {
		key, _ := outboxkey.InboxDedupCutoffKey(shopT, ids.ObjectID(target), ids.ShardID(shard))
		_, ok := rcv.state()[string(key)]
		return ok
	}
	type pos struct {
		shard string
		lsn   uint64
	}
	positions := []pos{{"shard_1", 4}, {"shard_1", 9}, {"shard_1", 15}, {"shard_1", 25}, {"shard_3", 1}, {"shard_3", 2}}
	targets := []uint64{outboxTarget, outboxTarget + 1, outboxTarget + 2}
	batch := byte(0)
	check := func(when string) {
		t.Helper()
		batch++
		id, _ := shopT.ID()
		for ti, target := range targets {
			var evs []commitrequest.OutboxDeliverEvent
			var want []commitrequest.OutboxDeliverKind
			for i, p := range positions {
				evs = append(evs, commitrequest.OutboxDeliverEvent{Pos: outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: logentry.LSN(p.lsn)}, OriginShardID: ids.ShardID(p.shard),
					Event: logentry.StreamEvent{EventID: [16]byte{8, batch, byte(ti), byte(i)}, EmittedAt: ids.EpochMicros(t0.UnixMicro() - 10), HasTenant: true, TenantTypeID: shopT.TypeID(), Tenant: id}})
				k := commitrequest.OutboxStored
				if all, ok := model[cutoffKey{0, p.shard}]; ok && p.lsn <= all {
					k = commitrequest.OutboxCutoffDropped
				}
				if one, ok := model[cutoffKey{target, p.shard}]; ok && p.lsn <= one {
					k = commitrequest.OutboxCutoffDropped
				}
				want = append(want, k)
			}
			d := commitrequest.OutboxDeliver{Group: outboxkey.OutboxGroup{Src: acme, Dst: shopT, Target: ids.ObjectID(target)}, Name: opt.Some(testQualifiedIdent("app", "s")), Events: evs}
			var got []commitrequest.OutboxDeliverKind
			for _, o := range rcv.must(t, global, time.Time{}, d).OutboxDeliver {
				got = append(got, o.Kind)
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s, the delivery to the target %d decides %v, want %v", when, target, got, want)
			}
		}
	}
	rec(outboxTarget, "shard_1", 5)
	rec(outboxTarget+1, "shard_1", 20)
	rec(outboxTarget, "shard_3", 1)
	rec(0, "shard_1", 3)
	check("before the compaction")
	rec(0, "shard_1", 10)
	if has(outboxTarget, "shard_1") {
		t.Error("the cutoff of one target at 1/5 stays after the cutoff of every target at 1/10")
	}
	if !has(outboxTarget+1, "shard_1") || !has(outboxTarget, "shard_3") || !has(0, "shard_1") {
		t.Error("the cutoff of every target deleted a cutoff that it does not cover")
	}
	rec(outboxTarget+2, "shard_1", 8)
	if has(outboxTarget+2, "shard_1") {
		t.Error("a cutoff of one target at 1/8 is kept under the cutoff of every target at 1/10")
	}
	check("after the compaction")
}

// A commit whose entry gets another LSN than the one that its keys of EMIT
// ASYNC INTO hold returns Unknown with an internal error, the actual LSN, and
// a Ticket carrying that LSN, and leaves no wait for the entry behind.
func TestCommitThatFailsAfterTheAppendLeavesNoWait(t *testing.T) {
	e := newOutboxEnv("shard_1", 0)
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(t0)})
	if err != nil {
		t.Fatal(err)
	}
	// Another writer appends an entry that the Adjudicator does not know,
	// so the entry of the commit gets the LSN after the one that it gave.
	e.j.mu.Lock()
	e.j.last++
	e.j.entries[e.j.last] = data
	wantLSN := e.j.last + 1
	e.j.mu.Unlock()
	ans, err := e.do(t, acme, time.Time{}, e.emitTo(shopT, outboxTarget, 10))
	if err != nil {
		t.Fatalf("the commit whose entry got another LSN returned outer error %v, want nil with Unknown", err)
	}
	if ans.Kind != commitrequest.Unknown {
		t.Fatalf("answer Kind = %v, want Unknown", ans.Kind)
	}
	if ans.LSN != wantLSN || ans.Ticket.LSN() != wantLSN || ans.Ticket.LSN() == 0 {
		t.Fatalf("answer LSN/Ticket = (%d, %+v), want LSN %d", ans.LSN, ans.Ticket, wantLSN)
	}
	de, ok := errors.AsType[*dberr.Error](ans.Err)
	if !ok || de.Reason() != reasons.Internal || !strings.Contains(de.Detail(), "got the LSN") {
		t.Fatalf("answer Err = %v, want INTERNAL containing %q", ans.Err, "got the LSN")
	}
	e.a.appender.waits.mu.Lock()
	left := len(e.a.appender.waits.byTicket)
	e.a.appender.waits.mu.Unlock()
	if left != 0 {
		t.Fatalf("%d waits for entries stay after the failed commit, want 0", left)
	}
}

func TestInterleavedEmitsKeepStreamOpsOrder(t *testing.T) {
	e := newOutboxEnv("shard_1", 0)
	a := e.emitTo(shopT, outboxTarget, 10)
	a.Payload.EventID = [16]byte{1}
	b := e.emit(outboxTarget, "acme", 10, commitrequest.StreamLimits{})
	b.Event.EventID = [16]byte{2}
	c := e.emitTo(shopT, outboxTarget, 10)
	c.Payload.EventID = [16]byte{3}
	ans := e.must(t, acme, time.Time{}, a, b, c)
	got := make([][16]byte, len(ans.Emits))
	for i, em := range ans.Emits {
		got[i] = em.EventID
	}
	want := [][16]byte{a.Payload.EventID, b.Event.EventID, c.Payload.EventID}
	if !slices.Equal(got, want) {
		t.Fatalf("ans.Emits IDs = %x, want %x", got, want)
	}
}
