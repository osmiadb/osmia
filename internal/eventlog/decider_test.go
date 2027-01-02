package eventlog

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/kvstage/kvcache"
	"github.com/osmiadb/osmia/internal/opt"
)

const testTenantType ids.TenantTypeID = 100

var testBaseTime = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

func testEventName() dberr.Ident {
	return dberr.IdentOf(testIdent("public.events"))
}

type testIdent string

func (s testIdent) IdentName() string { return string(s) }

type memEventStore struct {
	kv        map[string][]byte
	keys      []string
	streams   map[logentry.StreamID][]logentry.StreamEvent
	deleted   map[logentry.StreamID]map[uint64]bool
	lsn       logentry.LSN
	reads     int
	readKeys  int
	cache     *kvstage.Cache
	decider   *Decider
	now       time.Time
	deletable ids.EpochMicros
	stamp     ids.Stamp
}

func newMemEventStore(cacheBytes int64) *memEventStore {
	return &memEventStore{
		kv:        map[string][]byte{},
		streams:   map[logentry.StreamID][]logentry.StreamEvent{},
		deleted:   map[logentry.StreamID]map[uint64]bool{},
		cache:     kvstage.NewCache(0, cacheBytes),
		decider:   NewDecider(),
		now:       testBaseTime,
		deletable: ids.EpochMicrosOf(testBaseTime),
		stamp:     ids.StampOf(testBaseTime),
	}
}

func (m *memEventStore) resetCache() {
	m.cache.Reset(m.lsn)
}

func (m *memEventStore) readState(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
	m.reads++
	return &memStateRead{m: m, at: max(m.lsn, from)}, nil
}

type memStateRead struct {
	m  *memEventStore
	at logentry.LSN
}

func (r *memStateRead) LSN() logentry.LSN { return r.at }

func (r *memStateRead) Get(key []byte) (opt.Val[[]byte], error) {
	r.m.readKeys++
	v, ok := r.m.kv[string(key)]
	if !ok {
		return opt.None[[]byte](), nil
	}
	return opt.Some(bytes.Clone(v)), nil
}

func (r *memStateRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	out := []commitrequest.KeyValue{}
	i, _ := slices.BinarySearch(r.m.keys, string(lower))
	for ; i < len(r.m.keys) && r.m.keys[i] < string(upper) && len(out) < limit; i++ {
		k := r.m.keys[i]
		out = append(out, commitrequest.KeyValue{Key: []byte(k), Value: bytes.Clone(r.m.kv[k])})
	}
	r.m.readKeys += 1 + len(out)
	return out, nil
}

func (r *memStateRead) Close() error { return nil }

func (m *memEventStore) setKey(key, val []byte) {
	ks := string(key)
	if _, ok := m.kv[ks]; !ok {
		i, _ := slices.BinarySearch(m.keys, ks)
		m.keys = slices.Insert(m.keys, i, ks)
	}
	m.kv[ks] = bytes.Clone(val)
}

func (m *memEventStore) delKey(key []byte) {
	ks := string(key)
	if _, ok := m.kv[ks]; !ok {
		return
	}
	delete(m.kv, ks)
	if i, found := slices.BinarySearch(m.keys, ks); found {
		m.keys = slices.Delete(m.keys, i, i+1)
	}
}

func (m *memEventStore) delRange(lower, upper []byte) {
	lo, _ := slices.BinarySearch(m.keys, string(lower))
	hi, _ := slices.BinarySearch(m.keys, string(upper))
	for i := lo; i < hi; i++ {
		delete(m.kv, m.keys[i])
	}
	m.keys = slices.Delete(m.keys, lo, hi)
}

func (m *memEventStore) apply(dec kvstage.DomainDecision) error {
	m.lsn++
	for _, mut := range dec.Mutations {
		switch v := mut.(type) {
		case logentry.TablePut:
			m.setKey(v.Key, v.Value)
		case logentry.TableDelete:
			m.delKey(v.Key)
		case logentry.TableDeleteRange:
			m.delRange(v.Lower, v.Upper)
		case logentry.StreamAppend:
			if uint64(v.Position) != uint64(len(m.streams[v.Stream])) {
				return fmt.Errorf("stream %d append pos=%d, want %d", v.Stream, v.Position, len(m.streams[v.Stream]))
			}
			for _, raw := range v.Events {
				ev, err := logentry.DecodeStreamEvent(raw)
				if err != nil {
					return err
				}
				m.streams[v.Stream] = append(m.streams[v.Stream], ev)
			}
			end := uint64(len(m.streams[v.Stream]))
			m.setKey(streamkey.StreamEndKey(v.Stream), binary.BigEndian.AppendUint64(nil, end))
		case logentry.StreamDelete:
			if err := logentry.CheckStreamDelete(0, 1, v); err != nil {
				return err
			}
			if m.deleted[v.Stream] == nil {
				m.deleted[v.Stream] = map[uint64]bool{}
			}
			for _, rg := range v.Ranges {
				for p := uint64(rg.Start); p < uint64(rg.End); p++ {
					m.deleted[v.Stream][p] = true
				}
			}
		default:
			return fmt.Errorf("unexpected mutation %T", mut)
		}
	}
	m.cache.ApplyCommit(kvcache.Commit{
		LSN:     m.lsn,
		Ranges:  dec.CacheRanges,
		Points:  dec.CachePoints,
		Windows: dec.CacheWindows,
	})
	return nil
}

func (m *memEventStore) exec(t *testing.T, ops ...commitrequest.DomainOp) (kvstage.DomainDecision, error) {
	t.Helper()
	if err := m.decider.Check(ops, false, false); err != nil {
		return kvstage.DomainDecision{}, err
	}
	loads := kvstage.NewLoads()
	m.decider.InitialWants(loads, ops)
	date := ids.EpochMicrosOf(m.now)
	if s := ids.StampOf(m.now); s > m.stamp {
		m.stamp = s
	} else {
		m.stamp = m.stamp.Next()
	}
	dctx := kvstage.DecisionContext{
		CommitTime:    m.stamp,
		CommitDate:    date,
		At:            m.now,
		DeletableUpTo: min(m.deletable, date),
	}
	for {
		if err := m.cache.Preload(t.Context(), loads, m.readState); err != nil {
			return kvstage.DomainDecision{}, err
		}
		stage := m.cache.NewStage(loads)
		dec, ab, ok := m.decider.Decide(stage, dctx, ops).Unwrap()
		if ok {
			if err := m.apply(dec); err != nil {
				return kvstage.DomainDecision{}, err
			}
			return dec, nil
		}
		if ab.IsFault() {
			return kvstage.DomainDecision{}, ab.Err()
		}
	}
}

func makeEventEmit(evID ids.ObjectID, tn keyspace.Tenant, idByte byte, payloadLen int, lim commitrequest.EventLimits) commitrequest.EventEmit {
	var eid [16]byte
	eid[15] = idByte
	ev := logentry.StreamEvent{
		EventID: eid,
		Payload: logentry.NewEventBytes(bytes.Repeat([]byte{0xab}, payloadLen)),
	}
	if tid, has := tn.ID(); has {
		ev.HasTenant = true
		ev.TenantTypeID = tn.TypeID()
		ev.Tenant = tid
	}
	return commitrequest.EventEmit{
		Event:   evID,
		Name:    testEventName(),
		Limits:  lim,
		Payload: ev,
	}
}

func TestEventDeciderCheckFailClosed(t *testing.T) {
	d := NewDecider()
	var nilEmit *commitrequest.EventEmit
	var nilTrunc *commitrequest.EventTruncate
	var nilPurge *commitrequest.EventPurgeTenant
	var nilExpire *commitrequest.EventExpire
	lim := commitrequest.EventLimits{}

	cases := []struct {
		name string
		ops  []commitrequest.DomainOp
	}{
		{"nil op", []commitrequest.DomainOp{nil}},
		{"typed nil emit", []commitrequest.DomainOp{nilEmit}},
		{"typed nil truncate", []commitrequest.DomainOp{nilTrunc}},
		{"typed nil purge", []commitrequest.DomainOp{nilPurge}},
		{"typed nil expire", []commitrequest.DomainOp{nilExpire}},
		{"emit event 0", []commitrequest.DomainOp{makeEventEmit(0, keyspace.NoTenant(), 1, 8, lim)}},
		{"truncate event 0", []commitrequest.DomainOp{commitrequest.EventTruncate{Event: 0, Tenant: keyspace.NoTenant()}}},
		{"purge event 0", []commitrequest.DomainOp{commitrequest.EventPurgeTenant{Event: 0, TenantTypeID: testTenantType, Tenant: "a"}}},
		{"purge empty tenant", []commitrequest.DomainOp{commitrequest.EventPurgeTenant{Event: 1, TenantTypeID: testTenantType, Tenant: ""}}},
		{"expire event 0", []commitrequest.DomainOp{commitrequest.EventExpire{Event: 0, MaxAgeMicros: 1000}}},
		{"expire non-positive max_age", []commitrequest.DomainOp{commitrequest.EventExpire{Event: 1, MaxAgeMicros: 0}}},
		{"emit negative max_age", []commitrequest.DomainOp{makeEventEmit(1, keyspace.NoTenant(), 1, 8, commitrequest.EventLimits{MaxAge: opt.Some[ids.DurationMicros](-1)})}},
		{"emit zero max_bytes", []commitrequest.DomainOp{makeEventEmit(1, keyspace.NoTenant(), 1, 8, commitrequest.EventLimits{MaxSize: opt.Some[uint64](0)})}},
		{"emit zero max_bytes_per_tenant", []commitrequest.DomainOp{makeEventEmit(1, keyspace.NoTenant(), 1, 8, commitrequest.EventLimits{MaxSizePerTenant: opt.Some[uint64](0)})}},
		{"emit mismatched limits", []commitrequest.DomainOp{
			makeEventEmit(1, keyspace.NoTenant(), 1, 8, commitrequest.EventLimits{MaxSize: opt.Some[uint64](100)}),
			makeEventEmit(1, keyspace.NoTenant(), 2, 8, commitrequest.EventLimits{MaxSize: opt.Some[uint64](200)}),
		}},
		{"emit ordering key", []commitrequest.DomainOp{commitrequest.EventEmit{
			Event: 1, Name: testEventName(),
			Payload: logentry.StreamEvent{HasOrderingKey: true, OrderingKey: logentry.NewEventText("k")},
		}}},
		{"emit name", []commitrequest.DomainOp{commitrequest.EventEmit{
			Event: 1, Name: testEventName(),
			Payload: logentry.StreamEvent{HasName: true, Name: logentry.NewEventText("n")},
		}}},
		{"emit tick", []commitrequest.DomainOp{commitrequest.EventEmit{
			Event: 1, Name: testEventName(),
			Payload: logentry.StreamEvent{HasTick: true, Trigger: logentry.TickCron},
		}}},
		{"emit empty tenant id", []commitrequest.DomainOp{commitrequest.EventEmit{
			Event: 1, Name: testEventName(),
			Payload: logentry.StreamEvent{HasTenant: true, TenantTypeID: testTenantType, Tenant: ""},
		}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := d.Check(tc.ops, false, false); err == nil {
				t.Fatalf("Check(%s) = nil, want error", tc.name)
			}
		})
	}
}

func TestEventEmitLimitsAndMaxSeqAndMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 41
		tnA := keyspace.ForTenant(testTenantType, "a")
		tnB := keyspace.ForTenant(testTenantType, "b")
		lim := commitrequest.EventLimits{
			MaxSize:          opt.Some[uint64](192),
			MaxSizePerTenant: opt.Some[uint64](128),
		}
		m := newMemEventStore(16 << 20)
		// 10-byte payload charges 64-byte minimum.
		if _, err := m.exec(t, makeEventEmit(evID, tnA, 1, 10, lim)); err != nil {
			t.Fatal(err)
		}
		if _, err := m.exec(t, makeEventEmit(evID, tnA, 2, 10, lim)); err != nil {
			t.Fatal(err)
		}
		// 3rd emit for tenant A hits max_bytes_per_tenant (128).
		_, err := m.exec(t, makeEventEmit(evID, tnA, 3, 10, lim))
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.TenantQuotaExceeded {
			t.Fatalf("tenant quota err = %v, want TENANT_QUOTA_EXCEEDED", err)
		}
		if ot, ok := de.Value(reasons.MetadataObjectType); !ok || ot != "EVENT" {
			t.Fatalf("tenant quota objectType = (%q, %v), want EVENT", ot, ok)
		}
		if on, ok := de.Value(reasons.MetadataObjectName); !ok || on != "public.events" {
			t.Fatalf("tenant quota objectName = (%q, %v), want public.events", on, ok)
		}
		// Tenant B's 64-byte emit fits shard max_bytes (192).
		if _, err := m.exec(t, makeEventEmit(evID, tnB, 4, 10, lim)); err != nil {
			t.Fatal(err)
		}
		// Next emit for tenant B hits shard max_bytes (192).
		_, err = m.exec(t, makeEventEmit(evID, tnB, 5, 10, lim))
		de, ok = errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.BufferFull {
			t.Fatalf("buffer full err = %v, want BUFFER_FULL", err)
		}
		if ot, ok := de.Value(reasons.MetadataObjectType); !ok || ot != "EVENT" {
			t.Fatalf("buffer full objectType = (%q, %v), want EVENT", ot, ok)
		}
		if on, ok := de.Value(reasons.MetadataObjectName); !ok || on != "public.events" {
			t.Fatalf("buffer full objectName = (%q, %v), want public.events", on, ok)
		}

		// Exhausted sequence number returns VALUE_OUT_OF_RANGE naming the event.
		m.setKey(eventkey.EventShardStatsKey(evID), eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: math.MaxUint64}))
		m.resetCache()
		_, err = m.exec(t, makeEventEmit(evID, tnA, 6, 10, commitrequest.EventLimits{}))
		de, ok = errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.ValueOutOfRange {
			t.Fatalf("max seq err = %v, want VALUE_OUT_OF_RANGE", err)
		}
		if !strings.Contains(de.Error(), "public.events") {
			t.Fatalf("max seq err = %q, want message naming public.events", de.Error())
		}
		if ot, ok := de.Value(reasons.MetadataObjectType); !ok || ot != "EVENT" {
			t.Fatalf("max seq objectType = (%q, %v), want EVENT", ot, ok)
		}
		if on, ok := de.Value(reasons.MetadataObjectName); !ok || on != "public.events" {
			t.Fatalf("max seq objectName = (%q, %v), want public.events", on, ok)
		}
	})
}

func TestEventExpireSeqOrderClockJumpHoldBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 50
		maxAge := ids.DurationMicrosOf(10 * time.Minute)
		lim := commitrequest.EventLimits{MaxAge: opt.Some(maxAge)}
		tn := keyspace.ForTenant(testTenantType, "alpha")
		m := newMemEventStore(16 << 20)

		// OS clock jumps +1h -> emit e1 (_seq=1).
		m.now = testBaseTime.Add(time.Hour)
		m.deletable = ids.EpochMicrosOf(m.now)
		e1At := ids.EpochMicrosOf(m.now)
		if _, err := m.exec(t, makeEventEmit(evID, tn, 1, 16, lim)); err != nil {
			t.Fatal(err)
		}

		// OS clock steps back -1h -> emit e2 (_seq=2).
		m.now = testBaseTime
		m.deletable = ids.EpochMicrosOf(testBaseTime.Add(time.Hour))
		if _, err := m.exec(t, makeEventEmit(evID, tn, 2, 16, lim)); err != nil {
			t.Fatal(err)
		}

		// Advance wall time and D past e2.EmittedAt + maxAge while e1.EmittedAt + maxAge is still future.
		m.now = testBaseTime.Add(15 * time.Minute)
		m.deletable = ids.EpochMicrosOf(m.now)
		dec, err := m.exec(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
		if err != nil {
			t.Fatal(err)
		}
		if len(dec.Mutations) != 0 {
			t.Fatalf("EventExpire deleted while head e1 was unexpired: %+v", dec.Mutations)
		}
		wantDue := opt.Some(e1At.Add(maxAge))
		if dec.NextDue.DeleteDate != wantDue || dec.NextDue.Date.IsSome() {
			t.Fatalf("NextDue = %+v, want DeleteDate=%v and Date=None", dec.NextDue, wantDue)
		}

		// D < W hold-back: wall clock reaches e1+maxAge, but D is still 1us behind.
		m.now = e1At.Add(maxAge).Time()
		m.deletable = e1At.Add(maxAge) - 1
		dec, err = m.exec(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
		if err != nil {
			t.Fatal(err)
		}
		if len(dec.Mutations) != 0 || dec.NextDue.DeleteDate != wantDue {
			t.Fatalf("D < W deleted or dropped NextDue: muts=%d due=%+v", len(dec.Mutations), dec.NextDue)
		}

		// Advance D to e1+maxAge -> both e1 and e2 expire in _seq order in one commit.
		m.deletable = e1At.Add(maxAge)
		dec, err = m.exec(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
		if err != nil {
			t.Fatal(err)
		}
		var delSeqs []ids.StreamSeq
		var sdel []logentry.StreamDelete
		for _, mut := range dec.Mutations {
			switch v := mut.(type) {
			case logentry.TableDelete:
				if _, _, seq, derr := eventkey.DecodeEventBySeqKey(v.Key); derr == nil {
					delSeqs = append(delSeqs, seq)
				}
			case logentry.StreamDelete:
				sdel = append(sdel, v)
			}
		}
		if !slices.Equal(delSeqs, []ids.StreamSeq{1, 2}) {
			t.Fatalf("expired _seq order = %v, want [1 2]", delSeqs)
		}
		if len(sdel) != 1 || !sdel[0].Erase || !slices.Equal(sdel[0].Ranges, []logentry.StreamPosRange{{Start: 0, End: 2}}) {
			t.Fatalf("StreamDelete = %+v, want 1 Erase range [0,2)", sdel)
		}

		// Underflow guard near math.MinInt64 and overflow guard near math.MaxInt64.
		m2 := newMemEventStore(16 << 20)
		m2.now = ids.EpochMicros(math.MinInt64 + 100).Time()
		m2.deletable = ids.EpochMicros(math.MinInt64 + 100)
		if _, err := m2.exec(t, makeEventEmit(evID, tn, 3, 16, lim)); err != nil {
			t.Fatal(err)
		}
		if dec, err := m2.exec(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge}); err != nil || len(dec.Mutations) != 0 {
			t.Fatalf("underflow EventExpire = (%d muts, %v), want (0, nil)", len(dec.Mutations), err)
		}
		m3 := newMemEventStore(16 << 20)
		m3.now = ids.EpochMicros(math.MaxInt64 - 100).Time()
		m3.deletable = ids.EpochMicros(math.MaxInt64 - 100)
		dec, err = m3.exec(t, makeEventEmit(evID, tn, 4, 16, lim))
		if err != nil {
			t.Fatal(err)
		}
		if dec.NextDue.DeleteDate.IsSome() {
			t.Fatalf("overflow emit set NextDue.DeleteDate = %+v, want None", dec.NextDue.DeleteDate)
		}
	})
}

func TestEventExpireMultiTenantEarlierPositionPinAndInterleaved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 55
		maxAge := ids.DurationMicrosOf(10 * time.Minute)
		lim := commitrequest.EventLimits{MaxAge: opt.Some(maxAge)}
		tnA := keyspace.ForTenant(testTenantType, "a")
		tnB := keyspace.ForTenant(testTenantType, "b")
		m := newMemEventStore(16 << 20)

		// (a) Tenant A emits future-dated event at pos 0; clock steps back; tenant B emits pos 1,2 and expires them.
		m.now = testBaseTime.Add(2 * time.Hour)
		m.deletable = ids.EpochMicrosOf(m.now)
		if _, err := m.exec(t, makeEventEmit(evID, tnA, 1, 16, lim)); err != nil {
			t.Fatal(err)
		}
		m.now = testBaseTime
		m.deletable = ids.EpochMicrosOf(testBaseTime.Add(2 * time.Hour))
		if _, err := m.exec(t, makeEventEmit(evID, tnB, 2, 16, lim)); err != nil {
			t.Fatal(err)
		}
		if _, err := m.exec(t, makeEventEmit(evID, tnB, 3, 16, lim)); err != nil {
			t.Fatal(err)
		}
		m.now = testBaseTime.Add(30 * time.Minute)
		m.deletable = ids.EpochMicrosOf(m.now)
		dec, err := m.exec(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
		if err != nil {
			t.Fatal(err)
		}
		var sdel []logentry.StreamDelete
		for _, mut := range dec.Mutations {
			if d, ok := mut.(logentry.StreamDelete); ok {
				sdel = append(sdel, d)
			}
		}
		if len(sdel) != 1 || !sdel[0].Erase || !slices.Equal(sdel[0].Ranges, []logentry.StreamPosRange{{Start: 1, End: 3}}) {
			t.Fatalf("pin-immunity StreamDelete = %+v, want Erase [1,3)", sdel)
		}
		if m.deleted[evID][0] {
			t.Fatal("future-dated tenant A position 0 was deleted")
		}

		// (b) Interleaved positions across 2 tenants expire together into sorted, merged ranges.
		m2 := newMemEventStore(16 << 20)
		m2.now = testBaseTime
		m2.deletable = ids.EpochMicrosOf(m2.now)
		// pos 0: A, pos 1: B, pos 2: A, pos 3: B, pos 4: A (future)
		if _, err := m2.exec(t, makeEventEmit(evID, tnA, 1, 16, lim)); err != nil {
			t.Fatal(err)
		}
		m2.now = testBaseTime.Add(2 * time.Second)
		m2.deletable = ids.EpochMicrosOf(m2.now)
		if _, err := m2.exec(t, makeEventEmit(evID, tnB, 2, 16, lim)); err != nil {
			t.Fatal(err)
		}
		m2.now = testBaseTime.Add(4 * time.Second)
		m2.deletable = ids.EpochMicrosOf(m2.now)
		if _, err := m2.exec(t, makeEventEmit(evID, tnA, 3, 16, lim)); err != nil {
			t.Fatal(err)
		}
		m2.now = testBaseTime.Add(6 * time.Second)
		m2.deletable = ids.EpochMicrosOf(m2.now)
		if _, err := m2.exec(t, makeEventEmit(evID, tnB, 4, 16, lim)); err != nil {
			t.Fatal(err)
		}
		m2.now = testBaseTime.Add(time.Hour)
		m2.deletable = ids.EpochMicrosOf(m2.now)
		if _, err := m2.exec(t, makeEventEmit(evID, tnA, 5, 16, lim)); err != nil {
			t.Fatal(err)
		}
		m2.now = testBaseTime.Add(durationMicrosHelper(maxAge).TimeDuration(t) + 10*time.Second)
		m2.deletable = ids.EpochMicrosOf(m2.now)
		dec, err = m2.exec(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
		if err != nil {
			t.Fatal(err)
		}
		sdel = nil
		for _, mut := range dec.Mutations {
			if d, ok := mut.(logentry.StreamDelete); ok {
				sdel = append(sdel, d)
			}
		}
		if len(sdel) != 1 || !sdel[0].Erase || !slices.Equal(sdel[0].Ranges, []logentry.StreamPosRange{{Start: 0, End: 4}}) {
			t.Fatalf("interleaved StreamDelete = %+v, want sorted merged Erase [0,4)", sdel)
		}
	})
}

func (d durationMicrosHelper) TimeDuration(t *testing.T) time.Duration {
	t.Helper()
	td, ok := ids.DurationMicros(d).Duration()
	if !ok {
		t.Fatalf("duration %d out of range", d)
	}
	return td
}

type durationMicrosHelper ids.DurationMicros

func TestEventTruncateAndPurgeNeverEmittedNoStreamDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 60
		m := newMemEventStore(16 << 20)
		for _, tc := range []struct {
			name string
			op   commitrequest.DomainOp
		}{
			{"truncate global", commitrequest.EventTruncate{Event: evID, Tenant: keyspace.NoTenant()}},
			{"truncate tenant", commitrequest.EventTruncate{Event: evID, Tenant: keyspace.ForTenant(testTenantType, "t1")}},
			{"purge tenant", commitrequest.EventPurgeTenant{Event: evID, TenantTypeID: testTenantType, Tenant: "t1"}},
		} {
			dec, err := m.exec(t, tc.op)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			for _, mut := range dec.Mutations {
				if sd, ok := mut.(logentry.StreamDelete); ok {
					t.Fatalf("%s emitted StreamDelete %+v on never-emitted EVENT", tc.name, sd)
				}
			}
		}
	})
}

func TestEventExpireDrainsSustainedBurstBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const evID ids.ObjectID = 65
		const total = 5000
		maxAge := ids.DurationMicrosOf(time.Minute)
		lim := commitrequest.EventLimits{MaxAge: opt.Some(maxAge)}
		tn := keyspace.ForTenant(testTenantType, "burst")
		m := newMemEventStore(16 << 20)
		m.now = testBaseTime
		m.deletable = ids.EpochMicrosOf(m.now)
		for i := range total {
			if _, err := m.exec(t, makeEventEmit(evID, tn, byte(i), 8, lim)); err != nil {
				t.Fatal(err)
			}
		}
		m.now = testBaseTime.Add(2 * time.Minute)
		m.deletable = ids.EpochMicrosOf(m.now)

		dec1, err := m.exec(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
		if err != nil {
			t.Fatal(err)
		}
		if !dec1.More {
			t.Fatal("first EventExpire over 5000 expired events returned More=false, want true")
		}
		raw, ok := m.kv[string(eventkey.EventShardStatsKey(evID))]
		if !ok {
			t.Fatal("missing shard stats after first EventExpire")
		}
		st1, err := eventkey.DecodeEventShardStats(raw)
		if err != nil {
			t.Fatal(err)
		}
		if st1.Count != total-MaxEventExpireBatch {
			t.Fatalf("after first EventExpire Count = %d, want %d", st1.Count, total-MaxEventExpireBatch)
		}

		dec2, err := m.exec(t, commitrequest.EventExpire{Event: evID, MaxAgeMicros: maxAge})
		if err != nil {
			t.Fatal(err)
		}
		if dec2.More {
			t.Fatal("second EventExpire returned More=true, want false")
		}
		st2, err := eventkey.DecodeEventShardStats(m.kv[string(eventkey.EventShardStatsKey(evID))])
		if err != nil {
			t.Fatal(err)
		}
		if st2.Count != 0 {
			t.Fatalf("after second EventExpire Count = %d, want 0", st2.Count)
		}
	})
}

func TestEventOperationsKeepTheModelOfTheEvents(t *testing.T) {
	for _, mode := range []struct {
		name     string
		evID     ids.ObjectID
		tenants  []keyspace.Tenant
		maxBytes opt.Val[uint64]
		perTn    opt.Val[uint64]
	}{
		{
			name:     "multi_tenant",
			evID:     71,
			tenants:  []keyspace.Tenant{keyspace.ForTenant(testTenantType, "a"), keyspace.ForTenant(testTenantType, "b"), keyspace.ForTenant(testTenantType, "c")},
			maxBytes: opt.Some[uint64](512),
			perTn:    opt.Some[uint64](256),
		},
		{
			name:     "global",
			evID:     72,
			tenants:  []keyspace.Tenant{keyspace.NoTenant()},
			maxBytes: opt.Some[uint64](512),
			perTn:    opt.None[uint64](),
		},
	} {
		t.Run(mode.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(42, uint64(mode.evID)))
				maxAge := ids.DurationMicrosOf(30 * time.Second)
				lim := commitrequest.EventLimits{MaxAge: opt.Some(maxAge), MaxSize: mode.maxBytes, MaxSizePerTenant: mode.perTn}
				m := newMemEventStore(16 << 20)

				type modelEv struct {
					seq       ids.StreamSeq
					pos       ids.StreamPos
					size      uint64
					stamp     ids.Stamp
					emittedAt ids.EpochMicros
				}
				type modelState struct {
					nextSeq           ids.StreamSeq
					shardStatsPresent bool
					end               ids.StreamPos
					parts             map[string][]modelEv
					maxStampLead      map[string]ids.DurationMicros
					deleted           map[ids.StreamPos]bool
					dp                opt.Val[eventkey.EventDiffPending]
				}
				ms := modelState{
					nextSeq:      1,
					parts:        map[string][]modelEv{},
					maxStampLead: map[string]ids.DurationMicros{},
					deleted:      map[ids.StreamPos]bool{},
				}
				partKey := func(tn keyspace.Tenant) string {
					b, err := eventkey.EncodeEventTenantPart(tn)
					if err != nil {
						t.Fatal(err)
					}
					return string(b)
				}
				totalBytes := func() (c, b uint64) {
					for _, list := range ms.parts {
						for _, ev := range list {
							c++
							b += ev.size
						}
					}
					return c, b
				}
				tenantBytes := func(pk string) (c, b uint64) {
					for _, ev := range ms.parts[pk] {
						c++
						b += ev.size
					}
					return c, b
				}
				checkModel := func(step int) {
					t.Helper()
					wantKV := make(map[string][]byte)
					wantC, wantB := totalBytes()
					if ms.shardStatsPresent {
						wantKV[string(eventkey.EventShardStatsKey(mode.evID))] = eventkey.EncodeEventShardStats(eventkey.EventShardStats{
							NextSeq: ms.nextSeq,
							Count:   wantC,
							Bytes:   wantB,
						})
					}
					for _, tn := range mode.tenants {
						pk := partKey(tn)
						list := ms.parts[pk]
						if len(list) == 0 {
							continue
						}
						_, tb := tenantBytes(pk)
						sk, err := eventkey.EventTenantStatsKey(mode.evID, tn)
						if err != nil {
							t.Fatal(err)
						}
						wantKV[string(sk)] = eventkey.EncodeEventTenantStats(eventkey.EventTenantStats{
							Count:           uint64(len(list)),
							Bytes:           tb,
							OldestEmittedAt: list[0].emittedAt,
							OldestSeq:       list[0].seq,
							MinLivePos:      list[0].pos,
							MaxStampLead:    ms.maxStampLead[pk],
						})
						wantKV[string(eventkey.EventShardAgeKey(mode.evID, list[0].emittedAt, list[0].seq))] = []byte(pk)
						mpk, err := eventkey.EventShardMinPosKey(mode.evID, list[0].pos, tn)
						if err != nil {
							t.Fatal(err)
						}
						wantKV[string(mpk)] = nil
						for _, ev := range list {
							if m.deleted[mode.evID][uint64(ev.pos)] {
								t.Fatalf("step %d: live event pos=%d seq=%d marked deleted in stream", step, ev.pos, ev.seq)
							}
							k, err := eventkey.EventBySeqKey(mode.evID, tn, ev.seq)
							if err != nil {
								t.Fatal(err)
							}
							wantKV[string(k)] = eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{
								Pos:       ev.pos,
								Size:      uint32(ev.size),
								Stamp:     ev.stamp,
								EmittedAt: ev.emittedAt,
							})
							ek, err := eventkey.EventByEmittedAtKey(mode.evID, tn, ev.emittedAt, ev.seq)
							if err != nil {
								t.Fatal(err)
							}
							wantKV[string(ek)] = eventkey.EncodeEventByEmittedAtValue(eventkey.EventByEmittedAtValue{
								Pos:  ev.pos,
								Size: uint32(ev.size),
							})
						}
					}
					if dp, ok := ms.dp.Get(); ok {
						wantKV[string(eventkey.EventDiffPendingKey(mode.evID))] = eventkey.EncodeEventDiffPending(dp)
					}
					for ks, val := range m.kv {
						kb := []byte(ks)
						if !bytes.HasPrefix(kb, keys.EventEntry.Tag()) && !bytes.HasPrefix(kb, keys.EventMeta.Tag()) {
							continue
						}
						wantVal, exists := wantKV[ks]
						if !exists {
							t.Fatalf("step %d: unexpected orphan event key %x (val=%x)", step, kb, val)
						}
						if !bytes.Equal(val, wantVal) {
							t.Fatalf("step %d: event key %x val=%x, want %x", step, kb, val, wantVal)
						}
					}
					for ks := range wantKV {
						if _, exists := m.kv[ks]; !exists {
							t.Fatalf("step %d: missing event key %x", step, []byte(ks))
						}
					}
					for pos := range ms.deleted {
						if !m.deleted[mode.evID][uint64(pos)] {
							t.Fatalf("step %d: expected deleted pos=%d in stream store", step, pos)
						}
					}
				}

				for step := range 200 {
					// Random clock jitter including backward steps.
					switch rng.IntN(5) {
					case 0:
						m.now = m.now.Add(20 * time.Second)
					case 1:
						m.now = m.now.Add(-15 * time.Second)
					case 2:
						m.now = m.now.Add(0) // same-us emit
					default:
						m.now = m.now.Add(3 * time.Second)
					}
					m.deletable = max(m.deletable, ids.EpochMicrosOf(m.now)-ids.EpochMicros(rng.IntN(5)*1_000_000))
					tn := mode.tenants[rng.IntN(len(mode.tenants))]
					pk := partKey(tn)
					date := ids.EpochMicrosOf(m.now)

					switch rng.IntN(10) {
					case 0, 1, 2, 3, 4: // EventEmit
						payloadLen := []int{0, 16, 64, 96}[rng.IntN(4)]
						size := max(uint64(payloadLen), 64)
						_, sb := totalBytes()
						_, tb := tenantBytes(pk)
						_, err := m.exec(t, makeEventEmit(mode.evID, tn, byte(step), payloadLen, lim))
						wantTnErr := tn.HasTenant() && mode.perTn.IsSome() && tb+size > mustGet(mode.perTn)
						wantShErr := mode.maxBytes.IsSome() && sb+size > mustGet(mode.maxBytes)
						switch {
						case wantTnErr:
							if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.TenantQuotaExceeded {
								t.Fatalf("step %d: emit err=%v, want TENANT_QUOTA_EXCEEDED", step, err)
							}
						case wantShErr:
							if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.BufferFull {
								t.Fatalf("step %d: emit err=%v, want BUFFER_FULL", step, err)
							}
						default:
							if err != nil {
								t.Fatalf("step %d: emit unexpected err: %v", step, err)
							}
							ms.parts[pk] = append(ms.parts[pk], modelEv{seq: ms.nextSeq, pos: ms.end, size: size, stamp: m.stamp, emittedAt: date})
							if delay := m.stamp.DelaySince(date); delay > ms.maxStampLead[pk] {
								ms.maxStampLead[pk] = delay
							}
							ms.shardStatsPresent = true
							ms.nextSeq++
							ms.end++
						}
					case 5, 6: // EventExpire
						eff := min(date, m.deletable)
						cutoff := eff.Sub(maxAge)
						if _, err := m.exec(t, commitrequest.EventExpire{Event: mode.evID, MaxAgeMicros: maxAge}); err != nil {
							t.Fatalf("step %d: expire err: %v", step, err)
						}
						for {
							bestPK := ""
							var bestAt ids.EpochMicros
							var bestSeq ids.StreamSeq
							for k, list := range ms.parts {
								if len(list) == 0 {
									continue
								}
								if bestPK == "" || list[0].emittedAt < bestAt || (list[0].emittedAt == bestAt && list[0].seq < bestSeq) {
									bestPK, bestAt, bestSeq = k, list[0].emittedAt, list[0].seq
								}
							}
							if bestPK == "" || bestAt > cutoff {
								break
							}
							list := ms.parts[bestPK]
							for len(list) > 0 && list[0].emittedAt <= cutoff {
								ms.deleted[list[0].pos] = true
								list = list[1:]
								ms.shardStatsPresent = true
							}
							if len(list) == 0 {
								delete(ms.parts, bestPK)
								delete(ms.maxStampLead, bestPK)
							} else {
								ms.parts[bestPK] = list
							}
						}
					case 7: // EventTruncate or EventPurgeTenant
						var op commitrequest.DomainOp = commitrequest.EventTruncate{Event: mode.evID, Tenant: tn}
						if tid, has := tn.ID(); has && rng.IntN(2) == 0 {
							op = commitrequest.EventPurgeTenant{Event: mode.evID, TenantTypeID: tn.TypeID(), Tenant: tid}
						}
						if _, err := m.exec(t, op); err != nil {
							t.Fatalf("step %d: truncate/purge err: %v", step, err)
						}
						had := len(ms.parts[pk]) > 0
						delete(ms.parts, pk)
						delete(ms.maxStampLead, pk)
						if had {
							ms.shardStatsPresent = true
							rem, _ := totalBytes()
							if rem == 0 {
								for p := range ms.end {
									ms.deleted[p] = true
								}
								ms.dp = opt.None[eventkey.EventDiffPending]()
							} else {
								ms.dp = opt.Some(eventkey.NextEventDiffPending(ms.dp))
							}
						}
					case 8: // Intra-batch EMIT -> TRUNCATE
						if _, err := m.exec(t,
							makeEventEmit(mode.evID, tn, byte(step), 16, lim),
							commitrequest.EventTruncate{Event: mode.evID, Tenant: tn},
						); err == nil {
							ms.shardStatsPresent = true
							ms.nextSeq++
							ms.end++
							delete(ms.parts, pk)
							delete(ms.maxStampLead, pk)
							rem, _ := totalBytes()
							if rem == 0 {
								for p := range ms.end {
									ms.deleted[p] = true
								}
								ms.dp = opt.None[eventkey.EventDiffPending]()
							} else {
								ms.dp = opt.Some(eventkey.NextEventDiffPending(ms.dp))
							}
						}
					case 9: // Intra-batch TRUNCATE -> EMIT
						_, err := m.exec(t,
							commitrequest.EventTruncate{Event: mode.evID, Tenant: tn},
							makeEventEmit(mode.evID, tn, byte(step), 16, lim),
						)
						if err != nil {
							t.Fatalf("step %d: TRUNCATE->EMIT err: %v", step, err)
						}
						had := len(ms.parts[pk]) > 0
						oldEnd := ms.end
						delete(ms.parts, pk)
						delete(ms.maxStampLead, pk)
						if had {
							rem, _ := totalBytes()
							if rem == 0 {
								for p := range oldEnd {
									ms.deleted[p] = true
								}
								ms.dp = opt.None[eventkey.EventDiffPending]()
							} else {
								ms.dp = opt.Some(eventkey.NextEventDiffPending(ms.dp))
							}
						}
						ms.shardStatsPresent = true
						ms.parts[pk] = []modelEv{{seq: ms.nextSeq, pos: ms.end, size: 64, stamp: m.stamp, emittedAt: date}}
						ms.maxStampLead[pk] = m.stamp.DelaySince(date)
						ms.nextSeq++
						ms.end++
					}
					checkModel(step)
				}
			})
		})
	}
}

func mustGet[T any](v opt.Val[T]) T {
	out, ok := v.Get()
	if !ok {
		panic("expected opt.Some in test")
	}
	return out
}
