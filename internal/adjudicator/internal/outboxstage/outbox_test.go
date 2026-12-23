package outboxstage

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator/internal/kvstage"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func mustTargetIdent(name string) dberr.Ident {
	id, ok := outboxkey.ParseTargetIdent(name)
	if !ok {
		panic("invalid test target ident: " + name)
	}
	return dberr.IdentOf(id)
}

type memRead struct {
	data map[string][]byte
	at   logentry.LSN
}

func (r memRead) LSN() logentry.LSN { return r.at }

func (r memRead) Get(key []byte) (opt.Val[[]byte], error) {
	v, ok := r.data[string(key)]
	if !ok {
		return opt.None[[]byte](), nil
	}
	return opt.Some(bytes.Clone(v)), nil
}

func (r memRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	keys := make([]string, 0, len(r.data))
	for k := range r.data {
		if bytes.Compare([]byte(k), lower) >= 0 && (len(upper) == 0 || bytes.Compare([]byte(k), upper) < 0) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	out := make([]commitrequest.KeyValue, 0, len(keys))
	for _, k := range keys {
		out = append(out, commitrequest.KeyValue{Key: []byte(k), Value: bytes.Clone(r.data[k])})
	}
	return out, nil
}

func (r memRead) Close() error { return nil }

type fakeTarget struct {
	paused   bool
	bgPaused bool
	fenced   map[keyspace.Tenant]bool
	fit      int
	reject0  error
	appended []logentry.StreamEvent
	wanted   int
}

func (f *fakeTarget) OutboxPaused() bool                      { return f.paused }
func (f *fakeTarget) BackgroundPaused() bool                  { return f.bgPaused }
func (f *fakeTarget) ReceiverFenced(dst keyspace.Tenant) bool { return f.fenced[dst] }
func (f *fakeTarget) WantTarget(l *kvstage.Loads, _ logentry.StreamID, _ keyspace.Tenant) {
	f.wanted++
	l.WantPoint([]byte("target"))
}

func (f *fakeTarget) CheckCapacity(_ logentry.StreamID, _ bool, _ keyspace.Tenant, check TargetCheck) kvstage.Step[TargetRoom] {
	if len(check.Sizes) == 0 {
		return kvstage.Ready(TargetRoom{})
	}
	fit := len(check.Sizes)
	if f.fit > 0 && f.fit < fit {
		fit = f.fit
	}
	if f.reject0 != nil && check.RejectWhenZero {
		return kvstage.Fault[TargetRoom](f.reject0)
	}
	return kvstage.Ready(TargetRoom{Fit: fit})
}

func (f *fakeTarget) AppendDelivered(_ logentry.StreamID, _ bool, _ keyspace.Tenant, item DeliveredEvent) kvstage.Step[struct{}] {
	f.appended = append(f.appended, item.Event)
	return kvstage.Ready(struct{}{})
}

func TestConfigLimitsAndHeldDelivery(t *testing.T) {
	cfg := NewConfig("s1", func() ids.ShardMapEpoch { return 1 }, commitrequest.OutboxLimits{Group: 10, Sender: 20, Global: 30})
	custom := commitrequest.OutboxLimits{Group: 100, Sender: 200, Global: 300}
	cfg.SetLimitsForTest(custom)
	if got := cfg.Limits(); got != custom {
		t.Fatalf("Limits() = %+v, want %+v", got, custom)
	}

	dst := keyspace.ForTenant(1, "dst")
	op := commitrequest.OutboxDeliver{
		Group:  outboxkey.OutboxGroup{Src: keyspace.ForTenant(1, "src"), Dst: dst, Target: 7},
		Events: []commitrequest.OutboxDeliverEvent{{}, {}},
	}

	outcomes, held, err := HeldDelivery([]commitrequest.StreamOp{op}, &fakeTarget{paused: true})
	if err != nil || !held || len(outcomes) != 2 || outcomes[0].Kind != commitrequest.OutboxDeferredAfterPrefix || outcomes[1].Kind != commitrequest.OutboxDeferredAfterPrefix {
		t.Fatalf("paused HeldDelivery = (%+v, %v, %v), want 2 deferred outcomes", outcomes, held, err)
	}

	_, held, err = HeldDelivery([]commitrequest.StreamOp{op}, &fakeTarget{fenced: map[keyspace.Tenant]bool{dst: true}})
	de, ok := errors.AsType[*dberr.Error](err)
	if !held || !ok || de.Reason() != reasons.TenantFenced {
		t.Fatalf("fenced HeldDelivery = (%v, %v), want held TENANT_FENCED", held, err)
	}

	_, held, err = HeldDelivery([]commitrequest.StreamOp{op}, &fakeTarget{})
	if err != nil || held {
		t.Fatalf("open HeldDelivery = (%v, %v), want not held", held, err)
	}
}

func TestDeliverWritesInboxDedupAndDefersAfterPrefix(t *testing.T) {
	src := keyspace.ForTenant(1, "src")
	dst := keyspace.ForTenant(1, "dst")
	at := time.Unix(10000, 0).UTC()
	now := ids.EpochMicrosOf(at)
	emitAt := ids.EpochMicrosOf(at.Add(-time.Second))
	ev1 := logentry.StreamEvent{EventID: [16]byte{15: 1}, EmittedAt: emitAt, HasTenant: true, TenantTypeID: 1, Tenant: "dst", Payload: logentry.NewEventBytes([]byte("a"))}
	ev2 := logentry.StreamEvent{EventID: [16]byte{15: 2}, EmittedAt: emitAt, HasTenant: true, TenantTypeID: 1, Tenant: "dst", Payload: logentry.NewEventBytes([]byte("b"))}
	op := commitrequest.OutboxDeliver{
		Group: outboxkey.OutboxGroup{Src: src, Dst: dst, Target: 9},
		Name:  opt.Some(dberr.Qualified(mustTargetIdent("app"), mustTargetIdent("s"))),
		Events: []commitrequest.OutboxDeliverEvent{
			{OriginShardID: "s1", Pos: outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1}, Event: ev1},
			{OriginShardID: "s1", Pos: outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 2}, Event: ev2},
		},
	}

	data := map[string][]byte{}
	read := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		return memRead{data: data, at: max(from, 1)}, nil
	}
	cache := kvstage.NewCache(1, 1<<20)
	loads := kvstage.NewLoads()
	target := &fakeTarget{fit: 1}
	WantDeliver(loads, op, target)
	if target.wanted != 1 {
		t.Fatalf("WantDeliver called WantTarget %d times, want 1", target.wanted)
	}
	cfg := NewConfig("s2", func() ids.ShardMapEpoch { return 1 }, commitrequest.OutboxQuotas())

	for range 4 {
		if err := cache.Preload(t.Context(), loads, read); err != nil {
			t.Fatal(err)
		}
		stage := cache.NewStage(loads)
		dec := NewDecider(&cfg, stage, target, 1, now, at)
		_, ab, ok := dec.Deliver(op).Unwrap()
		if ok {
			got := dec.DeliverOutcomes()
			if len(target.appended) != 1 || target.appended[0].EventID != ev1.EventID {
				t.Fatalf("appended = %+v, want only ev1", target.appended)
			}
			if len(got) != 2 || got[0].Kind != commitrequest.OutboxStored || got[1].Kind != commitrequest.OutboxDeferredAfterPrefix {
				t.Fatalf("outcomes = %+v, want [Stored, DeferredAfterPrefix]", got)
			}
			key, err := outboxkey.InboxDedupEventKey(dst, ev1.EventID)
			if err != nil {
				t.Fatal(err)
			}
			hasPut := slices.ContainsFunc(stage.Mutations(), func(m logentry.Mutation) bool {
				p, ok := m.(logentry.TablePut)
				return ok && bytes.Equal(p.Key, key)
			})
			if !hasPut {
				t.Fatalf("missing InboxDedupEventKey put for ev1")
			}
			return
		}
		if ab.IsFault() {
			t.Fatalf("Deliver faulted: %v", ab.Err())
		}
	}
	t.Fatal("Deliver did not converge within 4 preload rounds")
}

func TestCheckFunctionsRejectInvalidOperations(t *testing.T) {
	src := keyspace.ForTenant(1, "src")
	dst := keyspace.ForTenant(1, "dst")
	g := outboxkey.OutboxGroup{Src: src, Dst: dst, Target: 1}
	if err := CheckEmit(commitrequest.OutboxEmit{Dst: dst}); err == nil {
		t.Error("CheckEmit accepted target 0")
	}
	if err := CheckDeliver(commitrequest.OutboxDeliver{Group: g, Limits: commitrequest.StreamLimits{IsSchedule: true}, Events: []commitrequest.OutboxDeliverEvent{{OriginShardID: "s1", Event: logentry.StreamEvent{HasTenant: true, TenantTypeID: 1, Tenant: "dst"}}}}); err == nil {
		t.Error("CheckDeliver accepted schedule target")
	}
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1}
	if err := CheckAck(commitrequest.OutboxAck{Group: g, Events: []commitrequest.OutboxAckEvent{{Pos: pos}, {Pos: pos}}}); err == nil {
		t.Error("CheckAck accepted duplicate position")
	}
	if err := CheckDiscard(commitrequest.OutboxDiscard{Group: g, Max: 1}); err == nil {
		t.Error("CheckDiscard accepted empty cause")
	}
	if err := CheckDrop(commitrequest.OutboxDrop{Tenant: src, Target: opt.Some[ids.ObjectID](0), Max: 1}); err == nil {
		t.Error("CheckDrop accepted target 0")
	}
	if err := CheckTenantPurge(commitrequest.TenantPurge{TenantTypeID: 1}); err == nil {
		t.Error("CheckTenantPurge accepted empty tenant")
	}
}

func TestSweepPhase2ExhaustedBudgetPreservesPartialFrom(t *testing.T) {
	data := map[string][]byte{}
	// Populate MaxSweepRanges empty past hours so Phase 2 exhausts left == 0.
	for h := range uint64(MaxSweepRanges) {
		data[string(outboxkey.OutboxHourRefKey(outboxkey.HourBucket(h)))] = outboxkey.EncodeOutboxCount(0)
	}
	// One extra empty hour triggers Phase 2 left == 0 early return.
	data[string(outboxkey.OutboxHourRefKey(outboxkey.HourBucket(MaxSweepRanges)))] = outboxkey.EncodeOutboxCount(0)

	nowHour := uint64(MaxSweepRanges + 10)
	at := time.UnixMicro(int64(nowHour) * outboxkey.MicrosPerHour).UTC()
	now := ids.EpochMicrosOf(at)
	resumeKey := []byte("partial-resume-cursor")
	op := commitrequest.OutboxSweep{PartialFrom: opt.Some(resumeKey)}

	read := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		return memRead{data: data, at: max(from, 1)}, nil
	}
	cache := kvstage.NewCache(1, 1<<20)
	loads := kvstage.NewLoads()
	cfg := NewConfig("s1", func() ids.ShardMapEpoch { return 1 }, commitrequest.OutboxQuotas())

	for range 8 {
		if err := cache.Preload(t.Context(), loads, read); err != nil {
			t.Fatal(err)
		}
		stage := cache.NewStage(loads)
		dec := NewDecider(&cfg, stage, &fakeTarget{}, 1, now, at)
		if _, ab, ok := dec.Sweep(op).Unwrap(); ok {
			if !dec.More() {
				t.Fatal("Sweep More() = false, want true when Phase 2 exhausted budget")
			}
			got, has := dec.SweepNext().Get()
			if !has || !bytes.Equal(got, resumeKey) {
				t.Fatalf("SweepNext() = (%q, %t), want (%q, true)", got, has, resumeKey)
			}
			return
		} else if ab.IsFault() {
			t.Fatalf("Sweep faulted: %v", ab.Err())
		}
	}
	t.Fatal("Sweep did not converge within 8 preload rounds")
}

// sweepState is a state of the outbox of one shard, with the payload keys that
// a sweep has to delete and the ones that it has to keep.
type sweepState struct {
	data       map[string][]byte
	dead, live []string
}

func newSweepState() *sweepState { return &sweepState{data: map[string][]byte{}} }

func (s *sweepState) hourRef(hour outboxkey.HourBucket, events uint64) {
	s.data[string(outboxkey.OutboxHourRefKey(hour))] = outboxkey.EncodeOutboxCount(events)
}

func (s *sweepState) payload(t *testing.T, hour outboxkey.HourBucket, g outboxkey.OutboxGroup, lsn logentry.LSN) string {
	t.Helper()
	key, err := outboxkey.OutboxPayloadKey(hour, g, outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: lsn})
	if err != nil {
		t.Fatal(err)
	}
	s.data[string(key)] = []byte("payload")
	return string(key)
}

// halfAcked adds the group of target, which emitted two events in hour and has
// the first one acknowledged.
func (s *sweepState) halfAcked(t *testing.T, hour outboxkey.HourBucket, target ids.ObjectID) {
	t.Helper()
	g := outboxkey.OutboxGroup{Src: keyspace.ForTenant(1, "src"), Dst: keyspace.ForTenant(1, "dst"), Target: target}
	s.dead = append(s.dead, s.payload(t, hour, g, 1))
	s.live = append(s.live, s.payload(t, hour, g, 2))
	entry, err := outboxkey.OutboxEntryKey(g, outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 2})
	if err != nil {
		t.Fatal(err)
	}
	s.data[string(entry)] = []byte("entry")
	age, err := outboxkey.OutboxGroupAgeKey(ids.EpochMicros(int64(hour)*outboxkey.MicrosPerHour), g)
	if err != nil {
		t.Fatal(err)
	}
	s.data[string(age)] = []byte("age")
}

func (s *sweepState) apply(mutations []logentry.Mutation) (ranges int) {
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			s.data[string(m.Key)] = bytes.Clone(m.Value)
		case logentry.TableDelete:
			delete(s.data, string(m.Key))
		case logentry.TableDeleteRange:
			ranges++
			maps.DeleteFunc(s.data, func(k string, _ []byte) bool {
				return k >= string(m.Lower) && k < string(m.Upper)
			})
		}
	}
	return ranges
}

// sweep runs one OutboxSweep in the hour now, applies its mutations, and
// returns the number of ranges that it deleted and its continuation.
func (s *sweepState) sweep(t *testing.T, now outboxkey.HourBucket, op commitrequest.OutboxSweep) (ranges int, more bool, next opt.Val[[]byte]) {
	t.Helper()
	at := time.UnixMicro(int64(now) * outboxkey.MicrosPerHour).UTC()
	read := func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		return memRead{data: s.data, at: max(from, 1)}, nil
	}
	cache := kvstage.NewCache(1, 1<<20)
	loads := kvstage.NewLoads()
	cfg := NewConfig("s1", func() ids.ShardMapEpoch { return 1 }, commitrequest.OutboxQuotas())
	for range 16 {
		if err := cache.Preload(t.Context(), loads, read); err != nil {
			t.Fatal(err)
		}
		stage := cache.NewStage(loads)
		dec := NewDecider(&cfg, stage, &fakeTarget{}, 1, ids.EpochMicrosOf(at), at)
		if _, ab, ok := dec.Sweep(op).Unwrap(); ok {
			return s.apply(stage.Mutations()), dec.More(), dec.SweepNext()
		} else if ab.IsFault() {
			t.Fatalf("Sweep faulted: %v", ab.Err())
		}
	}
	t.Fatal("Sweep did not converge within 16 preload rounds")
	return 0, false, opt.None[[]byte]()
}

// sweepAll sweeps as the sender does, following the continuation until a sweep
// reports no more, and checks that exactly the dead payloads are gone. The first
// sweep has to use its whole budget of ranges and report more.
func (s *sweepState) sweepAll(t *testing.T, now outboxkey.HourBucket) {
	t.Helper()
	ranges, more, next := s.sweep(t, now, commitrequest.OutboxSweep{})
	if ranges != MaxSweepRanges || !more {
		t.Fatalf("first sweep = (ranges=%d, More=%t), want (%d, true)", ranges, more, MaxSweepRanges)
	}
	for i := 0; more; i++ {
		if i == 4 {
			t.Fatal("the sweeps did not finish")
		}
		_, more, next = s.sweep(t, now, commitrequest.OutboxSweep{PartialFrom: next})
	}
	for _, key := range s.dead {
		if _, found := s.data[key]; found {
			t.Errorf("dead payload %x survived the sweeps", key)
		}
	}
	for _, key := range s.live {
		if _, found := s.data[key]; !found {
			t.Errorf("live payload %x was deleted", key)
		}
	}
}

func TestSweepContinuesAfterAPartialHourThatUsesTheWholeBudget(t *testing.T) {
	const hour = outboxkey.HourBucket(10)
	s := newSweepState()
	// The gap before the live event of each group, and the one after the last
	// group, make exactly MaxSweepRanges ranges.
	for target := range ids.ObjectID(MaxSweepRanges - 1) {
		s.halfAcked(t, hour, target+1)
	}
	s.hourRef(hour, MaxSweepRanges-1)
	for target := range ids.ObjectID(3) {
		s.halfAcked(t, hour+1, 1000+target)
	}
	s.hourRef(hour+1, 3)
	s.sweepAll(t, hour+1+commitrequest.OutboxPartialSweepHours)
}

func TestSweepContinuesAfterEmptyHoursThatUseTheWholeBudget(t *testing.T) {
	s := newSweepState()
	g := outboxkey.OutboxGroup{Src: keyspace.ForTenant(1, "src"), Dst: keyspace.ForTenant(1, "dst"), Target: 1000}
	for hour := range outboxkey.HourBucket(MaxSweepRanges) {
		s.dead = append(s.dead, s.payload(t, hour, g, 1))
		s.hourRef(hour, 0)
	}
	const partial = outboxkey.HourBucket(MaxSweepRanges)
	s.halfAcked(t, partial, 1)
	s.hourRef(partial, 1)
	s.sweepAll(t, partial+commitrequest.OutboxPartialSweepHours)
}

func TestRetiredElapsedClampsAndSaturates(t *testing.T) {
	if got := retiredElapsed(100, math.MaxInt64/outboxkey.MicrosPerHour); got != 0 {
		t.Fatalf("overflow hour elapsed = %s, want 0", got)
	}
	origin := ids.EpochMicros(5 * outboxkey.MicrosPerHour)
	if got := retiredElapsed(origin-1, 5); got != 0 {
		t.Fatalf("before-origin elapsed = %s, want 0", got)
	}
	if got := retiredElapsed(origin+42, 5); got != 42*time.Microsecond {
		t.Fatalf("exact elapsed = %s, want 42µs", got)
	}
	if got := retiredElapsed(math.MaxInt64, 0); got != time.Duration(math.MaxInt64) {
		t.Fatalf("huge elapsed = %s, want MaxInt64", got)
	}
}
