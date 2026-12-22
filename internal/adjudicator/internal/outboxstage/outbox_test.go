package outboxstage

import (
	"bytes"
	"context"
	"errors"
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
	fenced   map[keyspace.Tenant]bool
	fit      int
	reject0  error
	appended []logentry.StreamEvent
	wanted   int
}

func (f *fakeTarget) OutboxPaused() bool                      { return f.paused }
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
