package outbox

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

type fakeKV struct {
	mu   sync.Mutex
	data map[string][]byte
}

func newFakeKV() *fakeKV { return &fakeKV{data: map[string][]byte{}} }

func (k *fakeKV) put(key, val []byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.data[string(key)] = bytes.Clone(val)
}

func (k *fakeKV) del(key []byte) {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.data, string(key))
}

func (k *fakeKV) snapshot() *fakeView {
	k.mu.Lock()
	defer k.mu.Unlock()
	cp := make(map[string][]byte, len(k.data))
	for kk, vv := range k.data {
		cp[kk] = bytes.Clone(vv)
	}
	return &fakeView{data: cp}
}

type fakeView struct {
	data map[string][]byte
}

func (v *fakeView) Get(key []byte) ([]byte, bool, error) {
	val, ok := v.data[string(key)]
	return bytes.Clone(val), ok, nil
}

func (v *fakeView) Scan(start, end []byte, fn func(key, value []byte) error) error {
	ks := make([]string, 0, len(v.data))
	for k := range v.data {
		b := []byte(k)
		if bytes.Compare(b, start) >= 0 && bytes.Compare(b, end) < 0 {
			ks = append(ks, k)
		}
	}
	slices.Sort(ks)
	for _, k := range ks {
		if err := fn([]byte(k), bytes.Clone(v.data[k])); err != nil {
			return err
		}
	}
	return nil
}

func (v *fakeView) CatalogVersion() logentry.LSN { return 1 }
func (v *fakeView) Close() error                 { return nil }

type fakeLeader struct {
	mu       sync.Mutex
	time     time.Time
	appended logentry.LSN
	fenced   map[keyspace.Tenant]bool
}

func (l *fakeLeader) TenantFence(t keyspace.Tenant) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.fenced[t]
}

func (l *fakeLeader) LeaderTime() ids.Stamp {
	l.mu.Lock()
	defer l.mu.Unlock()
	return ids.StampOf(l.time)
}

func (l *fakeLeader) AppendedLSN() logentry.LSN {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.appended
}

type fakeShard struct {
	id     ids.ShardID
	kv     *fakeKV
	mu     sync.Mutex
	leader *fakeLeader
}

func (s *fakeShard) ID() ids.ShardID { return s.id }

func (s *fakeShard) Leading() (Leader, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.leader == nil {
		return nil, dberr.New(reasons.LeaderUnavailable, "the fake shard is not leading")
	}
	return s.leader, nil
}

func (s *fakeShard) WaitApplied(context.Context) error { return nil }
func (s *fakeShard) View() (KVView, error)             { return s.kv.snapshot(), nil }

type fakePlacement struct {
	mu    sync.Mutex
	m     shardmap.Map
	mapFn func(shardmap.Map, keyspace.Tenant) (ids.ShardID, error)
}

func (p *fakePlacement) CurrentMap() shardmap.Map {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.m
}

func (p *fakePlacement) ShardForTenant(m shardmap.Map, t keyspace.Tenant) (ids.ShardID, error) {
	return p.mapFn(m, t)
}

type fakeCommitter struct {
	outboxFn func(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, after opt.Val[ids.Stamp]) (commitrequest.Answer, error)
	dropFn   func(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, policy CommitPolicy) (commitrequest.Answer, error)
}

func (c *fakeCommitter) CommitOutbox(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, after opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
	return c.outboxFn(ctx, shardID, op, after)
}

func (c *fakeCommitter) CommitDrop(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, policy CommitPolicy) (commitrequest.Answer, error) {
	return c.dropFn(ctx, shardID, op, policy)
}

type fakeTransport struct {
	deliverFn func(ctx context.Context, s Send) (Receipt, error)
	retireFn  func(ctx context.Context, dst keyspace.Tenant, ids [][16]byte, after opt.Val[ids.Stamp]) error
	shardFn   func(dst keyspace.Tenant) (ids.ShardID, error)
}

func (t *fakeTransport) Deliver(ctx context.Context, s Send) (Receipt, error) {
	return t.deliverFn(ctx, s)
}

func (t *fakeTransport) Retire(ctx context.Context, dst keyspace.Tenant, ids [][16]byte, after opt.Val[ids.Stamp]) error {
	return t.retireFn(ctx, dst, ids, after)
}

func (t *fakeTransport) ReceiverShard(dst keyspace.Tenant) (ids.ShardID, error) {
	return t.shardFn(dst)
}

func putFakeEvent(t *testing.T, kv *fakeKV, g outboxkey.OutboxGroup, pos outboxkey.OutboxPos, emitTime time.Time, eventID [16]byte) {
	t.Helper()
	idxKey, err := outboxkey.OutboxDestIndexKey(g)
	if err != nil {
		t.Fatal(err)
	}
	kv.put(idxKey, nil)
	gKey, err := outboxkey.OutboxGroupKey(g)
	if err != nil {
		t.Fatal(err)
	}
	gVal, err := outboxkey.EncodeOutboxGroupMeta(outboxkey.OutboxGroupMeta{
		PendingCount: 1,
		TargetKind:   outboxkey.OutboxTargetStream,
		TargetSchema: "public",
		TargetName:   "events",
	})
	if err != nil {
		t.Fatal(err)
	}
	kv.put(gKey, gVal)
	micros := ids.StampOf(emitTime)
	hour, ok := outboxkey.OutboxHour(micros)
	if !ok {
		t.Fatalf("emitTime %v has no outbox hour", emitTime)
	}
	entKey, err := outboxkey.OutboxEntryKey(g, pos)
	if err != nil {
		t.Fatal(err)
	}
	kv.put(entKey, outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
		EmitHour:        hour,
		EventID:         eventID,
		EmittedAtMicros: micros,
		RetainedSize:    16,
	}))
	pKey, err := outboxkey.OutboxPayloadKey(hour, g, pos)
	if err != nil {
		t.Fatal(err)
	}
	pVal, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
		EventID:         eventID,
		EmittedAtMicros: micros,
		CatalogVersion:  1,
		OriginShardID:   "shard_1",
	})
	if err != nil {
		t.Fatal(err)
	}
	kv.put(pKey, pVal)
}

func deleteFakeGroup(t *testing.T, kv *fakeKV, g outboxkey.OutboxGroup, pos outboxkey.OutboxPos, emitTime time.Time) {
	t.Helper()
	idxKey, _ := outboxkey.OutboxDestIndexKey(g)
	gKey, _ := outboxkey.OutboxGroupKey(g)
	entKey, _ := outboxkey.OutboxEntryKey(g, pos)
	hour, _ := outboxkey.OutboxHour(ids.StampOf(emitTime))
	pKey, _ := outboxkey.OutboxPayloadKey(hour, g, pos)
	kv.del(idxKey)
	kv.del(gKey)
	kv.del(entKey)
	kv.del(pKey)
}

func newFakeEngine(t *testing.T, v *clock.Virtual, log *logging.Logger, tr Transport, cm ShardCommitter, pl ShardPlacement, shards ...*fakeShard) *Engine {
	t.Helper()
	if tr == nil {
		tr = &fakeTransport{
			deliverFn: func(context.Context, Send) (Receipt, error) { return Receipt{}, nil },
			retireFn:  func(context.Context, keyspace.Tenant, [][16]byte, opt.Val[ids.Stamp]) error { return nil },
			shardFn:   func(keyspace.Tenant) (ids.ShardID, error) { return shards[0].id, nil },
		}
	}
	if cm == nil {
		cm = &fakeCommitter{
			outboxFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
			dropFn: func(_ context.Context, _ ids.ShardID, _ commitrequest.StreamOp, policy CommitPolicy) (commitrequest.Answer, error) {
				ans := commitrequest.Answer{Kind: commitrequest.Committed}
				if err := policy.Committed(t.Context(), ans); err != nil {
					return commitrequest.Answer{}, err
				}
				return ans, nil
			},
		}
	}
	if pl == nil {
		pl = &fakePlacement{
			m:     shardmap.Map{Epoch: 1},
			mapFn: func(shardmap.Map, keyspace.Tenant) (ids.ShardID, error) { return shards[0].id, nil },
		}
	}
	ss := make([]Shard, len(shards))
	for i, sh := range shards {
		ss[i] = sh
	}
	ex := backgroundtest.New(t, v)
	e := New(Config{
		Shards:        ss,
		Transport:     tr,
		Committer:     cm,
		Placement:     pl,
		Executor:      ex,
		Clock:         v,
		Logger:        log,
		StopOnFailure: func(err error) { t.Errorf("unexpected task failure: %v", err) },
	})
	e.Register()
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Errorf("close outbox engine: %v", err)
		}
	})
	return e
}

// The operations of an entry that can leave room in a target name the target,
// and the receiver or every receiver of the shard of the entry.
func TestTheRoomOfAnOperation(t *testing.T) {
	const sid ids.ShardID = "shard_3"
	shop := keyspace.ForTenant(5, "shop")
	for _, c := range []struct {
		op   commitrequest.StreamOp
		want Room
		ok   bool
	}{
		{commitrequest.ConsumerSettle{Stream: 7, Consumer: 8, Tenant: keyspace.ForTenant(ids.TenantTypeID(5), "shop")}, Room{}, false},
		{commitrequest.ConsumerSettle{Stream: 7, Consumer: 7, Tenant: keyspace.ForTenant(ids.TenantTypeID(5), "shop")}, Room{Shard: sid, Target: 7, Tenant: shop}, true},
		{commitrequest.ConsumerSettle{Stream: 7, Consumer: 7}, Room{Shard: sid, Target: 7, Tenant: keyspace.NoTenant()}, true},
		{commitrequest.StreamTruncate{Stream: 9}, Room{Shard: sid, Target: 9, Tenant: keyspace.NoTenant()}, true},
		{commitrequest.StreamPurgeTenant{Stream: 9, TenantTypeID: 5, Tenant: "shop"}, Room{Shard: sid, Target: 9, Tenant: shop}, true},
		{commitrequest.StreamExpire{Stream: 9, MaxAgeMicros: 1}, Room{Shard: sid, Target: 9, AnyTenant: true}, true},
		{commitrequest.TenantPurge{TenantTypeID: 5, Tenant: "shop"}, Room{}, false},
		{commitrequest.OutboxEmit{}, Room{}, false},
	} {
		got, ok := RoomOf(sid, c.op)
		if ok != c.ok || got != c.want {
			t.Errorf("RoomOf(%T %+v) = %+v, %v, want %+v, %v", c.op, c.op, got, ok, c.want, c.ok)
		}
	}
}

// The time of the next pass of the delivery is after now, also when the
// backoff of a group ended and the pass did not try the group: after a shard
// failed, the pass comes RetryMax later.
func TestTheNextPassOfTheDeliveryIsAfterNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		sh := &fakeShard{id: "shard_1", kv: newFakeKV()}
		e := New(Config{
			Shards:   []Shard{sh},
			Executor: ex,
			Clock:    v,
		})
		s := e.senders[sh.id]
		g := outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: keyspace.NoTenant(), Target: 1}
		e.waited(s, g, e.gens(s, g, -1), waitBackoff, reasons.LeaderUnavailable.Reason())
		defer e.forget(s, g)
		if _, err := v.Advance(RetryMin); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			retryAll bool
			want     time.Duration
		}{{false, RetryMin}, {true, RetryMax}} {
			s.pass.retryAll = tc.retryAll
			if got := e.nextTry(s); got != background.Until(ex.Elapsed()+tc.want) {
				t.Errorf("after a pass with a failed shard %t, nextTry = %+v, want Until(%v)", tc.retryAll, got, ex.Elapsed()+tc.want)
			}
		}
		s.pass.retryAll = false
	})
}

// A waiting group of a dropped target keeps the target marked as logged in
// senderShared so outbox_event_discarded is logged once even when a later
// pass discards the waiting group.
func TestAGroupThatWaitsKeepsDroppedTargetLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var buf bytes.Buffer
		v := clock.NewVirtual(clock.Real{})
		now := v.WallNow().Time()
		sh := &fakeShard{id: "shard_1", kv: newFakeKV(), leader: &fakeLeader{time: now}}
		g1 := outboxkey.OutboxGroup{Src: keyspace.ForTenant(5, "a"), Dst: keyspace.ForTenant(5, "b"), Target: 42}
		g2 := outboxkey.OutboxGroup{Src: keyspace.ForTenant(5, "a"), Dst: keyspace.ForTenant(5, "c"), Target: 42}
		pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1}
		putFakeEvent(t, sh.kv, g1, pos, now, [16]byte{1})
		putFakeEvent(t, sh.kv, g2, pos, now, [16]byte{2})

		var mu sync.Mutex
		stallG2 := true
		tr := &fakeTransport{
			deliverFn: func(_ context.Context, s Send) (Receipt, error) {
				mu.Lock()
				stall := stallG2 && s.Group == g2
				mu.Unlock()
				if stall {
					return Receipt{}, dberr.New(reasons.TenantQuotaExceeded, "stalled")
				}
				return Receipt{Dropped: true}, nil
			},
			retireFn: func(context.Context, keyspace.Tenant, [][16]byte, opt.Val[ids.Stamp]) error { return nil },
			shardFn:  func(keyspace.Tenant) (ids.ShardID, error) { return sh.id, nil },
		}
		cm := &fakeCommitter{
			outboxFn: func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
				if d, ok := op.(commitrequest.OutboxDiscard); ok {
					deleteFakeGroup(t, sh.kv, d.Group, pos, now)
					return commitrequest.Answer{Kind: commitrequest.Committed, OutboxDiscarded: 1}, nil
				}
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
			dropFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, CommitPolicy) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
		}
		e := newFakeEngine(t, v, logging.New(&buf, slog.LevelInfo), tr, cm, nil, sh)
		e.executor.RunUntilQuiet()

		if r, ok := e.LastError(sh.id, g2); !ok || r != reasons.TenantQuotaExceeded.Reason() {
			t.Fatalf("g2 last error = %q, %v, want TENANT_QUOTA_EXCEEDED", r, ok)
		}
		mu.Lock()
		stallG2 = false
		mu.Unlock()
		backgroundtest.RunFor(t, e.executor, v, RetryMax)
		if lines := strings.Count(buf.String(), `"event":"outbox_event_discarded"`); lines != 1 {
			t.Fatalf("logged %d outbox_event_discarded lines, want 1:\n%s", lines, buf.String())
		}
	})
}

// Upkeep retires pending-retire keys in MaxOutboxEvents chunks, clears each
// key, and sweeps shards with hour refs or retired dedup keys.
func TestUpkeepRetiresAndSweepsWithFakeDependencies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		now := v.WallNow().Time()
		sh := &fakeShard{id: "shard_1", kv: newFakeKV(), leader: &fakeLeader{time: now}}
		g := outboxkey.OutboxGroup{Src: keyspace.ForTenant(5, "a"), Dst: keyspace.ForTenant(5, "b"), Target: 7}
		retKey, err := outboxkey.OutboxPendingRetireKey(g.Dst, 9)
		if err != nil {
			t.Fatal(err)
		}
		evIDs := make([][16]byte, commitrequest.MaxOutboxEvents+1)
		for i := range evIDs {
			evIDs[i] = [16]byte{byte(i >> 8), byte(i)}
		}
		retVal, err := outboxkey.EncodeOutboxRetire(outboxkey.OutboxRetire{
			AckTimeMicros: ids.StampOf(now),
			EventIDs:      evIDs,
		})
		if err != nil {
			t.Fatal(err)
		}
		sh.kv.put(retKey, retVal)
		sh.kv.put(keys.RetiredDedup.Tag(), []byte{1})

		var mu sync.Mutex
		var retiredChunks []int
		swept := 0
		tr := &fakeTransport{
			deliverFn: func(context.Context, Send) (Receipt, error) { return Receipt{}, nil },
			retireFn: func(_ context.Context, _ keyspace.Tenant, ids [][16]byte, _ opt.Val[ids.Stamp]) error {
				mu.Lock()
				retiredChunks = append(retiredChunks, len(ids))
				mu.Unlock()
				return nil
			},
			shardFn: func(keyspace.Tenant) (ids.ShardID, error) { return sh.id, nil },
		}
		cm := &fakeCommitter{
			outboxFn: func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
				switch op.(type) {
				case commitrequest.OutboxClearPendingRetire:
					sh.kv.del(retKey)
				case commitrequest.OutboxSweep:
					mu.Lock()
					swept++
					mu.Unlock()
					sh.kv.del(keys.RetiredDedup.Tag())
				}
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
			dropFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, CommitPolicy) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
		}
		e := newFakeEngine(t, v, nil, tr, cm, nil, sh)
		e.executor.RunUntilQuiet()

		mu.Lock()
		defer mu.Unlock()
		if !slices.Equal(retiredChunks, []int{commitrequest.MaxOutboxEvents, 1}) {
			t.Fatalf("retired chunk sizes = %v, want [%d 1]", retiredChunks, commitrequest.MaxOutboxEvents)
		}
		if swept != 1 {
			t.Fatalf("swept = %d, want 1", swept)
		}
	})
}

// Drop retries TO across a ShardMap epoch change and turns later failures
// into COMMIT_RESULT_UNKNOWN once an entry has committed.
func TestDropRetriesEpochChangeAndMarksStartedOnCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sh1 := &fakeShard{id: "shard_1", kv: newFakeKV(), leader: &fakeLeader{time: v.WallNow().Time(), appended: 5}}
		sh2 := &fakeShard{id: "shard_2", kv: newFakeKV(), leader: &fakeLeader{time: v.WallNow().Time(), appended: 9}}
		pl := &fakePlacement{
			m:     shardmap.Map{Epoch: 1},
			mapFn: func(shardmap.Map, keyspace.Tenant) (ids.ShardID, error) { return sh2.id, nil },
		}
		var mu sync.Mutex
		var epochs []ids.ShardMapEpoch
		moved := false
		failAfter := false
		cm := &fakeCommitter{
			outboxFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
			dropFn: func(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp, policy CommitPolicy) (commitrequest.Answer, error) {
				mu.Lock()
				if failAfter && shardID == sh1.id {
					mu.Unlock()
					return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "lost")
				}
				ans := commitrequest.Answer{Kind: commitrequest.Committed, LSN: 1}
				switch op := op.(type) {
				case commitrequest.OutboxRecordCutoff:
					epochs = append(epochs, op.Cutoff.Epoch)
				case commitrequest.OutboxDrop:
					if shardID == sh1.id && !moved {
						moved = true
						pl.mu.Lock()
						pl.m.Epoch = 2
						pl.mu.Unlock()
					}
					ans.OutboxDiscarded = 2
				}
				mu.Unlock()
				if err := policy.Committed(ctx, ans); err != nil {
					return commitrequest.Answer{}, err
				}
				return ans, nil
			},
		}
		e := newFakeEngine(t, v, nil, nil, cm, pl, sh1, sh2)
		counts, err := e.Drop(t.Context(), DropTarget{To: true, Tenant: keyspace.ForTenant(5, "x"), Target: opt.Some(ids.ObjectID(11)), DiskFullPolicy: commitrequest.DiskFullAdmitClient})
		if err != nil {
			t.Fatalf("Drop = %v", err)
		}
		if len(counts) != 2 || counts[0].Count != 4 || counts[1].Count != 4 {
			t.Fatalf("Drop counts = %+v, want 4 on each shard across two epochs", counts)
		}
		if !slices.Equal(epochs, []ids.ShardMapEpoch{1, 1, 2, 2}) {
			t.Fatalf("recorded cutoff epochs = %v, want [1 1 2 2]", epochs)
		}
		mu.Lock()
		failAfter = true
		mu.Unlock()
		_, err = e.Drop(t.Context(), DropTarget{To: true, Tenant: keyspace.ForTenant(5, "x"), DiskFullPolicy: commitrequest.DiskFullAdmitClient})
		if de, ok := errorsAsDB(err); !ok || de != reasons.CommitResultUnknown {
			t.Fatalf("Drop after commit failed with %v, want COMMIT_RESULT_UNKNOWN", err)
		}
	})
}

func errorsAsDB(err error) (reasons.Error, bool) {
	if err == nil {
		return reasons.Error{}, false
	}
	if de, ok := errors.AsType[*dberr.Error](err); ok {
		return de.Reason(), true
	}
	return reasons.Error{}, false
}

// Reset clears senderShared without modifying deliveryPassCursor.
func TestResetClearsSharedStateOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		sh := &fakeShard{id: "shard_1", kv: newFakeKV()}
		e := New(Config{
			Shards:   []Shard{sh},
			Executor: ex,
			Clock:    v,
		})
		s := e.senders[sh.id]
		g := outboxkey.OutboxGroup{Src: keyspace.ForTenant(5, "a"), Dst: keyspace.ForTenant(5, "b"), Target: 9}
		s.pass.pass = 7
		s.pass.inPass = true
		s.mu.Lock()
		s.shared.cursor = []byte{1, 2}
		s.shared.groups[g] = &groupState{reason: reasons.BufferFull.Reason(), pass: 7}
		s.shared.logged[9] = 7
		s.shared.over.used = true
		s.shared.retireCursor = []byte{3}
		s.shared.sweepCursor = opt.Some([]byte{4, 5})
		s.shared.swept = true
		s.shared.sweptHour = 5
		s.mu.Unlock()

		e.Reset(sh.id)
		sum := e.ShardSummary(sh.id)
		if sum.Groups != 0 || sum.OverflowUsed || sum.Cursor != nil {
			t.Fatalf("after Reset, summary = %+v, want empty shared state", sum)
		}
		if sum.Pass != 7 || !sum.InPass {
			t.Fatalf("Reset modified deliveryPassCursor: pass=%d inPass=%t, want 7 true", sum.Pass, sum.InPass)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if len(s.shared.logged) != 0 || s.shared.retireCursor != nil || s.shared.sweepCursor.IsSome() || s.shared.swept || s.shared.sweptHour != 0 {
			t.Fatalf("after Reset, residual shared state: logged=%v retireCursor=%v sweepCursor=%v swept=%t sweptHour=%d", s.shared.logged, s.shared.retireCursor, s.shared.sweepCursor.IsSome(), s.shared.swept, s.shared.sweptHour)
		}
	})
}

type failingLeadingShard struct {
	fakeShard
	err error
}

func (s *failingLeadingShard) Leading() (Leader, error) {
	return nil, s.err
}

// Non-leading shards finish delivery and upkeep passes cleanly without retry,
// while unexpected errors from Leading are returned instead of treated as
// non-leading.
func TestLeadingErrorsOnDeliveryAndUpkeep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: v, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		sh := &fakeShard{id: "shard_1", kv: newFakeKV()}
		e := New(Config{
			Shards:   []Shard{sh},
			Executor: ex,
			Clock:    v,
		})
		s := e.senders[sh.id]

		done, err := e.deliverOn(t.Context(), s)
		if !done || err != nil {
			t.Fatalf("deliverOn(not leading) = (%t, %v), want (true, nil)", done, err)
		}
		done, err = e.upkeepOn(t.Context(), s)
		if !done || err != nil {
			t.Fatalf("upkeepOn(not leading) = (%t, %v), want (true, nil)", done, err)
		}

		boom := errors.New("unexpected leading failure")
		fsh := &failingLeadingShard{fakeShard: fakeShard{id: "shard_1", kv: newFakeKV()}, err: boom}
		fe := New(Config{Shards: []Shard{fsh}, Clock: v})
		fs := fe.senders[fsh.id]

		done, err = fe.deliverOn(t.Context(), fs)
		if done || !errors.Is(err, boom) {
			t.Fatalf("deliverOn(unexpected error) = (%t, %v), want (false, %v)", done, err, boom)
		}
		done, err = fe.upkeepOn(t.Context(), fs)
		if done || !errors.Is(err, boom) {
			t.Fatalf("upkeepOn(unexpected error) = (%t, %v), want (false, %v)", done, err, boom)
		}
	})
}

// Upkeep threads Answer.OutboxSweepNext into subsequent OutboxSweep.PartialFrom
// calls while More is true, and clears sweepCursor once More is false.
func TestUpkeepThreadsSweepCursorAndClearsOnCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sh := &fakeShard{id: "shard_1", kv: newFakeKV(), leader: &fakeLeader{time: v.WallNow().Time()}}
		sh.kv.put(outboxkey.OutboxHourRefKey(1), outboxkey.EncodeOutboxCount(1))

		var mu sync.Mutex
		var seen []opt.Val[[]byte]
		cur1 := []byte("cursor-1")
		cur2 := []byte("cursor-2")
		cm := &fakeCommitter{
			outboxFn: func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
				sw, ok := op.(commitrequest.OutboxSweep)
				if !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				mu.Lock()
				step := len(seen) + 1
				if step == 3 {
					// Mutate the slice previously returned in case 2; upkeep must have cloned it.
					cur2[0] = 'X'
				}
				seen = append(seen, cloneOptBytes(sw.PartialFrom))
				mu.Unlock()
				switch step {
				case 1:
					return commitrequest.Answer{Kind: commitrequest.Committed, More: true, OutboxSweepNext: opt.Some(cur1)}, nil
				case 2:
					return commitrequest.Answer{Kind: commitrequest.Committed, More: true, OutboxSweepNext: opt.Some(cur2)}, nil
				default:
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
			},
			dropFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, CommitPolicy) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
		}
		e := newFakeEngine(t, v, nil, nil, cm, nil, sh)
		e.executor.RunUntilQuiet()

		mu.Lock()
		defer mu.Unlock()
		if len(seen) != 3 {
			t.Fatalf("saw %d OutboxSweep calls, want 3", len(seen))
		}
		if seen[0].IsSome() {
			t.Fatalf("call 1 PartialFrom = Some, want None")
		}
		if got, ok := seen[1].Get(); !ok || !bytes.Equal(got, cur1) {
			t.Fatalf("call 2 PartialFrom = (%q, %t), want (%q, true)", got, ok, cur1)
		}
		if got, ok := seen[2].Get(); !ok || !bytes.Equal(got, []byte("cursor-2")) {
			t.Fatalf("call 3 PartialFrom = (%q, %t), want (%q, true)", got, ok, "cursor-2")
		}
		s := e.senders[sh.id]
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.shared.sweepCursor.IsSome() {
			t.Fatal("sweepCursor remained set after completion")
		}
	})
}

func TestDropPreservesCommittedCountsOnPartialFailureAndConfirmedUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sh := &fakeShard{id: "shard_1", kv: newFakeKV(), leader: &fakeLeader{time: v.WallNow().Time()}}
		calls := 0
		cm := &fakeCommitter{
			outboxFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
			dropFn: func(_ context.Context, _ ids.ShardID, _ commitrequest.StreamOp, policy CommitPolicy) (commitrequest.Answer, error) {
				calls++
				if calls == 1 {
					ans := commitrequest.Answer{Kind: commitrequest.Committed, LSN: 1, OutboxDiscarded: 3, More: true}
					return ans, policy.Committed(t.Context(), ans)
				}
				return commitrequest.Answer{
					Kind:            commitrequest.Unknown,
					LSN:             2,
					OutboxDiscarded: 2,
				}, policy.Unknown(errors.New("canceled after apply"))
			},
		}
		e := newFakeEngine(t, v, nil, nil, cm, nil, sh)
		counts, err := e.Drop(t.Context(), DropTarget{Tenant: keyspace.NoTenant()})
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.CommitResultUnknown {
			t.Fatalf("Drop err = %v, want COMMIT_RESULT_UNKNOWN", err)
		}
		if len(counts) != 1 || counts[0].ShardID != "shard_1" || counts[0].Count != 5 {
			t.Fatalf("Drop counts = %+v, want [{shard_1 5}] (batch 1 + confirmed Unknown batch 2)", counts)
		}

		// Batch 2 fails with unconfirmed Unknown (OutboxDiscarded = 0): batch 1 count preserved.
		calls = 0
		cm.dropFn = func(_ context.Context, _ ids.ShardID, _ commitrequest.StreamOp, policy CommitPolicy) (commitrequest.Answer, error) {
			calls++
			if calls == 1 {
				ans := commitrequest.Answer{Kind: commitrequest.Committed, LSN: 1, OutboxDiscarded: 4, More: true}
				return ans, policy.Committed(t.Context(), ans)
			}
			return commitrequest.Answer{}, policy.Unknown(errors.New("shard lost"))
		}
		counts, err = e.Drop(t.Context(), DropTarget{Tenant: keyspace.NoTenant()})
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.CommitResultUnknown {
			t.Fatalf("Drop partial err = %v, want COMMIT_RESULT_UNKNOWN", err)
		}
		if len(counts) != 1 || counts[0].ShardID != "shard_1" || counts[0].Count != 4 {
			t.Fatalf("Drop partial counts = %+v, want [{shard_1 4}]", counts)
		}
	})
}
