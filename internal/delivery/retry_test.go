package delivery

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

type multiTenantShards struct {
	*fakeShards
	dataShards []ids.ShardID
}

func (m *multiTenantShards) DataShards() []ids.ShardID {
	return m.dataShards
}

func TestTransientErrorKeepsReadyAndRetriesAfterBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		fs := newFakeShards(t)
		fs.events[fakeStreamID] = map[uint64][]byte{
			1: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("ev"), false),
		}
		var calls atomic.Int32
		fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok || shardID != fakeGlobalShard {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			if calls.Add(1) == 1 {
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "aborted")
			}
			return commitrequest.Answer{
				Kind:       commitrequest.Committed,
				LSN:        1,
				Deliveries: []commitrequest.Delivery{{Stream: fakeStreamID, Pos: 1, Seq: 1, Receipt: "r1", EventID: [16]byte{1}}},
			}, nil
		}
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		w, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 1 {
			t.Fatalf("calls after first abort = %d, want 1", got)
		}
		if got := w.Queued(); got != 0 {
			t.Fatalf("queued before backoff = %d, want 0", got)
		}
		// Must not retry before deliveryRetryInterval elapses.
		if _, err := clk.Advance(deliveryRetryInterval - time.Millisecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 1 {
			t.Fatalf("calls before backoff elapsed = %d, want 1", got)
		}
		// After deliveryRetryInterval, the shard retries without a new Ready signal.
		if _, err := clk.Advance(time.Millisecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 2 {
			t.Fatalf("calls after backoff = %d, want 2", got)
		}
		d, err := w.Next(t.Context())
		if err != nil || d.Receipt != "r1" {
			t.Fatalf("Next = (%+v, %v), want receipt r1", d, err)
		}
	})
}

func TestSubscribeScopesShardsByTenantKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sh1 ids.ShardID = "shard_1"
			sh2 ids.ShardID = "shard_2"
		)
		base := newFakeShards(t)
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, sh1, sh2}}
		var commitMu sync.Mutex
		var committed []ids.ShardID
		base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); ok {
				commitMu.Lock()
				committed = append(committed, shardID)
				commitMu.Unlock()
			}
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
		}
		ex := backgroundtest.New(t, clock.Real{})
		svc := New(Config{Shards: ms, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})

		// Non-tenant Consumer watches only the Global Shard.
		wc, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wc.Close()
		if err := wc.AddCredits(4); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := base.catchUps[len(base.catchUps)-1]; !slices.Equal(got, []ids.ShardID{fakeGlobalShard}) {
			t.Fatalf("non-tenant CatchUpCatalog = %v, want [%s]", got, fakeGlobalShard)
		}
		commitMu.Lock()
		gotCommits := slices.Clone(committed)
		committed = nil
		commitMu.Unlock()
		if !slices.Equal(gotCommits, []ids.ShardID{fakeGlobalShard}) {
			t.Fatalf("non-tenant commits = %v, want [%s]", gotCommits, fakeGlobalShard)
		}
		// Ready on a tenant shard must not wake a non-tenant subscription.
		svc.Ready(sh1, []ids.ObjectID{fakeConsumerID})
		ex.RunUntilQuiet()
		commitMu.Lock()
		if len(committed) != 0 {
			t.Fatalf("non-tenant commits after Ready(%s) = %v, want none", sh1, committed)
		}
		commitMu.Unlock()

		// Tenant-keyed Consumer wildcard watches tenant shards only, never Global.
		wt, err := svc.Subscribe(t.Context(), "tc", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wt.Close()
		if err := wt.AddCredits(4); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := base.catchUps[len(base.catchUps)-1]; !slices.Equal(got, []ids.ShardID{sh1, sh2}) {
			t.Fatalf("tenant wildcard CatchUpCatalog = %v, want [%s %s]", got, sh1, sh2)
		}
		commitMu.Lock()
		slices.Sort(committed)
		gotCommits = slices.Clone(committed)
		committed = nil
		commitMu.Unlock()
		if !slices.Equal(gotCommits, []ids.ShardID{sh1, sh2}) {
			t.Fatalf("tenant wildcard commits = %v, want [%s %s]", gotCommits, sh1, sh2)
		}
		// Ready on Global must not wake a tenant-keyed subscription.
		svc.Ready(fakeGlobalShard, []ids.ObjectID{fakeTenCons})
		ex.RunUntilQuiet()
		commitMu.Lock()
		if len(committed) != 0 {
			t.Fatalf("tenant wildcard commits after Ready(global) = %v, want none", committed)
		}
		commitMu.Unlock()
	})
}

func TestSlowOrFailingShardDoesNotBlockOtherShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sh1 ids.ShardID = "shard_1"
			sh2 ids.ShardID = "shard_2"
		)
		base := newFakeShards(t)
		payload, err := codec.EncodeEventColumns(base.columns[fakeTenStream], []types.Value{types.StringValue("a"), types.BytesValue("s2")})
		if err != nil {
			t.Fatal(err)
		}
		evRaw, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: [16]byte{2}, Payload: logentry.NewEventBytes(payload)})
		if err != nil {
			t.Fatal(err)
		}
		base.events[fakeTenStream] = map[uint64][]byte{1: evRaw}
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, sh1, sh2}}
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		blockSh1 := make(chan struct{})
		releaseSh1 := sync.OnceFunc(func() { close(blockSh1) })
		defer releaseSh1()
		sh1Entered := make(chan struct{})
		var sh1Once sync.Once
		var delivered atomic.Bool
		base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			switch shardID {
			case sh1:
				sh1Once.Do(func() { close(sh1Entered) })
				<-blockSh1
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient shard 1 failure")
			case sh2:
				if delivered.CompareAndSwap(false, true) {
					return commitrequest.Answer{
						Kind:       commitrequest.Committed,
						LSN:        1,
						Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 1, Seq: 1, Receipt: "r2", EventID: [16]byte{2}}},
					}, nil
				}
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			default:
				t.Errorf("unexpected commit on shard %q", shardID)
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
		}
		svc := New(Config{Shards: ms, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		wt, err := svc.Subscribe(t.Context(), "tc", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wt.Close()
		if err := wt.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		<-sh1Entered
		synctest.Wait()
		if got := wt.Queued(); got != 1 {
			t.Fatalf("queued while sh1 blocked = %d, want 1 from sh2", got)
		}
		d, err := wt.Next(t.Context())
		if err != nil || d.Receipt != "r2" {
			t.Fatalf("Next while sh1 blocked = (%+v, %v), want receipt r2", d, err)
		}
		releaseSh1()
		synctest.Wait()
	})
}

func TestCreditReservationBoundsConcurrentCommitsAndWakesOnRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sh1 ids.ShardID = "shard_1"
			sh2 ids.ShardID = "shard_2"
			sh3 ids.ShardID = "shard_3"
		)
		base := newFakeShards(t)
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, sh1, sh2, sh3}}
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		releaseFirst := make(chan struct{})
		releaseRest := make(chan struct{})
		closeFirst := sync.OnceFunc(func() { close(releaseFirst) })
		closeRest := sync.OnceFunc(func() { close(releaseRest) })
		defer closeFirst()
		defer closeRest()

		var entered, inFlight atomic.Int32
		var firstShard atomic.Value
		base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			n := entered.Add(1)
			inFlight.Add(1)
			defer inFlight.Add(-1)
			if n == 1 {
				firstShard.Store(shardID)
				<-releaseFirst
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "release credit")
			}
			<-releaseRest
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
		}
		svc := New(Config{Shards: ms, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		wt, err := svc.Subscribe(t.Context(), "tc", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wt.Close()
		if err := wt.AddCredits(2); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got, cur := entered.Load(), inFlight.Load(); got != 2 || cur != 2 {
			t.Fatalf("with 2 credits across 3 shards: entered=%d inFlight=%d, want 2, 2", got, cur)
		}
		// Releasing one shard on transient error must free its reserved credit
		// so the third shard wakes and enters Commit immediately.
		closeFirst()
		synctest.Wait()
		if got := entered.Load(); got != 3 {
			t.Fatalf("after releasing one shard on transient error: entered=%d, want 3 (from %v)", got, firstShard.Load())
		}
		closeRest()
		synctest.Wait()
	})
}
