package delivery

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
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
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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

func TestMultiShardTransientErrorHonorsBackoff(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shards []ids.ShardID
	}{
		{"2 shards", []ids.ShardID{"shard_1", "shard_2"}},
		{"3 shards", []ids.ShardID{"shard_1", "shard_2", "shard_3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := backgroundtest.New(t, clk)
				base := newFakeShards(t)
				ms := &multiTenantShards{
					fakeShards: base,
					dataShards: append([]ids.ShardID{fakeGlobalShard}, tc.shards...),
				}
				var mu sync.Mutex
				counts := make(map[ids.ShardID]int, len(tc.shards))
				base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
					if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
						return commitrequest.Answer{Kind: commitrequest.Committed}, nil
					}
					mu.Lock()
					counts[shardID]++
					mu.Unlock()
					return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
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
				if err := wt.AddCredits(uint64(len(tc.shards))); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				for _, shID := range tc.shards {
					mu.Lock()
					got := counts[shID]
					mu.Unlock()
					if got != 1 {
						t.Fatalf("shard %s commits with clock stopped = %d, want 1", shID, got)
					}
				}
				if _, err := clk.Advance(deliveryRetryInterval - time.Millisecond); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				for _, shID := range tc.shards {
					mu.Lock()
					got := counts[shID]
					mu.Unlock()
					if got != 1 {
						t.Fatalf("shard %s commits before backoff elapsed = %d, want 1", shID, got)
					}
				}
				if _, err := clk.Advance(time.Millisecond); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				for _, shID := range tc.shards {
					mu.Lock()
					got := counts[shID]
					mu.Unlock()
					if got != 2 {
						t.Fatalf("shard %s commits after backoff elapsed = %d, want 2", shID, got)
					}
				}
			})
		})
	}
}

func TestHealthyShardDoesNotWakeBackedOffShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			failShard    ids.ShardID = "shard_1"
			healthyShard ids.ShardID = "shard_2"
			deliveries               = 20
		)
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		base := newFakeShards(t)
		payload, err := codec.EncodeEventColumns(base.columns[fakeTenStream], []types.Value{types.StringValue("a"), types.BytesValue("ok")})
		if err != nil {
			t.Fatal(err)
		}
		evRaw, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: [16]byte{7}, Payload: logentry.NewEventBytes(payload)})
		if err != nil {
			t.Fatal(err)
		}
		base.events[fakeTenStream] = map[uint64][]byte{1: evRaw}
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, failShard, healthyShard}}
		var failCalls, healthyCalls atomic.Int32
		base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			if shardID == failShard {
				failCalls.Add(1)
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
			}
			n := healthyCalls.Add(1)
			if n > deliveries {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			return commitrequest.Answer{
				Kind:       commitrequest.Committed,
				LSN:        logentry.LSN(n),
				Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 1, Seq: ids.StreamSeq(n), Receipt: "ok", EventID: [16]byte{7}}},
			}, nil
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
		for range deliveries {
			ex.RunUntilQuiet()
			if _, err := wt.Next(t.Context()); err != nil {
				t.Fatal(err)
			}
			if err := wt.AddCredits(1); err != nil {
				t.Fatal(err)
			}
		}
		ex.RunUntilQuiet()
		if got := healthyCalls.Load(); got < deliveries {
			t.Fatalf("healthy shard commits = %d, want >= %d", got, deliveries)
		}
		if got := failCalls.Load(); got != 1 {
			t.Fatalf("failing shard commits while healthy shard delivered = %d, want 1", got)
		}
		if _, err := clk.Advance(deliveryRetryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := failCalls.Load(); got != 2 {
			t.Fatalf("failing shard commits after backoff = %d, want 2", got)
		}
	})
}

func TestMultiShardTransientErrorFreeModeBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sh1 ids.ShardID = "shard_1"
			sh2 ids.ShardID = "shard_2"
		)
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		base := newFakeShards(t)
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, sh1, sh2}}
		var sh1Calls, sh2Calls atomic.Int32
		base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			switch shardID {
			case sh1:
				sh1Calls.Add(1)
			case sh2:
				sh2Calls.Add(1)
			}
			return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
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
		<-clock.NewTimer(clock.Real{}, 200*time.Millisecond).C()
		synctest.Wait()
		c1, c2 := sh1Calls.Load(), sh2Calls.Load()
		if c1 < 15 || c1 > 25 || c2 < 15 || c2 > 25 {
			t.Fatalf("free-mode 200ms commits = (sh1=%d, sh2=%d), want each in [15, 25]", c1, c2)
		}
	})
}

func TestConcurrentTransientErrorDoesNotBypassSiblingBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sh1 ids.ShardID = "shard_1"
			sh2 ids.ShardID = "shard_2"
		)
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		base := newFakeShards(t)
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, sh1, sh2}}
		relSh1 := make(chan struct{})
		relSh2 := make(chan struct{})
		close1 := sync.OnceFunc(func() { close(relSh1) })
		close2 := sync.OnceFunc(func() { close(relSh2) })
		defer close1()
		defer close2()
		var sh1Calls, sh2Calls atomic.Int32
		base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			switch shardID {
			case sh1:
				if sh1Calls.Add(1) == 1 {
					<-relSh1
				}
			case sh2:
				if sh2Calls.Add(1) == 1 {
					<-relSh2
				}
			}
			return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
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
		// Fail sh1 while sh2 is still running its commit: sh1 must not wake sh2
		// and defeat sh2's backoff when sh2 subsequently fails.
		close1()
		synctest.Wait()
		close2()
		synctest.Wait()
		if c1, c2 := sh1Calls.Load(), sh2Calls.Load(); c1 != 1 || c2 != 1 {
			t.Fatalf("commits immediately after overlapping transient failures = (sh1=%d, sh2=%d), want (1, 1)", c1, c2)
		}
	})
}

func TestAddCreditsDuringDispatchedStepDoesNotBypassBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		fs := newFakeShards(t)
		relCheck := make(chan struct{})
		closeCheck := sync.OnceFunc(func() { close(relCheck) })
		defer closeCheck()
		var diskFullCalls atomic.Int32
		var calls atomic.Int32
		fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok || shardID != fakeGlobalShard {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			calls.Add(1)
			return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
		}
		svc := New(Config{
			Shards:        fs,
			Executor:      ex,
			StopOnFailure: func(err error) { t.Errorf("stop: %v", err) },
			DiskFull: func() bool {
				// Call 1 runs inside AddCredits' dispatchLocked; call 2 runs in
				// stepShard before it acquires Service.mu.
				if diskFullCalls.Add(1) == 2 {
					<-relCheck
				}
				return false
			},
		})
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
		diskFullCalls.Store(0)
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		// Wait until stepShard is paused inside DiskFull, after the executor
		// cleared awake and before stepShard acquired Service.mu.
		synctest.Wait()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		closeCheck()
		synctest.Wait()
		if got := calls.Load(); got != 1 {
			t.Fatalf("commits after AddCredits during dispatched step = %d, want 1", got)
		}
	})
}

func TestMultiShardCommitOrderIsDeterministic(t *testing.T) {
	want := []ids.ShardID{"shard_1", "shard_2", "shard_3"}
	unsorted := []ids.ShardID{"shard_3", "shard_1", "shard_2"}
	for iter := range 30 {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			base := newFakeShards(t)
			ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, unsorted...)}
			var mu sync.Mutex
			var order []ids.ShardID
			var diskFullMode atomic.Bool
			diskFullMode.Store(true)
			base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				mu.Lock()
				order = append(order, shardID)
				mu.Unlock()
				if diskFullMode.Load() {
					return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "hold")
				}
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
			ex.RunUntilQuiet()
			// AddCredits wakes idle ready shards in shardsOrder.
			if err := wt.AddCredits(3); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			mu.Lock()
			gotWake := slices.Clone(order)
			order = nil
			mu.Unlock()
			if !slices.Equal(gotWake, want) {
				t.Fatalf("iter %d AddCredits wake order = %v, want %v", iter, gotWake, want)
			}
			// WakeAll wakes held shards in shardsOrder.
			diskFullMode.Store(false)
			svc.WakeAll()
			ex.RunUntilQuiet()
			mu.Lock()
			gotAll := slices.Clone(order)
			mu.Unlock()
			if !slices.Equal(gotAll, want) {
				t.Fatalf("iter %d WakeAll order = %v, want %v", iter, gotAll, want)
			}
		})
	}
}

func TestGiveWakesIdleReadyShardWhenCreditsRemain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sh1 ids.ShardID = "shard_1"
			sh2 ids.ShardID = "shard_2"
		)
		base := newFakeShards(t)
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, sh1, sh2}}
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		relSh1Call1 := make(chan struct{})
		relSh1Call2 := make(chan struct{})
		close1 := sync.OnceFunc(func() { close(relSh1Call1) })
		close2 := sync.OnceFunc(func() { close(relSh1Call2) })
		defer close1()
		defer close2()
		var sh1Calls, sh2Calls, sh1Call2Max atomic.Int32
		base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			deliverOp, ok := op.(commitrequest.ConsumerDeliver)
			if !ok {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			if shardID == sh2 {
				sh2Calls.Add(1)
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			switch sh1Calls.Add(1) {
			case 1:
				<-relSh1Call1
				return commitrequest.Answer{Kind: commitrequest.Committed, More: true}, nil
			case 2:
				sh1Call2Max.Store(int32(deliverOp.Max))
				<-relSh1Call2
				// Return a delivery whose event was deleted (pos 99 absent), so
				// give runs with zero decoded events and frees both reserved credits.
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        1,
					Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 99, Seq: 1, Receipt: "gone", EventID: [16]byte{9}}},
				}, nil
			default:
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
		synctest.Wait()
		if got := sh2Calls.Load(); got != 1 {
			t.Fatalf("initial sh2 commits = %d, want 1", got)
		}
		close1()
		synctest.Wait()
		if got := sh1Call2Max.Load(); got != 2 {
			t.Fatalf("sh1 call 2 max = %d, want 2", got)
		}
		// Mark sh2 ready while sh1 holds both credits so sh2 goes idle ready.
		svc.Ready(sh2, []ids.ObjectID{fakeTenCons})
		synctest.Wait()
		if got := sh2Calls.Load(); got != 1 {
			t.Fatalf("sh2 commits while sh1 held all credits = %d, want 1", got)
		}
		close2()
		synctest.Wait()
		if got := sh2Calls.Load(); got != 2 {
			t.Fatalf("sh2 commits after give released credits = %d, want 2", got)
		}
	})
}

func TestGiveReleasesReservationWhenNoWorkerHasCredits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeShards(t)
		fs.events[fakeStreamID] = map[uint64][]byte{
			1: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("ev1"), false),
			2: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("ev2"), false),
		}
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		relFirst := make(chan struct{})
		closeFirst := sync.OnceFunc(func() { close(relFirst) })
		defer closeFirst()
		var calls atomic.Int32
		fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok || shardID != fakeGlobalShard {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			switch calls.Add(1) {
			case 1:
				<-relFirst
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        1,
					Deliveries: []commitrequest.Delivery{{Stream: fakeStreamID, Pos: 1, Seq: 1, Receipt: "r1", EventID: [16]byte{1}}},
				}, nil
			case 2:
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        2,
					Deliveries: []commitrequest.Delivery{{Stream: fakeStreamID, Pos: 2, Seq: 2, Receipt: "r2", EventID: [16]byte{2}}},
				}, nil
			default:
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
		}
		svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		w1, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		if err := w1.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		w2, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()
		w1.Close()
		closeFirst()
		synctest.Wait()
		if err := w2.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := calls.Load(); got != 2 {
			t.Fatalf("commit calls after w2 AddCredits = %d, want 2 (reservation leaked)", got)
		}
		d, err := w2.Next(t.Context())
		if err != nil || d.Receipt != "r2" {
			t.Fatalf("w2.Next = (%+v, %v), want receipt r2", d, err)
		}
	})
}

func TestReadyDuringCommitKeepsShardReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := newFakeShards(t)
		ex := background.New(background.Options{Clock: clock.Real{}})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		relFirst := make(chan struct{})
		closeFirst := sync.OnceFunc(func() { close(relFirst) })
		defer closeFirst()
		var calls atomic.Int32
		fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok || shardID != fakeGlobalShard {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			if calls.Add(1) == 1 {
				<-relFirst
			}
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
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
		synctest.Wait()
		svc.Ready(fakeGlobalShard, []ids.ObjectID{fakeConsumerID})
		closeFirst()
		synctest.Wait()
		if got := calls.Load(); got != 2 {
			t.Fatalf("commit calls after mid-commit Ready = %d, want 2", got)
		}
	})
}

func TestDetachShardScopesByHasTenant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sh1 ids.ShardID = "shard_1"
			sh2 ids.ShardID = "shard_2"
		)
		base := newFakeShards(t)
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, sh1, sh2}}
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{Shards: ms, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		lost := dberr.New(reasons.LeaderUnavailable, "term ended")
		wc, err := svc.Subscribe(t.Context(), "c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wc.Close()
		wt1, err := svc.Subscribe(t.Context(), "tc", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wt1.Close()

		svc.DetachShard(sh1, lost)
		if !wt1.Closed() || !errors.Is(wt1.Err(), lost) {
			t.Fatalf("tenant wildcard after DetachShard(sh1): closed=%v err=%v, want closed with lost", wt1.Closed(), wt1.Err())
		}
		if wc.Closed() {
			t.Fatal("global-only worker was unexpectedly detached by DetachShard(sh1)")
		}

		wt2, err := svc.Subscribe(t.Context(), "tc", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer wt2.Close()
		svc.DetachShard(fakeGlobalShard, lost)
		if !wc.Closed() || !errors.Is(wc.Err(), lost) {
			t.Fatalf("global-only worker after DetachShard(global): closed=%v err=%v, want closed with lost", wc.Closed(), wc.Err())
		}
		if wt2.Closed() {
			t.Fatal("tenant wildcard worker was unexpectedly detached by DetachShard(global)")
		}
	})
}

func TestAddCreditsWakesIdleSubscription(t *testing.T) {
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
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        1,
					Deliveries: []commitrequest.Delivery{{Stream: fakeStreamID, Pos: 1, Seq: 1, Receipt: "r1", EventID: [16]byte{1}}},
				}, nil
			}
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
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
		// Let the attach wake finish with zero credits so the task goes idle.
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 0 {
			t.Fatalf("commits with zero credits = %d, want 0", got)
		}
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := calls.Load(); got != 1 {
			t.Fatalf("commits after AddCredits on idle subscription = %d, want 1", got)
		}
		d, err := w.Next(t.Context())
		if err != nil || d.Receipt != "r1" {
			t.Fatalf("Next = (%+v, %v), want receipt r1", d, err)
		}
	})
}

func TestMoreTrueContinuesWithoutReadySignal(t *testing.T) {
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
				return commitrequest.Answer{Kind: commitrequest.Committed, More: true}, nil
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
		if got := calls.Load(); got != 2 {
			t.Fatalf("commits with More=true = %d, want 2", got)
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

func TestBackoffClearsAtZeroCreditsSoLaterAddCreditsDelivers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			sh1 ids.ShardID = "shard_1"
			sh2 ids.ShardID = "shard_2"
		)
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		base := newFakeShards(t)
		payload, err := codec.EncodeEventColumns(base.columns[fakeTenStream], []types.Value{types.StringValue("a"), types.BytesValue("ev")})
		if err != nil {
			t.Fatal(err)
		}
		evRaw, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: [16]byte{3}, Payload: logentry.NewEventBytes(payload)})
		if err != nil {
			t.Fatal(err)
		}
		base.events[fakeTenStream] = map[uint64][]byte{1: evRaw}
		ms := &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, sh1, sh2}}
		var sh1Calls, sh2Calls atomic.Int32
		base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			if shardID == sh1 {
				if sh1Calls.Add(1) == 1 {
					return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
				}
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        2,
					Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 1, Seq: 2, Receipt: "r-sh1", EventID: [16]byte{3}}},
				}, nil
			}
			if sh2Calls.Add(1) == 1 {
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        1,
					Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 1, Seq: 1, Receipt: "r-sh2", EventID: [16]byte{3}}},
				}, nil
			}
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
		if err := wt.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if c1, c2 := sh1Calls.Load(), sh2Calls.Load(); c1 != 1 || c2 != 1 {
			t.Fatalf("initial commits = (sh1=%d, sh2=%d), want (1, 1)", c1, c2)
		}
		// Advance past sh1's backoff while credits == 0 so stepShard clears backoff.
		if _, err := clk.Advance(deliveryRetryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := sh1Calls.Load(); got != 1 {
			t.Fatalf("sh1 commits with zero credits = %d, want 1", got)
		}
		d1, err := wt.Next(t.Context())
		if err != nil || d1.Receipt != "r-sh2" {
			t.Fatalf("first Next = (%+v, %v), want receipt r-sh2", d1, err)
		}
		if err := wt.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := sh1Calls.Load(); got != 2 {
			t.Fatalf("sh1 commits after backoff expired at zero credits and AddCredits(1) = %d, want 2", got)
		}
		d2, err := wt.Next(t.Context())
		if err != nil || d2.Receipt != "r-sh1" {
			t.Fatalf("second Next = (%+v, %v), want receipt r-sh1", d2, err)
		}
	})
}

func TestRemoveRetiresShardsInDeterministicOrder(t *testing.T) {
	shards := []ids.ShardID{"shard_1", "shard_2", "shard_3", "shard_4", "shard_5", "shard_6"}
	siblings := []string{"t1", "t2", "t3", "t4", "t5", "t6"}
	var want []string
	for iter := range 60 {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			base := newFakeShards(t)
			ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, shards...)}
			var mu sync.Mutex
			var record bool
			var order []string
			base.commitFn = func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				deliverOp, ok := op.(commitrequest.ConsumerDeliver)
				if !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				mu.Lock()
				if record {
					tn, _ := deliverOp.Tenant.ID()
					order = append(order, tn)
				}
				mu.Unlock()
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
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
			if err := wt.AddCredits(uint64(len(shards))); err != nil {
				t.Fatal(err)
			}
			for _, tn := range siblings {
				ws, err := svc.Subscribe(t.Context(), "tc", fakeTenantKey(t, tn), 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
				if err != nil {
					t.Fatal(err)
				}
				defer ws.Close()
				if err := ws.AddCredits(1); err != nil {
					t.Fatal(err)
				}
			}
			ex.RunUntilQuiet()
			// Retiring wt removes its waiting shard tasks from the shared heap.
			wt.Close()
			mu.Lock()
			record = true
			mu.Unlock()
			if _, err := clk.Advance(deliveryRetryInterval); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			mu.Lock()
			got := slices.Clone(order)
			mu.Unlock()
			if len(got) != len(siblings) {
				t.Fatalf("iter %d sibling retry count = %d, want %d (%v)", iter, len(got), len(siblings), got)
			}
			if iter == 0 {
				want = got
			} else if !slices.Equal(got, want) {
				t.Fatalf("iter %d sibling commit order after remove = %v, want %v", iter, got, want)
			}
		})
	}
}

func TestDispatchedGuardPreventsAddCreditsBypassingBackoff(t *testing.T) {
	t.Run("dispatchLocked", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			fs := newFakeShards(t)
			relCheck := make(chan struct{})
			closeCheck := sync.OnceFunc(func() { close(relCheck) })
			defer closeCheck()
			var diskFullCalls, pauseAt atomic.Int32
			var calls atomic.Int32
			fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				if _, ok := op.(commitrequest.ConsumerDeliver); !ok || shardID != fakeGlobalShard {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				calls.Add(1)
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
			}
			svc := New(Config{
				Shards:        fs,
				Executor:      ex,
				StopOnFailure: func(err error) { t.Errorf("stop: %v", err) },
				DiskFull: func() bool {
					n := diskFullCalls.Add(1)
					if target := pauseAt.Load(); target > 0 && n == target {
						<-relCheck
					}
					return false
				},
			})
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
			synctest.Wait()
			diskFullCalls.Store(0)
			pauseAt.Store(2)
			if err := w.AddCredits(1); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			if err := w.AddCredits(1); err != nil {
				t.Fatal(err)
			}
			closeCheck()
			synctest.Wait()
			if got := calls.Load(); got != 1 {
				t.Fatalf("commits after overlapping AddCredits = %d, want 1", got)
			}
		})
	})

	t.Run("giveMore", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			fs := newFakeShards(t)
			fs.events[fakeStreamID] = map[uint64][]byte{
				1: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("ev"), false),
			}
			relCheck := make(chan struct{})
			closeCheck := sync.OnceFunc(func() { close(relCheck) })
			defer closeCheck()
			var diskFullCalls, pauseAt atomic.Int32
			var calls atomic.Int32
			fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				if _, ok := op.(commitrequest.ConsumerDeliver); !ok || shardID != fakeGlobalShard {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				if calls.Add(1) == 1 {
					diskFullCalls.Store(0)
					pauseAt.Store(2)
					return commitrequest.Answer{
						Kind:       commitrequest.Committed,
						LSN:        1,
						More:       true,
						Deliveries: []commitrequest.Delivery{{Stream: fakeStreamID, Pos: 1, Seq: 1, Receipt: "r1", EventID: [16]byte{1}}},
					}, nil
				}
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
			}
			svc := New(Config{
				Shards:        fs,
				Executor:      ex,
				StopOnFailure: func(err error) { t.Errorf("stop: %v", err) },
				DiskFull: func() bool {
					n := diskFullCalls.Add(1)
					if target := pauseAt.Load(); target > 0 && n == target {
						<-relCheck
					}
					return false
				},
			})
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
			synctest.Wait()
			if err := w.AddCredits(2); err != nil {
				t.Fatal(err)
			}
			// Wait until the More continuation step pauses inside DiskFull after give returned.
			synctest.Wait()
			if err := w.AddCredits(1); err != nil {
				t.Fatal(err)
			}
			closeCheck()
			synctest.Wait()
			if got := calls.Load(); got != 2 {
				t.Fatalf("commits after AddCredits during More continuation = %d, want 2", got)
			}
		})
	})

	t.Run("Ready", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			fs := newFakeShards(t)
			relCheck := make(chan struct{})
			closeCheck := sync.OnceFunc(func() { close(relCheck) })
			defer closeCheck()
			var diskFullCalls, pauseAt atomic.Int32
			var calls atomic.Int32
			fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				if _, ok := op.(commitrequest.ConsumerDeliver); !ok || shardID != fakeGlobalShard {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				if calls.Add(1) == 1 {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
			}
			svc := New(Config{
				Shards:        fs,
				Executor:      ex,
				StopOnFailure: func(err error) { t.Errorf("stop: %v", err) },
				DiskFull: func() bool {
					n := diskFullCalls.Add(1)
					if target := pauseAt.Load(); target > 0 && n == target {
						<-relCheck
					}
					return false
				},
			})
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
			// Clear initial readiness while keeping 1 credit available.
			synctest.Wait()
			diskFullCalls.Store(0)
			pauseAt.Store(2)
			svc.Ready(fakeGlobalShard, []ids.ObjectID{fakeConsumerID})
			synctest.Wait()
			if err := w.AddCredits(1); err != nil {
				t.Fatal(err)
			}
			closeCheck()
			synctest.Wait()
			if got := calls.Load(); got != 2 {
				t.Fatalf("commits after AddCredits during Ready step = %d, want 2", got)
			}
		})
	})
}

func TestReadyCommitOrderIsDeterministic(t *testing.T) {
	want := []string{"a", "b", "c"}
	subscribeOrder := []string{"c", "a", "b"}
	for iter := range 30 {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			fs := newFakeShards(t)
			var mu sync.Mutex
			var order []string
			fs.commitFn = func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				deliverOp, ok := op.(commitrequest.ConsumerDeliver)
				if !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				tn, _ := deliverOp.Tenant.ID()
				mu.Lock()
				order = append(order, tn)
				mu.Unlock()
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			svc := New(Config{Shards: fs, Executor: ex, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
			t.Cleanup(func() {
				if err := svc.Stop(); err != nil {
					t.Errorf("Stop: %v", err)
				}
			})
			for _, tn := range subscribeOrder {
				w, err := svc.Subscribe(t.Context(), "tc", fakeTenantKey(t, tn), 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()
				if err := w.AddCredits(1); err != nil {
					t.Fatal(err)
				}
			}
			// Clear initial readiness while leaving credits intact.
			ex.RunUntilQuiet()
			mu.Lock()
			order = nil
			mu.Unlock()
			svc.Ready(fakeTenantShard, []ids.ObjectID{fakeTenCons})
			ex.RunUntilQuiet()
			mu.Lock()
			got := slices.Clone(order)
			mu.Unlock()
			if !slices.Equal(got, want) {
				t.Fatalf("iter %d Ready commit order = %v, want %v", iter, got, want)
			}
		})
	}
}

func encodeTenantTestEvent(t *testing.T, cols []catalog.Column, tenantVal, payload string, idByte byte) []byte {
	t.Helper()
	payloadBytes, err := codec.EncodeEventColumns(cols, []types.Value{types.StringValue(tenantVal), types.BytesValue(payload)})
	if err != nil {
		t.Fatal(err)
	}
	evRaw, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: [16]byte{idByte}, Payload: logentry.NewEventBytes(payloadBytes)})
	if err != nil {
		t.Fatal(err)
	}
	return evRaw
}

func TestRoundRobinCreditAllocationAcrossShards(t *testing.T) {
	shards := []ids.ShardID{"shard_0", "shard_1", "shard_2", "shard_3", "shard_4", "shard_5", "shard_6", "shard_7"}

	t.Run("8 shards 3 populated with empty more walk", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			base := newFakeShards(t)
			base.events[fakeTenStream] = map[uint64][]byte{
				1: encodeTenantTestEvent(t, base.columns[fakeTenStream], "t", "ev", 1),
			}
			ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, shards...)}

			relSh6Walk := make(chan struct{})
			closeSh6Walk := sync.OnceFunc(func() { close(relSh6Walk) })
			defer closeSh6Walk()
			sh6Walking := make(chan struct{})
			var sh6WalkOnce sync.Once

			var mu sync.Mutex
			walked := map[ids.ShardID]bool{}
			remaining := map[ids.ShardID]int{"shard_2": 2, "shard_4": 2, "shard_6": 2}
			var seq atomic.Uint64
			base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				deliverOp, ok := op.(commitrequest.ConsumerDeliver)
				if !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				mu.Lock()
				rem := remaining[shardID]
				if rem > 0 && !walked[shardID] {
					walked[shardID] = true
					mu.Unlock()
					if shardID == "shard_6" {
						sh6WalkOnce.Do(func() { close(sh6Walking) })
						<-relSh6Walk
					}
					return commitrequest.Answer{Kind: commitrequest.Committed, More: true}, nil
				}
				take := min(rem, deliverOp.Max)
				remaining[shardID] = rem - take
				hasMore := remaining[shardID] > 0
				mu.Unlock()
				if take == 0 {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				deliveries := make([]commitrequest.Delivery, 0, take)
				for range take {
					n := seq.Add(1)
					deliveries = append(deliveries, commitrequest.Delivery{
						Stream:  fakeTenStream,
						Pos:     1,
						Seq:     ids.StreamSeq(n),
						Receipt: string(shardID),
						EventID: [16]byte{byte(n)},
					})
				}
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        logentry.LSN(seq.Load()),
					More:       hasMore,
					Deliveries: deliveries,
				}, nil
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
			if err := wt.AddCredits(3); err != nil {
				t.Fatal(err)
			}
			// Hold shard_6 in its initial empty-More walk step until shard_2
			// and shard_4 have each delivered 1 event.
			<-sh6Walking
			d1, err := wt.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			d2, err := wt.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			closeSh6Walk()
			d3, err := wt.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			counts := map[string]int{}
			for _, d := range []Delivered{d1, d2, d3} {
				counts[d.Receipt]++
			}
			if counts["shard_2"] != 1 || counts["shard_4"] != 1 || counts["shard_6"] != 1 {
				t.Fatalf("delivered counts after empty-More walk = %v, want 1 each from shard_2, shard_4, shard_6", counts)
			}
		})
	})

	t.Run("consecutive empty more yields to delivered shards", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			two := []ids.ShardID{"shard_1", "shard_2"}
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			base := newFakeShards(t)
			base.events[fakeTenStream] = map[uint64][]byte{
				1: encodeTenantTestEvent(t, base.columns[fakeTenStream], "t", "ev", 1),
			}
			ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, two...)}
			relSh1 := make(chan struct{})
			closeSh1 := sync.OnceFunc(func() { close(relSh1) })
			defer closeSh1()
			sh1Entered := make(chan struct{})
			var sh1Once sync.Once
			var sh1Calls, sh2Calls atomic.Int32
			base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				if shardID == "shard_1" {
					if sh1Calls.Add(1) == 1 {
						sh1Once.Do(func() { close(sh1Entered) })
						<-relSh1
					}
					return commitrequest.Answer{Kind: commitrequest.Committed, More: true}, nil
				}
				n := sh2Calls.Add(1)
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        logentry.LSN(n),
					More:       true,
					Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 1, Seq: ids.StreamSeq(n), Receipt: "shard_2", EventID: [16]byte{byte(n)}}},
				}, nil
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
			d1, err := wt.Next(t.Context())
			if err != nil || d1.Receipt != "shard_2" {
				t.Fatalf("first delivery = (%+v, %v), want shard_2", d1, err)
			}
			// shard_1 returns empty More twice in a row; on the second consecutive
			// empty More it must yield to shard_2 instead of starving it.
			closeSh1()
			d2, err := wt.Next(t.Context())
			if err != nil || d2.Receipt != "shard_2" {
				t.Fatalf("second delivery after consecutive empty More = (%+v, %v), want shard_2", d2, err)
			}
		})
	})

	t.Run("8 shards 3 populated fast shard gated", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			base := newFakeShards(t)
			base.events[fakeTenStream] = map[uint64][]byte{
				1: encodeTenantTestEvent(t, base.columns[fakeTenStream], "t", "ev", 1),
			}
			ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, shards...)}

			rel0 := make(chan struct{})
			rel1 := make(chan struct{})
			close0 := sync.OnceFunc(func() { close(rel0) })
			close1 := sync.OnceFunc(func() { close(rel1) })
			defer close0()
			defer close1()

			var mu sync.Mutex
			remaining := map[ids.ShardID]int{"shard_2": 2, "shard_5": 2, "shard_7": 2}
			var seq atomic.Uint64
			base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				deliverOp, ok := op.(commitrequest.ConsumerDeliver)
				if !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				switch shardID {
				case "shard_0":
					<-rel0
				case "shard_1":
					<-rel1
				}
				mu.Lock()
				rem := remaining[shardID]
				take := min(rem, deliverOp.Max)
				remaining[shardID] = rem - take
				hasMore := remaining[shardID] > 0
				mu.Unlock()
				if take == 0 {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				deliveries := make([]commitrequest.Delivery, 0, take)
				for range take {
					n := seq.Add(1)
					deliveries = append(deliveries, commitrequest.Delivery{
						Stream:  fakeTenStream,
						Pos:     1,
						Seq:     ids.StreamSeq(n),
						Receipt: string(shardID),
						EventID: [16]byte{byte(n)},
					})
				}
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        logentry.LSN(seq.Load()),
					More:       hasMore,
					Deliveries: deliveries,
				}, nil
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
			if err := wt.AddCredits(3); err != nil {
				t.Fatal(err)
			}
			// shard_2 completes its first delivery (with More: true) while
			// shard_0 and shard_1 are still blocked. It must go to the tail
			// behind shard_3..shard_7 instead of taking a second credit.
			d1, err := wt.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			close0()
			close1()
			d2, err := wt.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			d3, err := wt.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			counts := map[string]int{}
			for _, d := range []Delivered{d1, d2, d3} {
				counts[d.Receipt]++
			}
			if counts["shard_2"] != 1 || counts["shard_5"] != 1 || counts["shard_7"] != 1 {
				t.Fatalf("delivered counts = %v, want 1 each from shard_2, shard_5, shard_7", counts)
			}
		})
	})

	t.Run("8 shards 3 populated free mode", func(t *testing.T) {
		for iter := range 20 {
			synctest.Test(t, func(t *testing.T) {
				clk := clock.NewVirtual(clock.Real{})
				ex := background.New(background.Options{Clock: clk})
				t.Cleanup(func() {
					if err := ex.Close(); err != nil {
						t.Errorf("ex.Close: %v", err)
					}
				})
				base := newFakeShards(t)
				base.events[fakeTenStream] = map[uint64][]byte{
					1: encodeTenantTestEvent(t, base.columns[fakeTenStream], "t", "ev", 1),
				}
				ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, shards...)}
				var mu sync.Mutex
				remaining := map[ids.ShardID]int{"shard_0": 2, "shard_1": 2, "shard_2": 2}
				var seq atomic.Uint64
				base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
					deliverOp, ok := op.(commitrequest.ConsumerDeliver)
					if !ok {
						return commitrequest.Answer{Kind: commitrequest.Committed}, nil
					}
					mu.Lock()
					rem := remaining[shardID]
					take := min(rem, deliverOp.Max)
					remaining[shardID] = rem - take
					hasMore := remaining[shardID] > 0
					mu.Unlock()
					if take == 0 {
						return commitrequest.Answer{Kind: commitrequest.Committed}, nil
					}
					deliveries := make([]commitrequest.Delivery, 0, take)
					for range take {
						n := seq.Add(1)
						deliveries = append(deliveries, commitrequest.Delivery{
							Stream:  fakeTenStream,
							Pos:     1,
							Seq:     ids.StreamSeq(n),
							Receipt: string(shardID),
							EventID: [16]byte{byte(n)},
						})
					}
					return commitrequest.Answer{
						Kind:       commitrequest.Committed,
						LSN:        logentry.LSN(seq.Load()),
						More:       hasMore,
						Deliveries: deliveries,
					}, nil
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
				if err := wt.AddCredits(3); err != nil {
					t.Fatal(err)
				}
				counts := map[string]int{}
				for range 3 {
					d, err := wt.Next(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					counts[d.Receipt]++
				}
				if counts["shard_0"] != 1 || counts["shard_1"] != 1 || counts["shard_2"] != 1 {
					t.Fatalf("iter %d delivered counts = %v, want 1 each from shard_0, shard_1, shard_2", iter, counts)
				}
			})
		}
	})

	t.Run("sequential single credit rotates shards", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			three := []ids.ShardID{"shard_1", "shard_2", "shard_3"}
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			base := newFakeShards(t)
			base.events[fakeTenStream] = map[uint64][]byte{
				1: encodeTenantTestEvent(t, base.columns[fakeTenStream], "t", "ev", 1),
			}
			ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, three...)}
			var mu sync.Mutex
			remaining := map[ids.ShardID]int{"shard_1": 2, "shard_2": 2, "shard_3": 2}
			var seq atomic.Uint64
			base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				deliverOp, ok := op.(commitrequest.ConsumerDeliver)
				if !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				mu.Lock()
				rem := remaining[shardID]
				take := min(rem, deliverOp.Max)
				remaining[shardID] = rem - take
				hasMore := remaining[shardID] > 0
				mu.Unlock()
				if take == 0 {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				n := seq.Add(1)
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        logentry.LSN(n),
					More:       hasMore,
					Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 1, Seq: ids.StreamSeq(n), Receipt: string(shardID), EventID: [16]byte{byte(n)}}},
				}, nil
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
			var got []string
			for range 3 {
				if err := wt.AddCredits(1); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				d, err := wt.Next(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, d.Receipt)
			}
			want := []string{"shard_1", "shard_2", "shard_3"}
			if !slices.Equal(got, want) {
				t.Fatalf("sequential single-credit receipts = %v, want %v", got, want)
			}
		})
	})

	t.Run("slow shard does not block other shard with reserved credits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			two := []ids.ShardID{"shard_1", "shard_2"}
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			base := newFakeShards(t)
			base.events[fakeTenStream] = map[uint64][]byte{
				1: encodeTenantTestEvent(t, base.columns[fakeTenStream], "t", "ev", 1),
			}
			ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, two...)}
			relSh1 := make(chan struct{})
			closeSh1 := sync.OnceFunc(func() { close(relSh1) })
			defer closeSh1()
			sh1Entered := make(chan struct{})
			var sh1Once sync.Once
			base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				if _, ok := op.(commitrequest.ConsumerDeliver); !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				if shardID == "shard_1" {
					sh1Once.Do(func() { close(sh1Entered) })
					<-relSh1
					return commitrequest.Answer{
						Kind:       commitrequest.Committed,
						LSN:        2,
						Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 1, Seq: 2, Receipt: "shard_1", EventID: [16]byte{2}}},
					}, nil
				}
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        1,
					Deliveries: []commitrequest.Delivery{{Stream: fakeTenStream, Pos: 1, Seq: 1, Receipt: "shard_2", EventID: [16]byte{1}}},
				}, nil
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
			d1, err := wt.Next(t.Context())
			if err != nil || d1.Receipt != "shard_2" {
				t.Fatalf("first delivery while shard_1 blocked = (%+v, %v), want shard_2", d1, err)
			}
			closeSh1()
			d2, err := wt.Next(t.Context())
			if err != nil || d2.Receipt != "shard_1" {
				t.Fatalf("second delivery after shard_1 unblocked = (%+v, %v), want shard_1", d2, err)
			}
		})
	})
}

func TestReadyDuringFailingTransientCommitRetriesOnceImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		fs := newFakeShards(t)
		relFirst := make(chan struct{})
		closeFirst := sync.OnceFunc(func() { close(relFirst) })
		defer closeFirst()
		var calls atomic.Int32
		fs.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); !ok || shardID != fakeGlobalShard {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			if calls.Add(1) == 1 {
				<-relFirst
			}
			return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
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
		synctest.Wait()
		svc.Ready(fakeGlobalShard, []ids.ObjectID{fakeConsumerID})
		closeFirst()
		synctest.Wait()
		// The mid-commit Ready triggers one immediate retry; that retry fails
		// without a new Ready and must then enter backoff.
		if got := calls.Load(); got != 2 {
			t.Fatalf("commits immediately after Ready during failing commit = %d, want 2", got)
		}
		// In free mode, Next{After} uses the monotonic clock (virtualized by synctest).
		<-clock.NewTimer(clock.Real{}, deliveryRetryInterval-time.Millisecond).C()
		synctest.Wait()
		if got := calls.Load(); got != 2 {
			t.Fatalf("commits before backoff elapsed after retry = %d, want 2", got)
		}
		<-clock.NewTimer(clock.Real{}, time.Millisecond).C()
		synctest.Wait()
		if got := calls.Load(); got != 3 {
			t.Fatalf("commits after backoff elapsed = %d, want 3", got)
		}
	})
}

func assertSubInvariants(t *testing.T, svc *Service) {
	t.Helper()
	svc.mu.Lock()
	defer svc.mu.Unlock()
	for _, sub := range svc.all() {
		var sumReserved uint64
		queuedCount := 0
		for _, sd := range sub.shardsOrder {
			if sd.ready {
				active := 0
				if sd.queued {
					active++
					queuedCount++
				}
				if sd.reserved > 0 {
					active++
					sumReserved += sd.reserved
				}
				if sd.backoff {
					active++
				}
				if active != 1 {
					t.Fatalf("shard %s ready=true has queued=%v reserved=%d backoff=%v, want exactly one active state", sd.id, sd.queued, sd.reserved, sd.backoff)
				}
			} else if sd.queued || sd.reserved > 0 || sd.backoff || sd.emptyMore {
				t.Fatalf("shard %s ready=false has queued=%v reserved=%d backoff=%v emptyMore=%v", sd.id, sd.queued, sd.reserved, sd.backoff, sd.emptyMore)
			}
			if sd.reserved > maxDeliverBatch {
				t.Fatalf("shard %s reserved=%d > maxDeliverBatch=%d", sd.id, sd.reserved, maxDeliverBatch)
			}
		}
		if sub.inFlightCredits != sumReserved {
			t.Fatalf("inFlightCredits=%d, sum(reserved)=%d", sub.inFlightCredits, sumReserved)
		}
		if got := sub.queuedLenLocked(); got != queuedCount {
			t.Fatalf("queuedLenLocked=%d, queuedCount=%d", got, queuedCount)
		}
		inQueue := make(map[ids.ShardID]bool, queuedCount)
		for _, q := range []struct {
			name string
			q    shardQueue
		}{
			{"readyQueue", sub.readyQueue},
			{"deliveredQueue", sub.deliveredQueue},
		} {
			if len(q.q.buf) != len(sub.shardsOrder) {
				t.Fatalf("len(%s.buf)=%d, len(shardsOrder)=%d", q.name, len(q.q.buf), len(sub.shardsOrder))
			}
			for i, sd := range q.q.buf {
				dist := (i - q.q.head + len(q.q.buf)) % len(q.q.buf)
				if dist < q.q.len {
					if sd == nil || !sd.queued {
						t.Fatalf("occupied %s slot %d has %v", q.name, i, sd)
					}
					if inQueue[sd.id] {
						t.Fatalf("duplicate shard %s across readyQueue/deliveredQueue", sd.id)
					}
					inQueue[sd.id] = true
				} else if sd != nil {
					t.Fatalf("unused %s slot %d retains pointer %s", q.name, i, sd.id)
				}
			}
		}
	}
}

func TestRoundRobinStateMachineModel(t *testing.T) {
	for seed := range uint64(600) {
		rng := rand.New(rand.NewPCG(seed, 0))
		numShards := 2 + rng.IntN(7)
		shards := make([]ids.ShardID, numShards)
		for i := range numShards {
			shards[i] = ids.ShardID(fmt.Sprintf("shard_%d", i))
		}
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			ex := background.New(background.Options{Clock: clk, Stepped: true})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Errorf("ex.Close: %v", err)
				}
			})
			base := newFakeShards(t)
			base.events[fakeTenStream] = map[uint64][]byte{
				1: encodeTenantTestEvent(t, base.columns[fakeTenStream], "t", "ev", 1),
			}
			ms := &multiTenantShards{fakeShards: base, dataShards: append([]ids.ShardID{fakeGlobalShard}, shards...)}
			var full atomic.Bool
			var failMode atomic.Bool
			var mu sync.Mutex
			remaining := make(map[ids.ShardID]int, numShards)
			for _, sh := range shards {
				remaining[sh] = rng.IntN(4)
			}
			var seq atomic.Uint64
			base.commitFn = func(_ context.Context, shardID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
				deliverOp, ok := op.(commitrequest.ConsumerDeliver)
				if !ok {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				}
				if full.Load() {
					return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "full")
				}
				if failMode.Load() {
					switch rng.IntN(3) {
					case 0:
						return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
					case 1:
						return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "mid-flight")
					}
				}
				mu.Lock()
				rem := remaining[shardID]
				take := min(rem, deliverOp.Max)
				remaining[shardID] = rem - take
				hasMore := remaining[shardID] > 0
				mu.Unlock()
				if take == 0 {
					return commitrequest.Answer{Kind: commitrequest.Committed, More: failMode.Load() && rng.IntN(4) == 0}, nil
				}
				deliveries := make([]commitrequest.Delivery, 0, take)
				for range take {
					n := seq.Add(1)
					pos := uint64(1)
					if failMode.Load() && rng.IntN(5) == 0 {
						pos = 99 // deleted event path
					}
					deliveries = append(deliveries, commitrequest.Delivery{
						Stream:  fakeTenStream,
						Pos:     pos,
						Seq:     ids.StreamSeq(n),
						Receipt: string(shardID),
						EventID: [16]byte{byte(n)},
					})
				}
				return commitrequest.Answer{
					Kind:       commitrequest.Committed,
					LSN:        logentry.LSN(seq.Load()),
					More:       hasMore,
					Deliveries: deliveries,
				}, nil
			}
			svc := New(Config{
				Shards:        ms,
				Executor:      ex,
				StopOnFailure: func(err error) { t.Errorf("stop: %v", err) },
				DiskFull:      full.Load,
			})
			t.Cleanup(func() {
				if err := svc.Stop(); err != nil {
					t.Errorf("Stop: %v", err)
				}
			})
			var workers []*Worker
			addWorker := func() {
				w, err := svc.Subscribe(t.Context(), "tc", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
				if err != nil {
					t.Fatal(err)
				}
				workers = append(workers, w)
			}
			addWorker()
			failMode.Store(true)
			for range 25 {
				switch rng.IntN(7) {
				case 0:
					if len(workers) > 0 {
						w := workers[rng.IntN(len(workers))]
						if err := w.AddCredits(uint64(1 + rng.IntN(5))); err != nil {
							t.Fatal(err)
						}
					}
				case 1:
					svc.Ready(shards[rng.IntN(numShards)], []ids.ObjectID{fakeTenCons})
				case 2:
					full.Store(rng.IntN(3) == 0)
					if !full.Load() {
						svc.WakeAll()
					}
				case 3:
					if _, err := clk.Advance(deliveryRetryInterval); err != nil {
						t.Fatal(err)
					}
				case 4:
					if len(workers) < 3 {
						addWorker()
					} else {
						idx := rng.IntN(len(workers))
						workers[idx].Close()
						workers = slices.Delete(workers, idx, idx+1)
						if len(workers) == 0 {
							addWorker()
						}
					}
				case 5:
					ex.Step()
				case 6:
					ex.RunUntilQuiet()
				}
				assertSubInvariants(t, svc)
			}
			// Drain phase: clear faults, add enough credits, and verify all
			// remaining events drain with zero leaked reservations or stuck shards.
			full.Store(false)
			failMode.Store(false)
			svc.WakeAll()
			if _, err := clk.Advance(deliveryRetryInterval); err != nil {
				t.Fatal(err)
			}
			for _, sh := range shards {
				svc.Ready(sh, []ids.ObjectID{fakeTenCons})
			}
			var totalRem uint64
			mu.Lock()
			for _, r := range remaining {
				totalRem += uint64(r)
			}
			mu.Unlock()
			if err := workers[0].AddCredits(totalRem + uint64(numShards)); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			assertSubInvariants(t, svc)
			mu.Lock()
			for sh, r := range remaining {
				if r != 0 {
					t.Fatalf("seed %d shard %s has %d undelivered events after drain", seed, sh, r)
				}
			}
			mu.Unlock()
			svc.mu.Lock()
			for _, sub := range svc.all() {
				if sub.inFlightCredits != 0 {
					t.Fatalf("seed %d inFlightCredits=%d after drain, want 0", seed, sub.inFlightCredits)
				}
				for _, sd := range sub.shardsOrder {
					if sd.backoff || sd.queued || sd.reserved != 0 {
						t.Fatalf("seed %d shard %s stuck after drain: queued=%v reserved=%d backoff=%v", seed, sd.id, sd.queued, sd.reserved, sd.backoff)
					}
				}
			}
			svc.mu.Unlock()
			for _, w := range workers {
				w.Close()
			}
		})
	}
}

func deliveredAnswer(receipt string) commitrequest.Answer {
	return commitrequest.Answer{
		Kind:       commitrequest.Committed,
		LSN:        1,
		Deliveries: []commitrequest.Delivery{{Stream: fakeStreamID, Pos: 1, Seq: 1, Receipt: receipt, EventID: [16]byte{1}}},
	}
}

func newDeliverTest(t *testing.T, stepped bool, full func() bool, commit func(max int) (commitrequest.Answer, error)) (*background.Executor, *Service) {
	t.Helper()
	fs := newFakeShards(t)
	fs.events[fakeStreamID] = map[uint64][]byte{1: encodeTestEvent(t, fs.columns[fakeStreamID], []byte("ev"), false)}
	fs.commitFn = func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
		if d, ok := op.(commitrequest.ConsumerDeliver); ok {
			return commit(d.Max)
		}
		return commitrequest.Answer{Kind: commitrequest.Committed}, nil
	}
	ex := background.New(background.Options{Clock: clock.NewVirtual(clock.Real{}), Stepped: stepped})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Errorf("ex.Close: %v", err)
		}
	})
	svc := New(Config{Shards: fs, Executor: ex, DiskFull: full, StopOnFailure: func(err error) { t.Errorf("stop: %v", err) }})
	t.Cleanup(func() {
		if err := svc.Stop(); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	return ex, svc
}

func subscribeTestWorker(t *testing.T, svc *Service, name string) *Worker {
	t.Helper()
	w, err := svc.Subscribe(t.Context(), name, tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestRecoverDuringRejectedCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var full atomic.Bool
		var calls atomic.Int32
		rel := make(chan struct{})
		closeRel := sync.OnceFunc(func() { close(rel) })
		defer closeRel()
		_, svc := newDeliverTest(t, false, full.Load, func(int) (commitrequest.Answer, error) {
			switch calls.Add(1) {
			case 1:
				full.Store(true)
				<-rel
				return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "full")
			case 2:
				return deliveredAnswer("r1"), nil
			default:
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
		})
		w := subscribeTestWorker(t, svc, "c")
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// Recover and run WakeAll while Commit is still returning DISK_FULL.
		full.Store(false)
		svc.WakeAll()
		closeRel()
		synctest.Wait()
		<-clock.NewTimer(clock.Real{}, time.Hour).C()
		synctest.Wait()
		if got := w.Queued(); got != 1 {
			t.Fatalf("1h after recovery calls=%d queued=%d, want queued=1", calls.Load(), got)
		}
	})
}

func TestRecoverBetweenFullReadAndLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var state atomic.Int32
		var svc *Service
		var calls atomic.Int32
		full := func() bool {
			// Match only stepShard's unlocked diskFull() read, then simulate
			// recovery and WakeAll completing before stepShard locks s.mu.
			if state.Load() == 1 && svc.mu.TryLock() {
				svc.mu.Unlock()
				state.Store(0)
				svc.WakeAll()
				return true
			}
			return false
		}
		ex, s := newDeliverTest(t, true, full, func(int) (commitrequest.Answer, error) {
			if calls.Add(1) == 1 {
				return deliveredAnswer("r1"), nil
			}
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
		})
		svc = s
		w := subscribeTestWorker(t, svc, "c")
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		state.Store(1)
		ex.RunUntilQuiet()
		if got := w.Queued(); got != 1 {
			t.Fatalf("calls=%d queued=%d, want queued=1", calls.Load(), got)
		}
	})
}

func TestCloseBetweenDispatchAndStep(t *testing.T) {
	t.Run("full close to zero credits", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var maxes []int
			ex, svc := newDeliverTest(t, true, nil, func(m int) (commitrequest.Answer, error) {
				maxes = append(maxes, m)
				if len(maxes) == 1 {
					return deliveredAnswer("r1"), nil
				}
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			})
			w1, w2 := subscribeTestWorker(t, svc, "c"), subscribeTestWorker(t, svc, "c")
			defer w2.Close()
			ex.RunUntilQuiet()
			if err := w1.AddCredits(5); err != nil {
				t.Fatal(err)
			}
			w1.Close()
			ex.RunUntilQuiet()
			if len(maxes) != 0 {
				t.Fatalf("committed ConsumerDeliver %v with 0 credits, want none", maxes)
			}
			assertSubInvariants(t, svc)
			// The shard must stay ready so a later credit delivers.
			if err := w2.AddCredits(1); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
			if !slices.Equal(maxes, []int{1}) || w2.Queued() != 1 {
				t.Fatalf("after w2.AddCredits(1): maxes=%v queued=%d, want [1] and 1", maxes, w2.Queued())
			}
		})
	})

	t.Run("partial trim", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var full atomic.Bool
			full.Store(true)
			var maxes []int
			ex, svc := newDeliverTest(t, true, full.Load, func(m int) (commitrequest.Answer, error) {
				maxes = append(maxes, m)
				if len(maxes) == 1 {
					return deliveredAnswer("r1"), nil
				}
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			})
			w1, w2 := subscribeTestWorker(t, svc, "c"), subscribeTestWorker(t, svc, "c")
			defer w2.Close()
			ex.RunUntilQuiet()
			if err := w1.AddCredits(3); err != nil {
				t.Fatal(err)
			}
			if err := w2.AddCredits(2); err != nil {
				t.Fatal(err)
			}
			// Reserve all 5 credits in one dispatch, then close w1 before stepShard runs.
			full.Store(false)
			svc.WakeAll()
			w1.Close()
			ex.RunUntilQuiet()
			if !slices.Equal(maxes, []int{2}) || w2.Queued() != 1 {
				t.Fatalf("after w1.Close() with w2=2 credits: maxes=%v queued=%d, want [2] and 1", maxes, w2.Queued())
			}
			assertSubInvariants(t, svc)
		})
	})
}

func TestWakeInBackoff(t *testing.T) {
	for _, how := range []string{"Ready", "WakeAll", "attach"} {
		t.Run(how, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := 0
				ex, svc := newDeliverTest(t, true, nil, func(int) (commitrequest.Answer, error) {
					n++
					return commitrequest.Answer{}, dberr.New(reasons.LeaderUnavailable, "transient")
				})
				w := subscribeTestWorker(t, svc, "c")
				defer w.Close()
				if err := w.AddCredits(1); err != nil {
					t.Fatal(err)
				}
				ex.RunUntilQuiet()
				if n != 1 {
					t.Fatalf("initial commits=%d, want 1", n)
				}
				switch how {
				case "Ready":
					svc.Ready(fakeGlobalShard, []ids.ObjectID{fakeConsumerID})
				case "WakeAll":
					svc.WakeAll()
				case "attach":
					w2 := subscribeTestWorker(t, svc, "c")
					defer w2.Close()
				}
				ex.RunUntilQuiet()
				if n != 2 {
					t.Fatalf("commits after %s in backoff=%d, want 2", how, n)
				}
			})
		})
	}
}

func TestShareCountsDelivered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := newFakeShards(t)
		base.events[fakeTenStream] = map[uint64][]byte{1: encodeTenantTestEvent(t, base.columns[fakeTenStream], "t", "ev", 1)}
		rem := map[ids.ShardID]int{"s0": 50, "s1": 50, "s2": 50}
		maxes := map[ids.ShardID]int{}
		base.commitFn = func(_ context.Context, sh ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			d, ok := op.(commitrequest.ConsumerDeliver)
			if !ok {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			}
			maxes[sh] = max(maxes[sh], d.Max)
			k := min(rem[sh], d.Max)
			rem[sh] -= k
			a := commitrequest.Answer{Kind: commitrequest.Committed, LSN: 1, More: rem[sh] > 0}
			for range k {
				a.Deliveries = append(a.Deliveries, commitrequest.Delivery{Stream: fakeTenStream, Pos: 1, Seq: 1, EventID: [16]byte{1}})
			}
			return a, nil
		}
		ex := background.New(background.Options{Clock: clock.NewVirtual(clock.Real{}), Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Errorf("ex.Close: %v", err)
			}
		})
		svc := New(Config{
			Shards:        &multiTenantShards{fakeShards: base, dataShards: []ids.ShardID{fakeGlobalShard, "s0", "s1", "s2", "s3"}},
			Executor:      ex,
			StopOnFailure: func(err error) { t.Errorf("stop: %v", err) },
		})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		w := subscribeTestWorker(t, svc, "tc")
		defer w.Close()
		if err := w.AddCredits(4); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		// s0, s1, and s2 are now in deliveredQueue while s3 becomes newly ready in readyQueue.
		rem["s3"] = 50
		svc.Ready("s3", []ids.ObjectID{fakeTenCons})
		clear(maxes)
		if err := w.AddCredits(8); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		for _, sh := range []ids.ShardID{"s0", "s1", "s2", "s3"} {
			if maxes[sh] != 2 {
				t.Fatalf("maxes=%v rem=%v, want max 2 on each shard", maxes, rem)
			}
		}
	})
}
