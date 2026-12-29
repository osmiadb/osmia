package delivery

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestSubscriptionHoldAndResumeOnDiskFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var full atomic.Bool
		full.Store(true)
		var deliverCalls atomic.Int32
		var gotPolicy commitrequest.DiskFullPolicy
		sh := newFakeShards(t)
		sh.commitFn = func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, policy commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); ok {
				deliverCalls.Add(1)
				gotPolicy = policy
				if full.Load() {
					return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "disk full")
				}
			}
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
		}
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{
			Shards:        sh,
			Executor:      ex,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
			DiskFull:      full.Load,
		})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		w, err := svc.Subscribe(t.Context(), "public.c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if deliverCalls.Load() != 0 {
			t.Fatalf("deliver called %d times while DiskFull=true, want 0", deliverCalls.Load())
		}

		// Recovery wakes held subscriptions and sends DiskFullRejectClient.
		full.Store(false)
		svc.WakeAll()
		ex.RunUntilQuiet()
		if deliverCalls.Load() == 0 {
			t.Fatal("expected deliver call after WakeAll recovery")
		}
		if gotPolicy != commitrequest.DiskFullRejectClient {
			t.Fatalf("deliver DiskFullPolicy = %v, want DiskFullRejectClient", gotPolicy)
		}
	})
}

func TestSubscriptionKeepsReadyWhenDiskFillsBetweenCheckAndCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var full atomic.Bool
		var deliverCalls atomic.Int32
		var firstShard ids.ShardID
		var firstShardCalls atomic.Int32
		sh := newFakeShards(t)
		sh.commitFn = func(_ context.Context, shID ids.ShardID, op commitrequest.StreamOp, _ keyspace.Tenant, _ commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			if _, ok := op.(commitrequest.ConsumerDeliver); ok {
				n := deliverCalls.Add(1)
				if n == 1 {
					firstShard = shID
					firstShardCalls.Add(1)
					// Simulate disk filling strictly after step()'s s.diskFull()
					// check returned false, causing Commit to return DISK_FULL.
					full.Store(true)
					return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "disk full mid-flight")
				}
				if shID == firstShard {
					firstShardCalls.Add(1)
				}
			}
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
		}
		clk := clock.NewVirtual(clock.Real{})
		ex := backgroundtest.New(t, clk)
		svc := New(Config{
			Shards:        sh,
			Executor:      ex,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
			DiskFull:      full.Load,
		})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		w, err := svc.Subscribe(t.Context(), "public.c", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		if err := w.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := deliverCalls.Load(); got != 1 {
			t.Fatalf("deliverCalls after mid-flight DISK_FULL = %d, want 1", got)
		}

		// Mid-flight DISK_FULL must not arm a timed retry: advancing past
		// deliveryRetryInterval without WakeAll must leave the shard held.
		full.Store(false)
		if _, next := ex.Quiet(); !next.IsZero() {
			t.Fatalf("unexpected retry deadline %v after mid-flight DISK_FULL", next)
		}
		if _, err := clk.Advance(deliveryRetryInterval); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := deliverCalls.Load(); got != 1 {
			t.Fatalf("deliverCalls after advancing clock without WakeAll = %d, want 1", got)
		}

		// Recovery must wake the exact shard whose ready bit stayed true.
		svc.WakeAll()
		ex.RunUntilQuiet()
		if got := firstShardCalls.Load(); got != 2 {
			t.Fatalf("firstShard %q calls after recovery WakeAll = %d, want 2 (ready bit was dropped)", firstShard, got)
		}
	})
}

func TestExtendPassesAdmitClientPolicyAndEmitsScene(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var gotPolicy commitrequest.DiskFullPolicy
		sh := newFakeShards(t)
		sh.consStreams[fakeConsumerID] = fakeStreamID
		sh.commitFn = func(_ context.Context, _ ids.ShardID, _ commitrequest.StreamOp, _ keyspace.Tenant, policy commitrequest.DiskFullPolicy) (commitrequest.Answer, error) {
			gotPolicy = policy
			return commitrequest.Answer{Kind: commitrequest.Committed}, nil
		}
		ex := backgroundtest.New(t, clock.NewVirtual(clock.Real{}))
		svc := New(Config{
			Shards:        sh,
			Executor:      ex,
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
			DiskFull:      func() bool { return true },
		})
		t.Cleanup(func() {
			if err := svc.Stop(); err != nil {
				t.Errorf("Stop: %v", err)
			}
		})
		tok := streamkey.NewReceiptToken(123)
		rec, err := streamkey.EncodeReceipt(streamkey.Receipt{
			Kind:      streamkey.ReceiptDelivery,
			ObjectID:  fakeConsumerID,
			EventID:   [16]byte{9},
			SeekEpoch: 1,
			Token:     tok,
		})
		if err != nil {
			t.Fatal(err)
		}
		before := testport.SceneCount(testport.DiskFullReclaimAdmitted)
		if err := svc.Extend(t.Context(), Extension{Kind: DeliveryExtension, Target: "public.c", Receipt: rec}, 0, internalcap.MintLoopbackExtend()); err != nil {
			t.Fatalf("Extend while full: %v", err)
		}
		if gotPolicy != commitrequest.DiskFullAdmitClient {
			t.Fatalf("Extend DiskFullPolicy = %v, want DiskFullAdmitClient", gotPolicy)
		}
		if testport.Enabled && testport.SceneCount(testport.DiskFullReclaimAdmitted)-before != 1 {
			t.Fatalf("expected DiskFullReclaimAdmitted scene on Extend while full")
		}
	})
}
