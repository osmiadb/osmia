//go:build osmiatest

package node

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func assertPassNotSweepingBefore(t *testing.T, n *Node, ex *background.Executor, clk *clock.Virtual, at time.Time, got func() bool) {
	t.Helper()
	if d := at.Add(-time.Microsecond).Sub(clk.WallNow().Time()); d > 0 {
		advance(t, clk, d)
	}
	boundedQuiet(t, ex)
	if got() {
		t.Fatalf("event was redelivered before %s", at)
	}
	if n.streamUpkeep.TransitionsAfter(streamupkeep.SweepIntervalDuration()).Before(clk.MonoNow().Add(2 * time.Microsecond)) {
		t.Fatalf("last pass started at %v, so the sweep comes before %s", n.streamUpkeep.TransitionsStarted(), at)
	}
}

func assertDeliveredReceipt(t *testing.T, w *delivery.Worker, wantTenant keyspace.Tenant, wantID [16]byte) {
	t.Helper()
	if got, closed := queued(nil, w); got != 1 || closed {
		t.Fatalf("worker queued=%d closed=%v, want 1 and open", got, closed)
	}
	d, err := w.Next(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r, err := streamkey.DecodeReceipt(d.Receipt)
	if err != nil {
		t.Fatal(err)
	}
	if r.Tenant != wantTenant || r.EventID != wantID {
		t.Fatalf("redelivered (tenant=%v, event=%x), want (%v, %x)", r.Tenant, r.EventID, wantTenant, wantID)
	}
}

func receiptOf(t *testing.T, receipt string) streamkey.Receipt {
	t.Helper()
	r, err := streamkey.DecodeReceipt(receipt)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRedeliveryPassWakesForChainedWaitingEventsOfOneGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(fixedClock{t0.Add(13 * time.Second)})
		n, ex := steppedNode(t, clk)
		boundedQuiet(t, ex)

		def := testStream()
		def.ID = createStream(t, n, "jobs", *def)
		c := consumerDef()
		c.AckWait = ids.DurationMicrosOf(time.Hour)
		c.MaxDeliver = 5
		c.MaxDefer = 5
		c.MaxInflightPerTenant = opt.None[uint64]()
		c.MaxInflight = opt.Some[uint64](3)
		id := uint64(createConsumer(t, n, "w", def, "jobs", c))
		emitEvents(t, n, def.ID, *def, "", 3)

		w, err := n.Delivery().Subscribe(t.Context(), "w", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Close)
		if err := w.AddCredits(3); err != nil {
			t.Fatal(err)
		}
		boundedQuiet(t, ex)

		ds := make([]delivery.Delivered, 3)
		rs := make([]streamkey.Receipt, 3)
		for i := range 3 {
			ds[i], err = w.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			rs[i] = receiptOf(t, ds[i].Receipt)
		}

		base := clk.WallNow().Time()
		steps := []struct {
			d      delivery.Delivered
			r      streamkey.Receipt
			action commitrequest.SettleAction
			delay  time.Duration
		}{
			{ds[0], rs[0], commitrequest.SettleNak, 7 * time.Second},
			{ds[1], rs[1], commitrequest.SettleDefer, 14 * time.Second},
			{ds[2], rs[2], commitrequest.SettleNak, 21 * time.Second},
		}
		for _, s := range steps {
			settleOn(t, n, n.global, def.ID, id, s.d.Receipt, s.action, s.delay)
		}
		if err := w.AddCredits(3); err != nil {
			t.Fatal(err)
		}
		boundedQuiet(t, ex)

		for _, s := range steps {
			at := base.Add(s.delay)
			assertPassNotSweepingBefore(t, n, ex, clk, at, func() bool {
				got, _ := queued(n, w)
				return got > 0
			})
			advance(t, clk, time.Microsecond)
			boundedQuiet(t, ex)
			assertDeliveredReceipt(t, w, keyspace.NoTenant(), s.r.EventID)
		}
	})
}

func TestRedeliveryPassWakesAcrossSameShardTenantsSharedConsume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(fixedClock{t0.Add(13 * time.Second)})
		n, ex := steppedNode(t, clk)
		boundedQuiet(t, ex)

		def := tenantStream()
		def.ID = createStream(t, n, "jobs", *def)
		c := consumerDef()
		c.AckWait = ids.DurationMicrosOf(time.Hour)
		c.MaxDeliver = 5
		id := uint64(createConsumer(t, n, "w", def, "jobs", c))

		a, b := sameShardTenants(t)
		sh := shardOf(n, a)
		emitEvents(t, n, def.ID, *def, a, 1)
		emitEvents(t, n, def.ID, *def, b, 1)

		w, err := n.Delivery().Subscribe(t.Context(), "w", tenant.Key{}, 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Close)
		if err := w.AddCredits(4); err != nil {
			t.Fatal(err)
		}
		boundedQuiet(t, ex)

		byTenant := map[string]delivery.Delivered{}
		for range 2 {
			d, err := w.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			r := receiptOf(t, d.Receipt)
			tid, ok := r.Tenant.ID()
			if !ok {
				t.Fatalf("expected tenant delivery, got %v", r.Tenant)
			}
			byTenant[tid] = d
		}
		dA, okA := byTenant[a]
		dB, okB := byTenant[b]
		if !okA || !okB {
			t.Fatalf("delivered tenants = %v, want %q and %q", byTenant, a, b)
		}
		rA := receiptOf(t, dA.Receipt)
		rB := receiptOf(t, dB.Receipt)

		base := clk.WallNow().Time()
		settleOn(t, n, sh, def.ID, id, dA.Receipt, commitrequest.SettleNak, 7*time.Second)
		settleOn(t, n, sh, def.ID, id, dB.Receipt, commitrequest.SettleNak, 14*time.Second)
		boundedQuiet(t, ex)

		for _, tc := range []struct {
			delay  time.Duration
			tenant keyspace.Tenant
			event  [16]byte
		}{
			{7 * time.Second, rA.Tenant, rA.EventID},
			{14 * time.Second, rB.Tenant, rB.EventID},
		} {
			at := base.Add(tc.delay)
			assertPassNotSweepingBefore(t, n, ex, clk, at, func() bool {
				got, _ := queued(n, w)
				return got > 0
			})
			advance(t, clk, time.Microsecond)
			boundedQuiet(t, ex)
			assertDeliveredReceipt(t, w, tc.tenant, tc.event)
		}
	})
}

func TestRedeliveryPassWakesAcrossSameShardTenantsWhenEarlierTenantDisconnects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(fixedClock{t0.Add(13 * time.Second)})
		n, ex := steppedNode(t, clk)
		boundedQuiet(t, ex)

		def := tenantStream()
		def.ID = createStream(t, n, "jobs", *def)
		c := consumerDef()
		c.AckWait = ids.DurationMicrosOf(time.Hour)
		c.MaxDeliver = 5
		id := uint64(createConsumer(t, n, "w", def, "jobs", c))

		a, b := sameShardTenants(t)
		sh := shardOf(n, a)
		emitEvents(t, n, def.ID, *def, a, 1)
		emitEvents(t, n, def.ID, *def, b, 1)

		wA, err := n.Delivery().Subscribe(t.Context(), "w", testTenant(t, a), 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		wB, err := n.Delivery().Subscribe(t.Context(), "w", testTenant(t, b), 0, internalcap.MintLoopbackConsume(), delivery.LoopbackBinding(func(error) {}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(wB.Close)
		if err := wA.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		if err := wB.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		boundedQuiet(t, ex)

		dA, err := wA.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		dB, err := wB.Next(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		rB := receiptOf(t, dB.Receipt)

		base := clk.WallNow().Time()
		settleOn(t, n, sh, def.ID, id, dA.Receipt, commitrequest.SettleNak, 7*time.Second)
		settleOn(t, n, sh, def.ID, id, dB.Receipt, commitrequest.SettleNak, 14*time.Second)
		wA.Close()
		if err := wB.AddCredits(1); err != nil {
			t.Fatal(err)
		}
		boundedQuiet(t, ex)

		at7 := base.Add(7 * time.Second)
		assertPassNotSweepingBefore(t, n, ex, clk, at7, func() bool {
			got, _ := queued(n, wB)
			return got > 0
		})
		advance(t, clk, time.Microsecond)
		boundedQuiet(t, ex)
		if got, _ := queued(n, wB); got != 0 {
			t.Fatalf("tenant B received %d deliveries at tenant A's deadline %s, want 0", got, at7)
		}

		at14 := base.Add(14 * time.Second)
		assertPassNotSweepingBefore(t, n, ex, clk, at14, func() bool {
			got, _ := queued(n, wB)
			return got > 0
		})
		advance(t, clk, time.Microsecond)
		boundedQuiet(t, ex)
		assertDeliveredReceipt(t, wB, rB.Tenant, rB.EventID)
	})
}
