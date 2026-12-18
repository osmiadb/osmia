package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
)

var (
	gateShop     = keyspace.ForTenant(5, "shop-1")
	gateCustomer = keyspace.ForTenant(6, "customer-1")
	gateOther    = keyspace.ForTenant(6, "customer-2")
)

// A stop of a sender or of a receiver holds the sends of its groups alone,
// and the sends start again when its last stop is released.
func TestAStopOfTheOutboxHoldsTheSendsOfItsPartyAlone(t *testing.T) {
	gt := newOutboxSendGate(nil)
	toCustomer := outboxkey.OutboxGroup{Src: gateShop, Dst: gateCustomer, Target: 1}
	toOther := outboxkey.OutboxGroup{Src: gateShop, Dst: gateOther, Target: 1}
	fromGlobal := outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: gateCustomer, Target: 2}
	toGlobal := outboxkey.OutboxGroup{Src: gateShop, Dst: keyspace.NoTenant(), Target: 3}
	sends := func() []bool {
		var got []bool
		for _, g := range []outboxkey.OutboxGroup{toCustomer, toOther, fromGlobal, toGlobal} {
			end, ok := gt.begin(g)
			if ok {
				end()
			}
			got = append(got, ok)
		}
		return got
	}
	check := func(what string, want ...bool) {
		t.Helper()
		got := sends()
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: the groups to customer-1, to customer-2, from the Global Shard, and to a global target send %v, want %v", what, got, want)
			}
		}
	}
	check("with no stop", true, true, true, true)

	releaseDst, err := gt.stopDest(t.Context(), gateCustomer)
	if err != nil {
		t.Fatal(err)
	}
	check("with customer-1 stopped as a receiver", false, true, false, true)
	releaseAgain, err := gt.stopDest(t.Context(), gateCustomer)
	if err != nil {
		t.Fatal(err)
	}
	releaseDst()
	releaseDst()
	check("with a second stop of customer-1 held", false, true, false, true)
	releaseAgain()
	check("with the stops of customer-1 released", true, true, true, true)

	releaseSrc, err := gt.stopSource(t.Context(), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	check("with the Global Shard stopped as a sender", true, true, false, true)
	releaseSrc()
	releaseSrc, err = gt.stopSource(t.Context(), gateShop)
	if err != nil {
		t.Fatal(err)
	}
	check("with shop-1 stopped as a sender", false, false, true, false)
	releaseSrc()
	check("with every stop released", true, true, true, true)
}

// A stop waits until the sends of its party in flight have ended, and a stop
// whose context ends first stops nothing.
func TestAStopOfTheOutboxWaitsForTheSendsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gt := newOutboxSendGate(nil)
		g := outboxkey.OutboxGroup{Src: gateShop, Dst: gateCustomer, Target: 1}
		end, ok := gt.begin(g)
		if !ok {
			t.Fatal("a send began with no stop, and the gate refused it")
		}
		other, ok := gt.begin(outboxkey.OutboxGroup{Src: gateShop, Dst: gateOther, Target: 1})
		if !ok {
			t.Fatal("a second send began with no stop, and the gate refused it")
		}
		other()

		stopped := make(chan func())
		go func() {
			release, err := gt.stopDest(context.Background(), gateCustomer)
			if err != nil {
				t.Error(err)
			}
			stopped <- release
		}()
		synctest.Wait()
		if _, ok := gt.begin(g); ok {
			t.Fatal("a send to a receiver that a stop waits for began")
		}
		if release, err := gt.stopDest(context.Background(), gateOther); err != nil {
			t.Fatal(err)
		} else {
			release()
		}
		end()
		end()
		release := <-stopped
		release()

		end, ok = gt.begin(g)
		if !ok {
			t.Fatal("a send did not begin after the stop was released")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if release, err := gt.stopSource(ctx, gateShop); !errors.Is(err, context.Canceled) || release != nil {
			t.Fatalf("a stop whose context ended before the send = %v, want the error of the context and no release", err)
		}
		end2, ok := gt.begin(outboxkey.OutboxGroup{Src: gateShop, Dst: keyspace.NoTenant(), Target: 3})
		if !ok {
			t.Fatal("a stop whose context ended still holds the sends of its sender")
		}
		end2()
		end()
	})
}

// The generation of the groups moves at each invalidation.
func TestAnInvalidationOfTheOutboxMovesTheGeneration(t *testing.T) {
	gt := newOutboxSendGate(nil)
	read := gt.generation()
	if gt.generation() != read {
		t.Fatal("the generation moved with no invalidation")
	}
	gt.invalidate()
	if gt.generation() == read {
		t.Fatal("the generation did not move at an invalidation")
	}
}

// The gate refuses a send of a group whose send is in flight, so that no two
// sends of one group overlap, and the end of the send in flight calls
// released once for the refused send. A send of another group of the same
// sender and receiver starts.
func TestTheGateRefusesASecondSendOfAGroup(t *testing.T) {
	released := 0
	gt := newOutboxSendGate(func() { released++ })
	g := outboxkey.OutboxGroup{Src: gateShop, Dst: gateCustomer, Target: 1}
	other := outboxkey.OutboxGroup{Src: gateShop, Dst: gateCustomer, Target: 2}
	end, ok := gt.begin(g)
	if !ok {
		t.Fatal("the gate refused the first send of the group")
	}
	if _, ok := gt.begin(g); ok {
		t.Fatal("the gate started a second send of a group whose send is in flight")
	}
	endOther, ok := gt.begin(other)
	if !ok {
		t.Fatal("the gate refused the send of another group of the same sender and receiver")
	}
	endOther()
	if released != 0 {
		t.Fatalf("the end of a send that refused nothing called released %d times", released)
	}
	end()
	end()
	if released != 1 {
		t.Fatalf("the end of the send that refused another called released %d times, want 1", released)
	}
	end, ok = gt.begin(g)
	if !ok {
		t.Fatal("the gate refused a send of the group after the send in flight ended")
	}
	end()
	if released != 1 {
		t.Fatalf("an end with no refused send called released, %d times in all", released)
	}
}
