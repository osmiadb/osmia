package slotgate

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func TestBeginEndLimitAndMetrics(t *testing.T) {
	counts := map[Kind]int{}
	g := New(func(kind Kind, n int) { counts[kind] = n })
	// On an empty gate, only the mode check can reject the invalid mode.
	_, invalid := g.BeginSlot(0)
	if e, ok := errors.AsType[*dberr.Error](invalid); !ok || e.Reason() != reasons.Internal {
		t.Fatalf("BeginSlot(0) = %v, want INTERNAL", invalid)
	}
	for range MaxInProgress {
		if err := g.Begin(KindBatch); err != nil {
			t.Fatal(err)
		}
	}
	err := g.Begin(KindQuery)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ServerBusy {
		t.Fatalf("Begin at MaxInProgress = %v, want SERVER_BUSY", err)
	}
	if _, err := g.BeginSlot(Counted); err == nil {
		t.Fatal("BeginSlot(Counted) at MaxInProgress must fail")
	}
	g.End(KindBatch)
	release, err := g.BeginSlot(Counted)
	if err != nil {
		t.Fatalf("BeginSlot(Counted) after End = %v", err)
	}
	if counts[KindBatch] != MaxInProgress-1 {
		t.Fatalf("counts[KindBatch] = %d, want %d", counts[KindBatch], MaxInProgress-1)
	}
	release()
	for range MaxInProgress - 1 {
		g.End(KindBatch)
	}
	if counts[KindBatch] != 0 {
		t.Fatalf("counts[KindBatch] = %d, want 0", counts[KindBatch])
	}
}

func TestBeginSlotBypassIgnoresLimitAndMetricsButHonorsDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		counts := map[Kind]int{}
		g := New(func(kind Kind, n int) {
			calls++
			counts[kind] = n
		})
		for range MaxInProgress - 1 {
			if err := g.Begin(KindBatch); err != nil {
				t.Fatal(err)
			}
		}
		callsBefore := calls
		release1, err := g.BeginSlot(Bypass)
		if err != nil {
			t.Fatalf("BeginSlot(Bypass) below MaxInProgress = %v", err)
		}
		if err := g.Begin(KindBatch); err != nil {
			t.Fatalf("Begin final counted slot while bypass active = %v", err)
		}
		if err := g.Begin(KindQuery); err == nil {
			t.Fatal("Begin at MaxInProgress must fail")
		}
		callsAtFull := calls
		release2, err := g.BeginSlot(Bypass)
		if err != nil {
			t.Fatalf("BeginSlot(Bypass) at MaxInProgress = %v", err)
		}
		if calls != callsAtFull || callsAtFull != callsBefore+1 {
			t.Fatalf("BeginSlot(Bypass) changed metrics callbacks: before=%d atFull=%d after=%d", callsBefore, callsAtFull, calls)
		}
		if counts[KindBatch] != MaxInProgress || counts[KindQuery] != 0 {
			t.Fatalf("counts = %v, want batch=%d query=0", counts, MaxInProgress)
		}
		release1()
		release2()
		for range MaxInProgress {
			g.End(KindBatch)
		}

		// With only a bypass slot active, WaitDrain blocks until release and
		// rejects subsequent BeginSlot(Bypass) calls with LEADER_UNAVAILABLE.
		releaseDrain, err := g.BeginSlot(Bypass)
		if err != nil {
			t.Fatalf("BeginSlot(Bypass) before drain = %v", err)
		}
		done := make(chan error, 1)
		go func() { done <- g.WaitDrain(t.Context()) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("WaitDrain returned while a bypass slot is active")
		}
		_, err = g.BeginSlot(Bypass)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable {
			t.Fatalf("BeginSlot(Bypass) while draining = %v, want LEADER_UNAVAILABLE", err)
		}
		releaseDrain()
		if err := <-done; err != nil {
			t.Fatalf("WaitDrain after release = %v, want nil", err)
		}
	})
}

func TestDrainRejectsNewAndWaitsForActive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := New(func(Kind, int) {})
		if err := g.Begin(KindInteractive); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- g.WaitDrain(t.Context()) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("WaitDrain returned while a slot is active")
		}
		err := g.Begin(KindInteractive)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable {
			t.Fatalf("Begin while draining = %v, want LEADER_UNAVAILABLE", err)
		}
		g.End(KindInteractive)
		if err := <-done; err != nil {
			t.Fatalf("WaitDrain = %v, want nil", err)
		}
		if err := g.WaitDrain(context.Background()); err != nil {
			t.Fatalf("second WaitDrain = %v, want nil", err)
		}
	})
}
