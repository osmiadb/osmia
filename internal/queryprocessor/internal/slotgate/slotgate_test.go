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
	for range MaxInProgress {
		if err := g.Begin(KindBatch); err != nil {
			t.Fatal(err)
		}
	}
	err := g.Begin(KindQuery)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.ServerBusy {
		t.Fatalf("Begin at MaxInProgress = %v, want SERVER_BUSY", err)
	}
	if _, err := g.BeginSlot(); err == nil {
		t.Fatal("BeginSlot at MaxInProgress must fail")
	}
	g.End(KindBatch)
	release, err := g.BeginSlot()
	if err != nil {
		t.Fatalf("BeginSlot after End = %v", err)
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
