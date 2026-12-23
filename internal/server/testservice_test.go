package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/server/internal/conns"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
)

// recordedTransitions records the times of the calls of AdvanceTransitions,
// and returns err.
type recordedTransitions struct {
	times []time.Time
	err   error
}

func (r *recordedTransitions) AdvanceTransitions(_ context.Context, now time.Time) error {
	r.times = append(r.times, now)
	return r.err
}

// AdvanceClock runs the transitions of the node at the time after the
// advance, before it answers, and fails with their error. Before the node
// leads, it advances the clock only.
func TestAdvanceClockRunsTheTransitionsOfTheNode(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: config.Config{}, Logger: nil, Halt: nil, Conns: conns.New(clock.Monotonic)})
	s := newTestService(Deps{Clock: clk}, gate, session.New(clk))
	req := &osmiav1.AdvanceClockRequest{Delta: durationpb.New(time.Hour)}
	if _, err := s.AdvanceClock(t.Context(), req); err != nil {
		t.Fatalf("AdvanceClock before the node leads: %v", err)
	}
	rec := &recordedTransitions{}
	gate.Attach(nil, nil, rec, nil, nil)
	resp, err := s.AdvanceClock(t.Context(), req)
	if err != nil {
		t.Fatalf("AdvanceClock: %v", err)
	}
	if len(rec.times) != 1 || !rec.times[0].Equal(resp.GetNow().AsTime()) {
		t.Errorf("AdvanceClock ran the transitions at %v, want once at %v", rec.times, resp.GetNow().AsTime())
	}
	rec.err = errors.New("the transitions failed")
	if _, err := s.AdvanceClock(t.Context(), req); !errors.Is(err, rec.err) {
		t.Errorf("AdvanceClock with failed transitions = %v, want %v", err, rec.err)
	}
}

// FreezeClock runs the transitions of the node at the time at which the
// clock stands, before it answers, and fails with their error. GetClock and
// UnfreezeClock run none. Each response says whether the clock is frozen.
func TestFreezeClockRunsTheTransitionsAtTheTimeAtWhichTheClockStands(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	gate := lifecycle.NewPhaseGate(lifecycle.PhaseDeps{Config: config.Config{}, Logger: nil, Halt: nil, Conns: conns.New(clock.Monotonic)})
	s := newTestService(Deps{Clock: clk}, gate, session.New(clk))
	rec := &recordedTransitions{}
	gate.Attach(nil, nil, rec, nil, nil)
	frozen, err := s.FreezeClock(t.Context(), &osmiav1.FreezeClockRequest{})
	if err != nil {
		t.Fatalf("FreezeClock: %v", err)
	}
	at := frozen.GetNow().AsTime()
	if !frozen.GetFrozen() || len(rec.times) != 1 || !rec.times[0].Equal(at) {
		t.Fatalf("FreezeClock = %v, and ran the transitions at %v, want frozen, and once at %v", frozen, rec.times, at)
	}
	got, err := s.GetClock(t.Context(), &osmiav1.GetClockRequest{})
	if err != nil || !got.GetNow().AsTime().Equal(at) || !got.GetFrozen() {
		t.Errorf("GetClock of a frozen clock = %v, %v, want %v and frozen", got, err, at)
	}
	adv, err := s.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(time.Hour)})
	if err != nil || !adv.GetNow().AsTime().Equal(at.Add(time.Hour)) || !adv.GetFrozen() {
		t.Errorf("AdvanceClock of a frozen clock = %v, %v, want %v and frozen", adv, err, at.Add(time.Hour))
	}
	un, err := s.UnfreezeClock(t.Context(), &osmiav1.UnfreezeClockRequest{})
	if err != nil || !un.GetNow().AsTime().Equal(at.Add(time.Hour)) || un.GetFrozen() {
		t.Errorf("UnfreezeClock = %v, %v, want %v and not frozen", un, err, at.Add(time.Hour))
	}
	if len(rec.times) != 2 {
		t.Errorf("the RPCs ran the transitions at %v, want once for FreezeClock and once for AdvanceClock", rec.times)
	}
	clk.Freeze()
	rec.err = errors.New("the transitions failed")
	if _, err := s.FreezeClock(t.Context(), &osmiav1.FreezeClockRequest{}); !errors.Is(err, rec.err) {
		t.Errorf("FreezeClock with failed transitions = %v, want %v", err, rec.err)
	}
}
