package server

import (
	"context"
	"errors"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/environment/clock"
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
	s := newTestService(Deps{Clock: clk})
	req := &osmiav1.AdvanceClockRequest{Delta: durationpb.New(time.Hour)}
	if _, err := s.AdvanceClock(t.Context(), req); err != nil {
		t.Fatalf("AdvanceClock before the node leads: %v", err)
	}
	rec := &recordedTransitions{}
	var tr transitioner = rec
	s.transitions.Store(&tr)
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
