package server

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// testService serves TestService. A method that it does not define returns
// UNIMPLEMENTED.
type testService struct {
	osmiav1connect.UnimplementedTestServiceHandler
	d Deps
	// clock is the virtual clock of the server. It is nil when the server
	// did not start with --in-memory.
	clock *clock.Virtual
	// transitions runs the changes of the state that the time makes, such as
	// the deletion of the events whose max_age passed. It is nil until the
	// node leads.
	transitions atomic.Pointer[Transitioner]
}

// Transitioner runs the changes of the state that the time makes, after the
// clock moved to now, and returns after they committed.
type Transitioner interface {
	AdvanceTransitions(ctx context.Context, now time.Time) error
}

func newTestService(d Deps) *testService {
	v, _ := d.Clock.(*clock.Virtual)
	return &testService{d: d, clock: v}
}

// AdvanceClock advances the virtual clock by the delta of the request. Then
// it runs the changes of the state that the time makes, so that a request
// after the response sees them.
func (s *testService) AdvanceClock(ctx context.Context, req *osmiav1.AdvanceClockRequest) (*osmiav1.AdvanceClockResponse, error) {
	if s.clock == nil {
		return nil, notInMemory("advance")
	}
	// A request without delta asks for an advance by 0.
	delta := req.GetDelta()
	d := delta.AsDuration()
	if delta != nil && delta.CheckValid() != nil {
		return nil, dberr.New(reasons.InvalidValue, "the field delta of AdvanceClockRequest is not a valid duration")
	}
	if delta != nil && !proto.Equal(durationpb.New(d), delta) {
		return nil, dberr.New(reasons.InvalidValue, "the field delta of AdvanceClockRequest is larger than the virtual clock can advance by")
	}
	r, err := s.clock.Advance(d)
	if err != nil {
		if ae, ok := errors.AsType[*clock.AdvanceError](err); ok {
			return nil, dberr.NewMsg(reasons.InvalidValue, advanceErrorMsg(ae))
		}
		return nil, dberr.Internal(err)
	}
	if err := s.transition(ctx, r.Now); err != nil {
		return nil, err
	}
	return &osmiav1.AdvanceClockResponse{Now: timestamppb.New(r.Now), Frozen: r.Frozen}, nil
}

func advanceErrorMsg(ae *clock.AdvanceError) dberr.Msg {
	switch ae.Kind {
	case clock.AdvanceNonPositive:
		return dberr.Sprintf("the virtual clock moves only forward, and cannot advance by %s", durationMsg(ae.Delta))
	case clock.AdvanceOverLimit:
		return dberr.Sprintf("the virtual clock cannot advance by %s; the total advance would pass the limit of %s, and the clock has advanced by %s", durationMsg(ae.Delta), durationMsg(ae.Limit), durationMsg(ae.Total))
	case clock.AdvancePastMaxTime:
		return dberr.Sprintf("the virtual clock cannot advance by %s; the time after the advance would pass %s, the last time of a timestamp", durationMsg(ae.Delta), rfc3339NanoMsg(ae.MaxTime.UTC()))
	default:
		return dberr.Sprintf("the virtual clock cannot advance by %s", durationMsg(ae.Delta))
	}
}

func rfc3339NanoMsg(t time.Time) dberr.Msg {
	y, mo, d := t.Date()
	h, mi, s := t.Clock()
	ns := t.Nanosecond()
	if ns == 0 {
		return dberr.Sprintf("%04d-%02d-%02dT%02d:%02d:%02dZ", y, int(mo), d, h, mi, s)
	}
	digits := 9
	for ns%10 == 0 {
		ns /= 10
		digits--
	}
	return dberr.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d.%0*dZ", y, int(mo), d, h, mi, s, digits, ns)
}

// FreezeClock stops the virtual clock at its time. Then it runs the changes
// of the state that the time made up to that time, so that a request after
// the response sees them, and no later change runs while the clock stands.
func (s *testService) FreezeClock(ctx context.Context, _ *osmiav1.FreezeClockRequest) (*osmiav1.FreezeClockResponse, error) {
	if s.clock == nil {
		return nil, notInMemory("freeze")
	}
	r := s.clock.Freeze()
	if err := s.transition(ctx, r.Now); err != nil {
		return nil, err
	}
	return &osmiav1.FreezeClockResponse{Now: timestamppb.New(r.Now), Frozen: r.Frozen}, nil
}

// UnfreezeClock makes the virtual clock run again from the time at which it
// stands.
func (s *testService) UnfreezeClock(_ context.Context, _ *osmiav1.UnfreezeClockRequest) (*osmiav1.UnfreezeClockResponse, error) {
	if s.clock == nil {
		return nil, notInMemory("unfreeze")
	}
	r := s.clock.Unfreeze()
	return &osmiav1.UnfreezeClockResponse{Now: timestamppb.New(r.Now), Frozen: r.Frozen}, nil
}

// GetClock reads the virtual clock. It runs no change of the state.
func (s *testService) GetClock(_ context.Context, _ *osmiav1.GetClockRequest) (*osmiav1.GetClockResponse, error) {
	if s.clock == nil {
		return nil, notInMemory("be read")
	}
	r := s.clock.Read()
	return &osmiav1.GetClockResponse{Now: timestamppb.New(r.Now), Frozen: r.Frozen}, nil
}

// notInMemory is the error of a request of the virtual clock to a server
// that did not start with --in-memory. what is the verb of the request.
func notInMemory(what string) error {
	return dberr.New(reasons.InvalidState, fmt.Sprintf("the virtual clock cannot %s, because the server did not start with --in-memory", what))
}

// transition runs the changes of the state that the time made up to now,
// once the node leads.
func (s *testService) transition(ctx context.Context, now time.Time) error {
	t := s.transitions.Load()
	if t == nil {
		return nil
	}
	return (*t).AdvanceTransitions(ctx, now)
}
