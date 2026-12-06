package server

import (
	"context"
	"sync/atomic"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/api/go/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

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
	transitions atomic.Pointer[transitioner]
}

// transitioner runs the changes of the state that the time makes, after the
// clock moved to now, and returns after they committed.
type transitioner interface {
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
		return nil, dberr.New(reasons.InvalidState, "the virtual clock cannot advance, because the server did not start with --in-memory")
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
	now, err := s.clock.Advance(d)
	if err != nil {
		//msgcheck:allow the error of the virtual clock names only durations
		return nil, dberr.New(reasons.InvalidValue, err.Error())
	}
	if t := s.transitions.Load(); t != nil {
		if err := (*t).AdvanceTransitions(ctx, now); err != nil {
			return nil, err
		}
	}
	return &osmiav1.AdvanceClockResponse{Now: timestamppb.New(now)}, nil
}
