package server

import (
	"context"
	"errors"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/server/internal/lifecycle"
	"github.com/osmiadb/osmia/internal/server/internal/session"
)

// testService serves TestService. A method that it does not define returns
// UNIMPLEMENTED.
type testService struct {
	osmiav1connect.UnimplementedTestServiceHandler
	d Deps
	// clock is the virtual clock of the server. It is nil when the server
	// did not start with --in-memory.
	clock    *clock.Virtual
	gate     *lifecycle.PhaseGate
	sessions *session.Registry
}

// Transitioner runs the changes of the state that the time makes, after the
// clock moved to now, and returns after they committed.
type Transitioner = lifecycle.Transitioner

func newTestService(d Deps, gate *lifecycle.PhaseGate, sessions *session.Registry) *testService {
	v, _ := d.Clock.(*clock.Virtual)
	return &testService{d: d, clock: v, gate: gate, sessions: sessions}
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
		if ae, ok := errors.AsType[clock.AdvanceError](err); ok {
			return nil, dberr.NewMsg(reasons.InvalidValue, ae.Msg())
		}
		return nil, dberr.Internal(err)
	}
	if s.sessions != nil {
		s.sessions.ExpireAt(r.Now)
	}
	if err := s.transition(ctx, r.Now); err != nil {
		return nil, err
	}
	return &osmiav1.AdvanceClockResponse{Now: timestamppb.New(r.Now), Frozen: r.Frozen}, nil
}

// FreezeClock stops the virtual clock at its time. Then it runs the changes
// of the state that the time made up to that time, so that a request after
// the response sees them, and no later change runs while the clock stands.
func (s *testService) FreezeClock(ctx context.Context, _ *osmiav1.FreezeClockRequest) (*osmiav1.FreezeClockResponse, error) {
	if s.clock == nil {
		return nil, notInMemory("freeze")
	}
	r := s.clock.Freeze()
	if s.sessions != nil {
		s.sessions.ExpireAt(r.Now)
	}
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
func notInMemory(what dberr.ConstMsg) error {
	return dberr.NewMsg(reasons.InvalidState, dberr.Sprintf("the virtual clock cannot %s, because the server did not start with --in-memory", dberr.Const(what)))
}

// transition runs the changes of the state that the time made up to now,
// once the node leads.
func (s *testService) transition(ctx context.Context, now time.Time) error {
	t, ok := s.gate.Transitions()
	if !ok {
		return nil
	}
	return t.AdvanceTransitions(ctx, now)
}
