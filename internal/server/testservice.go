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
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server/internal/boundary"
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
	boundary *boundary.Table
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
	s.sessions.ExpireAt(r.Now)
	if err := s.transition(ctx, r.Now.Time()); err != nil {
		return nil, err
	}
	return &osmiav1.AdvanceClockResponse{Now: timestamppb.New(r.Now.Time()), Frozen: r.Frozen}, nil
}

// FreezeClock stops the virtual clock at its time. Then it runs the changes
// of the state that the time made up to that time, so that a request after
// the response sees them, and no later change runs while the clock stands.
func (s *testService) FreezeClock(ctx context.Context, _ *osmiav1.FreezeClockRequest) (*osmiav1.FreezeClockResponse, error) {
	if s.clock == nil {
		return nil, notInMemory("freeze")
	}
	r := s.clock.Freeze()
	s.sessions.ExpireAt(r.Now)
	if err := s.transition(ctx, r.Now.Time()); err != nil {
		return nil, err
	}
	return &osmiav1.FreezeClockResponse{Now: timestamppb.New(r.Now.Time()), Frozen: r.Frozen}, nil
}

// UnfreezeClock makes the virtual clock run again from the time at which it
// stands.
func (s *testService) UnfreezeClock(_ context.Context, _ *osmiav1.UnfreezeClockRequest) (*osmiav1.UnfreezeClockResponse, error) {
	if s.clock == nil {
		return nil, notInMemory("unfreeze")
	}
	r := s.clock.Unfreeze()
	return &osmiav1.UnfreezeClockResponse{Now: timestamppb.New(r.Now.Time()), Frozen: r.Frozen}, nil
}

// GetClock reads the virtual clock. It runs no change of the state.
func (s *testService) GetClock(_ context.Context, _ *osmiav1.GetClockRequest) (*osmiav1.GetClockResponse, error) {
	if s.clock == nil {
		return nil, notInMemory("be read")
	}
	r := s.clock.Read()
	return &osmiav1.GetClockResponse{Now: timestamppb.New(r.Now.Time()), Frozen: r.Frozen}, nil
}

// notInMemory is the error of a request of the virtual clock to a server
// that did not start with --in-memory. what is the verb of the request.
func notInMemory(what dberr.ConstMsg) error {
	return dberr.NewMsg(reasons.InvalidState, dberr.Sprintf("the virtual clock cannot %s, because the server did not start with --in-memory", dberr.Const(what)))
}

func boundaryNotInMemory() error {
	return dberr.New(reasons.InvalidState, "test boundary rules cannot be used, because the server did not start with --in-memory")
}

// AddBoundaryRule registers one Layer-1 boundary injection rule in --in-memory
// mode.
func (s *testService) AddBoundaryRule(_ context.Context, req *osmiav1.AddBoundaryRuleRequest) (*osmiav1.AddBoundaryRuleResponse, error) {
	if s.boundary == nil {
		return nil, boundaryNotInMemory()
	}
	spec, err := boundarySpecFromProto(req.GetSpec())
	if err != nil {
		return nil, err
	}
	rule, err := s.boundary.Add(spec)
	if err != nil {
		return nil, err
	}
	return &osmiav1.AddBoundaryRuleResponse{Rule: boundaryRuleToProto(rule)}, nil
}

// RemoveBoundaryRule deletes one boundary injection rule by rule_id in
// --in-memory mode.
func (s *testService) RemoveBoundaryRule(_ context.Context, req *osmiav1.RemoveBoundaryRuleRequest) (*osmiav1.RemoveBoundaryRuleResponse, error) {
	if s.boundary == nil {
		return nil, boundaryNotInMemory()
	}
	if err := s.boundary.Remove(boundary.RuleID(req.GetRuleId())); err != nil {
		return nil, err
	}
	return &osmiav1.RemoveBoundaryRuleResponse{}, nil
}

// ListBoundaryRules returns all registered boundary injection rules, including
// exhausted entries, in ascending rule_id order.
func (s *testService) ListBoundaryRules(_ context.Context, _ *osmiav1.ListBoundaryRulesRequest) (*osmiav1.ListBoundaryRulesResponse, error) {
	if s.boundary == nil {
		return nil, boundaryNotInMemory()
	}
	rules := s.boundary.List()
	out := make([]*osmiav1.BoundaryRule, len(rules))
	for i, r := range rules {
		out[i] = boundaryRuleToProto(r)
	}
	return &osmiav1.ListBoundaryRulesResponse{Rules: out}, nil
}

// ClearBoundaryRules deletes all registered boundary injection rules without
// resetting rule_id assignment.
func (s *testService) ClearBoundaryRules(_ context.Context, _ *osmiav1.ClearBoundaryRulesRequest) (*osmiav1.ClearBoundaryRulesResponse, error) {
	if s.boundary == nil {
		return nil, boundaryNotInMemory()
	}
	s.boundary.Clear()
	return &osmiav1.ClearBoundaryRulesResponse{}, nil
}

func boundarySpecFromProto(raw *osmiav1.BoundaryRuleSpec) (boundary.RuleSpec, error) {
	if raw == nil {
		return boundary.RuleSpec{}, dberr.New(reasons.InvalidRequest, "AddBoundaryRuleRequest has no spec")
	}
	var tn opt.Val[boundary.TenantFilter]
	if rawTenant := raw.GetTenant(); rawTenant != nil {
		f, err := boundary.ParseTenantFilter(rawTenant.GetType(), rawTenant.GetId())
		if err != nil {
			return boundary.RuleSpec{}, err
		}
		tn = opt.Some(f)
	}
	var count boundary.CountPolicy
	switch c := raw.GetCount().(type) {
	case *osmiav1.BoundaryRuleSpec_Times:
		count = boundary.TimesCount{N: c.Times}
	case *osmiav1.BoundaryRuleSpec_Unlimited:
		if !c.Unlimited {
			return boundary.RuleSpec{}, dberr.New(reasons.InvalidValue, "the field unlimited of BoundaryRuleSpec must be true when set")
		}
		count = boundary.UnlimitedCount{}
	default:
		return boundary.RuleSpec{}, dberr.New(reasons.InvalidRequest, "BoundaryRuleSpec has no count; set times or unlimited")
	}
	var effect boundary.Effect
	switch e := raw.GetEffect().(type) {
	case *osmiav1.BoundaryRuleSpec_TxConflict:
		target, err := txTargetFromProto(e.TxConflict.GetTarget(), "TxConflictInjection")
		if err != nil {
			return boundary.RuleSpec{}, err
		}
		tag, err := parseRequestTag(e.TxConflict.GetTag(), "TxConflictInjection")
		if err != nil {
			return boundary.RuleSpec{}, err
		}
		effect = boundary.TxConflictEffect{Target: target, Tag: tag}
	case *osmiav1.BoundaryRuleSpec_CommitUnknown:
		target, err := txTargetFromProto(e.CommitUnknown.GetTarget(), "CommitUnknownInjection")
		if err != nil {
			return boundary.RuleSpec{}, err
		}
		stage, err := commitStageFromProto(e.CommitUnknown.GetStage())
		if err != nil {
			return boundary.RuleSpec{}, err
		}
		tag, err := parseRequestTag(e.CommitUnknown.GetTag(), "CommitUnknownInjection")
		if err != nil {
			return boundary.RuleSpec{}, err
		}
		effect = boundary.CommitUnknownEffect{Target: target, Stage: stage, Tag: tag}
	case *osmiav1.BoundaryRuleSpec_ExtendBlock:
		switch t := e.ExtendBlock.GetTarget().(type) {
		case *osmiav1.ExtendBlockInjection_Delivery:
			norm, err := boundary.NormalizeObjectName("delivery target", t.Delivery)
			if err != nil {
				return boundary.RuleSpec{}, err
			}
			effect = boundary.ExtendBlockEffect{Kind: boundary.ExtendDelivery, Target: norm}
		case *osmiav1.ExtendBlockInjection_Scheduled:
			norm, err := boundary.NormalizeObjectName("scheduled target", t.Scheduled)
			if err != nil {
				return boundary.RuleSpec{}, err
			}
			effect = boundary.ExtendBlockEffect{Kind: boundary.ExtendScheduled, Target: norm}
		default:
			return boundary.RuleSpec{}, dberr.New(reasons.InvalidRequest, "ExtendBlockInjection has no target; set delivery or scheduled")
		}
	default:
		return boundary.RuleSpec{}, dberr.New(reasons.InvalidRequest, "BoundaryRuleSpec has no effect; set tx_conflict, commit_unknown, or extend_block")
	}
	return boundary.RuleSpec{
		Tenant: tn,
		Skip:   raw.GetSkip(),
		Count:  count,
		Effect: effect,
	}, nil
}

func txTargetFromProto(raw osmiav1.TxTarget, msg dberr.ConstMsg) (boundary.TxTarget, error) {
	switch raw {
	case osmiav1.TxTarget_TX_TARGET_ANY:
		return boundary.TxAny, nil
	case osmiav1.TxTarget_TX_TARGET_INTERACTIVE:
		return boundary.TxInteractive, nil
	case osmiav1.TxTarget_TX_TARGET_BATCH:
		return boundary.TxBatch, nil
	case osmiav1.TxTarget_TX_TARGET_UNSPECIFIED:
		return 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field target of %s is unspecified", dberr.Const(msg)))
	default:
		return 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field target of %s has an unknown value %d", dberr.Const(msg), raw))
	}
}

func commitStageFromProto(raw osmiav1.CommitBoundaryStage) (boundary.CommitStage, error) {
	switch raw {
	case osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_BEFORE_COMMIT:
		return boundary.StageBeforeCommit, nil
	case osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT:
		return boundary.StageAfterCommit, nil
	case osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_UNSPECIFIED:
		return 0, dberr.New(reasons.InvalidRequest, "the field stage of CommitUnknownInjection is unspecified")
	default:
		return 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field stage of CommitUnknownInjection has an unknown value %d", raw))
	}
}

func boundaryRuleToProto(r boundary.Rule) *osmiav1.BoundaryRule {
	spec := &osmiav1.BoundaryRuleSpec{Skip: r.Spec.Skip}
	if f, ok := r.Spec.Tenant.Get(); ok {
		tk := &osmiav1.TenantKey{Id: f.ID}
		if typ, hasType := f.Type.Get(); hasType {
			tk.Type = typ.Canonical()
		}
		spec.Tenant = tk
	}
	switch c := r.Spec.Count.(type) {
	case boundary.TimesCount:
		spec.Count = &osmiav1.BoundaryRuleSpec_Times{Times: c.N}
	case boundary.UnlimitedCount:
		spec.Count = &osmiav1.BoundaryRuleSpec_Unlimited{Unlimited: true}
	}
	switch e := r.Spec.Effect.(type) {
	case boundary.TxConflictEffect:
		var tag string
		if t, ok := e.Tag.Get(); ok {
			tag = t.String()
		}
		spec.Effect = &osmiav1.BoundaryRuleSpec_TxConflict{
			TxConflict: &osmiav1.TxConflictInjection{Target: txTargetToProto(e.Target), Tag: tag},
		}
	case boundary.CommitUnknownEffect:
		var tag string
		if t, ok := e.Tag.Get(); ok {
			tag = t.String()
		}
		spec.Effect = &osmiav1.BoundaryRuleSpec_CommitUnknown{
			CommitUnknown: &osmiav1.CommitUnknownInjection{Target: txTargetToProto(e.Target), Stage: commitStageToProto(e.Stage), Tag: tag},
		}
	case boundary.ExtendBlockEffect:
		ext := &osmiav1.ExtendBlockInjection{}
		switch e.Kind {
		case boundary.ExtendDelivery:
			ext.Target = &osmiav1.ExtendBlockInjection_Delivery{Delivery: e.Target.Canonical()}
		case boundary.ExtendScheduled:
			ext.Target = &osmiav1.ExtendBlockInjection_Scheduled{Scheduled: e.Target.Canonical()}
		}
		spec.Effect = &osmiav1.BoundaryRuleSpec_ExtendBlock{ExtendBlock: ext}
	}
	return &osmiav1.BoundaryRule{
		RuleId:       uint64(r.ID),
		Spec:         spec,
		SkippedCount: r.SkippedCount,
		MatchedCount: r.MatchedCount,
		Exhausted:    r.Exhausted,
	}
}

func txTargetToProto(t boundary.TxTarget) osmiav1.TxTarget {
	switch t {
	case boundary.TxAny:
		return osmiav1.TxTarget_TX_TARGET_ANY
	case boundary.TxInteractive:
		return osmiav1.TxTarget_TX_TARGET_INTERACTIVE
	case boundary.TxBatch:
		return osmiav1.TxTarget_TX_TARGET_BATCH
	default:
		return osmiav1.TxTarget_TX_TARGET_UNSPECIFIED
	}
}

func commitStageToProto(s boundary.CommitStage) osmiav1.CommitBoundaryStage {
	switch s {
	case boundary.StageBeforeCommit:
		return osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_BEFORE_COMMIT
	case boundary.StageAfterCommit:
		return osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_AFTER_COMMIT
	default:
		return osmiav1.CommitBoundaryStage_COMMIT_BOUNDARY_STAGE_UNSPECIFIED
	}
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
