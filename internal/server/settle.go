package server

import (
	"context"
	"errors"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node"
)

// Settle applies the actions of the request outside a transaction: ACK, NAK,
// TERM, and EXTEND of a delivery, and CANCEL and EXTEND of a scheduled
// event. Each action takes effect on its own, so the response has the
// result of each, in the order of the actions. An action whose receipt is
// not valid for it gets RECEIPT_INVALID in its result, and an action on a
// shard that is not reachable gets LEADER_UNAVAILABLE, while the actions on
// the other shards keep their effect. A request with no action, or with an
// action that sets none of the actions, fails with INVALID_REQUEST and
// applies nothing. Each action that fails counts in the metric of the
// failures of Settle.
func (s *databaseService) Settle(ctx context.Context, req *osmiav1.SettleRequest) (*osmiav1.SettleResponse, error) {
	if len(req.GetActions()) == 0 {
		return nil, dberr.New(reasons.InvalidRequest, "the request has no action; a request of Settle has at least one")
	}
	actions := make([]node.SettleAction, len(req.GetActions()))
	invalid := make([]error, len(actions))
	for i, a := range req.GetActions() {
		act := node.SettleAction{Receipt: a.GetReceipt()}
		switch x := a.GetAction().(type) {
		case *osmiav1.SettleAction_Ack:
			act.Kind = node.SettleAck
		case *osmiav1.SettleAction_Nak:
			act.Kind = node.SettleNak
			act.HasReason, act.Reason = x.Nak.GetReason() != "", x.Nak.GetReason()
			if d := x.Nak.GetDelay(); d != nil {
				if d.CheckValid() != nil {
					invalid[i] = dberr.New(reasons.InvalidValue, "the delay of the NAK is not a valid duration")
				}
				act.HasDelay, act.Delay = true, d.AsDuration()
			}
		case *osmiav1.SettleAction_Term:
			act.Kind = node.SettleTerm
			act.HasReason, act.Reason = x.Term.GetReason() != "", x.Term.GetReason()
		case *osmiav1.SettleAction_Extend:
			act.Kind = node.SettleExtend
		case *osmiav1.SettleAction_Cancel:
			act.Kind = node.SettleCancel
		case nil:
			return nil, dberr.New(reasons.InvalidRequest, "an action of the request sets none of ack, nak, term, extend, and cancel; set one")
		}
		actions[i] = act
	}
	n, err := s.consumers()
	if err != nil {
		return nil, err
	}
	var todo []node.SettleAction
	var at []int
	for i, a := range actions {
		if invalid[i] == nil {
			todo = append(todo, a)
			at = append(at, i)
		}
	}
	results := invalid
	for j, err := range n.Settle(ctx, todo) {
		results[at[j]] = err
	}
	res := &osmiav1.SettleResponse{Results: make([]*osmiav1.SettleResult, len(actions))}
	for i, err := range results {
		r := &osmiav1.SettleResult{Receipt: actions[i].Receipt}
		if err != nil {
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() == reasons.Internal {
				return nil, s.failed(ctx, err)
			}
			r.ErrorReason = e.Reason().Reason()
			n.SettleFailed(settleActionNames[actions[i].Kind], r.ErrorReason)
		}
		res.Results[i] = r
	}
	return res, nil
}

// settleActionNames holds the name of each action of Settle, as the metric
// of the failures of Settle labels it.
var settleActionNames = map[node.SettleKind]string{
	node.SettleAck:    "ACK",
	node.SettleNak:    "NAK",
	node.SettleTerm:   "TERM",
	node.SettleExtend: "EXTEND",
	node.SettleCancel: "CANCEL",
}
