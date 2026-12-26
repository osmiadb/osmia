package server

import (
	"context"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/server/internal/boundary"
)

// Extend extends one lease outside a transaction: the deadline of a
// delivery of the Consumer, the Queue, or the Schedule delivery, or the
// visible_at of a VISIBLE AFTER event of the Stream or the Queue scheduled,
// in the partition of the field tenant. A Schedule has no scheduled events,
// so scheduled that names one fails with OBJECT_NOT_FOUND. The node checks the target and the
// partition before the receipt, as delivery.Service.Extend says. An empty receipt fails
// with INVALID_VALUE, and a request that sets neither delivery nor
// scheduled with INVALID_REQUEST.
func (s *databaseService) Extend(ctx context.Context, req *osmiav1.ExtendRequest) (*osmiav1.ExtendResponse, error) {
	minVer, _, err := parseMinCatalogVersion(ctx)
	if err != nil {
		return nil, err
	}
	if req.GetReceipt() == "" {
		return nil, dberr.New(reasons.InvalidValue, "the receipt of ExtendRequest is empty; send the receipt of the delivery or of the scheduled event")
	}
	lease := delivery.Lease{Receipt: req.GetReceipt()}
	switch t := req.GetTarget().(type) {
	case *osmiav1.ExtendRequest_Delivery:
		lease.Kind, lease.Target = delivery.LeaseDelivery, t.Delivery
	case *osmiav1.ExtendRequest_Scheduled:
		lease.Kind, lease.Target = delivery.LeaseScheduled, t.Scheduled
	default:
		return nil, dberr.New(reasons.InvalidRequest, "ExtendRequest sets no target; set delivery to a consumer, a queue, or a schedule, or scheduled to a stream or a queue")
	}
	l, err := s.gate.Leader()
	if err != nil {
		return nil, err
	}
	n, err := s.gate.Delivery()
	if err != nil {
		return nil, err
	}
	var lpOpt opt.Val[auth.LivePrincipal]
	if lease.Tenant, lpOpt, err = s.resolveTenantWithScope(ctx, l, req.GetTenant(), "ExtendRequest"); err != nil {
		return nil, err
	}
	ec, err := s.extendCapFrom(lpOpt, lease.Tenant)
	if err != nil {
		return nil, err
	}
	if s.boundary != nil && s.boundary.HasActive() {
		kind := boundary.ExtendDelivery
		objKind := dberr.ConstMsg("delivery target")
		if lease.Kind == delivery.LeaseScheduled {
			kind = boundary.ExtendScheduled
			objKind = dberr.ConstMsg("scheduled target")
		}
		if normTarget, err := boundary.NormalizeObjectName(objKind, lease.Target); err == nil {
			matchedTenants, err := s.resolveMatchedRuleTenants(ctx, l, lease.Tenant)
			if err != nil {
				return nil, err
			}
			if err := s.boundary.MatchExtend(kind, normTarget, matchedTenants); err != nil {
				return nil, err
			}
		}
	}
	if err := n.Extend(ctx, lease, delivery.LSN(minVer), ec); err != nil {
		return nil, s.recordIfAuthFailure(err)
	}
	return &osmiav1.ExtendResponse{}, nil
}
