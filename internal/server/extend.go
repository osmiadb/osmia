package server

import (
	"context"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node"
)

// Extend extends one lease outside a transaction: the deadline of a
// delivery of the Consumer, the Queue, or the Schedule delivery, or the
// visible_at of a VISIBLE AFTER event of the Stream or the Queue scheduled,
// in the partition of the field tenant. A Schedule has no scheduled events,
// so scheduled that names one fails with OBJECT_NOT_FOUND. The node checks the target and the
// partition before the receipt, as node.Extend says. An empty receipt fails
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
	lease := node.Lease{Receipt: req.GetReceipt()}
	switch t := req.GetTarget().(type) {
	case *osmiav1.ExtendRequest_Delivery:
		lease.Kind, lease.Target = node.LeaseDelivery, t.Delivery
	case *osmiav1.ExtendRequest_Scheduled:
		lease.Kind, lease.Target = node.LeaseScheduled, t.Scheduled
	default:
		return nil, dberr.New(reasons.InvalidRequest, "ExtendRequest sets no target; set delivery to a consumer, a queue, or a schedule, or scheduled to a stream or a queue")
	}
	l, err := s.running()
	if err != nil {
		return nil, err
	}
	n, err := s.consumers()
	if err != nil {
		return nil, err
	}
	if lease.Tenant, err = requestTenant(ctx, l, req.GetTenant(), "ExtendRequest"); err != nil {
		return nil, err
	}
	if err := n.Extend(ctx, lease, logentry.LSN(minVer)); err != nil {
		return nil, s.failed(ctx, err)
	}
	return &osmiav1.ExtendResponse{}, nil
}
