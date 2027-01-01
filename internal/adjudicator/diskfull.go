package adjudicator

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const sceneDiskFullRejected = testport.DiskFullRejected

type diskGate struct {
	isDiskFull func() bool
	changed    func() <-chan struct{}
	strict     bool
}

func (g diskGate) full() bool {
	return g.isDiskFull != nil && g.isDiskFull()
}

func (g diskGate) check(req commitrequest.Request, fenceWrites bool) (commitrequest.DiskFullPolicy, error) {
	if req.NoWrite() && !fenceWrites {
		return commitrequest.DiskFullAllowInternal, nil
	}
	policy, err := g.resolvePolicy(req, fenceWrites)
	if err != nil {
		return commitrequest.DiskFullPolicyUnset, err
	}
	if err := g.checkPolicy(policy); err != nil {
		return commitrequest.DiskFullPolicyUnset, err
	}
	return policy, nil
}

func (g diskGate) checkPolicy(policy commitrequest.DiskFullPolicy) error {
	if !g.full() {
		return nil
	}
	switch policy {
	case commitrequest.DiskFullAllowInternal:
		return nil
	case commitrequest.DiskFullAdmitClient:
		if defectOn(defectDiskFullBlocksReclaim) {
			return diskFullError()
		}
		return nil
	case commitrequest.DiskFullRejectClient:
		if defectOn(defectDiskFullAllowsWrites) {
			return nil
		}
		testport.Scene(sceneDiskFullRejected)
		return diskFullError()
	case commitrequest.DiskFullPolicyUnset:
		return fmt.Errorf("commit request has unset disk full policy")
	default:
		return fmt.Errorf("commit request has invalid disk full policy %s", policy)
	}
}

func (g diskGate) resolvePolicy(req commitrequest.Request, fenceWrites bool) (commitrequest.DiskFullPolicy, error) {
	switch req.DiskFullPolicy {
	case commitrequest.DiskFullAllowInternal, commitrequest.DiskFullAdmitClient, commitrequest.DiskFullRejectClient:
		return req.DiskFullPolicy, nil
	case commitrequest.DiskFullPolicyUnset:
		if isPureStreamOp(req, fenceWrites) {
			return defaultPureOpDiskFullPolicy(req), nil
		}
		if g.strict {
			return commitrequest.DiskFullPolicyUnset, fmt.Errorf("commit request has unset disk full policy")
		}
		return commitrequest.DiskFullAllowInternal, nil
	default:
		return commitrequest.DiskFullPolicyUnset, fmt.Errorf("commit request has invalid disk full policy %s", req.DiskFullPolicy)
	}
}

func defaultPureOpDiskFullPolicy(req commitrequest.Request) commitrequest.DiskFullPolicy {
	sp := commitrequest.DefaultDiskFullPolicy(req.StreamOps)
	dp := commitrequest.DefaultDomainDiskFullPolicy(req.DomainOps)
	switch {
	case len(req.DomainOps) == 0:
		return sp
	case len(req.StreamOps) == 0:
		return dp
	default:
		return commitrequest.StrictestDiskFullPolicy(sp, dp)
	}
}

func isPureStreamOp(req commitrequest.Request, fenceWrites bool) bool {
	return (len(req.StreamOps) > 0 || len(req.DomainOps) > 0) &&
		len(req.Mutations) == 0 &&
		len(req.Marks) == 0 &&
		len(req.CommitFills) == 0 &&
		len(req.BitmapEdits) == 0 &&
		!req.EmitCompletion.IsSome() &&
		!req.CatalogChange.IsSome() &&
		!fenceWrites
}

func diskFullError() error {
	return dberr.New(reasons.DiskFull, "writes are rejected because free disk space is below the write stop threshold; delete data or add disk space to resume")
}
