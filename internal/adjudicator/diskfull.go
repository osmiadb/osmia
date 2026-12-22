package adjudicator

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const sceneDiskFullRejected = testport.DiskFullRejected

func (a *Adjudicator) isDiskFull() bool {
	return a.diskFull != nil && a.diskFull()
}

func (a *Adjudicator) checkDiskFullGate(req commitrequest.Request, fenceWrites bool) error {
	if req.NoWrite() && !fenceWrites {
		return nil
	}
	policy, err := a.resolveDiskFullPolicy(req, fenceWrites)
	if err != nil {
		return err
	}
	if !a.isDiskFull() {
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

func (a *Adjudicator) resolveDiskFullPolicy(req commitrequest.Request, fenceWrites bool) (commitrequest.DiskFullPolicy, error) {
	switch req.DiskFullPolicy {
	case commitrequest.DiskFullAllowInternal, commitrequest.DiskFullAdmitClient, commitrequest.DiskFullRejectClient:
		return req.DiskFullPolicy, nil
	case commitrequest.DiskFullPolicyUnset:
		if isPureStreamOp(req, fenceWrites) {
			return commitrequest.DefaultDiskFullPolicy(req.StreamOps), nil
		}
		if a.strictDiskFull {
			return commitrequest.DiskFullPolicyUnset, fmt.Errorf("commit request has unset disk full policy")
		}
		return commitrequest.DiskFullAllowInternal, nil
	default:
		return commitrequest.DiskFullPolicyUnset, fmt.Errorf("commit request has invalid disk full policy %s", req.DiskFullPolicy)
	}
}

func isPureStreamOp(req commitrequest.Request, fenceWrites bool) bool {
	return len(req.StreamOps) > 0 &&
		len(req.Mutations) == 0 &&
		len(req.Marks) == 0 &&
		len(req.BitmapEdits) == 0 &&
		req.Finalize == nil &&
		!req.CatalogChange.IsSome() &&
		!fenceWrites
}

func diskFullError() error {
	return dberr.New(reasons.DiskFull, "writes are rejected because free disk space is below the write stop threshold; delete data or add disk space to resume")
}
