package exec

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// TableJobLeaseError is re-exported so queryprocessor can reconcile holding
// Data Shards without importing queryprocessor/ddl directly.
type TableJobLeaseError = ddl.TableJobLeaseError

// StageOnlineDDL attaches the pending DDL operation described by pl for jobID
// to the table of pl inside tx.
func StageOnlineDDL(tx ddl.Txn, pl *plan.DDLJobPlan, jobID ids.JobID) error {
	spec, err := onlineDDLStart(pl)
	if err != nil {
		return err
	}
	return ddl.StageOnline(tx, pl.TableID, pl.Full, jobID, spec)
}

func onlineDDLStart(pl *plan.DDLJobPlan) (catalog.OnlineDDLStart, error) {
	switch op := pl.Op.(type) {
	case bind.AddIndexJobOp:
		return catalog.StartAddIndex{Column: op.Column, KeyVersion: op.KeyVersion}, nil
	case bind.AddUniqueJobOp:
		return catalog.StartAddUnique{Name: op.Name, Columns: op.Columns, KeyVersion: op.KeyVersion}, nil
	case bind.AddCheckJobOp:
		return catalog.StartAddCheck{Name: op.Name, Condition: op.Condition}, nil
	case bind.SetNotNullJobOp:
		return catalog.StartSetNotNull{Column: op.Column}, nil
	case bind.SetColumnTenantTypeJobOp:
		return catalog.StartSetColumnTenantType{
			Column:       op.Column,
			TenantTypeID: ids.TenantTypeID(op.Target.ID),
			Schema:       op.Target.Schema,
			Name:         op.Target.Name,
			NullChange:   op.NullChange,
		}, nil
	case bind.BackfillColumnJobOp:
		return catalog.StartBackfillColumn{Column: op.Column}, nil
	case bind.AddLinkJobOp:
		return catalog.StartAddLink{Link: op.Link}, nil
	case bind.AddOnDeleteJobOp:
		return catalog.StartAddOnDelete{Hook: op.Hook}, nil
	case bind.RebuildIndexJobOp:
		return catalog.StartRebuildKey{Target: catalog.RebuildIndexTarget{IndexID: op.IndexID}, KeyVersion: op.KeyVersion}, nil
	case bind.RebuildUniqueJobOp:
		return catalog.StartRebuildKey{Target: catalog.RebuildUniqueTarget{ConstraintID: op.ConstraintID}, KeyVersion: op.KeyVersion}, nil
	default:
		return nil, dberr.Internal(fmt.Errorf("START JOB ALTER TABLE bound unsupported op %T", pl.Op))
	}
}

// OnlineDDLTable returns the definition of the table id as tx reads it, and
// false when the catalog has none.
func OnlineDDLTable(tx ddl.Txn, id ids.ObjectID) (*catalog.Table, bool, error) {
	return ddl.OnlineTable(tx, id)
}

// PromoteOnlineDDL moves jobID of the table old to the write-only stage.
func PromoteOnlineDDL(tx ddl.Txn, old *catalog.Table, jobID ids.JobID, name dberr.Ident) error {
	return ddl.PromoteOnline(tx, old, jobID, name)
}

// SetOnlineDDLPaused writes the pause flag of jobID in the table old, and
// returns the header of the job after the change.
func SetOnlineDDLPaused(tx ddl.Txn, old *catalog.Table, jobID ids.JobID, paused bool, name dberr.Ident) (catalog.PendingDDLHeader, error) {
	return ddl.SetOnlinePaused(tx, old, jobID, paused, name)
}

// FinalizeOnlineDDL makes the element of jobID in the table old public.
func FinalizeOnlineDDL(tx ddl.Txn, old *catalog.Table, jobID ids.JobID) error {
	return ddl.FinalizeOnline(tx, old, jobID)
}

// AbortOnlineDDL removes jobID's pending DDL operation from the table id.
func AbortOnlineDDL(tx ddl.Txn, tableID ids.ObjectID, jobID ids.JobID) error {
	return ddl.AbortOnline(tx, tableID, jobID)
}
