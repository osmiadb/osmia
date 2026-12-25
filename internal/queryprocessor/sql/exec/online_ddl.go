package exec

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// StageOnlineDDL attaches the pending DDL operation described by pl for jobID
// to pl.TableID's descriptor inside tx, enforcing catalog descriptor and size
// limits and registering pending tenant-type usage through ddl.
func StageOnlineDDL(tx ddl.Txn, pl *plan.DDLJobPlan, jobID ids.JobID) error {
	var startSpec catalog.OnlineDDLStart
	var pendingTenantUser opt.Val[bind.SetColumnTenantTypeJobOp]
	switch op := pl.Op.(type) {
	case bind.AddIndexJobOp:
		startSpec = catalog.StartAddIndex{Column: op.Column, KeyVersion: op.KeyVersion}
	case bind.AddUniqueJobOp:
		startSpec = catalog.StartAddUnique{Name: op.Name, Columns: op.Columns, KeyVersion: op.KeyVersion}
	case bind.AddCheckJobOp:
		startSpec = catalog.StartAddCheck{Name: op.Name, Condition: op.Condition}
	case bind.SetNotNullJobOp:
		startSpec = catalog.StartSetNotNull{Column: op.Column}
	case bind.SetColumnTenantTypeJobOp:
		startSpec = catalog.StartSetColumnTenantType{
			Column:       op.Column,
			TenantTypeID: ids.TenantTypeID(op.Target.ID),
			Schema:       op.Target.Schema,
			Name:         op.Target.Name,
			NullChange:   op.NullChange,
		}
		pendingTenantUser = opt.Some(op)
	case bind.RebuildIndexJobOp:
		startSpec = catalog.StartRebuildKey{
			Target:     catalog.RebuildIndexTarget{IndexID: op.IndexID},
			KeyVersion: op.KeyVersion,
		}
	case bind.RebuildUniqueJobOp:
		startSpec = catalog.StartRebuildKey{
			Target:     catalog.RebuildUniqueTarget{ConstraintID: op.ConstraintID},
			KeyVersion: op.KeyVersion,
		}
	default:
		return dberr.Internal(fmt.Errorf("START JOB ALTER TABLE bound unsupported op %T", pl.Op))
	}

	descKey := catalog.DescriptorKey(pl.TableID)
	oldDescBytes, found, err := tx.Get(nil, descKey)
	if err != nil {
		return err
	}
	if !found {
		return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the table %s does not exist", pl.FullIdent))
	}
	oldDesc, err := catalog.DecodeDescriptor(pl.TableID, oldDescBytes)
	if err != nil {
		return err
	}
	oldTbl, ok := oldDesc.(*catalog.Table)
	if !ok {
		return dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.Table", pl.TableID, oldDesc))
	}
	newTbl, err := catalog.BeginOnlineDDL(oldTbl, jobID, startSpec)
	if err != nil {
		return err
	}
	newDescBytes, err := catalog.EncodeDescriptor(newTbl)
	if err != nil {
		return err
	}
	if err := catalog.CheckDefinition(newTbl, pl.FullIdent, newDescBytes); err != nil {
		return err
	}
	beforeBytes, err := tx.CatalogBytes()
	if err != nil {
		return err
	}
	if err := catalog.CheckGrowth(beforeBytes, beforeBytes+int64(len(newDescBytes)-len(oldDescBytes))); err != nil {
		return err
	}
	if err := tx.Put(descKey, newDescBytes); err != nil {
		return err
	}
	if tOp, hasTenant := pendingTenantUser.Get(); hasTenant {
		if err := ddl.AddPendingTypeUser(tx, tOp.Target, pl.TableID, tOp.Column, pl.Full); err != nil {
			return err
		}
	}
	return nil
}

// AbortOnlineDDL removes jobID's pending DDL entry from tableID inside tx,
// releases any pending tenant-type user entries through ddl, updates affected
// peer descriptors, and deletes dropped key spans.
func AbortOnlineDDL(tx ddl.Txn, tableID ids.ObjectID, jobID ids.JobID) error {
	descKey := catalog.DescriptorKey(tableID)
	raw, found, err := tx.Get(nil, descKey)
	if err != nil || !found {
		return err
	}
	desc, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		return err
	}
	oldTbl, ok := desc.(*catalog.Table)
	if !ok {
		return dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.Table", tableID, desc))
	}
	hasPending := false
	for _, p := range oldTbl.PendingDDL {
		if p != nil && p.DDLHeader().JobID == jobID {
			hasPending = true
			break
		}
	}
	if !hasPending {
		return nil
	}
	peerIDs, err := catalog.OnlineDDLPeerIDs(oldTbl, jobID)
	if err != nil {
		return dberr.Internal(err)
	}
	peers := make([]catalog.Descriptor, 0, len(peerIDs))
	for _, id := range peerIDs {
		praw, pfound, perr := tx.Get(nil, catalog.DescriptorKey(id))
		if perr != nil {
			return perr
		}
		if !pfound {
			return dberr.Internal(fmt.Errorf("online DDL peer descriptor %d for table %d job %s not found", id, tableID, jobID))
		}
		pdesc, derr := catalog.DecodeDescriptor(id, praw)
		if derr != nil {
			return derr
		}
		peers = append(peers, pdesc)
	}
	abortedTbl, updatedPeers, err := catalog.AbortOnlineDDL(oldTbl, jobID, peers)
	if err != nil {
		return err
	}
	encoded, err := catalog.EncodeDescriptor(abortedTbl)
	if err != nil {
		return err
	}
	if err := tx.Put(descKey, encoded); err != nil {
		return err
	}
	if err := ddl.RemovePendingTypeUsers(tx, oldTbl, jobID); err != nil {
		return err
	}
	for _, peer := range updatedPeers {
		penc, perr := catalog.EncodeDescriptor(peer)
		if perr != nil {
			return perr
		}
		if perr := tx.Put(catalog.DescriptorKey(peer.Object().ID), penc); perr != nil {
			return perr
		}
	}
	spans, err := catalog.DroppedSpans(oldTbl, abortedTbl)
	if err != nil {
		return err
	}
	for _, sp := range spans {
		if err := tx.DeleteRange(sp.Start, opt.Some(sp.End)); err != nil {
			return err
		}
	}
	return nil
}
