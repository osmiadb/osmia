package ddl

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The functions of this file are the only writers of the descriptors that an
// online DDL job changes: the table, its peers, and the nominal type that a
// pending tenant-type conversion uses. Each takes the transaction of the
// caller, which decides whether the job may move, and commits.

// StageOnline attaches the pending operation spec of jobID to the table id,
// whose name with its namespace is full. The new definition passes the limits
// of the catalog, as putDefinition checks them. It registers nominal types
// referenced by new staged columns and records pending tenant-type conversion
// users.
func StageOnline(tx Txn, id catalog.ObjectID, full string, jobID ids.JobID, spec catalog.OnlineDDLStart) error {
	old, found, err := OnlineTable(tx, id)
	if err != nil {
		return err
	}
	if !found {
		return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the table %s does not exist", qualifiedIdent(full)))
	}
	def, err := catalog.BeginOnlineDDL(old, jobID, spec)
	if err != nil {
		return err
	}
	if err := putDefinition(tx, def, full); err != nil {
		return err
	}
	if err := syncTypeUsers(tx, columnsUser{kind: catalog.KindTable, id: old.ID, full: full, cols: old.Columns}, columnsUser{kind: catalog.KindTable, id: def.ID, full: full, cols: def.Columns}); err != nil {
		return err
	}
	for _, p := range def.PendingDDL {
		if p == nil || p.DDLHeader().JobID != jobID {
			continue
		}
		switch op := p.(type) {
		case catalog.PendingSetColumnTenantType:
			if err := addPendingTypeUser(tx, op.Target(), id, op.ColumnID, full); err != nil {
				return err
			}
		case catalog.PendingAddLink:
			if err := addPendingIncomingLink(tx, def, id, full, op.LinkID); err != nil {
				return err
			}
		case catalog.PendingAddOnDelete:
			if err := addPendingIncomingDeleteHook(tx, def, id, op.HookID); err != nil {
				return err
			}
		}
	}
	return nil
}

// addPendingIncomingLink records a StageWriteOnly IncomingTableLink on the
// parent table descriptor of a non-self online ADD LINK ... ENFORCED.
func addPendingIncomingLink(tx Txn, def *catalog.Table, childID catalog.ObjectID, childFull string, linkID catalog.LinkID) error {
	l, found := def.LinkByID(linkID)
	if !found {
		return dberr.Internal(fmt.Errorf("pending link %d missing on table %d", linkID, childID))
	}
	if l.TargetTable == childID {
		return nil
	}
	parent, found, err := OnlineTable(tx, l.TargetTable)
	if err != nil {
		return err
	}
	if !found {
		return dberr.Internal(fmt.Errorf("parent table %d for pending link %d not found", l.TargetTable, linkID))
	}
	cp := parent.Clone()
	cp.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind:    catalog.KindTable,
		Table:        childID,
		Link:         l.ID,
		TableName:    childFull,
		LinkName:     l.Name,
		Enforced:     true,
		TargetUnique: l.TargetUnique,
		Stage:        catalog.StageWriteOnly,
	})
	return putDefinition(tx, cp, l.TargetSchema+"."+l.TargetName)
}

// addPendingIncomingDeleteHook records a StageWriteOnly IncomingDeleteHook on
// the target Stream or Queue descriptor of an online ADD ON DELETE.
func addPendingIncomingDeleteHook(tx Txn, def *catalog.Table, tableID catalog.ObjectID, hookID ids.DeleteHookID) error {
	i := slices.IndexFunc(def.OnDeleteEmits, func(h catalog.OnDeleteEmit) bool { return h.ID == hookID })
	if i < 0 {
		return dberr.Internal(fmt.Errorf("pending delete hook %d missing on table %d", hookID, tableID))
	}
	tk, err := hookTargetKeyOf(def.OnDeleteEmits[i])
	if err != nil {
		return err
	}
	cur, err := loadHookTarget(tx, tk)
	if err != nil {
		return err
	}
	next, added, err := catalog.AddIncomingDeleteHook(cur, catalog.IncomingDeleteHook{
		Table: tableID,
		Hook:  hookID,
		Stage: catalog.StageWriteOnly,
	})
	if err != nil {
		return err
	}
	if !added {
		return nil
	}
	return putEventHookTarget(tx, next)
}

// OnlineTable returns the definition of the table id, and false when the
// catalog has none.
func OnlineTable(tx Txn, id catalog.ObjectID) (*catalog.Table, bool, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil || !found {
		return nil, false, err
	}
	def, ok := d.(*catalog.Table)
	if !ok {
		return nil, false, dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.Table", id, d))
	}
	return def, true, nil
}

// PromoteOnline moves jobID of the table old to the write-only stage. name is
// the name of the table for the error of a limit of the catalog.
func PromoteOnline(tx Txn, old *catalog.Table, jobID ids.JobID, name dberr.Ident) error {
	def, err := catalog.PromoteToWriteOnly(old, jobID)
	if err != nil {
		return err
	}
	return putNamed(tx, def, name)
}

// SetOnlinePaused writes the pause flag of jobID in the table old, and returns
// the header of the job after the change. name is the name of the table for
// the error of a limit of the catalog.
func SetOnlinePaused(tx Txn, old *catalog.Table, jobID ids.JobID, paused bool, name dberr.Ident) (catalog.PendingDDLHeader, error) {
	def, err := catalog.SetPendingDDLPaused(old, jobID, paused)
	if err != nil {
		return catalog.PendingDDLHeader{}, err
	}
	hdr, ok := def.PendingHeader(jobID)
	if !ok {
		return catalog.PendingDDLHeader{}, dberr.Internal(fmt.Errorf("pending DDL job %s vanished from table %d", jobID, def.ID))
	}
	return hdr, putNamed(tx, def, name)
}

// FinalizeOnline makes the element of jobID in the table old public, updates
// the affected peers, and removes the dropped keys. The job ends here, so the
// write does not check the limits of the catalog.
func FinalizeOnline(tx Txn, old *catalog.Table, jobID ids.JobID) error {
	peers, err := onlinePeers(tx, old, jobID)
	if err != nil {
		return err
	}
	if err := checkPendingTenantType(tx, old, jobID); err != nil {
		return err
	}
	def, updated, err := catalog.FinalizeOnlineDDL(old, jobID, peers)
	if err != nil {
		return err
	}
	return replaceOnline(tx, old, def, updated)
}

// AbortOnline removes jobID and its staged elements from the table id,
// releases its pending tenant-type user, updates the affected peers, and
// removes the dropped keys. A table that is gone or does not hold the job is
// left as it is.
func AbortOnline(tx Txn, id catalog.ObjectID, jobID ids.JobID) error {
	old, found, err := OnlineTable(tx, id)
	if err != nil || !found {
		return err
	}
	if _, pending := old.PendingHeader(jobID); !pending {
		return nil
	}
	peers, err := onlinePeers(tx, old, jobID)
	if err != nil {
		return err
	}
	def, updated, err := catalog.AbortOnlineDDL(old, jobID, peers)
	if err != nil {
		return err
	}
	if err := removePendingTypeUsers(tx, old, jobID); err != nil {
		return err
	}
	if err := syncTypeUsers(tx, columnsUser{kind: catalog.KindTable, id: old.ID, cols: old.Columns}, columnsUser{kind: catalog.KindTable, id: def.ID, cols: def.Columns}); err != nil {
		return err
	}
	return replaceOnline(tx, old, def, updated)
}

// replaceOnline writes def and its updated peers in place of old without a
// check of the limits, and removes the keys that the change takes away.
func replaceOnline(tx Txn, old, def *catalog.Table, peers []catalog.Descriptor) error {
	for _, d := range append([]catalog.Descriptor{def}, peers...) {
		encoded, err := catalog.EncodeDescriptor(d)
		if err != nil {
			return err
		}
		if err := tx.Put(catalog.DescriptorKey(d.Object().ID), encoded); err != nil {
			return err
		}
	}
	spans, err := catalog.DroppedSpans(old, def)
	if err != nil {
		return err
	}
	return deleteSpans(tx, spans)
}

// onlinePeers returns the definitions of the peers that jobID of t changes.
func onlinePeers(tx Txn, t *catalog.Table, jobID ids.JobID) ([]catalog.Descriptor, error) {
	peerIDs, err := catalog.OnlineDDLPeerIDs(t, jobID)
	if err != nil {
		return nil, dberr.Internal(err)
	}
	peers := make([]catalog.Descriptor, 0, len(peerIDs))
	for _, id := range peerIDs {
		d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, dberr.Internal(fmt.Errorf("online DDL peer descriptor %d for table %d job %s not found", id, t.ID, jobID))
		}
		peers = append(peers, d)
	}
	return peers, nil
}

// pendingType returns the nominal type of the pending conversion op of the
// table id.
func pendingType(tx Txn, op catalog.PendingSetColumnTenantType, id catalog.ObjectID) (*catalog.NominalType, error) {
	typeID := catalog.ObjectID(op.TenantTypeID)
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(typeID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, dberr.Internal(fmt.Errorf("nominal type %d referenced by pending DDL job %s on table %d not found", typeID, op.DDLHeader().JobID, id))
	}
	nt, ok := d.(*catalog.NominalType)
	if !ok {
		return nil, dberr.Internal(fmt.Errorf("descriptor %d is %T, want *catalog.NominalType", typeID, d))
	}
	return nt, nil
}

// checkPendingTenantType checks that the type of a pending tenant-type
// conversion of jobID is still a tenant type over STRING.
func checkPendingTenantType(tx Txn, t *catalog.Table, jobID ids.JobID) error {
	for _, p := range t.PendingDDL {
		op, ok := p.(catalog.PendingSetColumnTenantType)
		if !ok || op.DDLHeader().JobID != jobID {
			continue
		}
		nt, err := pendingType(tx, op, t.ID)
		if err != nil {
			return err
		}
		if !nt.IsTenant || nt.Base.Kind() != types.String {
			return dberr.Internal(fmt.Errorf("descriptor %d for pending DDL job %s is not a STRING tenant type", op.TenantTypeID, jobID))
		}
	}
	return nil
}

// addPendingTypeUser records tableID.colID as a user of the STRING-backed
// tenant nominal type target while an online conversion job is pending.
func addPendingTypeUser(tx Txn, target types.NominalTarget, tableID catalog.ObjectID, colID catalog.ColumnID, tableFull string) error {
	typeIdent := types.NominalOf(target, types.Of(types.String)).NominalIdent()
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(target.ID)
	if err != nil {
		return err
	}
	if !found {
		return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the type %s does not exist", typeIdent),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectNominalType),
			dberr.FieldIdent(reasons.MetadataObjectName, typeIdent))
	}
	nt, ok := d.(*catalog.NominalType)
	if !ok || !nt.IsTenant || nt.Base.Kind() != types.String {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type %s is not a tenant type over STRING", typeIdent))
	}
	nt = nt.Clone()
	nt.AddUser(catalog.TypeUser{UserKind: catalog.KindTable, Table: tableID, Column: colID, TableName: tableFull})
	return putDefinition(tx, nt, target.FullName())
}

// removePendingTypeUsers removes the pending tenant-type user entries of jobID
// of tbl from each referenced nominal type.
func removePendingTypeUsers(tx Txn, tbl *catalog.Table, jobID ids.JobID) error {
	for _, p := range tbl.PendingDDL {
		op, ok := p.(catalog.PendingSetColumnTenantType)
		if !ok || op.DDLHeader().JobID != jobID {
			continue
		}
		nt, err := pendingType(tx, op, tbl.ID)
		if err != nil {
			return err
		}
		nt = nt.Clone()
		nt.RemoveUser(tbl.ID, op.ColumnID)
		if err := putDefinition(tx, nt, op.Target().FullName()); err != nil {
			return err
		}
	}
	return nil
}
