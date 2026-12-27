package catalog

import (
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// OnlineDDLStart is the closed set of operation specs accepted by BeginOnlineDDL.
type OnlineDDLStart interface {
	acceptOnlineDDLStart(onlineDDLStartVisitor)
}

type onlineDDLStartVisitor interface {
	addIndex(StartAddIndex)
	addUnique(StartAddUnique)
	addCheck(StartAddCheck)
	addLink(StartAddLink)
	addOnDelete(StartAddOnDelete)
	setNotNull(StartSetNotNull)
	setColumnTenantType(StartSetColumnTenantType)
	backfillColumn(StartBackfillColumn)
	rebuildKey(StartRebuildKey)
}

// StartAddIndex starts an online ADD INDEX on Column.
type StartAddIndex struct {
	Column     ColumnID
	KeyVersion KeyVersion
}

// StartAddUnique starts an online ADD UNIQUE constraint on Columns.
type StartAddUnique struct {
	Name       string
	Columns    []ColumnID
	KeyVersion KeyVersion
}

// StartAddCheck starts an online ADD CHECK constraint.
type StartAddCheck struct {
	Name      string
	Condition Expression
}

// StartAddLink starts an online ADD LINK ... ENFORCED. Link.ID and Link.Stage
// are assigned by BeginOnlineDDL.
type StartAddLink struct {
	Link Link
}

// StartAddOnDelete starts an online ADD ON DELETE EMIT INTO hook. Hook.ID and
// Hook.Stage are assigned by BeginOnlineDDL.
type StartAddOnDelete struct {
	Hook OnDeleteEmit
}

// StartSetNotNull starts an online ALTER COLUMN ... SET NOT NULL.
type StartSetNotNull struct {
	Column ColumnID
}

// StartSetColumnTenantType starts an online conversion of a STRING column to a
// STRING-backed tenant type.
type StartSetColumnTenantType struct {
	Column       ColumnID
	TenantTypeID ids.TenantTypeID
	Schema       string
	Name         string
	NullChange   TenantNullChange
}

// StartBackfillColumn starts an online ADD COLUMN backfill. Column.ID,
// Column.MaxFieldID, and Column.Stage are assigned by BeginOnlineDDL.
type StartBackfillColumn struct {
	Column Column
}

// StartRebuildKey starts an online rebuild of the existing public index or
// UNIQUE constraint named by Target at KeyVersion.
type StartRebuildKey struct {
	Target     RebuildKeyTarget
	KeyVersion KeyVersion
}

func (s StartAddIndex) acceptOnlineDDLStart(v onlineDDLStartVisitor)    { v.addIndex(s) }
func (s StartAddUnique) acceptOnlineDDLStart(v onlineDDLStartVisitor)   { v.addUnique(s) }
func (s StartAddCheck) acceptOnlineDDLStart(v onlineDDLStartVisitor)    { v.addCheck(s) }
func (s StartAddLink) acceptOnlineDDLStart(v onlineDDLStartVisitor)     { v.addLink(s) }
func (s StartAddOnDelete) acceptOnlineDDLStart(v onlineDDLStartVisitor) { v.addOnDelete(s) }
func (s StartSetNotNull) acceptOnlineDDLStart(v onlineDDLStartVisitor)  { v.setNotNull(s) }
func (s StartSetColumnTenantType) acceptOnlineDDLStart(v onlineDDLStartVisitor) {
	v.setColumnTenantType(s)
}
func (s StartBackfillColumn) acceptOnlineDDLStart(v onlineDDLStartVisitor) { v.backfillColumn(s) }
func (s StartRebuildKey) acceptOnlineDDLStart(v onlineDDLStartVisitor)     { v.rebuildKey(s) }

type onlineDDLStartErrVisitor struct {
	out *Table
	jid ids.JobID
	err error
}

func (v *onlineDDLStartErrVisitor) addIndex(s StartAddIndex) {
	v.err = beginAddIndex(v.out, v.jid, s)
}
func (v *onlineDDLStartErrVisitor) addUnique(s StartAddUnique) {
	v.err = beginAddUnique(v.out, v.jid, s)
}
func (v *onlineDDLStartErrVisitor) addCheck(s StartAddCheck) {
	v.err = beginAddCheck(v.out, v.jid, s)
}
func (v *onlineDDLStartErrVisitor) addLink(s StartAddLink) {
	v.err = beginAddLink(v.out, v.jid, s)
}
func (v *onlineDDLStartErrVisitor) addOnDelete(s StartAddOnDelete) {
	v.err = beginAddOnDelete(v.out, v.jid, s)
}
func (v *onlineDDLStartErrVisitor) setNotNull(s StartSetNotNull) {
	v.err = beginSetNotNull(v.out, v.jid, s)
}
func (v *onlineDDLStartErrVisitor) setColumnTenantType(s StartSetColumnTenantType) {
	v.err = beginSetColumnTenantType(v.out, v.jid, s)
}
func (v *onlineDDLStartErrVisitor) backfillColumn(s StartBackfillColumn) {
	v.err = beginBackfillColumn(v.out, v.jid, s)
}
func (v *onlineDDLStartErrVisitor) rebuildKey(s StartRebuildKey) {
	v.err = beginRebuildKey(v.out, v.jid, s)
}

func checkNoWriteOnlyIncoming(t *Table, targetUnique ConstraintID, what dberr.Msg) error {
	for _, in := range t.IncomingTableLinks {
		if in.Stage == StageWriteOnly && in.TargetUnique == targetUnique {
			return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("cannot start %s while incoming link %s.%s is in WRITE_ONLY stage", what, in.TableIdent(), in.LinkIdent()))
		}
	}
	return nil
}

// BeginOnlineDDL returns a clone of t with a new staged PendingDDL operation
// identified by jobID. It returns JOB_IN_PROGRESS when t already has an active
// PendingDDL or when a parent REBUILD CONSTRAINT / SET DATA TYPE conflicts
// with an IncomingTableLink in StageWriteOnly targeting that key.
func BeginOnlineDDL(t *Table, jobID ids.JobID, spec OnlineDDLStart) (*Table, error) {
	if t == nil {
		return nil, fmt.Errorf("begin online DDL: table is nil")
	}
	if jobID.IsZero() {
		return nil, fmt.Errorf("begin online DDL: job ID is zero")
	}
	if spec == nil {
		return nil, fmt.Errorf("begin online DDL: spec is nil")
	}
	out := t.Clone()
	v := &onlineDDLStartErrVisitor{out: out, jid: jobID}
	spec.acceptOnlineDDLStart(v)
	if v.err != nil {
		return nil, v.err
	}
	if err := out.validate(); err != nil {
		return nil, fmt.Errorf("begin online DDL: %w", err)
	}
	return out, nil
}

func checkTableDDLSlotFree(t *Table) error {
	if len(t.PendingDDL) > 0 {
		jid := t.PendingDDL[0].DDLHeader().JobID
		return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("table already has active DDL job %s", dberr.IdentOf(jid)),
			dberr.FieldIdent(reasons.MetadataJobId, dberr.IdentOf(jid)))
	}
	return nil
}

func beginAddIndex(out *Table, jobID ids.JobID, s StartAddIndex) error {
	if err := checkTableDDLSlotFree(out); err != nil {
		return err
	}
	if out.MaxIndexID == math.MaxUint32 {
		return fmt.Errorf("begin add index: table %d exhausted index IDs", out.ID)
	}
	kv := s.KeyVersion
	if kv == 0 {
		kv = NewEntryKeyVersion
	}
	out.MaxIndexID++
	id := out.MaxIndexID
	out.Indexes = append(out.Indexes, Index{ID: id, Column: s.Column, KeyVersion: kv, Stage: StageDeleteOnly})
	out.PendingDDL = append(out.PendingDDL, PendingAddIndex{
		Header:  PendingDDLHeader{JobID: jobID, Stage: StageDeleteOnly},
		IndexID: id,
	})
	return nil
}

func beginAddUnique(out *Table, jobID ids.JobID, s StartAddUnique) error {
	if err := checkTableDDLSlotFree(out); err != nil {
		return err
	}
	id, err := out.nextConstraintID(s.Name)
	if err != nil {
		return err
	}
	kv := s.KeyVersion
	if kv == 0 {
		kv = NewEntryKeyVersion
	}
	out.Uniques = append(out.Uniques, Unique{ID: id, Name: s.Name, Columns: slices.Clone(s.Columns), KeyVersion: kv, Stage: StageDeleteOnly})
	out.PendingDDL = append(out.PendingDDL, PendingAddUnique{
		Header:       PendingDDLHeader{JobID: jobID, Stage: StageDeleteOnly},
		ConstraintID: id,
	})
	return nil
}

func beginAddCheck(out *Table, jobID ids.JobID, s StartAddCheck) error {
	if err := checkTableDDLSlotFree(out); err != nil {
		return err
	}
	id, err := out.nextConstraintID(s.Name)
	if err != nil {
		return err
	}
	out.Checks = append(out.Checks, Check{ID: id, Name: s.Name, Condition: s.Condition, Stage: StageWriteOnly})
	out.PendingDDL = append(out.PendingDDL, PendingAddCheck{
		Header:       PendingDDLHeader{JobID: jobID, Stage: StageWriteOnly},
		ConstraintID: id,
	})
	return nil
}

func beginAddLink(out *Table, jobID ids.JobID, s StartAddLink) error {
	if err := checkTableDDLSlotFree(out); err != nil {
		return err
	}
	if !s.Link.Enforced {
		return fmt.Errorf("begin add link: online ADD LINK requires ENFORCED")
	}
	if out.MaxLinkID == math.MaxUint32 {
		return fmt.Errorf("begin add link: table %d exhausted link IDs", out.ID)
	}
	out.MaxLinkID++
	l := s.Link
	l.ID = out.MaxLinkID
	l.Columns = slices.Clone(l.Columns)
	l.Stage = StageWriteOnly
	out.Links = append(out.Links, l)
	if l.TargetTable == out.ID {
		out.AddIncomingTableLink(IncomingTableLink{
			ChildKind:    KindTable,
			Table:        out.ID,
			Link:         l.ID,
			TableName:    l.TargetSchema + "." + l.TargetName,
			LinkName:     l.Name,
			Enforced:     true,
			TargetUnique: l.TargetUnique,
			Stage:        StageWriteOnly,
		})
	}
	out.PendingDDL = append(out.PendingDDL, PendingAddLink{
		Header: PendingDDLHeader{JobID: jobID, Stage: StageWriteOnly},
		LinkID: l.ID,
	})
	return nil
}

func beginAddOnDelete(out *Table, jobID ids.JobID, s StartAddOnDelete) error {
	if err := checkTableDDLSlotFree(out); err != nil {
		return err
	}
	h := s.Hook
	h.TargetColumnIDs = slices.Clone(h.TargetColumnIDs)
	h.Values = slices.Clone(h.Values)
	h.ReferencedColumnIDs = slices.Clone(h.ReferencedColumnIDs)
	h.Stage = StageWriteOnly
	id, err := AddOnDeleteEmit(out, h)
	if err != nil {
		return err
	}
	out.PendingDDL = append(out.PendingDDL, PendingAddOnDelete{
		Header: PendingDDLHeader{JobID: jobID, Stage: StageWriteOnly},
		HookID: id,
	})
	return nil
}

func beginSetNotNull(out *Table, jobID ids.JobID, s StartSetNotNull) error {
	if err := checkTableDDLSlotFree(out); err != nil {
		return err
	}
	out.PendingDDL = append(out.PendingDDL, PendingSetNotNull{
		Header:   PendingDDLHeader{JobID: jobID, Stage: StageWriteOnly},
		ColumnID: s.Column,
	})
	return nil
}

func beginSetColumnTenantType(out *Table, jobID ids.JobID, s StartSetColumnTenantType) error {
	// Reject incoming WRITE_ONLY links targeting any key containing s.Column
	// before checking the table's own DDL slot so callers always receive the
	// incoming-link conflict when a child link is in flight.
	if slices.Contains(out.PrimaryKey.Columns, s.Column) {
		if err := checkNoWriteOnlyIncoming(out, 0, dberr.Const("SET DATA TYPE")); err != nil {
			return err
		}
	}
	for _, u := range out.Uniques {
		if u.Stage == StagePublic && slices.Contains(u.Columns, s.Column) {
			if err := checkNoWriteOnlyIncoming(out, u.ID, dberr.Const("SET DATA TYPE")); err != nil {
				return err
			}
		}
	}
	if err := checkTableDDLSlotFree(out); err != nil {
		return err
	}
	out.PendingDDL = append(out.PendingDDL, PendingSetColumnTenantType{
		Header:       PendingDDLHeader{JobID: jobID, Stage: StageWriteOnly},
		ColumnID:     s.Column,
		TenantTypeID: s.TenantTypeID,
		Schema:       s.Schema,
		Name:         s.Name,
		NullChange:   s.NullChange,
	})
	return nil
}

func beginBackfillColumn(out *Table, jobID ids.JobID, s StartBackfillColumn) error {
	if err := checkTableDDLSlotFree(out); err != nil {
		return err
	}
	if out.MaxColumnID == math.MaxUint32 {
		return fmt.Errorf("begin backfill column: table %d exhausted column IDs", out.ID)
	}
	typ, maxField, err := s.Column.Type.GiveFieldIDs(0)
	if err != nil {
		return fmt.Errorf("begin backfill column %q: %w", s.Column.Name, err)
	}
	out.MaxColumnID++
	c := s.Column
	c.ID = out.MaxColumnID
	c.Type = typ
	c.MaxFieldID = maxField
	c.OriginDefault = slices.Clone(c.OriginDefault)
	c.Stage = StageDeleteOnly
	out.Columns = append(out.Columns, c)
	out.PendingDDL = append(out.PendingDDL, PendingBackfillColumn{
		Header:   PendingDDLHeader{JobID: jobID, Stage: StageDeleteOnly},
		ColumnID: c.ID,
	})
	return nil
}

func beginRebuildKey(out *Table, jobID ids.JobID, s StartRebuildKey) error {
	if s.Target == nil {
		return fmt.Errorf("begin rebuild key: target is nil")
	}
	kv := s.KeyVersion
	if kv == 0 {
		kv = NewEntryKeyVersion
	}
	return MatchRebuildKeyTarget(s.Target, RebuildKeyTargetCases[error]{
		Index: func(rt RebuildIndexTarget) error {
			if err := checkTableDDLSlotFree(out); err != nil {
				return err
			}
			idx := slices.IndexFunc(out.Indexes, func(ix Index) bool {
				return ix.ID == rt.IndexID && ix.Stage == StagePublic
			})
			if idx < 0 {
				return fmt.Errorf("begin rebuild key: public index %d not found on table %d", rt.IndexID, out.ID)
			}
			if out.MaxIndexID == math.MaxUint32 {
				return fmt.Errorf("begin rebuild key: table %d exhausted index IDs", out.ID)
			}
			oldIx := out.Indexes[idx]
			out.MaxIndexID++
			shadowID := out.MaxIndexID
			out.Indexes = append(out.Indexes, Index{
				ID:         shadowID,
				Column:     oldIx.Column,
				KeyVersion: kv,
				Stage:      StageDeleteOnly,
			})
			out.PendingDDL = append(out.PendingDDL, PendingRebuildKey{
				Header:     PendingDDLHeader{JobID: jobID, Stage: StageDeleteOnly},
				Target:     RebuildIndexTarget{IndexID: shadowID},
				KeyVersion: kv,
			})
			return nil
		},
		Unique: func(rt RebuildUniqueTarget) error {
			idx := slices.IndexFunc(out.Uniques, func(u Unique) bool {
				return u.ID == rt.ConstraintID && u.Stage == StagePublic
			})
			if idx < 0 {
				return fmt.Errorf("begin rebuild key: public unique constraint %d not found on table %d", rt.ConstraintID, out.ID)
			}
			oldU := out.Uniques[idx]
			if err := checkNoWriteOnlyIncoming(out, oldU.ID, dberr.Const("REBUILD CONSTRAINT")); err != nil {
				return err
			}
			if err := checkTableDDLSlotFree(out); err != nil {
				return err
			}
			shadowID, err := out.nextConstraintID(oldU.Name)
			if err != nil {
				return err
			}
			out.Uniques = append(out.Uniques, Unique{
				ID:         shadowID,
				Name:       oldU.Name,
				Columns:    slices.Clone(oldU.Columns),
				KeyVersion: kv,
				Stage:      StageDeleteOnly,
			})
			out.PendingDDL = append(out.PendingDDL, PendingRebuildKey{
				Header:     PendingDDLHeader{JobID: jobID, Stage: StageDeleteOnly},
				Target:     RebuildUniqueTarget{ConstraintID: shadowID},
				KeyVersion: kv,
			})
			return nil
		},
	})
}

// PendingHeader returns the header of the pending DDL operation of jobID in t,
// and false when t has none.
func (t *Table) PendingHeader(jobID ids.JobID) (PendingDDLHeader, bool) {
	for _, p := range t.PendingDDL {
		if p != nil && p.DDLHeader().JobID == jobID {
			return p.DDLHeader(), true
		}
	}
	return PendingDDLHeader{}, false
}

func findPendingDDL(t *Table, jobID ids.JobID) (int, PendingDDL, error) {
	if t == nil {
		return -1, nil, fmt.Errorf("pending DDL lookup: table is nil")
	}
	if jobID.IsZero() {
		return -1, nil, fmt.Errorf("pending DDL lookup: job ID is zero")
	}
	idx := slices.IndexFunc(t.PendingDDL, func(p PendingDDL) bool {
		return p != nil && p.DDLHeader().JobID == jobID
	})
	if idx < 0 {
		return -1, nil, fmt.Errorf("pending DDL job %s not found on table %d", jobID, t.ID)
	}
	return idx, t.PendingDDL[idx], nil
}

// PromoteToWriteOnly returns a clone of t with jobID transitioned from
// StageDeleteOnly to StageWriteOnly on both its PendingDDL header and its
// staged element.
func PromoteToWriteOnly(t *Table, jobID ids.JobID) (*Table, error) {
	idx, p, err := findPendingDDL(t, jobID)
	if err != nil {
		return nil, err
	}
	h := p.DDLHeader()
	if h.Stage != StageDeleteOnly {
		return nil, fmt.Errorf("promote pending DDL %s on table %d: stage is %s, want DELETE_ONLY", jobID, t.ID, h.Stage)
	}
	out := t.Clone()
	h.Stage = StageWriteOnly
	out.PendingDDL[idx] = p.withHeader(h)
	err = MatchPendingDDL(p, PendingDDLCases[error]{
		AddIndex: func(op PendingAddIndex) error {
			return setIndexStage(out, op.IndexID, StageWriteOnly)
		},
		AddUnique: func(op PendingAddUnique) error {
			return setUniqueStage(out, op.ConstraintID, StageWriteOnly)
		},
		AddCheck: func(PendingAddCheck) error {
			return fmt.Errorf("pending add_check cannot promote from DELETE_ONLY")
		},
		AddLink: func(PendingAddLink) error {
			return fmt.Errorf("pending add_link cannot promote from DELETE_ONLY")
		},
		AddOnDelete: func(PendingAddOnDelete) error {
			return fmt.Errorf("pending add_on_delete cannot promote from DELETE_ONLY")
		},
		SetNotNull: func(PendingSetNotNull) error {
			return fmt.Errorf("pending set_not_null cannot promote from DELETE_ONLY")
		},
		SetColumnTenantType: func(PendingSetColumnTenantType) error {
			return fmt.Errorf("pending set_column_tenant_type cannot promote from DELETE_ONLY")
		},
		BackfillColumn: func(op PendingBackfillColumn) error {
			pos, found := out.ColumnIndex(op.ColumnID)
			if !found {
				return fmt.Errorf("column %d not found on table %d", op.ColumnID, out.ID)
			}
			out.Columns[pos].Stage = StageWriteOnly
			return nil
		},
		RebuildKey: func(op PendingRebuildKey) error {
			return MatchRebuildKeyTarget(op.Target, RebuildKeyTargetCases[error]{
				Index:  func(rt RebuildIndexTarget) error { return setIndexStage(out, rt.IndexID, StageWriteOnly) },
				Unique: func(rt RebuildUniqueTarget) error { return setUniqueStage(out, rt.ConstraintID, StageWriteOnly) },
			})
		},
	})
	if err != nil {
		return nil, err
	}
	if err := out.validate(); err != nil {
		return nil, fmt.Errorf("promote pending DDL %s: %w", jobID, err)
	}
	return out, nil
}

// SetPendingDDLPaused returns a clone of t with Paused set to paused and
// StopSeq incremented by one on jobID's PendingDDL header.
func SetPendingDDLPaused(t *Table, jobID ids.JobID, paused bool) (*Table, error) {
	idx, p, err := findPendingDDL(t, jobID)
	if err != nil {
		return nil, err
	}
	h := p.DDLHeader()
	if h.StopSeq == math.MaxUint64 {
		return nil, fmt.Errorf("set pending DDL %s paused: stop_seq exhausted", jobID)
	}
	out := t.Clone()
	h.Paused = paused
	h.StopSeq++
	out.PendingDDL[idx] = p.withHeader(h)
	if err := out.validate(); err != nil {
		return nil, fmt.Errorf("set pending DDL %s paused: %w", jobID, err)
	}
	return out, nil
}

// FinalizeOnlineDDL returns a clone of t with jobID promoted from
// StageWriteOnly to StagePublic and removed from PendingDDL, along with cloned
// modified peer descriptors (updated IncomingTableLink stages for ADD LINK or
// re-pointed Link.TargetUnique references across *Table, *Stream, and *Queue
// peers for REBUILD CONSTRAINT). Duplicate peer IDs, nil peers, peers with
// t.ID, missing or kind-mismatched peers, and missing matching links return an
// error.
func FinalizeOnlineDDL(t *Table, jobID ids.JobID, peers []Descriptor) (*Table, []Descriptor, error) {
	idx, p, err := findPendingDDL(t, jobID)
	if err != nil {
		return nil, nil, err
	}
	peerByID, err := indexOnlineDDLPeers(t.ID, peers)
	if err != nil {
		return nil, nil, fmt.Errorf("finalize pending DDL %s: %w", jobID, err)
	}
	h := p.DDLHeader()
	if h.Stage != StageWriteOnly {
		return nil, nil, fmt.Errorf("finalize pending DDL %s on table %d: stage is %s, want WRITE_ONLY", jobID, t.ID, h.Stage)
	}
	out := t.Clone()
	out.PendingDDL = slices.Delete(out.PendingDDL, idx, idx+1)
	var updatedPeers []Descriptor
	err = MatchPendingDDL(p, PendingDDLCases[error]{
		AddIndex: func(op PendingAddIndex) error {
			return setIndexStage(out, op.IndexID, StagePublic)
		},
		AddUnique: func(op PendingAddUnique) error {
			return setUniqueStage(out, op.ConstraintID, StagePublic)
		},
		AddCheck: func(op PendingAddCheck) error {
			i := slices.IndexFunc(out.Checks, func(c Check) bool { return c.ID == op.ConstraintID })
			if i < 0 {
				return fmt.Errorf("CHECK constraint %d not found on table %d", op.ConstraintID, out.ID)
			}
			out.Checks[i].Stage = StagePublic
			return nil
		},
		AddLink: func(op PendingAddLink) error {
			i := slices.IndexFunc(out.Links, func(l Link) bool { return l.ID == op.LinkID })
			if i < 0 {
				return fmt.Errorf("link %d not found on table %d", op.LinkID, out.ID)
			}
			l := out.Links[i]
			out.Links[i].Stage = StagePublic
			if l.TargetTable == out.ID {
				ii, err := findIncomingTableLink(out, out.ID, l, StageWriteOnly)
				if err != nil {
					return err
				}
				out.IncomingTableLinks[ii].Stage = StagePublic
				return nil
			}
			peer, ok := peerByID[l.TargetTable]
			if !ok {
				return fmt.Errorf("parent table peer %d not found for link %d", l.TargetTable, l.ID)
			}
			parent, ok := asTablePeer(peer)
			if !ok {
				return fmt.Errorf("parent peer %d for link %d is %s, want %s", l.TargetTable, l.ID, peer.Object().Kind, KindTable)
			}
			cp := parent.Clone()
			ii, err := findIncomingTableLink(cp, out.ID, l, StageWriteOnly)
			if err != nil {
				return err
			}
			cp.IncomingTableLinks[ii].Stage = StagePublic
			updatedPeers = append(updatedPeers, cp)
			return nil
		},
		AddOnDelete: func(op PendingAddOnDelete) error {
			i := slices.IndexFunc(out.OnDeleteEmits, func(h OnDeleteEmit) bool { return h.ID == op.HookID })
			if i < 0 {
				return fmt.Errorf("delete hook %d not found on table %d", op.HookID, out.ID)
			}
			h := out.OnDeleteEmits[i]
			out.OnDeleteEmits[i].Stage = StagePublic
			kind, targetID, ok := OnDeleteEmitTargetID(h.Target)
			if !ok {
				return fmt.Errorf("delete hook %d on table %d has unsupported target %T", op.HookID, out.ID, h.Target)
			}
			peer, ok := peerByID[targetID]
			if !ok {
				return fmt.Errorf("target %s peer %d not found for delete hook %d", kind, targetID, op.HookID)
			}
			if peer.Object().Kind != kind {
				return fmt.Errorf("target peer %d for delete hook %d is %s, want %s", targetID, op.HookID, peer.Object().Kind, kind)
			}
			cp, err := SetIncomingDeleteHookStage(peer, out.ID, op.HookID, StageWriteOnly, StagePublic)
			if err != nil {
				return err
			}
			updatedPeers = append(updatedPeers, cp)
			return nil
		},
		SetNotNull: func(op PendingSetNotNull) error {
			pos, found := out.ColumnIndex(op.ColumnID)
			if !found {
				return fmt.Errorf("column %d not found on table %d", op.ColumnID, out.ID)
			}
			out.Columns[pos].Type = out.Columns[pos].Type.NonNull()
			return nil
		},
		SetColumnTenantType: func(op PendingSetColumnTenantType) error {
			nt, err := resolvePendingTenantTarget(op, "finalize set_column_tenant_type")
			if err != nil {
				return err
			}
			pos, found := out.ColumnIndex(op.ColumnID)
			if !found {
				return fmt.Errorf("column %d not found on table %d", op.ColumnID, out.ID)
			}
			cur := out.Columns[pos].Type
			if cur.Kind() != types.String {
				return fmt.Errorf("column %d has type %s, want STRING or Nullable(STRING)", op.ColumnID, cur)
			}
			next := types.NominalOf(nt, types.Of(types.String))
			wantNull := cur.Nullable()
			switch op.NullChange {
			case TenantNullKeep:
			case TenantNullForbid:
				wantNull = false
			case TenantNullAllow:
				wantNull = true
			}
			if wantNull {
				next, err = types.NullableOf(next)
				if err != nil {
					return err
				}
			}
			out.Columns[pos].Type = next
			return nil
		},
		BackfillColumn: func(op PendingBackfillColumn) error {
			pos, found := out.ColumnIndex(op.ColumnID)
			if !found {
				return fmt.Errorf("column %d not found on table %d", op.ColumnID, out.ID)
			}
			out.Columns[pos].Stage = StagePublic
			out.Columns[pos].HasOriginDefault = false
			return nil
		},
		RebuildKey: func(op PendingRebuildKey) error {
			return MatchRebuildKeyTarget(op.Target, RebuildKeyTargetCases[error]{
				Index: func(rt RebuildIndexTarget) error {
					si, oi, err := rebuildIndexCounterparts(out, rt.IndexID)
					if err != nil {
						return err
					}
					out.Indexes[si].Stage = StagePublic
					out.Indexes = slices.Delete(out.Indexes, oi, oi+1)
					return nil
				},
				Unique: func(rt RebuildUniqueTarget) error {
					si, oi, err := rebuildUniqueCounterparts(out, rt.ConstraintID)
					if err != nil {
						return err
					}
					shadow := out.Uniques[si]
					oldID := out.Uniques[oi].ID
					out.Uniques[si].Stage = StagePublic
					out.Uniques = slices.Delete(out.Uniques, oi, oi+1)
					// Re-point self-links on out.
					for i := range out.Links {
						if out.Links[i].TargetTable == out.ID && out.Links[i].TargetUnique == oldID {
							out.Links[i].TargetUnique = shadow.ID
						}
					}
					// Re-point incoming links on out and across every referenced peer descriptor.
					clonedByID := map[ObjectID]Descriptor{}
					for i := range out.IncomingTableLinks {
						in := out.IncomingTableLinks[i]
						if in.TargetUnique != oldID {
							continue
						}
						out.IncomingTableLinks[i].TargetUnique = shadow.ID
						if in.ChildKind == KindTable && in.Table == out.ID {
							hasSelf := slices.ContainsFunc(out.Links, func(l Link) bool {
								return l.ID == in.Link && l.TargetTable == out.ID && l.TargetUnique == shadow.ID
							})
							if !hasSelf {
								return fmt.Errorf("self link %d targeting unique %d not found on table %d", in.Link, oldID, out.ID)
							}
							continue
						}
						cp, already := clonedByID[in.Table]
						if !already {
							peer, ok := peerByID[in.Table]
							if !ok {
								return fmt.Errorf("child peer %d not found for incoming link %d targeting unique %d", in.Table, in.Link, oldID)
							}
							if peer.Object().Kind != in.ChildKind {
								return fmt.Errorf("child peer %d for incoming link %d is %s, want %s", in.Table, in.Link, peer.Object().Kind, in.ChildKind)
							}
							cp, ok = cloneLinkPeer(peer)
							if !ok {
								return fmt.Errorf("child peer %d for incoming link %d is %s, which cannot carry links", in.Table, in.Link, peer.Object().Kind)
							}
							clonedByID[in.Table] = cp
							updatedPeers = append(updatedPeers, cp)
						}
						cs, ok := ColumnSchemaOf(cp)
						if !ok {
							return fmt.Errorf("child peer %d has no column schema", in.Table)
						}
						li := slices.IndexFunc(cs.Links, func(l Link) bool {
							return l.ID == in.Link && l.TargetTable == out.ID && l.TargetUnique == oldID
						})
						if li < 0 {
							return fmt.Errorf("child peer %d is missing link %d targeting table %d unique %d", in.Table, in.Link, out.ID, oldID)
						}
						cs.Links[li].TargetUnique = shadow.ID
					}
					return nil
				},
			})
		},
	})
	if err != nil {
		return nil, nil, err
	}
	if err := out.validate(); err != nil {
		return nil, nil, fmt.Errorf("finalize pending DDL %s: %w", jobID, err)
	}
	for _, peer := range updatedPeers {
		if err := peer.validate(); err != nil {
			return nil, nil, fmt.Errorf("finalize pending DDL %s peer %d: %w", jobID, peer.Object().ID, err)
		}
	}
	return out, updatedPeers, nil
}

// AbortOnlineDDL returns a clone of t with jobID and its staged elements
// removed, preserving MaxColumnID, MaxIndexID, MaxConstraintID, and MaxLinkID.
// For PendingAddLink, matching IncomingTableLinks are removed from self or the
// cloned modified parent *Table peer returned in updatedPeers. Duplicate peer
// IDs, nil peers, peers with t.ID, missing or non-table parent peers, and
// missing matching IncomingTableLinks return an error.
func AbortOnlineDDL(t *Table, jobID ids.JobID, peers []Descriptor) (*Table, []Descriptor, error) {
	idx, p, err := findPendingDDL(t, jobID)
	if err != nil {
		return nil, nil, err
	}
	peerByID, err := indexOnlineDDLPeers(t.ID, peers)
	if err != nil {
		return nil, nil, fmt.Errorf("abort pending DDL %s: %w", jobID, err)
	}
	out := t.Clone()
	out.PendingDDL = slices.Delete(out.PendingDDL, idx, idx+1)
	var updatedPeers []Descriptor
	err = MatchPendingDDL(p, PendingDDLCases[error]{
		AddIndex: func(op PendingAddIndex) error {
			out.Indexes = slices.DeleteFunc(out.Indexes, func(ix Index) bool { return ix.ID == op.IndexID })
			return nil
		},
		AddUnique: func(op PendingAddUnique) error {
			out.Uniques = slices.DeleteFunc(out.Uniques, func(u Unique) bool { return u.ID == op.ConstraintID })
			return nil
		},
		AddCheck: func(op PendingAddCheck) error {
			out.Checks = slices.DeleteFunc(out.Checks, func(c Check) bool { return c.ID == op.ConstraintID })
			return nil
		},
		AddLink: func(op PendingAddLink) error {
			i := slices.IndexFunc(out.Links, func(l Link) bool { return l.ID == op.LinkID })
			if i < 0 {
				return fmt.Errorf("link %d not found on table %d", op.LinkID, out.ID)
			}
			l := out.Links[i]
			out.Links = slices.Delete(out.Links, i, i+1)
			if l.TargetTable == out.ID {
				if _, err := findIncomingTableLink(out, out.ID, l, StageWriteOnly); err != nil {
					return err
				}
				out.RemoveIncomingTableLink(out.ID, l.ID)
				return nil
			}
			peer, ok := peerByID[l.TargetTable]
			if !ok {
				return fmt.Errorf("parent table peer %d not found for link %d", l.TargetTable, l.ID)
			}
			parent, ok := asTablePeer(peer)
			if !ok {
				return fmt.Errorf("parent peer %d for link %d is %s, want %s", l.TargetTable, l.ID, peer.Object().Kind, KindTable)
			}
			cp := parent.Clone()
			if _, err := findIncomingTableLink(cp, out.ID, l, StageWriteOnly); err != nil {
				return err
			}
			cp.RemoveIncomingTableLink(out.ID, l.ID)
			updatedPeers = append(updatedPeers, cp)
			return nil
		},
		AddOnDelete: func(op PendingAddOnDelete) error {
			i := slices.IndexFunc(out.OnDeleteEmits, func(h OnDeleteEmit) bool { return h.ID == op.HookID })
			if i < 0 {
				return fmt.Errorf("delete hook %d not found on table %d", op.HookID, out.ID)
			}
			h := out.OnDeleteEmits[i]
			out.OnDeleteEmits = slices.Delete(out.OnDeleteEmits, i, i+1)
			kind, targetID, ok := OnDeleteEmitTargetID(h.Target)
			if !ok {
				return fmt.Errorf("delete hook %d on table %d has unsupported target %T", op.HookID, out.ID, h.Target)
			}
			peer, ok := peerByID[targetID]
			if !ok {
				return fmt.Errorf("target %s peer %d not found for delete hook %d", kind, targetID, op.HookID)
			}
			if peer.Object().Kind != kind {
				return fmt.Errorf("target peer %d for delete hook %d is %s, want %s", targetID, op.HookID, peer.Object().Kind, kind)
			}
			cp, removed := RemoveIncomingDeleteHook(peer, out.ID, op.HookID)
			if !removed {
				return fmt.Errorf("incoming delete hook (%d, %d) not found on %s %d", out.ID, op.HookID, kind, targetID)
			}
			updatedPeers = append(updatedPeers, cp)
			return nil
		},
		SetNotNull:          func(PendingSetNotNull) error { return nil },
		SetColumnTenantType: func(PendingSetColumnTenantType) error { return nil },
		BackfillColumn: func(op PendingBackfillColumn) error {
			out.Columns = slices.DeleteFunc(out.Columns, func(c Column) bool { return c.ID == op.ColumnID })
			return nil
		},
		RebuildKey: func(op PendingRebuildKey) error {
			return MatchRebuildKeyTarget(op.Target, RebuildKeyTargetCases[error]{
				Index: func(rt RebuildIndexTarget) error {
					out.Indexes = slices.DeleteFunc(out.Indexes, func(ix Index) bool { return ix.ID == rt.IndexID })
					return nil
				},
				Unique: func(rt RebuildUniqueTarget) error {
					out.Uniques = slices.DeleteFunc(out.Uniques, func(u Unique) bool { return u.ID == rt.ConstraintID })
					return nil
				},
			})
		},
	})
	if err != nil {
		return nil, nil, err
	}
	if err := out.validate(); err != nil {
		return nil, nil, fmt.Errorf("abort pending DDL %s: %w", jobID, err)
	}
	for _, peer := range updatedPeers {
		if err := peer.validate(); err != nil {
			return nil, nil, fmt.Errorf("abort pending DDL %s peer %d: %w", jobID, peer.Object().ID, err)
		}
	}
	return out, updatedPeers, nil
}

// WriteColumnType returns the effective column type enforced on new writes to
// colID in t, applying any StageWriteOnly PendingSetNotNull or
// PendingSetColumnTenantType targeting colID.
func WriteColumnType(t *Table, colID ColumnID) (types.Type, error) {
	if t == nil {
		return types.Type{}, fmt.Errorf("write column type: table is nil")
	}
	pos, found := t.ColumnIndex(colID)
	if !found {
		return types.Type{}, fmt.Errorf("write column type: column %d not found on table %d", colID, t.ID)
	}
	typ := t.Columns[pos].Type
	for _, p := range t.PendingDDL {
		if p == nil || p.DDLHeader().Stage != StageWriteOnly {
			continue
		}
		var err error
		typ = MatchPendingDDL(p, PendingDDLCases[types.Type]{
			AddIndex:    func(PendingAddIndex) types.Type { return typ },
			AddUnique:   func(PendingAddUnique) types.Type { return typ },
			AddCheck:    func(PendingAddCheck) types.Type { return typ },
			AddLink:     func(PendingAddLink) types.Type { return typ },
			AddOnDelete: func(PendingAddOnDelete) types.Type { return typ },
			SetNotNull: func(op PendingSetNotNull) types.Type {
				if op.ColumnID == colID {
					return typ.NonNull()
				}
				return typ
			},
			SetColumnTenantType: func(op PendingSetColumnTenantType) types.Type {
				if op.ColumnID != colID {
					return typ
				}
				nt, e := resolvePendingTenantTarget(op, "write column type")
				if e != nil {
					err = e
					return typ
				}
				if typ.Kind() != types.String {
					err = fmt.Errorf("write column type: column %d has type %s, want STRING or Nullable(STRING)", colID, typ)
					return typ
				}
				next := types.NominalOf(nt, types.Of(types.String))
				if op.NullChange == TenantNullKeep && typ.Nullable() {
					next, err = types.NullableOf(next)
				}
				return next
			},
			BackfillColumn: func(PendingBackfillColumn) types.Type { return typ },
			RebuildKey:     func(PendingRebuildKey) types.Type { return typ },
		})
		if err != nil {
			return types.Type{}, err
		}
	}
	return typ, nil
}

func resolvePendingTenantTarget(op PendingSetColumnTenantType, what string) (types.NominalTarget, error) {
	nt := op.Target()
	if !nt.IsTenant || nt.ID == 0 || nt.Schema == "" || nt.Name == "" {
		return types.NominalTarget{}, fmt.Errorf("%s %d: invalid tenant nominal target %+v", what, op.TenantTypeID, nt)
	}
	if err := types.CheckName("schema", nt.Schema); err != nil {
		return types.NominalTarget{}, fmt.Errorf("%s %d: %w", what, op.TenantTypeID, err)
	}
	if err := types.CheckName("type", nt.Name); err != nil {
		return types.NominalTarget{}, fmt.Errorf("%s %d: %w", what, op.TenantTypeID, err)
	}
	return nt, nil
}

// OnlineDDLPeerIDs returns the deduplicated IDs of peer descriptors (other
// than t.ID) that finalizing or aborting jobID on t touches. It returns an
// error if jobID is missing from t.PendingDDL or if a referenced link,
// rebuild target, or public counterpart is missing or inconsistent.
func OnlineDDLPeerIDs(t *Table, jobID ids.JobID) ([]ObjectID, error) {
	_, p, err := findPendingDDL(t, jobID)
	if err != nil {
		return nil, err
	}
	var peerIDs []ObjectID
	addPeer := func(id ObjectID) {
		if id == t.ID || slices.Contains(peerIDs, id) {
			return
		}
		peerIDs = append(peerIDs, id)
	}
	err = MatchPendingDDL(p, PendingDDLCases[error]{
		AddIndex:            func(PendingAddIndex) error { return nil },
		AddUnique:           func(PendingAddUnique) error { return nil },
		AddCheck:            func(PendingAddCheck) error { return nil },
		SetNotNull:          func(PendingSetNotNull) error { return nil },
		SetColumnTenantType: func(PendingSetColumnTenantType) error { return nil },
		BackfillColumn:      func(PendingBackfillColumn) error { return nil },
		AddLink: func(op PendingAddLink) error {
			i := slices.IndexFunc(t.Links, func(l Link) bool { return l.ID == op.LinkID })
			if i < 0 {
				return fmt.Errorf("link %d not found on table %d", op.LinkID, t.ID)
			}
			target := t.Links[i].TargetTable
			if target == 0 {
				return fmt.Errorf("link %d on table %d has zero target table", op.LinkID, t.ID)
			}
			addPeer(target)
			return nil
		},
		AddOnDelete: func(op PendingAddOnDelete) error {
			i := slices.IndexFunc(t.OnDeleteEmits, func(h OnDeleteEmit) bool { return h.ID == op.HookID })
			if i < 0 {
				return fmt.Errorf("delete hook %d not found on table %d", op.HookID, t.ID)
			}
			_, targetID, ok := OnDeleteEmitTargetID(t.OnDeleteEmits[i].Target)
			if !ok || targetID == 0 {
				return fmt.Errorf("delete hook %d on table %d has invalid target %T", op.HookID, t.ID, t.OnDeleteEmits[i].Target)
			}
			addPeer(targetID)
			return nil
		},
		RebuildKey: func(op PendingRebuildKey) error {
			if op.Target == nil {
				return fmt.Errorf("pending rebuild_key has nil target on table %d", t.ID)
			}
			return MatchRebuildKeyTarget(op.Target, RebuildKeyTargetCases[error]{
				Index: func(rt RebuildIndexTarget) error {
					_, _, err := rebuildIndexCounterparts(t, rt.IndexID)
					return err
				},
				Unique: func(rt RebuildUniqueTarget) error {
					_, oi, err := rebuildUniqueCounterparts(t, rt.ConstraintID)
					if err != nil {
						return err
					}
					oldID := t.Uniques[oi].ID
					for _, in := range t.IncomingTableLinks {
						if in.TargetUnique != oldID {
							continue
						}
						if in.Table == 0 {
							return fmt.Errorf("incoming link %d targeting unique %d on table %d has zero table ID", in.Link, oldID, t.ID)
						}
						addPeer(in.Table)
					}
					return nil
				},
			})
		},
	})
	if err != nil {
		return nil, fmt.Errorf("online DDL peer IDs for job %s: %w", jobID, err)
	}
	return peerIDs, nil
}

func rebuildIndexCounterparts(t *Table, shadowID IndexID) (shadowIdx, publicIdx int, err error) {
	si := slices.IndexFunc(t.Indexes, func(ix Index) bool { return ix.ID == shadowID })
	if si < 0 {
		return -1, -1, fmt.Errorf("shadow index %d not found on table %d", shadowID, t.ID)
	}
	shadow := t.Indexes[si]
	oi := slices.IndexFunc(t.Indexes, func(ix Index) bool {
		return ix.ID != shadow.ID && ix.Stage == StagePublic && ix.Column == shadow.Column
	})
	if oi < 0 {
		return -1, -1, fmt.Errorf("public index for shadow index %d not found on table %d", shadowID, t.ID)
	}
	return si, oi, nil
}

func rebuildUniqueCounterparts(t *Table, shadowID ConstraintID) (shadowIdx, publicIdx int, err error) {
	si := slices.IndexFunc(t.Uniques, func(u Unique) bool { return u.ID == shadowID })
	if si < 0 {
		return -1, -1, fmt.Errorf("shadow unique constraint %d not found on table %d", shadowID, t.ID)
	}
	shadow := t.Uniques[si]
	oi := slices.IndexFunc(t.Uniques, func(u Unique) bool {
		return u.ID != shadow.ID && u.Stage == StagePublic && u.Name == shadow.Name && slices.Equal(u.Columns, shadow.Columns)
	})
	if oi < 0 {
		return -1, -1, fmt.Errorf("public unique constraint for shadow %d not found on table %d", shadowID, t.ID)
	}
	return si, oi, nil
}

func setIndexStage(t *Table, id IndexID, stage SchemaStage) error {
	i := slices.IndexFunc(t.Indexes, func(ix Index) bool { return ix.ID == id })
	if i < 0 {
		return fmt.Errorf("index %d not found on table %d", id, t.ID)
	}
	t.Indexes[i].Stage = stage
	return nil
}

func setUniqueStage(t *Table, id ConstraintID, stage SchemaStage) error {
	i := slices.IndexFunc(t.Uniques, func(u Unique) bool { return u.ID == id })
	if i < 0 {
		return fmt.Errorf("unique constraint %d not found on table %d", id, t.ID)
	}
	t.Uniques[i].Stage = stage
	return nil
}

func indexOnlineDDLPeers(primaryID ObjectID, peers []Descriptor) (map[ObjectID]Descriptor, error) {
	if len(peers) == 0 {
		return nil, nil
	}
	byID := make(map[ObjectID]Descriptor, len(peers))
	for i, peer := range peers {
		if peer == nil {
			return nil, fmt.Errorf("peer descriptor %d is nil", i)
		}
		target := peer.Object()
		if target.ID == primaryID {
			return nil, fmt.Errorf("peer descriptor %d duplicates primary table %d", i, primaryID)
		}
		if _, dup := byID[target.ID]; dup {
			return nil, fmt.Errorf("duplicate peer descriptor ID %d", target.ID)
		}
		byID[target.ID] = peer
	}
	return byID, nil
}

func asTablePeer(d Descriptor) (*Table, bool) {
	tbl := MatchDescriptor(d, DescriptorCases[*Table]{
		Namespace:   func(*Namespace) *Table { return nil },
		NominalType: func(*NominalType) *Table { return nil },
		Table:       func(t *Table) *Table { return t },
		Stream:      func(*Stream) *Table { return nil },
		Queue:       func(*Queue) *Table { return nil },
		Consumer:    func(*Consumer) *Table { return nil },
		Schedule:    func(*Schedule) *Table { return nil },
	})
	return tbl, tbl != nil
}

func cloneLinkPeer(d Descriptor) (Descriptor, bool) {
	cp := MatchDescriptor(d, DescriptorCases[Descriptor]{
		Namespace:   func(*Namespace) Descriptor { return nil },
		NominalType: func(*NominalType) Descriptor { return nil },
		Table:       func(t *Table) Descriptor { return t.Clone() },
		Stream:      func(s *Stream) Descriptor { return s.Clone() },
		Queue:       func(q *Queue) Descriptor { return q.Clone() },
		Consumer:    func(*Consumer) Descriptor { return nil },
		Schedule:    func(*Schedule) Descriptor { return nil },
	})
	return cp, cp != nil
}

func findIncomingTableLink(t *Table, childID ObjectID, l Link, wantStage SchemaStage) (int, error) {
	i := slices.IndexFunc(t.IncomingTableLinks, func(in IncomingTableLink) bool {
		return in.ChildKind == KindTable && in.Table == childID && in.Link == l.ID
	})
	if i < 0 {
		return -1, fmt.Errorf("incoming link (%d, %d) not found on table %d", childID, l.ID, t.ID)
	}
	in := t.IncomingTableLinks[i]
	if in.Enforced != l.Enforced || in.TargetUnique != l.TargetUnique {
		return -1, fmt.Errorf("incoming link (%d, %d) on table %d disagrees with link metadata", childID, l.ID, t.ID)
	}
	if in.Stage != wantStage {
		return -1, fmt.Errorf("incoming link (%d, %d) on table %d has stage %s, want %s", childID, l.ID, t.ID, in.Stage, wantStage)
	}
	return i, nil
}
