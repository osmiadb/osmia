package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// DDLJobPlan is a bound START JOB ALTER TABLE statement ready for Meta Shard
// registration.
type DDLJobPlan struct {
	NamespaceID catalog.ObjectID
	TableID     catalog.ObjectID
	Full        string
	FullIdent   dberr.Ident
	Old         *catalog.Table
	Op          DDLJobOp
}

func (*DDLJobPlan) bound()                                                          {}
func (s *DDLJobPlan) accept(v statementVisitors)                                    { v.schema.ddlJobPlan(s) }
func (*DDLJobPlan) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}

// DDLJobOp is the sealed set of bound online ALTER TABLE operations supported
// by StartJob.
type DDLJobOp interface {
	ddlJobOp()
}

// AddIndexJobOp binds START JOB ALTER TABLE <table> ADD INDEX (<column>).
type AddIndexJobOp struct {
	Column     catalog.ColumnID
	KeyVersion catalog.KeyVersion
}

// AddUniqueJobOp binds START JOB ALTER TABLE <table> ADD [CONSTRAINT <name>]
// UNIQUE (<columns>).
type AddUniqueJobOp struct {
	Name       string
	Columns    []catalog.ColumnID
	KeyVersion catalog.KeyVersion
}

// RebuildIndexJobOp binds START JOB ALTER TABLE <table> REBUILD INDEX
// (<column>).
type RebuildIndexJobOp struct {
	IndexID    catalog.IndexID
	KeyVersion catalog.KeyVersion
}

// RebuildUniqueJobOp binds START JOB ALTER TABLE <table> REBUILD CONSTRAINT
// <name>.
type RebuildUniqueJobOp struct {
	ConstraintID catalog.ConstraintID
	KeyVersion   catalog.KeyVersion
}

// AddCheckJobOp binds START JOB ALTER TABLE <table> ADD [CONSTRAINT <name>]
// CHECK (<condition>).
type AddCheckJobOp struct {
	Name      string
	Condition catalog.Expression
}

// SetNotNullJobOp binds START JOB ALTER TABLE <table> ALTER COLUMN <column>
// SET DATA TYPE <non_null_type>.
type SetNotNullJobOp struct {
	Column catalog.ColumnID
}

// SetColumnTenantTypeJobOp binds START JOB ALTER TABLE <table> ALTER COLUMN
// <column> SET DATA TYPE <as_string_tenant_type> (or Nullable thereof).
type SetColumnTenantTypeJobOp struct {
	Column     catalog.ColumnID
	Target     types.NominalTarget
	NullChange catalog.TenantNullChange
}

// BackfillColumnJobOp binds START JOB ALTER TABLE <table> ADD COLUMN <column>
// for a volatile DEFAULT, generated expression, or AUTO_INCREMENT column.
type BackfillColumnJobOp struct {
	Column catalog.Column
}

// AddLinkJobOp binds START JOB ALTER TABLE <table> ADD LINK <name> ...
// ENFORCED.
type AddLinkJobOp struct {
	Link catalog.Link
}

// AddOnDeleteJobOp binds START JOB ALTER TABLE <table> ADD ON DELETE ...
// EMIT INTO <queue_or_stream> ...
type AddOnDeleteJobOp struct {
	Hook catalog.OnDeleteEmit
}

func (AddIndexJobOp) ddlJobOp()            {}
func (AddUniqueJobOp) ddlJobOp()           {}
func (AddCheckJobOp) ddlJobOp()            {}
func (SetNotNullJobOp) ddlJobOp()          {}
func (SetColumnTenantTypeJobOp) ddlJobOp() {}
func (BackfillColumnJobOp) ddlJobOp()      {}
func (AddLinkJobOp) ddlJobOp()             {}
func (AddOnDeleteJobOp) ddlJobOp()         {}
func (RebuildIndexJobOp) ddlJobOp()        {}
func (RebuildUniqueJobOp) ddlJobOp()       {}

func isBuiltDDLJobAction(s *syntax.SchemaAlteration) bool {
	switch s.Action {
	case syntax.AlterAddColumn, syntax.AlterAddIndex, syntax.AlterRebuildIndex,
		syntax.AlterRebuildConstraint, syntax.AlterSetDataType, syntax.AlterAddLink,
		syntax.AlterAddOnDelete:
		return true
	case syntax.AlterAddConstraint:
		return s.Constraint != nil && (s.Constraint.Kind == syntax.ConstraintUnique || s.Constraint.Kind == syntax.ConstraintCheck)
	case syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterDropExpression,
		syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField,
		syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL, syntax.AlterDropIndex, syntax.AlterDropConstraint,
		syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterDropLink,
		syntax.AlterDropOnDelete:
		return false
	}
	return false
}

func bindStartJobAddColumn(b ddlBinder, a *alteration, col catalog.Column) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("ADD COLUMN")))
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op:          BackfillColumnJobOp{Column: col},
	}, nil
}

func bindStartJobAddLink(b ddlBinder, s *syntax.SchemaAlteration, a *alteration) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("ADD LINK")))
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	if err := b.addTableLink(a.def, s.Link, nil, a.full, map[uint64]int{}, a); err != nil {
		return nil, err
	}
	def, err := alteredTable(a)
	if err != nil {
		return nil, err
	}
	added := def.Links[len(def.Links)-1]
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op:          AddLinkJobOp{Link: added},
	}, nil
}

func bindStartJobAddOnDelete(b ddlBinder, s *syntax.SchemaAlteration, a *alteration) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("ADD ON DELETE")))
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	def, err := alteredTable(a)
	if err != nil {
		return nil, err
	}
	if err := bindOneOnDeleteEmit(b, def, a.full, s.OnDelete); err != nil {
		return nil, err
	}
	added := def.OnDeleteEmits[len(def.OnDeleteEmits)-1]
	added.ID = 0
	added.Stage = catalog.StageWriteOnly
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op:          AddOnDeleteJobOp{Hook: added},
	}, nil
}

func checkPendingOnDeleteDrop(t *catalog.Table, full, name string) error {
	for _, p := range t.PendingDDL {
		op, ok := p.(catalog.PendingAddOnDelete)
		if !ok {
			continue
		}
		if slices.ContainsFunc(t.OnDeleteEmits, func(h catalog.OnDeleteEmit) bool { return h.ID == op.HookID && h.Name == name }) {
			return jobInProgressErr(op.Header.JobID, full, dberr.Sprintf("DROP ON DELETE"))
		}
	}
	return nil
}

func checkPendingLinkDrop(t *catalog.Table, full, name string) error {
	for _, p := range t.PendingDDL {
		op, ok := p.(catalog.PendingAddLink)
		if !ok {
			continue
		}
		if slices.ContainsFunc(t.Links, func(l catalog.Link) bool { return l.ID == op.LinkID && l.Name == name }) {
			return jobInProgressErr(op.Header.JobID, full, dberr.Sprintf("DROP LINK"))
		}
	}
	return nil
}

func bindStartJobAddCheck(b ddlBinder, s *syntax.SchemaAlteration, a *alteration) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("ADD CHECK")))
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	if err := b.checkConstraints(a.def, []*syntax.Constraint{s.Constraint}, a.full); err != nil {
		return nil, err
	}
	def, err := alteredTable(a)
	if err != nil {
		return nil, err
	}
	added := def.Checks[len(def.Checks)-1]
	if err := checkTTLForAddedCheck(b, def, added, a.full); err != nil {
		return nil, err
	}
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op:          AddCheckJobOp{Name: added.Name, Condition: added.Condition},
	}, nil
}

func bindStartJobSetDataType(b ddlBinder, a *alteration, col catalog.Column, c typeChange) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("SET DATA TYPE")))
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	var op DDLJobOp
	if c.addsTenantRule {
		nc := catalog.TenantNullKeep
		switch {
		case c.refusesNull:
			nc = catalog.TenantNullForbid
		case c.allowsNull:
			nc = catalog.TenantNullAllow
		}
		op = SetColumnTenantTypeJobOp{
			Column:     col.ID,
			Target:     c.to.NonNull().NominalTarget(),
			NullChange: nc,
		}
	} else {
		op = SetNotNullJobOp{Column: col.ID}
	}
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op:          op,
	}, nil
}

func checkNoWriteOnlyIncomingOnCol(t *catalog.Table, colID catalog.ColumnID) error {
	check := func(targetUnique catalog.ConstraintID) error {
		for _, in := range t.IncomingTableLinks {
			if in.Stage == catalog.StageWriteOnly && in.TargetUnique == targetUnique {
				return slotErr(dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("cannot start SET DATA TYPE while incoming link %s.%s is in WRITE_ONLY stage", in.TableIdent(), in.LinkIdent())))
			}
		}
		return nil
	}
	if slices.Contains(t.PrimaryKey.Columns, colID) {
		if err := check(0); err != nil {
			return err
		}
	}
	for _, u := range t.Uniques {
		if u.Stage == catalog.StagePublic && slices.Contains(u.Columns, colID) {
			if err := check(u.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

func bindStartJobAddIndex(b ddlBinder, s *syntax.SchemaAlteration, a *alteration) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("ADD INDEX")))
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	def, err := alteredTable(a)
	if err != nil {
		return nil, err
	}
	decl := &syntax.CreateTable{Name: a.name, Indexes: []*syntax.IndexDef{{At: s.ActionAt, Column: s.Column}}}
	if err := indexes(def, decl, a.full); err != nil {
		return nil, err
	}
	added := def.Indexes[len(def.Indexes)-1]
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op:          AddIndexJobOp{Column: added.Column, KeyVersion: added.KeyVersion},
	}, nil
}

func bindStartJobAddUnique(b ddlBinder, s *syntax.SchemaAlteration, a *alteration) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("ADD UNIQUE")))
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	def, err := alteredTable(a)
	if err != nil {
		return nil, err
	}
	decl := &syntax.CreateTable{Name: a.name, Constraints: []*syntax.Constraint{s.Constraint}}
	if err := uniqueConstraints(def, decl, a.full); err != nil {
		return nil, err
	}
	added := def.Uniques[len(def.Uniques)-1]
	if err := checkTTLForColumns(b, def, added.Columns, a.full, "ADD UNIQUE"); err != nil {
		return nil, err
	}
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op: AddUniqueJobOp{
			Name:       added.Name,
			Columns:    slices.Clone(added.Columns),
			KeyVersion: added.KeyVersion,
		},
	}, nil
}

func bindStartJobRebuildIndex(b ddlBinder, s *syntax.SchemaAlteration, a *alteration) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("REBUILD INDEX")))
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	if err := rebuildIndex(s, a); err != nil {
		return nil, err
	}
	pos, err := columnOf(&oldTbl.ColumnSchema, s.Column, a.full)
	if err != nil {
		return nil, err
	}
	ix, ok := oldTbl.IndexOf(oldTbl.Columns[pos].ID)
	if !ok {
		return nil, notFoundIdent(catalog.ObjectIndex, dberr.Qualified(qualifiedIdent(a.full), dberr.IdentOf(oldTbl.Columns[pos])))
	}
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op: RebuildIndexJobOp{
			IndexID:    ix.ID,
			KeyVersion: catalog.NewEntryKeyVersion,
		},
	}, nil
}

func bindStartJobRebuildConstraint(b ddlBinder, s *syntax.SchemaAlteration, a *alteration) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	ns, _, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return nil, err
	}
	name := s.ConstraintName.Name
	i := slices.IndexFunc(oldTbl.Uniques, func(u catalog.Unique) bool {
		return u.Stage == catalog.StagePublic && u.Name == name
	})
	if i < 0 {
		if jid, pending := pendingDDLJobForConstraint(oldTbl, name); pending {
			return nil, slotErr(jobInProgressErr(jid, a.full, dberr.Sprintf("REBUILD CONSTRAINT")))
		}
		if err := rebuildConstraint(s, a); err != nil {
			return nil, err
		}
		return nil, notFoundIdent(catalog.ObjectConstraint, dberr.Qualified(qualifiedIdent(a.full), dberr.IdentOf(s.ConstraintName)))
	}
	oldU := oldTbl.Uniques[i]
	if len(oldTbl.PendingDDL) > 0 {
		return nil, slotErr(jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("REBUILD CONSTRAINT")))
	}
	return &DDLJobPlan{
		NamespaceID: ns,
		TableID:     oldTbl.ID,
		Full:        a.full,
		FullIdent:   qualifiedIdent(a.full),
		Old:         oldTbl,
		Op: RebuildUniqueJobOp{
			ConstraintID: oldU.ID,
			KeyVersion:   catalog.NewEntryKeyVersion,
		},
	}, nil
}

func pendingDDLJobForConstraint(t *catalog.Table, name string) (ids.JobID, bool) {
	uniqueNamed := func(id catalog.ConstraintID) bool {
		return slices.ContainsFunc(t.Uniques, func(u catalog.Unique) bool {
			return u.ID == id && u.Name == name
		})
	}
	checkNamed := func(id catalog.ConstraintID) bool {
		return slices.ContainsFunc(t.Checks, func(c catalog.Check) bool {
			return c.ID == id && c.Name == name
		})
	}
	for _, p := range t.PendingDDL {
		if p == nil {
			continue
		}
		hit := catalog.MatchPendingDDL(p, catalog.PendingDDLCases[bool]{
			AddIndex:            func(catalog.PendingAddIndex) bool { return false },
			AddUnique:           func(op catalog.PendingAddUnique) bool { return uniqueNamed(op.ConstraintID) },
			AddCheck:            func(op catalog.PendingAddCheck) bool { return checkNamed(op.ConstraintID) },
			AddLink:             func(catalog.PendingAddLink) bool { return false },
			AddOnDelete:         func(catalog.PendingAddOnDelete) bool { return false },
			SetNotNull:          func(catalog.PendingSetNotNull) bool { return false },
			SetColumnTenantType: func(catalog.PendingSetColumnTenantType) bool { return false },
			BackfillColumn:      func(catalog.PendingBackfillColumn) bool { return false },
			RebuildKey: func(op catalog.PendingRebuildKey) bool {
				if op.Target == nil {
					return false
				}
				return catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[bool]{
					Index:  func(catalog.RebuildIndexTarget) bool { return false },
					Unique: func(rt catalog.RebuildUniqueTarget) bool { return uniqueNamed(rt.ConstraintID) },
				})
			},
		})
		if hit {
			return p.DDLHeader().JobID, true
		}
	}
	return ids.JobID{}, false
}

func checkPendingConstraintDrop(t *catalog.Table, full, name string) error {
	if jid, ok := pendingDDLJobForConstraint(t, name); ok {
		return jobInProgressErr(jid, full, dberr.Sprintf("DROP CONSTRAINT"))
	}
	return nil
}

func oldTableOf(a *alteration) (*catalog.Table, error) {
	t, ok := a.old.table()
	if !ok {
		return nil, alteredTableErr(a)
	}
	return t, nil
}

func alteredTableErr(a *alteration) error {
	_, err := alteredTable(a)
	return err
}

// SlotError wraps a JOB_IN_PROGRESS table-slot conflict raised on the START
// JOB path so admission keeps slot occupancy distinct from statement bind
// errors while preserving partial authorization requirements.
type SlotError struct {
	Err error
}

func (e *SlotError) Error() string { return e.Err.Error() }
func (e *SlotError) Unwrap() error { return e.Err }

func slotErr(err error) error {
	if err == nil {
		return nil
	}
	return &SlotError{Err: err}
}

func pendingBackfillColumnJob(t *catalog.Table, colID catalog.ColumnID) (ids.JobID, bool) {
	for _, p := range t.PendingDDL {
		if op, ok := p.(catalog.PendingBackfillColumn); ok && op.ColumnID == colID {
			return op.Header.JobID, true
		}
	}
	return ids.JobID{}, false
}

func jobInProgressErr(jobID ids.JobID, full string, what dberr.Msg) error {
	return dberr.NewMsg(reasons.JobInProgress, dberr.Sprintf("%s on the table %s conflicts with active DDL job %s", what, qualifiedIdent(full), dberr.IdentOf(jobID)),
		dberr.FieldIdent(reasons.MetadataJobId, dberr.IdentOf(jobID)))
}

func pendingDDLJobForColumn(t *catalog.Table, colID catalog.ColumnID, dropIndexOnly bool) (ids.JobID, bool) {
	indexOnCol := func(id catalog.IndexID) bool {
		for _, ix := range t.Indexes {
			if ix.ID == id && ix.Column == colID {
				return true
			}
		}
		return false
	}
	uniqueOnCol := func(id catalog.ConstraintID) bool {
		for _, u := range t.Uniques {
			if u.ID == id && slices.Contains(u.Columns, colID) {
				return true
			}
		}
		return false
	}
	linkOnCol := func(id catalog.LinkID) bool {
		for _, l := range t.Links {
			if l.ID == id && slices.Contains(l.Columns, colID) {
				return true
			}
		}
		return false
	}
	for _, p := range t.PendingDDL {
		if p == nil {
			continue
		}
		hit := catalog.MatchPendingDDL(p, catalog.PendingDDLCases[bool]{
			AddIndex: func(op catalog.PendingAddIndex) bool {
				return indexOnCol(op.IndexID)
			},
			AddUnique: func(op catalog.PendingAddUnique) bool {
				return !dropIndexOnly && uniqueOnCol(op.ConstraintID)
			},
			AddCheck: func(catalog.PendingAddCheck) bool {
				return false
			},
			AddLink: func(op catalog.PendingAddLink) bool {
				return !dropIndexOnly && linkOnCol(op.LinkID)
			},
			AddOnDelete: func(catalog.PendingAddOnDelete) bool {
				return false
			},
			SetNotNull: func(op catalog.PendingSetNotNull) bool {
				return !dropIndexOnly && op.ColumnID == colID
			},
			SetColumnTenantType: func(op catalog.PendingSetColumnTenantType) bool {
				return !dropIndexOnly && op.ColumnID == colID
			},
			BackfillColumn: func(op catalog.PendingBackfillColumn) bool {
				return !dropIndexOnly && op.ColumnID == colID
			},
			RebuildKey: func(op catalog.PendingRebuildKey) bool {
				if op.Target == nil {
					return false
				}
				return catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[bool]{
					Index:  func(rt catalog.RebuildIndexTarget) bool { return indexOnCol(rt.IndexID) },
					Unique: func(rt catalog.RebuildUniqueTarget) bool { return !dropIndexOnly && uniqueOnCol(rt.ConstraintID) },
				})
			},
		})
		if hit {
			return p.DDLHeader().JobID, true
		}
	}
	return ids.JobID{}, false
}

func checkPendingIndexDrop(t *catalog.Table, full string, colID catalog.ColumnID) error {
	if jid, ok := pendingDDLJobForColumn(t, colID, true); ok {
		return jobInProgressErr(jid, full, dberr.Sprintf("DROP INDEX"))
	}
	return nil
}

func checkPendingColumnAlter(t *catalog.Table, full string, colID catalog.ColumnID, what dberr.Msg) error {
	if jid, ok := pendingDDLJobForColumn(t, colID, false); ok {
		return jobInProgressErr(jid, full, what)
	}
	return nil
}

// checkPendingDefaultChange fails with JOB_IN_PROGRESS when a pending job
// changes what the DEFAULT of the column colID must agree with: its NOT NULL,
// its type, or the values that a new column gets. A job that builds or
// rebuilds a key or a link over the column does not depend on the DEFAULT.
func checkPendingDefaultChange(t *catalog.Table, full string, colID catalog.ColumnID, what dberr.Msg) error {
	for _, p := range t.PendingDDL {
		if p == nil {
			continue
		}
		hit := catalog.MatchPendingDDL(p, catalog.PendingDDLCases[bool]{
			AddIndex:    func(catalog.PendingAddIndex) bool { return false },
			AddUnique:   func(catalog.PendingAddUnique) bool { return false },
			AddCheck:    func(catalog.PendingAddCheck) bool { return false },
			AddLink:     func(catalog.PendingAddLink) bool { return false },
			AddOnDelete: func(catalog.PendingAddOnDelete) bool { return false },
			SetNotNull: func(op catalog.PendingSetNotNull) bool {
				return op.ColumnID == colID
			},
			SetColumnTenantType: func(op catalog.PendingSetColumnTenantType) bool {
				return op.ColumnID == colID
			},
			BackfillColumn: func(op catalog.PendingBackfillColumn) bool {
				return op.ColumnID == colID
			},
			RebuildKey: func(catalog.PendingRebuildKey) bool { return false },
		})
		if hit {
			return jobInProgressErr(p.DDLHeader().JobID, full, what)
		}
	}
	return nil
}
