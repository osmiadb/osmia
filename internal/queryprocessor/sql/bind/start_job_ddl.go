package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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

func (AddIndexJobOp) ddlJobOp() {}

func isBuiltDDLJobAction(a syntax.AlterAction) bool {
	return a == syntax.AlterAddIndex
}

func bindStartJobAddIndex(b alterBinder, s *syntax.SchemaAlteration, a *alteration) (*DDLJobPlan, error) {
	oldTbl, err := oldTableOf(a)
	if err != nil {
		return nil, err
	}
	if len(oldTbl.PendingDDL) > 0 {
		return nil, jobInProgressErr(oldTbl.PendingDDL[0].DDLHeader().JobID, a.full, dberr.Sprintf("ADD INDEX"))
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
