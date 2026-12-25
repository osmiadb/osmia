package jobcheck

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/history"
)

// PendingExceptions records schema elements on one table backed by an active
// (RUNNING or PAUSED) PendingDDL entry so state validation can waive only
// missing un-backfilled entries while still rejecting dangling or duplicate
// entries and premature StagePublic transitions.
type PendingExceptions struct {
	indexes         map[catalog.IndexID]bool
	uniques         map[catalog.ConstraintID]bool
	checks          map[catalog.ConstraintID]bool
	links           map[catalog.LinkID]bool
	columns         map[catalog.ColumnID]bool
	allowZeroRowIDs bool
}

// HasIndex reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasIndex(id catalog.IndexID) bool { return p.indexes[id] }

// HasUnique reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasUnique(id catalog.ConstraintID) bool { return p.uniques[id] }

// HasCheck reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasCheck(id catalog.ConstraintID) bool { return p.checks[id] }

// HasLink reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasLink(id catalog.LinkID) bool { return p.links[id] }

// HasColumn reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasColumn(id catalog.ColumnID) bool { return p.columns[id] }

// AllowZeroRowIDs reports whether un-backfilled SHARED rows may still carry
// row ID 0 because every index on the table is pending backfill.
func (p PendingExceptions) AllowZeroRowIDs() bool { return p.allowZeroRowIDs }

func stateTX5(format string, args ...any) history.Violation {
	return history.Violation{
		Check:     history.CheckNameState,
		Invariant: "TX-5",
		Message:   fmt.Sprintf(format, args...),
	}
}

// PendingExceptionsOf validates t.PendingDDL headers (and matching 0x06 job
// records when checkJobRecords is true), rejects non-public schema elements
// lacking an unfinished PendingDDL, and returns the eligible partial-backfill
// exception set.
func PendingExceptionsOf(t *catalog.Table, jobs map[ids.JobID]jobfmt.JobRecord, checkJobRecords bool) (PendingExceptions, []history.Violation) {
	pe := PendingExceptions{
		indexes: map[catalog.IndexID]bool{},
		uniques: map[catalog.ConstraintID]bool{},
		checks:  map[catalog.ConstraintID]bool{},
		links:   map[catalog.LinkID]bool{},
		columns: map[catalog.ColumnID]bool{},
	}
	var vs []history.Violation
	for _, p := range t.PendingDDL {
		if p == nil {
			continue
		}
		hdr := p.DDLHeader()
		if checkJobRecords {
			rec, ok := jobs[hdr.JobID]
			if !ok {
				vs = append(vs, stateTX5("the table %d pending DDL %s has no job record", t.ID, hdr.JobID))
				continue
			}
			if rec.State() != jobfmt.JobStateRunning && rec.State() != jobfmt.JobStatePaused {
				vs = append(vs, stateTX5("the table %d pending DDL %s references non-active job in state %s", t.ID, hdr.JobID, rec.State()))
				continue
			}
			if rec.StopSeq != hdr.StopSeq || (rec.State() == jobfmt.JobStatePaused) != hdr.Paused {
				vs = append(vs, stateTX5("the table %d pending DDL %s header disagrees with job record (state=%s stop_seq=%d)", t.ID, hdr.JobID, rec.State(), rec.StopSeq))
			}
		}
		catalog.MatchPendingDDL(p, catalog.PendingDDLCases[struct{}]{
			AddIndex:            func(op catalog.PendingAddIndex) struct{} { pe.indexes[op.IndexID] = true; return struct{}{} },
			AddUnique:           func(op catalog.PendingAddUnique) struct{} { pe.uniques[op.ConstraintID] = true; return struct{}{} },
			AddCheck:            func(op catalog.PendingAddCheck) struct{} { pe.checks[op.ConstraintID] = true; return struct{}{} },
			AddLink:             func(op catalog.PendingAddLink) struct{} { pe.links[op.LinkID] = true; return struct{}{} },
			SetNotNull:          func(catalog.PendingSetNotNull) struct{} { return struct{}{} },
			SetColumnTenantType: func(catalog.PendingSetColumnTenantType) struct{} { return struct{}{} },
			BackfillColumn:      func(op catalog.PendingBackfillColumn) struct{} { pe.columns[op.ColumnID] = true; return struct{}{} },
			RebuildKey: func(op catalog.PendingRebuildKey) struct{} {
				if op.Target == nil {
					return struct{}{}
				}
				catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[struct{}]{
					Index:  func(rt catalog.RebuildIndexTarget) struct{} { pe.indexes[rt.IndexID] = true; return struct{}{} },
					Unique: func(rt catalog.RebuildUniqueTarget) struct{} { pe.uniques[rt.ConstraintID] = true; return struct{}{} },
				})
				return struct{}{}
			},
		})
	}
	for _, ix := range t.Indexes {
		if ix.Stage != catalog.StagePublic && !pe.indexes[ix.ID] {
			vs = append(vs, stateTX5("the table %d has non-public index %d with no unfinished PendingDDL", t.ID, ix.ID))
		}
	}
	for _, u := range t.Uniques {
		if u.Stage != catalog.StagePublic && !pe.uniques[u.ID] {
			vs = append(vs, stateTX5("the table %d has non-public unique constraint %s with no unfinished PendingDDL", t.ID, u.Name))
		}
	}
	for _, ck := range t.Checks {
		if ck.Stage != catalog.StagePublic && !pe.checks[ck.ID] {
			vs = append(vs, stateTX5("the table %d has non-public CHECK constraint %s with no unfinished PendingDDL", t.ID, ck.Name))
		}
	}
	for _, lnk := range t.Links {
		if lnk.Stage != catalog.StagePublic && !pe.links[lnk.ID] {
			vs = append(vs, stateTX5("the table %d has non-public link %s with no unfinished PendingDDL", t.ID, lnk.Name))
		}
	}
	for _, col := range t.Columns {
		if col.Stage != catalog.StagePublic && !pe.columns[col.ID] {
			vs = append(vs, stateTX5("the table %d has non-public column %s with no unfinished PendingDDL", t.ID, col.Name))
		}
	}
	if t.Shared && len(t.Indexes) > 0 {
		allPending := true
		for _, ix := range t.Indexes {
			if !pe.indexes[ix.ID] {
				allPending = false
				break
			}
		}
		pe.allowZeroRowIDs = allPending
	}
	return pe, vs
}
