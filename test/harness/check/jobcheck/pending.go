package jobcheck

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/history"
)

type pendingElem struct {
	stage   catalog.SchemaStage
	jobID   ids.JobID
	cursors map[ids.ShardID]jobfmt.ProgressCursor
}

// PendingExceptions records schema elements on one table backed by an active
// (RUNNING or PAUSED) PendingDDL entry so state validation can waive only
// missing un-backfilled rows (using 0x27 progress cursors and rowID == 0 on
// SHARED tables) while strictly checking already-backfilled rows and rejecting
// dangling or duplicate entries and premature StagePublic transitions.
type PendingExceptions struct {
	tableID         ids.ObjectID
	tenantTypeID    ids.TenantTypeID
	shared          bool
	indexes         map[catalog.IndexID]pendingElem
	uniques         map[catalog.ConstraintID]pendingElem
	checks          map[catalog.ConstraintID]pendingElem
	links           map[catalog.LinkID]pendingElem
	columns         map[catalog.ColumnID]pendingElem
	allowZeroRowIDs bool
	zeroRowIDJob    opt.Val[pendingElem]
}

// HasIndex reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasIndex(id catalog.IndexID) bool {
	_, ok := p.indexes[id]
	return ok
}

// HasUnique reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasUnique(id catalog.ConstraintID) bool {
	_, ok := p.uniques[id]
	return ok
}

// HasCheck reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasCheck(id catalog.ConstraintID) bool {
	_, ok := p.checks[id]
	return ok
}

// HasLink reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasLink(id catalog.LinkID) bool {
	_, ok := p.links[id]
	return ok
}

// HasColumn reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasColumn(id catalog.ColumnID) bool {
	_, ok := p.columns[id]
	return ok
}

// AllowZeroRowIDs reports whether un-backfilled SHARED rows may still carry
// row ID 0 because every index on the table is pending backfill.
func (p PendingExceptions) AllowZeroRowIDs() bool { return p.allowZeroRowIDs }

// MayLackIndex reports whether row rawKey (with internal rowID) on shard may
// legally omit entries of pending index id.
func (p PendingExceptions) MayLackIndex(id catalog.IndexID, shard ids.ShardID, rawKey []byte, rowID uint64) bool {
	el, ok := p.indexes[id]
	if !ok {
		return false
	}
	if el.stage == catalog.StageDeleteOnly {
		return true
	}
	// On a SHARED table, rowID == 0 marks a row not yet backfilled unless the
	// 0x27 cursor has already advanced past rawKey.
	if p.shared && rowID == 0 {
		return p.afterCursor(el, shard, rawKey)
	}
	if p.shared && rowID != 0 {
		return false
	}
	return p.afterCursor(el, shard, rawKey)
}

// MayLackUnique reports whether row rawKey on shard may legally omit entries
// or uniqueness enforcement of pending unique constraint id.
func (p PendingExceptions) MayLackUnique(id catalog.ConstraintID, shard ids.ShardID, rawKey []byte) bool {
	el, ok := p.uniques[id]
	if !ok {
		return false
	}
	if el.stage == catalog.StageDeleteOnly {
		return true
	}
	return p.afterCursor(el, shard, rawKey)
}

// MayLackCheck reports whether row rawKey on shard may legally skip pending
// CHECK constraint id.
func (p PendingExceptions) MayLackCheck(id catalog.ConstraintID, shard ids.ShardID, rawKey []byte) bool {
	el, ok := p.checks[id]
	if !ok {
		return false
	}
	if el.stage == catalog.StageDeleteOnly {
		return true
	}
	return p.afterCursor(el, shard, rawKey)
}

// MayLackLink reports whether row rawKey on shard may legally skip pending
// ENFORCED link id.
func (p PendingExceptions) MayLackLink(id catalog.LinkID, shard ids.ShardID, rawKey []byte) bool {
	el, ok := p.links[id]
	if !ok {
		return false
	}
	if el.stage == catalog.StageDeleteOnly {
		return true
	}
	return p.afterCursor(el, shard, rawKey)
}

// MayLackColumn reports whether row rawKey on shard may legally omit a
// physically absent field of pending column id.
func (p PendingExceptions) MayLackColumn(id catalog.ColumnID, shard ids.ShardID, rawKey []byte) bool {
	el, ok := p.columns[id]
	if !ok {
		return false
	}
	if el.stage == catalog.StageDeleteOnly {
		return true
	}
	return p.afterCursor(el, shard, rawKey)
}

// MayLackZeroRowID reports whether row rawKey on shard may legally carry
// row ID 0 while every index on a SHARED table is pending backfill.
func (p PendingExceptions) MayLackZeroRowID(shard ids.ShardID, rawKey []byte) bool {
	if !p.allowZeroRowIDs {
		return false
	}
	el, has := p.zeroRowIDJob.Get()
	if !has {
		return true
	}
	if el.stage == catalog.StageDeleteOnly {
		return true
	}
	return p.afterCursor(el, shard, rawKey)
}

func (p PendingExceptions) afterCursor(el pendingElem, shard ids.ShardID, rawKey []byte) bool {
	if len(el.cursors) == 0 {
		return true
	}
	cur, ok := el.cursors[shard]
	if !ok {
		cur, ok = el.cursors[shardmap.GlobalID]
	}
	if !ok {
		cur, ok = el.cursors[""]
	}
	if !ok {
		return true
	}
	switch c := cur.(type) {
	case jobfmt.CursorNotStarted, jobfmt.CursorAfterTenant:
		return true
	case jobfmt.CursorBucketDone:
		return c.ThroughBucket < keyspace.BucketCount-1
	case jobfmt.CursorAfterRow:
		kt := keyspace.NoTenant()
		if tid, hasTID := c.TenantID.Get(); hasTID {
			kt = keyspace.ForTenant(p.tenantTypeID, tid)
		}
		lastKey, err := codec.TableRowKeyFromPK(p.tableID, kt, c.PrimaryKey)
		if err != nil {
			return false
		}
		return bytes.Compare(rawKey, lastKey) > 0
	default:
		return false
	}
}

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
// exception set without per-shard progress cursors.
func PendingExceptionsOf(t *catalog.Table, jobs map[ids.JobID]jobfmt.JobRecord, checkJobRecords bool) (PendingExceptions, []history.Violation) {
	return PendingExceptionsWithProgress(t, jobs, nil, checkJobRecords)
}

// PendingExceptionsWithProgress validates t.PendingDDL headers and builds the
// eligible per-row partial-backfill exception set using progressByShard
// (mapping shard ID -> job ID -> latest 0x27 JobProgress).
func PendingExceptionsWithProgress(
	t *catalog.Table,
	jobs map[ids.JobID]jobfmt.JobRecord,
	progressByShard map[ids.ShardID]map[ids.JobID]jobfmt.JobProgress,
	checkJobRecords bool,
) (PendingExceptions, []history.Violation) {
	pe := PendingExceptions{
		tableID:      t.ID,
		tenantTypeID: t.TenantTypeID(),
		shared:       t.Shared,
		indexes:      map[catalog.IndexID]pendingElem{},
		uniques:      map[catalog.ConstraintID]pendingElem{},
		checks:       map[catalog.ConstraintID]pendingElem{},
		links:        map[catalog.LinkID]pendingElem{},
		columns:      map[catalog.ColumnID]pendingElem{},
	}
	cursorsFor := func(jid ids.JobID) map[ids.ShardID]jobfmt.ProgressCursor {
		if len(progressByShard) == 0 {
			return nil
		}
		var out map[ids.ShardID]jobfmt.ProgressCursor
		for _, sid := range slices.Sorted(maps.Keys(progressByShard)) {
			prog, ok := progressByShard[sid][jid]
			if !ok {
				continue
			}
			if out == nil {
				out = map[ids.ShardID]jobfmt.ProgressCursor{}
			}
			out[sid] = prog.Cursor
		}
		return out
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
		el := pendingElem{stage: hdr.Stage, jobID: hdr.JobID, cursors: cursorsFor(hdr.JobID)}
		catalog.MatchPendingDDL(p, catalog.PendingDDLCases[struct{}]{
			AddIndex:            func(op catalog.PendingAddIndex) struct{} { pe.indexes[op.IndexID] = el; return struct{}{} },
			AddUnique:           func(op catalog.PendingAddUnique) struct{} { pe.uniques[op.ConstraintID] = el; return struct{}{} },
			AddCheck:            func(op catalog.PendingAddCheck) struct{} { pe.checks[op.ConstraintID] = el; return struct{}{} },
			AddLink:             func(op catalog.PendingAddLink) struct{} { pe.links[op.LinkID] = el; return struct{}{} },
			SetNotNull:          func(catalog.PendingSetNotNull) struct{} { return struct{}{} },
			SetColumnTenantType: func(catalog.PendingSetColumnTenantType) struct{} { return struct{}{} },
			BackfillColumn:      func(op catalog.PendingBackfillColumn) struct{} { pe.columns[op.ColumnID] = el; return struct{}{} },
			RebuildKey: func(op catalog.PendingRebuildKey) struct{} {
				if op.Target == nil {
					return struct{}{}
				}
				catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[struct{}]{
					Index:  func(rt catalog.RebuildIndexTarget) struct{} { pe.indexes[rt.IndexID] = el; return struct{}{} },
					Unique: func(rt catalog.RebuildUniqueTarget) struct{} { pe.uniques[rt.ConstraintID] = el; return struct{}{} },
				})
				return struct{}{}
			},
		})
	}
	for _, ix := range t.Indexes {
		if ix.Stage != catalog.StagePublic && !pe.HasIndex(ix.ID) {
			vs = append(vs, stateTX5("the table %d has non-public index %d with no unfinished PendingDDL", t.ID, ix.ID))
		}
	}
	for _, u := range t.Uniques {
		if u.Stage != catalog.StagePublic && !pe.HasUnique(u.ID) {
			vs = append(vs, stateTX5("the table %d has non-public unique constraint %s with no unfinished PendingDDL", t.ID, u.Name))
		}
	}
	for _, ck := range t.Checks {
		if ck.Stage != catalog.StagePublic && !pe.HasCheck(ck.ID) {
			vs = append(vs, stateTX5("the table %d has non-public CHECK constraint %s with no unfinished PendingDDL", t.ID, ck.Name))
		}
	}
	for _, lnk := range t.Links {
		if lnk.Stage != catalog.StagePublic && !pe.HasLink(lnk.ID) {
			vs = append(vs, stateTX5("the table %d has non-public link %s with no unfinished PendingDDL", t.ID, lnk.Name))
		}
	}
	for _, col := range t.Columns {
		if col.Stage != catalog.StagePublic && !pe.HasColumn(col.ID) {
			vs = append(vs, stateTX5("the table %d has non-public column %s with no unfinished PendingDDL", t.ID, col.Name))
		}
	}
	if t.Shared && len(t.Indexes) > 0 {
		allPending := true
		for _, ix := range t.Indexes {
			if !pe.HasIndex(ix.ID) {
				allPending = false
				break
			}
		}
		pe.allowZeroRowIDs = allPending
		if allPending && len(t.Indexes) == 1 {
			if el, ok := pe.indexes[t.Indexes[0].ID]; ok {
				pe.zeroRowIDJob = opt.Some(el)
			}
		} else if allPending {
			// Pick the first pending index element when multiple exist (a table holds at most one PendingDDL).
			for _, ix := range t.Indexes {
				if el, ok := pe.indexes[ix.ID]; ok {
					pe.zeroRowIDJob = opt.Some(el)
					break
				}
			}
		}
	}
	return pe, vs
}
