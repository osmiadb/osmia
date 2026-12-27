package jobcheck

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/history"
)

// BucketProgress pairs a virtual bucket number with its committed 0x27
// JobProgress record.
type BucketProgress struct {
	Bucket   uint16
	Progress jobfmt.JobProgress
}

// RowCursorEntry pairs a tenant key with its committed 0x2b subkey 0x02
// JobRowCursor record.
type RowCursorEntry struct {
	TenantTypeID ids.TenantTypeID
	TenantID     string
	Cursor       jobfmt.JobRowCursor
}

// ShardJobProgress holds one shard's 0x27 JobProgress entries (keyed by
// virtual bucket) and 0x2b row cursors for a single job.
type ShardJobProgress struct {
	Buckets    []BucketProgress
	RowCursors []RowCursorEntry
}

// ExtractShardProgress extracts all 0x27 JobProgress entries and 0x2b subkey
// 0x02 JobRowCursor entries for every job present in tables.
func ExtractShardProgress(tables map[string]string) (map[ids.JobID]ShardJobProgress, error) {
	var out map[ids.JobID]ShardJobProgress
	for _, k := range slices.Sorted(maps.Keys(tables)) {
		kb := []byte(k)
		switch {
		case bytes.HasPrefix(kb, keys.JobProgress.Tag()):
			_, bucket, keyJID, err := keyspace.DecodeJobProgressKey(kb)
			if err != nil {
				return nil, fmt.Errorf("decode job_progress key: %w", err)
			}
			prog, err := jobfmt.DecodeJobProgress([]byte(tables[k]))
			if err != nil {
				return nil, fmt.Errorf("decode job_progress value: %w", err)
			}
			jid := prog.JobID
			if jid.IsZero() {
				jid = keyJID
			}
			if out == nil {
				out = map[ids.JobID]ShardJobProgress{}
			}
			sp := out[jid]
			sp.Buckets = append(sp.Buckets, BucketProgress{Bucket: bucket, Progress: prog})
			out[jid] = sp
		case bytes.HasPrefix(kb, keys.JobData.Tag()):
			kt, jid, err := keyspace.DecodeJobRowCursorKey(kb)
			if err != nil {
				continue
			}
			tid, ok := kt.ID()
			if !ok {
				continue
			}
			cur, err := jobfmt.DecodeJobRowCursor([]byte(tables[k]))
			if err != nil {
				return nil, fmt.Errorf("decode job_data row cursor value: %w", err)
			}
			if out == nil {
				out = map[ids.JobID]ShardJobProgress{}
			}
			sp := out[jid]
			sp.RowCursors = append(sp.RowCursors, RowCursorEntry{
				TenantTypeID: kt.TypeID(),
				TenantID:     tid,
				Cursor:       cur,
			})
			out[jid] = sp
		}
	}
	return out, nil
}

type pendingElem struct {
	stage    catalog.SchemaStage
	progress map[ids.ShardID]ShardJobProgress
}

// PendingExceptions records schema elements on one table backed by an active
// (RUNNING or PAUSED) PendingDDL entry so state validation can waive only
// missing un-backfilled rows (those past the 0x27 progress cursor) while strictly checking already-backfilled rows and rejecting
// dangling or duplicate entries and premature StagePublic transitions.
type PendingExceptions struct {
	tableID         ids.ObjectID
	tenantTypeID    ids.TenantTypeID
	indexes         map[catalog.IndexID]pendingElem
	uniques         map[catalog.ConstraintID]pendingElem
	checks          map[catalog.ConstraintID]pendingElem
	links           map[catalog.LinkID]pendingElem
	columns         map[catalog.ColumnID]pendingElem
	hooks           map[ids.DeleteHookID]pendingElem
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

// HasDeleteHook reports whether id belongs to an active PendingDDL operation.
func (p PendingExceptions) HasDeleteHook(id ids.DeleteHookID) bool {
	_, ok := p.hooks[id]
	return ok
}

// MayLackIndex reports whether row rawKey on shard may legally omit entries of
// pending index id. Only the 0x27 cursor tells whether the backfill reached the
// row: a SHARED row can have a row ID from another index of the table.
func (p PendingExceptions) MayLackIndex(id catalog.IndexID, shard ids.ShardID, rawKey []byte) bool {
	el, ok := p.indexes[id]
	if !ok {
		return false
	}
	if el.stage == catalog.StageDeleteOnly {
		return true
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
	if len(el.progress) == 0 {
		return true
	}
	sp, ok := el.progress[shard]
	if !ok {
		sp, ok = el.progress[shardmap.GlobalID]
	}
	if !ok {
		sp, ok = el.progress[""]
	}
	if !ok {
		return true
	}
	if len(sp.Buckets) == 0 {
		return true
	}
	if p.tenantTypeID == ids.NoTenantType {
		var prog jobfmt.JobProgress
		found := false
		for _, bp := range sp.Buckets {
			if bp.Bucket == 0 {
				prog = bp.Progress
				found = true
				break
			}
		}
		if !found {
			return true
		}
		switch c := prog.Cursor.(type) {
		case jobfmt.CursorNotStarted:
			return true
		case jobfmt.CursorBucketDone:
			return c.ThroughBucket < keyspace.BucketCount-1
		case jobfmt.CursorAfterRow:
			lastKey, err := codec.TableRowKeyFromPK(p.tableID, keyspace.NoTenant(), c.PrimaryKey)
			if err != nil {
				return false
			}
			return bytes.Compare(rawKey, lastKey) > 0
		case jobfmt.CursorAfterTenant:
			return true
		default:
			return false
		}
	}
	_, rowKT, _, err := tablekey.DecodeTableRowPrefix(rawKey, p.tenantTypeID)
	if err != nil {
		return false
	}
	rowBucket := rowKT.Bucket()
	var bucketEntry opt.Val[jobfmt.JobProgress]
	for _, bp := range sp.Buckets {
		if cur, done := bp.Progress.Cursor.(jobfmt.CursorBucketDone); done {
			if rowBucket >= bp.Bucket && rowBucket <= cur.ThroughBucket {
				return false
			}
		}
		if bp.Bucket == rowBucket {
			bucketEntry = opt.Some(bp.Progress)
		}
	}
	prog, hasBucket := bucketEntry.Get()
	if !hasBucket {
		return true
	}
	switch c := prog.Cursor.(type) {
	case jobfmt.CursorNotStarted:
		return true
	case jobfmt.CursorBucketDone:
		return false
	case jobfmt.CursorAfterTenant:
		prevSpan, serr := tablekey.TableRowSpan(p.tableID, keyspace.ForTenant(p.tenantTypeID, c.TenantID).Scope())
		if serr != nil {
			return false
		}
		return bytes.Compare(rawKey, prevSpan.End) >= 0
	case jobfmt.CursorAfterRow:
		tid, hasTID := c.TenantID.Get()
		if !hasTID {
			return false
		}
		pk := c.PrimaryKey
		if len(pk) == 0 {
			foundCur := false
			for _, rc := range sp.RowCursors {
				if rc.TenantTypeID == p.tenantTypeID && rc.TenantID == tid {
					pk = rc.Cursor.PrimaryKey
					foundCur = true
					break
				}
			}
			if !foundCur || len(pk) == 0 {
				return false
			}
		}
		kt := keyspace.ForTenant(p.tenantTypeID, tid)
		lastKey, err := codec.TableRowKeyFromPK(p.tableID, kt, pk)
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
// (mapping shard ID -> job ID -> ShardJobProgress).
func PendingExceptionsWithProgress(
	t *catalog.Table,
	jobs map[ids.JobID]jobfmt.JobRecord,
	progressByShard map[ids.ShardID]map[ids.JobID]ShardJobProgress,
	checkJobRecords bool,
) (PendingExceptions, []history.Violation) {
	pe := PendingExceptions{
		tableID:      t.ID,
		tenantTypeID: t.TenantTypeID(),
		indexes:      map[catalog.IndexID]pendingElem{},
		uniques:      map[catalog.ConstraintID]pendingElem{},
		checks:       map[catalog.ConstraintID]pendingElem{},
		links:        map[catalog.LinkID]pendingElem{},
		columns:      map[catalog.ColumnID]pendingElem{},
		hooks:        map[ids.DeleteHookID]pendingElem{},
	}
	progressFor := func(jid ids.JobID) map[ids.ShardID]ShardJobProgress {
		if len(progressByShard) == 0 {
			return nil
		}
		var out map[ids.ShardID]ShardJobProgress
		for _, sid := range slices.Sorted(maps.Keys(progressByShard)) {
			sp, ok := progressByShard[sid][jid]
			if !ok {
				continue
			}
			if out == nil {
				out = map[ids.ShardID]ShardJobProgress{}
			}
			out[sid] = sp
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
		el := pendingElem{stage: hdr.Stage, progress: progressFor(hdr.JobID)}
		catalog.MatchPendingDDL(p, catalog.PendingDDLCases[struct{}]{
			AddIndex:            func(op catalog.PendingAddIndex) struct{} { pe.indexes[op.IndexID] = el; return struct{}{} },
			AddUnique:           func(op catalog.PendingAddUnique) struct{} { pe.uniques[op.ConstraintID] = el; return struct{}{} },
			AddCheck:            func(op catalog.PendingAddCheck) struct{} { pe.checks[op.ConstraintID] = el; return struct{}{} },
			AddLink:             func(op catalog.PendingAddLink) struct{} { pe.links[op.LinkID] = el; return struct{}{} },
			AddOnDelete:         func(op catalog.PendingAddOnDelete) struct{} { pe.hooks[op.HookID] = el; return struct{}{} },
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
	for _, hk := range t.OnDeleteEmits {
		if hk.Stage != catalog.StagePublic && !pe.HasDeleteHook(hk.ID) {
			vs = append(vs, stateTX5("the table %d has non-public delete hook %s with no unfinished PendingDDL", t.ID, hk.Name))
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
