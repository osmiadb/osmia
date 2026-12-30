package txmodel

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func chunkCursorRange(m *Model, shard opt.Val[ids.ShardID], tbl *catalog.Table, c JobBackfillChunkCommit, prior opt.Val[appliedProgress], add func(invariant, format string, args ...any)) (startKey, endKey []byte, hasRange bool) {
	if tbl.HasTenant() {
		return tenantChunkCursorRange(m, shard, tbl, c, prior, add)
	}
	rowSpan := catalog.RowSpan(tbl.ID)
	startKey = rowSpan.Start
	if prev, ok := prior.Get(); ok {
		switch cur := prev.progress.Cursor.(type) {
		case jobfmt.CursorBucketDone:
			if cur.ThroughBucket >= keyspace.BucketCount-1 {
				startKey = rowSpan.End
			}
		case jobfmt.CursorAfterRow:
			kt := keyspace.NoTenant()
			if tid, hasTID := cur.TenantID.Get(); hasTID {
				kt = keyspace.ForTenant(tbl.TenantTypeID(), tid)
			}
			lastKey, err := codec.TableRowKeyFromPK(tbl.ID, kt, cur.PrimaryKey)
			if err != nil {
				add("TX-2", "backfill chunk for job %s has undecodable prior cursor: %v", c.Meta.JobID, err)
				return nil, nil, false
			}
			startKey = append(lastKey, 0x00)
		case jobfmt.CursorAfterTenant, jobfmt.CursorNotStarted:
		}
	}
	switch cur := c.Progress.Cursor.(type) {
	case jobfmt.CursorBucketDone:
		if cur.ThroughBucket >= keyspace.BucketCount-1 {
			endKey = rowSpan.End
		} else {
			add("TX-2", "backfill chunk for job %s wrote partial CursorBucketDone through bucket %d", c.Meta.JobID, cur.ThroughBucket)
			return nil, nil, false
		}
	case jobfmt.CursorAfterRow:
		kt := keyspace.NoTenant()
		if tid, hasTID := cur.TenantID.Get(); hasTID {
			kt = keyspace.ForTenant(tbl.TenantTypeID(), tid)
		}
		lastKey, err := codec.TableRowKeyFromPK(tbl.ID, kt, cur.PrimaryKey)
		if err != nil {
			add("TX-2", "backfill chunk for job %s has undecodable cursor: %v", c.Meta.JobID, err)
			return nil, nil, false
		}
		endKey = append(lastKey, 0x00)
		if bytes.Compare(lastKey, startKey) < 0 {
			add("TX-2", "backfill chunk for job %s moved cursor backwards to %x < %x", c.Meta.JobID, lastKey, startKey)
		}
	case jobfmt.CursorNotStarted, jobfmt.CursorAfterTenant:
		add("TX-2", "backfill chunk for job %s wrote unexpected cursor %T", c.Meta.JobID, c.Progress.Cursor)
		return nil, nil, false
	}
	return startKey, endKey, true
}

func tenantChunkCursorRange(m *Model, shard opt.Val[ids.ShardID], tbl *catalog.Table, c JobBackfillChunkCommit, prior opt.Val[appliedProgress], add func(invariant, format string, args ...any)) (startKey, endKey []byte, hasRange bool) {
	tt := tbl.TenantTypeID()
	bSpan, err := tablekey.TableRowSpan(tbl.ID, keyspace.BucketsForType(tt, c.Bucket, c.Bucket+1))
	if err != nil {
		add("TX-2", "backfill chunk for job %s has invalid bucket %d: %v", c.Meta.JobID, c.Bucket, err)
		return nil, nil, false
	}
	startKey = bSpan.Start
	if prev, ok := prior.Get(); ok {
		switch cur := prev.progress.Cursor.(type) {
		case jobfmt.CursorBucketDone:
			if cur.ThroughBucket >= c.Bucket {
				startKey = bSpan.End
			}
		case jobfmt.CursorAfterTenant:
			prevSpan, perr := tablekey.TableRowSpan(tbl.ID, keyspace.ForTenant(tt, cur.TenantID).Scope())
			if perr != nil {
				add("TX-2", "backfill chunk for job %s has invalid prior tenant cursor: %v", c.Meta.JobID, perr)
				return nil, nil, false
			}
			startKey = prevSpan.End
		case jobfmt.CursorAfterRow:
			tid, hasTID := cur.TenantID.Get()
			if !hasTID {
				add("TX-2", "backfill chunk for job %s has prior tenant CursorAfterRow without tenant_id", c.Meta.JobID)
				return nil, nil, false
			}
			kt := keyspace.ForTenant(tt, tid)
			pk := cur.PrimaryKey
			if len(pk) == 0 {
				ck, kerr := keyspace.JobRowCursorKey(kt, c.Meta.JobID)
				if kerr != nil {
					add("TX-2", "backfill chunk for job %s cannot build prior 0x2b cursor key: %v", c.Meta.JobID, kerr)
					return nil, nil, false
				}
				rc, found := m.jobRowCursors[shardProgressKey{shard: shard, key: string(ck)}]
				if !found {
					// Purged mid-job: only CursorAfterTenant skip is valid.
					if at, isSkip := c.Progress.Cursor.(jobfmt.CursorAfterTenant); isSkip && at.TenantID == tid {
						return bSpan.Start, bSpan.Start, true
					}
					add("TX-2", "backfill chunk for job %s missing prior 0x2b row cursor for unpurged progression", c.Meta.JobID)
					return nil, nil, false
				}
				pk = rc.PrimaryKey
			}
			lastKey, kerr := codec.TableRowKeyFromPK(tbl.ID, kt, pk)
			if kerr != nil {
				add("TX-2", "backfill chunk for job %s has undecodable prior cursor: %v", c.Meta.JobID, kerr)
				return nil, nil, false
			}
			startKey = append(lastKey, 0x00)
		case jobfmt.CursorNotStarted:
		}
	}
	switch cur := c.Progress.Cursor.(type) {
	case jobfmt.CursorBucketDone:
		if cur.ThroughBucket < c.Bucket || cur.ThroughBucket >= keyspace.BucketCount {
			add("TX-2", "backfill chunk for job %s wrote invalid CursorBucketDone through bucket %d for key bucket %d", c.Meta.JobID, cur.ThroughBucket, c.Bucket)
			return nil, nil, false
		}
		doneSpan, serr := tablekey.TableRowSpan(tbl.ID, keyspace.BucketsForType(tt, c.Bucket, cur.ThroughBucket+1))
		if serr != nil {
			add("TX-2", "backfill chunk for job %s cannot build bucket done span: %v", c.Meta.JobID, serr)
			return nil, nil, false
		}
		endKey = doneSpan.End
	case jobfmt.CursorAfterTenant:
		tSpan, perr := tablekey.TableRowSpan(tbl.ID, keyspace.ForTenant(tt, cur.TenantID).Scope())
		if perr != nil {
			add("TX-2", "backfill chunk for job %s has invalid after-tenant cursor: %v", c.Meta.JobID, perr)
			return nil, nil, false
		}
		endKey = tSpan.End
	case jobfmt.CursorAfterRow:
		if len(cur.PrimaryKey) > 0 {
			add("TX-2", "backfill chunk for job %s wrote primary key bytes to 0x27 on tenant table; store mid-tenant PK cursor in 0x2b", c.Meta.JobID)
			return nil, nil, false
		}
		tid, hasTID := cur.TenantID.Get()
		if !hasTID {
			add("TX-2", "backfill chunk for job %s wrote tenant CursorAfterRow without tenant_id", c.Meta.JobID)
			return nil, nil, false
		}
		rc, hasRC := c.RowCursor.Get()
		if !hasRC {
			add("TX-2", "backfill chunk for job %s wrote empty-PK CursorAfterRow without 0x2b row cursor", c.Meta.JobID)
			return nil, nil, false
		}
		kt := keyspace.ForTenant(tt, tid)
		lastKey, kerr := codec.TableRowKeyFromPK(tbl.ID, kt, rc.PrimaryKey)
		if kerr != nil {
			add("TX-2", "backfill chunk for job %s has undecodable 0x2b cursor: %v", c.Meta.JobID, kerr)
			return nil, nil, false
		}
		endKey = append(lastKey, 0x00)
		if bytes.Compare(lastKey, startKey) < 0 {
			add("TX-2", "backfill chunk for job %s moved cursor backwards to %x < %x", c.Meta.JobID, lastKey, startKey)
		}
	case jobfmt.CursorNotStarted:
		add("TX-2", "backfill chunk for job %s wrote unexpected cursor %T", c.Meta.JobID, c.Progress.Cursor)
		return nil, nil, false
	}
	return startKey, endKey, true
}

// checkProcessedRows fails TX-2 unless the chunk adds to processed_rows the
// eligible rows that it processed. A chunk reads a snapshot that holds the
// previous chunk of its shard, or the registration of its job for the first
// chunk: each row from before that point counts, and a row written after it
// counts only when the snapshot held it.
func checkProcessedRows(m *Model, tbl *catalog.Table, c JobBackfillChunkCommit, prior opt.Val[appliedProgress], eligible []string, add func(invariant, format string, args ...any)) {
	var before uint64
	seenFrom := m.jobSince[c.Meta.JobID]
	if prev, ok := prior.Get(); ok {
		before, seenFrom = prev.progress.ProcessedRows, prev.lsn
	}
	lo := before
	for _, rk := range eligible {
		if m.rowSince[tbl.ID][rk] <= seenFrom {
			lo++
		}
	}
	hi := before + uint64(len(eligible))
	if got := c.Progress.ProcessedRows; got < lo || got > hi {
		add("TX-2", "backfill chunk for job %s has processed_rows %d, want %d to %d", c.Meta.JobID, got, lo, hi)
	}
}

// checkChunkOwnerShard fails TX-2 unless the chunk is on a shard that holds
// rows of tbl: the Global Shard for a table with no tenant column, and a Tenant
// Shard for a table with one.
func checkChunkOwnerShard(shard opt.Val[ids.ShardID], tbl *catalog.Table, jid ids.JobID, add func(invariant, format string, args ...any)) {
	sid, known := shard.Get()
	if !known {
		return
	}
	owns := sid == shardmap.GlobalID
	if tbl.HasTenant() {
		owns = shardmap.IsValidDataShardID(sid)
	}
	if !owns {
		add("TX-2", "backfill chunk for job %s on table %d appeared on non-owner shard %q", jid, tbl.ID, sid)
	}
}

func eligibleRowsInRange(m *Model, shard opt.Val[ids.ShardID], tbl *catalog.Table, startKey, endKey []byte) []string {
	var out []string
	sm := shardmap.Default()
	for _, rk := range slices.Sorted(maps.Keys(m.rows[tbl.ID])) {
		rkb := []byte(rk)
		if bytes.Compare(rkb, startKey) < 0 || bytes.Compare(rkb, endKey) >= 0 {
			continue
		}
		if sid, known := shard.Get(); known && tbl.HasTenant() {
			tn, _ := m.layout.RowTenant(tbl, m.rows[tbl.ID][rk].Values)
			if tn != "" && ids.ShardID(m.layout.ShardOfTenant(sm, tn)) != sid {
				continue
			}
		}
		out = append(out, rk)
	}
	return out
}

func checkBackfillChunk(m *Model, shard opt.Val[ids.ShardID], c JobBackfillChunkCommit, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if sid, known := shard.Get(); known && sid == shardmap.MetaID {
		add("TX-2", "backfill chunk for job %s appeared on Meta shard", c.Meta.JobID)
	}
	checkNoForbiddenJobEffects(ch, false, add)
	if len(ch.Jobs) > 0 || len(ch.Ranges) > 0 {
		add("TX-2", "backfill chunk for job %s mutates job or range keys", c.Meta.JobID)
	}
	checkExactDescriptors(nil, nil, nil, nil, ch, fmt.Sprintf("backfill chunk for job %s", c.Meta.JobID), add)
	if len(ch.JobProgress) != 1 {
		add("TX-2", "backfill chunk for job %s has %d job_progress mutations, want 1", c.Meta.JobID, len(ch.JobProgress))
	}
	tbl, pending, ok := findPendingDDLForJob(m, c.Meta.JobID)
	if !ok {
		add("TX-2", "backfill chunk writes progress for job %s with no active PendingDDL", c.Meta.JobID)
		return
	}
	if c.TableID.IsSome() {
		if cid, _ := c.TableID.Get(); cid != tbl.ID {
			add("TX-2", "backfill chunk for job %s targeted table %d, want %d", c.Meta.JobID, cid, tbl.ID)
		}
	}
	hdr := pending.DDLHeader()
	if hdr.Stage != catalog.StageWriteOnly {
		add("TX-2", "backfill chunk for job %s committed while PendingDDL stage is %s, want WRITE_ONLY", c.Meta.JobID, hdr.Stage)
	}
	if hdr.Paused {
		add("TX-2", "backfill chunk for job %s committed while PendingDDL is paused", c.Meta.JobID)
	}
	if c.Progress.StopSeq != hdr.StopSeq {
		add("TX-2", "backfill chunk for job %s has progress stop_seq %d, want %d", c.Meta.JobID, c.Progress.StopSeq, hdr.StopSeq)
	}
	if c.TenantTypeID != tbl.TenantTypeID() {
		add("TX-2", "backfill chunk for job %s has job_progress tenant_type_id %d, want %d", c.Meta.JobID, c.TenantTypeID, tbl.TenantTypeID())
	}
	if !tbl.HasTenant() && c.Bucket != 0 {
		add("TX-2", "backfill chunk for job %s on non-tenant table has job_progress bucket %d, want 0", c.Meta.JobID, c.Bucket)
	}
	if tbl.HasTenant() && c.Bucket >= keyspace.BucketCount {
		add("TX-2", "backfill chunk for job %s has job_progress bucket %d outside 0..%d", c.Meta.JobID, c.Bucket, keyspace.BucketCount-1)
	}
	if c.Progress.JobID != c.Meta.JobID {
		add("TX-2", "backfill chunk key job ID %s mismatches payload job ID %s", c.Meta.JobID, c.Progress.JobID)
	}
	checkChunkOwnerShard(shard, tbl, c.Meta.JobID, add)
	prior := opt.None[appliedProgress]()
	if prev, ok := m.jobProgress[shardProgressKey{shard: shard, key: c.ProgressKey}]; ok {
		prior = opt.Some(prev)
	}
	startKey, endKey, hasRange := chunkCursorRange(m, shard, tbl, c, prior, add)
	var eligible []string
	if hasRange {
		eligible = eligibleRowsInRange(m, shard, tbl, startKey, endKey)
		checkProcessedRows(m, tbl, c, prior, eligible, add)
	}

	catalog.MatchPendingDDL(pending, catalog.PendingDDLCases[struct{}]{
		AddIndex: func(op catalog.PendingAddIndex) struct{} {
			checkIndexBackfillChunk(m, tbl, op.IndexID, eligible, hasRange, ch, add)
			return struct{}{}
		},
		AddUnique: func(op catalog.PendingAddUnique) struct{} {
			checkUniqueBackfillChunk(m, tbl, op.ConstraintID, eligible, hasRange, ch, add)
			return struct{}{}
		},
		AddCheck: func(op catalog.PendingAddCheck) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			if hasRange {
				checkAddCheckRows(m, tbl, op.ConstraintID, eligible, add)
			}
			return struct{}{}
		},
		AddLink: func(op catalog.PendingAddLink) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			if hasRange {
				checkAddLinkRows(m, tbl, op.LinkID, eligible, add)
			}
			return struct{}{}
		},
		AddOnDelete: func(catalog.PendingAddOnDelete) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			return struct{}{}
		},
		SetNotNull: func(op catalog.PendingSetNotNull) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			if hasRange {
				checkNotNullRows(m, tbl, op.ColumnID, eligible, add)
			}
			return struct{}{}
		},
		SetColumnTenantType: func(op catalog.PendingSetColumnTenantType) struct{} {
			checkValidationOnlyChunk(tbl.ID, c.Meta.JobID, ch, add)
			if hasRange {
				checkTenantTypeRows(m, tbl, op.ColumnID, op.NullChange, eligible, add)
			}
			return struct{}{}
		},
		BackfillColumn: func(op catalog.PendingBackfillColumn) struct{} {
			checkColumnBackfillChunk(m, tbl, op.ColumnID, eligible, hasRange, c.CommitStamp, ch, add)
			return struct{}{}
		},
		RebuildKey: func(op catalog.PendingRebuildKey) struct{} {
			if op.Target == nil {
				add("TX-2", "rebuild_key PendingDDL for job %s has nil target", c.Meta.JobID)
				return struct{}{}
			}
			catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[struct{}]{
				Index: func(rt catalog.RebuildIndexTarget) struct{} {
					checkIndexBackfillChunk(m, tbl, rt.IndexID, eligible, hasRange, ch, add)
					return struct{}{}
				},
				Unique: func(rt catalog.RebuildUniqueTarget) struct{} {
					checkUniqueBackfillChunk(m, tbl, rt.ConstraintID, eligible, hasRange, ch, add)
					return struct{}{}
				},
			})
			return struct{}{}
		},
	})
}

func findPendingDDLForJob(m *Model, jid ids.JobID) (*catalog.Table, catalog.PendingDDL, bool) {
	for _, id := range slices.Sorted(maps.Keys(m.tables)) {
		t := m.tables[id]
		if t == nil {
			continue
		}
		for _, p := range t.PendingDDL {
			if p != nil && p.DDLHeader().JobID == jid {
				return t, p, true
			}
		}
	}
	return nil, nil, false
}

func checkValidationOnlyChunk(tableID ids.ObjectID, jid ids.JobID, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Puts) > 0 || len(ch.Entries) > 0 || len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 {
		add("TX-2", "validation chunk for job %s on table %d modified data, index, or counter keys", jid, tableID)
	}
}

func checkAddCheckRows(m *Model, tbl *catalog.Table, constraintID catalog.ConstraintID, eligible []string, add func(invariant, format string, args ...any)) {
	i := slices.IndexFunc(tbl.Checks, func(ck catalog.Check) bool { return ck.ID == constraintID })
	if i < 0 {
		add("TX-2", "validation chunk references missing CHECK constraint %d on table %d", constraintID, tbl.ID)
		return
	}
	expr, err := syntax.ParseExpression(tbl.Checks[i].Condition.SQL)
	if err != nil {
		add("TX-2", "validation chunk CHECK %d on table %d does not parse: %v", constraintID, tbl.ID, err)
		return
	}
	for _, rk := range eligible {
		v, _, ok, err := sqlmodel.Eval(tbl, m.rows[tbl.ID][rk].Values, expr, types.Of(types.Bool))
		if err != nil || (ok && v.Bool != nil && !*v.Bool) {
			add("TX-2", "validation chunk skipped row %x violating CHECK constraint %s on table %d", []byte(rk), tbl.Checks[i].Name, tbl.ID)
		}
	}
}

func checkNotNullRows(m *Model, tbl *catalog.Table, colID catalog.ColumnID, eligible []string, add func(invariant, format string, args ...any)) {
	pos, ok := tbl.ColumnIndex(colID)
	if !ok {
		add("TX-2", "validation chunk references missing column %d on table %d", colID, tbl.ID)
		return
	}
	for _, rk := range eligible {
		if m.rows[tbl.ID][rk].Values[pos].IsNull() {
			add("TX-2", "validation chunk skipped row %x with NULL in NOT NULL column %s on table %d", []byte(rk), tbl.Columns[pos].Name, tbl.ID)
		}
	}
}

func checkTenantTypeRows(m *Model, tbl *catalog.Table, colID catalog.ColumnID, nullChange catalog.TenantNullChange, eligible []string, add func(invariant, format string, args ...any)) {
	pos, ok := tbl.ColumnIndex(colID)
	if !ok {
		add("TX-2", "validation chunk references missing column %d on table %d", colID, tbl.ID)
		return
	}
	forbidNull := nullChange == catalog.TenantNullForbid || (nullChange == catalog.TenantNullKeep && !tbl.Columns[pos].Type.Nullable())
	for _, rk := range eligible {
		v := m.rows[tbl.ID][rk].Values[pos]
		if v.IsNull() {
			if forbidNull {
				add("TX-2", "validation chunk skipped row %x with NULL in column %s on table %d", []byte(rk), tbl.Columns[pos].Name, tbl.ID)
			}
			continue
		}
		if v.String == nil {
			add("TX-2", "validation chunk skipped row %x with non-STRING value in column %s on table %d", []byte(rk), tbl.Columns[pos].Name, tbl.ID)
		}
	}
}

func checkAddLinkRows(m *Model, tbl *catalog.Table, linkID catalog.LinkID, eligible []string, add func(invariant, format string, args ...any)) {
	lnk, ok := tbl.LinkByID(linkID)
	if !ok {
		add("TX-2", "validation chunk references missing link %d on table %d", linkID, tbl.ID)
		return
	}
	target := m.tables[lnk.TargetTable]
	if target == nil {
		add("TX-2", "validation chunk link %s references missing target table %d", lnk.Name, lnk.TargetTable)
		return
	}
	for _, rk := range eligible {
		row := m.rows[tbl.ID][rk]
		vals, err := typedRow(tbl, row.Values)
		if err != nil {
			continue
		}
		var keyVals []types.Value
		hasNull := false
		for _, cid := range lnk.Columns {
			pos, found := tbl.ColumnIndex(cid)
			if !found || row.Values[pos].IsNull() {
				hasNull = true
				break
			}
			keyVals = append(keyVals, vals[pos])
		}
		if hasNull {
			continue
		}
		kt := keyspace.NoTenant()
		if target.HasTenant() {
			if _, rowKT, _, kerr := tablekey.DecodeTableRowPrefix([]byte(rk), tbl.TenantTypeID()); kerr == nil {
				kt = rowKT
			}
		}
		if lnk.TargetUnique == 0 {
			tk, terr := codec.BuildRowKey(target, kt, keyVals)
			if terr != nil {
				continue
			}
			if _, found := m.rows[target.ID][string(tk)]; !found {
				add("TX-2", "validation chunk skipped row %x violating link %s on table %d", []byte(rk), lnk.Name, tbl.ID)
			}
		} else {
			sp, serr := codec.BuildUniqueSpan(target, lnk.TargetUnique, kt, keyVals)
			if serr != nil {
				continue
			}
			found := false
			for _, uk := range slices.Sorted(maps.Keys(m.uniqueEntries)) {
				if sp.Contains([]byte(uk)) {
					found = true
					break
				}
			}
			if !found {
				add("TX-2", "validation chunk skipped row %x violating unique link %s on table %d", []byte(rk), lnk.Name, tbl.ID)
			}
		}
	}
}

func checkUniqueBackfillChunk(m *Model, tbl *catalog.Table, constraintID catalog.ConstraintID, eligible []string, hasRange bool, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Puts) > 0 || len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 {
		add("TX-2", "unique backfill chunk on table %d constraint %d modified row or counter keys", tbl.ID, constraintID)
	}
	allowed := map[string]bool{}
	rowUniqueKey := map[string]string{}
	ct := codec.Table{Def: tbl}
	for _, key := range eligible {
		r := m.rows[tbl.ID][key]
		vals, err := typedRow(tbl, r.Values)
		if err != nil {
			continue
		}
		uks, err := ct.UniqueKeys(vals)
		if err != nil {
			continue
		}
		for _, uk := range uks {
			tid, cid, _, _, derr := tablekey.DecodeUniqueEntryPrefix(uk, tbl.TenantTypeID())
			if derr == nil && catalog.ObjectID(tid) == tbl.ID && cid == constraintID {
				allowed[string(uk)] = true
				rowUniqueKey[key] = string(uk)
			}
		}
	}
	for _, ek := range slices.Sorted(maps.Keys(ch.Entries)) {
		if !ch.Entries[ek] {
			add("TX-2", "unique backfill chunk on table %d deletes entry %x", tbl.ID, []byte(ek))
			continue
		}
		if !allowed[ek] {
			add("TX-2", "unique backfill chunk on table %d writes unexpected or unrelated entry %x", tbl.ID, []byte(ek))
		}
	}
	if !hasRange {
		return
	}
	for _, rk := range eligible {
		uk, ok := rowUniqueKey[rk]
		if !ok {
			continue
		}
		if !ch.Entries[uk] && !m.uniqueEntries[uk] {
			add("TX-2", "unique backfill chunk on table %d constraint %d skipped unique entry %x for row %x", tbl.ID, constraintID, []byte(uk), []byte(rk))
		}
	}
}

func checkIndexBackfillChunk(m *Model, tbl *catalog.Table, indexID ids.IndexID, eligible []string, hasRange bool, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Counters) > 0 {
		add("TX-2", "index backfill chunk on table %d writes auto_increment counters", tbl.ID)
	}
	for _, ck := range slices.Sorted(maps.Keys(ch.RowIDCounters)) {
		if !tbl.Shared {
			add("TX-2", "index backfill chunk on non-SHARED table %d writes row_id_counter %x", tbl.ID, []byte(ck))
			continue
		}
		tid, err := checkcoreRowIDCounterTableID([]byte(ck))
		if err != nil || tid != tbl.ID {
			add("TX-2", "index backfill chunk on table %d writes unrelated row_id_counter %x", tbl.ID, []byte(ck))
		}
	}
	// Check row rewrites: only allowed for SHARED rows lacking a RowID, and no
	// column value may change.
	for _, rk := range slices.Sorted(maps.Keys(ch.Puts)) {
		rt := ch.RowTables[rk]
		if rt == nil || rt.ID != tbl.ID {
			add("TX-2", "index backfill chunk on table %d modifies unrelated row %x", tbl.ID, []byte(rk))
			continue
		}
		if !tbl.Shared {
			add("TX-2", "index backfill chunk on non-SHARED table %d rewrites row %x", tbl.ID, []byte(rk))
			continue
		}
		oldRow, existed := m.rows[tbl.ID][rk]
		if !existed {
			add("TX-2", "index backfill chunk on SHARED table %d inserts non-existent row %x", tbl.ID, []byte(rk))
			continue
		}
		if _, inRange := slices.BinarySearch(eligible, rk); !inRange {
			add("TX-2", "index backfill chunk on table %d rewrites row %x outside its cursor range", tbl.ID, []byte(rk))
			continue
		}
		if oldRow.RowID != 0 {
			add("TX-2", "index backfill chunk on SHARED table %d rewrites row %x that already has row_id %d", tbl.ID, []byte(rk), oldRow.RowID)
			continue
		}
		newRow, decoded := ch.Stored[rk]
		if !decoded || newRow.RowID == 0 {
			add("TX-2", "index backfill chunk on SHARED table %d rewrites row %x without valid non-zero row_id", tbl.ID, []byte(rk))
			continue
		}
		if history.RowText(oldRow.Values) != history.RowText(newRow.Values) {
			add("TX-2", "index backfill chunk on SHARED table %d altered column values of row %x", tbl.ID, []byte(rk))
		}
	}
	spec, err := codec.BitmapIndexByID(tbl, indexID)
	if err != nil {
		add("TX-2", "index backfill chunk references invalid index %d on table %d: %v", indexID, tbl.ID, err)
		return
	}
	type rowIdxExpect struct {
		rowID   uint64
		mapKey  string
		pkBytes []byte
		fwdKeys []string
		off     uint16
		revKey  string
		revVal  []byte
	}
	allowedFwd := map[string]map[uint16]bool{}
	allowedRev := map[string][]byte{}
	allowedMap := map[string][]byte{}
	expectByRow := map[string]rowIdxExpect{}
	for _, rk := range eligible {
		row := m.rows[tbl.ID][rk]
		rowID := row.RowID
		if nr, rewritten := ch.Stored[rk]; rewritten && nr.RowID != 0 {
			rowID = nr.RowID
		}
		if rowID == 0 {
			continue
		}
		vals, verr := typedRow(tbl, row.Values)
		if verr != nil {
			continue
		}
		_, kt, pkBytes, kerr := tablekey.DecodeTableRowPrefix([]byte(rk), tbl.TenantTypeID())
		if kerr != nil {
			continue
		}
		var mapKey string
		if tbl.Shared {
			if mk, merr := tablekey.RowIdMapKey(tbl.ID, kt, ids.RowID(rowID)); merr == nil {
				mapKey = string(mk)
				allowedMap[mapKey] = pkBytes
			}
		}
		enc, eerr := spec.Encode(vals)
		if eerr != nil {
			continue
		}
		chunkID := tablekey.BitmapChunkID(ids.RowID(rowID))
		off := tablekey.BitmapChunkOffset(ids.RowID(rowID))
		var fwdKeys []string
		for _, fwdVal := range enc.FwdVals {
			fk, ferr := tablekey.BitmapForwardKeyEncoded(tbl.ID, indexID, kt, fwdVal, chunkID)
			if ferr != nil {
				continue
			}
			ks := string(fk)
			fwdKeys = append(fwdKeys, ks)
			if allowedFwd[ks] == nil {
				allowedFwd[ks] = map[uint16]bool{}
			}
			allowedFwd[ks][off] = true
		}
		var revKey string
		if rkBytes, rerr := tablekey.BitmapReverseKey(tbl.ID, indexID, kt, ids.RowID(rowID)); rerr == nil {
			revKey = string(rkBytes)
			allowedRev[revKey] = enc.RevVal
		}
		expectByRow[rk] = rowIdxExpect{
			rowID:   rowID,
			mapKey:  mapKey,
			pkBytes: pkBytes,
			fwdKeys: fwdKeys,
			off:     off,
			revKey:  revKey,
			revVal:  enc.RevVal,
		}
	}
	for _, ek := range slices.Sorted(maps.Keys(ch.Entries)) {
		if !ch.Entries[ek] {
			add("TX-2", "index backfill chunk on table %d deletes entry %x", tbl.ID, []byte(ek))
			continue
		}
		eb := []byte(ek)
		switch {
		case bytes.HasPrefix(eb, keys.RowIdMap.Tag()):
			wantPK, ok := allowedMap[ek]
			if !ok || !bytes.Equal(ch.EntryValues[ek], wantPK) {
				add("TX-2", "index backfill chunk on table %d writes unexpected row_id_map entry %x", tbl.ID, eb)
			}
		case bytes.HasPrefix(eb, keys.IndexEntry.Tag()):
			if wantOffs, isFwd := allowedFwd[ek]; isFwd {
				bm, derr := bitmap.DecodeChunk(ch.EntryValues[ek])
				if derr != nil {
					add("TX-2", "index backfill chunk on table %d writes undecodable bitmap chunk %x: %v", tbl.ID, eb, derr)
					continue
				}
				// The written chunk replaces the old one, so it keeps every
				// old bit and adds only bits of rows in the cursor range.
				var kept bitmap.Chunk
				if prevRaw, hadPrev := m.fwdChunks[ek]; hadPrev {
					prevBM, perr := bitmap.DecodeChunk(prevRaw)
					if perr == nil {
						kept = prevBM
						prevBM.ForEach(func(o uint16) bool {
							if !bm.Contains(o) {
								add("TX-2", "index backfill chunk on table %d cleared existing bit %d in bitmap chunk %x", tbl.ID, o, eb)
							}
							return true
						})
					}
				}
				bm.ForEach(func(o uint16) bool {
					if !wantOffs[o] && !kept.Contains(o) {
						add("TX-2", "index backfill chunk on table %d set unrelated bit %d in bitmap chunk %x", tbl.ID, o, eb)
					}
					return true
				})
				continue
			}
			if wantRev, isRev := allowedRev[ek]; isRev {
				if !bytes.Equal(ch.EntryValues[ek], wantRev) {
					add("TX-2", "index backfill chunk on table %d writes mismatched reverse bitmap entry %x", tbl.ID, eb)
				}
				continue
			}
			add("TX-2", "index backfill chunk on table %d writes unrelated index entry %x", tbl.ID, eb)
		default:
			add("TX-2", "index backfill chunk on table %d writes unexpected entry %x", tbl.ID, eb)
		}
	}
	if !hasRange {
		return
	}
	// Verify every eligible row in [startKey, endKey) is complete after this chunk.
	for _, rk := range eligible {
		oldRow := m.rows[tbl.ID][rk]
		ex, ok := expectByRow[rk]
		if !ok || ex.rowID == 0 {
			add("TX-2", "index backfill chunk on table %d skipped row %x with no row_id or index entry", tbl.ID, []byte(rk))
			continue
		}
		if tbl.Shared {
			var gotPK []byte
			var hasMap bool
			if ch.Entries[ex.mapKey] {
				gotPK, hasMap = ch.EntryValues[ex.mapKey], true
			} else if oldRow.RowID != 0 {
				gotPK, hasMap = m.rowIDMaps[ex.mapKey]
			}
			if !hasMap || !bytes.Equal(gotPK, ex.pkBytes) {
				add("TX-2", "index backfill chunk on table %d omitted row_id_map entry %x for row %x", tbl.ID, []byte(ex.mapKey), []byte(rk))
			}
		}
		for _, fk := range ex.fwdKeys {
			var raw []byte
			if ch.Entries[fk] {
				raw = ch.EntryValues[fk]
			} else {
				raw = m.fwdChunks[fk]
			}
			bm, derr := bitmap.DecodeChunk(raw)
			if len(raw) == 0 || derr != nil || !bm.Contains(ex.off) {
				add("TX-2", "index backfill chunk on table %d omitted bit %d in forward bitmap %x for row %x", tbl.ID, ex.off, []byte(fk), []byte(rk))
			}
		}
		if ex.revKey != "" {
			var gotRev []byte
			var hasRev bool
			if ch.Entries[ex.revKey] {
				gotRev, hasRev = ch.EntryValues[ex.revKey], true
			} else {
				gotRev, hasRev = m.revEntries[ex.revKey]
			}
			if !hasRev || !bytes.Equal(gotRev, ex.revVal) {
				add("TX-2", "index backfill chunk on table %d omitted reverse bitmap entry %x for row %x", tbl.ID, []byte(ex.revKey), []byte(rk))
			}
		}
	}
}

func checkColumnBackfillChunk(m *Model, tbl *catalog.Table, colID catalog.ColumnID, eligible []string, hasRange bool, commitStamp opt.Val[ids.Stamp], ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Entries) > 0 || len(ch.RowIDCounters) > 0 {
		add("TX-2", "column backfill chunk on table %d mutates index or row_id_counter keys", tbl.ID)
	}
	pos, found := tbl.ColumnIndex(colID)
	if !found {
		add("TX-2", "column backfill chunk on table %d references missing column %d", tbl.ID, colID)
		return
	}
	targetCol := tbl.Columns[pos]
	for _, ck := range slices.Sorted(maps.Keys(ch.Counters)) {
		if !targetCol.AutoIncrement {
			add("TX-2", "column backfill chunk on non-AUTO_INCREMENT column %d writes counter %x", colID, []byte(ck))
			continue
		}
		_, cid, _, err := tablekey.DecodeAutoIncrementKey([]byte(ck), tbl.TenantTypeID())
		if err != nil {
			add("TX-2", "column backfill chunk writes invalid auto_increment counter %x: %v", []byte(ck), err)
			continue
		}
		if _, tid, ok := keyspace.GroupID([]byte(ck)); !ok || catalog.ObjectID(tid) != tbl.ID || cid != colID {
			add("TX-2", "column backfill chunk writes unrelated auto_increment counter %x", []byte(ck))
		}
	}
	verifyValue := func(rk string, newRow StoredRow) {
		got := newRow.Values[pos]
		switch {
		case targetCol.AutoIncrement:
			if got.IsNull() {
				add("TX-2", "column backfill chunk on table %d wrote NULL for AUTO_INCREMENT column %s of row %x", tbl.ID, targetCol.Name, []byte(rk))
			}
		case targetCol.Generated != nil:
			expr, perr := syntax.ParseExpression(targetCol.Generated.SQL)
			if perr != nil {
				add("TX-2", "column backfill chunk on table %d generated expression for %s failed to parse: %v", tbl.ID, targetCol.Name, perr)
				return
			}
			want, _, ok, eerr := sqlmodel.Eval(tbl, newRow.Values, expr, targetCol.Type)
			if eerr != nil || !ok {
				add("TX-2", "column backfill chunk on table %d generated expression for %s failed on row %x: %v", tbl.ID, targetCol.Name, []byte(rk), eerr)
				return
			}
			if history.RowText([]history.Value{got}) != history.RowText([]history.Value{want}) {
				add("TX-2", "column backfill chunk on table %d wrote %s for generated column %s of row %x, want %s", tbl.ID, history.RowText([]history.Value{got}), targetCol.Name, []byte(rk), history.RowText([]history.Value{want}))
			}
		case targetCol.Default != nil:
			defSQL := strings.ToLower(strings.TrimSpace(targetCol.Default.SQL))
			switch defSQL {
			case "uuidv7()":
				if got.UUID == nil {
					add("TX-2", "column backfill chunk on table %d wrote non-UUID %s for DEFAULT uuidv7() column %s of row %x", tbl.ID, history.RowText([]history.Value{got}), targetCol.Name, []byte(rk))
					return
				}
				u, uerr := uuidvalue.Parse(*got.UUID)
				if uerr != nil || u[6]>>4 != 7 || u[8]>>6 != 2 {
					add("TX-2", "column backfill chunk on table %d wrote invalid UUIDv7 %s for column %s of row %x", tbl.ID, *got.UUID, targetCol.Name, []byte(rk))
				}
			case "now()":
				if got.Timestamp == nil {
					add("TX-2", "column backfill chunk on table %d wrote non-TIMESTAMP %s for DEFAULT NOW() column %s of row %x", tbl.ID, history.RowText([]history.Value{got}), targetCol.Name, []byte(rk))
					return
				}
				ts, terr := history.ParseTimestamp(*got.Timestamp)
				if terr != nil {
					add("TX-2", "column backfill chunk on table %d wrote invalid timestamp %s for column %s of row %x", tbl.ID, *got.Timestamp, targetCol.Name, []byte(rk))
				} else if stamp, ok := commitStamp.Get(); ok {
					if commit := stamp.Time(); ts.After(commit.Truncate(time.Microsecond).Add(time.Microsecond - 1)) {
						add("TX-7", "column backfill chunk on table %d wrote future timestamp %s after commit stamp %s for column %s of row %x", tbl.ID, *got.Timestamp, commit.Format(time.RFC3339Nano), targetCol.Name, []byte(rk))
					}
				}
			default:
				expr, perr := syntax.ParseExpression(targetCol.Default.SQL)
				if perr != nil {
					add("TX-2", "column backfill chunk on table %d DEFAULT expression for %s failed to parse: %v", tbl.ID, targetCol.Name, perr)
					return
				}
				want, _, ok, eerr := sqlmodel.Eval(nil, nil, expr, targetCol.Type)
				if eerr != nil || !ok {
					add("TX-2", "column backfill chunk on table %d DEFAULT expression for %s failed: %v", tbl.ID, targetCol.Name, eerr)
					return
				}
				if history.RowText([]history.Value{got}) != history.RowText([]history.Value{want}) {
					add("TX-2", "column backfill chunk on table %d wrote %s for DEFAULT column %s of row %x, want %s", tbl.ID, history.RowText([]history.Value{got}), targetCol.Name, []byte(rk), history.RowText([]history.Value{want}))
				}
			}
		default:
			add("TX-2", "column backfill chunk on table %d targets column %s with no DEFAULT, GENERATED, or AUTO_INCREMENT", tbl.ID, targetCol.Name)
		}
	}
	for _, rk := range slices.Sorted(maps.Keys(ch.Puts)) {
		rt := ch.RowTables[rk]
		if rt == nil || rt.ID != tbl.ID {
			add("TX-2", "column backfill chunk on table %d modifies unrelated row %x", tbl.ID, []byte(rk))
			continue
		}
		oldRow, existed := m.rows[tbl.ID][rk]
		if !existed {
			add("TX-2", "column backfill chunk on table %d inserts non-existent row %x", tbl.ID, []byte(rk))
			continue
		}
		if _, inRange := slices.BinarySearch(eligible, rk); !inRange {
			add("TX-2", "column backfill chunk on table %d rewrites row %x outside its cursor range", tbl.ID, []byte(rk))
			continue
		}
		if prevRaw, hasRaw := m.rawRows[tbl.ID][rk]; hasRaw {
			if fids, ferr := codec.RowFieldIDs(tbl.ID, prevRaw); ferr == nil && slices.Contains(fids, colID) {
				add("TX-2", "column backfill chunk on table %d rewrites row %x that already has column %d", tbl.ID, []byte(rk), colID)
			}
		}
		newRow, decoded := ch.Stored[rk]
		if !decoded {
			add("TX-2", "column backfill chunk on table %d wrote undecodable row %x", tbl.ID, []byte(rk))
			continue
		}
		if newRow.RowID != oldRow.RowID {
			add("TX-2", "column backfill chunk on table %d changed row_id of row %x from %d to %d", tbl.ID, []byte(rk), oldRow.RowID, newRow.RowID)
		}
		for i := range tbl.Columns {
			if catalog.ColPos(i) == pos {
				continue
			}
			if history.RowText([]history.Value{oldRow.Values[i]}) != history.RowText([]history.Value{newRow.Values[i]}) {
				add("TX-2", "column backfill chunk on table %d altered non-target column %s of row %x", tbl.ID, tbl.Columns[i].Name, []byte(rk))
			}
		}
		verifyValue(rk, newRow)
	}
	if !hasRange {
		return
	}
	for _, rk := range eligible {
		prevRaw, hasRaw := m.rawRows[tbl.ID][rk]
		if !hasRaw {
			continue
		}
		fids, ferr := codec.RowFieldIDs(tbl.ID, prevRaw)
		if ferr != nil || slices.Contains(fids, colID) {
			continue
		}
		newRaw, written := ch.Puts[rk]
		if !written {
			add("TX-2", "column backfill chunk on table %d skipped row %x missing column %s", tbl.ID, []byte(rk), targetCol.Name)
			continue
		}
		newFids, nerr := codec.RowFieldIDs(tbl.ID, newRaw)
		if nerr != nil || !slices.Contains(newFids, colID) {
			add("TX-2", "column backfill chunk on table %d rewrote row %x without populating column %s", tbl.ID, []byte(rk), targetCol.Name)
		}
	}
}

func checkcoreRowIDCounterTableID(key []byte) (catalog.ObjectID, error) {
	_, id, ok := keyspace.GroupID(key)
	if !ok {
		return 0, fmt.Errorf("row_id_counter key %x does not decode", key)
	}
	return catalog.ObjectID(id), nil
}
