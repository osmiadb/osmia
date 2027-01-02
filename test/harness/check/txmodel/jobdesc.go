package txmodel

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func checkNoForbiddenJobEffects(ch *EntryChanges, allowRecords bool, add func(invariant, format string, args ...any)) {
	if len(ch.Names) > 0 || len(ch.TypeNames) > 0 || ch.Counter || ch.System {
		add("TX-2", "job commit mutates unexpected catalog names or instance metadata")
	}
	if len(ch.Orphans) > 0 || len(ch.Deletes) > 0 || len(ch.Other) > 0 || len(ch.RecordDeletes) > 0 {
		add("TX-2", "job commit has unexpected orphan, delete, other, or record-delete mutations")
	}
	if !allowRecords && len(ch.Records) > 0 {
		add("TX-2", "job commit unexpectedly writes %d idempotency records", len(ch.Records))
	}
	if len(ch.StreamNames) > 0 || len(ch.Events) > 0 || len(ch.EventLogNames) > 0 || len(ch.EventEntries) > 0 || len(ch.DroppedObjects) > 0 {
		add("TX-2", "job commit unexpectedly mutates stream names, events, or dropped objects")
	}
	if len(ch.Consumers) > 0 || len(ch.ConsumerNames) > 0 || len(ch.CState) > 0 || len(ch.Fences) > 0 {
		add("TX-2", "job commit unexpectedly mutates consumer or fence state")
	}
	if len(ch.Schedules) > 0 || len(ch.ScheduleNames) > 0 || len(ch.SchedState) > 0 || len(ch.Outbox) > 0 {
		add("TX-2", "job commit unexpectedly mutates schedule or outbox state")
	}
	if len(ch.Stats) > 0 || len(ch.Auth) > 0 || len(ch.TenantJobs) > 0 || len(ch.ActiveDMLJobs) > 0 {
		add("TX-2", "job commit unexpectedly mutates stats, auth, tenant_job, or active_dml_job keys")
	}
}

func checkNoDataEffects(ch *EntryChanges, add func(invariant, format string, args ...any)) {
	if len(ch.Puts) > 0 || len(ch.Entries) > 0 || len(ch.Counters) > 0 || len(ch.RowIDCounters) > 0 {
		add("TX-2", "meta job commit unexpectedly mutates rows, entries, or counters")
	}
	if len(ch.JobProgress) > 0 {
		add("TX-2", "meta job commit unexpectedly mutates job_progress keys")
	}
}

func checkMetaOwnerShard(shard opt.Val[ids.ShardID], what string, jid ids.JobID, add func(invariant, format string, args ...any)) {
	if sid, known := shard.Get(); known && sid != shardmap.MetaID {
		add("TX-2", "%s commit for job %s appeared on non-Meta shard %q", what, jid, sid)
	}
}

func descriptorBytesEqual(a, b catalog.Descriptor) (bool, error) {
	ab, err := catalog.EncodeDescriptor(a)
	if err != nil {
		return false, err
	}
	bb, err := catalog.EncodeDescriptor(b)
	if err != nil {
		return false, err
	}
	return bytes.Equal(ab, bb), nil
}

func checkDescMap[D catalog.Descriptor](
	kind string,
	got, want map[ids.ObjectID]D,
	what string,
	add func(invariant, format string, args ...any),
) {
	for _, id := range slices.Sorted(maps.Keys(want)) {
		g, ok := got[id]
		if !ok {
			add("TX-2", "%s omits expected %s descriptor %d", what, kind, id)
			continue
		}
		eq, err := descriptorBytesEqual(g, want[id])
		if err != nil {
			add("TX-2", "%s cannot compare %s descriptor %d: %v", what, kind, id, err)
			continue
		}
		if !eq {
			add("TX-2", "%s writes mismatched %s descriptor %d", what, kind, id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(got)) {
		if _, ok := want[id]; !ok {
			add("TX-2", "%s unexpectedly writes %s descriptor %d", what, kind, id)
		}
	}
}

func checkExactDescriptors(
	wantTables map[ids.ObjectID]*catalog.Table,
	wantStreams map[ids.ObjectID]*catalog.Stream,
	wantQueues map[ids.ObjectID]*catalog.Queue,
	wantTypes map[ids.ObjectID]*catalog.NominalType,
	ch *EntryChanges,
	what string,
	add func(invariant, format string, args ...any),
) {
	checkDescMap("table", ch.Tables, wantTables, what, add)
	checkDescMap("stream", ch.Streams, wantStreams, what, add)
	checkDescMap("queue", ch.Queues, wantQueues, what, add)
	checkDescMap("nominal type", ch.Types, wantTypes, what, add)
}

func splitPeerDescriptors(primary *catalog.Table, peers []catalog.Descriptor) (
	tables map[ids.ObjectID]*catalog.Table,
	streams map[ids.ObjectID]*catalog.Stream,
	queues map[ids.ObjectID]*catalog.Queue,
	err error,
) {
	tables = map[ids.ObjectID]*catalog.Table{primary.ID: primary}
	streams = map[ids.ObjectID]*catalog.Stream{}
	queues = map[ids.ObjectID]*catalog.Queue{}
	for _, p := range peers {
		switch d := p.(type) {
		case *catalog.Table:
			tables[d.ID] = d
		case *catalog.Stream:
			streams[d.ID] = d
		case *catalog.Queue:
			queues[d.ID] = d
		case *catalog.Namespace, *catalog.NominalType, *catalog.Consumer, *catalog.Schedule, *catalog.Event:
			return nil, nil, nil, fmt.Errorf("unexpected online DDL peer descriptor %T", p)
		default:
			return nil, nil, nil, fmt.Errorf("unexpected online DDL peer descriptor %T", p)
		}
	}
	return tables, streams, queues, nil
}

func loadPeersFromModel(m *Model, tbl *catalog.Table, jid ids.JobID) ([]catalog.Descriptor, error) {
	peerIDs, err := catalog.OnlineDDLPeerIDs(tbl, jid)
	if err != nil {
		return nil, err
	}
	peers := make([]catalog.Descriptor, 0, len(peerIDs))
	for _, id := range peerIDs {
		switch {
		case m.tables[id] != nil:
			peers = append(peers, m.tables[id])
		case m.streamDefs[id] != nil:
			peers = append(peers, m.streamDefs[id])
		case m.queues[id] != nil:
			peers = append(peers, m.queues[id])
		default:
			return nil, fmt.Errorf("peer descriptor %d for job %s missing from model", id, jid)
		}
	}
	return peers, nil
}

func collectTypeIDs(tp types.Type, out map[ids.ObjectID]bool) {
	tp = tp.NonNull()
	switch tp.Kind() {
	case types.Nominal:
		if tid := tp.NominalTarget().ID; tid != 0 {
			out[tid] = true
		}
	case types.Array:
		collectTypeIDs(tp.Elem(), out)
	case types.Map:
		collectTypeIDs(tp.Key(), out)
		collectTypeIDs(tp.Value(), out)
	case types.Struct:
		for _, f := range tp.Fields() {
			collectTypeIDs(f.Type, out)
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON:
	}
}

func expectedRegisterTypes(m *Model, newTbl *catalog.Table, jid ids.JobID, tableFull string) (map[ids.ObjectID]*catalog.NominalType, error) {
	want := map[ids.ObjectID]*catalog.NominalType{}
	for _, p := range newTbl.PendingDDL {
		if p == nil || p.DDLHeader().JobID != jid {
			continue
		}
		switch op := p.(type) {
		case catalog.PendingBackfillColumn:
			pos, ok := newTbl.ColumnIndex(op.ColumnID)
			if !ok {
				return nil, fmt.Errorf("pending backfill column %d missing on table %d", op.ColumnID, newTbl.ID)
			}
			tids := map[ids.ObjectID]bool{}
			collectTypeIDs(newTbl.Columns[pos].Type, tids)
			for _, tid := range slices.Sorted(maps.Keys(tids)) {
				orig := m.types[tid]
				if orig == nil {
					return nil, fmt.Errorf("nominal type %d referenced by column %d missing from model", tid, op.ColumnID)
				}
				cp := orig.Clone()
				cp.AddUser(catalog.TypeUser{UserKind: catalog.KindTable, Table: newTbl.ID, Column: op.ColumnID, TableName: tableFull})
				want[tid] = cp
			}
		case catalog.PendingSetColumnTenantType:
			tid := ids.ObjectID(op.TenantTypeID)
			orig := m.types[tid]
			if orig == nil {
				return nil, fmt.Errorf("nominal type %d referenced by pending tenant-type conversion missing from model", tid)
			}
			cp := orig.Clone()
			cp.AddUser(catalog.TypeUser{UserKind: catalog.KindTable, Table: newTbl.ID, Column: op.ColumnID, TableName: tableFull})
			want[tid] = cp
		case catalog.PendingAddIndex, catalog.PendingAddUnique, catalog.PendingAddCheck,
			catalog.PendingAddLink, catalog.PendingSetNotNull, catalog.PendingRebuildKey:
		}
	}
	return want, nil
}

func expectedAbortTypes(m *Model, oldTbl *catalog.Table, jid ids.JobID) (map[ids.ObjectID]*catalog.NominalType, error) {
	want := map[ids.ObjectID]*catalog.NominalType{}
	applyRemove := func(tid ids.ObjectID, colID catalog.ColumnID) error {
		nt := want[tid]
		if nt == nil {
			orig := m.types[tid]
			if orig == nil {
				return fmt.Errorf("nominal type %d missing from model", tid)
			}
			nt = orig.Clone()
		}
		nt.RemoveUser(oldTbl.ID, colID)
		want[tid] = nt
		return nil
	}
	for _, p := range oldTbl.PendingDDL {
		if p == nil || p.DDLHeader().JobID != jid {
			continue
		}
		switch op := p.(type) {
		case catalog.PendingSetColumnTenantType:
			if err := applyRemove(ids.ObjectID(op.TenantTypeID), op.ColumnID); err != nil {
				return nil, err
			}
		case catalog.PendingBackfillColumn:
			pos, ok := oldTbl.ColumnIndex(op.ColumnID)
			if !ok {
				continue
			}
			tids := map[ids.ObjectID]bool{}
			collectTypeIDs(oldTbl.Columns[pos].Type, tids)
			for _, tid := range slices.Sorted(maps.Keys(tids)) {
				if err := applyRemove(tid, op.ColumnID); err != nil {
					return nil, err
				}
			}
		case catalog.PendingAddIndex, catalog.PendingAddUnique, catalog.PendingAddCheck,
			catalog.PendingAddLink, catalog.PendingSetNotNull, catalog.PendingRebuildKey:
		}
	}
	return want, nil
}

func checkExactDroppedRanges(oldTbl, newTbl *catalog.Table, got []logentry.TableDeleteRange, add func(invariant, format string, args ...any)) {
	if oldTbl == nil || newTbl == nil {
		if len(got) > 0 {
			add("TX-2", "job commit deletes %d ranges without a table descriptor transition", len(got))
		}
		return
	}
	spans, err := catalog.DroppedSpans(oldTbl, newTbl)
	if err != nil {
		add("TX-2", "compute dropped spans for table %d: %v", oldTbl.ID, err)
		return
	}
	want := make(map[RangeKey]bool, len(spans))
	for _, sp := range spans {
		want[RangeKey{Lower: string(sp.Start), Upper: string(sp.End)}] = true
	}
	seen := make(map[RangeKey]bool, len(got))
	for _, r := range got {
		rk := RangeKey{Lower: string(r.Lower), Upper: string(r.Upper)}
		seen[rk] = true
		if !want[rk] {
			add("TX-2", "job commit deletes unexpected range [%x, %x)", r.Lower, r.Upper)
		}
	}
	for _, sp := range spans {
		rk := RangeKey{Lower: string(sp.Start), Upper: string(sp.End)}
		if !seen[rk] {
			add("TX-2", "job commit omits expected dropped range [%x, %x)", sp.Start, sp.End)
		}
	}
}

func checkAbortTransition(m *Model, tableID ids.ObjectID, jid ids.JobID, what string, ch *EntryChanges, add func(invariant, format string, args ...any)) {
	oldTbl := m.tables[tableID]
	if oldTbl == nil {
		checkExactDescriptors(nil, nil, nil, nil, ch, what, add)
		if len(ch.Ranges) > 0 {
			add("TX-2", "%s deleted %d ranges with no table descriptor", what, len(ch.Ranges))
		}
		return
	}
	if _, hadPending := oldTbl.PendingHeader(jid); !hadPending {
		checkExactDescriptors(nil, nil, nil, nil, ch, what, add)
		if len(ch.Ranges) > 0 {
			add("TX-2", "%s deleted %d ranges without pending DDL", what, len(ch.Ranges))
		}
		return
	}
	peers, err := loadPeersFromModel(m, oldTbl, jid)
	if err != nil {
		add("TX-2", "%s cannot load peers for table %d: %v", what, tableID, err)
		return
	}
	wantDef, wantPeers, err := catalog.AbortOnlineDDL(oldTbl, jid, peers)
	if err != nil {
		add("TX-2", "%s cannot compute AbortOnlineDDL for table %d: %v", what, tableID, err)
		return
	}
	wt, ws, wq, err := splitPeerDescriptors(wantDef, wantPeers)
	if err != nil {
		add("TX-2", "%s invalid peer descriptor: %v", what, err)
		return
	}
	wty, err := expectedAbortTypes(m, oldTbl, jid)
	if err != nil {
		add("TX-2", "%s cannot compute expected nominal types: %v", what, err)
		return
	}
	checkExactDescriptors(wt, ws, wq, wty, ch, what, add)
	checkExactDroppedRanges(oldTbl, wantDef, ch.Ranges, add)
}

func initialStageOfPending(p catalog.PendingDDL) catalog.SchemaStage {
	return catalog.MatchPendingDDL(p, catalog.PendingDDLCases[catalog.SchemaStage]{
		AddIndex:            func(catalog.PendingAddIndex) catalog.SchemaStage { return catalog.StageDeleteOnly },
		AddUnique:           func(catalog.PendingAddUnique) catalog.SchemaStage { return catalog.StageDeleteOnly },
		AddCheck:            func(catalog.PendingAddCheck) catalog.SchemaStage { return catalog.StageWriteOnly },
		AddLink:             func(catalog.PendingAddLink) catalog.SchemaStage { return catalog.StageWriteOnly },
		SetNotNull:          func(catalog.PendingSetNotNull) catalog.SchemaStage { return catalog.StageWriteOnly },
		SetColumnTenantType: func(catalog.PendingSetColumnTenantType) catalog.SchemaStage { return catalog.StageWriteOnly },
		BackfillColumn:      func(catalog.PendingBackfillColumn) catalog.SchemaStage { return catalog.StageDeleteOnly },
		RebuildKey:          func(catalog.PendingRebuildKey) catalog.SchemaStage { return catalog.StageDeleteOnly },
	})
}

func checkRegisterMaxIDs(oldTbl, undone *catalog.Table, p catalog.PendingDDL, what string, add func(invariant, format string, args ...any)) {
	dCol := int64(undone.MaxColumnID) - int64(oldTbl.MaxColumnID)
	dIdx := int64(undone.MaxIndexID) - int64(oldTbl.MaxIndexID)
	dCon := int64(undone.MaxConstraintID) - int64(oldTbl.MaxConstraintID)
	dLnk := int64(undone.MaxLinkID) - int64(oldTbl.MaxLinkID)
	wantCol, wantIdx, wantCon, wantLnk := int64(0), int64(0), int64(0), int64(0)
	catalog.MatchPendingDDL(p, catalog.PendingDDLCases[struct{}]{
		AddIndex:            func(catalog.PendingAddIndex) struct{} { wantIdx = 1; return struct{}{} },
		AddUnique:           func(catalog.PendingAddUnique) struct{} { wantCon = 1; return struct{}{} },
		AddCheck:            func(catalog.PendingAddCheck) struct{} { wantCon = 1; return struct{}{} },
		AddLink:             func(catalog.PendingAddLink) struct{} { wantLnk = 1; return struct{}{} },
		SetNotNull:          func(catalog.PendingSetNotNull) struct{} { return struct{}{} },
		SetColumnTenantType: func(catalog.PendingSetColumnTenantType) struct{} { return struct{}{} },
		BackfillColumn:      func(catalog.PendingBackfillColumn) struct{} { wantCol = 1; return struct{}{} },
		RebuildKey: func(op catalog.PendingRebuildKey) struct{} {
			if op.Target == nil {
				return struct{}{}
			}
			catalog.MatchRebuildKeyTarget(op.Target, catalog.RebuildKeyTargetCases[struct{}]{
				Index:  func(catalog.RebuildIndexTarget) struct{} { wantIdx = 1; return struct{}{} },
				Unique: func(catalog.RebuildUniqueTarget) struct{} { wantCon = 1; return struct{}{} },
			})
			return struct{}{}
		},
	})
	if dCol != wantCol || dIdx != wantIdx || dCon != wantCon || dLnk != wantLnk {
		add("TX-2", "%s changed Max*ID deltas to (col=%d idx=%d con=%d lnk=%d), want (col=%d idx=%d con=%d lnk=%d)", what, dCol, dIdx, dCon, dLnk, wantCol, wantIdx, wantCon, wantLnk)
	}
}
