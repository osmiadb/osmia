package check

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/check/outboxcheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// visitNominalTypes calls fn for every nominal type reachable from tp.
func visitNominalTypes(tp types.Type, fn func(catalog.ObjectID, types.Type)) {
	switch tp.Kind() {
	case types.Nominal:
		fn(tp.NominalTarget().ID, tp)
	case types.Array:
		visitNominalTypes(tp.Elem(), fn)
	case types.Map:
		visitNominalTypes(tp.Key(), fn)
		visitNominalTypes(tp.Value(), fn)
	case types.Struct:
		for _, f := range tp.Fields() {
			visitNominalTypes(f.Type, fn)
		}
	case types.Int64, types.String, types.Bool, types.Uint64, types.Float64, types.Decimal,
		types.Bytes, types.UUID, types.Timestamp, types.Date, types.Interval, types.JSON:
	}
}

// CheckState checks TX-5 on the committed state m under layout: the rules of
// the primary key, of NULL, of the unique constraints, of the CHECK
// constraints, of the links, and of the indexes. The harness reads m from the
// data directory of a server.
//
//   - Each descriptor of a table decodes, and each name of a table in the
//     namespace public names the descriptor of a table.
//   - Each row is a row of a table that has a descriptor. Its key is the
//     encoding of a primary key of the table, and its value has a field for
//     each other column of the table.
//   - A column that does not allow NULL holds no NULL. A Struct with NULL in
//     a field that does not allow NULL does not decode.
//   - No two rows of one tenant have the same values of the columns of a
//     unique constraint, unless one of the values is NULL.
//   - The condition of each CHECK constraint is not FALSE on any row.
//   - Each value of a link, a REF column, that is not NULL names a row of
//     the target of the link, in the tenant of its own row.
//   - The entries of the indexes, of the unique constraints, and of the keys
//     of the links of a table are the entries that its rows give
//     (codec.Table.EntryKeys): each row has each of its entries, and each
//     entry is an entry of a row. So a read through an index finds the rows
//     of a read without it.
//
// The decode of a key takes only the bytes that the encoding of its values
// writes, and a key holds no NULL. So no two keys of rows hold one primary
// key, and no primary key holds NULL.
func CheckState(m history.Model, layout sqlmodel.TenantLayout) []history.Violation {
	return CheckStateWithProgress(m, layout, nil)
}

// CheckStateWithProgress checks TX-5 on m under layout using per-shard 0x27
// job_progress cursors (or any 0x27 records inside m.Tables when
// progressByShard is nil).
func CheckStateWithProgress(m history.Model, layout sqlmodel.TenantLayout, progressByShard map[ids.ShardID]map[ids.JobID]jobcheck.ShardJobProgress) []history.Violation {
	_, vs := decodeStateWithProgress(m, layout, progressByShard)
	_, avs := decodeAuthState(m, stateViolation)
	vs = append(vs, avs...)
	return append(vs, RuleViolationsWithProgress(m, layout, progressByShard)...)
}

func extractJobProgressFromState(m history.Model) map[ids.ShardID]map[ids.JobID]jobcheck.ShardJobProgress {
	byJob, err := jobcheck.ExtractShardProgress(m.Tables)
	if err != nil || len(byJob) == 0 {
		return nil
	}
	return map[ids.ShardID]map[ids.JobID]jobcheck.ShardJobProgress{shardmap.GlobalID: byJob}
}

func shardOfTableRow(layout sqlmodel.TenantLayout, t *catalog.Table, rawKey []byte) ids.ShardID {
	if !t.HasTenant() || t.Shared {
		return shardmap.GlobalID
	}
	_, kt, _, err := tablekey.DecodeTableRowPrefix(rawKey, t.TenantTypeID())
	if err != nil {
		return shardmap.GlobalID
	}
	tid, has := kt.ID()
	if !has {
		return shardmap.GlobalID
	}
	ref := layout.Ref(t.TenantTypeID(), tid)
	sh := layout.ShardOfTenant(shardmap.Default(), ref)
	if sh == "" {
		return shardmap.GlobalID
	}
	return ids.ShardID(sh)
}

func decodeRowIDCounterTableID(key []byte) (catalog.ObjectID, error) {
	return checkcore.DecodeRowIDCounterTableID(key)
}

// RuleViolations returns the violations of TX-5 of the rules of the tables
// of the state m: the unique constraints, the CHECK constraints, the links,
// and the entries (including single-column bitmap indexes, row_id_map, and
// row_id_counter). A row or a definition that does not decode is a violation
// that decodeState reports.
func RuleViolations(m history.Model) []history.Violation {
	return RuleViolationsWithProgress(m, sqlmodel.DefaultTenantLayout(), nil)
}

// RuleViolationsWithProgress returns TX-5 rule violations on m under layout,
// deciding per-row PendingDDL waivers from progressByShard (or 0x27 records in
// m.Tables when progressByShard is nil).
func RuleViolationsWithProgress(m history.Model, layout sqlmodel.TenantLayout, progressByShard map[ids.ShardID]map[ids.JobID]jobcheck.ShardJobProgress) []history.Violation {
	if progressByShard == nil {
		progressByShard = extractJobProgressFromState(m)
	}
	tables := map[catalog.ObjectID]*catalog.Table{}
	streams := map[catalog.ObjectID]*catalog.Stream{}
	nomTypes := map[catalog.ObjectID]*catalog.NominalType{}
	jobRecs := map[ids.JobID]jobfmt.JobRecord{}
	_, hasShardMap := m.Tables[string(keyspace.ShardMapKey())]
	for _, key := range slices.Sorted(maps.Keys(m.Tables)) {
		value := m.Tables[key]
		kb := []byte(key)
		if bytes.HasPrefix(kb, keys.Job.Tag()) {
			if jid, derr := keyspace.DecodeJobKey(kb); derr == nil {
				if rec, rerr := jobfmt.DecodeJobRecord([]byte(value)); rerr == nil {
					jobRecs[jid] = rec
				}
			}
			continue
		}
		if !bytes.HasPrefix(kb, keys.Descriptor.Tag()) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey(kb)
		if err != nil {
			continue
		}
		if d, err := catalog.DecodeDescriptor(id, []byte(value)); err == nil {
			switch d := d.(type) {
			case *catalog.Table:
				tables[id] = d
			case *catalog.Stream:
				streams[id] = d
			case *catalog.Queue:
				// A Queue keeps its events as a Stream does.
				streams[id] = &catalog.Stream{ID: d.ID, Schema: d.Schema}
			case *catalog.Schedule:
				// A Schedule keeps its ticks as a Queue keeps its events.
				streams[id] = &catalog.Stream{ID: d.ID}
			case *catalog.Event:
				// An EVENT keeps its records in the Stream layer and its
				// nominal type references in its column schema.
				streams[id] = &catalog.Stream{ID: d.ID, Schema: sqlmodel.EventLogSchema(d)}
			case *catalog.NominalType:
				nomTypes[id] = d
			case *catalog.Namespace, *catalog.Consumer:
			}
		}
	}
	sorted := slices.Sorted(maps.Keys(m.Tables))
	// within returns the keys of the state in the span.
	within := func(span keyspace.Span) []string {
		lo, _ := slices.BinarySearch(sorted, string(span.Start))
		hi, _ := slices.BinarySearch(sorted, string(span.End))
		return sorted[lo:hi]
	}
	var vs []history.Violation
	// Report orphan index_entry, unique_entry, row_id_map, row_id_counter,
	// and stream keys whose object has no descriptor.
	for _, key := range sorted {
		kb := []byte(key)
		switch {
		case bytes.HasPrefix(kb, keys.RowIdCounter.Tag()):
			id, err := decodeRowIDCounterTableID(kb)
			if err != nil {
				vs = append(vs, stateViolation("the row_id_counter key %x does not decode: %v", kb, err))
			} else if tables[id] == nil {
				vs = append(vs, stateViolation("the state has row_id_counter key %x of the table %d, which has no descriptor", kb, id))
			}
		case bytes.HasPrefix(kb, keys.RowIdMap.Tag()):
			id, _, _, err := tablekey.DecodeRowIdMapPrefix(kb, 0)
			if err != nil {
				vs = append(vs, stateViolation("the row_id_map key %x does not decode: %v", kb, err))
			} else if tables[catalog.ObjectID(id)] == nil {
				vs = append(vs, stateViolation("the state has row_id_map key %x of the table %d, which has no descriptor", kb, id))
			}
		case bytes.HasPrefix(kb, keys.IndexEntry.Tag()):
			id, _, _, _, err := tablekey.DecodeIndexEntryPrefix(kb, 0)
			if err != nil {
				vs = append(vs, stateViolation("the index_entry key %x does not decode: %v", kb, err))
			} else if tables[catalog.ObjectID(id)] == nil {
				vs = append(vs, stateViolation("the state has index_entry key %x of the table %d, which has no descriptor", kb, id))
			}
		case bytes.HasPrefix(kb, keys.UniqueEntry.Tag()):
			id, _, _, _, err := tablekey.DecodeUniqueEntryPrefix(kb, 0)
			if err != nil {
				vs = append(vs, stateViolation("the unique_entry key %x does not decode: %v", kb, err))
			} else if tables[catalog.ObjectID(id)] == nil {
				vs = append(vs, stateViolation("the state has unique_entry key %x of the table %d, which has no descriptor", kb, id))
			}
		case bytes.HasPrefix(kb, keys.StreamEvent.Tag()):
			id, _, _, err := streamkey.DecodeStreamEventPrefix(kb)
			if err != nil {
				vs = append(vs, stateViolation("the stream_event key %x does not decode: %v", kb, err))
			} else if streams[catalog.ObjectID(id)] == nil {
				vs = append(vs, stateViolation("the state has stream_event key %x of the stream %d, which has no descriptor", kb, id))
			}
		case bytes.HasPrefix(kb, keys.StreamMeta.Tag()):
			id, _, err := streamkey.DecodeStreamMetaPrefix(kb)
			if err != nil {
				vs = append(vs, stateViolation("the stream_meta key %x does not decode: %v", kb, err))
			} else if streams[catalog.ObjectID(id)] == nil {
				vs = append(vs, stateViolation("the state has stream_meta key %x of the stream %d, which has no descriptor", kb, id))
			}
		case bytes.HasPrefix(kb, keys.StreamEnd.Tag()):
			id, err := streamkey.DecodeStreamEndKey(kb)
			if err != nil {
				vs = append(vs, stateViolation("the stream_end key %x does not decode: %v", kb, err))
			} else if streams[catalog.ObjectID(id)] == nil {
				vs = append(vs, stateViolation("the state has stream_end key %x of the stream %d, which has no descriptor", kb, id))
			}
		case history.IsColumnarKey(kb):
			kind, id, ok := keyspace.GroupID(kb)
			switch {
			case !ok:
				vs = append(vs, stateViolation("the key %x of the projection of a table does not decode", kb))
			case tables[catalog.ObjectID(id)] == nil:
				vs = append(vs, stateViolation("the state has %s key %x of the table %d, which has no descriptor", kind.Name(), kb, id))
			case tables[catalog.ObjectID(id)].Shared:
				vs = append(vs, stateViolation("the state has %s key %x of the SHARED table %d, which has no projection", kind.Name(), kb, id))
			}
		}
	}
	type streamSeqKey struct {
		hasTenant bool
		tenant    string
		seq       ids.StreamSeq
	}
	streamHave := map[catalog.ObjectID]map[streamSeqKey]bool{}
	for _, sid := range slices.Sorted(maps.Keys(m.Streams)) {
		if streams[catalog.ObjectID(sid)] == nil {
			vs = append(vs, stateViolation("the stream layer has stream %d, which has no descriptor", sid))
			continue
		}
		have := map[streamSeqKey]bool{}
		for idx, se := range m.Streams[sid] {
			ev, err := logentry.DecodeStreamEvent([]byte(se.Data))
			if err != nil {
				vs = append(vs, stateViolation("the stream %d event %d at position %d does not decode: %v", sid, idx, se.Pos, err))
				continue
			}
			have[streamSeqKey{hasTenant: ev.HasTenant, tenant: ev.Tenant, seq: ev.Seq}] = true
		}
		streamHave[catalog.ObjectID(sid)] = have
	}
	for _, sid := range slices.Sorted(maps.Keys(streams)) {
		have := streamHave[sid]
		for _, key := range within(streamkey.StreamEventGroupSpan(sid)) {
			if _, kt, seq, err := streamkey.DecodeStreamBySeqKey([]byte(key)); err == nil {
				tid, hasTenant := kt.ID()
				if !have[streamSeqKey{hasTenant: hasTenant, tenant: tid, seq: seq}] {
					vs = append(vs, stateViolation("the stream %d has live stream_event key %x (seq %d), which is missing from the Stream layer", sid, key, seq))
				}
				continue
			}
			if _, kt, seq, err := streamkey.DecodeStreamSchedBySeqKey([]byte(key)); err == nil {
				tid, hasTenant := kt.ID()
				if !have[streamSeqKey{hasTenant: hasTenant, tenant: tid, seq: seq}] {
					vs = append(vs, stateViolation("the stream %d has scheduled stream_event key %x (seq %d), which is missing from the Stream layer", sid, key, seq))
				}
			}
		}
	}
	expectedNomUsers := map[catalog.ObjectID]map[[2]uint64]bool{}
	// The columns of the events of a Stream are users of their nominal
	// types too.
	for _, id := range slices.Sorted(maps.Keys(streams)) {
		for _, c := range streams[id].Schema.Columns {
			visitNominalTypes(c.Type, func(ntID catalog.ObjectID, _ types.Type) {
				if expectedNomUsers[ntID] == nil {
					expectedNomUsers[ntID] = map[[2]uint64]bool{}
				}
				expectedNomUsers[ntID][[2]uint64{uint64(id), uint64(c.ID)}] = true
			})
		}
	}
	for _, id := range slices.Sorted(maps.Keys(tables)) {
		t := tables[id]
		if t.Shared && t.HasTenant() {
			vs = append(vs, stateViolation("the table %d declares both SHARED and TENANT KEY", id))
		}
		for _, c := range t.Columns {
			visitNominalTypes(c.Type, func(ntID catalog.ObjectID, tp types.Type) {
				if expectedNomUsers[ntID] == nil {
					expectedNomUsers[ntID] = map[[2]uint64]bool{}
				}
				expectedNomUsers[ntID][[2]uint64{uint64(id), uint64(c.ID)}] = true
				nt := nomTypes[ntID]
				if nt == nil {
					vs = append(vs, stateViolation("the column %s of the table %d references nominal type %d, which has no descriptor", c.Name, id, ntID))
				} else if !sqlmodel.SameType(tp.ValueType().NonNull(), nt.Base) {
					vs = append(vs, stateViolation("the column %s of the table %d has base type %s for nominal type %d, want %s", c.Name, id, tp.ValueType().NonNull(), ntID, nt.Base))
				}
			})
		}
		rules, err := rulesOf(t)
		if err != nil {
			vs = append(vs, stateViolation("the rules of the table %d do not parse: %v", id, err))
			continue
		}
		pend, pvs := jobcheck.PendingExceptionsWithProgress(t, jobRecs, progressByShard, hasShardMap || len(jobRecs) > 0)
		vs = append(vs, pvs...)
		uniqueTupleOf := map[string]string{}
		state := tableState{
			t:          t,
			tables:     tables,
			layout:     layout,
			m:          m,
			pending:    pend,
			entries:    map[string]entryExpect{},
			rowIDMaps:  map[string][]byte{},
			maxRowIDs:  map[string]uint64{},
			fwdChunks:  map[string][]fwdChunkOff{},
			revEntries: map[string]revExpect{},
			uniques:    make([]map[string]string, len(rules.uniques)),
			within:     within,
		}
		for k := range state.uniques {
			state.uniques[k] = map[string]string{}
		}
		for _, key := range within(tablekey.TableRowGroupSpan(id)) {
			vs = append(vs, state.row(rules, key, uniqueTupleOf)...)
		}
		// Verify unique entries: reject any dangling or duplicate 0x03 entry
		// even for pending unique constraints; skip missing 0x03 only for an
		// eligible unfinished PendingDDL unique constraint.
		seenUniqueTuple := make(map[string]string)
		for _, key := range within(tablekey.UniqueEntryGroupSpan(id)) {
			if _, ok := state.entries[key]; !ok {
				vs = append(vs, stateViolation("the table %d has the entry %x, which no row of the table gives", id, key))
				continue
			}
			if tup, ok := uniqueTupleOf[key]; ok {
				if prev, dup := seenUniqueTuple[tup]; dup && prev != key {
					vs = append(vs, stateViolation("the table %d has duplicate unique_entry keys %x and %x for tuple %s", id, prev, key, tup))
				} else {
					seenUniqueTuple[tup] = key
				}
			}
		}
		for _, key := range slices.Sorted(maps.Keys(state.entries)) {
			if _, ok := m.Tables[key]; !ok {
				if !state.entries[key].required {
					continue
				}
				vs = append(vs, stateViolation("the table %d has no entry %x of the row %x", id, key, state.entries[key].rowKey))
			}
		}
		// Verify row_id_counter entries.
		hasRowIDs, hasBitmap := catalog.HasRowIDs(t), catalog.HasMaintenanceBitmapIndexes(t)
		counters := map[string]uint64{}
		for _, key := range within(tablekey.RowIdCounterGroupSpan(id)) {
			if !hasRowIDs && (!t.Shared || t.MaxIndexID == 0) {
				vs = append(vs, stateViolation("the table %d, which has no row IDs, has row_id_counter entry %x", id, key))
				continue
			}
			if _, _, err := tablekey.DecodeRowIdCounterKey([]byte(key), t.TenantTypeID()); err != nil {
				vs = append(vs, stateViolation("the table %d row_id_counter key %x does not decode: %v", id, key, err))
				continue
			}
			highest, err := codec.DecodeRowIDCounter([]byte(m.Tables[key]))
			if err != nil {
				vs = append(vs, stateViolation("the table %d row_id_counter entry %x does not decode: %v", id, key, err))
				continue
			}
			counters[key] = highest
		}
		for _, ctrKey := range slices.Sorted(maps.Keys(state.maxRowIDs)) {
			maxID := state.maxRowIDs[ctrKey]
			highest, ok := counters[ctrKey]
			if !ok {
				vs = append(vs, stateViolation("the table %d has live rows up to row_id %d and no row_id_counter entry %x", id, maxID, ctrKey))
			} else if highest < maxID {
				vs = append(vs, stateViolation("the table %d row_id_counter entry %x has highest_row_id %d, below max live row_id %d", id, ctrKey, highest, maxID))
			}
		}
		// Verify row_id_map entries.
		for _, key := range within(tablekey.RowIdMapGroupSpan(id)) {
			if !hasRowIDs {
				vs = append(vs, stateViolation("the table %d, which has no row IDs, has row_id_map entry %x", id, key))
				continue
			}
			if _, _, _, err := tablekey.DecodeRowIdMapKey([]byte(key), t.TenantTypeID()); err != nil {
				vs = append(vs, stateViolation("the table %d row_id_map key %x does not decode: %v", id, key, err))
				continue
			}
			if wantPK, ok := state.rowIDMaps[key]; !ok {
				vs = append(vs, stateViolation("the table %d has the row_id_map entry %x, which no row of the table gives", id, key))
			} else if !bytes.Equal([]byte(m.Tables[key]), wantPK) {
				vs = append(vs, stateViolation("the table %d row_id_map entry %x holds %x, want %x", id, key, m.Tables[key], wantPK))
			}
		}
		for _, key := range slices.Sorted(maps.Keys(state.rowIDMaps)) {
			if _, ok := m.Tables[key]; !ok {
				vs = append(vs, stateViolation("the table %d has no row_id_map entry %x of the row", id, key))
			}
		}
		// Verify bitmap forward (0x00) and reverse (0x01) index entries.
		for _, key := range within(tablekey.IndexEntryGroupSpan(id)) {
			if !hasBitmap {
				vs = append(vs, stateViolation("the unindexed table %d has index_entry %x", id, key))
				continue
			}
			_, isFwd := state.fwdChunks[key]
			_, isRev := state.revEntries[key]
			if !isFwd && !isRev {
				vs = append(vs, stateViolation("the table %d has the entry %x, which no row of the table gives", id, key))
			}
		}
		for _, key := range slices.Sorted(maps.Keys(state.fwdChunks)) {
			_, ixID, _, _, derr := tablekey.DecodeIndexEntryPrefix([]byte(key), t.TenantTypeID())
			isPendIx := derr == nil && pend.HasIndex(ixID)
			entries := state.fwdChunks[key]
			anyReq := slices.ContainsFunc(entries, func(e fwdChunkOff) bool { return e.required })
			val, ok := m.Tables[key]
			if !ok {
				if !anyReq {
					continue
				}
				vs = append(vs, stateViolation("the table %d has no entry %x of the row", id, key))
				continue
			}
			if len(val) == 0 {
				vs = append(vs, stateViolation("the table %d forward bitmap entry %x is empty", id, key))
				continue
			}
			ch, err := bitmap.DecodeChunk([]byte(val))
			if err != nil {
				vs = append(vs, stateViolation("the table %d forward bitmap entry %x does not decode: %v", id, key, err))
				continue
			}
			if canon := ch.Encode(); !bytes.Equal([]byte(val), canon) {
				vs = append(vs, stateViolation("the table %d forward bitmap entry %x is not canonically encoded", id, key))
				continue
			}
			wantOffs := make([]uint16, len(entries))
			for i, e := range entries {
				wantOffs[i] = e.off
			}
			slices.Sort(wantOffs)
			var gotOffs []uint16
			ch.ForEach(func(o uint16) bool {
				gotOffs = append(gotOffs, o)
				return true
			})
			if isPendIx {
				for _, o := range gotOffs {
					if !slices.Contains(wantOffs, o) {
						vs = append(vs, stateViolation("the table %d pending forward bitmap entry %x contains unexpected offset %d", id, key, o))
					}
				}
				for _, e := range entries {
					if e.required && !slices.Contains(gotOffs, e.off) {
						vs = append(vs, stateViolation("the table %d pending forward bitmap entry %x is missing required offset %d", id, key, e.off))
					}
				}
				continue
			}
			if !slices.Equal(gotOffs, wantOffs) {
				vs = append(vs, stateViolation("the table %d forward bitmap entry %x has offsets %v, want %v", id, key, gotOffs, wantOffs))
			}
		}
		for _, key := range slices.Sorted(maps.Keys(state.revEntries)) {
			val, ok := m.Tables[key]
			if !ok {
				if !state.revEntries[key].required {
					continue
				}
				vs = append(vs, stateViolation("the table %d has no entry %x of the row", id, key))
				continue
			}
			if !bytes.Equal([]byte(val), state.revEntries[key].value) {
				vs = append(vs, stateViolation("the table %d reverse bitmap entry %x holds %x, want %x", id, key, val, state.revEntries[key].value))
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(nomTypes)) {
		nt := nomTypes[id]
		listed := map[[2]uint64]bool{}
		for _, u := range nt.Users {
			t := tables[u.Table]
			if st := streams[u.Table]; t == nil && st != nil {
				pair := [2]uint64{uint64(u.Table), uint64(u.Column)}
				listed[pair] = true
				if _, ok := st.Schema.ColumnIndex(u.Column); !ok || !expectedNomUsers[id][pair] {
					vs = append(vs, stateViolation("the nominal type %d lists user column %d of the Stream %d, which does not reference it", id, u.Column, u.Table))
				}
				continue
			}
			if t == nil {
				vs = append(vs, stateViolation("the nominal type %d lists user table %d, which has no descriptor", id, u.Table))
				continue
			}
			if _, ok := t.ColumnIndex(u.Column); !ok {
				vs = append(vs, stateViolation("the nominal type %d lists user column %d of table %d, which does not exist", id, u.Column, u.Table))
				continue
			}
			pair := [2]uint64{uint64(u.Table), uint64(u.Column)}
			listed[pair] = true
			if !expectedNomUsers[id][pair] {
				vs = append(vs, stateViolation("the nominal type %d lists stale user column %d of table %d, whose type does not reference it", id, u.Column, u.Table))
			}
		}
		expected := slices.SortedFunc(maps.Keys(expectedNomUsers[id]), func(a, b [2]uint64) int {
			if a[0] != b[0] {
				if a[0] < b[0] {
					return -1
				}
				return 1
			}
			if a[1] < b[1] {
				return -1
			}
			if a[1] > b[1] {
				return 1
			}
			return 0
		})
		for _, pair := range expected {
			if !listed[pair] {
				vs = append(vs, stateViolation("the column %d of table %d references nominal type %d, which does not list it in Users", pair[1], pair[0], id))
			}
		}
	}
	return vs
}

// tableState is what ruleViolations finds in the rows of the table t of the
// state m, whose tables are tables: the entries that the rows give, with the
// key of the row of each, and the key of the row of each text of the values
// of each unique constraint of a tenant.
type fwdChunkOff struct {
	off      uint16
	required bool
}

type entryExpect struct {
	rowKey   string
	required bool
}

type revExpect struct {
	value    []byte
	required bool
}

type tableState struct {
	t          *catalog.Table
	tables     map[catalog.ObjectID]*catalog.Table
	layout     sqlmodel.TenantLayout
	m          history.Model
	pending    jobcheck.PendingExceptions
	entries    map[string]entryExpect
	rowIDMaps  map[string][]byte
	maxRowIDs  map[string]uint64
	fwdChunks  map[string][]fwdChunkOff
	revEntries map[string]revExpect
	uniques    []map[string]string
	// within returns the keys of m in a span, in their order.
	within func(keyspace.Span) []string
}

// stateRules are the rules of a table that the check of the state runs on
// its rows: the positions of the columns of each unique constraint, and the
// name and the condition of each CHECK constraint.
type stateRules struct {
	uniques [][]int
	checks  []stateCheck
}

// stateCheck is a CHECK constraint: its name and its condition.
type stateCheck struct {
	name string
	cond syntax.Expr
}

// rulesOf returns the rules of the table t.
func rulesOf(t *catalog.Table) (*stateRules, error) {
	r := &stateRules{}
	for _, u := range t.Uniques {
		pos := make([]int, len(u.Columns))
		for k, id := range u.Columns {
			p, ok := t.ColumnIndex(id)
			if !ok {
				return nil, fmt.Errorf("the unique constraint %s has the column ID %d, which the table does not have", u.Name, id)
			}
			pos[k] = int(p)
		}
		r.uniques = append(r.uniques, pos)
	}
	for _, ck := range t.Checks {
		e, err := syntax.ParseExpression(ck.Condition.SQL)
		if err != nil {
			return nil, fmt.Errorf("the condition of the CHECK constraint %s: %w", ck.Name, err)
		}
		r.checks = append(r.checks, stateCheck{name: ck.Name, cond: e})
	}
	return r, nil
}

// row checks the rules of the row of t at key, with the rules r, and notes
// its entries. It returns the violations of the row.
func (s *tableState) row(r *stateRules, key string, uniqueTupleOf map[string]string) []history.Violation {
	t := s.t
	st, err := (codec.Table{TableRef: catalog.TableRef{Def: Nullable(t)}}).DecodeStored([]byte(key), []byte(s.m.Tables[key]))
	if err != nil {
		return nil
	}
	kv, err := st.Row(MapCellLookup(s.m.Tables), codec.Every())
	if err != nil {
		return nil
	}
	typed, rowID := kv.Values(), kv.RowID()
	row := make([]history.Value, len(typed))
	for i, v := range typed {
		if row[i], err = sqlmodel.ValueOf(v, t.Columns[i].Type); err != nil {
			return nil
		}
	}
	var vs []history.Violation
	shard := shardOfTableRow(s.layout, t, []byte(key))
	ten := tenant.Key{}
	if pos, ok := t.ColumnIndex(t.TenantColumn); ok && t.HasTenant() {
		if ten, err = tenant.Of(t.TenantTypeID(), typed[pos], "the tenant column"); err != nil {
			return nil
		}
	}
	tn, _ := ten.Get()
	for k, pos := range r.uniques {
		if s.pending.MayLackUnique(t.Uniques[k].ID, shard, []byte(key)) {
			continue
		}
		values := []history.Value{history.StringValue(tn)}
		null := false
		for _, i := range pos {
			null = null || row[i].IsNull()
			values = append(values, row[i])
		}
		if null {
			continue
		}
		text := history.RowText(values)
		if other, ok := s.uniques[k][text]; ok {
			vs = append(vs, stateViolation("the rows %x and %x of the table %d have the values %s of the unique constraint %s", other, key, t.ID, text, t.Uniques[k].Name))
			continue
		}
		s.uniques[k][text] = key
	}
	for i, ck := range r.checks {
		if s.pending.MayLackCheck(t.Checks[i].ID, shard, []byte(key)) {
			continue
		}
		v, _, ok, err := sqlmodel.Eval(t, row, ck.cond, types.Of(types.Bool))
		switch {
		case err != nil:
			vs = append(vs, stateViolation("the condition of the CHECK constraint %s of the table %d does not evaluate on the row %x: %v", ck.name, t.ID, key, err))
		case ok && v.Bool != nil && !*v.Bool:
			vs = append(vs, stateViolation("the row %x of the table %d breaks the CHECK constraint %s", key, t.ID, ck.name))
		}
	}
	vs = append(vs, s.links(key, shard, row, typed, ten)...)
	if ks, err := (codec.Table{Def: Nullable(t)}).UniqueKeys(typed); err == nil {
		for k, entryKey := range ks {
			ek := string(entryKey)
			req := s.entries[ek].required || (k < len(t.Uniques) && !s.pending.MayLackUnique(t.Uniques[k].ID, shard, []byte(key)))
			s.entries[ek] = entryExpect{rowKey: key, required: req}
			if k >= len(r.uniques) {
				continue
			}
			values := []history.Value{history.StringValue(tn)}
			hasNull := false
			for _, i := range r.uniques[k] {
				hasNull = hasNull || row[i].IsNull()
				values = append(values, row[i])
			}
			if !hasNull {
				uniqueTupleOf[ek] = fmt.Sprintf("%s:%s", t.Uniques[k].Name, history.RowText(values))
			}
		}
	}
	if catalog.HasRowIDs(t) {
		if rowID == 0 {
			if !s.pending.MayLackZeroRowID(shard, []byte(key)) {
				vs = append(vs, stateViolation("the row %x of the table %d has no internal row ID", key, t.ID))
			}
		} else {
			be, err := (codec.Table{Def: Nullable(t)}).BitmapRowEntries(typed, rowID)
			if err != nil {
				vs = append(vs, stateViolation("the bitmap entries of row %x of the table %d do not encode: %v", key, t.ID, err))
			} else {
				mapKey := string(be.RowIDMapKey)
				if prevPK, dup := s.rowIDMaps[mapKey]; dup {
					vs = append(vs, stateViolation("the table %d has two live rows sharing row_id_map key %x (primary keys %x and %x)", t.ID, mapKey, prevPK, be.PKBytes))
				}
				s.rowIDMaps[mapKey] = be.PKBytes
				kt := keyspace.NoTenant()
				if t.HasTenant() {
					kt = keyspace.ForTenant(t.TenantTypeID(), tn)
				}
				if ctrKey, cerr := tablekey.RowIdCounterKey(t.ID, kt); cerr == nil {
					ck := string(ctrKey)
					if uint64(rowID) > s.maxRowIDs[ck] {
						s.maxRowIDs[ck] = uint64(rowID)
					}
				}
				off := tablekey.BitmapChunkOffset(rowID)
				for _, fk := range be.ForwardKeys {
					req := true
					if _, ixID, _, _, derr := tablekey.DecodeIndexEntryPrefix(fk, t.TenantTypeID()); derr == nil {
						req = !s.pending.MayLackIndex(ixID, shard, []byte(key))
					}
					s.fwdChunks[string(fk)] = append(s.fwdChunks[string(fk)], fwdChunkOff{off: off, required: req})
				}
				for _, rv := range be.Reverse {
					rk := string(rv.Key)
					req := true
					if _, ixID, _, _, derr := tablekey.DecodeIndexEntryPrefix(rv.Key, t.TenantTypeID()); derr == nil {
						req = !s.pending.MayLackIndex(ixID, shard, []byte(key))
					}
					s.revEntries[rk] = revExpect{value: rv.Value, required: req}
				}
			}
		}
	} else if rowID != 0 {
		// A row that a SHARED table wrote while it had a single-column bitmap
		// index keeps its internal row ID after the drop of the last such
		// index, until the next write of the row: the drop rewrites no row.
		// Track its row ID so the retained row_id_counter stays at or above it.
		if t.MaxIndexID == 0 {
			vs = append(vs, stateViolation("the row %x of the table %d, which has no row IDs, has non-zero internal row ID %d", key, t.ID, rowID))
		} else if ctrKey, cerr := tablekey.RowIdCounterKey(t.ID, keyspace.NoTenant()); cerr == nil {
			ck := string(ctrKey)
			if uint64(rowID) > s.maxRowIDs[ck] {
				s.maxRowIDs[ck] = uint64(rowID)
			}
		}
	}
	return vs
}

// links returns the violations of the links with ENFORCED of the row of t
// at key, with the values row and typed, of the tenant ten: a value of a
// link that names no row of its target, by its primary key or by the entry
// of a unique constraint. A link without ENFORCED can name a
// row that does not exist.
func (s *tableState) links(key string, shard ids.ShardID, row []history.Value, typed []types.Value, ten tenant.Key) []history.Violation {
	var vs []history.Violation
	t := s.t
	for _, lnk := range t.Links {
		if !lnk.Enforced || s.pending.MayLackLink(lnk.ID, shard, []byte(key)) {
			continue
		}
		keyVals := make([]types.Value, len(lnk.Columns))
		anyNull := false
		missing := false
		for i, colID := range lnk.Columns {
			pos, ok := t.ColumnIndex(colID)
			if !ok {
				missing = true
				break
			}
			if row[pos].IsNull() {
				anyNull = true
				break
			}
			keyVals[i] = typed[pos]
		}
		if anyNull || missing {
			continue
		}
		target := s.tables[lnk.TargetTable]
		if target == nil {
			vs = append(vs, stateViolation("the link %s of the row %x of the table %d names a row of the table %d, which has no descriptor", lnk.Name, key, t.ID, lnk.TargetTable))
			continue
		}
		of := ten
		if !target.HasTenant() {
			of = tenant.Key{}
		}
		if lnk.TargetUnique != 0 {
			span, err := codec.Table{Def: target, Tenant: of}.EntrySpan(lnk.TargetKeyOf(), keyVals)
			if err != nil {
				vs = append(vs, stateViolation("the link %s of the row %x of the table %d holds no values of a unique constraint of the table %d: %v", lnk.Name, key, t.ID, target.ID, err))
			} else if len(s.within(span)) == 0 {
				vs = append(vs, stateViolation("the link %s of the row %x of the table %d names the values %x of a unique constraint of the table %d, which no row has", lnk.Name, key, t.ID, span.Start, target.ID))
			}
			continue
		}
		named, err := codec.Table{Def: target, Tenant: of}.RowKey(keyVals)
		if err != nil {
			vs = append(vs, stateViolation("the link %s of the row %x of the table %d holds no key of the table %d: %v", lnk.Name, key, t.ID, target.ID, err))
			continue
		}
		if _, found := s.m.Tables[string(named)]; !found {
			vs = append(vs, stateViolation("the link %s of the row %x of the table %d names the row %x of the table %d, which does not exist", lnk.Name, key, t.ID, named, target.ID))
		}
	}
	return vs
}

// stateViolation returns a violation of TX-5 that the check of the state
// found.
func stateViolation(format string, args ...any) history.Violation {
	return txmodel.StateViolation(format, args...)
}

// nominalTypeText returns the definition of nt in a form that names the
// tables of its users by their names.
func nominalTypeText(nt *catalog.NominalType) string {
	users := make([]string, len(nt.Users))
	for i, u := range nt.Users {
		users[i] = fmt.Sprintf("%s.%d", u.TableName, u.Column)
	}
	slices.Sort(users)
	return fmt.Sprintf("%s tenant=%t users=%v", nt.Base, nt.IsTenant, users)
}

// decodedState is the content of the Table / State and Stream layers, with the tables and Streams of the namespace public decoded.
type decodedState struct {
	// tables holds each table of the namespace public by its name, types the
	// definition of each nominal type of the namespace public by its name,
	// with the tables of its users by their names and not by their object
	// IDs, which the run and the serial run can give apart, and
	// streams the value of the descriptor of each Stream of the namespace
	// public, which does not hold the object ID of the Stream, by its name.
	tables       map[string]decodedTable
	types        map[string]string
	streams      map[string]string
	streamEvents map[string][]string
	// other holds each key that is not a descriptor, a name, or a row of
	// such a table, a descriptor or a name of such a Stream, a key of the
	// events of the Streams, and not the id_counter, an entry, or a counter
	// of an AUTO_INCREMENT column, with its value.
	other map[string]string
}

// decodedTable is a table of the namespace public: the value of its
// descriptor, which does not hold the object ID of the table, and the rowSet
// of its rows.
type decodedTable struct {
	descriptor string
	rows       []string
	hasTTL     bool
}

// decodeState decodes the content of the Table / State and Stream layers of
// m under layout. It returns the violations of TX-5 that it finds on the way.
func decodeState(m history.Model, layout sqlmodel.TenantLayout) (decodedState, []history.Violation) {
	return decodeStateWithProgress(m, layout, nil)
}

func decodeStateWithProgress(m history.Model, layout sqlmodel.TenantLayout, progressByShard map[ids.ShardID]map[ids.JobID]jobcheck.ShardJobProgress) (decodedState, []history.Violation) {
	if progressByShard == nil {
		progressByShard = extractJobProgressFromState(m)
	}
	s := decodedState{
		tables:       map[string]decodedTable{},
		types:        map[string]string{},
		streams:      map[string]string{},
		streamEvents: map[string][]string{},
		other:        map[string]string{},
	}
	var vs []history.Violation
	tables := map[catalog.ObjectID]*catalog.Table{}
	jobRecs := map[ids.JobID]jobfmt.JobRecord{}
	_, hasShardMap := m.Tables[string(keyspace.ShardMapKey())]
	names := map[catalog.ObjectID]string{}
	nomTypes := map[catalog.ObjectID]string{}
	typeNames := map[catalog.ObjectID]string{}
	streams := map[catalog.ObjectID]string{}
	streamNames := map[catalog.ObjectID]string{}
	rowKeys := map[catalog.ObjectID][]string{}
	for _, key := range slices.Sorted(maps.Keys(m.Tables)) {
		k, value := []byte(key), m.Tables[key]
		switch {
		case bytes.HasPrefix(k, keys.Descriptor.Tag()):
			id, err := catalog.DecodeDescriptorKey(k)
			if err != nil {
				vs = append(vs, stateViolation("the descriptor key %x does not decode: %v", k, err))
				continue
			}
			d, err := catalog.DecodeDescriptor(id, []byte(value))
			if err != nil {
				vs = append(vs, stateViolation("the descriptor of the object %d does not decode: %v", id, err))
				continue
			}
			if t, ok := d.(*catalog.Table); ok {
				tables[id] = t
				continue
			}
			if nt, ok := d.(*catalog.NominalType); ok {
				nomTypes[id] = nominalTypeText(nt)
				continue
			}
			switch d.(type) {
			case *catalog.Stream, *catalog.Queue, *catalog.Schedule, *catalog.Event:
				streams[id] = value
				continue
			case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Consumer:
			}
		case bytes.HasPrefix(k, keys.Name.Tag()):
			ns, name, err := catalog.DecodeNameKey(k)
			if err != nil {
				vs = append(vs, stateViolation("the name key %x does not decode: %v", k, err))
				continue
			}
			target, err := catalog.DecodeNameTarget([]byte(value))
			if err != nil {
				vs = append(vs, stateViolation("the name %s does not decode: %v", name, err))
				continue
			}
			if ns == catalog.PublicID && target.Kind == catalog.KindTable {
				names[target.ID] = name
				continue
			}
			if ns == catalog.PublicID && target.Kind == catalog.KindType {
				typeNames[target.ID] = name
				continue
			}
			if ns == catalog.PublicID && (target.Kind == catalog.KindStream || target.Kind == catalog.KindQueue || target.Kind == catalog.KindSchedule || target.Kind == catalog.KindEvent) {
				streamNames[target.ID] = name
				continue
			}
		case streamcheck.IsStreamKey(k), checkcore.IsEventKey(k), consumercheck.IsConsumerKey(k), bytes.HasPrefix(k, keys.ScheduleState.Tag()):
			// The keys of the events hold the times and the positions that
			// the server gives the events when it commits them, and the keys
			// of the Consumers the deliveries, which only the run makes. The
			// state of the firing of a Schedule holds the times that the
			// clock of the run passed. The checks of the Streams, of the
			// Consumers, and of the Schedules follow them through the
			// entries.
			continue
		case checkcore.IsStatsKey(k), isShardLocalJobProgressKey(k):
			// Statement stats, tenant stats, and job_progress records hold
			// per-run timestamps, operational aggregates, or random job UUIDs
			// that differ across independent runs.
			continue
		case checkcore.IsJobKey(k):
			jid, kerr := keyspace.DecodeJobKey(k)
			if kerr != nil {
				vs = append(vs, stateViolation("the job key %x does not decode: %v", k, kerr))
			} else if rec, rerr := jobfmt.DecodeJobRecord([]byte(value)); rerr != nil {
				vs = append(vs, stateViolation("the job record %x does not decode: %v", k, rerr))
			} else {
				jobRecs[jid] = rec
			}
			continue
		case history.IsColumnarKey(k):
			// The keys of the projection of the tables are local to each
			// replica: each seals and rewrites on its own time.
			continue
		case isAuthKey(k):
			// Auth catalog records (0x0d..0x11) are validated strictly by
			// decodeAuthState and compared logically across serial runs.
			continue
		case outboxcheck.IsOutboxKey(k):
			// The keys of the events of EMIT ASYNC INTO hold the times and
			// the positions that the server gives the events when it commits
			// and delivers them, and the state of the operational controls
			// what the controls of the run did, which the serial run does
			// not make.
			continue
		case bytes.HasPrefix(k, keys.IdCounter.Tag()), txmodel.IsEntryKey(k),
			bytes.HasPrefix(k, keys.RowIdMap.Tag()), bytes.HasPrefix(k, keys.RowIdCounter.Tag()),
			bytes.HasPrefix(k, keys.AutoIncrement.Tag()), bytes.HasPrefix(k, keys.RowCell.Tag()):
			// The entries and external cells follow from the rows, which
			// CheckState and CheckShardRowCells compare with them. A counter
			// of an AUTO_INCREMENT column is at least the highest number that
			// it gave, and can be higher.
			continue
		case bytes.HasPrefix(k, keys.TableRow.Tag()):
			id, err := RowTable(k)
			if err != nil {
				vs = append(vs, stateViolation("the key %x of a row does not decode: %v", k, err))
				continue
			}
			rowKeys[id] = append(rowKeys[id], key)
			continue
		}
		s.other[key] = value
	}
	for _, id := range slices.Sorted(maps.Keys(typeNames)) {
		d, ok := nomTypes[id]
		if !ok {
			vs = append(vs, stateViolation("the name %s names the nominal type %d, which has no descriptor", typeNames[id], id))
			continue
		}
		if i := slices.IndexFunc(sqlmodel.TenantTypes, func(tt sqlmodel.TenantTypeDef) bool { return tt.Name == typeNames[id] }); i >= 0 && ids.TenantTypeID(id) != layout.Base()+ids.TenantTypeID(i) {
			vs = append(vs, stateViolation("the tenant type %s has the object ID %d, and the checks of the harness take %d: the load created another object before it", typeNames[id], id, layout.Base()+ids.TenantTypeID(i)))
		}
		s.types[typeNames[id]] = d
	}
	for _, id := range slices.Sorted(maps.Keys(streamNames)) {
		d, ok := streams[id]
		if !ok {
			vs = append(vs, stateViolation("the name %s names the Stream %d, which has no descriptor", streamNames[id], id))
			continue
		}
		s.streams[streamNames[id]] = d
		if evs, ok := m.Streams[logentry.StreamID(id)]; ok {
			var texts []string
			for _, se := range evs {
				if ev, err := logentry.DecodeStreamEvent([]byte(se.Data)); err == nil && isLiveStreamEvent(m, logentry.StreamID(id), ev) {
					texts = append(texts, canonicalStreamEvent(ev))
				}
			}
			slices.Sort(texts)
			s.streamEvents[streamNames[id]] = texts
		}
	}
	for _, id := range slices.Sorted(maps.Keys(names)) {
		if tables[id] == nil {
			vs = append(vs, stateViolation("the name %s names the table %d, which has no descriptor", names[id], id))
			continue
		}
		s.tables[names[id]] = decodedTable{
			descriptor: m.Tables[string(catalog.DescriptorKey(id))],
			hasTTL:     tableHasTTL(tables[id]),
		}
	}
	for _, id := range slices.Sorted(maps.Keys(rowKeys)) {
		t, ks := tables[id], rowKeys[id]
		if t == nil {
			vs = append(vs, stateViolation("the state has rows of the table %d, which has no descriptor: %d rows", id, len(ks)))
			continue
		}
		name, named := names[id]
		if !named {
			name = fmt.Sprintf("%d", id)
		}
		pend, _ := jobcheck.PendingExceptionsWithProgress(t, jobRecs, progressByShard, hasShardMap || len(jobRecs) > 0)
		look := MapCellLookup(m.Tables)
		var rows [][]history.Value
		for _, key := range ks {
			shard := shardOfTableRow(layout, t, []byte(key))
			r, problem := checkStateRow(t, []byte(key), []byte(m.Tables[key]), look, func(colID catalog.ColumnID) bool {
				return pend.HasColumn(colID) && pend.MayLackColumn(colID, shard, []byte(key))
			})
			if problem != "" {
				vs = append(vs, stateViolation("the row %x of the table %s %s", key, name, problem))
			}
			if r.Values != nil {
				rows = append(rows, r.Values)
			}
		}
		if !named {
			continue
		}
		dt := s.tables[name]
		dt.rows = history.RowSet(rows)
		s.tables[name] = dt
	}
	return s, vs
}

// storedRow holds a decoded table row.
type storedRow = txmodel.StoredRow

func checkStateRow(t *catalog.Table, key, value []byte, look codec.Lookup, mayLack func(catalog.ColumnID) bool) (storedRow, string) {
	r, err := txmodel.DecodeRowWithLookup(t, key, value, look)
	if err != nil {
		return storedRow{}, fmt.Sprintf("does not decode: %v", err)
	}
	var fids []catalog.ColumnID
	fidsDecoded := false
	var cols []string
	for i, c := range t.Columns {
		if !r.Values[i].IsNull() || c.Type.Nullable() {
			continue
		}
		if c.Stage != catalog.StagePublic && mayLack != nil && mayLack(c.ID) {
			if !fidsDecoded {
				var ferr error
				fids, ferr = codec.RowFieldIDs(t.ID, value)
				fidsDecoded = ferr == nil
			}
			if fidsDecoded && !slices.Contains(fids, c.ID) {
				continue
			}
		}
		cols = append(cols, c.Name)
	}
	if len(cols) > 0 {
		return r, fmt.Sprintf("has NULL in the columns %s, which do not allow NULL", strings.Join(cols, ", "))
	}
	return r, ""
}

// Nullable returns a copy of t in which each column that can allow NULL
// allows NULL, so that a row with NULL in a column that does not allow NULL
// decodes. An Array and a Map cannot allow NULL.
func Nullable(t *catalog.Table) *catalog.Table {
	return checkcore.Nullable(t)
}

// isLiveStreamEvent reports whether ev still has a live visible or scheduled
// stream_event index key in m.Tables (excluding purged or truncated positions
// awaiting background StreamDelete retirement).
func isLiveStreamEvent(m history.Model, sid logentry.StreamID, ev logentry.StreamEvent) bool {
	kt := keyspace.NoTenant()
	if ev.HasTenant {
		kt = keyspace.ForTenant(ev.TenantTypeID, ev.Tenant)
	}
	if k, err := streamkey.StreamBySeqKey(sid, kt, ev.Seq); err == nil {
		if _, ok := m.Tables[string(k)]; ok {
			return true
		}
	}
	if k, err := streamkey.StreamSchedBySeqKey(sid, kt, ev.Seq); err == nil {
		if _, ok := m.Tables[string(k)]; ok {
			return true
		}
	}
	if k, err := eventkey.EventBySeqKey(ids.ObjectID(sid), kt, ev.Seq); err == nil {
		if _, ok := m.Tables[string(k)]; ok {
			return true
		}
	}
	return false
}

// canonicalStreamEvent returns a deterministic non-temporal representation of
// ev for serial-equivalence comparison (omitting event_id, seq, emitted_at,
// and visible_at).
func canonicalStreamEvent(ev logentry.StreamEvent) string {
	var b strings.Builder
	fmt.Fprintf(&b, "t=%t:%q|ok=%t:%q|h=", ev.HasTenant, ev.Tenant, ev.HasOrderingKey, ev.OrderingKey)
	for i, h := range ev.Headers {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%q=%q", h.Name, h.Value.Raw())
	}
	b.WriteString("|p=")
	b.WriteString(hex.EncodeToString(ev.Payload.Bytes()))
	return b.String()
}
