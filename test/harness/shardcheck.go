package harness

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/storage/columnar"
)

// CheckNameShards is the name of the shard topology, catalog synchronization,
// and CommitLog group recovery checks.
const CheckNameShards = "shards"

func shardViolation(invariant, format string, args ...any) Violation {
	return Violation{
		Check:     CheckNameShards,
		Invariant: invariant,
		Message:   fmt.Sprintf(format, args...),
	}
}

// isCatalogKey reports whether key belongs to a catalog kind (or ClusterState)
// that lives on Meta and is replicated to Data Shards.
func isCatalogKey(key []byte) bool {
	for _, k := range keys.Kinds() {
		if k.Catalog() && bytes.HasPrefix(key, k.Tag()) {
			return true
		}
	}
	return false
}

// isShardStreamKey reports whether key is a per-shard metadata key of a Stream
// or Consumer. Each shard that holds events or consumer state keeps these
// under the same keys.
func isShardStreamKey(key []byte) bool {
	if bytes.HasPrefix(key, keys.StreamEnd.Tag()) || bytes.HasPrefix(key, keys.StreamMeta.Tag()) {
		return true
	}
	if _, err := keyspace.DecodeConsumerShardMetaKey(key); err == nil {
		return true
	}
	return false
}

// consumerShardKeyTenant returns the tenant that key names after its mark,
// when key is a key of the state of a Consumer with the prefix of no tenant
// that belongs to a tenant: the key of the oldest event of the DLQ of the
// tenant, or the key of the tenant among the tenants whose SEEK goes on.
// what names the key for a message.
func consumerShardKeyTenant(key []byte) (tn keyspace.Tenant, what string, ok bool) {
	if _, _, tn, err := keyspace.DecodeConsumerDLQAgeKey(key); err == nil {
		return tn, "DLQ age", true
	}
	if _, tn, err := keyspace.DecodeConsumerSeekKey(key); err == nil {
		return tn, "SEEK backfill", true
	}
	return keyspace.Tenant{}, "", false
}

// mergeShardLayers combines the KV, Stream, and Columnar layers across all
// shards into a single unified Model for state-wide validation (catalog and
// ShardMap from meta, data, streams, and columnar rows from Data Shards),
// reporting any cross-shard data collision as an SH-1 violation. The merged
// Model leaves out the keys of the end and of the counts of each Stream,
// which each shard keeps under the same keys.
func mergeShardLayers(byShard map[string]Model) (Model, []Violation) {
	out := Model{
		Tables:   map[string]string{},
		Streams:  map[logentry.StreamID][]StreamEvent{},
		Columnar: map[uint64][]columnar.Row{},
	}
	var vs []Violation
	meta, hasMeta := byShard[shardmap.MetaID]
	if hasMeta {
		for k, v := range meta.Tables {
			kb := []byte(k)
			if isCatalogKey(kb) || bytes.HasPrefix(kb, keys.ShardMap.Tag()) || bytes.HasPrefix(kb, keys.IdempotencyKey.Tag()) {
				out.Tables[k] = v
			}
		}
		for sid, evs := range meta.Streams {
			if len(evs) > 0 {
				vs = append(vs, shardViolation("SH-1", "stream %d has %d events on %q", sid, len(evs), shardmap.MetaID))
			}
			out.Streams[sid] = slices.Clone(evs)
		}
		for tid, rows := range meta.Columnar {
			if len(rows) > 0 {
				vs = append(vs, shardViolation("SH-1", "columnar table %d has %d rows on %q", tid, len(rows), shardmap.MetaID))
			}
		}
	}
	type colRowKey struct {
		table  uint64
		tenant string
		at     int64
		seq    uint64
	}
	dataOwner := make(map[string]string)
	colOwner := make(map[colRowKey]string)
	for _, shardID := range node.AllShardIDs() {
		if shardID == shardmap.MetaID {
			continue
		}
		m, ok := byShard[shardID]
		if !ok {
			continue
		}
		// Under asynchronous catalog sync, a Data Shard may still hold rows
		// for a table or stream whose drop committed on meta before syncing
		// to that shard, or entries of an index, of a unique constraint, or
		// of a counter that an ALTER TABLE on meta dropped; skip those
		// pending-drop spans in merged state validation while still surfacing
		// genuine orphan rows missing from both meta and the Data Shard.
		var pendingDropSpans []keyspace.Span
		pendingDropTables := map[uint64]bool{}
		pendingDropStreams := map[uint64]bool{}
		if hasMeta {
			for k, v := range m.Tables {
				kb := []byte(k)
				if !bytes.HasPrefix(kb, keys.Descriptor.Tag()) {
					continue
				}
				id, err := catalog.DecodeDescriptorKey(kb)
				if err != nil {
					continue
				}
				onMeta, ok := meta.Tables[k]
				if !ok {
					pendingDropSpans = append(pendingDropSpans, access.TableSpans(id)...)
					pendingDropSpans = append(pendingDropSpans,
						keyspace.ColumnarSeqGroupSpan(uint64(id)),
						keyspace.StreamEventGroupSpan(uint64(id)),
						keyspace.StreamMetaGroupSpan(uint64(id)),
					)
					pendingDropTables[uint64(id)] = true
					pendingDropStreams[uint64(id)] = true
					continue
				}
				if onMeta != v {
					pendingDropSpans = append(pendingDropSpans, pendingAlterSpans(id, []byte(v), []byte(onMeta))...)
				}
			}
		}
		for k, v := range m.Tables {
			kb := []byte(k)
			if isCatalogKey(kb) || bytes.HasPrefix(kb, keys.ShardMap.Tag()) || isShardStreamKey(kb) {
				continue
			}
			if slices.ContainsFunc(pendingDropSpans, func(sp keyspace.Span) bool { return sp.Contains(kb) }) {
				continue
			}
			if prev, dup := dataOwner[k]; dup {
				vs = append(vs, shardViolation("SH-1", "data key %x appears on both %q and %q", kb, prev, shardID))
				continue
			}
			dataOwner[k] = shardID
			out.Tables[k] = v
		}
		for sid, evs := range m.Streams {
			if pendingDropStreams[uint64(sid)] {
				continue
			}
			if len(evs) > 0 {
				out.Streams[sid] = append(out.Streams[sid], evs...)
			}
		}
		for tid, rows := range m.Columnar {
			if pendingDropTables[tid] {
				continue
			}
			for _, r := range rows {
				rk := colRowKey{table: tid, tenant: r.Tenant, at: r.Time, seq: r.Seq}
				if prev, dup := colOwner[rk]; dup {
					vs = append(vs, shardViolation("SH-1", "columnar table %d row (tenant=%q, time=%d, seq=%d) appears on both %q and %q", tid, r.Tenant, r.Time, r.Seq, prev, shardID))
					continue
				}
				colOwner[rk] = shardID
				out.Columnar[tid] = append(out.Columnar[tid], r)
			}
		}
	}
	for tid, rows := range out.Columnar {
		if len(rows) == 0 {
			delete(out.Columnar, tid)
			continue
		}
		slices.SortFunc(rows, scanOrder)
	}
	return out, vs
}

// pendingAlterSpans returns the spans of the keys of the table id that the
// change of its definition from shard, which a Data Shard holds, to meta,
// which Meta holds, takes away, or none when either is not the definition of
// a table.
func pendingAlterSpans(id catalog.ObjectID, shard, meta []byte) []keyspace.Span {
	before, err := catalog.DecodeDescriptor(id, shard)
	if err != nil {
		return nil
	}
	after, err := catalog.DecodeDescriptor(id, meta)
	if err != nil {
		return nil
	}
	old, ok := before.(*catalog.Table)
	def, isTable := after.(*catalog.Table)
	if !ok || !isTable {
		return nil
	}
	spans, err := access.DroppedSpans(old, def)
	if err != nil {
		return nil
	}
	return spans
}

func collectTableDescriptors(layersByShard map[string]Model, commitsByShard map[string][]Commit) map[catalog.ObjectID]*catalog.Table {
	tables := map[catalog.ObjectID]*catalog.Table{}
	scanKV := func(kv map[string]string) {
		for k, v := range kv {
			kb := []byte(k)
			if !bytes.HasPrefix(kb, keys.Descriptor.Tag()) {
				continue
			}
			id, err := catalog.DecodeDescriptorKey(kb)
			if err != nil {
				continue
			}
			if d, err := catalog.DecodeDescriptor(id, []byte(v)); err == nil {
				if tbl, ok := d.(*catalog.Table); ok {
					tables[id] = tbl
				}
			}
		}
	}
	if meta, ok := layersByShard[shardmap.MetaID]; ok {
		scanKV(meta.Tables)
	} else {
		for _, m := range layersByShard {
			scanKV(m.Tables)
		}
	}
	if metaCommits, ok := commitsByShard[shardmap.MetaID]; ok {
		for _, cm := range metaCommits {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				continue
			}
			for _, mut := range e.Mutations {
				put, ok := mut.(logentry.TablePut)
				if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
					continue
				}
				id, err := catalog.DecodeDescriptorKey(put.Key)
				if err != nil {
					continue
				}
				if d, err := catalog.DecodeDescriptor(id, put.Value); err == nil {
					if tbl, ok := d.(*catalog.Table); ok {
						tables[id] = tbl
					}
				}
			}
		}
	}
	return tables
}

// CheckShardPlacement verifies SH-1 across all shard KV layers and CommitLog
// entries: ShardMap in meta is valid, tenant-bearing keys reside strictly on
// ShardMap.ShardForTenant(tenant), tenantless data keys reside strictly on
// shard_0, and there are no cross-shard data key collisions.
func CheckShardPlacement(layersByShard map[string]Model, commitsByShard map[string][]Commit) []Violation {
	var vs []Violation
	metaModel, ok := layersByShard[shardmap.MetaID]
	if !ok {
		return []Violation{shardViolation("SH-1", "missing meta shard model")}
	}
	smBytes, found := metaModel.Tables[string(keyspace.ShardMapKey())]
	if !found {
		return []Violation{shardViolation("SH-1", "meta shard is missing ShardMap key")}
	}
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		return []Violation{shardViolation("SH-1", "meta ShardMap failed to decode: %v", err)}
	}
	if err := sm.Validate(); err != nil {
		return []Violation{shardViolation("SH-1", "meta ShardMap is invalid: %v", err)}
	}
	knownShards := map[string]bool{}
	for _, id := range node.AllShardIDs() {
		knownShards[id] = true
	}
	for _, r := range sm.Ranges {
		if !knownShards[r.ShardID] {
			vs = append(vs, shardViolation("SH-1", "ShardMap range references unknown shard %q", r.ShardID))
		}
	}
	for tid, sid := range sm.Pins {
		if !knownShards[sid] {
			vs = append(vs, shardViolation("SH-1", "ShardMap pin for %q references unknown shard %q", tid, sid))
		}
	}

	tables := collectTableDescriptors(layersByShard, commitsByShard)

	checkKey := func(shardID string, key []byte, where string) {
		switch {
		case bytes.HasPrefix(key, keys.ShardMap.Tag()):
			if shardID != shardmap.MetaID {
				vs = append(vs, shardViolation("SH-1", "ShardMap key found on non-meta shard %q (%s)", shardID, where))
			}
		case isCatalogKey(key):
			// Catalog keys live on meta and are replicated to Data Shards.
		case bytes.HasPrefix(key, keys.IdempotencyKey.Tag()):
			tn, _, derr := keyspace.DecodeIdempotencyKeyPrefix(key)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "shard %q (%s) has malformed idempotency key %x: %v", shardID, where, key, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				if shardID != shardmap.MetaID && shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "tenantless idempotency key %x on shard %q (%s), want meta or %q", key, shardID, where, shardmap.GlobalID))
				}
				return
			}
			want := sm.ShardForTenant(tenantID)
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "idempotency key for tenant %q placed on shard %q (%s), want %q", tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.TableRow.Tag()):
			id, _, _, derr := keyspace.DecodeTableRowPrefix(key, false)
			if derr != nil {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "shared table %d row key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, tn, _, derr := keyspace.DecodeTableRowPrefix(key, true)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d row key on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d row key on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tenantID)
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "table %d row for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.IndexEntry.Tag()):
			id, _, _, _, derr := keyspace.DecodeIndexEntryPrefix(key, false)
			if derr != nil {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "shared table %d index key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, _, tn, _, derr := keyspace.DecodeIndexEntryPrefix(key, true)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d index entry on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d index entry on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tenantID)
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "table %d index entry for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.UniqueEntry.Tag()):
			id, _, _, _, derr := keyspace.DecodeUniqueEntryPrefix(key, false)
			if derr != nil {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "shared table %d unique key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, _, tn, _, derr := keyspace.DecodeUniqueEntryPrefix(key, true)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d unique entry on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d unique entry on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tenantID)
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "table %d unique entry for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.StreamEvent.Tag()):
			_, tn, _, derr := keyspace.DecodeStreamEventPrefix(key)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "shard %q (%s) has the stream_event key %x, which does not decode: %v", shardID, where, key, derr))
				return
			}
			want := shardmap.GlobalID
			tenantID, hasTenant := tn.ID()
			if hasTenant {
				want = sm.ShardForTenant(tenantID)
			}
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "the stream_event key %x %s is on shard %q (%s), want %q", key, describeTenant(hasTenant, tenantID), shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.RowIdMap.Tag()):
			id, _, _, derr := keyspace.DecodeRowIdMapPrefix(key, false)
			if derr != nil {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "shared table %d row_id_map key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, tn, _, derr := keyspace.DecodeRowIdMapPrefix(key, true)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d row_id_map entry on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d row_id_map entry on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tenantID)
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "table %d row_id_map entry for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.RowIdCounter.Tag()):
			id, derr := decodeRowIDCounterTableID(key)
			if derr != nil {
				return
			}
			tbl, ok := tables[id]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if _, _, derr := keyspace.DecodeRowIdCounterKey(key, false); derr != nil {
					vs = append(vs, shardViolation("SH-1", "shared table %d row_id_counter key on shard %q (%s) failed decode: %v", id, shardID, where, derr))
					return
				}
				if shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "shared table %d row_id_counter key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, tn, derr := keyspace.DecodeRowIdCounterKey(key, true)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d row_id_counter on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d row_id_counter on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tenantID)
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "table %d row_id_counter for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.AutoIncrement.Tag()):
			id, _, _, derr := keyspace.DecodeAutoIncrementKey(key, false)
			if derr != nil {
				id, _, _, derr = keyspace.DecodeAutoIncrementKey(key, true)
				if derr != nil {
					return
				}
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if _, _, _, derr := keyspace.DecodeAutoIncrementKey(key, false); derr != nil {
					vs = append(vs, shardViolation("SH-1", "shared table %d auto-increment key on shard %q (%s) failed decode: %v", id, shardID, where, derr))
					return
				}
				if shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "shared table %d auto-increment key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, _, tn, derr := keyspace.DecodeAutoIncrementKey(key, true)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d auto-increment key on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d auto-increment key on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tenantID)
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "table %d auto-increment key for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.ColumnarSeq.Tag()):
			id, derr := decodeColumnarSeqTableID(key)
			if derr != nil {
				return
			}
			tbl, ok := tables[id]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if _, _, derr := keyspace.DecodeColumnarSeqKey(key, false); derr != nil {
					vs = append(vs, shardViolation("SH-1", "shared table %d columnar_seq key on shard %q (%s) failed decode: %v", id, shardID, where, derr))
					return
				}
				if shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "shared table %d columnar_seq key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, tn, derr := keyspace.DecodeColumnarSeqKey(key, true)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d columnar_seq key on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, shardViolation("SH-1", "tenanted table %d columnar_seq key on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tenantID)
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "table %d columnar_seq key for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.ConsumerState.Tag()):
			if _, err := keyspace.DecodeConsumerShardMetaKey(key); err == nil {
				if shardID == shardmap.MetaID {
					vs = append(vs, shardViolation("SH-1", "consumer_state shard meta key %x placed on %q (%s)", key, shardID, where))
				}
				return
			}
			if tn, what, ok := consumerShardKeyTenant(key); ok {
				want := shardmap.GlobalID
				tenantID, hasTenant := tn.ID()
				if hasTenant {
					want = sm.ShardForTenant(tenantID)
				}
				if shardID != want {
					vs = append(vs, shardViolation("SH-1", "consumer_state %s key %x %s is on shard %q (%s), want %q", what, key, describeTenant(hasTenant, tenantID), shardID, where, want))
				}
				return
			}
			_, tn, _, derr := keyspace.DecodeConsumerStatePrefix(key)
			if derr != nil {
				vs = append(vs, shardViolation("SH-1", "shard %q (%s) has consumer_state key %x, which does not decode: %v", shardID, where, key, derr))
				return
			}
			want := shardmap.GlobalID
			tenantID, hasTenant := tn.ID()
			if hasTenant {
				want = sm.ShardForTenant(tenantID)
			}
			if shardID != want {
				vs = append(vs, shardViolation("SH-1", "consumer_state key %x %s is on shard %q (%s), want %q", key, describeTenant(hasTenant, tenantID), shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.StreamEnd.Tag()), bytes.HasPrefix(key, keys.StreamMeta.Tag()):
			if shardID == shardmap.MetaID {
				vs = append(vs, shardViolation("SH-1", "stream metadata key %x placed on %q (%s)", key, shardID, where))
			}
		}
	}

	checkColumnarScope := func(shardID string, tableID uint64, hasTenant bool, tenantID, where string) {
		if shardID == shardmap.MetaID {
			vs = append(vs, shardViolation("SH-1", "columnar table %d data placed on %q (%s)", tableID, shardID, where))
			return
		}
		if tbl, ok := tables[catalog.ObjectID(tableID)]; ok {
			if !tbl.HasTenant() {
				if hasTenant || tenantID != "" {
					vs = append(vs, shardViolation("SH-1", "shared columnar table %d carries tenant %q on shard %q (%s)", tableID, tenantID, shardID, where))
				}
				if shardID != shardmap.GlobalID {
					vs = append(vs, shardViolation("SH-1", "shared columnar table %d placed on shard %q (%s), want %q", tableID, shardID, where, shardmap.GlobalID))
				}
				return
			}
			if !hasTenant || tenantID == "" {
				vs = append(vs, shardViolation("SH-1", "tenanted columnar table %d has no tenant on shard %q (%s)", tableID, shardID, where))
				return
			}
		}
		want := shardmap.GlobalID
		if hasTenant {
			want = sm.ShardForTenant(tenantID)
		}
		if shardID != want {
			vs = append(vs, shardViolation("SH-1", "columnar table %d %s placed on shard %q (%s), want %q", tableID, describeTenant(hasTenant, tenantID), shardID, where, want))
		}
	}

	checkStreamEventBytes := func(shardID string, streamID logentry.StreamID, raw []byte, where string) {
		if shardID == shardmap.MetaID {
			vs = append(vs, shardViolation("SH-1", "stream %d event placed on %q (%s)", streamID, shardID, where))
			return
		}
		ev, derr := logentry.DecodeStreamEvent(raw)
		if derr != nil {
			vs = append(vs, shardViolation("SH-1", "stream %d event on shard %q (%s) failed to decode: %v", streamID, shardID, where, derr))
			return
		}
		want := shardmap.GlobalID
		if ev.HasTenant {
			want = sm.ShardForTenant(ev.Tenant)
		}
		if shardID != want {
			vs = append(vs, shardViolation("SH-1", "stream %d event %s placed on shard %q (%s), want %q", streamID, describeTenant(ev.HasTenant, ev.Tenant), shardID, where, want))
		}
	}

	for _, sid := range node.AllShardIDs() {
		if m, ok := layersByShard[sid]; ok {
			for k := range m.Tables {
				checkKey(sid, []byte(k), "state")
			}
			for _, tid := range slices.Sorted(maps.Keys(m.Columnar)) {
				for _, r := range m.Columnar[tid] {
					checkColumnarScope(sid, tid, r.Tenant != "", r.Tenant, "state")
				}
			}
			for _, streamID := range slices.Sorted(maps.Keys(m.Streams)) {
				for _, se := range m.Streams[streamID] {
					checkStreamEventBytes(sid, streamID, []byte(se.Data), "state")
				}
			}
		}
		for _, cm := range commitsByShard[sid] {
			e, derr := logentry.DecodeEntry(cm.LSN, cm.Data)
			if derr != nil {
				continue
			}
			where := fmt.Sprintf("commit LSN %d", cm.LSN)
			for _, mut := range e.Mutations {
				switch mut := mut.(type) {
				case logentry.TablePut:
					checkKey(sid, mut.Key, where)
				case logentry.TableDelete:
					checkKey(sid, mut.Key, where)
				case logentry.ColumnarAppend:
					checkColumnarScope(sid, mut.TableID, mut.HasTenant, mut.Tenant, where)
				case logentry.ColumnarDelete:
					if sid == shardmap.MetaID {
						vs = append(vs, shardViolation("SH-1", "columnar delete of table %d placed on %q (%s)", mut.TableID, sid, where))
					} else if mut.HasTenant {
						want := sm.ShardForTenant(mut.Tenant)
						if sid != want {
							vs = append(vs, shardViolation("SH-1", "columnar delete of table %d for tenant %q placed on shard %q (%s), want %q", mut.TableID, mut.Tenant, sid, where, want))
						}
					}
				case logentry.StreamAppend:
					for _, raw := range mut.Events {
						checkStreamEventBytes(sid, mut.Stream, raw, where)
					}
				}
			}
		}
	}
	return vs
}

// CheckCatalogSync verifies SH-3 across CommitLog frames and client operation history:
//   - Before Meta commits catalog version V_{k+1}, every Data Shard already committed >= V_k.
//   - Data Shard catalog sync entries carry strictly increasing CatalogVersion <= metaCatalogVer
//     and mutate only catalog keys, the TableDeleteRange spans of dropped
//     tables and of the keys that a change of a definition takes away, the
//     StreamDelete of a dropped Stream, and the ColumnarAlterTable and
//     ColumnarDelete of a changed and of a dropped Append-Only table.
//   - A Data Shard op starting after a CREATE TABLE succeeded, or carrying
//     x-osmia-min-catalog-version, never fails with OBJECT_NOT_FOUND of a
//     table unless a DROP TABLE, or an ALTER TABLE ... RENAME TO that took the
//     name away, overlapped or preceded it. A RENAME TO counts as the create
//     of its new name.
func CheckCatalogSync(frames []commitlog.FrameEntry, ops []Op) []Violation {
	var vs []Violation
	var metaVer logentry.LSN
	dataVer := make(map[string]logentry.LSN)
	var dataShardIDs []string
	for _, id := range node.AllShardIDs() {
		if id != shardmap.MetaID {
			dataShardIDs = append(dataShardIDs, id)
		}
	}

	for _, fe := range frames {
		e, err := logentry.DecodeEntry(fe.LSN, fe.Data)
		if err != nil {
			continue
		}
		if fe.ShardID == shardmap.MetaID {
			if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
				if metaVer > 0 {
					for _, sid := range dataShardIDs {
						if got := dataVer[sid]; got < metaVer {
							vs = append(vs, shardViolation("SH-3", "meta committed catalog version %d while data shard %q had committed only %d", fe.LSN, sid, got))
						}
					}
				}
				metaVer = fe.LSN
			}
			continue
		}
		if e.CatalogVersion > 0 {
			prev := dataVer[fe.ShardID]
			if e.CatalogVersion <= prev {
				vs = append(vs, shardViolation("SH-3", "data shard %q committed non-increasing catalog version %d after %d", fe.ShardID, e.CatalogVersion, prev))
			}
			if e.CatalogVersion > metaVer {
				vs = append(vs, shardViolation("SH-3", "data shard %q committed catalog version %d ahead of meta catalog version %d", fe.ShardID, e.CatalogVersion, metaVer))
			}
			for _, mut := range e.Mutations {
				switch m := mut.(type) {
				case logentry.TablePut:
					if !logentry.ChangesCatalog(m) {
						vs = append(vs, shardViolation("SH-3", "catalog sync entry on %q at LSN %d wrote non-catalog key %x", fe.ShardID, fe.LSN, m.Key))
					}
				case logentry.TableDelete:
					if !logentry.ChangesCatalog(m) {
						vs = append(vs, shardViolation("SH-3", "catalog sync entry on %q at LSN %d deleted non-catalog key %x", fe.ShardID, fe.LSN, m.Key))
					}
				case logentry.TableDeleteRange:
					// Dropped-table span cleanup is permitted during catalog sync.
				case logentry.ColumnarAlterTable, logentry.ColumnarDelete:
					// The sync of a change of the definition of an Append-Only
					// table changes its columns in the Columnar Store, and the
					// sync of its drop deletes its rows there.
				case logentry.StreamDelete:
					// The sync of a dropped Stream deletes its events from the
					// Stream layer.
					if !m.Drop {
						vs = append(vs, shardViolation("SH-3", "catalog sync entry on %q at LSN %d deletes positions of stream %d without dropping it", fe.ShardID, fe.LSN, m.Stream))
					}
				default:
					vs = append(vs, shardViolation("SH-3", "catalog sync entry on %q at LSN %d has unexpected mutation %T", fe.ShardID, fe.LSN, mut))
				}
			}
			dataVer[fe.ShardID] = e.CatalogVersion
		}
	}

	// Visibility check against client request history.
	type ddlKeyID struct {
		life        int
		tenant, key string
	}
	hasDirectOK := map[ddlKeyID]bool{}
	earliestInvoked := map[ddlKeyID]int{}
	replayEnds := map[ddlKeyID][]int{}
	for _, op := range ops {
		if op.Request == nil || op.Request.Method != MethodExecuteTx || op.Request.Key == "" || op.Request.isKeyReuseProbe() {
			continue
		}
		k := ddlKeyID{life: op.Request.Life, tenant: op.Request.Tenant, key: op.Request.Key}
		if replayed(op) {
			if op.Outcome == OK && op.Ended >= 0 {
				replayEnds[k] = append(replayEnds[k], op.Ended)
			}
			continue
		}
		if prev, ok := earliestInvoked[k]; !ok || op.Invoked < prev {
			earliestInvoked[k] = op.Invoked
		}
		if op.Outcome == OK {
			hasDirectOK[k] = true
		}
	}
	confirmedCreateSpan := func(op Op) (invoked, ended int, ok bool) {
		if op.Outcome == OK {
			return op.Invoked, op.Ended, true
		}
		if op.Outcome != Unknown || op.Request.Key == "" || op.Request.isKeyReuseProbe() {
			return op.Invoked, op.Ended, false
		}
		k := ddlKeyID{life: op.Request.Life, tenant: op.Request.Tenant, key: op.Request.Key}
		if hasDirectOK[k] {
			return op.Invoked, op.Ended, false
		}
		start := earliestInvoked[k]
		bestEnd := -1
		for _, repEnd := range replayEnds[k] {
			if repEnd >= start && (bestEnd < 0 || repEnd < bestEnd) {
				bestEnd = repEnd
			}
		}
		if bestEnd < 0 {
			return op.Invoked, op.Ended, false
		}
		return start, bestEnd, true
	}
	type ddlEvent struct {
		table   string
		life    int
		invoked int
		ended   int
		isDrop  bool
		ok      bool
		unknown bool
	}
	var ddls []ddlEvent
	for _, op := range ops {
		if op.Request == nil || op.Request.Method != MethodExecuteTx || replayed(op) {
			continue
		}
		for _, st := range op.Request.Steps {
			p, err := syntax.Parse(st.SQL)
			if err != nil {
				continue
			}
			switch s := p.Statement.(type) {
			case *syntax.CreateTable:
				if s.Name != nil && s.Name.Name != nil {
					invoked, ended, ok := confirmedCreateSpan(op)
					ddls = append(ddls, ddlEvent{
						table:   s.Name.Name.Name,
						life:    op.Request.Life,
						invoked: invoked,
						ended:   ended,
						ok:      ok,
					})
				}
			case *syntax.DropTable:
				if s.Name != nil && s.Name.Name != nil {
					ddls = append(ddls, ddlEvent{
						table:   s.Name.Name.Name,
						life:    op.Request.Life,
						invoked: op.Invoked,
						ended:   op.Ended,
						isDrop:  true,
						ok:      op.Outcome == OK || op.Outcome == Unknown,
						unknown: op.Outcome == Unknown,
					})
				}
			case *syntax.AlterTable:
				// RENAME TO takes the old name away, as a drop does, and
				// gives the table the new name, as a create does.
				if s.Action == syntax.AlterRenameTable && s.Name != nil && s.Name.Name != nil && s.NewName != nil {
					invoked, ended, ok := confirmedCreateSpan(op)
					ddls = append(ddls, ddlEvent{
						table:   s.Name.Name.Name,
						life:    op.Request.Life,
						invoked: op.Invoked,
						ended:   op.Ended,
						isDrop:  true,
						ok:      op.Outcome == OK || op.Outcome == Unknown,
						unknown: op.Outcome == Unknown,
					}, ddlEvent{
						table:   s.NewName.Name,
						life:    op.Request.Life,
						invoked: invoked,
						ended:   ended,
						ok:      ok,
					})
				}
			}
		}
	}

	for _, op := range ops {
		if op.Request == nil || op.Outcome != Fail || op.Reason != reasons.ObjectNotFound.Reason() {
			continue
		}
		if replayed(op) {
			continue
		}
		// Determine which table caused OBJECT_NOT_FOUND when named in the error,
		// falling back to all referenced tables when the error does not identify one.
		// A column, an index, or a constraint that does not exist is no
		// missing table: an ALTER TABLE before the operation dropped or
		// renamed it.
		var refTables []string
		if missing, ok := missingTableFromError(op.Error); ok {
			refTables = []string{missing}
		} else if missingPartOfTable(op.Error) {
			continue
		} else if op.Error == "" || !strings.Contains(op.Error, " does not exist") {
			for _, st := range op.Request.Steps {
				p, err := syntax.Parse(st.SQL)
				if err != nil {
					continue
				}
				stmt := p.Statement
				if ex, ok := stmt.(*syntax.Explain); ok {
					stmt = ex.Statement
				}
				if names, ok := rowStatement(stmt); ok {
					refTables = append(refTables, names...)
				} else if q, ok := stmt.(*syntax.Query); ok {
					if spec, serr := readOf(q); serr == nil {
						refTables = append(refTables, spec.tables...)
					}
				}
			}
		}
		for _, tname := range refTables {
			latestCreateEnd := -1
			latestCreateInvoked := -1
			for _, d := range ddls {
				if d.life != op.Request.Life || d.table != tname || d.isDrop || !d.ok || d.ended < 0 {
					continue
				}
				if d.ended < op.Invoked && d.ended > latestCreateEnd {
					latestCreateEnd = d.ended
					latestCreateInvoked = d.invoked
				}
			}
			if latestCreateEnd < 0 {
				continue
			}
			droppedSinceCreate := false
			for _, d := range ddls {
				if d.life != op.Request.Life || d.table != tname || !d.isDrop || !d.ok {
					continue
				}
				// An unknown DROP TABLE may still run on the server after the client stopped waiting,
				// so its end index is not an upper bound on when it commits.
				if (d.unknown || d.ended < 0 || d.ended >= latestCreateInvoked) && d.invoked <= op.Ended {
					droppedSinceCreate = true
					break
				}
			}
			if !droppedSinceCreate {
				msg := fmt.Sprintf("operation %d referencing table %q failed with OBJECT_NOT_FOUND after CREATE TABLE succeeded with no overlapping DROP TABLE", op.ID, tname)
				if op.Request.MinCatalogVersion != "" {
					if _, err := strconv.ParseUint(op.Request.MinCatalogVersion, 10, 64); err == nil {
						msg += fmt.Sprintf(" (x-osmia-min-catalog-version=%s)", op.Request.MinCatalogVersion)
					}
				}
				vs = append(vs, shardViolation("SH-3", "%s", msg))
			}
		}
	}
	return vs
}

// missingPartOfTable reports whether the message of an OBJECT_NOT_FOUND
// error names a column, an index, or a constraint of a table that does not
// exist ("the column <table>.<name> does not exist").
func missingPartOfTable(errMsg string) bool {
	for _, kind := range []string{"column", "index", "constraint"} {
		if _, rest, ok := strings.Cut(errMsg, "the "+kind+" "); ok && strings.Contains(rest, " does not exist") {
			return true
		}
	}
	return false
}

// missingTableFromError extracts the unqualified table name from an
// OBJECT_NOT_FOUND table error message ("the table [schema.]<name> does not exist").
func missingTableFromError(errMsg string) (string, bool) {
	const prefix = "the table "
	const suffix = " does not exist"
	_, rest, ok := strings.Cut(errMsg, prefix)
	if !ok {
		return "", false
	}
	name, _, ok := strings.Cut(rest, suffix)
	if !ok {
		return "", false
	}
	if _, short, ok := strings.Cut(name, "."); ok {
		return short, true
	}
	return name, true
}

// buildEpochCommits arranges multi-shard CommitLog frames into epoch-grouped
// causal order for txChecker and CheckSerial:
//
//	Meta epoch V -> non-sync Data Shard entries of epoch V (preserving per-shard LSN order)
//
// CatalogSyncer entries on Data Shards (CatalogVersion > 0 on non-meta shards)
// are omitted from the unified model commit stream because Meta's entry in that
// epoch already applied the catalog changes and dropped-table spans, and
// CheckCatalogSync + per-shard CheckReplay validate the sync entries directly.
func buildEpochCommits(frames []commitlog.FrameEntry) (commits []Commit, shardOf map[logentry.LSN]string, localOf map[logentry.LSN]logentry.LSN, shardLSNToGlobal map[string]map[logentry.LSN]logentry.LSN, err error) {
	type tagged struct {
		epoch logentry.LSN
		order int
		fe    commitlog.FrameEntry
	}
	shardCatalog := make(map[string]logentry.LSN)
	var metaItems, dataItems []tagged
	for idx, fe := range frames {
		e, derr := logentry.DecodeEntry(fe.LSN, fe.Data)
		if derr != nil {
			return nil, nil, nil, nil, fmt.Errorf("decode commit frame on %q at LSN %d: %w", fe.ShardID, fe.LSN, derr)
		}
		if fe.ShardID == shardmap.MetaID {
			if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
				shardCatalog[shardmap.MetaID] = fe.LSN
				metaItems = append(metaItems, tagged{epoch: shardCatalog[shardmap.MetaID], order: idx, fe: fe})
			} else {
				dataItems = append(dataItems, tagged{epoch: shardCatalog[shardmap.MetaID], order: idx, fe: fe})
			}
			continue
		}
		if e.CatalogVersion > 0 {
			shardCatalog[fe.ShardID] = e.CatalogVersion
			continue
		}
		dataItems = append(dataItems, tagged{epoch: shardCatalog[fe.ShardID], order: idx, fe: fe})
	}

	epochSet := make(map[logentry.LSN]bool)
	byEpochMeta := make(map[logentry.LSN][]tagged)
	byEpochData := make(map[logentry.LSN][]tagged)
	for _, it := range metaItems {
		epochSet[it.epoch] = true
		byEpochMeta[it.epoch] = append(byEpochMeta[it.epoch], it)
	}
	for _, it := range dataItems {
		epochSet[it.epoch] = true
		byEpochData[it.epoch] = append(byEpochData[it.epoch], it)
	}
	epochs := slices.Collect(maps.Keys(epochSet))
	slices.Sort(epochs)

	shardOf = make(map[logentry.LSN]string)
	localOf = make(map[logentry.LSN]logentry.LSN)
	shardLSNToGlobal = make(map[string]map[logentry.LSN]logentry.LSN)
	var nextLSN logentry.LSN = 1
	emit := func(it tagged) {
		g := nextLSN
		nextLSN++
		commits = append(commits, Commit{LSN: g, Data: it.fe.Data})
		shardOf[g] = it.fe.ShardID
		localOf[g] = it.fe.LSN
		if shardLSNToGlobal[it.fe.ShardID] == nil {
			shardLSNToGlobal[it.fe.ShardID] = make(map[logentry.LSN]logentry.LSN)
		}
		shardLSNToGlobal[it.fe.ShardID][it.fe.LSN] = g
	}
	for _, ep := range epochs {
		for _, it := range byEpochMeta[ep] {
			emit(it)
		}
		data := byEpochData[ep]
		slices.SortFunc(data, func(a, b tagged) int { return a.order - b.order })
		for _, it := range data {
			emit(it)
		}
	}
	return commits, shardOf, localOf, shardLSNToGlobal, nil
}
