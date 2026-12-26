package check

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/outboxcheck"
	"github.com/osmiadb/osmia/test/harness/check/quiescecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func ShardViolation(invariant, format string, args ...any) history.Violation {
	return history.Violation{
		Check:     history.CheckNameShards,
		Invariant: invariant,
		Message:   fmt.Sprintf(format, args...),
	}
}

// IsCatalogKey reports whether key belongs to a catalog kind (or ClusterState)
// that lives on Meta and is replicated to Data Shards.
func IsCatalogKey(key []byte) bool {
	return checkcore.IsCatalogKey(key)
}

// isShardStreamKey reports whether key is a per-shard metadata key of a
// Stream, of a Consumer, or of the delivery of the events of EMIT ASYNC
// INTO. Each shard that holds events, consumer state, or an outbox keeps
// these under the same keys.
func isShardStreamKey(key []byte) bool {
	if bytes.HasPrefix(key, keys.StreamEnd.Tag()) || bytes.HasPrefix(key, keys.StreamMeta.Tag()) {
		return true
	}
	if _, err := consumerkey.DecodeConsumerShardMetaKey(key); err == nil {
		return true
	}
	if _, err := outboxkey.DecodeOutboxShardMetaKey(key); err == nil {
		return true
	}
	return false
}

// consumerShardKeyTenant returns the tenant that key names after its mark,
// when key is a key of the state of a Consumer with the prefix of no tenant
// that belongs to a tenant: the key of the oldest event of the DLQ of the
// tenant, the key of the tenant among the tenants whose SEEK goes on, or the
// key of the earliest waiting event of the tenant. what names the key for a
// message.
func consumerShardKeyTenant(key []byte) (tn keyspace.Tenant, what string, ok bool) {
	if _, _, tn, err := consumerkey.DecodeConsumerDLQAgeKey(key); err == nil {
		return tn, "DLQ age", true
	}
	if _, tn, err := consumerkey.DecodeConsumerSeekKey(key); err == nil {
		return tn, "SEEK backfill", true
	}
	if _, _, tn, err := consumerkey.DecodeConsumerWaitDueKey(key); err == nil {
		return tn, "earliest waiting event", true
	}
	return keyspace.Tenant{}, "", false
}

// isShardLocalJobProgressKey reports whether key is a valid job_progress
// (0x27) key. A bucket shard and a pinned tenant shard can both hold
// JobProgressKey(tt, bucket, jobID) for different tenants in the same bucket,
// so MergeShardLayers excludes valid 0x27 keys from cross-shard duplicate
// detection and decodeState omits them from s.other.
func isShardLocalJobProgressKey(key []byte) bool {
	tt, bucket, _, err := keyspace.DecodeJobProgressKey(key)
	if err != nil {
		return false
	}
	if tt == ids.NoTenantType {
		return bucket == 0
	}
	return tt < keyspace.MaxTenantTypeID && bucket < keyspace.BucketCount
}

// shardOwnsJobProgressBucket reports whether sm assigns (tt, bucket) to
// shardID either via its bucket range or via an explicit tenant pin whose
// virtual bucket equals bucket.
func shardOwnsJobProgressBucket(sm shardmap.Map, shardID ids.ShardID, tt ids.TenantTypeID, bucket uint16) bool {
	if sm.ShardForBucket(bucket) == shardID {
		return true
	}
	for _, tn := range slices.SortedFunc(maps.Keys(sm.Pins), compareShardTenant) {
		if sm.Pins[tn] == shardID && tn.TypeID == tt && keyspace.BucketOf(tn.TypeID, tn.ID) == bucket {
			return true
		}
	}
	return false
}

// MergeShardLayers combines the KV and Stream layers across all shards into
// a single unified Model for state-wide validation (catalog and ShardMap
// from meta, data and streams from Data Shards),
// reporting any cross-shard data collision as an SH-1 violation. The merged
// Model leaves out the keys of the end and of the counts of each Stream,
// which each shard keeps under the same keys.
func MergeShardLayers(byShard map[ids.ShardID]history.Model) (history.Model, []history.Violation) {
	out := history.Model{
		Tables:  map[string]string{},
		Streams: map[logentry.StreamID][]history.StreamEvent{},
	}
	var vs []history.Violation
	meta, hasMeta := byShard[shardmap.MetaID]
	if hasMeta {
		for _, k := range slices.Sorted(maps.Keys(meta.Tables)) {
			kb := []byte(k)
			if IsCatalogKey(kb) || bytes.HasPrefix(kb, keys.ShardMap.Tag()) || bytes.HasPrefix(kb, keys.IdempotencyKey.Tag()) || bytes.HasPrefix(kb, keys.Job.Tag()) || bytes.HasPrefix(kb, keys.TableJobLease.Tag()) || isMetaJobDataKey(kb) {
				out.Tables[k] = meta.Tables[k]
			}
		}
		for _, sid := range slices.Sorted(maps.Keys(meta.Streams)) {
			if len(meta.Streams[sid]) > 0 {
				vs = append(vs, ShardViolation("SH-1", "stream %d has %d events on %q", sid, len(meta.Streams[sid]), shardmap.MetaID))
			}
			out.Streams[sid] = slices.Clone(meta.Streams[sid])
		}
	}
	dataOwner := make(map[string]string)
	for _, shardID := range shardIDs() {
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
		pendingDropStreams := map[uint64]bool{}
		if hasMeta {
			for _, k := range slices.Sorted(maps.Keys(m.Tables)) {
				v := m.Tables[k]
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
					pendingDropSpans = append(pendingDropSpans, catalog.TableSpans(id)...)
					pendingDropSpans = append(pendingDropSpans,
						streamkey.StreamEventGroupSpan(id),
						streamkey.StreamMetaGroupSpan(id),
						tablekey.ColumnarPartGroupSpan(id),
						tablekey.ColumnarWatermarkGroupSpan(id),
						tablekey.ColumnarMarkGroupSpan(id),
					)
					pendingDropStreams[uint64(id)] = true
					continue
				}
				if onMeta != v {
					pendingDropSpans = append(pendingDropSpans, pendingAlterSpans(id, []byte(v), []byte(onMeta))...)
				}
			}
		}
		for _, k := range slices.Sorted(maps.Keys(m.Tables)) {
			kb := []byte(k)
			if IsCatalogKey(kb) || bytes.HasPrefix(kb, keys.ShardMap.Tag()) || isShardStreamKey(kb) || isShardLocalStatsOrCompletedKey(kb) || isShardLocalJobProgressKey(kb) {
				continue
			}
			if slices.ContainsFunc(pendingDropSpans, func(sp keyspace.Span) bool { return sp.Contains(kb) }) {
				continue
			}
			// The key of a .cpart file names the file by its hash, which
			// does not name a tenant: two shards can hold the same bytes.
			if prev, dup := dataOwner[k]; dup && !bytes.HasPrefix(kb, keys.ColumnarPart.Tag()) {
				vs = append(vs, ShardViolation("SH-1", "data key %x appears on both %q and %q", kb, prev, shardID))
				continue
			}
			dataOwner[k] = string(shardID)
			out.Tables[k] = m.Tables[k]
		}
		for _, sid := range slices.Sorted(maps.Keys(m.Streams)) {
			if pendingDropStreams[uint64(sid)] {
				continue
			}
			if len(m.Streams[sid]) > 0 {
				out.Streams[sid] = append(out.Streams[sid], m.Streams[sid]...)
			}
		}
	}
	return out, vs
}

// checkColumnarPlacement returns the violations of SH-1 of the key of the
// projection of a table on the shard shardID: the projection of a SHARED
// table, or of a table on the Meta shard, is a violation, and the watermark
// and the marks of a tenant are on the shard of the tenant. A table with
// no tenant column is on the Global Shard.
func checkColumnarPlacement(sm shardmap.Map, tables map[catalog.ObjectID]*catalog.Table, shardID ids.ShardID, key []byte, where string) []history.Violation {
	kind, id, ok := keyspace.GroupID(key)
	if !ok {
		return []history.Violation{ShardViolation("SH-1", "shard %q (%s) has the key %x of the projection of a table, which does not decode", shardID, where, key)}
	}
	if shardID == shardmap.MetaID {
		return []history.Violation{ShardViolation("SH-1", "the %s key %x of the table %d is on %q (%s)", kind.Name(), key, id, shardID, where)}
	}
	tbl, ok := tables[catalog.ObjectID(id)]
	if !ok {
		return nil
	}
	if tbl.Shared {
		return []history.Violation{ShardViolation("SH-1", "the SHARED table %d has the %s key %x on shard %q (%s), and a SHARED table has no projection", id, kind.Name(), key, shardID, where)}
	}
	if !tbl.HasTenant() {
		if shardID != shardmap.GlobalID {
			return []history.Violation{ShardViolation("SH-1", "the %s key %x of the table %d with no tenant column is on shard %q (%s), want %q", kind.Name(), key, id, shardID, where, shardmap.GlobalID)}
		}
		return nil
	}
	maybeTn, err := columnarTenantOf.Get(kind)(key, tbl.TenantTypeID())
	if err != nil {
		return []history.Violation{ShardViolation("SH-1", "the %s key %x of the table %d on shard %q (%s) does not decode: %v", kind.Name(), key, id, shardID, where, err)}
	}
	tn, ok := maybeTn.Get()
	if !ok {
		return nil
	}
	tenantID, hasTenant := tn.ID()
	if !hasTenant {
		return []history.Violation{ShardViolation("SH-1", "the %s key %x of the table %d on shard %q (%s) has no tenant", kind.Name(), key, id, shardID, where)}
	}
	if want := sm.ShardForTenant(tbl.TenantTypeID(), tenantID); shardID != want {
		return []history.Violation{ShardViolation("SH-1", "the %s key %x of the table %d for tenant %q is on shard %q (%s), want %q", kind.Name(), key, id, tenantID, shardID, where, want)}
	}
	return nil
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
	spans, err := catalog.DroppedSpans(old, def)
	if err != nil {
		return nil
	}
	return spans
}

func collectTableDescriptors(layersByShard map[ids.ShardID]history.Model, commitsByShard map[ids.ShardID][]history.Commit) map[catalog.ObjectID]*catalog.Table {
	tables := map[catalog.ObjectID]*catalog.Table{}
	scanKV := func(kv map[string]string) {
		for _, k := range slices.Sorted(maps.Keys(kv)) {
			kb := []byte(k)
			if !bytes.HasPrefix(kb, keys.Descriptor.Tag()) {
				continue
			}
			id, err := catalog.DecodeDescriptorKey(kb)
			if err != nil {
				continue
			}
			if d, err := catalog.DecodeDescriptor(id, []byte(kv[k])); err == nil {
				if tbl, ok := d.(*catalog.Table); ok {
					tables[id] = tbl
				}
			}
		}
	}
	if meta, ok := layersByShard[shardmap.MetaID]; ok {
		scanKV(meta.Tables)
	} else {
		for _, sid := range slices.Sorted(maps.Keys(layersByShard)) {
			scanKV(layersByShard[sid].Tables)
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

// compareShardTenant orders pins by tenant type ID and then by tenant ID.
func compareShardTenant(a, b shardmap.Tenant) int {
	return cmp.Or(cmp.Compare(a.TypeID, b.TypeID), strings.Compare(a.ID, b.ID))
}

// CheckShardPlacement verifies SH-1 across all shard KV layers and CommitLog
// entries: ShardMap in meta is valid, tenant-bearing keys reside strictly on
// ShardMap.ShardForTenant(tenant), tenantless data keys reside strictly on
// shard_0, and there are no cross-shard data key collisions.
func CheckShardPlacement(layersByShard map[ids.ShardID]history.Model, commitsByShard map[ids.ShardID][]history.Commit) []history.Violation {
	var vs []history.Violation
	metaModel, ok := layersByShard[shardmap.MetaID]
	if !ok {
		return []history.Violation{ShardViolation("SH-1", "missing meta shard model")}
	}
	smBytes, found := metaModel.Tables[string(keyspace.ShardMapKey())]
	if !found {
		return []history.Violation{ShardViolation("SH-1", "meta shard is missing ShardMap key")}
	}
	sm, err := shardmap.Unmarshal([]byte(smBytes))
	if err != nil {
		return []history.Violation{ShardViolation("SH-1", "meta ShardMap failed to decode: %v", err)}
	}
	if err := sm.Validate(); err != nil {
		return []history.Violation{ShardViolation("SH-1", "meta ShardMap is invalid: %v", err)}
	}
	knownShards := map[ids.ShardID]bool{}
	for _, id := range shardIDs() {
		knownShards[id] = true
	}
	for _, r := range sm.Ranges {
		if !knownShards[r.ShardID] {
			vs = append(vs, ShardViolation("SH-1", "ShardMap range references unknown shard %q", r.ShardID))
		}
	}
	for _, tn := range slices.SortedFunc(maps.Keys(sm.Pins), compareShardTenant) {
		if !knownShards[sm.Pins[tn]] {
			vs = append(vs, ShardViolation("SH-1", "ShardMap pin for %d:%q references unknown shard %q", tn.TypeID, tn.ID, sm.Pins[tn]))
		}
	}

	tables := collectTableDescriptors(layersByShard, commitsByShard)

	checkKey := func(shardID ids.ShardID, key []byte, value opt.Val[[]byte], where string) {
		switch {
		case bytes.HasPrefix(key, keys.ShardMap.Tag()):
			if shardID != shardmap.MetaID {
				vs = append(vs, ShardViolation("SH-1", "ShardMap key found on non-meta shard %q (%s)", shardID, where))
			}
		case IsCatalogKey(key):
			// Catalog keys live on meta and are replicated to Data Shards.
		case bytes.HasPrefix(key, keys.IdempotencyKey.Tag()):
			tn, _, derr := keyspace.DecodeIdempotencyKeyPrefix(key)
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "shard %q (%s) has malformed idempotency key %x: %v", shardID, where, key, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				if shardID != shardmap.MetaID && shardID != shardmap.GlobalID {
					vs = append(vs, ShardViolation("SH-1", "tenantless idempotency key %x on shard %q (%s), want meta or %q", key, shardID, where, shardmap.GlobalID))
				}
				return
			}
			want := sm.ShardForTenant(tn.TypeID(), tenantID)
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "idempotency key for tenant %q placed on shard %q (%s), want %q", tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.TableRow.Tag()):
			id, _, _, derr := tablekey.DecodeTableRowPrefix(key, 0)
			if derr != nil {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if shardID != shardmap.GlobalID {
					vs = append(vs, ShardViolation("SH-1", "shared table %d row key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, tn, _, derr := tablekey.DecodeTableRowPrefix(key, tbl.TenantTypeID())
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d row key on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d row key on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tbl.TenantTypeID(), tenantID)
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "table %d row for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.IndexEntry.Tag()):
			id, _, _, _, derr := tablekey.DecodeIndexEntryPrefix(key, 0)
			if derr != nil {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if shardID != shardmap.GlobalID {
					vs = append(vs, ShardViolation("SH-1", "shared table %d index key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, _, tn, _, derr := tablekey.DecodeIndexEntryPrefix(key, tbl.TenantTypeID())
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d index entry on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d index entry on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tbl.TenantTypeID(), tenantID)
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "table %d index entry for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.UniqueEntry.Tag()):
			id, _, _, _, derr := tablekey.DecodeUniqueEntryPrefix(key, 0)
			if derr != nil {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if shardID != shardmap.GlobalID {
					vs = append(vs, ShardViolation("SH-1", "shared table %d unique key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, _, tn, _, derr := tablekey.DecodeUniqueEntryPrefix(key, tbl.TenantTypeID())
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d unique entry on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d unique entry on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tbl.TenantTypeID(), tenantID)
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "table %d unique entry for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.StreamEvent.Tag()):
			_, tn, _, derr := streamkey.DecodeStreamEventPrefix(key)
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "shard %q (%s) has the stream_event key %x, which does not decode: %v", shardID, where, key, derr))
				return
			}
			want := shardmap.GlobalID
			tenantID, hasTenant := tn.ID()
			if hasTenant {
				want = sm.ShardForTenant(tn.TypeID(), tenantID)
			}
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "the stream_event key %x %s is on shard %q (%s), want %q", key, checkcore.DescribeTenant(hasTenant, tenantID), shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.RowIdMap.Tag()):
			id, _, _, derr := tablekey.DecodeRowIdMapPrefix(key, 0)
			if derr != nil {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if shardID != shardmap.GlobalID {
					vs = append(vs, ShardViolation("SH-1", "shared table %d row_id_map key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, tn, _, derr := tablekey.DecodeRowIdMapPrefix(key, tbl.TenantTypeID())
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d row_id_map entry on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d row_id_map entry on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tbl.TenantTypeID(), tenantID)
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "table %d row_id_map entry for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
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
				if _, _, derr := tablekey.DecodeRowIdCounterKey(key, 0); derr != nil {
					vs = append(vs, ShardViolation("SH-1", "shared table %d row_id_counter key on shard %q (%s) failed decode: %v", id, shardID, where, derr))
					return
				}
				if shardID != shardmap.GlobalID {
					vs = append(vs, ShardViolation("SH-1", "shared table %d row_id_counter key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, tn, derr := tablekey.DecodeRowIdCounterKey(key, tbl.TenantTypeID())
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d row_id_counter on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d row_id_counter on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tbl.TenantTypeID(), tenantID)
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "table %d row_id_counter for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.AutoIncrement.Tag()):
			_, id, ok := keyspace.GroupID(key)
			if !ok {
				return
			}
			tbl, ok := tables[catalog.ObjectID(id)]
			if !ok {
				return
			}
			if !tbl.HasTenant() {
				if _, _, _, derr := tablekey.DecodeAutoIncrementKey(key, 0); derr != nil {
					vs = append(vs, ShardViolation("SH-1", "shared table %d auto-increment key on shard %q (%s) failed decode: %v", id, shardID, where, derr))
					return
				}
				if shardID != shardmap.GlobalID {
					vs = append(vs, ShardViolation("SH-1", "shared table %d auto-increment key placed on shard %q (%s), want %q", id, shardID, where, shardmap.GlobalID))
				}
				return
			}
			_, _, tn, derr := tablekey.DecodeAutoIncrementKey(key, tbl.TenantTypeID())
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d auto-increment key on shard %q (%s) failed tenant decode: %v", id, shardID, where, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, ShardViolation("SH-1", "tenanted table %d auto-increment key on shard %q (%s) has no tenant", id, shardID, where))
				return
			}
			want := sm.ShardForTenant(tbl.TenantTypeID(), tenantID)
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "table %d auto-increment key for tenant %q placed on shard %q (%s), want %q", id, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.ConsumerState.Tag()):
			if _, err := consumerkey.DecodeConsumerShardMetaKey(key); err == nil {
				if shardID == shardmap.MetaID {
					vs = append(vs, ShardViolation("SH-1", "consumer_state shard meta key %x placed on %q (%s)", key, shardID, where))
				}
				return
			}
			if tn, what, ok := consumerShardKeyTenant(key); ok {
				want := shardmap.GlobalID
				tenantID, hasTenant := tn.ID()
				if hasTenant {
					want = sm.ShardForTenant(tn.TypeID(), tenantID)
				}
				if shardID != want {
					vs = append(vs, ShardViolation("SH-1", "consumer_state %s key %x %s is on shard %q (%s), want %q", what, key, checkcore.DescribeTenant(hasTenant, tenantID), shardID, where, want))
				}
				return
			}
			_, tn, _, derr := consumerkey.DecodeConsumerStatePrefix(key)
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "shard %q (%s) has consumer_state key %x, which does not decode: %v", shardID, where, key, derr))
				return
			}
			want := shardmap.GlobalID
			tenantID, hasTenant := tn.ID()
			if hasTenant {
				want = sm.ShardForTenant(tn.TypeID(), tenantID)
			}
			if shardID != want {
				vs = append(vs, ShardViolation("SH-1", "consumer_state key %x %s is on shard %q (%s), want %q", key, checkcore.DescribeTenant(hasTenant, tenantID), shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.StreamEnd.Tag()), bytes.HasPrefix(key, keys.StreamMeta.Tag()):
			if shardID == shardmap.MetaID {
				vs = append(vs, ShardViolation("SH-1", "stream metadata key %x placed on %q (%s)", key, shardID, where))
			}
		case bytes.HasPrefix(key, keys.ScheduleState.Tag()):
			if shardID != shardmap.GlobalID {
				vs = append(vs, ShardViolation("SH-1", "schedule_state key %x is on shard %q (%s), want %q", key, shardID, where, shardmap.GlobalID))
			}
		case bytes.HasPrefix(key, keys.TenantFence.Tag()):
			tn, derr := keyspace.DecodeTenantFenceKey(key)
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "shard %q (%s) has the tenant_fence key %x, which does not decode: %v", shardID, where, key, derr))
				return
			}
			tenantID, hasTenant := tn.ID()
			if !hasTenant {
				vs = append(vs, ShardViolation("SH-1", "the tenant_fence key %x on shard %q (%s) has no tenant", key, shardID, where))
				return
			}
			if want := sm.ShardForTenant(tn.TypeID(), tenantID); shardID != want {
				vs = append(vs, ShardViolation("SH-1", "the tenant_fence key %x of the tenant %q is on shard %q (%s), want %q", key, tenantID, shardID, where, want))
			}
		case bytes.HasPrefix(key, keys.ColumnarPart.Tag()), bytes.HasPrefix(key, keys.ColumnarWatermark.Tag()), bytes.HasPrefix(key, keys.ColumnarMark.Tag()):
			vs = append(vs, checkColumnarPlacement(sm, tables, shardID, key, where)...)
		case outboxcheck.IsOutboxKey(key):
			vs = append(vs, checkOutboxPlacement(sm, shardID, key, where)...)
		case checkcore.IsStatsKey(key), checkcore.IsCompletedKey(key):
			vs = append(vs, checkStatsOrCompletedPlacement(sm, shardID, key, value, where)...)
		case checkcore.IsJobProgressKey(key):
			if shardID == shardmap.MetaID {
				vs = append(vs, ShardViolation("SH-1", "job_progress key %x placed on %q (%s)", key, shardID, where))
				return
			}
			tt, bucket, _, derr := keyspace.DecodeJobProgressKey(key)
			if derr != nil {
				vs = append(vs, ShardViolation("SH-1", "shard %q (%s) has job_progress key %x, which does not decode: %v", shardID, where, key, derr))
				return
			}
			if shardID == shardmap.GlobalID {
				if tt != ids.NoTenantType || bucket != 0 {
					vs = append(vs, ShardViolation("SH-1", "global shard %q (%s) has job_progress key %x with non-zero prefix (%d, %d)", shardID, where, key, tt, bucket))
				}
				return
			}
			if tt == ids.NoTenantType || tt >= keyspace.MaxTenantTypeID || bucket >= keyspace.BucketCount {
				vs = append(vs, ShardViolation("SH-1", "tenant shard %q (%s) has job_progress key %x with invalid prefix (%d, %d)", shardID, where, key, tt, bucket))
				return
			}
			if !shardOwnsJobProgressBucket(sm, shardID, tt, bucket) {
				vs = append(vs, ShardViolation("SH-1", "tenant shard %q (%s) does not own job_progress key %x for tenant type %d bucket %d", shardID, where, key, tt, bucket))
			}
		default:
			if handled, jvs := checkDMLJobPlacement(sm, shardID, key, value, where); handled {
				vs = append(vs, jvs...)
			}
		}
	}

	checkStreamEventBytes := func(shardID ids.ShardID, streamID logentry.StreamID, raw []byte, where string) {
		if shardID == shardmap.MetaID {
			vs = append(vs, ShardViolation("SH-1", "stream %d event placed on %q (%s)", streamID, shardID, where))
			return
		}
		ev, derr := logentry.DecodeStreamEvent(raw)
		if derr != nil {
			vs = append(vs, ShardViolation("SH-1", "stream %d event on shard %q (%s) failed to decode: %v", streamID, shardID, where, derr))
			return
		}
		want := shardmap.GlobalID
		if ev.HasTenant {
			want = sm.ShardForTenant(ev.TenantTypeID, ev.Tenant)
		}
		if shardID != want {
			vs = append(vs, ShardViolation("SH-1", "stream %d event %s placed on shard %q (%s), want %q", streamID, checkcore.DescribeTenant(ev.HasTenant, ev.Tenant), shardID, where, want))
		}
	}

	for _, sid := range shardIDs() {
		if m, ok := layersByShard[sid]; ok {
			for _, k := range slices.Sorted(maps.Keys(m.Tables)) {
				checkKey(sid, []byte(k), opt.Some([]byte(m.Tables[k])), "state")
			}
			for _, streamID := range slices.Sorted(maps.Keys(m.Streams)) {
				for _, se := range m.Streams[streamID] {
					checkStreamEventBytes(sid, streamID, []byte(se.Data), "state")
				}
			}
		}
		var prevCat logentry.LSN
		for _, cm := range commitsByShard[sid] {
			e, derr := logentry.DecodeEntry(cm.LSN, cm.Data)
			if derr != nil {
				continue
			}
			isSync := sid != shardmap.MetaID && e.CatalogVersion > prevCat
			if isSync {
				prevCat = e.CatalogVersion
			}
			where := fmt.Sprintf("commit LSN %d", cm.LSN)
			for _, mut := range e.Mutations {
				switch mut := mut.(type) {
				case logentry.TablePut:
					checkKey(sid, mut.Key, opt.Some(mut.Value), where)
				case logentry.TableDelete:
					if isSync && bytes.HasPrefix(mut.Key, keys.ScheduleState.Tag()) {
						// The sync of the drop of a Schedule deletes the state
						// of its firing on every Data Shard; a shard that does
						// not hold the key keeps nothing.
						continue
					}
					checkKey(sid, mut.Key, opt.None[[]byte](), where)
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
//     StreamDelete of a dropped Stream, the delete of the state of the
//     firing of a dropped Schedule, and the state of the firing of a
//     Schedule on the Global Shard.
//   - A Data Shard op starting after a CREATE TABLE succeeded, or carrying
//     x-osmia-min-catalog-version, never fails with OBJECT_NOT_FOUND of a
//     table unless a DROP TABLE, or an ALTER TABLE ... RENAME TO that took the
//     name away, overlapped or preceded it. A RENAME TO counts as the create
//     of its new name.
func CheckCatalogSync(frames []commitlog.FrameEntry, ops []history.Op) []history.Violation {
	var vs []history.Violation
	var metaVer logentry.LSN
	dataVer := make(map[string]logentry.LSN)
	var dataShardIDs []ids.ShardID
	for _, id := range shardIDs() {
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
						if got := dataVer[string(sid)]; got < metaVer {
							vs = append(vs, ShardViolation("SH-3", "meta committed catalog version %d while data shard %q had committed only %d", fe.LSN, sid, got))
						}
					}
				}
				metaVer = fe.LSN
			}
			continue
		}
		prev := dataVer[string(fe.ShardID)]
		if e.CatalogVersion > metaVer {
			vs = append(vs, ShardViolation("SH-3", "data shard %q committed catalog version %d ahead of meta catalog version %d", fe.ShardID, e.CatalogVersion, metaVer))
		}
		switch {
		case e.CatalogVersion < prev:
			vs = append(vs, ShardViolation("SH-3", "data shard %q committed decreasing catalog version %d after %d", fe.ShardID, e.CatalogVersion, prev))
		case e.CatalogVersion > prev:
			for _, mut := range e.Mutations {
				switch m := mut.(type) {
				case logentry.TablePut:
					// The sync of a change that ends the rule of a Schedule, or
					// pauses it, counts the scheduled times of the rule on the
					// Global Shard.
					liquidates := fe.ShardID == shardmap.GlobalID && bytes.HasPrefix(m.Key, keys.ScheduleState.Tag())
					if !logentry.ChangesCatalog(m) && !liquidates && !allowCatalogSyncJobPut(fe.ShardID, m, e.LeaderTime) {
						vs = append(vs, ShardViolation("SH-3", "catalog sync entry on %q at LSN %d wrote non-catalog key %x", fe.ShardID, fe.LSN, m.Key))
					}
				case logentry.TableDelete:
					// The sync of the drop of a Schedule deletes the state of
					// its firing; a table drop sync deletes 0x2a and 0x2b(01,02).
					if !logentry.ChangesCatalog(m) && !bytes.HasPrefix(m.Key, keys.ScheduleState.Tag()) && !allowCatalogSyncJobDelete(fe.ShardID, m) {
						vs = append(vs, ShardViolation("SH-3", "catalog sync entry on %q at LSN %d deleted non-catalog key %x", fe.ShardID, fe.LSN, m.Key))
					}
				case logentry.TableDeleteRange:
					// Dropped-table span cleanup is permitted during catalog sync.
				case logentry.StreamDelete:
					// The sync of a dropped Stream deletes its events from the
					// Stream layer.
					if !m.Drop {
						vs = append(vs, ShardViolation("SH-3", "catalog sync entry on %q at LSN %d deletes positions of stream %d without dropping it", fe.ShardID, fe.LSN, m.Stream))
					}
				default:
					vs = append(vs, ShardViolation("SH-3", "catalog sync entry on %q at LSN %d has unexpected mutation %T", fe.ShardID, fe.LSN, mut))
				}
			}
			dataVer[string(fe.ShardID)] = e.CatalogVersion
		default:
			if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
				vs = append(vs, ShardViolation("SH-3", "data shard %q at LSN %d mutated catalog outside a sync entry (catalog version %d)", fe.ShardID, fe.LSN, e.CatalogVersion))
			}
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
		if op.Request == nil || op.Request.Method() != history.MethodExecuteTx || op.Request.IsKeyReuseProbe() {
			continue
		}
		key, hasKey := op.Request.Key().Get()
		if !hasKey {
			continue
		}
		tn, _ := op.Request.Tenant.Get()
		k := ddlKeyID{life: op.Request.Life, tenant: tn, key: key}
		if Replayed(op) {
			if op.Outcome == history.OK && op.Ended >= 0 {
				replayEnds[k] = append(replayEnds[k], op.Ended)
			}
			continue
		}
		if prev, ok := earliestInvoked[k]; !ok || op.Invoked < prev {
			earliestInvoked[k] = op.Invoked
		}
		if op.Outcome == history.OK {
			hasDirectOK[k] = true
		}
	}
	confirmedCreateSpan := func(op history.Op) (invoked, ended int, ok bool) {
		if op.Outcome == history.OK {
			return op.Invoked, op.Ended, true
		}
		key, hasKey := op.Request.Key().Get()
		if op.Outcome != history.Unknown || !hasKey || op.Request.IsKeyReuseProbe() {
			return op.Invoked, op.Ended, false
		}
		tn, _ := op.Request.Tenant.Get()
		k := ddlKeyID{life: op.Request.Life, tenant: tn, key: key}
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
		if op.Request == nil || op.Request.Method() != history.MethodExecuteTx || Replayed(op) {
			continue
		}
		for _, st := range op.Request.Steps() {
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
						ok:      op.Outcome == history.OK || op.Outcome == history.Unknown,
						unknown: op.Outcome == history.Unknown,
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
						ok:      op.Outcome == history.OK || op.Outcome == history.Unknown,
						unknown: op.Outcome == history.Unknown,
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
		if op.Request == nil || op.Outcome != history.Fail || op.Reason != reasons.ObjectNotFound.Reason() {
			continue
		}
		if Replayed(op) {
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
			for _, st := range op.Request.Steps() {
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
						refTables = append(refTables, spec.Tables...)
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
				if minCat, ok := op.Request.MinCatalogVersion.Get(); ok {
					if _, err := strconv.ParseUint(minCat, 10, 64); err == nil {
						msg += fmt.Sprintf(" (x-osmia-min-catalog-version=%s)", minCat)
					}
				}
				vs = append(vs, ShardViolation("SH-3", "%s", msg))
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

// BuildEpochCommits arranges multi-shard CommitLog frames into epoch-grouped
// causal order for txChecker and CheckSerial:
//
//	Meta epoch V -> non-sync Data Shard entries of epoch V (preserving per-shard LSN order)
//
// CatalogSyncer entries on Data Shards (CatalogVersion strictly greater than
// the shard's previous catalog version) are omitted from the unified model
// commit stream unless they change control_state (OP-4) or, on the Global
// Shard, change Schedules, in which case Commit.CatalogSync is true. Non-sync
// Data Shard entries are kept with Commit.CatalogSync false. Meta's entry in
// that epoch already applied the catalog changes and dropped-table spans, and
// CheckCatalogSync + per-shard CheckReplay validate the sync entries directly.
func BuildEpochCommits(frames []commitlog.FrameEntry) (commits []history.Commit, shardOf map[logentry.LSN]ids.ShardID, localOf map[logentry.LSN]logentry.LSN, shardLSNToGlobal map[ids.ShardID]map[logentry.LSN]logentry.LSN, err error) {
	type tagged struct {
		epoch        logentry.LSN
		order        int
		fe           commitlog.FrameEntry
		sync         bool
		terminalJobs []ids.JobID
	}
	shardCatalog := make(map[ids.ShardID]logentry.LSN)
	physicallyTerminal := make(map[ids.JobID]bool)
	var metaItems, dataItems []tagged
	for idx, fe := range frames {
		e, derr := logentry.DecodeEntry(fe.LSN, fe.Data)
		if derr != nil {
			return nil, nil, nil, nil, fmt.Errorf("decode commit frame on %q at LSN %d: %w", fe.ShardID, fe.LSN, derr)
		}
		if fe.ShardID == shardmap.MetaID {
			if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
				shardCatalog[shardmap.MetaID] = fe.LSN
				observeMetaJobTerminal(physicallyTerminal, e)
				metaItems = append(metaItems, tagged{epoch: shardCatalog[shardmap.MetaID], order: idx, fe: fe})
			} else {
				observeMetaJobTerminal(physicallyTerminal, e)
				dataItems = append(dataItems, tagged{epoch: shardCatalog[shardmap.MetaID], order: idx, fe: fe})
			}
			continue
		}
		if e.CatalogVersion > shardCatalog[fe.ShardID] {
			shardCatalog[fe.ShardID] = e.CatalogVersion
			if (fe.ShardID == shardmap.GlobalID && schedulecheck.ChangesSchedules(e)) || quiescecheck.ChangesControlState(e) {
				// The Global Shard fires the Schedules of its own copy of the
				// catalog, and the entry that catches it up counts the
				// scheduled times of a rule that the change ends: the checks
				// of the Schedules read it (schedulecheck.go). Every Data
				// Shard sync entry that changes control_state is kept so OP-4
				// (quiescecheck.go) tracks per-shard pause/resume in LSN order.
				dataItems = append(dataItems, tagged{epoch: e.CatalogVersion, order: idx, fe: fe, sync: true})
			}
			continue
		}
		dataItems = append(dataItems, tagged{
			epoch:        shardCatalog[fe.ShardID],
			order:        idx,
			fe:           fe,
			terminalJobs: jobPhysicallyTerminalIDs(physicallyTerminal, e),
		})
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
	epochs := slices.Sorted(maps.Keys(epochSet))

	shardOf = make(map[logentry.LSN]ids.ShardID)
	localOf = make(map[logentry.LSN]logentry.LSN)
	shardLSNToGlobal = make(map[ids.ShardID]map[logentry.LSN]logentry.LSN)
	var nextLSN logentry.LSN = 1
	emit := func(it tagged) {
		g := nextLSN
		nextLSN++
		commits = append(commits, history.Commit{LSN: g, Data: it.fe.Data, CatalogSync: it.sync, TerminalJobs: it.terminalJobs})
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

// shardIDs returns the IDs of the shards of a run: Meta, the Global Shard,
// and the Data Shards of the default shard map.
func shardIDs() []ids.ShardID {
	return append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, shardmap.DefaultDataShardIDs()...)
}
