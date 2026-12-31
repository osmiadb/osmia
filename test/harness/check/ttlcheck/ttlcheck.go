// Package ttlcheck verifies JB-5 and TN-4 over committed TableTTLChunk WAL
// entries (entries carrying Entry.TTLOrigin) against each Data Shard's exact
// pre-commit KV state at LSN - 1 and Entry.LeaderTime.
//
// Invariants:
//   - TableTTLChunk checks run strictly against the owning Data Shard's KV
//     state at LSN - 1; Meta Shard LSNs are never compared with Data Shard LSNs.
//   - Every mutated row in a TableTTLChunk entry belongs to at most one table
//     and at most one tenant (TN-1 / JB-5), and that tenant is not fenced in
//     0x1e at LSN - 1 (TN-4).
//   - Row and column TTL semantics are evaluated via test/harness/sqlmodel
//     against the pre-commit KV snapshot at LSN - 1 (and, for SHARED tables
//     referenced from a non-Global shard, against shardmap.GlobalID's KV state
//     at Entry.RefLSN when present, recorded with O(changed rows) per-key
//     history using shard-local Entry.LSN). Because the server evaluates at
//     snapshot taken time <= Entry.LeaderTime, an entry is accepted if one
//     common evaluation time T in [Entry.LeaderTime - 10s, Entry.LeaderTime]
//     explains every row's outcome (trying Entry.LeaderTime first, then
//     deadlines inside that bounded window minus 1us). When the harness moved
//     the wall clock ahead of clock.Mono for that life, the 10s lower bound is
//     omitted while one common T <= Entry.LeaderTime is still required.
//     Deadlines older than that window keep strict Row-TTL precedence in normal
//     lives, and every actual expiry must satisfy deadline <= Entry.LeaderTime.
//   - Deleted rows have a non-NULL expired row TTL deadline and emit every
//     matching StagePublic ON DELETE hook event; updated rows have no expired
//     row TTL deadline, change only expired column TTL columns (holding the
//     evaluated replacement and obeying the no-op rule) and recomputed
//     GENERATED columns, preserve every other StagePublic column byte-for-byte
//     (including external 0x2c values via KV lookup), leave no duplicate
//     logical (constraintID, non-NULL column tuple) StagePublic UNIQUE entry in
//     post-chunk state (allowing valid same-chunk unique handoffs), match exact 0x00/0x01
//     bitmap index, 0x03 unique, and 0x19 row_id_map deltas, and emit zero
//     StreamAppend events.
//   - External 0x2c row_cell mutations are not validated here (txmodel owns
//     0x2c mark/payload checks); ttlcheck only reads 0x2c payloads to decode
//     pre- and post-commit rows for full-value comparison.
//   - OP-4 (background_paused) is owned solely by quiescecheck.
package ttlcheck

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// Scene names recorded by ttlcheck when verifying committed TableTTLChunk
// entries.
const (
	SceneTTLRowDeleted           = "ttl_row_deleted"
	SceneTTLRowDeleteHookEmitted = "ttl_row_delete_hook_emitted"
	SceneTTLColumnUpdated        = "ttl_column_updated"
	SceneTTLGeneratedRecomputed  = "ttl_generated_recomputed"
	SceneTTLIndexDeltaChecked    = "ttl_index_delta_checked"
	SceneTTLBigCellChecked       = "ttl_big_cell_checked"
)

// SceneNames returns a fresh slice of all scene names recorded by ttlcheck.
func SceneNames() []string {
	return []string{
		SceneTTLRowDeleted,
		SceneTTLRowDeleteHookEmitted,
		SceneTTLColumnUpdated,
		SceneTTLGeneratedRecomputed,
		SceneTTLIndexDeltaChecked,
		SceneTTLBigCellChecked,
	}
}

// maxEvalTimeLag bounds how far below Entry.LeaderTime a single common
// evaluation time T may sit to account for the snapshot-taken to commit-stamp
// gap while preserving strict Row-TTL precedence for older deadlines.
const maxEvalTimeLag = 10 * time.Second

// TTLDeletion records one verified row or column TTL expiry deadline produced
// for a committed TableTTLChunk entry.
type TTLDeletion struct {
	Shard    ids.ShardID
	LSN      logentry.LSN
	Deadline ids.EpochMicros
}

// Checker maintains catalog state and per-shard pre-commit KV snapshots so
// every TableTTLChunk commit is verified strictly against its owning shard's
// LSN - 1 state and Entry.LeaderTime.
type Checker struct {
	layout         sqlmodel.TenantLayout
	multiShard     bool
	tables         map[ids.ObjectID]*catalog.Table
	names          map[string]ids.ObjectID
	tableName      map[ids.ObjectID]string
	types          map[ids.ObjectID]*catalog.NominalType
	typeNames      map[string]ids.ObjectID
	streams        map[ids.ObjectID]*catalog.Stream
	queues         map[ids.ObjectID]*catalog.Queue
	streamNames    map[string]ids.ObjectID
	eventName      map[ids.ObjectID]string
	shards         map[ids.ShardID]*shardKV
	globalRows     map[ids.ObjectID]map[string][]kvVersion
	globalCells    map[string][]kvVersion
	wallClockMoved bool
	deletions      []TTLDeletion
}

// Deletions returns a copy of every verified row and column TTL expiry deadline
// observed by c.
func (c *Checker) Deletions() []TTLDeletion {
	return slices.Clone(c.deletions)
}

// SetWallClockMoved records whether the harness moved the OS wall clock ahead
// of clock.Mono for the current life.
func (c *Checker) SetWallClockMoved(moved bool) {
	c.wallClockMoved = moved
}

// NewChecker creates an empty Checker under layout. When multiShard is true,
// catalog updates are read from MetaID commits (and CatalogSync entries);
// when false, catalog updates are read from the single log's commits.
func NewChecker(layout sqlmodel.TenantLayout, multiShard bool) *Checker {
	return &Checker{
		layout:      layout,
		multiShard:  multiShard,
		tables:      map[ids.ObjectID]*catalog.Table{},
		names:       map[string]ids.ObjectID{},
		tableName:   map[ids.ObjectID]string{},
		types:       map[ids.ObjectID]*catalog.NominalType{},
		typeNames:   map[string]ids.ObjectID{},
		streams:     map[ids.ObjectID]*catalog.Stream{},
		queues:      map[ids.ObjectID]*catalog.Queue{},
		streamNames: map[string]ids.ObjectID{},
		eventName:   map[ids.ObjectID]string{},
		shards:      map[ids.ShardID]*shardKV{},
		globalRows:  map[ids.ObjectID]map[string][]kvVersion{},
		globalCells: map[string][]kvVersion{},
	}
}

func (c *Checker) globalRowsTable(tid ids.ObjectID) map[string][]kvVersion {
	m := c.globalRows[tid]
	if m == nil {
		m = map[string][]kvVersion{}
		c.globalRows[tid] = m
	}
	return m
}

func (c *Checker) shardState(shard ids.ShardID) *shardKV {
	st := c.shards[shard]
	if st == nil {
		st = newShardKV()
		c.shards[shard] = st
	}
	return st
}

// Observe updates c's catalog (for Meta, CatalogSync, or single-shard entries)
// and shard's KV state (for Data Shard entries) from e without running TTL
// validation.
func (c *Checker) Observe(shard ids.ShardID, e logentry.Entry, sync bool) error {
	if c.multiShard && shard == shardmap.MetaID {
		return c.applyCatalog(e)
	}
	if !c.multiShard || sync {
		if err := c.applyCatalog(e); err != nil {
			return err
		}
	}
	if shard == shardmap.MetaID {
		return nil
	}
	return c.applyShardKV(c.shardState(shard), shard, e)
}

func (c *Checker) applyCatalog(e logentry.Entry) error {
	for _, mut := range e.Mutations {
		switch m := mut.(type) {
		case logentry.TableDelete:
			switch {
			case bytes.HasPrefix(m.Key, keys.Name.Tag()):
				ns, name, err := catalog.DecodeNameKey(m.Key)
				if err != nil || ns != catalog.PublicID {
					continue
				}
				if id, ok := c.names[name]; ok {
					delete(c.names, name)
					if c.tableName[id] == name {
						delete(c.tableName, id)
					}
				}
				delete(c.typeNames, name)
				if id, ok := c.streamNames[name]; ok {
					delete(c.streamNames, name)
					if c.eventName[id] == name {
						delete(c.eventName, id)
					}
				}
			case bytes.HasPrefix(m.Key, keys.Descriptor.Tag()):
				id, err := catalog.DecodeDescriptorKey(m.Key)
				if err != nil {
					continue
				}
				delete(c.tables, id)
				delete(c.types, id)
				delete(c.streams, id)
				delete(c.queues, id)
				if name, ok := c.tableName[id]; ok {
					delete(c.tableName, id)
					if c.names[name] == id {
						delete(c.names, name)
					}
				}
				if name, ok := c.eventName[id]; ok {
					delete(c.eventName, id)
					if c.streamNames[name] == id {
						delete(c.streamNames, name)
					}
				}
			}
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(m.Key, keys.Descriptor.Tag()):
				id, err := catalog.DecodeDescriptorKey(m.Key)
				if err != nil {
					return fmt.Errorf("ttlcheck: decode descriptor key %x: %w", m.Key, err)
				}
				d, err := catalog.DecodeDescriptor(id, m.Value)
				if err != nil {
					return fmt.Errorf("ttlcheck: decode descriptor %d: %w", id, err)
				}
				switch dd := d.(type) {
				case *catalog.Table:
					c.tables[id] = dd
				case *catalog.NominalType:
					c.types[id] = dd
				case *catalog.Stream:
					c.streams[id] = dd
				case *catalog.Queue:
					c.queues[id] = dd
				}
			case bytes.HasPrefix(m.Key, keys.Name.Tag()):
				ns, name, err := catalog.DecodeNameKey(m.Key)
				if err != nil {
					return fmt.Errorf("ttlcheck: decode name key %x: %w", m.Key, err)
				}
				if ns != catalog.PublicID {
					continue
				}
				target, err := catalog.DecodeNameTarget(m.Value)
				if err != nil {
					return fmt.Errorf("ttlcheck: decode name target for %q: %w", name, err)
				}
				switch target.Kind {
				case catalog.KindTable:
					c.names[name] = target.ID
					c.tableName[target.ID] = name
				case catalog.KindType:
					c.typeNames[name] = target.ID
				case catalog.KindStream, catalog.KindQueue:
					c.streamNames[name] = target.ID
					c.eventName[target.ID] = name
				case catalog.KindNamespace, catalog.KindConsumer, catalog.KindSchedule:
				}
			}
		}
	}
	return nil
}

func deleteKeysInSpan[V any](m map[string]V, sp keyspace.Span) {
	if len(m) == 0 {
		return
	}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		if sp.Contains([]byte(k)) {
			delete(m, k)
		}
	}
}

func (c *Checker) applyShardKV(st *shardKV, shard ids.ShardID, e logentry.Entry) error {
	recordGlobal := c.multiShard && shard == shardmap.GlobalID && e.LSN > 0
	for _, mut := range e.Mutations {
		switch m := mut.(type) {
		case logentry.TableDeleteRange:
			sp := keyspace.Span{Start: m.Lower, End: m.Upper}
			for _, tid := range slices.Sorted(maps.Keys(st.rows)) {
				rows := st.rows[tid]
				if len(rows) == 0 {
					delete(st.rows, tid)
					continue
				}
				var hist map[string][]kvVersion
				if recordGlobal {
					hist = c.globalRowsTable(tid)
				}
				for _, k := range slices.Sorted(maps.Keys(rows)) {
					if sp.Contains([]byte(k)) {
						if recordGlobal {
							recordVersion(hist, k, e.LSN, opt.None[[]byte]())
						}
						delete(rows, k)
					}
				}
				if len(rows) == 0 {
					delete(st.rows, tid)
				}
			}
			if recordGlobal && len(st.cells) > 0 {
				for _, k := range slices.Sorted(maps.Keys(st.cells)) {
					if sp.Contains([]byte(k)) {
						recordVersion(c.globalCells, k, e.LSN, opt.None[[]byte]())
						delete(st.cells, k)
					}
				}
			} else {
				deleteKeysInSpan(st.cells, sp)
			}
			deleteKeysInSpan(st.fences, sp)
			deleteKeysInSpan(st.fwdChunks, sp)
			deleteKeysInSpan(st.revEntries, sp)
			deleteKeysInSpan(st.uniqueEntries, sp)
			deleteKeysInSpan(st.rowIDMaps, sp)
		case logentry.TablePut:
			c.applyShardPut(st, recordGlobal, e.LSN, m)
		case logentry.TableDelete:
			c.applyShardDelete(st, recordGlobal, e.LSN, m)
		}
	}
	return nil
}

func (c *Checker) applyShardPut(st *shardKV, recordGlobal bool, localLSN logentry.LSN, m logentry.TablePut) {
	k := m.Key
	ks := string(k)
	switch {
	case bytes.HasPrefix(k, keys.TableRow.Tag()):
		tid, err := checkcore.RowTable(k)
		if err != nil {
			return
		}
		if st.rows[tid] == nil {
			st.rows[tid] = map[string][]byte{}
		}
		val := bytes.Clone(m.Value)
		st.rows[tid][ks] = val
		if recordGlobal {
			recordVersion(c.globalRowsTable(tid), ks, localLSN, opt.Some(val))
		}
	case bytes.HasPrefix(k, keys.RowCell.Tag()):
		val := bytes.Clone(m.Value)
		st.cells[ks] = val
		if recordGlobal {
			recordVersion(c.globalCells, ks, localLSN, opt.Some(val))
		}
	case bytes.HasPrefix(k, keys.TenantFence.Tag()):
		if tf, err := keyspace.DecodeTenantFence(m.Value); err == nil {
			st.fences[ks] = tf
		}
	case bytes.HasPrefix(k, keys.RowIdMap.Tag()):
		st.rowIDMaps[ks] = bytes.Clone(m.Value)
	case bytes.HasPrefix(k, keys.UniqueEntry.Tag()):
		st.uniqueEntries[ks] = true
	case bytes.HasPrefix(k, keys.IndexEntry.Tag()):
		if c.isReverseIndexKey(k) {
			st.revEntries[ks] = bytes.Clone(m.Value)
		} else {
			st.fwdChunks[ks] = bytes.Clone(m.Value)
		}
	}
}

func (c *Checker) applyShardDelete(st *shardKV, recordGlobal bool, localLSN logentry.LSN, m logentry.TableDelete) {
	k := m.Key
	ks := string(k)
	switch {
	case bytes.HasPrefix(k, keys.TableRow.Tag()):
		tid, err := checkcore.RowTable(k)
		if err != nil {
			return
		}
		if rows := st.rows[tid]; rows != nil {
			if _, existed := rows[ks]; existed && recordGlobal {
				recordVersion(c.globalRowsTable(tid), ks, localLSN, opt.None[[]byte]())
			}
			delete(rows, ks)
			if len(rows) == 0 {
				delete(st.rows, tid)
			}
		} else if recordGlobal {
			if hist := c.globalRows[tid]; hist != nil {
				if _, seen := hist[ks]; seen {
					recordVersion(hist, ks, localLSN, opt.None[[]byte]())
				}
			}
		}
	case bytes.HasPrefix(k, keys.RowCell.Tag()):
		if recordGlobal {
			if _, existed := st.cells[ks]; existed {
				recordVersion(c.globalCells, ks, localLSN, opt.None[[]byte]())
			} else if _, seen := c.globalCells[ks]; seen {
				recordVersion(c.globalCells, ks, localLSN, opt.None[[]byte]())
			}
		}
		delete(st.cells, ks)
	case bytes.HasPrefix(k, keys.TenantFence.Tag()):
		delete(st.fences, ks)
	case bytes.HasPrefix(k, keys.RowIdMap.Tag()):
		delete(st.rowIDMaps, ks)
	case bytes.HasPrefix(k, keys.UniqueEntry.Tag()):
		delete(st.uniqueEntries, ks)
	case bytes.HasPrefix(k, keys.IndexEntry.Tag()):
		delete(st.revEntries, ks)
		delete(st.fwdChunks, ks)
	}
}

func (c *Checker) isReverseIndexKey(key []byte) bool {
	_, id, ok := keyspace.GroupID(key)
	var tt ids.TenantTypeID
	if ok {
		if t := c.tables[ids.ObjectID(id)]; t != nil {
			tt = t.TenantTypeID()
		}
	}
	_, _, _, _, err := tablekey.DecodeBitmapReverseKey(key, tt)
	return err == nil
}

func (c *Checker) buildCatalog() (*sqlmodel.Catalog, error) {
	cat := sqlmodel.NewCatalog(c.layout)
	for _, name := range slices.Sorted(maps.Keys(c.typeNames)) {
		if nt := c.types[c.typeNames[name]]; nt != nil {
			cat.PutType(name, nt)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.names)) {
		if t := c.tables[c.names[name]]; t != nil {
			if err := cat.PutTable(name, t); err != nil {
				return nil, err
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.streamNames)) {
		id := c.streamNames[name]
		switch {
		case c.streams[id] != nil:
			if err := cat.PutEvents(name, sqlmodel.EventTable(id, c.streams[id].Schema)); err != nil {
				return nil, err
			}
		case c.queues[id] != nil:
			if err := cat.PutEvents(name, sqlmodel.EventTable(id, c.queues[id].Schema)); err != nil {
				return nil, err
			}
		}
	}
	return cat, nil
}

type parsedTTLEntry struct {
	rowPuts       map[string][]byte
	rowDels       map[string]bool
	cellPuts      map[string][]byte
	cellDels      map[string]bool
	entryPuts     map[string][]byte
	entryDels     map[string]bool
	streamAppends []logentry.StreamAppend
	hasEventMeta  bool
}

func (c *Checker) parseEntry(f *checkcore.Findings, shard ids.ShardID, lsn logentry.LSN, e logentry.Entry) parsedTTLEntry {
	pe := parsedTTLEntry{
		rowPuts:   map[string][]byte{},
		rowDels:   map[string]bool{},
		cellPuts:  map[string][]byte{},
		cellDels:  map[string]bool{},
		entryPuts: map[string][]byte{},
		entryDels: map[string]bool{},
	}
	addTX2 := func(format string, args ...any) {
		if f != nil {
			f.AddViolation("TX-2", "shard %s LSN %d TableTTLChunk "+format, append([]any{shard, lsn}, args...)...)
		}
	}
	handleKey := func(k []byte, val []byte, isPut bool) {
		ks := string(k)
		switch {
		case bytes.HasPrefix(k, keys.TableRow.Tag()):
			if isPut {
				pe.rowPuts[ks] = val
				delete(pe.rowDels, ks)
			} else {
				pe.rowDels[ks] = true
				delete(pe.rowPuts, ks)
			}
		case bytes.HasPrefix(k, keys.RowCell.Tag()):
			// External cell mutations are validated by txmodel.CheckCells;
			// ttlcheck keeps them only to decode post-commit rows.
			if isPut {
				pe.cellPuts[ks] = val
				delete(pe.cellDels, ks)
			} else {
				pe.cellDels[ks] = true
				delete(pe.cellPuts, ks)
			}
		case bytes.HasPrefix(k, keys.IndexEntry.Tag()), bytes.HasPrefix(k, keys.UniqueEntry.Tag()), bytes.HasPrefix(k, keys.RowIdMap.Tag()):
			if isPut {
				pe.entryPuts[ks] = val
				delete(pe.entryDels, ks)
			} else {
				pe.entryDels[ks] = true
				delete(pe.entryPuts, ks)
			}
		case bytes.HasPrefix(k, keys.StreamEvent.Tag()), bytes.HasPrefix(k, keys.StreamMeta.Tag()), bytes.HasPrefix(k, keys.StreamEnd.Tag()), bytes.HasPrefix(k, keys.ConsumerState.Tag()):
			pe.hasEventMeta = true
		case bytes.HasPrefix(k, keys.TenantFence.Tag()):
			if f != nil {
				f.AddViolation("TN-4", "shard %s LSN %d TableTTLChunk mutates tenant_fence key %x", shard, lsn, k)
			}
		default:
			if isPut {
				addTX2("writes disallowed key %x", k)
			} else {
				addTX2("deletes disallowed key %x", k)
			}
		}
	}
	for _, mut := range e.Mutations {
		switch m := mut.(type) {
		case logentry.TablePut:
			handleKey(m.Key, m.Value, true)
		case logentry.TableDelete:
			handleKey(m.Key, nil, false)
		case logentry.StreamAppend:
			pe.streamAppends = append(pe.streamAppends, m)
		case logentry.TableDeleteRange:
			addTX2("contains disallowed delete range [%x, %x)", m.Lower, m.Upper)
		case logentry.StreamDelete:
			addTX2("contains disallowed StreamDelete on stream %d", m.Stream)
		default:
			addTX2("contains unsupported mutation %T", mut)
		}
	}
	return pe
}

func sortedRowKeys(pe parsedTTLEntry) []string {
	all := slices.Sorted(maps.Keys(pe.rowPuts))
	for _, k := range slices.Sorted(maps.Keys(pe.rowDels)) {
		if _, dup := pe.rowPuts[k]; !dup {
			all = append(all, k)
		}
	}
	slices.Sort(all)
	return all
}

func (c *Checker) singleTableAndTenant(f *checkcore.Findings, shard ids.ShardID, lsn logentry.LSN, pe parsedTTLEntry) (*catalog.Table, opt.Val[keyspace.Tenant], bool) {
	allRowKeys := sortedRowKeys(pe)
	if len(allRowKeys) == 0 {
		if f != nil && (len(pe.entryPuts) > 0 || len(pe.entryDels) > 0 || len(pe.streamAppends) > 0 || pe.hasEventMeta) {
			f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk mutates indexes, entries, or streams without mutating any table row", shard, lsn)
		}
		return nil, opt.None[keyspace.Tenant](), false
	}
	var (
		tblID ids.ObjectID
		tbl   *catalog.Table
		hasT  bool
		ktVal keyspace.Tenant
	)
	for i, rk := range allRowKeys {
		id, err := checkcore.RowTable([]byte(rk))
		if err != nil {
			if f != nil {
				f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk has undecodable row key %x: %v", shard, lsn, rk, err)
			}
			return nil, opt.None[keyspace.Tenant](), false
		}
		if i == 0 {
			tblID = id
			tbl = c.tables[tblID]
			if tbl == nil {
				if f != nil {
					f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk mutates unknown table %d", shard, lsn, tblID)
				}
				return nil, opt.None[keyspace.Tenant](), false
			}
		} else if id != tblID {
			if f != nil {
				f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk mixes rows from tables %d and %d", shard, lsn, tblID, id)
			}
			return nil, opt.None[keyspace.Tenant](), false
		}
		if tbl.HasTenant() {
			_, kt, _, err := tablekey.DecodeTableRowPrefix([]byte(rk), tbl.TenantTypeID())
			if err != nil {
				if f != nil {
					f.AddViolation("TN-1", "shard %s LSN %d TableTTLChunk has undecodable tenanted row key %x: %v", shard, lsn, rk, err)
				}
				return nil, opt.None[keyspace.Tenant](), false
			}
			if !hasT {
				hasT = true
				ktVal = kt
			} else if kt != ktVal {
				if f != nil {
					f.AddViolation("TN-1", "shard %s LSN %d TableTTLChunk mixes rows from multiple tenants on table %d", shard, lsn, tblID)
				}
				return nil, opt.None[keyspace.Tenant](), false
			}
		}
	}
	if hasT {
		return tbl, opt.Some(ktVal), true
	}
	return tbl, opt.None[keyspace.Tenant](), true
}

// CheckAndApply validates one committed TableTTLChunk entry e on shard at lsn
// against shard's pre-commit KV state at LSN - 1 (reading SHARED tables from
// shardmap.GlobalID at e.RefLSN when present) and a single common evaluation
// time T <= e.LeaderTime, records violations and scenes into f, and then
// applies e to shard's KV state using e.LSN as the shard-local LSN for Global
// version history.
func (c *Checker) CheckAndApply(f *checkcore.Findings, shard ids.ShardID, lsn logentry.LSN, e logentry.Entry) error {
	st := c.shardState(shard)
	defer func() { _ = c.applyShardKV(st, shard, e) }()

	pe := c.parseEntry(f, shard, lsn, e)
	tbl, ktOpt, ok := c.singleTableAndTenant(f, shard, lsn, pe)
	if !ok {
		return nil
	}
	if kt, hasTenant := ktOpt.Get(); hasTenant {
		fk, err := keyspace.TenantFenceKey(kt)
		if err != nil {
			return fmt.Errorf("ttlcheck: encode tenant fence key: %w", err)
		}
		if _, fenced := st.fences[string(fk)]; fenced && f != nil {
			tid, _ := kt.ID()
			f.AddViolation("TN-4", "shard %s LSN %d TableTTLChunk mutated table %d for fenced tenant %q", shard, lsn, tbl.ID, tid)
		}
	}

	cat, err := c.buildCatalog()
	if err != nil {
		return err
	}
	bt, err := sqlmodel.BindTTL(cat, tbl.ID)
	if err != nil {
		if f != nil {
			f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk failed to bind TTL rules for table %d: %v", shard, lsn, tbl.ID, err)
		}
		return nil
	}
	preSrc := &ttlTablesSource{
		checker: c,
		cat:     cat,
		shard:   st,
		global:  c.shards[shardmap.GlobalID],
		refLSN:  e.RefLSN,
	}
	preLook := kvCellLookup{prior: st.cells}
	postLook := kvCellLookup{puts: pe.cellPuts, dels: pe.cellDels, prior: st.cells}
	hasRowIDs := catalog.HasRowIDs(tbl)
	kt := keyspace.NoTenant()
	var tnRefOpt opt.Val[string]
	if k, has := ktOpt.Get(); has {
		kt = k
		tid, _ := k.ID()
		tnRefOpt = opt.Some(c.layout.Ref(k.TypeID(), tid))
	}

	postUniqueCounts := map[string]int{}
	postUniqueReady := false
	buildPostUniqueCounts := func() error {
		if postUniqueReady || len(tbl.Uniques) == 0 {
			postUniqueReady = true
			return nil
		}
		tnRef, hasTenant := tnRefOpt.Get()
		preRows := st.rows[tbl.ID]
		for _, rk := range slices.Sorted(maps.Keys(preRows)) {
			if pe.rowDels[rk] {
				continue
			}
			raw := preRows[rk]
			look := preLook
			if updated, isUpd := pe.rowPuts[rk]; isUpd {
				raw = updated
				look = postLook
			}
			_, vals, _, derr := checkcore.DecodeRowValues(tbl, []byte(rk), raw, look, codec.Every())
			if derr != nil {
				return derr
			}
			if tbl.HasTenant() && hasTenant {
				if rTn, has := c.layout.RowTenant(tbl, vals); has && rTn != tnRef {
					continue
				}
			}
			typed, terr := typedRowForEntries(tbl, vals)
			if terr != nil {
				return terr
			}
			uks, uerr := logicalUniqueKeys(tbl, kt, typed)
			if uerr != nil {
				return uerr
			}
			for _, uk := range uks {
				postUniqueCounts[uk]++
			}
		}
		postUniqueReady = true
		return nil
	}

	addJB5On := func(dst *checkcore.Findings, format string, args ...any) {
		if dst != nil {
			dst.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk "+format, append([]any{shard, lsn}, args...)...)
		}
	}

	type decodedTTLRow struct {
		rk       string
		oldVals  []history.Value
		oldRowID ids.RowID
		isPut    bool
		newVals  []history.Value
		newRowID ids.RowID
	}

	allRowKeys := sortedRowKeys(pe)
	decodedRows := make([]decodedTTLRow, 0, len(allRowKeys))
	for _, rk := range allRowKeys {
		oldRaw, existed := st.rows[tbl.ID][rk]
		if !existed {
			addJB5On(f, "mutates row %x of table %d that does not exist in pre-commit state at LSN %d", rk, tbl.ID, lsn-1)
			continue
		}
		_, oldVals, oldRowIDRaw, derr := checkcore.DecodeRowValues(tbl, []byte(rk), oldRaw, preLook, codec.Every())
		if derr != nil {
			addJB5On(f, "pre-commit row %x of table %d failed to decode: %v", rk, tbl.ID, derr)
			continue
		}
		newRaw, isPut := pe.rowPuts[rk]
		if rowHasMark(oldRaw) || (isPut && rowHasMark(newRaw)) {
			if f != nil {
				f.RecordScene(SceneTTLBigCellChecked, 1)
			}
		}
		dr := decodedTTLRow{
			rk:       rk,
			oldVals:  oldVals,
			oldRowID: ids.RowID(oldRowIDRaw),
			isPut:    isPut,
		}
		if isPut {
			_, newVals, newRowIDRaw, nerr := checkcore.DecodeRowValues(tbl, []byte(rk), newRaw, postLook, codec.Every())
			if nerr != nil {
				addJB5On(f, "post-commit row %x of table %d failed to decode: %v", rk, tbl.ID, nerr)
				continue
			}
			dr.newVals = newVals
			dr.newRowID = ids.RowID(newRowIDRaw)
			if len(tbl.Uniques) > 0 {
				if err := buildPostUniqueCounts(); err != nil {
					return err
				}
				newTyped, terr := typedRowForEntries(tbl, newVals)
				if terr != nil {
					return terr
				}
				uks, uerr := logicalUniqueKeys(tbl, kt, newTyped)
				if uerr != nil {
					return uerr
				}
				for _, uk := range uks {
					if postUniqueCounts[uk] > 1 {
						addJB5On(f, "updated row %x of table %d leaves duplicate UNIQUE constraint entry", rk, tbl.ID)
						break
					}
				}
			}
		}
		decodedRows = append(decodedRows, dr)
	}

	evalEntryAt := func(evalTime time.Time, stopOnFirst bool) (checkcore.Findings, []TTLDeletion, error) {
		var sf checkcore.Findings
		var wantEmits []eventKey
		var dels []TTLDeletion
		deltas := newEntryDeltaAccum()
		for _, r := range decodedRows {
			res, err := bt.EvalRow(preSrc, r.oldVals, evalTime, sqlmodel.TTLOptions{})
			if err != nil {
				return checkcore.Findings{}, nil, fmt.Errorf("ttlcheck: eval TTL for table %d row %x: %w", tbl.ID, r.rk, err)
			}
			if !r.isPut {
				del, ok := res.(sqlmodel.TTLDelete)
				if !ok {
					addJB5On(&sf, "deleted row %x of table %d, but pre-image TTL evaluation gave %s", r.rk, tbl.ID, describeTTLResult(res))
					if stopOnFirst {
						return sf, nil, nil
					}
					continue
				}
				rowDL, _, derr := bt.Deadlines(preSrc, r.oldVals)
				if derr != nil {
					return checkcore.Findings{}, nil, fmt.Errorf("ttlcheck: eval TTL deadlines for table %d row %x: %w", tbl.ID, r.rk, derr)
				}
				if dl, has := rowDL.Get(); has {
					dels = append(dels, TTLDeletion{Shard: shard, LSN: lsn, Deadline: ids.EpochMicrosOf(dl)})
				}
				sf.RecordScene(SceneTTLRowDeleted, 1)
				for _, em := range del.Emits {
					ek, eerr := c.expectedEventKey(em, tnRefOpt)
					if eerr != nil {
						return checkcore.Findings{}, nil, eerr
					}
					wantEmits = append(wantEmits, ek)
				}
				if err := deltas.addRowDelta(tbl, []byte(r.rk), r.oldVals, r.oldRowID, nil, 0); err != nil {
					return checkcore.Findings{}, nil, err
				}
				continue
			}

			// Updated row.
			if sk, isSkip := res.(sqlmodel.TTLSkip); isSkip && sk.Fails == sqlmodel.FailUnique {
				res, err = bt.EvalRow(preSrc, r.oldVals, evalTime, sqlmodel.TTLOptions{SkipUniqueCheck: true})
				if err != nil {
					return checkcore.Findings{}, nil, fmt.Errorf("ttlcheck: re-eval TTL for table %d row %x: %w", tbl.ID, r.rk, err)
				}
			}
			upd, ok := res.(sqlmodel.TTLUpdate)
			if !ok {
				addJB5On(&sf, "updated row %x of table %d, but pre-image TTL evaluation gave %s", r.rk, tbl.ID, describeTTLResult(res))
				if stopOnFirst {
					return sf, nil, nil
				}
				continue
			}
			if hasRowIDs && r.newRowID != r.oldRowID {
				addJB5On(&sf, "changed row_id of updated row %x on table %d from %d to %d", r.rk, tbl.ID, r.oldRowID, r.newRowID)
				if stopOnFirst {
					return sf, nil, nil
				}
			}
			allowedChanged := map[catalog.ColumnID]bool{}
			for _, cid := range upd.ExpiredColumns {
				allowedChanged[cid] = true
			}
			if len(upd.ExpiredColumns) > 0 {
				colDLs, derr := bt.ColumnDeadlines(preSrc, r.oldVals)
				if derr != nil {
					return checkcore.Findings{}, nil, fmt.Errorf("ttlcheck: eval TTL deadlines for table %d row %x: %w", tbl.ID, r.rk, derr)
				}
				for _, cid := range upd.ExpiredColumns {
					if dl, has := colDLs[cid]; has {
						dels = append(dels, TTLDeletion{Shard: shard, LSN: lsn, Deadline: ids.EpochMicrosOf(dl)})
					}
				}
			}
			for _, cid := range upd.RecomputedColumns {
				allowedChanged[cid] = true
			}
			for i, col := range tbl.Columns {
				if col.Stage != catalog.StagePublic {
					continue
				}
				sameOld := sqlmodel.SameStoredValues(r.oldVals[i:i+1], r.newVals[i:i+1])
				sameWant := sqlmodel.SameStoredValues(r.newVals[i:i+1], upd.NewRow[i:i+1])
				if !sameOld && !allowedChanged[col.ID] {
					addJB5On(&sf, "updated non-expired column %q on table %d row %x", col.Name, tbl.ID, r.rk)
					if stopOnFirst {
						return sf, nil, nil
					}
				}
				if !sameWant {
					addJB5On(&sf, "column %q on table %d row %x holds %s, want %s", col.Name, tbl.ID, r.rk, history.RowText(r.newVals[i:i+1]), history.RowText(upd.NewRow[i:i+1]))
					if stopOnFirst {
						return sf, nil, nil
					}
				}
			}
			sf.RecordScene(SceneTTLColumnUpdated, 1)
			if len(upd.RecomputedColumns) > 0 {
				sf.RecordScene(SceneTTLGeneratedRecomputed, 1)
			}
			if err := deltas.addRowDelta(tbl, []byte(r.rk), r.oldVals, r.oldRowID, r.newVals, r.newRowID); err != nil {
				return checkcore.Findings{}, nil, err
			}
		}

		if err := c.checkEmits(&sf, shard, lsn, pe, wantEmits); err != nil {
			return checkcore.Findings{}, nil, err
		}
		if stopOnFirst && len(sf.Violations()) > 0 {
			return sf, nil, nil
		}
		if err := c.checkEntryDeltas(&sf, shard, lsn, st, pe, deltas); err != nil {
			return checkcore.Findings{}, nil, err
		}
		return sf, dels, nil
	}

	entryTime := e.EntryDate().Time()
	stampTime := e.LeaderTime.Time()
	primary, primaryDels, err := evalEntryAt(entryTime, false)
	if err != nil {
		return err
	}
	if len(primary.Violations()) == 0 {
		if f != nil {
			f.AddScenes(primary.Scenes())
		}
		c.deletions = append(c.deletions, primaryDels...)
		return nil
	}
	if !stampTime.Equal(entryTime) {
		alt, altDels, aerr := evalEntryAt(stampTime, false)
		if aerr != nil {
			return aerr
		}
		if len(alt.Violations()) == 0 {
			if f != nil {
				f.AddScenes(alt.Scenes())
			}
			c.deletions = append(c.deletions, altDels...)
			return nil
		}
	}

	// Retry with candidate evaluation times strictly before maxTime derived
	// from row and column deadlines in the entry; one common T must explain
	// every row. In lives where the wall clock did not jump ahead of
	// clock.Mono, T is bounded below by minTime - maxEvalTimeLag.
	maxTime := entryTime
	minBase := entryTime
	if stampTime.After(maxTime) {
		maxTime = stampTime
	} else if stampTime.Before(minBase) {
		minBase = stampTime
	}
	minTime := minBase.Add(-maxEvalTimeLag)
	hasLo := !c.wallClockMoved
	lo, hi := minTime, maxTime
	var rawCands []time.Time
	for _, r := range decodedRows {
		rowDL, colDLs, derr := bt.Deadlines(preSrc, r.oldVals)
		if derr != nil {
			return fmt.Errorf("ttlcheck: eval TTL deadlines for table %d row %x: %w", tbl.ID, r.rk, derr)
		}
		if d, has := rowDL.Get(); has {
			if !r.isPut {
				if !hasLo || d.After(lo) {
					lo = d
					hasLo = true
				}
			} else if !d.After(maxTime) {
				before := d.Add(-time.Microsecond)
				if before.Before(hi) {
					hi = before
				}
			}
		}
		for _, cd := range colDLs {
			if (c.wallClockMoved || !cd.Before(minTime)) && !cd.After(maxTime) {
				rawCands = append(rawCands, cd.Add(-time.Microsecond))
			}
		}
	}
	if !hasLo || !lo.After(hi) {
		if hi.Before(maxTime) {
			rawCands = append(rawCands, hi)
		}
		var cands []time.Time
		for _, cand := range rawCands {
			if cand.Before(maxTime) && (!hasLo || !cand.Before(lo)) && !cand.After(hi) {
				cands = append(cands, cand)
			}
		}
		slices.SortFunc(cands, func(a, b time.Time) int { return b.Compare(a) })
		cands = slices.CompactFunc(cands, time.Time.Equal)
		for _, cand := range cands {
			sf, sfDels, cerr := evalEntryAt(cand, true)
			if cerr != nil {
				return cerr
			}
			if len(sf.Violations()) == 0 {
				if f != nil {
					f.AddScenes(sf.Scenes())
				}
				c.deletions = append(c.deletions, sfDels...)
				return nil
			}
		}
	}

	if f != nil {
		for _, v := range primary.Violations() {
			f.AddRawViolation(v)
		}
		f.AddScenes(primary.Scenes())
	}
	return nil
}

func cmpOptString(a, b opt.Val[string]) int {
	av, aOK := a.Get()
	bv, bOK := b.Get()
	if aOK != bOK {
		if !aOK {
			return -1
		}
		return 1
	}
	return strings.Compare(av, bv)
}

func (c *Checker) checkEmits(f *checkcore.Findings, shard ids.ShardID, lsn logentry.LSN, pe parsedTTLEntry, want []eventKey) error {
	appends := pe.streamAppends
	if pe.hasEventMeta && len(appends) == 0 && f != nil {
		f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk mutated stream or consumer metadata without emitting any StreamAppend event", shard, lsn)
	}
	wantCounts := map[eventKey]int{}
	for _, w := range want {
		wantCounts[w]++
	}
	gotCounts := map[eventKey]int{}
	var matched int
	for _, ap := range appends {
		for _, raw := range ap.Events {
			ev, err := logentry.DecodeStreamEvent(raw)
			if err != nil {
				if f != nil {
					f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk appended undecodable stream event on %d: %v", shard, lsn, ap.Stream, err)
				}
				continue
			}
			ek, err := c.actualEventKey(ids.ObjectID(ap.Stream), ev)
			if err != nil {
				return err
			}
			gotCounts[ek]++
		}
	}
	keysSorted := func(m map[eventKey]int) []eventKey {
		return slices.SortedFunc(maps.Keys(m), func(a, b eventKey) int {
			return cmp.Or(
				cmp.Compare(a.targetID, b.targetID),
				cmpOptString(a.tenant, b.tenant),
				strings.Compare(a.cols, b.cols),
				cmpOptString(a.orderKey, b.orderKey),
				strings.Compare(a.headers, b.headers),
			)
		})
	}
	for _, ek := range keysSorted(wantCounts) {
		w := wantCounts[ek]
		g := gotCounts[ek]
		matched += min(w, g)
		if g < w && f != nil {
			f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk is missing %d ON DELETE StreamAppend event(s) for target %d", shard, lsn, w-g, ek.targetID)
		}
	}
	for _, ek := range keysSorted(gotCounts) {
		g := gotCounts[ek]
		w := wantCounts[ek]
		if g > w && f != nil {
			f.AddViolation("JB-5", "shard %s LSN %d TableTTLChunk emitted %d unexpected StreamAppend event(s) for target %d", shard, lsn, g-w, ek.targetID)
		}
	}
	if matched > 0 && f != nil {
		f.RecordScene(SceneTTLRowDeleteHookEmitted, uint64(matched))
	}
	return nil
}

func describeTTLResult(res sqlmodel.TTLRowResult) string {
	return sqlmodel.MatchTTLResult(res, sqlmodel.TTLRowCases[string]{
		NoChange: func(sqlmodel.TTLNoChange) string {
			return "TTLNoChange (deadline absent, NULL, after leader time, or replacement equals pre-image)"
		},
		Delete: func(sqlmodel.TTLDelete) string {
			return "TTLDelete (row TTL deadline expired)"
		},
		Update: func(sqlmodel.TTLUpdate) string {
			return "TTLUpdate (column TTL expired)"
		},
		Skip: func(sk sqlmodel.TTLSkip) string {
			if rs, err := sk.SkipReasons(); err == nil {
				return fmt.Sprintf("TTLSkip (%v)", rs)
			}
			return "TTLSkip"
		},
	})
}
