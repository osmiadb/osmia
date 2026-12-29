package statemachine

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sync/atomic"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The Columnar Store is the third layer of a Machine, next to the Table /
// State layer and the Stream layer. It holds the .cpart files of the
// tables of the shard: a copy of the sealed rows, which a shard can build
// again from the Table / State layer. Its keys in the Table / State layer
// are local to the replica: each replica seals and rewrites on its own
// time, so the keys of the kinds columnar_part, columnar_watermark, and
// columnar_mark are not a part of the logical state, and Digest skips them.
//
// # The keys
//
// A columnar_part key names a live .cpart file of a table, and holds its
// manifest record. A columnar_watermark key holds, for one tenant of a
// table, the highest sealed Row ID (sealed_row_id): each row up to it has
// a copy in a .cpart file, unless a columnar_mark key marks the row, or the
// row was deleted by a purge (purged_up_to_row_id). A columnar_mark key holds
// the marks of the sealed rows of one chunk of 4,096 Row IDs: the rows
// whose copy is stale, because a write changed or deleted them.
//
// A reader of a View of a table so reads, for each tenant: the rows of the
// .cpart files whose Row ID is not marked and is above purged_up_to_row_id,
// and from the Table / State layer each row whose Row ID is marked or is
// above sealed_row_id.
//
// # Apply
//
// The Machine keeps in memory the tables that have a projection: a
// watermark or a .cpart file, or a table that TrackProjection named. Apply
// reads and writes no more key for a row of any other table. For a row of
// such a table, Apply takes the Row IDs that an entry changes from the
// entry alone, and reads no row: a put or a delete of the row ID map names
// the Row ID of a row that the entry inserts, deletes, moves to another
// tenant, or gives another primary key, and the Row ID at the start of the
// value of a put of a row names the row that it writes. An UPDATE that keeps
// the key puts only the row, and a DELETE deletes the row and its key of the
// row ID map. A write of a Row ID at the watermark or below it sets the mark
// of the row in the same batch as the row, and counts it in the manifest
// record of the file whose claim holds the Row ID. The first mark of a chunk
// records the leader time of the entry. The entries do not take the Row IDs
// in their order: an entry can insert a row with a new Row ID at the
// watermark or below it, which no file holds. The insert sets the mark of
// that Row ID too, so a reader reads the row from the Table / State layer,
// and the rewrite of the file whose claim holds it copies the row into the
// new files and clears the mark. A write of a row above the watermark sets
// no key, and reads no key. So no mark names a row above the watermark.
//
// The claim of a file for a tenant is the Row IDs from the highest Row ID of
// the tenant in the file before it, or 0, up to its own highest Row ID of
// the tenant, and for the last file of the tenant up to the watermark. The
// claims of the files of a tenant so cover each Row ID up to the watermark
// once.
//
// For each table with a projection, Apply also keeps in memory, for each
// tenant and each chunk of 4,096 Row IDs, the LSN of the last entry that
// wrote a Row ID of the chunk, from the LSN since which the table is
// tracked. Apply writes no key for it. The install of a build reads it to
// find the rows that changed after the View of the build. It holds at most
// maxChangedChunks chunks of a table: a write of one more chunk forgets them,
// and tracks the writes of the table from that entry, so the install of a
// build of a View before the entry reads each row of the build. A purge of
// a tenant forgets the chunks of the tenant.
//
// A range deletion of all the rows of a table (DROP TABLE, or TRUNCATE
// TABLE of every tenant) deletes the keys of the projection of the table,
// and retires its files. A range deletion of the rows of one tenant
// (TRUNCATE TABLE of a tenant, or PURGE TENANT) deletes the marks of the
// tenant, retires the files that hold only rows of the tenant, and flags
// each other file with rows of the tenant with the leader time, so that a
// rewrite removes the rows. The watermark of the tenant then holds
// sealed_row_id 0, so its new rows are rows of the hot tail, and
// purged_up_to_row_id at the highest Row ID that a file can hold for it, so
// a reader skips its old rows. No seal copies rows of a tenant with
// purged_up_to_row_id until the rewrites removed its old rows, and then the
// watermark of the tenant goes. Any other range deletion of rows of a table
// drops the projection of the table, as a DROP TABLE does: the rows are
// then all rows of the hot tail.
//
// # Builds and installs
//
// A build writes new .cpart files from a View, and changes no state: the
// Machine keeps nothing of a build that runs. A seal copies the rows of
// some tenants of a table from their watermarks up to a target Row ID. A
// rewrite copies the rows of one file, and the rows of the claim of the file
// that are marked in the View: the rows that changed after the file, and the
// rows that the entries inserted late. It leaves out the rows that a purge
// deleted. InstallProjection installs the files of a build from the owner of
// the Machine, which applies the entries, so one goroutine changes the
// Machine. It fails with ErrProjectionStale, and installs nothing, when the
// state that the build read is gone: an entry after the View deleted a
// range of rows of a table, a snapshot replaced the state, the watermark of
// a tenant of a seal moved, or the file of a rewrite is gone. Else it finds
// the rows of the build that changed after the View: the rows of the chunks
// that an entry after the View wrote, whose row in the View is not the row
// now. A seal marks those rows and raises the watermarks. A rewrite retires
// its old file, and clears the marks of the rows that it copied from the
// View, except those that changed after the View. The install then counts
// the marks of the files of the table again, by their claims. It reads the
// keys before it takes the store lock of the Views, and holds that lock
// only to write its batch and to change the Store, so a View waits for no
// read of the disk.
//
// # Files on the disk
//
// A file that a build adds is on the disk before the batch that names it. A
// file that a batch retires stays on the disk until the Table / State layer
// made that batch durable, so that no crash leaves a durable state that
// names a file that is gone: the batch carries a hold of the files of the
// Store from before it, and the flush of the batch releases the hold. The
// Store retires the files only after the write of the batch, so a write
// that fails retires nothing, and its hold ends at once. A View holds the
// files of its state until it closes.
//
// A write that changes the Store holds the store lock of the Views, calls
// Write on the Table / State layer, which never waits for a flush, and
// changes the Store. So a View never waits for a flush. The store lock of the
// Views is the lock of the owner around Write, so it comes before the locks of
// the Table / State layer. It also comes before the lock of the Views.

// columnarDir is the directory of the Columnar Store in the directory of the
// Machine.
const columnarDir = "columnar"

// sceneSingleTenantUnlinked is a range deletion of the rows of a tenant that
// retired a file with only rows of the tenant.
const sceneSingleTenantUnlinked = "cpart_single_tenant_unlinked"

// colState is the Columnar Store of a Machine, and the projection of each
// table that has one. Only the owner of the Machine uses its fields, but
// those that their comments name.
type colState struct {
	store *columnar.Store
	// live is store, for ColumnarStats, which reads it from any goroutine.
	live atomic.Pointer[columnar.Store]
	// rowsDeletedAt is the LSN of the last entry that deleted a range of
	// rows of a table, or the LSN at which the Machine opened or installed a
	// snapshot. A build of a View before it is stale.
	rowsDeletedAt logentry.LSN
	tables        map[ids.ObjectID]*colTable
	// deletedParts is the number of DeletedDataParts of ColumnarStats, which
	// reads it from any goroutine.
	deletedParts atomic.Int64
	// pendingDirty holds the live .cpart hashes that transitioned from clean
	// to marked or from non-deleted to deleted since the last
	// TakeColumnarChanges call, mapped to whether the part holds deleted rows.
	pendingDirty map[[sha256.Size]byte]bool
	// pendingRetired holds the .cpart hashes retired since the last
	// TakeColumnarChanges call.
	pendingRetired map[[sha256.Size]byte]struct{}
}

// colTable is the projection of one table.
type colTable struct {
	id     ids.ObjectID
	typeID ids.TenantTypeID
	// prefix is the bytes of each key of a row of the table before its
	// tenant part.
	prefix  []byte
	tenants map[string]*colTenant
	parts   map[[sha256.Size]byte]*colPart
	// changed holds, for each chunk of Row IDs of a tenant part, the LSN of
	// the last entry after since that wrote a Row ID of the chunk. A chunk
	// that it does not hold has no write after since. It holds at most
	// maxChangedChunks chunks.
	since   logentry.LSN
	changed map[chunkRef]logentry.LSN
}

// maxChangedChunks is the most chunks that colTable.changed holds. A write of
// one more chunk empties it and moves since to the entry of the write: an
// install of a build of a View before that entry then reads each row of the
// build, as for a table that is tracked from after the View. That read costs
// about as much as the build itself.
const maxChangedChunks = 4096

// chunkRef names a chunk of 4,096 Row IDs of a tenant part.
type chunkRef struct {
	enc   string
	chunk ids.ChunkID
}

// colTenant is the projection of the rows of one tenant of a table, by the
// tenant part of the keys of its rows.
type colTenant struct {
	tenant     keyspace.Tenant
	enc        string
	sealed     ids.RowID
	purgedUpTo ids.RowID
	purgedAt   ids.EpochMicros
	// ranges holds the Row IDs of the rows of the tenant in each file, in
	// increasing order. The ranges of two files do not overlap.
	ranges []colRange
}

// colRange is the lowest and the highest Row ID of the rows of a tenant in
// one file.
type colRange struct {
	min, max ids.RowID
	part     *colPart
}

// colPart is a live .cpart file of a table.
type colPart struct {
	hash [sha256.Size]byte
	meta *internalv1.ColumnarPartMeta
	// tenants holds the tenant part of the rows of the file.
	tenants []string
	// oldestMark is the earliest time, in microseconds since the Unix
	// epoch, of the first mark of a chunk with a mark of a row of the file,
	// or 0 when no row of the file has a mark.
	oldestMark ids.EpochMicros
}

// load opens the Columnar Store in the directory dir, with the files that
// the state of tables names, and loads the projection of each table, which
// the state at lsn holds.
func (c *colState) load(m *Machine, tables *kv.EngineStore, dir string, lsn logentry.LSN) error {
	c.tables, c.rowsDeletedAt, c.pendingDirty, c.pendingRetired = map[ids.ObjectID]*colTable{}, lsn, nil, nil
	descs := map[ids.ObjectID]*internalv1.TableDescriptor{}
	table := func(id ids.ObjectID) (*colTable, error) {
		if t := c.tables[id]; t != nil {
			return t, nil
		}
		d, ok := descs[id]
		if !ok {
			var err error
			if d, err = readTableDescriptor(tables, id); err != nil {
				return nil, err
			}
			descs[id] = d
		}
		t := newColTable(id, ids.TenantTypeID(d.GetTenantTypeId()), lsn)
		c.tables[id] = t
		return t, nil
	}
	var live []columnar.LivePart
	err := tables.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), func(key, value []byte) error {
		id, hash, err := tablekey.DecodeColumnarPartKey(key)
		if err != nil {
			return err
		}
		meta := &internalv1.ColumnarPartMeta{}
		if err := proto.Unmarshal(value, meta); err != nil {
			return fmt.Errorf("decode the columnar_part key of the file %x of the table %d: %w", hash, id, err)
		}
		t, err := table(id)
		if err != nil {
			return err
		}
		t.parts[hash] = &colPart{hash: hash, meta: meta}
		live = append(live, columnar.LivePart{TableID: id, Hash: hash})
		return nil
	})
	if err == nil {
		err = tables.Scan(keys.ColumnarWatermark.Tag(), keys.ColumnarWatermark.End(), func(key, value []byte) error {
			_, group, _ := keyspace.GroupID(key)
			t, err := table(ids.ObjectID(group))
			if err != nil {
				return err
			}
			_, tn, err := tablekey.DecodeColumnarWatermarkKey(key, t.typeID)
			if err != nil {
				return err
			}
			wm := &internalv1.ColumnarWatermark{}
			if err := proto.Unmarshal(value, wm); err != nil {
				return fmt.Errorf("decode the columnar_watermark key of the table %d: %w", group, err)
			}
			ct, err := t.tenant(tn)
			if err != nil {
				return err
			}
			ct.sealed, ct.purgedUpTo, ct.purgedAt = ids.RowID(wm.GetSealedRowId()), ids.RowID(wm.GetPurgedUpToRowId()), ids.EpochMicros(wm.GetPurgedAtMicros())
			return nil
		})
	}
	if err != nil {
		return diskerr.Corrupted(fmt.Errorf("load the projection of the tables: %w", err))
	}
	store, err := columnar.Open(m.fsys, filepath.Join(dir, columnarDir), live, m.colOpts)
	if err != nil {
		return err
	}
	c.store = store
	c.live.Store(store)
	snap := c.store.Snapshot()
	defer snap.Close()
	for _, id := range slices.Sorted(maps.Keys(c.tables)) {
		t := c.tables[id]
		if err := t.addRanges(snapViews(snap, id), sortedHashes(t.parts)); err != nil {
			return errors.Join(diskerr.Corrupted(err), c.store.Close())
		}
	}
	err = tables.Scan(keys.ColumnarMark.Tag(), keys.ColumnarMark.End(), func(key, value []byte) error {
		_, group, _ := keyspace.GroupID(key)
		t := c.tables[ids.ObjectID(group)]
		if t == nil {
			return fmt.Errorf("the columnar_mark key %x is of the table %d, which has no projection", key, group)
		}
		_, tn, chunkID, err := tablekey.DecodeColumnarMarkKey(key, t.typeID)
		if err != nil {
			return err
		}
		at, chunk, err := tablekey.DecodeColumnarMarkValue(value)
		if err != nil {
			return err
		}
		ct, err := t.tenant(tn)
		if err != nil {
			return err
		}
		chunk.ForEach(func(off uint16) bool {
			if p := ct.claimOf(tablekey.BitmapRowID(chunkID, off)); p != nil && (p.oldestMark == 0 || at < p.oldestMark) {
				p.oldestMark = at
			}
			return true
		})
		return nil
	})
	if err != nil {
		return errors.Join(diskerr.Corrupted(fmt.Errorf("load the marks of the projection of the tables: %w", err)), c.store.Close())
	}
	c.publishDeleted()
	return nil
}

// sortedHashes returns the hashes of parts in increasing order.
func sortedHashes(parts map[[sha256.Size]byte]*colPart) [][sha256.Size]byte {
	return slices.SortedFunc(maps.Keys(parts), func(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) })
}

// readTableDescriptor reads the definition of the table id in r.
func readTableDescriptor(r kv.Reader, id ids.ObjectID) (*internalv1.TableDescriptor, error) {
	value, found, err := r.Get(keyspace.DescriptorKey(id))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("the table %d has a projection and no descriptor", id)
	}
	d := &internalv1.Descriptor{}
	if err := proto.Unmarshal(value, d); err != nil {
		return nil, fmt.Errorf("decode the descriptor of the table %d: %w", id, err)
	}
	t := d.GetTable()
	if t == nil {
		return nil, fmt.Errorf("the descriptor of the object %d is not the descriptor of a table", id)
	}
	return t, nil
}

// newColTable returns the projection of the table id with no tenant and no
// file, which tracks the writes of its rows from the LSN since.
func newColTable(id ids.ObjectID, typeID ids.TenantTypeID, since logentry.LSN) *colTable {
	return &colTable{
		id: id, typeID: typeID,
		prefix:  tablekey.TableRowGroupSpan(id).Start,
		tenants: map[string]*colTenant{}, parts: map[[sha256.Size]byte]*colPart{},
		since: since, changed: map[chunkRef]logentry.LSN{},
	}
}

// TrackProjection makes the Machine keep the projection of the table
// tableID, whose rows have the tenant type typeID, or 0 for a table with no
// tenant column, also while the table has no watermark and no file. Then
// Apply tracks the writes of its rows, so that the install of a build of a
// View after the call reads only the rows that changed after the View. The
// owner calls it before it takes the View of the first seal of a table, and
// as Apply. It returns false, and keeps nothing, when the state has no
// descriptor of the table: a DROP TABLE came before the call. It fails when
// the Machine keeps the table with another tenant type.
func (m *Machine) TrackProjection(tableID ids.ObjectID, typeID ids.TenantTypeID) (bool, error) {
	c := m.col
	t := c.tables[tableID]
	if t == nil {
		_, found, err := m.tables.Get(keyspace.DescriptorKey(tableID))
		if err != nil || !found {
			return false, err
		}
		c.tables[tableID] = newColTable(tableID, typeID, m.applied)
		return true, nil
	}
	if t.typeID != typeID {
		return false, fmt.Errorf("track the projection of the table %d with the tenant type %d: the machine keeps it with the tenant type %d", tableID, typeID, t.typeID)
	}
	return true, nil
}

// snapViews returns the files of the table id in snap, by their hashes.
func snapViews(snap colpart.Snapshot, id ids.ObjectID) func([sha256.Size]byte) colpart.PartView {
	views := map[[sha256.Size]byte]colpart.PartView{}
	for _, v := range snap.TableProjection(id).Parts() {
		views[v.Hash()] = v
	}
	return func(h [sha256.Size]byte) colpart.PartView { return views[h] }
}

// encTenant returns the tenant part of the keys of the rows of t for tn.
func (t *colTable) encTenant(tn keyspace.Tenant) (string, error) {
	prefix, err := tablekey.TableRowPrefix(t.id, tn)
	if err != nil {
		return "", err
	}
	return string(prefix[len(t.prefix):]), nil
}

// tenant returns the projection of the tenant tn of t, and adds it when t
// has none.
func (t *colTable) tenant(tn keyspace.Tenant) (*colTenant, error) {
	enc, err := t.encTenant(tn)
	if err != nil {
		return nil, err
	}
	ct := t.tenants[enc]
	if ct == nil {
		ct = &colTenant{tenant: tn, enc: enc}
		t.tenants[enc] = ct
	}
	return ct, nil
}

// rowTenant returns the tenant of the key of a row of t, and the tenant
// part of the key.
func (t *colTable) rowTenant(key []byte) (keyspace.Tenant, string, error) {
	_, tn, rest, err := tablekey.DecodeTableRowPrefix(key, t.typeID)
	if err != nil {
		return keyspace.Tenant{}, "", err
	}
	return tn, string(key[len(t.prefix) : len(key)-len(rest)]), nil
}

// addRanges adds the ranges of the rows of each tenant of the files hashes
// of t, which view gives.
func (t *colTable) addRanges(view func([sha256.Size]byte) colpart.PartView, hashes [][sha256.Size]byte) error {
	slices.SortFunc(hashes, func(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) })
	for _, h := range hashes {
		p, v := t.parts[h], view(h)
		if p == nil || v == nil {
			return fmt.Errorf("the .cpart file %x of the table %d is not in the columnar store", h, t.id)
		}
		var spans []colpart.TenantSpan
		for rg := range v.RowGroups() {
			spans = append(spans, v.Tenants(rg)...)
		}
		p.tenants = nil
		for i := 0; i < len(spans); {
			j := i
			lo, hi := spans[i].MinRowID, spans[i].MaxRowID
			for j < len(spans) && bytes.Equal(spans[j].EncTenant, spans[i].EncTenant) {
				lo, hi = min(lo, spans[j].MinRowID), max(hi, spans[j].MaxRowID)
				j++
			}
			enc := string(spans[i].EncTenant)
			ct := t.tenants[enc]
			if ct == nil {
				_, tn, _, err := tablekey.DecodeTableRowPrefix(append(slices.Clip(t.prefix), enc...), t.typeID)
				if err != nil {
					return fmt.Errorf("the .cpart file %x of the table %d holds a tenant part that does not decode: %w", h, t.id, err)
				}
				ct = &colTenant{tenant: tn, enc: enc}
				t.tenants[enc] = ct
			}
			ct.ranges = append(ct.ranges, colRange{min: lo, max: hi, part: p})
			slices.SortFunc(ct.ranges, func(a, b colRange) int { return cmp.Compare(a.min, b.min) })
			p.tenants = append(p.tenants, enc)
			i = j
		}
	}
	return nil
}

// dropPart removes the ranges of p from the tenants of t, and p from t.
func (t *colTable) dropPart(p *colPart) {
	for _, enc := range p.tenants {
		if ct := t.tenants[enc]; ct != nil {
			ct.ranges = slices.DeleteFunc(ct.ranges, func(r colRange) bool { return r.part == p })
		}
	}
	delete(t.parts, p.hash)
}

// claimOf returns the file whose claim holds the Row ID rowID of the
// tenant, or nil when the tenant has no file or rowID is above the
// watermark.
func (ct *colTenant) claimOf(rowID ids.RowID) *colPart {
	if len(ct.ranges) == 0 || rowID > max(ct.sealed, ct.ranges[len(ct.ranges)-1].max) {
		return nil
	}
	i, _ := slices.BinarySearchFunc(ct.ranges, rowID, func(r colRange, id ids.RowID) int { return cmp.Compare(r.max, id) })
	return ct.ranges[min(i, len(ct.ranges)-1)].part
}

// touch records that the entry at lsn wrote the Row ID rowID of the tenant
// part enc of t. When t.changed holds maxChangedChunks other chunks, it
// empties t.changed instead, and tracks the writes from lsn: a View at lsn
// or after it holds the write.
func (t *colTable) touch(enc string, rowID ids.RowID, lsn logentry.LSN) {
	ref := chunkRef{enc: enc, chunk: tablekey.BitmapChunkID(rowID)}
	if _, ok := t.changed[ref]; !ok && len(t.changed) >= maxChangedChunks {
		clear(t.changed)
		t.since = max(t.since, lsn)
		return
	}
	t.changed[ref] = lsn
}

// watermarkValue returns the value of the watermark of ct, or nil when the
// tenant has no sealed row and no purged row, so the key goes.
func (ct *colTenant) watermarkValue() ([]byte, error) {
	if ct.sealed == 0 && ct.purgedUpTo == 0 {
		return nil, nil
	}
	return marshalDet(&internalv1.ColumnarWatermark{SealedRowId: uint64(ct.sealed), PurgedUpToRowId: uint64(ct.purgedUpTo), PurgedAtMicros: int64(ct.purgedAt)})
}

// rowIDOf returns the Row ID of the value of a row, or 0 when the value
// has none.
func rowIDOf(value []byte) ids.RowID {
	if len(value) == 0 || value[0] != 0 {
		return 0
	}
	id, n := binary.Uvarint(value[1:])
	if n <= 0 {
		return 0
	}
	return ids.RowID(id)
}

// colTx collects the changes of the projection of one entry, in the order
// of its mutations, and writes them after them in its batch.
type colTx struct {
	c      *colState
	tables kv.Reader
	lsn    logentry.LSN
	at     ids.EpochMicros
	// ranges holds the range deletions of the entry so far: a key in one
	// of them holds no row of the state before the entry.
	ranges [][2][]byte
	// deletes holds the ranges of the keys of the projection that the
	// entry deletes.
	deletes []keyspace.Span
	marks   map[string]*pendingMark
	parts   map[*colPart]*colTable
	// partKeys holds the keys of the manifest records that the entry
	// deletes.
	partKeys [][]byte
	wms      map[*colTenant]*colTable
	// retire holds the files that the entry retires, by table.
	retire map[ids.ObjectID][][sha256.Size]byte
	// singleTenant is true when the entry retired a file of one tenant.
	singleTenant bool
	// changed holds the tables whose files or watermarks the entry changed.
	changed map[ids.ObjectID]bool
	// dirtyParts holds the .cpart files that the entry transitioned from clean
	// to marked or from non-deleted to deleted.
	dirtyParts map[*colPart]struct{}
}

// pendingMark is a chunk of marks that the entry changes.
type pendingMark struct {
	table ids.ObjectID
	enc   string
	at    ids.EpochMicros
	chunk bitmap.Chunk
}

// beginTx returns the changes of the projection of the entry at lsn with
// the leader time at, in microseconds since the Unix epoch, or nil when no
// table has a projection.
func (c *colState) beginTx(r kv.Reader, lsn logentry.LSN, at ids.EpochMicros) *colTx {
	if len(c.tables) == 0 {
		return nil
	}
	return &colTx{c: c, tables: r, lsn: lsn, at: at, marks: map[string]*pendingMark{}, parts: map[*colPart]*colTable{}, wms: map[*colTenant]*colTable{}, retire: map[ids.ObjectID][][sha256.Size]byte{}, changed: map[ids.ObjectID]bool{}}
}

// write records the put of the value value, or the delete when value is
// nil, of a key of a row or of the row ID map. It reads no key of a row: the
// key of the row ID map, or the Row ID at the start of the value of a row,
// names the Row ID that the write changes. A delete of a row names none:
// the entry deletes the key of its Row ID in the row ID map, or puts it
// with another primary key, with it. write marks the Row ID when it is at
// the watermark or below it.
func (x *colTx) write(key, value []byte) error {
	kind, group, ok := keyspace.GroupID(key)
	if !ok || (kind != keys.TableRow && kind != keys.RowIdMap) {
		return nil
	}
	id := ids.ObjectID(group)
	t := x.c.tables[id]
	if t == nil {
		return nil
	}
	for _, r := range x.ranges {
		if bytes.Compare(r[0], key) <= 0 && bytes.Compare(key, r[1]) < 0 {
			return nil
		}
	}
	var tn keyspace.Tenant
	var enc string
	var rowID ids.RowID
	var err error
	if kind == keys.TableRow {
		if value == nil {
			return nil
		}
		if tn, enc, err = t.rowTenant(key); err != nil {
			return fmt.Errorf("mark the row of the key %x: %w", key, err)
		}
		rowID = rowIDOf(value)
	} else {
		if _, tn, rowID, err = tablekey.DecodeRowIdMapKey(key, t.typeID); err != nil {
			return fmt.Errorf("mark the row of the row ID map key %x: %w", key, err)
		}
		if enc, err = t.encTenant(tn); err != nil {
			return err
		}
	}
	if rowID == 0 {
		return nil
	}
	t.touch(enc, rowID, x.lsn)
	ct := t.tenants[enc]
	if ct == nil || rowID > ct.sealed || defectOn(defectSkipMarkOnWrite) {
		return nil
	}
	return x.mark(t, tn, enc, rowID)
}

// mark sets the mark of the row rowID of the tenant tn of t, and counts it
// in the file whose claim holds the row. A row that is marked already keeps
// its mark as it is.
func (x *colTx) mark(t *colTable, tn keyspace.Tenant, enc string, rowID ids.RowID) error {
	chunkID := tablekey.BitmapChunkID(rowID)
	key, err := tablekey.ColumnarMarkKey(t.id, tn, chunkID)
	if err != nil {
		return err
	}
	pm := x.marks[string(key)]
	if pm == nil {
		pm = &pendingMark{table: t.id, enc: enc, at: x.at}
		value, found, err := x.tables.Get(key)
		if err != nil {
			return err
		}
		if found {
			if pm.at, pm.chunk, err = tablekey.DecodeColumnarMarkValue(value); err != nil {
				return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
			}
		}
		x.marks[string(key)] = pm
	}
	off := tablekey.BitmapChunkOffset(rowID)
	if pm.chunk.Contains(off) {
		return nil
	}
	pm.chunk.Set(off)
	if ct := t.tenants[enc]; ct != nil {
		if p := ct.claimOf(rowID); p != nil {
			if p.meta.GetMarkedRows() == 0 {
				x.noteDirty(p)
			}
			p.meta.MarkedRows++
			if p.oldestMark == 0 || pm.at < p.oldestMark {
				p.oldestMark = pm.at
			}
			x.parts[p] = t
		}
	}
	return nil
}

// deleteRange records the deletion of the keys from lower up to upper.
func (x *colTx) deleteRange(lower, upper []byte) error {
	x.ranges = append(x.ranges, [2][]byte{lower, upper})
	for _, id := range slices.Sorted(maps.Keys(x.c.tables)) {
		t := x.c.tables[id]
		rows := tablekey.TableRowGroupSpan(id)
		if bytes.Compare(upper, rows.Start) <= 0 || bytes.Compare(rows.End, lower) <= 0 {
			continue
		}
		if bytes.Compare(lower, rows.Start) > 0 || bytes.Compare(upper, rows.End) < 0 {
			if tn, ok := t.singleTenantSpan(lower, upper); ok {
				if err := x.purgeTenant(t, tn); err != nil {
					return err
				}
				continue
			}
		}
		x.dropTable(t)
	}
	return nil
}

// singleTenantSpan reports whether lower and upper are the bounds of the
// rows of one tenant of t, and returns the tenant.
func (t *colTable) singleTenantSpan(lower, upper []byte) (keyspace.Tenant, bool) {
	if t.typeID == 0 {
		return keyspace.Tenant{}, false
	}
	_, tn, rest, err := tablekey.DecodeTableRowPrefix(lower, t.typeID)
	if err != nil || len(rest) != 0 || !tn.HasTenant() {
		return keyspace.Tenant{}, false
	}
	span, err := tablekey.TableRowSpan(t.id, tn.Scope())
	if err != nil || !bytes.Equal(span.Start, lower) || !bytes.Equal(span.End, upper) {
		return keyspace.Tenant{}, false
	}
	return tn, true
}

// dropTable deletes the projection of t, and retires its files.
func (x *colTx) dropTable(t *colTable) {
	x.deletes = append(x.deletes, tablekey.ColumnarPartGroupSpan(t.id), tablekey.ColumnarWatermarkGroupSpan(t.id), tablekey.ColumnarMarkGroupSpan(t.id))
	for _, key := range slices.Sorted(maps.Keys(x.marks)) {
		if x.marks[key].table == t.id {
			delete(x.marks, key)
		}
	}
	for _, p := range slices.SortedFunc(maps.Keys(x.parts), func(a, b *colPart) int { return bytes.Compare(a.hash[:], b.hash[:]) }) {
		if x.parts[p] == t {
			delete(x.parts, p)
		}
	}
	for _, ct := range slices.SortedFunc(maps.Keys(x.wms), func(a, b *colTenant) int { return cmp.Compare(a.enc, b.enc) }) {
		if x.wms[ct] == t {
			delete(x.wms, ct)
		}
	}
	x.retire[t.id] = append(x.retire[t.id], sortedHashes(t.parts)...)
	delete(x.c.tables, t.id)
}

// purgeTenant deletes the rows of the tenant tn of t from the projection.
func (x *colTx) purgeTenant(t *colTable, tn keyspace.Tenant) error {
	enc, err := t.encTenant(tn)
	if err != nil {
		return err
	}
	x.changed[t.id] = true
	// The purge makes each build of a View before it stale, so the writes
	// of the tenant before it need no record.
	for _, ref := range slices.SortedFunc(maps.Keys(t.changed), compareChunkRefs) {
		if ref.enc == enc {
			delete(t.changed, ref)
		}
	}
	span, err := tablekey.ColumnarMarkSpan(t.id, tn.Scope())
	if err != nil {
		return err
	}
	x.deletes = append(x.deletes, span)
	ct := t.tenants[enc]
	if ct == nil {
		for _, key := range slices.Sorted(maps.Keys(x.marks)) {
			if pm := x.marks[key]; pm.table == t.id && pm.enc == enc {
				delete(x.marks, key)
			}
		}
		return nil
	}
	// The marks of the tenant go: each row of the tenant that a file
	// holds is a row that the purge deleted.
	unmark := func(chunkID ids.ChunkID, chunk *bitmap.Chunk) {
		chunk.ForEach(func(off uint16) bool {
			if p := ct.claimOf(tablekey.BitmapRowID(chunkID, off)); p != nil && p.meta.MarkedRows > 0 {
				p.meta.MarkedRows--
				x.parts[p] = t
			}
			return true
		})
	}
	err = x.tables.Scan(span.Start, span.End, func(key, value []byte) error {
		if x.marks[string(key)] != nil {
			return nil
		}
		_, _, chunkID, err := tablekey.DecodeColumnarMarkKey(key, t.typeID)
		if err != nil {
			return err
		}
		_, chunk, err := tablekey.DecodeColumnarMarkValue(value)
		if err != nil {
			return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
		}
		unmark(chunkID, &chunk)
		return nil
	})
	if err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(x.marks)) {
		pm := x.marks[key]
		if pm.table != t.id || pm.enc != enc {
			continue
		}
		_, _, chunkID, err := tablekey.DecodeColumnarMarkKey([]byte(key), t.typeID)
		if err != nil {
			return err
		}
		unmark(chunkID, &pm.chunk)
		delete(x.marks, key)
	}
	upTo := ct.sealed
	for _, r := range slices.Clone(ct.ranges) {
		p := r.part
		if p.meta.GetSingleTenant() {
			x.retire[t.id] = append(x.retire[t.id], p.hash)
			key := tablekey.ColumnarPartKey(t.id, p.hash)
			x.partKeys = append(x.partKeys, key)
			delete(x.parts, p)
			t.dropPart(p)
			x.singleTenant = true
			continue
		}
		if p.meta.GetOldestDeletedAtMicros() == 0 {
			p.meta.OldestDeletedAtMicros = int64(x.at)
			x.noteDirty(p)
		}
		x.parts[p] = t
	}
	ct.sealed = 0
	if len(ct.ranges) == 0 {
		ct.purgedUpTo, ct.purgedAt = 0, 0
	} else {
		ct.purgedUpTo = max(ct.purgedUpTo, upTo)
		if ct.purgedAt == 0 {
			ct.purgedAt = x.at
		}
	}
	x.wms[ct] = t
	return nil
}

// finish adds the changes of the projection to b, after the changes of the
// rows: the range deletions first, and then the keys that the entry sets.
func (x *colTx) finish(b *kv.Batch) error {
	for _, s := range x.deletes {
		b.DeleteRange(s.Start, s.End)
	}
	for _, key := range x.partKeys {
		b.Delete(key)
	}
	for _, key := range slices.Sorted(maps.Keys(x.marks)) {
		pm := x.marks[key]
		if value := tablekey.EncodeColumnarMarkValue(pm.at, pm.chunk); value != nil {
			b.Set([]byte(key), value)
		} else {
			b.Delete([]byte(key))
		}
	}
	for _, p := range slices.SortedFunc(maps.Keys(x.parts), func(a, b *colPart) int { return bytes.Compare(a.hash[:], b.hash[:]) }) {
		t := x.parts[p]
		value, err := marshalDet(p.meta)
		if err != nil {
			return err
		}
		b.Set(tablekey.ColumnarPartKey(t.id, p.hash), value)
	}
	for _, ct := range slices.SortedFunc(maps.Keys(x.wms), func(a, b *colTenant) int { return cmp.Compare(a.enc, b.enc) }) {
		t := x.wms[ct]
		key, err := tablekey.ColumnarWatermarkKey(t.id, ct.tenant)
		if err != nil {
			return err
		}
		value, err := ct.watermarkValue()
		if err != nil {
			return err
		}
		if value == nil {
			b.Delete(key)
			if len(ct.ranges) == 0 {
				delete(t.tenants, ct.enc)
			}
			continue
		}
		b.Set(key, value)
	}
	for _, id := range slices.Sorted(maps.Keys(x.changed)) {
		if t := x.c.tables[id]; t != nil && len(t.tenants) == 0 && len(t.parts) == 0 {
			delete(x.c.tables, id)
		}
	}
	if len(x.changed) > 0 || len(x.retire) > 0 {
		x.c.publishDeleted()
	}
	return nil
}

// rangeDeleted records that the entry at lsn deleted the keys from lower up
// to upper, of any table: a range of rows makes the builds of the Views
// before it stale.
func (c *colState) rangeDeleted(lower, upper []byte, lsn logentry.LSN) {
	if bytes.Compare(lower, keys.TableRow.End()) < 0 && bytes.Compare(keys.TableRow.Tag(), upper) < 0 {
		c.rowsDeletedAt = lsn
	}
}

// changesStore reports whether the entry retires a file.
func (x *colTx) changesStore() bool { return x != nil && len(x.retire) > 0 }

// noteDirty records that p transitioned from clean to marked or from
// non-deleted to deleted within this entry.
func (x *colTx) noteDirty(p *colPart) {
	if x.dirtyParts == nil {
		x.dirtyParts = map[*colPart]struct{}{}
	}
	x.dirtyParts[p] = struct{}{}
}

// recordDirty records the live dirty transitions and retired parts of the
// entry after its batch is written.
func (x *colTx) recordDirty() {
	if x == nil || (len(x.dirtyParts) == 0 && len(x.retire) == 0) {
		return
	}
	for _, id := range slices.Sorted(maps.Keys(x.retire)) {
		for _, h := range x.retire[id] {
			x.c.recordRetired(h)
		}
	}
	for _, p := range slices.SortedFunc(maps.Keys(x.dirtyParts), func(a, b *colPart) int { return bytes.Compare(a.hash[:], b.hash[:]) }) {
		if _, live := x.parts[p]; !live {
			continue
		}
		x.c.recordDirty(p.hash, p.meta.GetOldestDeletedAtMicros() > 0)
	}
}

// recordDirty adds hash to c.pendingDirty, preserving HasDeleted if already set.
func (c *colState) recordDirty(hash [sha256.Size]byte, hasDeleted bool) {
	if c.pendingDirty == nil {
		c.pendingDirty = map[[sha256.Size]byte]bool{}
	}
	c.pendingDirty[hash] = c.pendingDirty[hash] || hasDeleted
}

// recordRetired drops hash from c.pendingDirty and records it in
// c.pendingRetired so callers prune any stale stamp before stamping Dirty.
func (c *colState) recordRetired(hash [sha256.Size]byte) {
	delete(c.pendingDirty, hash)
	if c.pendingRetired == nil {
		c.pendingRetired = map[[sha256.Size]byte]struct{}{}
	}
	c.pendingRetired[hash] = struct{}{}
}

// installRetired retires the files of the entry from the Store, after the
// write of its batch. The caller holds the store lock of the Views, and a
// hold of the files until the batch is durable.
func (x *colTx) installRetired() error {
	c := x.c
	if x.singleTenant {
		testport.Scene(sceneSingleTenantUnlinked)
	}
	var errs []error
	for _, id := range slices.Sorted(maps.Keys(x.retire)) {
		errs = append(errs, c.store.Install(id, nil, x.retire[id]))
	}
	return errors.Join(errs...)
}

// ColumnarStats describes the Columnar Store of a Machine.
type ColumnarStats struct {
	columnar.Stats
	// DeletedDataParts is the number of the files that hold rows that a
	// purge or a truncate deleted.
	DeletedDataParts int
}

// ColumnarDirtyPart identifies a live .cpart file that transitioned from
// clean to marked or from non-deleted to deleted.
type ColumnarDirtyPart struct {
	Hash       [sha256.Size]byte
	HasDeleted bool
}

// ColumnarChanges holds the retired and newly dirty .cpart files drained by
// TakeColumnarChanges. Callers process Retired before Dirty so a same-hash
// rewrite drops its old stamp before stamping the new dirty state.
type ColumnarChanges struct {
	Retired [][sha256.Size]byte
	Dirty   []ColumnarDirtyPart
}

// Empty reports whether c holds no retired or dirty parts.
func (c ColumnarChanges) Empty() bool {
	return len(c.Retired) == 0 && len(c.Dirty) == 0
}

// TakeColumnarChanges drains and returns the .cpart files retired and the
// live .cpart files that transitioned from clean to marked or from
// non-deleted to deleted since the last call, each in increasing hash order.
// The owner calls it under the apply lock after Apply or InstallProjection.
func (m *Machine) TakeColumnarChanges() ColumnarChanges {
	c := m.col
	var out ColumnarChanges
	if len(c.pendingRetired) > 0 {
		out.Retired = slices.SortedFunc(maps.Keys(c.pendingRetired), func(a, b [sha256.Size]byte) int {
			return bytes.Compare(a[:], b[:])
		})
		c.pendingRetired = nil
	}
	if len(c.pendingDirty) > 0 {
		hashes := slices.SortedFunc(maps.Keys(c.pendingDirty), func(a, b [sha256.Size]byte) int {
			return bytes.Compare(a[:], b[:])
		})
		out.Dirty = make([]ColumnarDirtyPart, len(hashes))
		for i, h := range hashes {
			out.Dirty[i] = ColumnarDirtyPart{Hash: h, HasDeleted: c.pendingDirty[h]}
		}
		c.pendingDirty = nil
	}
	return out
}

// ColumnarStats returns the numbers of the Columnar Store of m. It is safe
// for concurrent use, and takes no lock that Apply, an install, or a
// checkpoint holds: each number is one that the Machine had, and the numbers
// can be of two moments next to each other.
func (m *Machine) ColumnarStats() ColumnarStats {
	c := m.col
	s := ColumnarStats{DeletedDataParts: int(c.deletedParts.Load())}
	if store := c.live.Load(); store != nil {
		s.Stats = store.Stats()
	}
	return s
}

// publishDeleted counts the files that hold rows that a purge or a truncate
// deleted, for ColumnarStats.
func (c *colState) publishDeleted() {
	var n int64
	for _, id := range slices.Sorted(maps.Keys(c.tables)) {
		t := c.tables[id]
		for _, h := range sortedHashes(t.parts) {
			if t.parts[h].meta.GetOldestDeletedAtMicros() > 0 {
				n++
			}
		}
	}
	c.deletedParts.Store(n)
}

// ColumnarPart is a live .cpart file of a table, as ColumnarParts gives it.
type ColumnarPart struct {
	TableID ids.ObjectID
	Hash    [sha256.Size]byte
	Meta    *internalv1.ColumnarPartMeta
	// OldestMarkMicros is the earliest time of the first mark of a chunk
	// with a mark of a row of the file, or 0 when no row of the file has a
	// mark.
	OldestMarkMicros ids.EpochMicros
}

// ColumnarParts returns a copy of the live files of each table of m, in
// increasing order of the table and of the hash. The owner calls it, as
// Apply.
func (m *Machine) ColumnarParts() []ColumnarPart {
	c := m.col
	var out []ColumnarPart
	for _, id := range slices.Sorted(maps.Keys(c.tables)) {
		t := c.tables[id]
		for _, h := range sortedHashes(t.parts) {
			p := t.parts[h]
			out = append(out, ColumnarPart{TableID: id, Hash: h, Meta: proto.Clone(p.meta).(*internalv1.ColumnarPartMeta), OldestMarkMicros: p.oldestMark})
		}
	}
	return out
}

// isColumnarKey reports whether key is a key of the projection, which is
// local to the replica.
func isColumnarKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.ColumnarPart.Tag()) || bytes.HasPrefix(key, keys.ColumnarWatermark.Tag()) || bytes.HasPrefix(key, keys.ColumnarMark.Tag())
}

// marshalDet encodes m with one encoding for each value.
func marshalDet(m proto.Message) ([]byte, error) {
	return proto.MarshalOptions{Deterministic: true}.Marshal(m)
}

// liveParts returns the .cpart files that the state of r names.
func liveParts(r kv.Reader) ([]columnar.LivePart, error) {
	var live []columnar.LivePart
	err := r.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), func(key, _ []byte) error {
		id, hash, err := tablekey.DecodeColumnarPartKey(key)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		live = append(live, columnar.LivePart{TableID: id, Hash: hash})
		return nil
	})
	return live, err
}
