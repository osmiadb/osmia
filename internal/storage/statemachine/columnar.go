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
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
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
// watermark, a .cpart file, or a step that seals them. Apply reads and
// writes no more key for a row of any other table. For a row of such a
// table, a put or a delete of a row whose Row ID is at the watermark or
// below it sets the mark of the row in the same batch as the row, and counts
// it in the manifest record of its file. The first mark of a chunk records
// the leader time of the entry. The entries do not take the Row IDs in
// their order: an entry can put a row with a new Row ID at the watermark or
// below it, which no file holds. The put sets the mark of that Row ID too,
// so a reader reads the row from the Table / State layer. No file counts
// that mark, and no rewrite clears it. A put or a delete of a row above the
// watermark, at the Row ID up to which a running seal copies the rows or
// below it, sets no key: the seal keeps the mark in memory, and its install
// sets it with the watermark that covers the row. So no mark names a row
// above the watermark, also when the seal does not install.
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
// # Steps
//
// The owner of the Machine runs the seals and the rewrites, one step at a
// time, from another goroutine. BeginSeal and BeginRewrite register the step
// and take its View in one step with Apply, so each write after the View
// sees the step. The owner chooses the targets of a seal from the View of
// SealView, and BeginSeal fails with ErrStepStale when the View of the step
// is of another catalog version, or comes after a range deletion or an
// install of a snapshot: the targets are then of a state that is gone. A
// step builds its files from its View, and Install then installs them with
// the change of the keys, in one batch and one change of the Store. Install
// fails with ErrStepStale, and installs nothing, when a range deletion of
// the rows of the table, or an install of a snapshot, came after the View.
// A rewrite clears the marks of the rows that it copied from its View,
// except for the rows that a write marked again after the View.
//
// # Files on the disk
//
// A file that a step adds is on the disk before the batch that names it. A
// file that a batch retires stays on the disk until the Table / State layer
// made that batch durable, so that no crash leaves a durable state that
// names a file that is gone. A View holds the files of its state until it
// closes.

// columnarDir is the directory of the Columnar Store in the directory of the
// Machine.
const columnarDir = "columnar"

// ErrStepStale is in the chain of the error of a step of the Columnar Store
// whose table changed after the View of the step: a range deletion of rows
// of the table, or an install of a snapshot. The step installed nothing.
var ErrStepStale = errors.New("the table changed after the view of the step")

// The test ports of the Columnar Store of the State Machine.
const (
	// defectSkipMarkOnWrite writes a row of a sealed Row ID with no mark.
	defectSkipMarkOnWrite = "cpart_skip_mark_on_write"
	// defectUnlinkedWhilePinned lets a View not hold the files of its state.
	defectUnlinkedWhilePinned = "cpart_unlinked_while_pinned"
	// sceneSealed is a seal that installed its files.
	sceneSealed = "cpart_sealed"
	// sceneRewritten is a rewrite that installed its files.
	sceneRewritten = "cpart_rewritten"
	// sceneSingleTenantUnlinked is a range deletion of the rows of a tenant
	// that retired a file with only rows of the tenant.
	sceneSingleTenantUnlinked = "cpart_single_tenant_unlinked"
	// sceneStepWithOpenView is a step that installed while a View was open.
	sceneStepWithOpenView = "cpart_step_with_open_view"
)

// colState is the Columnar Store of a Machine, and the projection of each
// table that has one.
type colState struct {
	// mu guards the fields below, and orders Apply, the begins and the
	// installs of the steps, and the take of a snapshot.
	mu    sync.Mutex
	store *columnar.Store
	// gen counts the installs of snapshots. A step of an earlier gen is
	// stale.
	gen uint64
	// epochs gives each change of a table that makes a step stale a new
	// epoch.
	epochs uint64
	// rangeDels counts the range deletions that Apply applied, of every
	// table, with a projection or not.
	rangeDels uint64
	tables    map[uint64]*colTable
	// steps holds the step that runs for each table.
	steps map[uint64]*ColumnarStep

	// pendMu guards pending.
	pendMu sync.Mutex
	// pending holds the files that batches retired, until the Table / State
	// layer made the batches durable.
	pending []pendingRetire
}

// pendingRetire holds the files of the Store from before the batch with the
// number batch retired some of them.
type pendingRetire struct {
	batch uint64
	hold  colpart.Snapshot
}

// colTable is the projection of one table.
type colTable struct {
	id     uint64
	typeID uint64
	epoch  uint64
	// prefix is the bytes of each key of a row of the table before its
	// tenant part.
	prefix  []byte
	tenants map[string]*colTenant
	parts   map[[sha256.Size]byte]*colPart
}

// colTenant is the projection of the rows of one tenant of a table, by the
// tenant part of the keys of its rows.
type colTenant struct {
	tenant     keyspace.Tenant
	enc        string
	sealed     uint64
	purgedUpTo uint64
	purgedAt   int64
	// ranges holds the Row IDs of the rows of the tenant in each file, in
	// increasing order. The ranges of two files do not overlap.
	ranges []colRange
}

// colRange is the lowest and the highest Row ID of the rows of a tenant in
// one file.
type colRange struct {
	min, max uint64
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
	oldestMark int64
}

// load opens the Columnar Store in the directory dir, with the files that
// the state of tables names, and loads the projection of each table. The
// caller holds mu, or no other goroutine has c yet.
func (c *colState) load(m *Machine, tables *kv.EngineStore, dir string) error {
	c.tables, c.steps = map[uint64]*colTable{}, map[uint64]*ColumnarStep{}
	descs := map[uint64]*internalv1.TableDescriptor{}
	table := func(id uint64) (*colTable, error) {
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
		t := c.newTable(id, d.GetTenantTypeId())
		c.tables[id] = t
		return t, nil
	}
	var live []columnar.LivePart
	err := tables.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), func(key, value []byte) error {
		id, hash, err := keyspace.DecodeColumnarPartKey(key)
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
			_, id, _ := keyspace.GroupID(key)
			t, err := table(id)
			if err != nil {
				return err
			}
			_, tn, err := keyspace.DecodeColumnarWatermarkKey(key, t.typeID)
			if err != nil {
				return err
			}
			wm := &internalv1.ColumnarWatermark{}
			if err := proto.Unmarshal(value, wm); err != nil {
				return fmt.Errorf("decode the columnar_watermark key of the table %d: %w", id, err)
			}
			ct, err := t.tenant(tn)
			if err != nil {
				return err
			}
			ct.sealed, ct.purgedUpTo, ct.purgedAt = wm.GetSealedRowId(), wm.GetPurgedUpToRowId(), wm.GetPurgedAtMicros()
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
	snap := c.store.Snapshot()
	defer snap.Close()
	for _, id := range slices.Sorted(maps.Keys(c.tables)) {
		t := c.tables[id]
		if err := t.addRanges(snap, sortedHashes(t.parts)); err != nil {
			return errors.Join(diskerr.Corrupted(err), c.store.Close())
		}
	}
	err = tables.Scan(keys.ColumnarMark.Tag(), keys.ColumnarMark.End(), func(key, value []byte) error {
		_, id, _ := keyspace.GroupID(key)
		t := c.tables[id]
		if t == nil {
			return fmt.Errorf("the columnar_mark key %x is of the table %d, which has no projection", key, id)
		}
		_, tn, chunkID, err := keyspace.DecodeColumnarMarkKey(key, t.typeID)
		if err != nil {
			return err
		}
		at, chunk, err := keyspace.DecodeColumnarMarkValue(value)
		if err != nil {
			return err
		}
		ct, err := t.tenant(tn)
		if err != nil {
			return err
		}
		// A file with no counted mark has no oldest mark: a mark of a row
		// that no file holds can be in its range, and no rewrite clears it.
		chunk.ForEach(func(off uint16) bool {
			if p := ct.partOf(keyspace.BitmapRowID(chunkID, off)); p != nil && p.meta.GetMarkedRows() > 0 && (p.oldestMark == 0 || at < p.oldestMark) {
				p.oldestMark = at
			}
			return true
		})
		return nil
	})
	if err != nil {
		return errors.Join(diskerr.Corrupted(fmt.Errorf("load the marks of the projection of the tables: %w", err)), c.store.Close())
	}
	return nil
}

// sortedHashes returns the hashes of parts in increasing order.
func sortedHashes(parts map[[sha256.Size]byte]*colPart) [][sha256.Size]byte {
	return slices.SortedFunc(maps.Keys(parts), func(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) })
}

// readTableDescriptor reads the definition of the table id in r.
func readTableDescriptor(r kv.Reader, id uint64) (*internalv1.TableDescriptor, error) {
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

// newTable returns the projection of the table id with no tenant, file, or
// step, with a new epoch. The caller holds mu.
func (c *colState) newTable(id, typeID uint64) *colTable {
	c.epochs++
	return &colTable{
		id: id, typeID: typeID, epoch: c.epochs,
		prefix:  keyspace.TableRowGroupSpan(id).Start,
		tenants: map[string]*colTenant{}, parts: map[[sha256.Size]byte]*colPart{},
	}
}

// encTenant returns the tenant part of the keys of the rows of t for tn.
func (t *colTable) encTenant(tn keyspace.Tenant) (string, error) {
	prefix, err := keyspace.TableRowPrefix(t.id, tn)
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
	_, tn, rest, err := keyspace.DecodeTableRowPrefix(key, t.typeID)
	if err != nil {
		return keyspace.Tenant{}, "", err
	}
	return tn, string(key[len(t.prefix) : len(key)-len(rest)]), nil
}

// addRanges adds the ranges of the rows of each tenant of the files hashes
// of t, as snap holds them.
func (t *colTable) addRanges(snap colpart.Snapshot, hashes [][sha256.Size]byte) error {
	views := map[[sha256.Size]byte]colpart.PartView{}
	for _, v := range snap.TableProjection(t.id).Parts() {
		views[v.Hash()] = v
	}
	slices.SortFunc(hashes, func(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) })
	for _, h := range hashes {
		p, v := t.parts[h], views[h]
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
				_, tn, _, err := keyspace.DecodeTableRowPrefix(append(slices.Clip(t.prefix), enc...), t.typeID)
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

// partOf returns the file that holds the row rowID of the tenant, or nil.
func (ct *colTenant) partOf(rowID uint64) *colPart {
	i, _ := slices.BinarySearchFunc(ct.ranges, rowID, func(r colRange, id uint64) int {
		switch {
		case r.max < id:
			return -1
		case r.min > id:
			return 1
		}
		return 0
	})
	if i < len(ct.ranges) && ct.ranges[i].min <= rowID && rowID <= ct.ranges[i].max {
		return ct.ranges[i].part
	}
	return nil
}

// maxWatermark returns the highest Row ID of the tenant enc of t whose rows
// a file holds, or a running seal copies. The caller holds mu.
func (c *colState) maxWatermark(t *colTable, enc string) uint64 {
	var wm uint64
	if ct := t.tenants[enc]; ct != nil {
		wm = ct.sealed
	}
	if s := c.steps[t.id]; s != nil && s.seal {
		wm = max(wm, s.targets[enc])
	}
	return wm
}

// watermarkValue returns the value of the watermark of ct, or nil when the
// tenant has no sealed row and no purged row, so the key goes.
func (ct *colTenant) watermarkValue() ([]byte, error) {
	if ct.sealed == 0 && ct.purgedUpTo == 0 {
		return nil, nil
	}
	return marshalDet(&internalv1.ColumnarWatermark{SealedRowId: ct.sealed, PurgedUpToRowId: ct.purgedUpTo, PurgedAtMicros: ct.purgedAt})
}

// rowIDOf returns the Row ID of the value of a row, or 0 when the value
// has none.
func rowIDOf(value []byte) uint64 {
	if len(value) == 0 || value[0] != 0 {
		return 0
	}
	id, n := binary.Uvarint(value[1:])
	if n <= 0 {
		return 0
	}
	return id
}

// colTx collects the changes of the projection of one entry, in the order
// of its mutations, and writes them after them in its batch.
type colTx struct {
	c      *colState
	tables kv.Reader
	at     int64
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
	retire map[uint64][][sha256.Size]byte
	// singleTenant is true when the entry retired a file of one tenant.
	singleTenant bool
}

// pendingMark is a chunk of marks that the entry changes.
type pendingMark struct {
	table uint64
	enc   string
	at    int64
	chunk bitmap.Chunk
}

// beginTx returns the changes of the projection of an entry with the
// leader time at, in microseconds since the Unix epoch, or nil when no
// table has a projection. The caller holds mu.
func (c *colState) beginTx(r kv.Reader, at int64) *colTx {
	if len(c.tables) == 0 {
		return nil
	}
	return &colTx{c: c, tables: r, at: at, marks: map[string]*pendingMark{}, parts: map[*colPart]*colTable{}, wms: map[*colTenant]*colTable{}, retire: map[uint64][][sha256.Size]byte{}}
}

// write records the put of the value value, or the delete when value is
// nil, of the key of a row: it marks the row of the state before the entry
// when its Row ID is sealed, and the row of value when its Row ID is another
// one that is sealed.
func (x *colTx) write(key, value []byte) error {
	kind, id, ok := keyspace.GroupID(key)
	if !ok || kind != keys.TableRow {
		return nil
	}
	t := x.c.tables[id]
	if t == nil {
		return nil
	}
	for _, r := range x.ranges {
		if bytes.Compare(r[0], key) <= 0 && bytes.Compare(key, r[1]) < 0 {
			return nil
		}
	}
	tn, enc, err := t.rowTenant(key)
	if err != nil {
		return fmt.Errorf("mark the row of the key %x: %w", key, err)
	}
	wm := x.c.maxWatermark(t, enc)
	if wm == 0 {
		return nil
	}
	old, found, err := x.tables.Get(key)
	if err != nil {
		return err
	}
	var oldID uint64
	if found {
		oldID = rowIDOf(old)
	}
	if oldID != 0 && oldID <= wm {
		if err := x.markRow(t, tn, enc, oldID, true); err != nil {
			return err
		}
	}
	// The entries do not take the Row IDs in their order: a new row can
	// come with a Row ID that a seal covers already, and no file holds it.
	if newID := rowIDOf(value); newID != 0 && newID != oldID && newID <= wm {
		return x.markRow(t, tn, enc, newID, false)
	}
	return nil
}

// markRow marks the row rowID of the tenant tn of t, whose part is enc.
// inFile is false for a row that no file holds: no file counts its mark. A
// row that is marked already keeps its mark as it is, so a later write of a
// row that no file holds counts in no file either.
func (x *colTx) markRow(t *colTable, tn keyspace.Tenant, enc string, rowID uint64, inFile bool) error {
	s := x.c.steps[t.id]
	if s != nil && !s.seal && inFile {
		s.dirtied(enc, rowID, x.at)
	}
	if testport.Enabled && testport.Defect(defectSkipMarkOnWrite) {
		return nil
	}
	if s != nil && s.seal {
		if ct := t.tenants[enc]; ct == nil || rowID > ct.sealed {
			s.deferMark(enc, rowID, x.at, inFile)
			return nil
		}
	}
	return x.mark(t, tn, enc, rowID, inFile)
}

// mark sets the mark of the row rowID of the tenant tn of t, and counts it
// in the file that holds the row when inFile is true.
func (x *colTx) mark(t *colTable, tn keyspace.Tenant, enc string, rowID uint64, inFile bool) error {
	chunkID := keyspace.BitmapChunkID(rowID)
	key, err := keyspace.ColumnarMarkKey(t.id, tn, chunkID)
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
			if pm.at, pm.chunk, err = keyspace.DecodeColumnarMarkValue(value); err != nil {
				return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
			}
		}
		x.marks[string(key)] = pm
	}
	off := keyspace.BitmapChunkOffset(rowID)
	if pm.chunk.Contains(off) {
		return nil
	}
	pm.chunk.Set(off)
	if !inFile {
		return nil
	}
	if ct := t.tenants[enc]; ct != nil {
		if p := ct.partOf(rowID); p != nil {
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
		rows := keyspace.TableRowGroupSpan(id)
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
	_, tn, rest, err := keyspace.DecodeTableRowPrefix(lower, t.typeID)
	if err != nil || len(rest) != 0 || !tn.HasTenant() {
		return keyspace.Tenant{}, false
	}
	span, err := keyspace.TableRowSpan(t.id, tn.Scope())
	if err != nil || !bytes.Equal(span.Start, lower) || !bytes.Equal(span.End, upper) {
		return keyspace.Tenant{}, false
	}
	return tn, true
}

// dropTable deletes the projection of t, and retires its files.
func (x *colTx) dropTable(t *colTable) {
	x.deletes = append(x.deletes, keyspace.ColumnarPartGroupSpan(t.id), keyspace.ColumnarWatermarkGroupSpan(t.id), keyspace.ColumnarMarkGroupSpan(t.id))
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
	t.epoch = 0
}

// purgeTenant deletes the rows of the tenant tn of t from the projection.
func (x *colTx) purgeTenant(t *colTable, tn keyspace.Tenant) error {
	enc, err := t.encTenant(tn)
	if err != nil {
		return err
	}
	x.c.epochs++
	t.epoch = x.c.epochs
	span, err := keyspace.ColumnarMarkSpan(t.id, tn.Scope())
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
	unmark := func(chunkID uint64, chunk *bitmap.Chunk) {
		chunk.ForEach(func(off uint16) bool {
			if p := ct.partOf(keyspace.BitmapRowID(chunkID, off)); p != nil && p.meta.MarkedRows > 0 {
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
		_, _, chunkID, err := keyspace.DecodeColumnarMarkKey(key, t.typeID)
		if err != nil {
			return err
		}
		_, chunk, err := keyspace.DecodeColumnarMarkValue(value)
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
		_, _, chunkID, err := keyspace.DecodeColumnarMarkKey([]byte(key), t.typeID)
		if err != nil {
			return err
		}
		unmark(chunkID, &pm.chunk)
		delete(x.marks, key)
	}
	upTo := x.c.maxWatermark(t, enc)
	for _, r := range slices.Clone(ct.ranges) {
		p := r.part
		if p.meta.GetSingleTenant() {
			x.retire[t.id] = append(x.retire[t.id], p.hash)
			key := keyspace.ColumnarPartKey(t.id, p.hash)
			x.partKeys = append(x.partKeys, key)
			delete(x.parts, p)
			t.dropPart(p)
			x.singleTenant = true
			continue
		}
		if p.meta.GetOldestDeletedAtMicros() == 0 {
			p.meta.OldestDeletedAtMicros = x.at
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
		if value := keyspace.EncodeColumnarMarkValue(pm.at, pm.chunk); value != nil {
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
		b.Set(keyspace.ColumnarPartKey(t.id, p.hash), value)
	}
	for _, ct := range slices.SortedFunc(maps.Keys(x.wms), func(a, b *colTenant) int { return cmp.Compare(a.enc, b.enc) }) {
		t := x.wms[ct]
		key, err := keyspace.ColumnarWatermarkKey(t.id, ct.tenant)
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
	if len(x.wms) > 0 || len(x.retire) > 0 {
		for _, id := range slices.Sorted(maps.Keys(x.c.tables)) {
			if t := x.c.tables[id]; len(t.tenants) == 0 && len(t.parts) == 0 && x.c.steps[id] == nil {
				delete(x.c.tables, id)
			}
		}
	}
	return nil
}

// changesStore reports whether the entry retires a file.
func (x *colTx) changesStore() bool { return x != nil && len(x.retire) > 0 }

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

// hold keeps on the disk each file of the Store until the Table / State
// layer made the batch with the number batch durable. The caller holds mu.
func (c *colState) hold(batch uint64) {
	c.pendMu.Lock()
	defer c.pendMu.Unlock()
	c.pending = append(c.pending, pendingRetire{batch: batch, hold: c.store.Snapshot()})
}

// release lets go of the files that the batches up to durable retired.
func (c *colState) release(durable uint64) {
	c.pendMu.Lock()
	var done []pendingRetire
	c.pending = slices.DeleteFunc(c.pending, func(p pendingRetire) bool {
		if p.batch <= durable {
			done = append(done, p)
			return true
		}
		return false
	})
	c.pendMu.Unlock()
	for _, p := range done {
		p.hold.Close()
	}
}

// drop forgets the files that the batches retired, without a release: the
// Store closes, or an install replaces it.
func (c *colState) drop() {
	c.pendMu.Lock()
	defer c.pendMu.Unlock()
	c.pending = nil
}

// ColumnarStats describes the Columnar Store of a Machine.
type ColumnarStats struct {
	columnar.Stats
	// DeletedDataParts is the number of the files that hold rows that a
	// purge or a truncate deleted, and DeletedDataOldestMicros the earliest
	// time of such a deletion, in microseconds since the Unix epoch, or 0.
	DeletedDataParts        int
	DeletedDataOldestMicros int64
}

// ColumnarStats returns the numbers of the Columnar Store of m.
func (m *Machine) ColumnarStats() ColumnarStats {
	c := m.col
	c.mu.Lock()
	defer c.mu.Unlock()
	s := ColumnarStats{Stats: c.store.Stats()}
	for _, id := range slices.Sorted(maps.Keys(c.tables)) {
		t := c.tables[id]
		for _, h := range sortedHashes(t.parts) {
			p := t.parts[h]
			if at := p.meta.GetOldestDeletedAtMicros(); at > 0 {
				s.DeletedDataParts++
				if s.DeletedDataOldestMicros == 0 || at < s.DeletedDataOldestMicros {
					s.DeletedDataOldestMicros = at
				}
			}
		}
	}
	return s
}

// ColumnarPart is a live .cpart file of a table, as RewriteCandidates gives
// it.
type ColumnarPart struct {
	TableID uint64
	Hash    [sha256.Size]byte
	Meta    *internalv1.ColumnarPartMeta
	// OldestMarkMicros is the earliest time of the first mark of a chunk
	// with a mark of a row of the file, or 0 when no row of the file has a
	// mark.
	OldestMarkMicros int64
}

// ColumnarParts returns a copy of the live files of each table of m, in
// increasing order of the table and of the hash.
func (m *Machine) ColumnarParts() []ColumnarPart {
	c := m.col
	c.mu.Lock()
	defer c.mu.Unlock()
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

// SealTarget is the highest Row ID of the rows of one tenant that a seal
// copies.
type SealTarget struct {
	Tenant keyspace.Tenant
	RowID  uint64
}

// ColumnarStep is a seal or a rewrite of the files of one table. The
// goroutine that began it builds its files from its View, and then installs
// them or aborts it.
type ColumnarStep struct {
	c     *colState
	m     *Machine
	table uint64
	gen   uint64
	epoch uint64
	seal  bool
	view  *View
	// targets holds the target of a seal for each tenant part, and tenants
	// the tenant of each.
	targets map[string]uint64
	tenants map[string]keyspace.Tenant
	// deferred holds, for each tenant part and each chunk, the marks of the
	// rows above the watermark that a write changed after the View of a
	// seal, which its install sets.
	deferred map[string]map[uint64]*deferredChunk
	// old is the file that a rewrite replaces, dirty the rows of each
	// tenant part that a write marked after the View, and dirtyAt the
	// earliest leader time of such a write.
	old     [sha256.Size]byte
	dirty   map[string]*bitmap.RoaringBitmap
	dirtyAt int64
	done    bool
}

// deferredChunk is a chunk of marks that a seal sets when it installs, and
// the leader time of its first mark. uncounted holds the marks of the rows
// that no file holds.
type deferredChunk struct {
	at        int64
	chunk     bitmap.Chunk
	uncounted bitmap.Chunk
}

// View returns the View of the step. Install and Abort close it.
func (s *ColumnarStep) View() *View { return s.view }

// Table returns the ID of the table of the step.
func (s *ColumnarStep) Table() uint64 { return s.table }

// dirtied records that a write marked the row rowID of the tenant part enc
// at the leader time at. The caller holds mu.
func (s *ColumnarStep) dirtied(enc string, rowID uint64, at int64) {
	b := s.dirty[enc]
	if b == nil {
		b = bitmap.NewRoaring()
		s.dirty[enc] = b
	}
	b.Add(rowID)
	if s.dirtyAt == 0 || at < s.dirtyAt {
		s.dirtyAt = at
	}
}

// deferMark records that a write changed the row rowID of the tenant part
// enc above its watermark at the leader time at, after the View of the
// seal s. inFile is false for a row that no file holds. The caller holds
// mu.
func (s *ColumnarStep) deferMark(enc string, rowID uint64, at int64, inFile bool) {
	chunks := s.deferred[enc]
	if chunks == nil {
		chunks = map[uint64]*deferredChunk{}
		s.deferred[enc] = chunks
	}
	id := keyspace.BitmapChunkID(rowID)
	dc := chunks[id]
	if dc == nil {
		dc = &deferredChunk{at: at}
		chunks[id] = dc
	}
	off := keyspace.BitmapChunkOffset(rowID)
	if dc.chunk.Contains(off) {
		return
	}
	dc.chunk.Set(off)
	if !inFile {
		dc.uncounted.Set(off)
	}
}

// SealBasis is the state from which the owner of a Machine chose the
// targets of a seal.
type SealBasis struct {
	gen, rangeDels uint64
	catalog        logentry.LSN
}

// SealView returns a View of the state, as Views.View does, and the basis
// of a seal whose targets the caller chooses from the View.
func (m *Machine) SealView() (*View, SealBasis, error) {
	c := m.col
	c.mu.Lock()
	basis := SealBasis{gen: c.gen, rangeDels: c.rangeDels}
	c.mu.Unlock()
	// The View is at the state of basis or after it: Apply counts a range
	// deletion under mu before it publishes its LSN.
	v, err := m.views.View()
	if err != nil {
		return nil, SealBasis{}, err
	}
	basis.catalog = v.CatalogVersion()
	return v, basis, nil
}

// BeginSeal begins a seal of the table tableID, whose rows have the tenant
// type typeID, or 0 for a table with no tenant column: the step copies, for
// each target, the rows of its tenant from the watermark of the tenant up to
// the Row ID of the target. A write of such a row after the View of the
// step marks the row. The caller chose the targets from the View of
// SealView that gave basis. BeginSeal fails with ErrStepStale when the View
// of the step is of another catalog version than that View, or when a range
// deletion or an install of a snapshot came after that View: the definition
// of the table, its rows, or its Row IDs can then differ from what the
// caller read. It fails with ErrStepStale also when a target is a tenant
// whose purged rows a file holds, as such a range deletion leaves.
func (m *Machine) BeginSeal(basis SealBasis, tableID, typeID uint64, targets []SealTarget) (*ColumnarStep, error) {
	c := m.col
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.steps[tableID] != nil {
		return nil, fmt.Errorf("begin a seal of the table %d: a step of the table runs", tableID)
	}
	view, err := m.views.stepView()
	if err != nil {
		return nil, fmt.Errorf("begin a seal of the table %d: %w", tableID, err)
	}
	s, err := c.newSeal(m, basis, view, tableID, typeID, targets)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("begin a seal of the table %d: %w", tableID, err), view.Close())
	}
	return s, nil
}

// newSeal registers the seal of BeginSeal with its View view. The caller
// holds mu.
func (c *colState) newSeal(m *Machine, basis SealBasis, view *View, tableID, typeID uint64, targets []SealTarget) (*ColumnarStep, error) {
	if c.gen != basis.gen || c.rangeDels != basis.rangeDels || view.CatalogVersion() != basis.catalog {
		return nil, ErrStepStale
	}
	t := c.tables[tableID]
	added := t == nil
	if added {
		t = c.newTable(tableID, typeID)
	}
	s := &ColumnarStep{c: c, m: m, table: tableID, gen: c.gen, epoch: t.epoch, seal: true, view: view, targets: map[string]uint64{}, tenants: map[string]keyspace.Tenant{}, deferred: map[string]map[uint64]*deferredChunk{}}
	for _, tg := range targets {
		enc, err := t.encTenant(tg.Tenant)
		if err != nil {
			return nil, err
		}
		if ct := t.tenants[enc]; ct != nil && ct.purgedUpTo > 0 {
			// A reader skips the copies of the rows of the tenant up to
			// purged_up_to_row_id until the rewrites removed them.
			return nil, fmt.Errorf("a file holds rows that a purge of the tenant deleted: %w", ErrStepStale)
		}
		s.targets[enc], s.tenants[enc] = tg.RowID, tg.Tenant
	}
	if added {
		c.tables[tableID] = t
	}
	c.steps[tableID] = s
	return s, nil
}

// BeginRewrite begins a rewrite of the file hash of the table tableID.
func (m *Machine) BeginRewrite(tableID uint64, hash [sha256.Size]byte) (*ColumnarStep, error) {
	c := m.col
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.steps[tableID] != nil {
		return nil, fmt.Errorf("begin a rewrite of the table %d: a step of the table runs", tableID)
	}
	t := c.tables[tableID]
	if t == nil || t.parts[hash] == nil {
		return nil, fmt.Errorf("begin a rewrite of the file %x of the table %d: %w", hash, tableID, ErrStepStale)
	}
	view, err := m.views.stepView()
	if err != nil {
		return nil, fmt.Errorf("begin a rewrite of the table %d: %w", tableID, err)
	}
	s := &ColumnarStep{c: c, m: m, table: tableID, gen: c.gen, epoch: t.epoch, old: hash, view: view, dirty: map[string]*bitmap.RoaringBitmap{}}
	c.steps[tableID] = s
	return s, nil
}

// staleLocked reports whether the table of s changed after its View. The
// caller holds mu.
func (s *ColumnarStep) staleLocked() bool {
	t := s.c.tables[s.table]
	return s.c.gen != s.gen || t == nil || t.epoch != s.epoch || (!s.seal && t.parts[s.old] == nil)
}

// Stale reports whether the table of s changed after its View, so that
// Install would fail with ErrStepStale.
func (s *ColumnarStep) Stale() bool {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	return s.staleLocked()
}

// Seal writes the rows that next gives into new files, as
// columnar.Store.BuildSeal does.
func (s *ColumnarStep) Seal(cols []columnar.Column, next func(r *columnar.Row) (bool, error)) ([]columnar.PartInfo, error) {
	parts, err := s.c.store.BuildSeal(s.table, cols, next)
	return parts, s.buildErr(err)
}

// Rewrite writes the rows of the file of the step that keep keeps into new
// files, as columnar.Store.BuildRewrite does.
func (s *ColumnarStep) Rewrite(cols []columnar.Column, keep func(r *columnar.Row, present []bool) (bool, error)) ([]columnar.PartInfo, error) {
	parts, err := s.c.store.BuildRewrite(s.table, cols, [][sha256.Size]byte{s.old}, keep)
	return parts, s.buildErr(err)
}

// buildErr returns the error err of a build, with ErrStepStale when the
// table changed meanwhile.
func (s *ColumnarStep) buildErr(err error) error {
	if err != nil && s.Stale() {
		return fmt.Errorf("build the files of the table %d: %w: %w", s.table, ErrStepStale, err)
	}
	return err
}

// end ends the step: it closes its View, and removes the step. The caller
// holds mu.
func (s *ColumnarStep) end() error {
	if s.done {
		return nil
	}
	s.done = true
	if s.c.steps[s.table] == s {
		delete(s.c.steps, s.table)
	}
	return s.view.Close()
}

// forgetEmpty removes the table of s from the tables with a projection when
// it has no watermark and no file. The caller holds mu.
func (s *ColumnarStep) forgetEmpty() {
	if t := s.c.tables[s.table]; t != nil && s.c.gen == s.gen && len(t.tenants) == 0 && len(t.parts) == 0 && s.c.steps[s.table] == nil {
		delete(s.c.tables, s.table)
	}
}

// Abort ends the step, and drops the files parts that it built.
func (s *ColumnarStep) Abort(parts []columnar.PartInfo) error {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	defer s.forgetEmpty()
	err := s.end()
	if len(parts) > 0 && s.c.gen == s.gen {
		err = errors.Join(err, s.c.store.Discard(hashesOf(parts)))
	}
	return err
}

// hashesOf returns the hashes of parts.
func hashesOf(parts []columnar.PartInfo) [][sha256.Size]byte {
	out := make([][sha256.Size]byte, len(parts))
	for i, p := range parts {
		out[i] = p.Hash
	}
	return out
}

// Install installs the files parts that s built, and ends s. For a
// rewrite, copied holds, for each tenant part, the rows of the file that
// the View of s marked: the rewrite read them from the View, and clears
// their marks, unless a write marked them again after the View. It fails
// with ErrStepStale, and drops the files, when the table changed after the
// View.
func (s *ColumnarStep) Install(parts []columnar.PartInfo, copied map[string]*bitmap.RoaringBitmap) error {
	c, m := s.c, s.m
	c.mu.Lock()
	defer c.mu.Unlock()
	defer s.forgetEmpty()
	stale := s.staleLocked()
	if err := s.end(); err != nil {
		return errors.Join(err, s.discard(parts))
	}
	if stale {
		return errors.Join(fmt.Errorf("install the files of the table %d: %w", s.table, ErrStepStale), s.discard(parts))
	}
	if m.failure() != nil {
		return errors.Join(m.stopped(), s.discard(parts))
	}
	t := c.tables[s.table]
	infos := map[[sha256.Size]byte]columnar.PartInfo{}
	for _, p := range parts {
		infos[p.Hash] = p
	}
	add := hashesOf(parts)
	var retire [][sha256.Size]byte
	same := false
	if !s.seal {
		retire = [][sha256.Size]byte{s.old}
		if i := slices.Index(add, s.old); i >= 0 {
			// The rewrite wrote the bytes of the old file again: the
			// file stays, and only its keys change.
			if err := c.store.Discard([][sha256.Size]byte{s.old}); err != nil {
				return err
			}
			add, retire, same = slices.Delete(add, i, i+1), nil, true
		}
	}
	m.views.storeMu.Lock()
	defer m.views.storeMu.Unlock()
	if len(retire) > 0 {
		written, _ := m.tables.Batches()
		c.hold(written + 1)
		if m.views.openViews() {
			testport.Scene(sceneStepWithOpenView)
		}
	}
	if err := c.store.Install(s.table, add, retire); err != nil {
		m.fail(fmt.Errorf("install the files of the table %d: %w", s.table, err))
		return err
	}
	var b kv.Batch
	err := s.changes(t, add, same, infos, copied, &b)
	if err == nil {
		err = m.tables.Write(&b)
	}
	if err != nil {
		m.fail(fmt.Errorf("install the files of the table %d: %w", s.table, err))
		return err
	}
	if s.seal {
		testport.Scene(sceneSealed)
	} else {
		testport.Scene(sceneRewritten)
	}
	return nil
}

// discard drops the files parts of the step, unless an install of a
// snapshot replaced the Store.
func (s *ColumnarStep) discard(parts []columnar.PartInfo) error {
	if len(parts) == 0 || s.c.gen != s.gen {
		return nil
	}
	return s.c.store.Discard(hashesOf(parts))
}

// changes writes to b the keys of the projection of t after the install of
// the files add, and changes the projection in memory. same is true for a
// rewrite that wrote the bytes of its old file again. The caller holds mu.
func (s *ColumnarStep) changes(t *colTable, add [][sha256.Size]byte, same bool, infos map[[sha256.Size]byte]columnar.PartInfo, copied map[string]*bitmap.RoaringBitmap, b *kv.Batch) error {
	fresh := slices.Clone(add)
	if !s.seal {
		old := t.parts[s.old]
		t.dropPart(old)
		if same {
			meta := proto.Clone(old.meta).(*internalv1.ColumnarPartMeta)
			meta.MarkedRows, meta.OldestDeletedAtMicros = 0, 0
			t.parts[s.old] = &colPart{hash: s.old, meta: meta}
			fresh = append(fresh, s.old)
		} else {
			b.Delete(keyspace.ColumnarPartKey(t.id, s.old))
		}
	}
	for _, h := range add {
		in := infos[h]
		t.parts[h] = &colPart{hash: h, meta: &internalv1.ColumnarPartMeta{
			SizeBytes: in.SizeBytes, RowCount: in.RowCount,
			MinTableTenant: slices.Clone(in.MinTenant), MaxTableTenant: slices.Clone(in.MaxTenant),
			SingleTenant: in.SingleTenant, MinRowId: in.MinRowID, MaxRowId: in.MaxRowID, RowGroupCount: in.RowGroups,
		}}
	}
	snap := s.c.store.Snapshot()
	err := t.addRanges(snap, fresh)
	snap.Close()
	if err != nil {
		return err
	}
	if s.seal {
		err = s.sealMarks(t, fresh, b)
	} else {
		err = s.rewriteMarks(t, fresh, copied, b)
	}
	if err != nil {
		return err
	}
	for _, h := range fresh {
		value, err := marshalDet(t.parts[h].meta)
		if err != nil {
			return err
		}
		b.Set(keyspace.ColumnarPartKey(t.id, h), value)
	}
	if s.seal {
		for _, enc := range slices.Sorted(maps.Keys(s.targets)) {
			ct, err := t.tenant(s.tenants[enc])
			if err != nil {
				return err
			}
			if s.targets[enc] <= ct.sealed {
				continue
			}
			ct.sealed = s.targets[enc]
			if err := writeWatermark(t, ct, b); err != nil {
				return err
			}
		}
		return nil
	}
	for _, enc := range slices.Sorted(maps.Keys(t.tenants)) {
		ct := t.tenants[enc]
		if ct.purgedUpTo > 0 && !slices.ContainsFunc(ct.ranges, func(r colRange) bool { return r.min <= ct.purgedUpTo }) {
			ct.purgedUpTo, ct.purgedAt = 0, 0
			if err := writeWatermark(t, ct, b); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeWatermark writes the watermark of ct to b, and removes ct from t when
// it has no watermark and no file.
func writeWatermark(t *colTable, ct *colTenant, b *kv.Batch) error {
	key, err := keyspace.ColumnarWatermarkKey(t.id, ct.tenant)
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
		return nil
	}
	b.Set(key, value)
	return nil
}

// sealMarks sets the marks that the seal s kept for the writes after its
// View, and counts in the new files fresh of the seal the marked rows. The
// caller holds mu.
func (s *ColumnarStep) sealMarks(t *colTable, fresh [][sha256.Size]byte, b *kv.Batch) error {
	isFresh := map[*colPart]bool{}
	for _, h := range fresh {
		isFresh[t.parts[h]] = true
	}
	for _, enc := range slices.Sorted(maps.Keys(s.targets)) {
		tn, ct, deferred := s.tenants[enc], t.tenants[enc], s.deferred[enc]
		// count counts the marks of chunk in the new files, except for the
		// marks of uncounted, whose rows no file holds.
		count := func(chunkID uint64, at int64, chunk, uncounted *bitmap.Chunk) {
			if ct == nil {
				return
			}
			chunk.ForEach(func(off uint16) bool {
				if uncounted != nil && uncounted.Contains(off) {
					return true
				}
				p := ct.partOf(keyspace.BitmapRowID(chunkID, off))
				if !isFresh[p] {
					return true
				}
				p.meta.MarkedRows++
				if p.oldestMark == 0 || at < p.oldestMark {
					p.oldestMark = at
				}
				return true
			})
		}
		span, err := keyspace.ColumnarMarkSpan(t.id, tn.Scope())
		if err != nil {
			return err
		}
		merged := map[uint64]bool{}
		err = s.m.tables.Scan(span.Start, span.End, func(key, value []byte) error {
			_, _, chunkID, err := keyspace.DecodeColumnarMarkKey(key, t.typeID)
			if err != nil {
				return err
			}
			at, chunk, err := keyspace.DecodeColumnarMarkValue(value)
			if err != nil {
				return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
			}
			var uncounted *bitmap.Chunk
			if dc := deferred[chunkID]; dc != nil {
				merged[chunkID] = true
				dc.chunk.ForEach(func(off uint16) bool {
					chunk.Set(off)
					return true
				})
				at = min(at, dc.at)
				b.Set(slices.Clone(key), keyspace.EncodeColumnarMarkValue(at, chunk))
				uncounted = &dc.uncounted
			}
			count(chunkID, at, &chunk, uncounted)
			return nil
		})
		if err != nil {
			return err
		}
		for _, chunkID := range slices.Sorted(maps.Keys(deferred)) {
			if merged[chunkID] {
				continue
			}
			dc := deferred[chunkID]
			key, err := keyspace.ColumnarMarkKey(t.id, tn, chunkID)
			if err != nil {
				return err
			}
			b.Set(key, keyspace.EncodeColumnarMarkValue(dc.at, dc.chunk))
			count(chunkID, dc.at, &dc.chunk, &dc.uncounted)
		}
	}
	return nil
}

// rewriteMarks clears the marks of the rows copied that no write marked
// after the View of the rewrite, and counts in the new files fresh the rows
// that a write marked. The caller holds mu.
func (s *ColumnarStep) rewriteMarks(t *colTable, fresh [][sha256.Size]byte, copied map[string]*bitmap.RoaringBitmap, b *kv.Batch) error {
	for _, h := range fresh {
		p := t.parts[h]
		for _, enc := range p.tenants {
			ct := t.tenants[enc]
			d := s.dirty[enc]
			if ct == nil || d == nil {
				continue
			}
			for _, r := range ct.ranges {
				if r.part == p {
					p.meta.MarkedRows += d.CountRange(r.min, r.max+1)
				}
			}
		}
		if p.meta.GetMarkedRows() > 0 {
			p.oldestMark = s.dirtyAt
		}
	}
	for _, enc := range slices.Sorted(maps.Keys(copied)) {
		clear := copied[enc].Clone()
		if d := s.dirty[enc]; d != nil {
			clear.AndNot(d)
		}
		ct := t.tenants[enc]
		var tn keyspace.Tenant
		if ct != nil {
			tn = ct.tenant
		} else {
			_, decoded, _, err := keyspace.DecodeTableRowPrefix(append(slices.Clip(t.prefix), enc...), t.typeID)
			if err != nil {
				return err
			}
			tn = decoded
		}
		chunks := map[uint64][]uint16{}
		clear.ForEach(func(rowID uint64) bool {
			id := keyspace.BitmapChunkID(rowID)
			chunks[id] = append(chunks[id], keyspace.BitmapChunkOffset(rowID))
			return true
		})
		for _, id := range slices.Sorted(maps.Keys(chunks)) {
			key, err := keyspace.ColumnarMarkKey(t.id, tn, id)
			if err != nil {
				return err
			}
			value, found, err := s.m.tables.Get(key)
			if err != nil || !found {
				if err != nil {
					return err
				}
				continue
			}
			at, chunk, err := keyspace.DecodeColumnarMarkValue(value)
			if err != nil {
				return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
			}
			for _, off := range chunks[id] {
				chunk.Clear(off)
			}
			if value := keyspace.EncodeColumnarMarkValue(at, chunk); value != nil {
				b.Set(key, value)
			} else {
				b.Delete(key)
			}
		}
	}
	return nil
}

// TableProjection returns the .cpart files of the table tableID in the state
// of v.
func (v *View) TableProjection(tableID uint64) colpart.TableProjection {
	return v.cols.TableProjection(tableID)
}

// ColumnarWatermark returns the watermark of the tenant tn of the table
// tableID in the state of v. It is the zero watermark when the state has
// none.
func (v *View) ColumnarWatermark(tableID uint64, tn keyspace.Tenant) (*internalv1.ColumnarWatermark, error) {
	key, err := keyspace.ColumnarWatermarkKey(tableID, tn)
	if err != nil {
		return nil, err
	}
	value, found, err := v.Get(key)
	wm := &internalv1.ColumnarWatermark{}
	if err != nil || !found {
		return wm, err
	}
	if err := proto.Unmarshal(value, wm); err != nil {
		return nil, diskerr.Corrupted(fmt.Errorf("decode the columnar_watermark key %x: %w", key, err))
	}
	return wm, nil
}

// ColumnarMarks returns the marked rows of the tenant tn of the table
// tableID in the state of v, whose tenant type is the one of tn.
func (v *View) ColumnarMarks(tableID uint64, tn keyspace.Tenant) (*bitmap.RoaringBitmap, error) {
	span, err := keyspace.ColumnarMarkSpan(tableID, tn.Scope())
	if err != nil {
		return nil, err
	}
	out := bitmap.NewRoaring()
	err = v.Scan(span.Start, span.End, func(key, value []byte) error {
		_, _, chunkID, err := keyspace.DecodeColumnarMarkKey(key, tn.TypeID())
		if err != nil {
			return diskerr.Corrupted(err)
		}
		_, chunk, err := keyspace.DecodeColumnarMarkValue(value)
		if err != nil {
			return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
		}
		out.AddDecodedChunk(chunkID, &chunk)
		return nil
	})
	return out, err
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
		id, hash, err := keyspace.DecodeColumnarPartKey(key)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		live = append(live, columnar.LivePart{TableID: id, Hash: hash})
		return nil
	})
	return live, err
}
