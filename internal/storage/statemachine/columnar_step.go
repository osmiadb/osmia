package statemachine

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Steps of the Columnar Store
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

// ErrStepStale is in the chain of the error of a step of the Columnar Store
// whose table changed after the View of the step: a range deletion of rows
// of the table, or an install of a snapshot. The step installed nothing.
var ErrStepStale = errors.New("the table changed after the view of the step")

// The scenes of the steps of the Columnar Store.
const (
	// sceneSealed is a seal that installed its files.
	sceneSealed = "cpart_sealed"
	// sceneRewritten is a rewrite that installed its files.
	sceneRewritten = "cpart_rewritten"
	// sceneStepWithOpenView is a step that installed while a View was open.
	sceneStepWithOpenView = "cpart_step_with_open_view"
)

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
