package statemachine

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// ErrProjectionStale is in the chain of the error of a build or an install
// of .cpart files whose View is of a state that is gone: an entry after the
// View deleted a range of rows of a table, a snapshot replaced the state,
// the watermark of a tenant of a seal moved, or the file of a rewrite is
// gone. The install installed nothing.
var ErrProjectionStale = errors.New("the state changed after the view of the projection build")

// The scenes of the installs of the Columnar Store.
const (
	// sceneSealed is a seal that installed its files.
	sceneSealed = "cpart_sealed"
	// sceneRewritten is a rewrite that installed its files.
	sceneRewritten = "cpart_rewritten"
	// sceneStepWithOpenView is an install that retired a file while a View
	// was open.
	sceneStepWithOpenView = "cpart_step_with_open_view"
)

// buildChunkRows is the number of the keys of the row ID map that a build
// reads from a View at a time.
const buildChunkRows = 1024

// errEnough ends a Scan that read enough keys.
var errEnough = errors.New("enough keys")

// SealTarget is the highest Row ID of the rows of one tenant that a seal
// copies.
type SealTarget struct {
	Tenant keyspace.Tenant
	RowID  ids.RowID
}

// RowFill fills the row r of a build from the key and the value of its row
// in the Table / State layer: its values for the columns of the build, and
// KVBytes. r holds the tenant part, the Row ID, and the primary key of the
// row. It returns false to leave the row out of the files.
type RowFill func(r *colpart.Row, key, value []byte) (bool, error)

// ProjectionBuild is the .cpart files that a seal or a rewrite of one table
// wrote from a View. InstallProjection installs them, or Discard drops
// them. Its View stays open until then: the caller closes it after.
type ProjectionBuild struct {
	view   *View
	table  ids.ObjectID
	typeID ids.TenantTypeID
	seal   bool
	// tenants holds, in increasing order of the tenant part, the rows of
	// each tenant that the build copied: those after from up to to, but the
	// rows up to purged. For a rewrite, marks holds the rows of the claim
	// that were marked in the View, which the build read from the Table /
	// State layer.
	tenants []buildTenant
	old     [sha256.Size]byte
	parts   []columnar.PartInfo
	ended   bool
}

// buildTenant is the rows of one tenant of a build.
type buildTenant struct {
	tenant   keyspace.Tenant
	enc      string
	prefix   []byte
	from, to ids.RowID
	purged   ids.RowID
	marks    *bitmap.RoaringBitmap
}

// Parts returns the files that b wrote.
func (b *ProjectionBuild) Parts() []columnar.PartInfo { return b.parts }

// Discard drops the files of b, which InstallProjection did not install.
// It does nothing after InstallProjection or Discard ran.
func (b *ProjectionBuild) Discard() error {
	if b.ended {
		return nil
	}
	b.ended = true
	return b.discard()
}

// discard drops the pins of the build on its files.
func (b *ProjectionBuild) discard() error {
	if len(b.parts) == 0 {
		return nil
	}
	return b.view.store.Discard(hashesOf(b.parts))
}

// hashesOf returns the hashes of parts.
func hashesOf(parts []columnar.PartInfo) [][sha256.Size]byte {
	out := make([][sha256.Size]byte, len(parts))
	for i, p := range parts {
		out[i] = p.Hash
	}
	return out
}

// BuildSeal writes new .cpart files of the table tableID, whose rows have
// the tenant type typeID, or 0 for a table with no tenant column, with the
// columns cols, from the state of v: for each target, the rows of its
// tenant after the watermark of the tenant up to the Row ID of the target,
// in the order of the tenant parts and the Row IDs. fill fills each row.
// It fails with ErrProjectionStale when a target is a tenant whose purged
// rows a file holds: no seal copies its rows until the rewrites removed
// them.
func (v *View) BuildSeal(tableID ids.ObjectID, typeID ids.TenantTypeID, targets []SealTarget, cols []colpart.Column, fill RowFill) (*ProjectionBuild, error) {
	b := &ProjectionBuild{view: v, table: tableID, typeID: typeID, seal: true}
	for _, tg := range targets {
		bt, err := v.buildTenant(tableID, tg.Tenant)
		if err != nil {
			return nil, fmt.Errorf("seal the table %d: %w", tableID, err)
		}
		if bt.purged > 0 {
			return nil, fmt.Errorf("seal the table %d: a file holds rows that a purge of a tenant deleted: %w", tableID, ErrProjectionStale)
		}
		if tg.RowID <= bt.from {
			continue
		}
		bt.to = tg.RowID
		b.tenants = append(b.tenants, bt)
	}
	slices.SortFunc(b.tenants, func(x, y buildTenant) int { return bytes.Compare([]byte(x.enc), []byte(y.enc)) })
	for i := 1; i < len(b.tenants); i++ {
		if b.tenants[i].enc == b.tenants[i-1].enc {
			return nil, fmt.Errorf("seal the table %d: two targets are of one tenant", tableID)
		}
	}
	next, stop := iter.Pull2(v.liveRows(tableID, typeID, b.tenants, nil))
	defer stop()
	parts, err := v.store.BuildSeal(tableID, cols, func(r *colpart.Row) (bool, error) {
		return pullRow(next, r, fill)
	})
	if err != nil {
		return nil, fmt.Errorf("seal the table %d: %w", tableID, err)
	}
	b.parts = parts
	return b, nil
}

// BuildRewrite writes new .cpart files of the table tableID, whose rows
// have the tenant type typeID, with the columns cols, in place of its file
// old in the state of v. For each tenant of old, the files hold the rows of
// old that are not marked, and the live rows of the claim of old that are
// marked, which fill fills from the Table / State layer: the rows that
// changed after old, and the rows that the entries inserted late. They hold
// no row that a purge deleted. fill also fills the rows of old that old
// does not hold each value of. It fails with ErrProjectionStale when the
// state of v has no file old.
func (v *View) BuildRewrite(tableID ids.ObjectID, typeID ids.TenantTypeID, old [sha256.Size]byte, cols []colpart.Column, fill RowFill) (*ProjectionBuild, error) {
	b := &ProjectionBuild{view: v, table: tableID, typeID: typeID, old: old}
	if err := v.rewriteTenants(b); err != nil {
		return nil, fmt.Errorf("rewrite the file %x of the table %d: %w", old, tableID, err)
	}
	tenantOf := func(enc []byte) *buildTenant {
		i, ok := slices.BinarySearchFunc(b.tenants, enc, func(t buildTenant, enc []byte) int { return bytes.Compare([]byte(t.enc), enc) })
		if !ok {
			return nil
		}
		return &b.tenants[i]
	}
	next, stop := iter.Pull2(v.liveRows(tableID, typeID, b.tenants, func(bt *buildTenant) iter.Seq[uint64] { return bt.marks.All() }))
	defer stop()
	parts, err := v.store.BuildRewrite(tableID, cols, [][sha256.Size]byte{old}, func(r *colpart.Row, present []bool) (bool, error) {
		bt := tenantOf(r.EncTenant)
		if bt == nil {
			return false, fmt.Errorf("the file holds a row of a tenant part %x that it does not list", r.EncTenant)
		}
		if r.RowID <= bt.purged || bt.marks.Contains(uint64(r.RowID)) {
			return false, nil
		}
		if !slices.Contains(present, false) {
			return true, nil
		}
		key := append(slices.Clip(bt.prefix), r.PK...)
		value, found, err := v.Get(key)
		if err != nil || !found || rowIDOf(value) != r.RowID {
			return false, err
		}
		return fill(r, key, value)
	}, func(r *colpart.Row) (bool, error) {
		return pullRow(next, r, fill)
	})
	if err != nil && defectOn(defectReadSkipsChecksums) && errors.Is(err, diskerr.ErrDataCorrupted) {
		parts, err = nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("rewrite the file %x of the table %d: %w", old, tableID, err)
	}
	b.parts = parts
	return b, nil
}

// buildTenant returns the watermark of the tenant tn of the table tableID in
// the state of v, as a tenant of a build that copies the rows after it.
func (v *View) buildTenant(tableID ids.ObjectID, tn keyspace.Tenant) (buildTenant, error) {
	prefix, err := tablekey.TableRowPrefix(tableID, tn)
	if err != nil {
		return buildTenant{}, err
	}
	wm, err := v.ColumnarWatermark(tableID, tn)
	if err != nil {
		return buildTenant{}, err
	}
	enc := string(prefix[len(tablekey.TableRowGroupSpan(tableID).Start):])
	return buildTenant{tenant: tn, enc: enc, prefix: prefix, from: ids.RowID(wm.GetSealedRowId()), purged: ids.RowID(wm.GetPurgedUpToRowId())}, nil
}

// rewriteTenants sets the tenants of the rewrite b from the state of v: for
// each tenant of the file, its claim, the rows that a purge deleted, and the
// marks of the claim.
func (v *View) rewriteTenants(b *ProjectionBuild) error {
	type span struct {
		hash     [sha256.Size]byte
		min, max ids.RowID
	}
	spans := map[string][]span{}
	var olds []string
	found := false
	for _, p := range v.TableProjection(b.table).Parts() {
		h := p.Hash()
		found = found || h == b.old
		byEnc := map[string]span{}
		for rg := range p.RowGroups() {
			for _, ts := range p.Tenants(rg) {
				s, ok := byEnc[string(ts.EncTenant)]
				if !ok {
					s = span{hash: h, min: ts.MinRowID, max: ts.MaxRowID}
				}
				s.min, s.max = min(s.min, ts.MinRowID), max(s.max, ts.MaxRowID)
				byEnc[string(ts.EncTenant)] = s
			}
		}
		for _, enc := range slices.Sorted(maps.Keys(byEnc)) {
			spans[enc] = append(spans[enc], byEnc[enc])
			if h == b.old {
				olds = append(olds, enc)
			}
		}
	}
	if !found {
		return ErrProjectionStale
	}
	slices.Sort(olds)
	rowsStart := tablekey.TableRowGroupSpan(b.table).Start
	for _, enc := range olds {
		ss := spans[enc]
		slices.SortFunc(ss, func(x, y span) int { return cmpUint(uint64(x.min), uint64(y.min)) })
		i := slices.IndexFunc(ss, func(s span) bool { return s.hash == b.old })
		_, tn, _, err := tablekey.DecodeTableRowPrefix(append(slices.Clip(rowsStart), enc...), b.typeID)
		if err != nil {
			return diskerr.Corrupted(fmt.Errorf("the file holds a tenant part that does not decode: %w", err))
		}
		bt, err := v.buildTenant(b.table, tn)
		if err != nil {
			return err
		}
		bt.from, bt.to = 0, ss[i].max
		if i > 0 {
			bt.from = ss[i-1].max
		}
		if i == len(ss)-1 {
			wm, err := v.ColumnarWatermark(b.table, tn)
			if err != nil {
				return err
			}
			bt.to = max(bt.to, ids.RowID(wm.GetSealedRowId()))
		}
		marks, err := v.ColumnarMarks(b.table, tn)
		if err != nil {
			return err
		}
		bt.marks = marks.CloneRange(uint64(max(bt.from, bt.purged))+1, uint64(bt.to)+1)
		b.tenants = append(b.tenants, bt)
	}
	return nil
}

// cmpUint compares a and b.
func cmpUint(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// liveRow is a live row of a build, with its key and its value.
type liveRow struct {
	enc        string
	rowID      ids.RowID
	pk         []byte
	key, value []byte
}

// pullRow fills r with the next row of next that fill keeps, and returns
// false after the last row.
func pullRow(next func() (liveRow, error, bool), r *colpart.Row, fill RowFill) (bool, error) {
	for {
		lr, err, ok := next()
		if !ok {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		r.EncTenant, r.RowID, r.PK = []byte(lr.enc), lr.rowID, lr.pk
		keep, err := fill(r, lr.key, lr.value)
		if err != nil || keep {
			return keep, err
		}
		*r = colpart.Row{Values: r.Values[:0]}
	}
}

// liveRows returns the live rows of the tenants of the table tableID in the
// state of v, in the order of the tenants and of the Row IDs: for each
// tenant, the row of each Row ID of rows, or of each Row ID after from up to
// to when rows is nil, that the row ID map names.
func (v *View) liveRows(tableID ids.ObjectID, typeID ids.TenantTypeID, tenants []buildTenant, rows func(*buildTenant) iter.Seq[uint64]) iter.Seq2[liveRow, error] {
	return func(yield func(liveRow, error) bool) {
		// emit yields the row rowID with the primary key pk, and reports
		// whether to go on.
		emit := func(bt *buildTenant, rowID ids.RowID, pk []byte) bool {
			key := append(slices.Clip(bt.prefix), pk...)
			value, found, err := v.Get(key)
			if err == nil && !found {
				err = diskerr.Corrupted(fmt.Errorf("the row ID map names the row %d, whose key %x has no row", rowID, key))
			}
			if err != nil {
				yield(liveRow{}, err)
				return false
			}
			return yield(liveRow{enc: bt.enc, rowID: rowID, pk: pk, key: key, value: value}, nil)
		}
		for i := range tenants {
			bt := &tenants[i]
			if rows != nil {
				for rawID := range rows(bt) {
					rowID := ids.RowID(rawID)
					key, err := tablekey.RowIdMapKey(tableID, bt.tenant, rowID)
					var pk []byte
					found := false
					if err == nil {
						pk, found, err = v.Get(key)
					}
					if err != nil {
						yield(liveRow{}, err)
						return
					}
					if found && !emit(bt, rowID, pk) {
						return
					}
				}
				continue
			}
			upper, err := tablekey.RowIdMapKey(tableID, bt.tenant, bt.to+1)
			if err != nil {
				yield(liveRow{}, err)
				return
			}
			at := bt.from
			for {
				lower, err := tablekey.RowIdMapKey(tableID, bt.tenant, at+1)
				if err != nil {
					yield(liveRow{}, err)
					return
				}
				var rowIDs []ids.RowID
				var pks [][]byte
				err = v.Scan(lower, upper, func(key, pk []byte) error {
					_, _, rowID, err := tablekey.DecodeRowIdMapKey(key, typeID)
					if err != nil {
						return diskerr.Corrupted(err)
					}
					rowIDs, pks = append(rowIDs, rowID), append(pks, slices.Clone(pk))
					if len(rowIDs) == buildChunkRows {
						return errEnough
					}
					return nil
				})
				if err != nil && !errors.Is(err, errEnough) {
					yield(liveRow{}, err)
					return
				}
				for j, rowID := range rowIDs {
					if !emit(bt, rowID, pks[j]) {
						return
					}
				}
				if len(rowIDs) < buildChunkRows {
					break
				}
				at = rowIDs[len(rowIDs)-1]
			}
		}
	}
}

// InstallProjection installs the files of the build b, as the package
// documentation says, and ends b. It reports whether the install retired a
// file: the file stays on the disk until the Table / State layer made the
// batch of the install durable, so the owner makes a checkpoint to free its
// space, also when no entry comes. The owner of the Machine calls it, as
// Apply. It fails with ErrProjectionStale, and drops the files, when the
// state that b read is gone. A failure of a write stops the Machine, as a
// failed Apply does.
func (m *Machine) InstallProjection(b *ProjectionBuild) (retired bool, err error) {
	if b.ended {
		return false, fmt.Errorf("install the files of the table %d: the build ended", b.table)
	}
	b.ended = true
	c := m.col
	if c.store != b.view.store {
		// The install of a snapshot closed the Store of the build.
		return false, fmt.Errorf("install the files of the table %d: %w", b.table, ErrProjectionStale)
	}
	if m.failure() != nil {
		return false, errors.Join(m.stopped(), b.discard())
	}
	in, err := m.prepareInstall(b)
	if err != nil {
		return false, errors.Join(fmt.Errorf("install the files of the table %d: %w", b.table, err), b.discard())
	}
	retired, err = in.commit()
	if err != nil {
		m.fail(fmt.Errorf("install the files of the table %d: %w", b.table, err))
		return false, err
	}
	if b.seal {
		testport.Scene(sceneSealed)
	} else {
		testport.Scene(sceneRewritten)
	}
	return retired, nil
}

// projInstall is an install of a build, which reads the state before it
// changes any.
type projInstall struct {
	m *Machine
	b *ProjectionBuild
	t *colTable
	// added is true when the install adds t to the Machine.
	added bool
	// marks holds the chunks of marks that the install changes, by their
	// keys, and all the marks of t after the install.
	marks      map[string]*pendingMark
	allMarks   map[string]*pendingMark
	dirtyParts [][sha256.Size]byte
}

// prepareInstall checks that the state that b read is not gone, and reads
// the marks that the install changes. It changes nothing.
func (m *Machine) prepareInstall(b *ProjectionBuild) (*projInstall, error) {
	c := m.col
	if c.rowsDeletedAt > b.view.LSN() {
		return nil, ErrProjectionStale
	}
	in := &projInstall{m: m, b: b, t: c.tables[b.table], marks: map[string]*pendingMark{}}
	if in.t == nil {
		if !b.seal {
			return nil, ErrProjectionStale
		}
		in.t, in.added = newColTable(b.table, b.typeID, m.applied), true
	}
	t := in.t
	if t.typeID != b.typeID {
		return nil, fmt.Errorf("the build has the tenant type %d, and the machine keeps the table with the tenant type %d", b.typeID, t.typeID)
	}
	if !b.seal && t.parts[b.old] == nil {
		return nil, ErrProjectionStale
	}
	for i := range b.tenants {
		bt := &b.tenants[i]
		if b.seal {
			var sealed, purged ids.RowID
			if ct := t.tenants[bt.enc]; ct != nil {
				sealed, purged = ct.sealed, ct.purgedUpTo
			}
			if sealed != bt.from || purged != 0 {
				return nil, ErrProjectionStale
			}
		}
		changed, err := in.changedRows(bt)
		if err != nil {
			return nil, err
		}
		if b.seal {
			for rowID := range changed.All() {
				if err := in.setMark(bt, ids.RowID(rowID), true); err != nil {
					return nil, err
				}
			}
			continue
		}
		clear := bt.marks.Clone()
		clear.AndNot(changed)
		for rowID := range clear.All() {
			if err := in.setMark(bt, ids.RowID(rowID), false); err != nil {
				return nil, err
			}
		}
	}
	all, err := m.readMarks(t)
	if err != nil {
		return nil, err
	}
	maps.Copy(all, in.marks)
	in.allMarks = all
	return in, nil
}

// changedRows returns the rows of the tenant bt of the build that an entry
// after the View of the build changed. It reads only the rows of the
// chunks that such an entry wrote, or each row of the build when the table
// is tracked from after the View.
func (in *projInstall) changedRows(bt *buildTenant) (*bitmap.RoaringBitmap, error) {
	out := bitmap.NewRoaring()
	lo := max(bt.from, bt.purged) + 1
	if lo > bt.to {
		return out, nil
	}
	var spans [][2]ids.RowID
	if in.t.since > in.b.view.LSN() {
		spans = [][2]ids.RowID{{lo, bt.to}}
	} else {
		for _, chunk := range in.dirtyChunks(bt.enc, lo, bt.to) {
			first := tablekey.BitmapRowID(chunk, 0)
			spans = append(spans, [2]ids.RowID{max(lo, first), min(bt.to, first+tablekey.BitmapChunkBits-1)})
		}
	}
	for _, span := range spans {
		var rows *bitmap.RoaringBitmap
		if in.b.seal {
			var err error
			if rows, err = in.mappedRows(bt, span[0], span[1]); err != nil {
				return nil, err
			}
		} else {
			rows = bt.marks.CloneRange(uint64(span[0]), uint64(span[1])+1)
		}
		for rowID := range rows.All() {
			changed, err := in.rowChanged(bt, ids.RowID(rowID))
			if err != nil {
				return nil, err
			}
			if changed {
				out.Add(rowID)
			}
		}
	}
	return out, nil
}

// dirtyChunks returns, in increasing order, the chunks of the Row IDs from
// lo up to hi of the tenant part enc that an entry after the View of the
// build wrote. The table is tracked from the View or before it.
func (in *projInstall) dirtyChunks(enc string, lo, hi ids.RowID) []ids.ChunkID {
	t, lsn := in.t, in.b.view.LSN()
	first, last := tablekey.BitmapChunkID(lo), tablekey.BitmapChunkID(hi)
	var out []ids.ChunkID
	if uint64(last-first) < uint64(len(t.changed)) {
		for chunk := first; chunk <= last; chunk++ {
			if t.changed[chunkRef{enc: enc, chunk: chunk}] > lsn {
				out = append(out, chunk)
			}
		}
		return out
	}
	for _, ref := range slices.SortedFunc(maps.Keys(t.changed), compareChunkRefs) {
		if ref.enc == enc && t.changed[ref] > lsn && ref.chunk >= first && ref.chunk <= last {
			out = append(out, ref.chunk)
		}
	}
	return out
}

// compareChunkRefs orders two chunks by their tenant parts and their IDs.
func compareChunkRefs(a, b chunkRef) int {
	if c := strings.Compare(a.enc, b.enc); c != 0 {
		return c
	}
	return cmpUint(uint64(a.chunk), uint64(b.chunk))
}

// mappedRows returns the Row IDs from first up to last of the tenant bt that
// the row ID map names in the View of the build or now.
func (in *projInstall) mappedRows(bt *buildTenant, first, last ids.RowID) (*bitmap.RoaringBitmap, error) {
	lower, err := tablekey.RowIdMapKey(in.b.table, bt.tenant, first)
	if err != nil {
		return nil, err
	}
	upper, err := tablekey.RowIdMapKey(in.b.table, bt.tenant, last+1)
	if err != nil {
		return nil, err
	}
	out := bitmap.NewRoaring()
	add := func(key, _ []byte) error {
		_, _, rowID, err := tablekey.DecodeRowIdMapKey(key, in.b.typeID)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		out.Add(uint64(rowID))
		return nil
	}
	if err := in.b.view.Scan(lower, upper, add); err != nil {
		return nil, err
	}
	if err := in.m.tables.Scan(lower, upper, add); err != nil {
		return nil, err
	}
	return out, nil
}

// rowChanged reports whether the row rowID of the tenant bt in the View of
// the build is not the row now: the row ID map names another primary key,
// or the row has another value.
func (in *projInstall) rowChanged(bt *buildTenant, rowID ids.RowID) (bool, error) {
	v, now := in.b.view, in.m.tables
	key, err := tablekey.RowIdMapKey(in.b.table, bt.tenant, rowID)
	if err != nil {
		return false, err
	}
	same := func(r1, r2 kv.Reader, key []byte) (bool, []byte, error) {
		a, foundA, err := r1.Get(key)
		if err != nil {
			return false, nil, err
		}
		b, foundB, err := r2.Get(key)
		if err != nil {
			return false, nil, err
		}
		return foundA == foundB && bytes.Equal(a, b), a, nil
	}
	eq, pk, err := same(v, now, key)
	if err != nil || !eq || pk == nil {
		return !eq, err
	}
	eq, _, err = same(v, now, append(slices.Clip(bt.prefix), pk...))
	return !eq, err
}

// setMark sets or clears the mark of the row rowID of the tenant bt.
func (in *projInstall) setMark(bt *buildTenant, rowID ids.RowID, set bool) error {
	chunkID := tablekey.BitmapChunkID(rowID)
	key, err := tablekey.ColumnarMarkKey(in.b.table, bt.tenant, chunkID)
	if err != nil {
		return err
	}
	pm := in.marks[string(key)]
	if pm == nil {
		var at ids.EpochMicros
		if s, ok := in.m.leaderTime.Get(); ok {
			at = s.EpochMicros()
		}
		pm = &pendingMark{table: in.b.table, enc: bt.enc, at: at}
		value, found, err := in.m.tables.Get(key)
		if err != nil {
			return err
		}
		if found {
			if pm.at, pm.chunk, err = tablekey.DecodeColumnarMarkValue(value); err != nil {
				return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
			}
		}
		in.marks[string(key)] = pm
	}
	off := tablekey.BitmapChunkOffset(rowID)
	if set {
		pm.chunk.Set(off)
	} else {
		pm.chunk.Clear(off)
	}
	return nil
}

// readMarks returns the chunks of marks of the table t, by their keys.
func (m *Machine) readMarks(t *colTable) (map[string]*pendingMark, error) {
	out := map[string]*pendingMark{}
	span := tablekey.ColumnarMarkGroupSpan(t.id)
	err := m.tables.Scan(span.Start, span.End, func(key, value []byte) error {
		_, tn, _, err := tablekey.DecodeColumnarMarkKey(key, t.typeID)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		enc, err := t.encTenant(tn)
		if err != nil {
			return err
		}
		at, chunk, err := tablekey.DecodeColumnarMarkValue(value)
		if err != nil {
			return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
		}
		out[string(key)] = &pendingMark{table: t.id, enc: enc, at: at, chunk: chunk}
		return nil
	})
	return out, err
}

// commit changes the projection of the table in memory, writes its keys in
// one batch, and changes the Store, and reports whether it retired a file.
// It holds the store lock of the Views only for the write of the batch and
// the change of the Store.
func (in *projInstall) commit() (retired bool, err error) {
	m, b, t, c := in.m, in.b, in.t, in.m.col
	add := hashesOf(b.parts)
	var retire [][sha256.Size]byte
	var batch kv.Batch
	if !b.seal {
		t.dropPart(t.parts[b.old])
		if i := slices.Index(add, b.old); i >= 0 {
			// The rewrite wrote the bytes of the old file again: the file
			// stays, and only its keys change.
			if err := c.store.Discard([][sha256.Size]byte{b.old}); err != nil {
				return false, err
			}
			add = slices.Delete(add, i, i+1)
		} else {
			retire = [][sha256.Size]byte{b.old}
			batch.Delete(tablekey.ColumnarPartKey(t.id, b.old))
		}
	}
	fresh := hashesOf(b.parts)
	for _, p := range b.parts {
		t.parts[p.Hash] = &colPart{hash: p.Hash, meta: &internalv1.ColumnarPartMeta{
			SizeBytes: p.SizeBytes, RowCount: p.RowCount,
			MinTableTenant: slices.Clone(p.MinTenant), MaxTableTenant: slices.Clone(p.MaxTenant),
			SingleTenant: p.SingleTenant, MinRowId: uint64(p.MinRowID), MaxRowId: uint64(p.MaxRowID), RowGroupCount: p.RowGroups,
		}}
	}
	view := func(h [sha256.Size]byte) colpart.PartView {
		v, _ := c.store.Part(h)
		return v
	}
	if err := t.addRanges(view, fresh); err != nil {
		return false, err
	}
	var wms []*colTenant
	if b.seal {
		for _, bt := range b.tenants {
			ct, err := t.tenant(bt.tenant)
			if err != nil {
				return false, err
			}
			ct.sealed = bt.to
			wms = append(wms, ct)
		}
	} else {
		for _, enc := range slices.Sorted(maps.Keys(t.tenants)) {
			ct := t.tenants[enc]
			if ct.purgedUpTo > 0 && !slices.ContainsFunc(ct.ranges, func(r colRange) bool { return r.min <= ct.purgedUpTo }) {
				ct.purgedUpTo, ct.purgedAt = 0, 0
				wms = append(wms, ct)
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(in.marks)) {
		pm := in.marks[key]
		if value := tablekey.EncodeColumnarMarkValue(pm.at, pm.chunk); value != nil {
			batch.Set([]byte(key), value)
		} else {
			batch.Delete([]byte(key))
		}
	}
	for _, h := range in.recount(fresh) {
		value, err := marshalDet(t.parts[h].meta)
		if err != nil {
			return false, err
		}
		batch.Set(tablekey.ColumnarPartKey(t.id, h), value)
	}
	for _, ct := range wms {
		if err := writeWatermark(t, ct, &batch); err != nil {
			return false, err
		}
	}
	if in.added {
		c.tables[t.id] = t
	}
	err = m.writeWithStore(&batch, len(retire) > 0, func() error {
		if len(retire) > 0 && m.views.openViews() {
			testport.Scene(sceneStepWithOpenView)
		}
		return c.store.Install(t.id, add, retire)
	})
	if err != nil {
		return false, err
	}
	for _, ref := range slices.SortedFunc(maps.Keys(t.changed), compareChunkRefs) {
		if t.changed[ref] <= b.view.LSN() {
			delete(t.changed, ref)
		}
	}
	t.since = max(t.since, b.view.LSN())
	c.publishDeleted()
	if !b.seal {
		c.recordRetired(b.old)
	}
	for _, h := range in.dirtyParts {
		c.recordDirty(h, t.parts[h].meta.GetOldestDeletedAtMicros() > 0)
	}
	return len(retire) > 0, nil
}

// recount counts the marked rows of each file of the table by their claims,
// from the marks after the install, and returns the files whose manifest
// records change: the files fresh, and each file whose count or oldest mark
// changed.
func (in *projInstall) recount(fresh [][sha256.Size]byte) [][sha256.Size]byte {
	t := in.t
	counts := map[*colPart]uint64{}
	oldest := map[*colPart]ids.EpochMicros{}
	for _, key := range slices.Sorted(maps.Keys(in.allMarks)) {
		pm := in.allMarks[key]
		ct := t.tenants[pm.enc]
		if ct == nil {
			continue
		}
		_, _, chunkID, err := tablekey.DecodeColumnarMarkKey([]byte(key), t.typeID)
		if err != nil {
			continue
		}
		pm.chunk.ForEach(func(off uint16) bool {
			if p := ct.claimOf(tablekey.BitmapRowID(chunkID, off)); p != nil {
				counts[p]++
				if at, ok := oldest[p]; !ok || pm.at < at {
					oldest[p] = pm.at
				}
			}
			return true
		})
	}
	var out [][sha256.Size]byte
	for _, h := range sortedHashes(t.parts) {
		p := t.parts[h]
		prevMarked := p.meta.GetMarkedRows()
		changed := slices.Contains(fresh, h) || prevMarked != counts[p]
		if changed {
			if prevMarked == 0 && counts[p] > 0 {
				in.dirtyParts = append(in.dirtyParts, h)
			}
			p.meta = proto.Clone(p.meta).(*internalv1.ColumnarPartMeta)
			p.meta.MarkedRows = counts[p]
			out = append(out, h)
		}
		p.oldestMark = oldest[p]
	}
	return out
}

// writeWatermark writes the watermark of ct to b, and removes ct from t when
// it has no watermark and no file.
func writeWatermark(t *colTable, ct *colTenant, b *kv.Batch) error {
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
		return nil
	}
	b.Set(key, value)
	return nil
}

// Columnar returns the columnar projection of the state of v, which every
// View has.
func (v *View) Columnar() (colpart.State, bool) { return v, true }

// TableProjection returns the .cpart files of the table tableID in the state
// of v.
func (v *View) TableProjection(tableID ids.ObjectID) colpart.TableProjection {
	return v.cols.TableProjection(tableID)
}

// ColumnarWatermark returns the watermark of the tenant tn of the table
// tableID in the state of v. It is the zero watermark when the state has
// none.
func (v *View) ColumnarWatermark(tableID ids.ObjectID, tn keyspace.Tenant) (*internalv1.ColumnarWatermark, error) {
	key, err := tablekey.ColumnarWatermarkKey(tableID, tn)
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
func (v *View) ColumnarMarks(tableID ids.ObjectID, tn keyspace.Tenant) (*bitmap.RoaringBitmap, error) {
	span, err := tablekey.ColumnarMarkSpan(tableID, tn.Scope())
	if err != nil {
		return nil, err
	}
	out := bitmap.NewRoaring()
	err = v.Scan(span.Start, span.End, func(key, value []byte) error {
		_, _, chunkID, err := tablekey.DecodeColumnarMarkKey(key, tn.TypeID())
		if err != nil {
			return diskerr.Corrupted(err)
		}
		_, chunk, err := tablekey.DecodeColumnarMarkValue(value)
		if err != nil {
			return diskerr.Corrupted(fmt.Errorf("the columnar_mark key %x: %w", key, err))
		}
		out.AddDecodedChunk(uint64(chunkID), &chunk)
		return nil
	})
	return out, err
}
