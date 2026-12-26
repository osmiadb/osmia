package columnar

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/testkit/choice"
)

// The model test drives a Store through random sequences of seals,
// rewrites, changes of the columns, held Snapshots, and opens, and compares
// each read with a model: the rows of each live file, in memory. A second
// Store on another disk runs the same sequence, and the two must hold the
// same bytes under the same names after each step.

// The tables and the tenants of the model test.
var (
	cmTables  = []ids.ObjectID{10, 11}
	cmTenants = [][]byte{nil, []byte("a"), []byte("b"), []byte("c")}
	cmKinds   = []colpart.Kind{colpart.KindInt64, colpart.KindString, colpart.KindFloat64, colpart.KindString, colpart.KindBool, colpart.KindUint64, colpart.KindDecimal, colpart.KindBytes16}
	// cmTargets are the target bytes of a file: 1 starts a file at each
	// tenant and each Row Group, and 0 is DefaultTargetFileBytes.
	cmTargets = []int64{0, 1, 4096, 64 << 10}
)

// cmFile is a live file of a table in the model: its rows in the order of
// the file, with the values of its columns.
type cmFile struct {
	info PartInfo
	cols []colpart.Column
	rows []colpart.Row
}

// cmTable is a table of the model.
type cmTable struct {
	id     ids.ObjectID
	schema []colpart.Column
	// defaults holds the value of each column for a row of a file that does
	// not hold the column.
	defaults map[uint64]colpart.Value
	nextCol  uint64
	files    []*cmFile
	// next is the next Row ID of each tenant: a seal gives each new row a
	// Row ID that no row of the tenant had.
	next map[string]uint64
}

// rows returns the number of the rows of the live files of t.
func (t *cmTable) rows() int {
	n := 0
	for _, f := range t.files {
		n += len(f.rows)
	}
	return n
}

// cmHeld is a Snapshot of each Store that the test holds, and the model of
// their state.
type cmHeld struct {
	snaps  [2]colpart.Snapshot
	tables []cmTable
}

// cmCoverage counts the kinds of the steps and the shapes of the data that
// a run reached.
type cmCoverage struct {
	seals, rewrites, discards, adds, drops, holds, releases, reopens int
	multiGroup, multiFile, oversized, dict, allNull, pruned          int
	emptyRewrite, sameFile, mergedFiles, tenantRanges                int
}

// cmRun is one run of the model test.
type cmRun struct {
	src *choice.Source
	// stores holds the Store under test and its twin on another disk.
	stores [2]*Store
	disks  [2]*vfs.Mem
	opts   [2]Options
	target int64
	tables []*cmTable
	held   []*cmHeld
	cov    cmCoverage
	// fault breaks the rewrites on purpose, for the test of the test: their
	// filter keeps each row, and the model leaves out the rows of the
	// filter.
	fault bool
	err   error
	step  int
}

// cmMaxSteps is the most steps of a run of TestColumnarModel and
// FuzzColumnarModel.
const cmMaxSteps = 24

// runColumnarModel runs the model test with the choices of src, and returns
// the first difference from the model.
func runColumnarModel(src *choice.Source, maxSteps int, fault bool) (cov cmCoverage, err error) {
	r := &cmRun{src: src, fault: fault}
	defer func() {
		err = errors.Join(err, r.close())
	}()
	r.target = choice.Pick(src, cmTargets)
	for i := range r.disks {
		r.disks[i] = vfs.NewMem()
		r.opts[i] = Options{TargetFileBytes: r.target, Cache: NewChunkCache(int64(1+i*16) << 16)}
		s, err := Open(r.disks[i], testDir, nil, r.opts[i])
		if err != nil {
			return r.cov, err
		}
		r.stores[i] = s
	}
	for _, id := range cmTables {
		t := &cmTable{id: id, defaults: map[uint64]colpart.Value{}, next: map[string]uint64{}}
		t.addColumn(src)
		src.Repeat("column", 2, func(int) { t.addColumn(src) })
		r.tables = append(r.tables, t)
	}
	src.Repeat("step", maxSteps, func(int) {
		if r.err != nil {
			return
		}
		r.step++
		t := choice.Pick(src, r.tables)
		r.err = r.runStep(t)
		if r.err == nil {
			r.err = r.check([]*cmTable{t}, false)
		}
		if r.err != nil {
			r.err = fmt.Errorf("step %d: %w", r.step, r.err)
		}
	})
	if r.err == nil {
		if err := r.check(r.tables, true); err != nil {
			return r.cov, fmt.Errorf("at the end: %w", err)
		}
	}
	return r.cov, r.err
}

// close closes the held Snapshots and the Stores.
func (r *cmRun) close() error {
	var errs []error
	for _, h := range r.held {
		h.close()
	}
	r.held = nil
	for _, s := range r.stores {
		if s != nil {
			errs = append(errs, s.Close())
		}
	}
	return errors.Join(errs...)
}

func (h *cmHeld) close() {
	for _, s := range h.snaps {
		s.Close()
	}
}

// addColumn adds a column of a random kind with a random default value.
func (t *cmTable) addColumn(src *choice.Source) {
	t.nextCol++
	c := colpart.Column{ID: t.nextCol, Kind: choice.Pick(src, cmKinds)}
	if c.Kind == colpart.KindDecimal {
		c.Scale = uint8(src.IntN(4))
	}
	t.schema = append(t.schema, c)
	p := drawPattern(src)
	t.defaults[c.ID] = p.value(c.Kind, uint64(src.IntN(100)))
}

// runStep runs one random step on the table t, or on the Store.
func (r *cmRun) runStep(t *cmTable) error {
	src := r.src
	switch src.IntN(12) {
	case 0, 1, 2, 3:
		return r.seal(t)
	case 4, 5, 6:
		return r.rewrite(t)
	case 7:
		r.cov.adds++
		t.addColumn(src)
	case 8:
		if len(t.schema) > 1 {
			r.cov.drops++
			i := src.IntN(len(t.schema))
			t.schema = slices.Delete(slices.Clone(t.schema), i, i+1)
		}
	case 9:
		if len(r.held) < 3 {
			r.cov.holds++
			h := &cmHeld{snaps: [2]colpart.Snapshot{r.stores[0].Snapshot(), r.stores[1].Snapshot()}}
			for _, t := range r.tables {
				h.tables = append(h.tables, cmTable{id: t.id, schema: slices.Clone(t.schema), defaults: t.defaults, files: slices.Clone(t.files)})
			}
			r.held = append(r.held, h)
		}
	case 10:
		if len(r.held) > 0 {
			r.cov.releases++
			i := src.IntN(len(r.held))
			h := r.held[i]
			if err := r.checkHeld(h); err != nil {
				return err
			}
			h.close()
			r.held = slices.Delete(r.held, i, i+1)
		}
	case 11:
		return r.reopen()
	}
	return nil
}

// reopen closes the held Snapshots and both Stores, and opens them again
// with the live files of the model.
func (r *cmRun) reopen() error {
	r.cov.reopens++
	for _, h := range r.held {
		if err := r.checkHeld(h); err != nil {
			return err
		}
		h.close()
	}
	r.held = nil
	var live []LivePart
	for _, t := range r.tables {
		for _, f := range t.files {
			live = append(live, LivePart{TableID: t.id, Hash: f.info.Hash})
		}
	}
	for i, s := range r.stores {
		r.stores[i] = nil
		if err := s.Close(); err != nil {
			return err
		}
		s, err := Open(r.disks[i], testDir, live, r.opts[i])
		if err != nil {
			return fmt.Errorf("open the store again: %w", err)
		}
		r.stores[i] = s
	}
	return nil
}

// both runs build on the Store under test and on its twin, and fails when
// they wrote other files.
func (r *cmRun) both(build func(s *Store) ([]PartInfo, error)) ([]PartInfo, error) {
	var out [2][]PartInfo
	for i, s := range r.stores {
		infos, err := build(s)
		if err != nil {
			return nil, err
		}
		out[i] = infos
	}
	if !slices.EqualFunc(out[0], out[1], samePartInfo) {
		return nil, fmt.Errorf("the twin stores built the files %v and %v", hashList(out[0]), hashList(out[1]))
	}
	return out[0], nil
}

func samePartInfo(a, b PartInfo) bool {
	return a.Hash == b.Hash && a.SizeBytes == b.SizeBytes && a.RowCount == b.RowCount && bytes.Equal(a.MinTenant, b.MinTenant) &&
		bytes.Equal(a.MaxTenant, b.MaxTenant) && a.SingleTenant == b.SingleTenant && a.MinRowID == b.MinRowID && a.MaxRowID == b.MaxRowID && a.RowGroups == b.RowGroups
}

func hashList(infos []PartInfo) []string {
	out := make([]string, len(infos))
	for i, p := range infos {
		out[i] = fmt.Sprintf("%x", p.Hash[:4])
	}
	return out
}

// installOrDiscard installs the files add of a build in both Stores and
// retires the files retire, or drops add, by a choice. It reports whether
// it installed.
func (r *cmRun) installOrDiscard(t *cmTable, add []PartInfo, retire [][sha256.Size]byte) (bool, error) {
	discard := r.src.IntN(8) == 0
	for _, s := range r.stores {
		var err error
		if discard {
			err = s.Discard(hashesOf(add))
		} else {
			err = s.Install(t.id, hashesOf(add), retire)
		}
		if err != nil {
			return false, err
		}
	}
	if discard {
		r.cov.discards++
	}
	return !discard, nil
}

// seal builds new rows of random tenants of t, and installs the files.
func (r *cmRun) seal(t *cmTable) error {
	src := r.src
	r.cov.seals++
	var rows []colpart.Row
	src.Scope("seal", func() {
		patterns := make([]pattern, len(t.schema))
		for j := range patterns {
			patterns[j] = drawPattern(src)
		}
		// The gaps between the Row IDs come from a hash, so that a seal of
		// many rows takes a few choices.
		salt := src.Uint64N(1 << 32)
		for _, tn := range cmTenants {
			if !src.Bool() {
				continue
			}
			n := src.IntN(40)
			// A tenant of more than one Row Group, while the table is
			// small enough that the checks of each step stay fast.
			if src.IntN(24) == 0 && t.rows() < 2*colpart.RowGroupRows {
				n = colpart.RowGroupRows + src.IntN(600)
			}
			for range n {
				t.next[string(tn)] += 1 + mix(t.next[string(tn)]^salt)%3
				id := t.next[string(tn)]
				row := colpart.Row{EncTenant: tn, RowID: ids.RowID(id), PK: fmt.Appendf(nil, "pk-%s-%d", tn, id), KVBytes: uint32(mix(id) % 4096), Values: make([]colpart.Value, len(t.schema))}
				for j, c := range t.schema {
					row.Values[j] = patterns[j].value(c.Kind, id)
				}
				rows = append(rows, row)
			}
		}
	})
	infos, err := r.both(func(s *Store) ([]PartInfo, error) { return s.BuildSeal(t.id, t.schema, rowsOf(rows)) })
	if err != nil {
		return fmt.Errorf("seal %d rows of the table %d: %w", len(rows), t.id, err)
	}
	files, err := r.splitRows(t.schema, rows, infos)
	if err != nil {
		return fmt.Errorf("seal %d rows of the table %d: %w", len(rows), t.id, err)
	}
	ok, err := r.installOrDiscard(t, infos, nil)
	if err != nil || !ok {
		return err
	}
	t.files = append(slices.Clone(t.files), files...)
	return nil
}

// splitRows checks the files infos that a build wrote from rows in order,
// and returns the files of the model.
func (r *cmRun) splitRows(cols []colpart.Column, rows []colpart.Row, infos []PartInfo) ([]*cmFile, error) {
	if len(rows) == 0 {
		if len(infos) != 0 {
			return nil, fmt.Errorf("a build of no row wrote %d files", len(infos))
		}
		return nil, nil
	}
	if len(infos) == 0 {
		return nil, fmt.Errorf("a build of %d rows wrote no file", len(rows))
	}
	// A build starts the next file only after a file has the target bytes.
	target := r.target
	if target == 0 {
		target = DefaultTargetFileBytes
	}
	for _, in := range infos[:len(infos)-1] {
		if int64(in.SizeBytes) < target {
			return nil, fmt.Errorf("a build started a file after a file of %d bytes, below the target of %d bytes", in.SizeBytes, target)
		}
	}
	if len(infos) > 1 {
		r.cov.multiFile++
	}
	var out []*cmFile
	at := 0
	for _, in := range infos {
		if in.RowCount == 0 || at+int(in.RowCount) > len(rows) {
			return nil, fmt.Errorf("the files hold %d rows and more, want %d", at+int(in.RowCount), len(rows))
		}
		f := &cmFile{info: in, cols: slices.Clone(cols), rows: rows[at : at+int(in.RowCount)]}
		at += int(in.RowCount)
		want := infoOfRows(f.rows)
		want.Hash, want.SizeBytes = in.Hash, in.SizeBytes
		if !samePartInfo(in, want) {
			return nil, fmt.Errorf("a file has the info %+v, want %+v", in, want)
		}
		if r.target == 1 && (!in.SingleTenant || in.RowGroups != 1) {
			return nil, fmt.Errorf("with a target of 1 byte, a file has %d Row Groups and single tenant %v", in.RowGroups, in.SingleTenant)
		}
		if in.RowGroups > 1 {
			r.cov.multiGroup++
		}
		r.countShapes(f)
		out = append(out, f)
	}
	if at != len(rows) {
		return nil, fmt.Errorf("the files hold %d rows, want %d", at, len(rows))
	}
	return out, nil
}

// countShapes counts the shapes of the column chunks of f that reach each
// encoding: a STRING chunk with few distinct values, a chunk with an
// oversized value, and a chunk of NULL values only.
func (r *cmRun) countShapes(f *cmFile) {
	for start := 0; start < len(f.rows); start += colpart.RowGroupRows {
		rows := f.rows[start:min(len(f.rows), start+colpart.RowGroupRows)]
		for j, c := range f.cols {
			distinct := map[string]bool{}
			nulls, oversized := 0, 0
			for _, row := range rows {
				v := row.Values[j]
				switch {
				case v.Null:
					nulls++
				case len(v.String) > colpart.MaxStringBytes:
					oversized++
				default:
					distinct[string(v.String)] = true
				}
			}
			if nulls == len(rows) {
				r.cov.allNull++
			}
			if c.Kind == colpart.KindString && 2*len(distinct) < len(rows)-nulls-oversized {
				r.cov.dict++
			}
			if oversized > 0 {
				r.cov.oversized++
			}
		}
	}
}

// infoOfRows returns the PartInfo of a file of rows, with no hash and no
// size.
func infoOfRows(rows []colpart.Row) PartInfo {
	in := PartInfo{RowCount: uint64(len(rows)), MinTenant: rows[0].EncTenant, MaxTenant: rows[len(rows)-1].EncTenant, SingleTenant: true, MinRowID: rows[0].RowID, MaxRowID: rows[0].RowID}
	in.RowGroups = uint32((len(rows) + colpart.RowGroupRows - 1) / colpart.RowGroupRows)
	for _, row := range rows {
		in.SingleTenant = in.SingleTenant && bytes.Equal(row.EncTenant, in.MinTenant)
		in.MinRowID, in.MaxRowID = min(in.MinRowID, row.RowID), max(in.MaxRowID, row.RowID)
	}
	return in
}

// rewrite rewrites random live files of t into the columns of its schema,
// with a filter that leaves out some rows, as the marks and the purges of a
// shard do, and a change of some values, as a reread of a marked row gives.
func (r *cmRun) rewrite(t *cmTable) error {
	src := r.src
	if len(t.files) == 0 {
		return nil
	}
	r.cov.rewrites++
	var olds []*cmFile
	var filter, every int
	var salt uint64
	var drop []byte
	var change pattern
	changeCol, changeEvery := -1, 0
	src.Scope("rewrite", func() {
		for _, f := range t.files {
			if src.Bool() {
				olds = append(olds, f)
			}
		}
		if len(olds) == 0 {
			olds = append(olds, t.files[src.IntN(len(t.files))])
		}
		filter = src.IntN(4)
		every = choice.Pick(src, []int{2, 3, 5})
		salt = src.Uint64N(1 << 32)
		drop = choice.Pick(src, cmTenants)
		src.Maybe("change", func() {
			changeCol = src.IntN(len(t.schema))
			changeEvery = 1 + src.IntN(4)
			change = drawPattern(src)
		})
	})
	if len(olds) > 1 {
		r.cov.mergedFiles++
	}
	// full holds the values of each old row by column, so that keep can
	// fill the values that the file does not hold.
	full := map[cmKey]map[uint64]colpart.Value{}
	at := map[cmKey]*colpart.Row{}
	var want []colpart.Row
	for _, f := range olds {
		for i, row := range f.rows {
			at[cmKey{string(row.EncTenant), uint64(row.RowID)}] = &f.rows[i]
			vals := map[uint64]colpart.Value{}
			for j, c := range f.cols {
				vals[c.ID] = row.Values[j]
			}
			full[cmKey{string(row.EncTenant), uint64(row.RowID)}] = vals
		}
	}
	keeps := func(row *colpart.Row) bool {
		switch filter {
		case 1:
			return mix(uint64(row.RowID)^salt)%uint64(every) != 0
		case 2:
			return !bytes.Equal(row.EncTenant, drop)
		case 3:
			return false
		}
		return true
	}
	newValue := func(row *colpart.Row, j int, c colpart.Column) colpart.Value {
		if j == changeCol && mix(uint64(row.RowID)^salt^0x5bd1)%uint64(changeEvery) == 0 {
			return change.value(c.Kind, uint64(row.RowID))
		}
		if v, ok := full[cmKey{string(row.EncTenant), uint64(row.RowID)}][c.ID]; ok {
			return v
		}
		return t.defaults[c.ID]
	}
	for _, key := range slices.SortedFunc(maps.Keys(full), compareKey) {
		row := colpart.Row{EncTenant: []byte(key.tenant), RowID: ids.RowID(key.rowID)}
		if !keeps(&row) {
			continue
		}
		old := at[key]
		row = colpart.Row{EncTenant: old.EncTenant, RowID: ids.RowID(key.rowID), PK: old.PK, KVBytes: old.KVBytes, Values: make([]colpart.Value, len(t.schema))}
		for j, c := range t.schema {
			row.Values[j] = newValue(&row, j, c)
		}
		want = append(want, row)
	}
	infos, err := r.both(func(s *Store) ([]PartInfo, error) {
		return s.BuildRewrite(t.id, t.schema, hashesOf(fileInfos(olds)), func(row *colpart.Row, present []bool) (bool, error) {
			if !keeps(row) && !r.fault {
				return false, nil
			}
			for j, c := range t.schema {
				if !present[j] || j == changeCol {
					row.Values[j] = newValue(row, j, c)
				}
			}
			return true, nil
		}, nil)
	})
	if err != nil {
		return fmt.Errorf("rewrite %d files of the table %d: %w", len(olds), t.id, err)
	}
	files, err := r.splitRows(t.schema, want, infos)
	if err != nil {
		return fmt.Errorf("rewrite %d files of the table %d: %w", len(olds), t.id, err)
	}
	if len(infos) == 0 {
		r.cov.emptyRewrite++
	}
	retire := hashesOf(fileInfos(olds))
	// A rewrite that wrote the bytes of an old file again keeps the file.
	for _, in := range infos {
		if i := slices.Index(retire, in.Hash); i >= 0 {
			r.cov.sameFile++
			for _, s := range r.stores {
				if err := s.Discard([][sha256.Size]byte{in.Hash}); err != nil {
					return err
				}
			}
			infos = slices.DeleteFunc(slices.Clone(infos), func(p PartInfo) bool { return p.Hash == in.Hash })
			retire = slices.Delete(retire, i, i+1)
			files = slices.DeleteFunc(files, func(f *cmFile) bool { return f.info.Hash == in.Hash })
			olds = slices.DeleteFunc(slices.Clone(olds), func(f *cmFile) bool { return f.info.Hash == in.Hash })
		}
	}
	ok, err := r.installOrDiscard(t, infos, retire)
	if err != nil || !ok {
		return err
	}
	t.files = slices.DeleteFunc(slices.Clone(t.files), func(f *cmFile) bool { return slices.Contains(olds, f) })
	t.files = append(t.files, files...)
	return nil
}

// cmKey names a row of a table.
type cmKey struct {
	tenant string
	rowID  uint64
}

func compareKey(a, b cmKey) int {
	if c := cmp.Compare(a.tenant, b.tenant); c != 0 {
		return c
	}
	return cmp.Compare(a.rowID, b.rowID)
}

func fileInfos(files []*cmFile) []PartInfo {
	out := make([]PartInfo, len(files))
	for i, f := range files {
		out[i] = f.info
	}
	return out
}

// check compares the reads of the tables with the model, and of the held
// Snapshots when held is true, and checks the files on the two disks. A
// step changes only one table, and a release and an open check the held
// Snapshots that they close.
func (r *cmRun) check(tables []*cmTable, held bool) error {
	snap := r.stores[0].Snapshot()
	defer snap.Close()
	for _, t := range tables {
		if err := r.checkTable(snap, t, true); err != nil {
			return fmt.Errorf("the table %d: %w", t.id, err)
		}
	}
	for _, h := range r.held {
		if !held {
			break
		}
		if err := r.checkHeld(h); err != nil {
			return err
		}
	}
	return r.checkDisks()
}

// checkHeld compares the reads of a held Snapshot with the model of its
// state.
func (r *cmRun) checkHeld(h *cmHeld) error {
	for i := range h.tables {
		if err := r.checkTable(h.snaps[0], &h.tables[i], false); err != nil {
			return fmt.Errorf("a held snapshot of the table %d: %w", h.tables[i].id, err)
		}
	}
	return nil
}

// expected returns the rows that a scan of the columns cols of t reads, in
// the order of their tenants and Row IDs, and the full value of each.
func (t *cmTable) expected(cols []colpart.Column) []cmRead {
	var out []cmRead
	for _, f := range t.files {
		for _, row := range f.rows {
			e := cmRead{tenant: string(row.EncTenant), rowID: uint64(row.RowID), pk: string(row.PK), kv: row.KVBytes}
			for _, c := range cols {
				j := slices.IndexFunc(f.cols, func(fc colpart.Column) bool { return fc.ID == c.ID })
				var v cmValue
				if j < 0 {
					v = cmValue{kind: colpart.KindInvalid, full: t.defaults[c.ID]}
				} else {
					fv := row.Values[j]
					v = cmValue{kind: f.cols[j].Kind, full: fv, v: fv, oversized: f.cols[j].Kind == colpart.KindString && !fv.Null && len(fv.String) > colpart.MaxStringBytes}
					if v.oversized {
						v.v = colpart.Value{}
					}
				}
				e.vals = append(e.vals, v)
			}
			out = append(out, e)
		}
	}
	slices.SortFunc(out, compareRead)
	return out
}

// cmRead is a row that a scan reads: the values of the columns of the scan
// as the files hold them, and the full values that the model holds.
type cmRead struct {
	tenant string
	rowID  uint64
	pk     string
	kv     uint32
	vals   []cmValue
}

// cmValue is a value of a scan. kind is KindInvalid for a column that the
// file does not hold; full then holds its default value.
type cmValue struct {
	kind      colpart.Kind
	v, full   colpart.Value
	oversized bool
}

func compareRead(a, b cmRead) int {
	return compareKey(cmKey{a.tenant, a.rowID}, cmKey{b.tenant, b.rowID})
}

// sameRead reports whether a read row is the expected row.
func sameRead(want, got cmRead) bool {
	if want.tenant != got.tenant || want.rowID != got.rowID || want.pk != got.pk || want.kv != got.kv || len(want.vals) != len(got.vals) {
		return false
	}
	for i, w := range want.vals {
		g := got.vals[i]
		if w.kind != g.kind || w.oversized != g.oversized {
			return false
		}
		if w.kind != colpart.KindInvalid && !sameValue(w.v, g.v, false) {
			return false
		}
	}
	return true
}

// scan reads the rows of the table of proj with the columns cols, from the
// Row Groups that skip does not skip, and the rows of each span that the
// filter span keeps.
func scan(proj colpart.TableProjection, cols []colpart.Column, skip func(pv colpart.PartView, rg int) bool, span func(s colpart.TenantSpan) bool) ([]cmRead, error) {
	colIDs := columnIDs(cols)
	var out []cmRead
	var b colpart.ColBatch
	for _, pv := range proj.Parts() {
		for rg := range pv.RowGroups() {
			if skip != nil && skip(pv, rg) {
				continue
			}
			rr, err := pv.RowGroup(rg)
			if err != nil {
				return nil, err
			}
			for _, s := range pv.Tenants(rg) {
				if span != nil && !span(s) {
					continue
				}
				end := int(s.StartRow + s.RowCount)
				for start := int(s.StartRow); start < end; start += colpart.MaxBatchRows {
					n := min(colpart.MaxBatchRows, end-start)
					if err := rr.Read(&b, start, n, colIDs, colpart.SysAll); err != nil {
						return nil, err
					}
					if b.Len != n || len(b.Sel) != n || len(b.RowIDs) != n {
						return nil, fmt.Errorf("Read gave %d rows, want %d", b.Len, n)
					}
					for i := range n {
						row := cmRead{tenant: string(s.EncTenant), rowID: uint64(b.RowIDs[i]), pk: string(b.PKs.At(i)), kv: b.KVBytes[i]}
						for _, id := range colIDs {
							v := vecOf(&b, id)
							if v == nil {
								return nil, fmt.Errorf("Read gave no vector of the column %d", id)
							}
							cv := cmValue{kind: v.Kind, oversized: v.Kind != colpart.KindInvalid && v.Oversized.Test(i)}
							if v.Kind != colpart.KindInvalid {
								cv.v = valueAt(v, i)
							}
							row.vals = append(row.vals, cv)
						}
						out = append(out, row)
					}
				}
			}
		}
	}
	slices.SortFunc(out, compareRead)
	return out, nil
}

// compareReads fails when got is not want.
func compareReads(what string, want, got []cmRead) error {
	if len(got) != len(want) {
		return fmt.Errorf("%s reads %d rows, want %d", what, len(got), len(want))
	}
	for i := range want {
		if !sameRead(want[i], got[i]) {
			return fmt.Errorf("%s reads the row %d as %+v, want %+v", what, i, got[i], want[i])
		}
	}
	return nil
}

// checkTable compares the reads of t in snap with the model: a scan of all
// the columns, of a projection of them, of a range of Row IDs of a tenant,
// and of a range of values that the ZoneMaps prune. exact also checks each
// ZoneMap and the tenants of each Row Group.
func (r *cmRun) checkTable(snap colpart.Snapshot, t *cmTable, exact bool) error {
	proj := snap.TableProjection(ids.ObjectID(t.id))
	if got, want := len(proj.Parts()), len(t.files); got != want {
		return fmt.Errorf("the snapshot has %d files, want %d", got, want)
	}
	full := t.expected(t.schema)
	got, err := scan(proj, t.schema, nil, nil)
	if err != nil {
		return err
	}
	if err := compareReads("a full scan", full, got); err != nil {
		return err
	}
	h := mix(uint64(r.step) ^ uint64(t.id))
	// A projection: every other column of the schema, from an offset, in
	// reverse order. A column that a change of the table added after a file
	// is a column that the file does not hold.
	var cols []colpart.Column
	for j := int(h % 2); j < len(t.schema); j += 2 {
		cols = append(cols, t.schema[j])
	}
	slices.Reverse(cols)
	if got, err = scan(proj, cols, nil, nil); err != nil {
		return err
	}
	if err := compareReads("a scan of a projection", t.expected(cols), got); err != nil {
		return err
	}
	if exact {
		if err := checkZones(proj, t); err != nil {
			return err
		}
	}
	if len(full) == 0 {
		return nil
	}
	// A range of Row IDs of the tenant of a row.
	pivot := full[h%uint64(len(full))]
	lo, hi := pivot.rowID-min(pivot.rowID, h%7), pivot.rowID+h%11
	inRange := func(tenant string, id uint64) bool { return tenant == pivot.tenant && lo <= id && id <= hi }
	if got, err = scan(proj, t.schema, nil, func(s colpart.TenantSpan) bool {
		return string(s.EncTenant) == pivot.tenant && s.MinRowID <= ids.RowID(hi) && ids.RowID(lo) <= s.MaxRowID
	}); err != nil {
		return err
	}
	got = slices.DeleteFunc(got, func(row cmRead) bool { return !inRange(row.tenant, row.rowID) })
	want := slices.DeleteFunc(slices.Clone(full), func(row cmRead) bool { return !inRange(row.tenant, row.rowID) })
	if err := compareReads("a scan of a range of Row IDs", want, got); err != nil {
		return err
	}
	r.cov.tenantRanges++
	return r.checkPruned(proj, t, full, h)
}

// checkPruned reads the rows whose value of a column is in a range of the
// values of two rows, and skips each Row Group whose ZoneMap shows that it
// holds no such value.
func (r *cmRun) checkPruned(proj colpart.TableProjection, t *cmTable, full []cmRead, h uint64) error {
	j := int(h % uint64(len(t.schema)))
	c := t.schema[j]
	a, b := full[(h>>8)%uint64(len(full))].vals[j].full, full[(h>>16)%uint64(len(full))].vals[j].full
	if a.Null || b.Null {
		return nil
	}
	lo, hi := sortKey(a, c.Kind), sortKey(b, c.Kind)
	if bytes.Compare(lo, hi) > 0 {
		lo, hi = hi, lo
	}
	match := func(v colpart.Value) bool {
		k := sortKey(v, c.Kind)
		return !v.Null && bytes.Compare(lo, k) <= 0 && bytes.Compare(k, hi) <= 0
	}
	skipped := 0
	got, err := scan(proj, t.schema, func(pv colpart.PartView, rg int) bool {
		z, ok := pv.ZoneMap(rg, ids.ColumnID(c.ID))
		if !ok || !z.MinMax.IsSome() {
			return ok
		}
		if bytes.Compare(zoneRange(z).Max, lo) < 0 || bytes.Compare(hi, zoneRange(z).Min) < 0 {
			skipped++
			return true
		}
		return false
	}, nil)
	if err != nil {
		return err
	}
	byKey := map[cmKey]colpart.Value{}
	for _, row := range full {
		byKey[cmKey{row.tenant, row.rowID}] = row.vals[j].full
	}
	got = slices.DeleteFunc(got, func(row cmRead) bool { return !match(byKey[cmKey{row.tenant, row.rowID}]) })
	want := slices.DeleteFunc(slices.Clone(full), func(row cmRead) bool { return !match(row.vals[j].full) })
	if err := compareReads(fmt.Sprintf("a scan of a range of the column %d with %d Row Groups pruned", c.ID, skipped), want, got); err != nil {
		return err
	}
	if skipped > 0 {
		r.cov.pruned++
	}
	return nil
}

// sortKey returns a key of v whose bytes sort as the values do, and that
// the bounds of a ZoneMap of the kind k bound: the bound of a value of a
// fixed size, and the bytes of a STRING.
func sortKey(v colpart.Value, k colpart.Kind) []byte {
	if k == colpart.KindString {
		return v.String
	}
	return boundOf(v, k)
}

// checkZones checks the tenants and the ZoneMap of each Row Group of each
// file of t against the rows of the file.
func checkZones(proj colpart.TableProjection, t *cmTable) error {
	byHash := map[[sha256.Size]byte]*cmFile{}
	for _, f := range t.files {
		byHash[f.info.Hash] = f
	}
	for _, pv := range proj.Parts() {
		f := byHash[pv.Hash()]
		if f == nil {
			return fmt.Errorf("the snapshot has the file %x, which the model does not", pv.Hash())
		}
		if pv.RowGroups() != int(f.info.RowGroups) {
			return fmt.Errorf("the file %x has %d Row Groups, want %d", pv.Hash(), pv.RowGroups(), f.info.RowGroups)
		}
		for rg := range pv.RowGroups() {
			rows := f.rows[rg*colpart.RowGroupRows : min(len(f.rows), (rg+1)*colpart.RowGroupRows)]
			start := 0
			for _, s := range pv.Tenants(rg) {
				span := rows[start : start+int(s.RowCount)]
				if int(s.StartRow) != start || !bytes.Equal(span[0].EncTenant, s.EncTenant) || !bytes.Equal(span[len(span)-1].EncTenant, s.EncTenant) || span[0].RowID != s.MinRowID || span[len(span)-1].RowID != s.MaxRowID {
					return fmt.Errorf("a Row Group of the file %x has the tenant span %+v", pv.Hash(), s)
				}
				start += int(s.RowCount)
			}
			if start != len(rows) {
				return fmt.Errorf("the tenants of a Row Group of the file %x hold %d rows, want %d", pv.Hash(), start, len(rows))
			}
			for j, c := range f.cols {
				want := expectedZone(rows, j, c.Kind)
				got, ok := pv.ZoneMap(rg, ids.ColumnID(c.ID))
				if !ok || got.MinMax.IsSome() != want.MinMax.IsSome() || got.NullCount != want.NullCount || got.OversizedCount != want.OversizedCount || !bytes.Equal(zoneRange(got).Min, zoneRange(want).Min) || !bytes.Equal(zoneRange(got).Max, zoneRange(want).Max) {
					return fmt.Errorf("the ZoneMap of the column %d of a Row Group of the file %x is %+v, want %+v", c.ID, pv.Hash(), got, want)
				}
			}
		}
	}
	return nil
}

// checkDisks checks that the two disks hold the same files with the same
// bytes, and that the Store under test holds the live files of the model
// and the files of the held Snapshots, and no other.
func (r *cmRun) checkDisks() error {
	var lists [2][]string
	for i, d := range r.disks {
		names, err := d.List(testDir)
		if err != nil {
			return err
		}
		lists[i] = names
	}
	if !slices.Equal(lists[0], lists[1]) {
		return fmt.Errorf("the twin stores hold the files %v and %v", lists[0], lists[1])
	}
	for _, name := range lists[0] {
		a, err := readFile(r.disks[0], filepath.Join(testDir, name))
		if err != nil {
			return err
		}
		b, err := readFile(r.disks[1], filepath.Join(testDir, name))
		if err != nil {
			return err
		}
		if !bytes.Equal(a, b) {
			return fmt.Errorf("the twin stores hold other bytes in the file %s", name)
		}
		if sha256.Sum256(a) != mustParse(name) {
			return fmt.Errorf("the file %s holds bytes of another hash", name)
		}
	}
	live := map[string]int64{}
	var liveBytes int64
	parts := 0
	for _, t := range r.tables {
		for _, f := range t.files {
			live[fileName(f.info.Hash)] = int64(f.info.SizeBytes)
			liveBytes += int64(f.info.SizeBytes)
			parts++
		}
	}
	pinned := map[string]int64{}
	var pinnedBytes int64
	for _, h := range r.held {
		for _, t := range h.tables {
			for _, f := range t.files {
				name := fileName(f.info.Hash)
				if _, ok := live[name]; !ok && pinned[name] == 0 {
					pinned[name] = int64(f.info.SizeBytes)
					pinnedBytes += int64(f.info.SizeBytes)
				}
			}
		}
	}
	for _, name := range lists[0] {
		if _, ok := live[name]; !ok && pinned[name] == 0 {
			return fmt.Errorf("the store holds the file %s, which no table and no snapshot holds", name)
		}
	}
	if len(lists[0]) != len(live)+len(pinned) {
		return fmt.Errorf("the store holds %d files, want %d live and %d pinned", len(lists[0]), len(live), len(pinned))
	}
	st := r.stores[0].Stats()
	if st.SizeBytes != liveBytes+pinnedBytes || st.Parts != parts || st.PinnedBytes != pinnedBytes {
		return fmt.Errorf("the stats are %+v, want %d bytes, %d files, and %d pinned bytes", st, liveBytes+pinnedBytes, parts, pinnedBytes)
	}
	return nil
}

func mustParse(name string) [sha256.Size]byte {
	h, _ := ParseName(name)
	return h
}

// readFile returns the bytes of the file name of fsys.
func readFile(fsys vfs.FS, name string) ([]byte, error) {
	f, err := fsys.Open(name)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	b := make([]byte, st.Size())
	_, err = f.ReadAt(b, 0)
	return b, errors.Join(err, f.Close())
}

// pattern gives the values of a column of the rows of a seal from their Row
// IDs, so that a seal of thousands of rows takes a few choices. Its modes
// reach each encoding: narrow and wide integers, ALP and raw floats,
// dictionary, plain, and oversized strings, and NULL values.
type pattern struct {
	nullEvery uint64
	mode      int
	base      uint64
	salt      uint64
}

func drawPattern(src *choice.Source) pattern {
	return pattern{nullEvery: choice.Pick(src, []uint64{0, 4, 1, 2}), mode: src.IntN(3), base: src.Uint64N(1 << 20), salt: src.Uint64N(1 << 32)}
}

// mix returns a hash of x.
func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// value returns the value of the column of the kind k at the row rowID.
func (p pattern) value(k colpart.Kind, rowID uint64) colpart.Value {
	h := mix(rowID ^ p.salt)
	if p.nullEvery > 0 && (h>>40)%p.nullEvery == 0 {
		return colpart.Value{Null: true}
	}
	var v colpart.Value
	switch k {
	case colpart.KindBool:
		v.Bool = []bool{h&1 == 1, true, rowID%2 == 0}[p.mode]
	case colpart.KindInt64:
		v.Int64 = []int64{int64(p.base) + int64(h%16), int64(h), int64(rowID)*1000 - int64(p.base)}[p.mode]
	case colpart.KindUint64:
		v.Uint64 = []uint64{p.base + h%16, h, p.base<<20 + rowID}[p.mode]
	case colpart.KindFloat64:
		v.Float64 = []float64{float64(int64(h%100_000)-50_000) / 100, math.Float64frombits(h &^ (0x7ff << 52)), float64(rowID) / 2}[p.mode]
		if h%13 == 0 {
			v.Float64 = math.Copysign(0, -1)
		}
	case colpart.KindDecimal:
		v.Decimal = colpart.Decimal128{Hi: int64(h%3) - 1, Lo: []uint64{p.base + h%8, h, rowID}[p.mode]}
	case colpart.KindBytes16:
		v.Bytes16 = [16]byte{byte(h % 4), byte(p.base), byte(rowID >> uint(8*p.mode))}
	case colpart.KindString:
		switch {
		case h%17 == 0:
			v.String = []byte{}
		case p.mode == 0:
			v.String = fmt.Appendf(nil, "d%d", h%3)
		case p.mode == 1:
			v.String = fmt.Appendf(nil, "u%x-%d", h, p.base)
		case h%5 == 0:
			v.String = bytes.Repeat([]byte{byte('a' + h%26)}, colpart.MaxStringBytes+1+int(h%100))
		default:
			v.String = fmt.Appendf(nil, "s%d", h%1000)
		}
	case colpart.KindInvalid:
	}
	return v
}

// columnarModelSeeds is the number of seeds of TestColumnarModel.
const columnarModelSeeds = 12

// TestColumnarModel runs the model test from many seeds. A failing run
// shrinks to a small one, and the message gives its bytes for a seed of
// FuzzColumnarModel. The seeds must reach each kind of step and each shape
// of the data, so that a pass means something.
func TestColumnarModel(t *testing.T) {
	var total cmCoverage
	for seed := range uint64(columnarModelSeeds) {
		src := choice.FromSeed(seed)
		cov, err := runColumnarModel(src, cmMaxSteps, false)
		if err != nil {
			reportShrunk(t, fmt.Sprintf("seed %d", seed), src.Encode(), err, func(s *choice.Source) error {
				_, err := runColumnarModel(s, cmMaxSteps, false)
				return err
			})
			return
		}
		total.add(cov)
	}
	for name, n := range map[string]int{
		"seal": total.seals, "rewrite": total.rewrites, "discard": total.discards, "added column": total.adds,
		"dropped column": total.drops, "held snapshot": total.holds, "released snapshot": total.releases, "open": total.reopens,
		"file of many Row Groups": total.multiGroup, "build of many files": total.multiFile, "pruned Row Group": total.pruned,
		"rewrite of no row": total.emptyRewrite, "rewrite of many files": total.mergedFiles, "range of Row IDs": total.tenantRanges,
		"rewrite of the same bytes": total.sameFile, "chunk of few STRING values": total.dict, "chunk with an oversized value": total.oversized,
		"chunk of NULL values": total.allNull,
	} {
		if n == 0 {
			t.Errorf("no seed reached a %s", name)
		}
	}
}

// reportShrunk shrinks the failing run input and fails the test with the
// smallest failing run that it found.
func reportShrunk(t *testing.T, name string, input []byte, err error, run func(*choice.Source) error) {
	t.Helper()
	res := choice.Shrink(input, 3000, func(s *choice.Source) bool { return run(s) != nil })
	small := run(choice.FromBytes(res.Input))
	t.Fatalf("%s: %v\nit shrinks in %d runs to the input %x, which fails with: %v", name, err, res.Runs, res.Input, small)
}

func (c *cmCoverage) add(o cmCoverage) {
	c.seals += o.seals
	c.rewrites += o.rewrites
	c.discards += o.discards
	c.adds += o.adds
	c.drops += o.drops
	c.holds += o.holds
	c.releases += o.releases
	c.reopens += o.reopens
	c.multiGroup += o.multiGroup
	c.multiFile += o.multiFile
	c.oversized += o.oversized
	c.dict += o.dict
	c.allNull += o.allNull
	c.pruned += o.pruned
	c.emptyRewrite += o.emptyRewrite
	c.sameFile += o.sameFile
	c.mergedFiles += o.mergedFiles
	c.tenantRanges += o.tenantRanges
}

// TestColumnarModelFindsAFault runs the model test with rewrites whose
// filter keeps each row, while the model leaves out the rows of the filter.
// The model test must see the difference, and shrink it to a run of a few
// steps. Its runs are short, so that the shrinker runs fast.
func TestColumnarModelFindsAFault(t *testing.T) {
	run := func(s *choice.Source) error {
		_, err := runColumnarModel(s, 8, true)
		return err
	}
	for seed := range uint64(4 * columnarModelSeeds) {
		src := choice.FromSeed(seed)
		if run(src) == nil {
			continue
		}
		res := choice.Shrink(src.Encode(), 1000, func(s *choice.Source) bool { return run(s) != nil })
		err := run(choice.FromBytes(res.Input))
		var step int
		if err == nil {
			t.Fatalf("the shrunk input %x does not fail", res.Input)
		}
		if _, serr := fmt.Sscanf(err.Error(), "step %d:", &step); serr != nil || step > 4 {
			t.Fatalf("seed %d shrinks in %d runs to the input %x, which fails at a later step than 4: %v", seed, res.Runs, res.Input, err)
		}
		return
	}
	t.Fatal("no seed found the fault of the rewrites")
}

// FuzzColumnarModel runs the model test with the choices of the fuzz input.
// A run takes milliseconds, and the minimizer of the fuzzer runs a new input
// many times before it counts it: -fuzzminimizetime=20x keeps the fuzzer
// fast.
func FuzzColumnarModel(f *testing.F) {
	for seed := range uint64(2) {
		src := choice.FromSeed(seed)
		if _, err := runColumnarModel(src, cmMaxSteps, false); err != nil {
			f.Fatalf("seed %d: %v", seed, err)
		}
		f.Add(src.Encode())
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := runColumnarModel(choice.FromBytes(data), cmMaxSteps, false); err != nil {
			t.Fatal(err)
		}
	})
}
