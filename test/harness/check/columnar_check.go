package check

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The checks of the columnar projection read the state that a server kept
// for each shard at its stop, with the .cpart files of the shard, after the
// committed entries after that state:
//
//   - CL-1: the rows that a reader of the projection reads, for each tenant
//     of each table that is not SHARED, are the rows of the KV Store. A
//     reader takes a row of a .cpart file when its Row ID is above the
//     purged_up_to_row_id of its tenant, at the sealed_row_id or below it,
//     and not marked, and takes each other row from the KV Store: so each
//     row of the KV Store at the sealed_row_id or below it that no mark
//     names is in exactly one file, with its primary key, its Row ID, and
//     the value of each column that the file holds. A SHARED table has no
//     file.
//   - CL-3: the name of each .cpart file is the SHA-256 digest of its
//     bytes, and the bytes of a file whose rows the KV Store still holds as
//     they were sealed are the bytes that a new encode of those rows gives.
//   - CL-4: the directory of the Columnar Store holds no temporary file and
//     no .cpart file that the state does not name, no file holds rows of a
//     tenant whose projection is gone or of a table that is gone, and a file
//     that holds rows that a PURGE TENANT or a TRUNCATE TABLE deleted
//     carries the time of the deletion, from which a rewrite removes them.
//
// CL-2 needs no check of its own here: the digest of a state skips the keys
// of the projection, and CheckReplay compares the state with its .cpart
// files against the replay of the committed entries from the empty state,
// which has none. The history check runs each read against the state of its
// snapshot, while the steps of the projection seal and rewrite under it.

// columnarViolation returns a violation of the invariant inv of the
// columnar projection.
func columnarViolation(inv, format string, args ...any) history.Violation {
	return history.Violation{Check: history.CheckNameColumnar, Invariant: inv, Message: fmt.Sprintf(format, args...)}
}

// ColumnarStoreDir is the directory of the Columnar Store in the directory
// of a shard.
const ColumnarStoreDir = "columnar"

// The suffixes of the names of the files of a Columnar Store.
const (
	CpartSuffix    = ".cpart"
	CpartTmpSuffix = ".cpart.tmp"
)

// ColumnarFiles is what the directory of the Columnar Store of a shard
// holds on the disk: the names of its temporary files, and its .cpart files
// by the hash in their names.
type ColumnarFiles struct {
	tmp   []string
	parts map[[sha256.Size]byte]string
}

// ReadColumnarFiles reads the directory of the Columnar Store of the shard
// shardID in shardDir, before a start opens it, and returns its files and
// the violations of CL-3 of the names of the .cpart files.
func ReadColumnarFiles(shardID, shardDir string) (ColumnarFiles, []history.Violation, error) {
	files := ColumnarFiles{parts: map[[sha256.Size]byte]string{}}
	dir := filepath.Join(shardDir, ColumnarStoreDir)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return files, nil, nil
	}
	if err != nil {
		return files, nil, fmt.Errorf("read the directory of the Columnar Store of shard %q: %w", shardID, err)
	}
	var vs []history.Violation
	for _, e := range entries {
		name := e.Name()
		switch {
		case strings.HasSuffix(name, CpartTmpSuffix):
			files.tmp = append(files.tmp, name)
		case strings.HasSuffix(name, CpartSuffix):
			b, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				return files, nil, fmt.Errorf("read the .cpart file %s of shard %q: %w", name, shardID, err)
			}
			sum := sha256.Sum256(b)
			if want := hex.EncodeToString(sum[:]) + CpartSuffix; name != want {
				vs = append(vs, columnarViolation("CL-3", "shard %q has the .cpart file %s, whose bytes have the SHA-256 digest %s", shardID, name, want))
				continue
			}
			files.parts[sum] = name
		}
	}
	return files, vs, nil
}

// CheckColumnarShard checks the projection of the shard shardID, whose
// Machine m is open on the state of the shard, after the committed entries
// after it. files is what the directory of its Columnar Store held before
// the open.
func CheckColumnarShard(shardID ids.ShardID, m *statemachine.Machine, files ColumnarFiles) ([]history.Violation, error) {
	var vs []history.Violation
	add := func(inv, format string, args ...any) {
		vs = append(vs, columnarViolation(inv, "shard %q: "+format, append([]any{shardID}, args...)...))
	}
	for _, name := range files.tmp {
		add("CL-4", "the Columnar Store holds the temporary file %s after a stop", name)
	}
	parts := map[[sha256.Size]byte]statemachine.ColumnarPart{}
	for _, p := range m.ColumnarParts() {
		parts[p.Hash] = p
	}
	for _, h := range slices.SortedFunc(maps.Keys(files.parts), compareHashes) {
		if _, ok := parts[h]; !ok {
			add("CL-4", "the Columnar Store holds the .cpart file %s, which the state does not name", files.parts[h])
		}
	}
	v, err := m.Views().View()
	if err != nil {
		return nil, err
	}
	defer func() { _ = v.Close() }()
	defs, err := tableDefsOf(v)
	if err != nil {
		return nil, err
	}
	byTable := map[uint64][][sha256.Size]byte{}
	for _, h := range slices.SortedFunc(maps.Keys(parts), compareHashes) {
		byTable[uint64(parts[h].TableID)] = append(byTable[uint64(parts[h].TableID)], h)
	}
	for _, id := range slices.Sorted(maps.Keys(byTable)) {
		if defs[id] == nil {
			add("CL-4", "the state names %d .cpart files of the table %d, which is gone", len(byTable[id]), id)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(defs)) {
		def := defs[id]
		if def.Shared {
			if n := len(v.TableProjection(ids.ObjectID(id)).Parts()); n > 0 {
				add("CL-1", "the SHARED table %d has %d .cpart files, and a SHARED table has no projection", id, n)
			}
			continue
		}
		tvs, err := checkTableProjection(v, def, parts)
		if err != nil {
			return nil, fmt.Errorf("shard %q, table %d: %w", shardID, id, err)
		}
		for _, tv := range tvs {
			tv.Message = fmt.Sprintf("shard %q, table %d: %s", shardID, id, tv.Message)
			vs = append(vs, tv)
		}
	}
	return vs, nil
}

// compareHashes orders two hashes by their bytes.
func compareHashes(a, b [sha256.Size]byte) int { return bytes.Compare(a[:], b[:]) }

// tableDefsOf returns the definition of each table in the catalog of v, by
// its ID.
func tableDefsOf(v *statemachine.View) (map[uint64]*catalog.Table, error) {
	out := map[uint64]*catalog.Table{}
	span := keyspace.DescriptorSpan()
	err := v.Scan(span.Start, span.End, func(key, value []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		d, err := catalog.DecodeDescriptor(id, value)
		if err != nil {
			return err
		}
		if t, ok := d.(*catalog.Table); ok {
			out[uint64(id)] = t
		}
		return nil
	})
	return out, err
}

// colTenantState is the projection of one tenant of a table: its watermark
// and its marks, and the tenant part of the keys of its rows.
type colTenantState struct {
	tn             keyspace.Tenant
	prefix         []byte
	hasWatermark   bool
	sealed, purged uint64
	marks          *bitmap.RoaringBitmap
}

// used reports whether a reader takes the row rowID of the tenant from a
// .cpart file.
func (t *colTenantState) used(rowID uint64) bool {
	return rowID > t.purged && rowID <= t.sealed && !t.marks.Contains(rowID)
}

// fileRow is one row of a .cpart file, with the values of its columns by
// their IDs.
type fileRow struct {
	part    [sha256.Size]byte
	enc     string
	rowID   uint64
	pk      []byte
	kvBytes uint32
	values  map[uint64]projValue
}

// projValue is a value of a column of a .cpart file, in a form that
// compares with ==.
type projValue struct {
	null, oversized bool
	kind            colpart.Kind
	scale           uint8
	i               int64
	u               uint64
	f               uint64
	dec             colpart.Decimal128
	b16             [16]byte
	s               string
}

// filePart is a .cpart file of a table: its columns and its rows, in their
// order in the file.
type filePart struct {
	hash [sha256.Size]byte
	cols []colpart.Column
	rows []*fileRow
}

// checkTableProjection checks the projection of the table def in the state
// of v, whose live .cpart files are parts.
func checkTableProjection(v *statemachine.View, def *catalog.Table, parts map[[sha256.Size]byte]statemachine.ColumnarPart) ([]history.Violation, error) {
	var vs []history.Violation
	add := func(inv, format string, args ...any) { vs = append(vs, columnarViolation(inv, format, args...)) }
	id, typeID := def.ID, def.TenantTypeID()
	tenants := map[string]*colTenantState{}
	group := tablekey.TableRowGroupSpan(id).Start
	tenantOf := func(tn keyspace.Tenant) (*colTenantState, error) {
		prefix, err := tablekey.TableRowPrefix(id, tn)
		if err != nil {
			return nil, err
		}
		enc := string(prefix[len(group):])
		if t := tenants[enc]; t != nil {
			return t, nil
		}
		marks, err := v.ColumnarMarks(id, tn)
		if err != nil {
			return nil, err
		}
		t := &colTenantState{tn: tn, prefix: prefix, marks: marks}
		tenants[enc] = t
		return t, nil
	}
	span := tablekey.ColumnarWatermarkGroupSpan(id)
	err := v.Scan(span.Start, span.End, func(key, _ []byte) error {
		_, tn, err := tablekey.DecodeColumnarWatermarkKey(key, typeID)
		if err != nil {
			return err
		}
		t, err := tenantOf(tn)
		if err != nil {
			return err
		}
		wm, err := v.ColumnarWatermark(id, tn)
		if err != nil {
			return err
		}
		t.hasWatermark, t.sealed, t.purged = true, wm.GetSealedRowId(), wm.GetPurgedUpToRowId()
		return nil
	})
	if err != nil {
		return nil, err
	}
	files, err := readTableParts(v, def)
	if err != nil {
		return []history.Violation{columnarViolation("CL-1", "a .cpart file of the table does not read: %v", err)}, nil
	}
	if len(files) == 0 && len(tenants) == 0 {
		return nil, nil
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def})
	want, _ := projectedColumns(def)
	sized := codec.SealedSizes(def)
	// seen holds the rows of the files that a reader takes, by the tenant
	// part and the Row ID.
	seen := map[string]map[uint64]*fileRow{}
	for _, f := range files {
		meta := parts[f.hash].Meta
		whole := true
		for _, r := range f.rows {
			t := tenants[r.enc]
			switch {
			case t == nil || !t.hasWatermark:
				add("CL-4", "the .cpart file %x holds the row %d of a tenant whose projection is gone", f.hash, r.rowID)
				whole = false
				continue
			case r.rowID <= t.purged:
				if meta.GetOldestDeletedAtMicros() == 0 {
					add("CL-4", "the .cpart file %x holds the row %d of a tenant whose rows up to the Row ID %d a purge or a truncate deleted, and does not carry the time of the deletion", f.hash, r.rowID, t.purged)
				}
				whole = false
				continue
			case !t.used(r.rowID):
				whole = false
				continue
			}
			if seen[r.enc] == nil {
				seen[r.enc] = map[uint64]*fileRow{}
			}
			if prev := seen[r.enc][r.rowID]; prev != nil {
				add("CL-1", "the row %d of the tenant %s is in the .cpart files %x and %x", r.rowID, describeTenantOf(t.tn), prev.part, f.hash)
				whole = false
				continue
			}
			seen[r.enc][r.rowID] = r
			ok, err := checkFileRow(v, tbl, t, r, sized, add)
			if err != nil {
				return nil, err
			}
			whole = whole && ok
		}
		if whole && slices.Equal(f.cols, want) && sized {
			h, err := encodeAgain(v, tbl, def, f, tenants)
			if err != nil {
				return nil, err
			}
			if h != f.hash {
				add("CL-3", "a new encode of the rows of the .cpart file %x from the KV Store gives the file %x", f.hash, h)
			}
		}
	}
	for _, enc := range slices.Sorted(maps.Keys(tenants)) {
		t := tenants[enc]
		if t.sealed == 0 {
			continue
		}
		lower, err := tablekey.RowIdMapKey(id, t.tn, 1)
		if err != nil {
			return nil, err
		}
		upper, err := tablekey.RowIdMapKey(id, t.tn, ids.RowID(t.sealed+1))
		if err != nil {
			return nil, err
		}
		err = v.Scan(lower, upper, func(key, pk []byte) error {
			_, _, rowID, err := tablekey.DecodeRowIdMapKey(key, typeID)
			if err != nil {
				return err
			}
			if t.marks.Contains(uint64(rowID)) || seen[enc][uint64(rowID)] != nil {
				return nil
			}
			if rowID <= ids.RowID(t.purged) {
				add("CL-1", "the row %d of the tenant %s, with the key %x, is at the sealed Row ID %d or below it, no mark names it, and it is at the purged Row ID %d or below it, so that no reader reads it", rowID, describeTenantOf(t.tn), pk, t.sealed, t.purged)
				return nil
			}
			add("CL-1", "the row %d of the tenant %s, with the key %x, is at the sealed Row ID %d or below it, no mark names it, and no .cpart file holds it", rowID, describeTenantOf(t.tn), pk, t.sealed)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return vs, nil
}

// describeTenantOf names the tenant tn in a message.
func describeTenantOf(tn keyspace.Tenant) string {
	if id, ok := tn.ID(); ok {
		return fmt.Sprintf("%q of the tenant type %d", id, tn.TypeID())
	}
	return "of no tenant"
}

type viewLookup struct {
	v *statemachine.View
}

func (l viewLookup) Lookup(key []byte) ([]byte, bool, error) {
	return l.v.Get(key)
}

// checkFileRow checks the row r of a .cpart file, which a reader takes,
// against the row of the KV Store with its key: the row exists with the
// Row ID of r, and each column that the file holds has the value of the
// row. With sized, the file also holds the size of the row. It reports
// whether the row of the KV Store has the Row ID and the values of r, so
// that a new encode of the row from the KV Store gives the row of the file
// but for its size.
func checkFileRow(v *statemachine.View, tbl codec.Table, t *colTenantState, r *fileRow, sized bool, add func(inv, format string, args ...any)) (bool, error) {
	key := append(slices.Clip(t.prefix), r.pk...)
	value, found, err := v.Get(key)
	if err != nil {
		return false, err
	}
	if !found {
		add("CL-1", "a .cpart file holds the row %d of the tenant %s, with the key %x, which the KV Store does not hold, and no mark names it", r.rowID, describeTenantOf(t.tn), key)
		return false, nil
	}
	nb := codec.NewNeed(len(tbl.Def.Columns))
	for i, c := range tbl.Def.Columns {
		got, ok := r.values[uint64(c.ID)]
		vt := c.Type.ValueType()
		if ok && projectedKind(vt.Kind()) == got.kind && uint8(vt.Scale()) == got.scale {
			nb.Value(i)
		}
	}
	st, err := tbl.DecodeStored(key, value)
	if err != nil {
		return false, err
	}
	kv, err := st.Row(viewLookup{v: v}, nb.Build())
	if err != nil {
		return false, err
	}
	row, rowID := kv.Values(), kv.RowID()
	if uint64(rowID) != r.rowID {
		add("CL-1", "a .cpart file holds the row %d of the tenant %s, with the key %x, whose row in the KV Store has the Row ID %d", r.rowID, describeTenantOf(t.tn), key, rowID)
		return false, nil
	}
	same := true
	for i, c := range tbl.Def.Columns {
		got, ok := r.values[uint64(c.ID)]
		vt := c.Type.ValueType()
		if !ok || projectedKind(vt.Kind()) != got.kind || uint8(vt.Scale()) != got.scale {
			// A file of the definition before a change of the type of
			// the column holds values of another kind.
			continue
		}
		want, err := kvProjValue(row[i], got.kind, got.scale)
		if err != nil {
			add("CL-1", "the column %s of the row %d of the tenant %s: %v", c.Name, r.rowID, describeTenantOf(t.tn), err)
			same = false
			continue
		}
		if want != got {
			add("CL-1", "a .cpart file holds the value %+v of the column %s of the row %d of the tenant %s, and the KV Store holds %+v", got, c.Name, r.rowID, describeTenantOf(t.tn), want)
			same = false
		}
	}
	if sized {
		if want := uint32(account.RowMemorySize(int(rowvalue.CountedSize(key, value)), row)); r.kvBytes != want {
			add("CL-1", "a .cpart file holds the size %d of the row %d of the tenant %s, whose row in the KV Store has the size %d", r.kvBytes, r.rowID, describeTenantOf(t.tn), want)
		}
	}
	return same, nil
}

// projectedColumns returns the columns of def that a projection holds, in
// increasing order of their IDs, with the position of each in a row. A
// column of a type that a .cpart file holds no value of is not in it.
func projectedColumns(def *catalog.Table) ([]colpart.Column, []int) {
	var cols []colpart.Column
	var pos []int
	for i, c := range def.Columns {
		t := c.Type.ValueType()
		k := projectedKind(t.Kind())
		if k == colpart.KindInvalid {
			continue
		}
		cols = append(cols, colpart.Column{ID: uint64(c.ID), Kind: k, Scale: uint8(t.Scale())})
		pos = append(pos, i)
	}
	order := make([]int, len(cols))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int { return int(cols[a].ID) - int(cols[b].ID) })
	outCols, outPos := make([]colpart.Column, len(cols)), make([]int, len(cols))
	for i, j := range order {
		outCols[i], outPos[i] = cols[j], pos[j]
	}
	return outCols, outPos
}

// projectedKind returns the kind of the values of a column of the kind k
// in a .cpart file, or KindInvalid for a kind that a file holds no value
// of.
func projectedKind(k types.Kind) colpart.Kind {
	switch k {
	case types.Bool:
		return colpart.KindBool
	case types.Int64, types.Timestamp, types.Date, types.Interval:
		return colpart.KindInt64
	case types.Uint64:
		return colpart.KindUint64
	case types.Float64:
		return colpart.KindFloat64
	case types.Decimal:
		return colpart.KindDecimal
	case types.UUID:
		return colpart.KindBytes16
	case types.String:
		return colpart.KindString
	case types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return colpart.KindInvalid
}

// readTableParts reads every row of each .cpart file of the table def in
// the state of v.
func readTableParts(v *statemachine.View, def *catalog.Table) ([]filePart, error) {
	cols := make([]ids.ColumnID, def.MaxColumnID)
	for i := range cols {
		cols[i] = ids.ColumnID(i + 1)
	}
	var out []filePart
	var b colpart.ColBatch
	for _, pv := range v.TableProjection(def.ID).Parts() {
		f := filePart{hash: pv.Hash()}
		for rg := range pv.RowGroups() {
			spans := pv.Tenants(rg)
			rd, err := pv.RowGroup(rg)
			if err != nil {
				return nil, err
			}
			for start := 0; start < rd.Rows(); start += colpart.MaxBatchRows {
				n := min(colpart.MaxBatchRows, rd.Rows()-start)
				if err := rd.Read(&b, start, n, cols, colpart.SysAll); err != nil {
					return nil, err
				}
				if rg == 0 && start == 0 {
					for _, vec := range b.Cols {
						if vec.Kind != colpart.KindInvalid {
							f.cols = append(f.cols, colpart.Column{ID: uint64(vec.ID), Kind: vec.Kind, Scale: vec.Scale})
						}
					}
					slices.SortFunc(f.cols, func(a, b colpart.Column) int { return int(a.ID) - int(b.ID) })
				}
				for i := range n {
					at := uint32(start + i)
					si := slices.IndexFunc(spans, func(s colpart.TenantSpan) bool { return at >= s.StartRow && at < s.StartRow+s.RowCount })
					if si < 0 {
						return nil, fmt.Errorf("the row %d of the Row Group %d of the .cpart file %x is in no span of a tenant", at, rg, f.hash)
					}
					r := &fileRow{part: f.hash, enc: string(spans[si].EncTenant), rowID: uint64(b.RowIDs[i]), pk: slices.Clone(b.PKs.At(i)), kvBytes: b.KVBytes[i], values: map[uint64]projValue{}}
					for _, vec := range b.Cols {
						if vec.Kind != colpart.KindInvalid {
							r.values[uint64(vec.ID)] = vecValue(vec, i)
						}
					}
					f.rows = append(f.rows, r)
				}
			}
		}
		out = append(out, f)
	}
	return out, nil
}

// vecValue returns the value of the row i of the column vec of a batch.
func vecValue(vec *colpart.Vec, i int) projValue {
	pv := projValue{kind: vec.Kind, scale: vec.Scale}
	switch {
	case vec.Nulls.Test(i):
		pv.null = true
		return pv
	case vec.Oversized.Test(i):
		pv.oversized = true
		return pv
	}
	switch vec.Kind {
	case colpart.KindBool:
		pv.i = int64(BoolInt(vec.Bools[i]))
	case colpart.KindInt64:
		pv.i = vec.Int64s[i]
	case colpart.KindUint64:
		pv.u = vec.Uint64s[i]
	case colpart.KindFloat64:
		pv.f = math.Float64bits(vec.Float64s[i])
	case colpart.KindDecimal:
		pv.dec = vec.Decimals[i]
	case colpart.KindBytes16:
		pv.b16 = vec.Bytes16[i]
	case colpart.KindString:
		pv.s = string(vec.Strings.At(i))
	case colpart.KindInvalid:
	}
	return pv
}

// kvProjValue returns the value of a .cpart file of the kind kind and the
// scale scale for the value x of a row of the KV Store.
func kvProjValue(x types.Value, kind colpart.Kind, scale uint8) (projValue, error) {
	cv, err := columnarValue(x, kind, scale)
	if err != nil {
		return projValue{}, err
	}
	pv := projValue{kind: kind, scale: scale}
	switch {
	case cv.Null:
		pv.null = true
		return pv, nil
	case kind == colpart.KindString && len(cv.String) > colpart.MaxStringBytes:
		pv.oversized = true
		return pv, nil
	}
	switch kind {
	case colpart.KindBool:
		pv.i = int64(BoolInt(cv.Bool))
	case colpart.KindInt64:
		pv.i = cv.Int64
	case colpart.KindUint64:
		pv.u = cv.Uint64
	case colpart.KindFloat64:
		pv.f = math.Float64bits(cv.Float64)
	case colpart.KindDecimal:
		pv.dec = cv.Decimal
	case colpart.KindBytes16:
		pv.b16 = cv.Bytes16
	case colpart.KindString:
		pv.s = string(cv.String)
	case colpart.KindInvalid:
	}
	return pv, nil
}

// columnarValue returns the value of a column of the kind kind and the
// scale scale of a .cpart file for the value x of a row.
func columnarValue(x types.Value, kind colpart.Kind, scale uint8) (colpart.Value, error) {
	if x.IsNull() {
		return colpart.Value{Null: true}, nil
	}
	var out colpart.Value
	got := projectedKind(x.Kind())
	if got != kind {
		return out, fmt.Errorf("the value of the kind %s is not of the kind %d of the file", x.Kind(), kind)
	}
	switch x.Kind() {
	case types.Bool:
		out.Bool = x.AsBool()
	case types.Int64:
		out.Int64 = x.AsInt64()
	case types.Timestamp:
		out.Int64 = x.AsTimestamp().Micros()
	case types.Date:
		out.Int64 = int64(x.AsDate().Days())
	case types.Interval:
		out.Int64 = x.AsInterval().Micros()
	case types.Uint64:
		out.Uint64 = x.AsUint64()
	case types.Float64:
		out.Float64 = x.AsFloat64()
	case types.Decimal:
		hi, lo, ok := x.AsDecimal().Unscaled(int(scale))
		if !ok {
			return out, fmt.Errorf("the DECIMAL value does not fit the scale %d", scale)
		}
		out.Decimal = colpart.Decimal128{Hi: hi, Lo: lo}
	case types.UUID:
		out.Bytes16 = [16]byte(x.AsUUID())
	case types.String:
		out.String = []byte(x.AsString())
	case types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
		return out, fmt.Errorf("a .cpart file holds no value of the kind %s", x.Kind())
	default:
		return out, fmt.Errorf("a .cpart file holds no value of the kind %s", x.Kind())
	}
	return out, nil
}

// encodeAgain encodes the rows of the .cpart file f of the table def
// again, from the rows of the KV Store with their keys, in a new Columnar
// Store, and returns the hash of the file that it writes. The KV Store
// holds each row of f as it was sealed.
func encodeAgain(v *statemachine.View, tbl codec.Table, def *catalog.Table, f filePart, tenants map[string]*colTenantState) ([sha256.Size]byte, error) {
	var none [sha256.Size]byte
	store, err := columnar.Open(vfs.NewMem(), "columnar", nil, columnar.Options{})
	if err != nil {
		return none, err
	}
	cols, pos := projectedColumns(def)
	i := 0
	built, err := store.BuildSeal(ids.ObjectID(def.ID), cols, func(r *colpart.Row) (bool, error) {
		if i == len(f.rows) {
			return false, nil
		}
		fr := f.rows[i]
		i++
		key := append(slices.Clip(tenants[fr.enc].prefix), fr.pk...)
		value, found, err := v.Get(key)
		if err != nil {
			return false, err
		}
		if !found {
			return false, fmt.Errorf("the row %d with the key %x is gone", fr.rowID, key)
		}
		st, err := tbl.DecodeStored(key, value)
		if err != nil {
			return false, err
		}
		kv, err := st.Row(viewLookup{v: v}, codec.NewNeed(len(tbl.Def.Columns)).Values(pos).Build())
		if err != nil {
			return false, err
		}
		row := kv.Values()
		r.EncTenant, r.RowID, r.PK = []byte(fr.enc), ids.RowID(fr.rowID), fr.pk
		r.KVBytes = uint32(account.RowMemorySize(int(rowvalue.CountedSize(key, value)), row))
		r.Values = r.Values[:0]
		for j, c := range cols {
			if m, isMark := st.Mark(ids.ColumnID(c.ID)); isMark && c.Kind == colpart.KindString && m.HasPrefix {
				r.Values = append(r.Values, colpart.Value{Oversized: true, String: slices.Clone(m.StringPrefix[:])})
				continue
			}
			cv, err := columnarValue(row[pos[j]], c.Kind, c.Scale)
			if err != nil {
				return false, err
			}
			r.Values = append(r.Values, cv)
		}
		return true, nil
	})
	var h [sha256.Size]byte
	if err == nil && len(built) == 1 {
		h = built[0].Hash
	} else if err == nil {
		err = fmt.Errorf("a new encode of the rows of the .cpart file %x wrote %d files, want 1", f.hash, len(built))
	}
	var hashes [][sha256.Size]byte
	for _, p := range built {
		hashes = append(hashes, p.Hash)
	}
	return h, errors.Join(err, store.Discard(hashes), store.Close())
}

// BoolInt returns 1 for true and 0 for false, the count of a scene that
// happened or did not.
func BoolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
