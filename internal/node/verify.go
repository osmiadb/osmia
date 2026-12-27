package node

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// Compile-time check: the KV engine accepts the 4,096-byte user key limit plus
// the 4-byte big-endian column ID of a row_cell key.
const _ = uint(kv.MaxKeySize - (codec.KeyMaxBytes + 4))

// The check of the state of a shard. The State Machine sums the logical
// state of a View: the keys of the Table / State layer but the keys of the
// projection, and the live events of the Stream layer. It cannot sum the
// .cpart files, which hold only some columns of the rows, and which each
// replica seals and rewrites on its own time. The node knows the encoding of
// the rows, so it checks the projection against the rows: for each table and
// tenant, each row of the .cpart files that a reader of the View reads (not
// marked, and above purged_up_to_row_id) adds its projected tuple to the sum
// H_cpart, and each live row of the Table / State layer that the reader
// takes from the files (not marked, above purged_up_to_row_id, and up to
// sealed_row_id) adds its projected tuple, made from the row, to the sum
// H_kv_sealed. The projected tuple is the table, the tenant part, the Row
// ID, the primary key, the size of the row while the table has the columns
// of its CREATE TABLE (codec.SealedSizes), and the values of the columns
// of the projection that the file holds for the row. The check also reads
// each live .cpart file from the disk again, and checks the SHA-256 of its
// bytes against its name and the checksum of each part of it.
//
// The summary of the state is L + H_cpart - H_kv_sealed in the lattice
// hash, where L is the lattice hash of the logical digest. When the
// projection holds the rows, H_cpart is H_kv_sealed, and the summary is L,
// whatever the files: two replicas that sealed different rows have the same
// summary. A copy in a file that differs from its row, a row that a seal
// left out, and a write that set no mark make H_cpart differ from
// H_kv_sealed, and the summary differ from L.

// ProjectionCheck is the check of the projection of the state of a View.
type ProjectionCheck struct {
	// Cpart and KVSealed are the sums H_cpart and H_kv_sealed.
	Cpart, KVSealed LtHash
	// Files is the number of the .cpart files that the check read, and
	// CpartRows and KVRows the numbers of the tuples of each sum.
	Files             int
	CpartRows, KVRows uint64
}

// Match reports whether the projection holds the rows: H_cpart is
// H_kv_sealed.
func (p ProjectionCheck) Match() bool { return p.Cpart == p.KVSealed }

// StateCheck is the summary of the state of a shard at the LSN of a View.
type StateCheck struct {
	LSN logentry.LSN
	// Logical is the digest L of the logical state.
	Logical statemachine.Digest
	// Projection is the check of the projection.
	Projection ProjectionCheck
	// Summary is L + H_cpart - H_kv_sealed in the lattice hash.
	Summary LtHash
}

// logicalPrefix separates the item of the logical digest in a summary from
// the projected tuples.
var logicalPrefix = []byte("osmia logical state digest\x00")

// SummaryOf returns the summary L + H_cpart - H_kv_sealed of the logical
// digest l and the check of the projection p.
func SummaryOf(l statemachine.Digest, p ProjectionCheck) LtHash {
	s := ltItem(append(slices.Clip(logicalPrefix), l[:]...))
	s.Add(p.Cpart)
	s.Sub(p.KVSealed)
	return s
}

// VerifyShard checks the state of the shard id of n at the LSN of a View
// of it, as VerifyView does.
func (n *Node) VerifyShard(id ids.ShardID) (StateCheck, error) {
	m := n.ShardMachine(id)
	if m == nil {
		return StateCheck{}, fmt.Errorf("check the state of shard %q: the node has no such shard", id)
	}
	v, err := m.Views().View()
	if err != nil {
		return StateCheck{}, fmt.Errorf("check the state of shard %q: %w", id, err)
	}
	c, err := VerifyView(v)
	err = errors.Join(err, v.Close())
	if err != nil {
		return StateCheck{}, fmt.Errorf("check the state of shard %q: %w", id, err)
	}
	return c, nil
}

// VerifyView returns the summary of the state of v. It fails with
// diskerr.ErrDataCorrupted when a .cpart file fails a check: the Columnar
// Store then reports the corruption, which stops the process.
func VerifyView(v *statemachine.View) (StateCheck, error) {
	l, err := v.Digest()
	if err != nil {
		return StateCheck{}, err
	}
	if err := codec.VerifyRowCells(v.Scan, v.Get); err != nil {
		return StateCheck{}, fmt.Errorf("check row_cell entries at LSN %d: %w", v.LSN(), err)
	}
	p, err := VerifyProjection(v)
	if err != nil {
		return StateCheck{}, err
	}
	return StateCheck{LSN: v.LSN(), Logical: l, Projection: p, Summary: SummaryOf(l, p)}, nil
}

// VerifyProjection checks the projection of the state of v, as the
// package documentation says.
func VerifyProjection(v *statemachine.View) (ProjectionCheck, error) {
	var out ProjectionCheck
	tables, err := projectedTables(v)
	if err != nil {
		return out, err
	}
	for _, id := range tables {
		if err := verifyTable(v, id, &out); err != nil {
			return out, fmt.Errorf("check the projection of the table %d at LSN %d: %w", id, v.LSN(), err)
		}
	}
	return out, nil
}

// projectedTables returns the tables that have a .cpart file or a watermark
// in the state of v, in increasing order.
func projectedTables(v *statemachine.View) ([]ids.ObjectID, error) {
	var tables []ids.ObjectID
	add := func(key, _ []byte) error {
		_, group, ok := keyspace.GroupID(key)
		if !ok {
			return diskerr.Corrupted(fmt.Errorf("the key %x of the projection names no table", key))
		}
		if id := ids.ObjectID(group); len(tables) == 0 || tables[len(tables)-1] != id {
			tables = append(tables, id)
		}
		return nil
	}
	if err := v.Scan(keys.ColumnarPart.Tag(), keys.ColumnarPart.End(), add); err != nil {
		return nil, err
	}
	if err := v.Scan(keys.ColumnarWatermark.Tag(), keys.ColumnarWatermark.End(), add); err != nil {
		return nil, err
	}
	slices.Sort(tables)
	return slices.Compact(tables), nil
}

// verifyTenant is what the check knows of a tenant of a table.
type verifyTenant struct {
	tenant         keyspace.Tenant
	prefix         []byte
	sealed, purged ids.RowID
	marks          *bitmap.RoaringBitmap
	// files holds the Row IDs of the rows of the tenant in each file, and
	// the columns of the file.
	files []verifyFile
}

// verifyFile is the rows of a tenant in one file.
type verifyFile struct {
	min, max ids.RowID
	cols     []colpart.Column
}

// verifyTable adds the tuples of the table id in the state of v to out.
func verifyTable(v *statemachine.View, id ids.ObjectID, out *ProjectionCheck) error {
	def, found, err := colproj.TableDef(v, id)
	if err == nil && !found {
		err = errors.New("the table has no descriptor")
	}
	if err != nil {
		return diskerr.Corrupted(fmt.Errorf("the projection names a table that has no definition: %w", err))
	}
	proj := colproj.New(def)
	cols, fill := proj.Columns(), proj.Fill
	// The size that a file holds for a row is the size of the row in the
	// state of the table when the seal or the rewrite ran. After a change of
	// the columns it is not the size that the row has now, and a reader
	// does not use it, so the tuples leave it out.
	sizes := codec.SealedSizes(def)
	typeID := def.TenantTypeID()
	rowsStart := tablekey.TableRowGroupSpan(id).Start
	tenants := map[string]*verifyTenant{}
	tenantOf := func(enc []byte) (*verifyTenant, error) {
		if t := tenants[string(enc)]; t != nil {
			return t, nil
		}
		prefix := append(slices.Clip(rowsStart), enc...)
		_, tn, _, err := tablekey.DecodeTableRowPrefix(prefix, typeID)
		if err != nil {
			return nil, diskerr.Corrupted(err)
		}
		wm, err := v.ColumnarWatermark(id, tn)
		if err != nil {
			return nil, err
		}
		marks, err := v.ColumnarMarks(id, tn)
		if err != nil {
			return nil, err
		}
		t := &verifyTenant{tenant: tn, prefix: prefix, sealed: ids.RowID(wm.GetSealedRowId()), purged: ids.RowID(wm.GetPurgedUpToRowId()), marks: marks}
		tenants[string(enc)] = t
		return t, nil
	}
	var buf []byte
	for _, p := range v.TableProjection(id).Parts() {
		out.Files++
		fileCols, err := columnar.FileColumns(p)
		if err != nil {
			return err
		}
		spans := map[string]verifyFile{}
		for rg := range p.RowGroups() {
			for _, ts := range p.Tenants(rg) {
				f, ok := spans[string(ts.EncTenant)]
				if !ok {
					f = verifyFile{min: ts.MinRowID, max: ts.MaxRowID, cols: fileCols}
				}
				f.min, f.max = min(f.min, ts.MinRowID), max(f.max, ts.MaxRowID)
				spans[string(ts.EncTenant)] = f
			}
		}
		for enc, f := range spans {
			t, err := tenantOf([]byte(enc))
			if err != nil {
				return err
			}
			t.files = append(t.files, f)
		}
		err = columnar.Scrub(p, cols, func(r *colpart.Row, present []bool) error {
			t, err := tenantOf(r.EncTenant)
			if err != nil {
				return err
			}
			if r.RowID <= t.purged || t.marks.Contains(uint64(r.RowID)) {
				return nil
			}
			buf = appendTuple(buf[:0], id, r, sizes, cols, present)
			out.Cpart.AddItem(buf)
			out.CpartRows++
			return nil
		})
		if err != nil {
			return err
		}
	}
	span := tablekey.ColumnarWatermarkGroupSpan(id)
	err = v.Scan(span.Start, span.End, func(key, _ []byte) error {
		_, tn, err := tablekey.DecodeColumnarWatermarkKey(key, typeID)
		if err != nil {
			return diskerr.Corrupted(err)
		}
		prefix, err := tablekey.TableRowPrefix(id, tn)
		if err != nil {
			return err
		}
		_, err = tenantOf(prefix[len(rowsStart):])
		return err
	})
	if err != nil {
		return err
	}
	for _, enc := range slices.Sorted(maps.Keys(tenants)) {
		t := tenants[enc]
		if t.sealed <= t.purged {
			continue
		}
		lower, err := tablekey.RowIdMapKey(id, t.tenant, t.purged+1)
		if err != nil {
			return err
		}
		upper, err := tablekey.RowIdMapKey(id, t.tenant, t.sealed+1)
		if err != nil {
			return err
		}
		var r colpart.Row
		present := make([]bool, len(cols))
		err = v.Scan(lower, upper, func(mapKey, pk []byte) error {
			_, _, rowID, err := tablekey.DecodeRowIdMapKey(mapKey, typeID)
			if err != nil {
				return diskerr.Corrupted(err)
			}
			if t.marks.Contains(uint64(rowID)) {
				return nil
			}
			key := append(slices.Clip(t.prefix), pk...)
			value, found, err := v.Get(key)
			if err != nil {
				return err
			}
			if !found {
				return diskerr.Corrupted(fmt.Errorf("the row ID map names the row %d, whose key %x has no row", rowID, key))
			}
			r = colpart.Row{EncTenant: []byte(enc), RowID: rowID, PK: pk, Values: r.Values[:0]}
			if _, err := fill(&r, key, value); err != nil {
				return err
			}
			t.mask(rowID, cols, r.Values, present)
			buf = appendTuple(buf[:0], id, &r, sizes, cols, present)
			out.KVSealed.AddItem(buf)
			out.KVRows++
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// mask sets present to the columns of cols whose values values a file of
// the tenant would hold for the row rowID: the columns that the file whose
// rows span rowID has with the same kind, but an oversized STRING value. A
// row that no file spans holds each column.
func (t *verifyTenant) mask(rowID ids.RowID, cols []colpart.Column, values []colpart.Value, present []bool) {
	var fileCols []colpart.Column
	known := false
	for _, f := range t.files {
		if f.min <= rowID && rowID <= f.max {
			fileCols, known = f.cols, true
			break
		}
	}
	for j, c := range cols {
		has := !known || slices.ContainsFunc(fileCols, func(fc colpart.Column) bool { return fc.ID == c.ID && fc.Kind == c.Kind })
		if has && c.Kind == colpart.KindString && !values[j].Null && (values[j].Oversized || len(values[j].String) > colpart.MaxStringBytes) {
			has = false
		}
		present[j] = has
	}
}

// The tags of a value in a projected tuple.
const (
	tupleAbsent = 0
	tupleNull   = 1
	tupleValue  = 2
)

// appendTuple appends to b the projected tuple of the row r of the table id
// with the columns cols, of which present names those that the tuple holds.
// The tuple holds the size of the row when sizes is true.
func appendTuple(b []byte, id ids.ObjectID, r *colpart.Row, sizes bool, cols []colpart.Column, present []bool) []byte {
	b = binary.AppendUvarint(b, uint64(id))
	b = binary.AppendUvarint(b, uint64(len(r.EncTenant)))
	b = append(b, r.EncTenant...)
	b = binary.AppendUvarint(b, uint64(r.RowID))
	b = binary.AppendUvarint(b, uint64(len(r.PK)))
	b = append(b, r.PK...)
	if sizes {
		b = binary.AppendUvarint(b, uint64(r.KVBytes))
	}
	for j, c := range cols {
		b = binary.AppendUvarint(b, c.ID)
		v := &r.Values[j]
		switch {
		case !present[j]:
			b = append(b, tupleAbsent)
			continue
		case v.Null:
			b = append(b, tupleNull)
			continue
		}
		b = append(b, tupleValue)
		switch c.Kind {
		case colpart.KindBool:
			if v.Bool {
				b = append(b, 1)
			} else {
				b = append(b, 0)
			}
		case colpart.KindInt64:
			b = binary.BigEndian.AppendUint64(b, uint64(v.Int64))
		case colpart.KindUint64:
			b = binary.BigEndian.AppendUint64(b, v.Uint64)
		case colpart.KindFloat64:
			b = binary.BigEndian.AppendUint64(b, math.Float64bits(v.Float64))
		case colpart.KindDecimal:
			b = binary.BigEndian.AppendUint64(b, uint64(v.Decimal.Hi))
			b = binary.BigEndian.AppendUint64(b, v.Decimal.Lo)
		case colpart.KindBytes16:
			b = append(b, v.Bytes16[:]...)
		case colpart.KindString:
			b = binary.AppendUvarint(b, uint64(len(v.String)))
			b = append(b, v.String...)
		case colpart.KindInvalid:
		}
	}
	return b
}
