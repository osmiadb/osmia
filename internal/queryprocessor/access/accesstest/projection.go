// Package accesstest holds a columnar projection of the rows of tables in
// memory, for the tests of the scans that read a projection. A Seal copies
// the rows of a tenant from a state of the KV Store into a file of Row
// Groups, as the seals of the Columnar Store do, and moves the watermark of
// the tenant. The test marks the sealed rows that a write changed after the
// seal, as the State Machine does, with Mark or MarkChanged.
package accesstest

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colscan"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// OversizedBytes is the length above which a file does not hold a STRING
// value.
const OversizedBytes = 256

// State is a state of the KV Store that a seal copies rows from.
type State interface {
	Get(key []byte) (value []byte, found bool, err error)
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
}

// Projection is a columnar projection of tables in memory. Its counters
// count the reads of the scans.
type Projection struct {
	parts map[ids.ObjectID][]colpart.PartView
	wms   map[string]*internalv1.ColumnarWatermark
	marks map[string]*bitmap.RoaringBitmap
	// RowGroups counts the Row Groups that the scans opened, and Batches the
	// batches that they read.
	RowGroups, Batches int
	// Corrupt, when it is not nil, fails each read of a batch.
	Corrupt error
}

var _ colpart.State = (*Projection)(nil)

// New returns a projection with no file.
func New() *Projection {
	return &Projection{parts: map[ids.ObjectID][]colpart.PartView{}, wms: map[string]*internalv1.ColumnarWatermark{}, marks: map[string]*bitmap.RoaringBitmap{}}
}

func tenantKey(tableID ids.ObjectID, tn keyspace.Tenant) string {
	prefix, _ := tablekey.TableRowPrefix(tableID, tn)
	return string(prefix)
}

// TableProjection returns the files of the table tableID.
func (p *Projection) TableProjection(tableID ids.ObjectID) colpart.TableProjection {
	return parts(p.parts[tableID])
}

// ColumnarWatermark returns the watermark of the tenant tn of the table.
func (p *Projection) ColumnarWatermark(tableID ids.ObjectID, tn keyspace.Tenant) (*internalv1.ColumnarWatermark, error) {
	if wm := p.wms[tenantKey(tableID, tn)]; wm != nil {
		return wm, nil
	}
	return &internalv1.ColumnarWatermark{}, nil
}

// ColumnarMarks returns the marks of the tenant tn of the table.
func (p *Projection) ColumnarMarks(tableID ids.ObjectID, tn keyspace.Tenant) (*bitmap.RoaringBitmap, error) {
	if m := p.marks[tenantKey(tableID, tn)]; m != nil {
		return m.Clone(), nil
	}
	return bitmap.NewRoaring(), nil
}

// Sealed returns the sealed_row_id of the tenant tn of the table.
func (p *Projection) Sealed(tableID ids.ObjectID, tn keyspace.Tenant) uint64 {
	wm, _ := p.ColumnarWatermark(tableID, tn)
	return wm.GetSealedRowId()
}

// Mark marks the sealed row r of the tenant tn of the table.
func (p *Projection) Mark(tableID ids.ObjectID, tn keyspace.Tenant, r uint64) {
	k := tenantKey(tableID, tn)
	if p.marks[k] == nil {
		p.marks[k] = bitmap.NewRoaring()
	}
	p.marks[k].Add(r)
}

// Purge makes the old rows of the tenant tn of the table rows that a reader
// skips, as a purge of the tenant does: sealed_row_id 0, and
// purged_up_to_row_id at the highest sealed Row ID.
func (p *Projection) Purge(tableID ids.ObjectID, tn keyspace.Tenant) {
	k := tenantKey(tableID, tn)
	sealed := p.Sealed(tableID, tn)
	p.wms[k] = &internalv1.ColumnarWatermark{PurgedUpToRowId: sealed}
	delete(p.marks, k)
}

// Seal copies the rows of the tenant tn of t whose Row IDs are above the
// watermark, up to upTo, from state into a new file of Row Groups of rgRows
// rows, and moves the watermark to upTo.
func (p *Projection) Seal(t codec.Table, tn keyspace.Tenant, upTo uint64, rgRows int, state State) error {
	return p.SealTenants(t, []keyspace.Tenant{tn}, []uint64{upTo}, rgRows, state)
}

// SealTenants copies the rows of each tenant tns[i] of t whose Row IDs are
// above its watermark, up to upTo[i], from state into one new file of Row
// Groups of rgRows rows, in the order of the tenant parts and the Row IDs,
// and moves the watermarks. A Row Group can hold the rows of several
// tenants. The files of the table are in the order of the Columnar Store:
// of the tenant part and the Row ID of their first rows.
func (p *Projection) SealTenants(t codec.Table, tns []keyspace.Tenant, upTo []uint64, rgRows int, state State) error {
	def := t.Def
	id := def.ID
	cols := projected(t)
	var rows []row
	for i, tn := range tns {
		tenantRows, err := p.copyRows(t, tn, upTo[i], cols, state)
		if err != nil {
			return err
		}
		rows = append(rows, tenantRows...)
	}
	slices.SortStableFunc(rows, func(a, b row) int {
		if c := bytes.Compare(a.enc, b.enc); c != 0 {
			return c
		}
		return cmp.Compare(a.rowID, b.rowID)
	})
	if len(rows) > 0 {
		part := &Part{p: p, cols: cols}
		h := sha256.New()
		for start := 0; start < len(rows); start += rgRows {
			rg := newRowGroup(cols, rows[start:min(start+rgRows, len(rows))])
			part.rgs = append(part.rgs, rg)
			for _, sp := range rg.spans {
				h.Write(sp.EncTenant)
				h.Write(binary.BigEndian.AppendUint64(nil, uint64(sp.MinRowID)))
			}
		}
		copy(part.hash[:], h.Sum(nil))
		p.parts[id] = append(p.parts[id], part)
		slices.SortStableFunc(p.parts[id], func(a, b colpart.PartView) int {
			x, y := a.(*Part), b.(*Part)
			if c := bytes.Compare(x.rgs[0].spans[0].EncTenant, y.rgs[0].spans[0].EncTenant); c != 0 {
				return c
			}
			if c := cmp.Compare(x.rgs[0].spans[0].MinRowID, y.rgs[0].spans[0].MinRowID); c != 0 {
				return c
			}
			return bytes.Compare(x.hash[:], y.hash[:])
		})
	}
	for i, tn := range tns {
		p.wms[tenantKey(id, tn)] = &internalv1.ColumnarWatermark{SealedRowId: upTo[i]}
	}
	return nil
}

// copyRows returns the rows of the tenant tn of t whose Row IDs are above
// its watermark, up to upTo, from state.
func (p *Projection) copyRows(t codec.Table, tn keyspace.Tenant, upTo uint64, cols []column, state State) ([]row, error) {
	def := t.Def
	id := def.ID
	prefix, err := tablekey.TableRowPrefix(id, tn)
	if err != nil {
		return nil, err
	}
	enc := prefix[len(tablekey.TableRowGroupSpan(id).Start):]
	from := p.Sealed(id, tn)
	lower, err := tablekey.RowIdMapKey(id, tn, ids.RowID(from+1))
	if err != nil {
		return nil, err
	}
	upper, err := tablekey.RowIdMapKey(id, tn, ids.RowID(upTo+1))
	if err != nil {
		return nil, err
	}
	nb := codec.NewNeed(len(def.Columns))
	for _, c := range cols {
		nb.Compare(c.pos)
	}
	need := nb.Build()
	var rows []row
	err = state.Scan(lower, upper, func(key, pk []byte) error {
		_, _, r, err := tablekey.DecodeRowIdMapKey(key, def.TenantTypeID())
		if err != nil {
			return err
		}
		rowKey := append(slices.Clip(prefix), pk...)
		value, found, err := state.Get(rowKey)
		if err != nil || !found {
			return fmt.Errorf("seal: the row %d has no row: %w", r, err)
		}
		st, err := t.DecodeStored(rowKey, value)
		if err != nil {
			return err
		}
		kv, err := st.Row(nil, need)
		if err != nil {
			return err
		}
		values := kv.Values()
		out := row{enc: bytes.Clone(enc), rowID: r, pk: bytes.Clone(pk), value: bytes.Clone(value), kvBytes: uint32(account.RowMemorySize(int(rowvalue.CountedSize(rowKey, value)), values)), values: make([]types.Value, len(cols))}
		for i, c := range cols {
			if m, isMark := st.Mark(c.id); isMark {
				if c.kind == colpart.KindString && m.HasPrefix {
					out.values[i] = types.StringValue(string(m.StringPrefix[:]))
					out.oversized = append(out.oversized, i)
					continue
				}
			}
			out.values[i] = values[c.pos]
		}
		rows = append(rows, out)
		return nil
	})
	return rows, err
}

// MarkChanged marks each sealed row of the tenant tn of t whose row in
// state is gone, or has another value than when the seal copied it: the
// marks that the State Machine sets for the writes after a seal.
func (p *Projection) MarkChanged(t codec.Table, tn keyspace.Tenant, state State) error {
	def := t.Def
	id := def.ID
	wm, _ := p.ColumnarWatermark(id, tn)
	prefix, err := tablekey.TableRowPrefix(id, tn)
	if err != nil {
		return err
	}
	enc := prefix[len(tablekey.TableRowGroupSpan(id).Start):]
	for _, pv := range p.parts[id] {
		part := pv.(*Part)
		for _, rg := range part.rgs {
			for _, r := range rg.rows {
				if !bytes.Equal(r.enc, enc) || uint64(r.rowID) <= wm.GetPurgedUpToRowId() || uint64(r.rowID) > wm.GetSealedRowId() {
					continue
				}
				mapKey, err := tablekey.RowIdMapKey(id, tn, r.rowID)
				if err != nil {
					return err
				}
				pk, found, err := state.Get(mapKey)
				if err != nil {
					return err
				}
				changed := !found || !bytes.Equal(pk, r.pk)
				if !changed {
					value, found, err := state.Get(append(slices.Clip(prefix), pk...))
					if err != nil {
						return err
					}
					changed = !found || !bytes.Equal(value, r.value)
				}
				if changed {
					p.Mark(id, tn, uint64(r.rowID))
				}
			}
		}
	}
	return nil
}

// column is a column of a table that the files hold: its ID, the layout of
// its values, its scale, and its position in the table.
type column struct {
	id    ids.ColumnID
	kind  colpart.Kind
	scale uint8
	pos   int
	typ   types.Type
}

// projected returns the columns of t that the files hold, in the order of
// their IDs.
func projected(t codec.Table) []column {
	var out []column
	for pos, c := range t.Def.Columns {
		vt := c.Type.ValueType()
		var k colpart.Kind
		switch vt.Kind() {
		case types.Bool:
			k = colpart.KindBool
		case types.Int64, types.Timestamp, types.Date, types.Interval:
			k = colpart.KindInt64
		case types.Uint64:
			k = colpart.KindUint64
		case types.Float64:
			k = colpart.KindFloat64
		case types.Decimal:
			k = colpart.KindDecimal
		case types.UUID:
			k = colpart.KindBytes16
		case types.String:
			k = colpart.KindString
		case types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
			continue
		}
		out = append(out, column{id: c.ID, kind: k, scale: uint8(vt.Scale()), pos: pos, typ: c.Type})
	}
	slices.SortFunc(out, func(a, b column) int { return int(a.id) - int(b.id) })
	return out
}

// row is a row of a file: the tenant part of its key, and the values of the
// columns of the file.
type row struct {
	enc       []byte
	rowID     ids.RowID
	pk        []byte
	value     []byte
	kvBytes   uint32
	values    []types.Value
	oversized []int
}

// parts is the files of a table.
type parts []colpart.PartView

func (p parts) Parts() []colpart.PartView { return p }

// Part is a file in memory.
type Part struct {
	p    *Projection
	hash [sha256.Size]byte
	cols []column
	rgs  []*rowGroup
}

// rowGroup is a Row Group of a file.
type rowGroup struct {
	spans []colpart.TenantSpan
	rows  []row
	zones map[ids.ColumnID]colpart.ZoneMap
}

func newRowGroup(cols []column, rows []row) *rowGroup {
	rg := &rowGroup{rows: rows, zones: map[ids.ColumnID]colpart.ZoneMap{}}
	for i, r := range rows {
		if n := len(rg.spans); n > 0 && bytes.Equal(rg.spans[n-1].EncTenant, r.enc) {
			rg.spans[n-1].RowCount++
			rg.spans[n-1].MaxRowID = r.rowID
			continue
		}
		rg.spans = append(rg.spans, colpart.TenantSpan{EncTenant: bytes.Clone(r.enc), StartRow: uint32(i), RowCount: 1, MinRowID: r.rowID, MaxRowID: r.rowID})
	}
	for i, c := range cols {
		zm := colpart.ZoneMap{}
		for _, r := range rows {
			v := r.values[i]
			if v.IsNull() {
				zm.NullCount++
				continue
			}
			oversized := c.kind == colpart.KindString && (len(v.AsString()) > OversizedBytes || slices.Contains(r.oversized, i))
			lo, hi := bound(c, v, oversized)
			if oversized {
				zm.OversizedCount++
			}
			r, ok := zm.MinMax.Get()
			if !ok || bytes.Compare(lo, r.Min) < 0 {
				r.Min = lo
			}
			if !ok || bytes.Compare(hi, r.Max) > 0 {
				r.Max = hi
			}
			zm.MinMax = opt.Some(r)
		}
		rg.zones[c.id] = zm
	}
	return rg
}

// bound returns the encodings of v for the Min and the Max of a ZoneMap.
func bound(c column, v types.Value, oversized bool) (lo, hi []byte) {
	if c.kind == colpart.KindString {
		if oversized {
			hi, _ = colpart.StringPrefixUpperBound([]byte(v.AsString()))
		} else {
			hi, _ = colpart.StringUpperBound([]byte(v.AsString()))
		}
		return colpart.StringLowerBound([]byte(v.AsString())), hi
	}
	b, _ := colscan.ZoneValue(c.typ, v)
	return b, b
}

func (p *Part) Hash() [sha256.Size]byte             { return p.hash }
func (p *Part) RowGroups() int                      { return len(p.rgs) }
func (p *Part) Tenants(rg int) []colpart.TenantSpan { return p.rgs[rg].spans }

func (p *Part) ZoneMap(rg int, colID ids.ColumnID) (colpart.ZoneMap, bool) {
	zm, ok := p.rgs[rg].zones[colID]
	return zm, ok
}

func (p *Part) RowGroup(rg int) (colpart.RowGroupReader, error) {
	p.p.RowGroups++
	return &reader{p: p, rg: p.rgs[rg]}, nil
}

// reader reads a Row Group, as the reader of the Columnar Store does.
type reader struct {
	p  *Part
	rg *rowGroup
}

func (r *reader) Rows() int { return len(r.rg.rows) }

func (r *reader) Read(dst *colpart.ColBatch, start, n int, cols []ids.ColumnID, sys colpart.Sys) error {
	r.p.p.Batches++
	if r.p.p.Corrupt != nil {
		dst.Reset()
		return r.p.p.Corrupt
	}
	if start < 0 || n < 0 || n > colpart.MaxBatchRows || start+n > len(r.rg.rows) {
		return fmt.Errorf("read %d rows from the row %d of a Row Group of %d rows", n, start, len(r.rg.rows))
	}
	dst.Cols = slices.DeleteFunc(dst.Cols, func(v *colpart.Vec) bool { return !slices.Contains(cols, v.ID) })
	dst.Reset()
	rows := r.rg.rows[start : start+n]
	for _, row := range rows {
		if sys&colpart.SysRowIDs != 0 {
			dst.RowIDs = append(dst.RowIDs, row.rowID)
		}
		if sys&colpart.SysPKs != 0 {
			dst.PKs.Append(row.pk)
		}
		if sys&colpart.SysKVBytes != 0 {
			dst.KVBytes = append(dst.KVBytes, row.kvBytes)
		}
	}
	for _, id := range cols {
		ci := slices.IndexFunc(r.p.cols, func(c column) bool { return c.id == id })
		if ci < 0 {
			dst.Col(id, colpart.KindInvalid)
			continue
		}
		c := r.p.cols[ci]
		v := dst.Col(id, c.kind)
		v.Scale = c.scale
		for i, row := range rows {
			fill(v, c, i, row.values[ci], slices.Contains(row.oversized, ci))
		}
	}
	dst.Len = n
	dst.SelectAll()
	return nil
}

// fill appends the value x of the row i to v.
func fill(v *colpart.Vec, c column, i int, x types.Value, oversized bool) {
	null := x.IsNull()
	if null {
		v.Nulls.Set(i)
	}
	switch c.kind {
	case colpart.KindInvalid:
	case colpart.KindBool:
		v.Bools = append(v.Bools, !null && x.AsBool())
	case colpart.KindInt64:
		var n int64
		if !null {
			switch x.Kind() {
			case types.Int64:
				n = x.AsInt64()
			case types.Timestamp:
				n = x.AsTimestamp().Micros()
			case types.Date:
				n = int64(x.AsDate().Days())
			case types.Interval:
				n = x.AsInterval().Micros()
			case types.Bool, types.Uint64, types.Decimal, types.Float64, types.String,
				types.Bytes, types.UUID, types.JSON, types.Array, types.Struct,
				types.Map, types.Nominal:
			}
		}
		v.Int64s = append(v.Int64s, n)
	case colpart.KindUint64:
		var n uint64
		if !null {
			n = x.AsUint64()
		}
		v.Uint64s = append(v.Uint64s, n)
	case colpart.KindFloat64:
		var f float64
		if !null {
			f = x.AsFloat64()
		}
		v.Float64s = append(v.Float64s, f)
	case colpart.KindDecimal:
		var d colpart.Decimal128
		if !null {
			hi, lo, _ := x.AsDecimal().Unscaled(int(c.scale))
			d = colpart.Decimal128{Hi: hi, Lo: lo}
		}
		v.Decimals = append(v.Decimals, d)
	case colpart.KindBytes16:
		var b [16]byte
		if !null {
			b = [16]byte(x.AsUUID())
		}
		v.Bytes16 = append(v.Bytes16, b)
	case colpart.KindString:
		var s []byte
		if !null {
			if oversized || len(x.AsString()) > OversizedBytes {
				v.Oversized.Set(i)
			} else {
				s = []byte(x.AsString())
			}
		}
		v.Strings.Append(s)
	}
}
