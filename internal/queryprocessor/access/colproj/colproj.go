// Package colproj gives the rows of a table that its .cpart files hold, from
// the rows of the table in the KV Store: which columns the projection holds,
// the value of a row in each, and which tables have enough rows to seal.
//
// The projection holds each column whose SQL type has a layout of a
// colpart.Vec: BOOL, INT64, TIMESTAMP, DATE, INTERVAL, UINT64, FLOAT64,
// DECIMAL, UUID, and STRING. A DECIMAL value is held as its coefficient at
// the scale of its column. The columns are in increasing order of their IDs,
// so the files of a table keep one order of the columns across changes of
// the table.
//
// A table that is not SHARED is ready for a seal on a shard when its live
// rows after the sealed watermark of each tenant are a threshold or more. A
// tenant whose purge left rows in a file waits for the rewrite of the file,
// so a seal leaves it out.
//
// The package reads the state through State, which a View of a State
// Machine satisfies. It holds no state of its own.
package colproj

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Compile-time check: every external row_cell STRING exceeds the columnar
// inline string limit, so sealed files store only its ZoneMap prefix.
const _ = uint(codec.CellMinimum - (colpart.MaxStringBytes + 1))

// State is the state of a shard at one point, which the functions of the
// package read.
type State interface {
	// Scan calls fn with each key from lower up to upper, and its value.
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
	// Get returns the value at key. found is false when the state has none.
	Get(key []byte) (value []byte, found bool, err error)
	// ColumnarWatermark returns the watermark of the tenant tn of the table
	// tableID: the zero watermark when the state has none.
	ColumnarWatermark(tableID ids.ObjectID, tn keyspace.Tenant) (*internalv1.ColumnarWatermark, error)
}

// Projection is the columns of a table that its .cpart files hold, and the
// fill of the rows of a build of the files.
type Projection struct {
	cols []colpart.Column
	// pos is the position in a row of the table of each column of cols.
	pos  []int
	need codec.Need
	tbl  codec.Table
}

// New returns the projection of the table def.
func New(def *catalog.Table) *Projection {
	type col struct {
		c   colpart.Column
		pos int
	}
	var cols []col
	for pos, c := range def.Columns {
		if c.Stage != catalog.StagePublic {
			continue
		}
		t := c.Type.ValueType()
		k, ok := kindOf(t.Kind())
		if !ok {
			continue
		}
		cols = append(cols, col{c: colpart.Column{ID: uint64(c.ID), Kind: k, Scale: uint8(t.Scale())}, pos: pos})
	}
	slices.SortFunc(cols, func(a, b col) int { return cmp.Compare(a.c.ID, b.c.ID) })
	nb := codec.NewNeed(len(def.Columns))
	p := &Projection{cols: make([]colpart.Column, len(cols)), pos: make([]int, len(cols)), tbl: codec.Prepare(catalog.TableRef{Def: def})}
	for i, c := range cols {
		p.cols[i], p.pos[i] = c.c, c.pos
		nb.Compare(c.pos)
	}
	p.need = nb.Build()
	return p
}

// kindOf returns the layout of the values of the SQL kind k in the
// projection, and false when the projection does not hold the kind.
func kindOf(k types.Kind) (colpart.Kind, bool) {
	switch k {
	case types.Bool:
		return colpart.KindBool, true
	case types.Int64, types.Timestamp, types.Date, types.Interval:
		return colpart.KindInt64, true
	case types.Uint64:
		return colpart.KindUint64, true
	case types.Float64:
		return colpart.KindFloat64, true
	case types.Decimal:
		return colpart.KindDecimal, true
	case types.UUID:
		return colpart.KindBytes16, true
	case types.String:
		return colpart.KindString, true
	case types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
		return colpart.KindInvalid, false
	}
	return colpart.KindInvalid, false
}

// Columns returns the columns of the projection, in increasing order of
// their IDs. The caller does not change the slice.
func (p *Projection) Columns() []colpart.Column { return p.cols }

// Fill fills the row r of a build from the key and the value of its row in
// the KV Store: its values for the columns of the projection, and KVBytes.
// r holds the Row ID that the row ID map names, and Fill fails when the row
// has another.
func (p *Projection) Fill(r *colpart.Row, key, value []byte) (bool, error) {
	st, err := p.tbl.DecodeStored(key, value)
	if err != nil {
		return false, err
	}
	read, err := st.ReadRow(nil, p.need)
	if err != nil {
		return false, err
	}
	row, rowID := read.Values, read.RowID()
	if rowID != r.RowID {
		return false, fmt.Errorf("the row of the key %x has the Row ID %d, and the row ID map names %d", key, rowID, r.RowID)
	}
	r.KVBytes = uint32(account.RowMemorySize(int(rowvalue.CountedSize(key, value)), row))
	return true, p.values(r, st, row)
}

// values sets the values of r for the columns of p from the values of a
// row of the table, using external cell marks for oversized STRING columns
// without loading their payloads.
func (p *Projection) values(r *colpart.Row, st codec.Stored, row []types.Value) error {
	r.Values = slices.Grow(r.Values[:0], len(p.cols))[:len(p.cols)]
	for j, c := range p.cols {
		out := &r.Values[j]
		*out = colpart.Value{}
		if m, isMark := st.Mark(ids.ColumnID(c.ID)); isMark {
			if c.Kind != colpart.KindString || !m.HasPrefix {
				return fmt.Errorf("the column %d of kind %d carries an external row_cell mark without a STRING prefix", c.ID, c.Kind)
			}
			out.Oversized = true
			out.String = slices.Clone(m.StringPrefix[:])
			continue
		}
		v := row[p.pos[j]]
		if v.IsNull() {
			out.Null = true
			continue
		}
		switch v.Kind() {
		case types.Bool:
			out.Bool = v.AsBool()
		case types.Int64:
			out.Int64 = v.AsInt64()
		case types.Timestamp:
			out.Int64 = v.AsTimestamp().Micros()
		case types.Date:
			out.Int64 = int64(v.AsDate().Days())
		case types.Interval:
			out.Int64 = v.AsInterval().Micros()
		case types.Uint64:
			out.Uint64 = v.AsUint64()
		case types.Float64:
			out.Float64 = v.AsFloat64()
		case types.Decimal:
			hi, lo, ok := v.AsDecimal().Unscaled(int(c.Scale))
			if !ok {
				return fmt.Errorf("the DECIMAL value of the column %d does not fit its scale %d", c.ID, c.Scale)
			}
			out.Decimal = colpart.Decimal128{Hi: hi, Lo: lo}
		case types.UUID:
			out.Bytes16 = [16]byte(v.AsUUID())
		case types.String:
			out.String = []byte(v.AsString())
		case types.Bytes, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
			return fmt.Errorf("the column %d has a value of the kind %s, which the projection does not hold", c.ID, v.Kind())
		default:
			return fmt.Errorf("the column %d has a value of the kind %s, which the projection does not hold", c.ID, v.Kind())
		}
	}
	return nil
}

// SealTenant is a tenant of a table whose rows a seal copies: its rows up
// to the Row ID UpTo.
type SealTenant struct {
	Tenant keyspace.Tenant
	UpTo   ids.RowID
}

// errEnough stops a scan that counted enough rows.
var errEnough = errors.New("the scan counted enough rows")

// Tables returns the tables of the catalog of s that are not SHARED, in
// increasing order of their IDs.
func Tables(s State) ([]*catalog.Table, error) {
	var out []*catalog.Table
	span := keyspace.DescriptorSpan()
	err := s.Scan(span.Start, span.End, func(key, value []byte) error {
		id, err := catalog.DecodeDescriptorKey(key)
		if err != nil {
			return err
		}
		kind, err := catalog.PeekDescriptorKind(value)
		if err != nil {
			return fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		if kind != catalog.KindTable {
			return nil
		}
		shared, err := catalog.IsSharedTableDescriptor(value)
		if err != nil {
			return fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		if shared {
			return nil
		}
		d, err := catalog.DecodeDescriptor(id, value)
		if err != nil {
			return err
		}
		t, ok := d.(*catalog.Table)
		if !ok {
			return fmt.Errorf("the descriptor of the object %d is not of a table", id)
		}
		out = append(out, t)
		return nil
	})
	return out, err
}

// FirstSealable returns the first table of Tables(s) that Sealable gives
// tenants of. found is false when no table has threshold unsealed live
// rows.
func FirstSealable(s State, threshold int64) (def *catalog.Table, found bool, err error) {
	defs, err := Tables(s)
	if err != nil {
		return nil, false, err
	}
	for _, d := range defs {
		tenants, err := Sealable(s, d, threshold)
		if err != nil {
			return nil, false, err
		}
		if len(tenants) > 0 {
			return d, true, nil
		}
	}
	return nil, false, nil
}

// Sealable returns the tenants of def in s whose rows a seal copies, in
// increasing order of the tenant part of their keys, or none when the
// table has fewer unsealed live rows than threshold.
func Sealable(s State, def *catalog.Table, threshold int64) ([]SealTenant, error) {
	id, typeID := def.ID, def.TenantTypeID()
	type unsealed struct {
		tenant   keyspace.Tenant
		from, to ids.RowID
	}
	var tenants []unsealed
	var upper uint64
	span := tablekey.RowIdCounterGroupSpan(id)
	err := s.Scan(span.Start, span.End, func(key, value []byte) error {
		_, tn, err := tablekey.DecodeRowIdCounterKey(key, typeID)
		if err != nil {
			return err
		}
		highest, err := codec.DecodeRowIDCounter(value)
		if err != nil {
			return err
		}
		wm, err := s.ColumnarWatermark(id, tn)
		if err != nil {
			return err
		}
		if wm.GetPurgedUpToRowId() > 0 || highest <= wm.GetSealedRowId() {
			return nil
		}
		tenants = append(tenants, unsealed{tenant: tn, from: ids.RowID(wm.GetSealedRowId()), to: ids.RowID(highest)})
		upper += highest - wm.GetSealedRowId()
		return nil
	})
	if err != nil || upper < uint64(threshold) {
		return nil, err
	}
	var live int64
	for _, tn := range tenants {
		lower, err := tablekey.RowIdMapKey(id, tn.tenant, tn.from+1)
		if err != nil {
			return nil, err
		}
		end, err := tablekey.RowIdMapKey(id, tn.tenant, tn.to+1)
		if err != nil {
			return nil, err
		}
		err = s.Scan(lower, end, func([]byte, []byte) error {
			live++
			if live >= threshold {
				return errEnough
			}
			return nil
		})
		if errors.Is(err, errEnough) {
			out := make([]SealTenant, len(tenants))
			for i, tn := range tenants {
				out[i] = SealTenant{Tenant: tn.tenant, UpTo: tn.to}
			}
			return out, nil
		}
		if err != nil {
			return nil, err
		}
	}
	return nil, nil
}

// TableDef returns the definition of the table tableID in s, and false
// when s has no descriptor of it.
func TableDef(s State, tableID ids.ObjectID) (*catalog.Table, bool, error) {
	value, found, err := s.Get(keyspace.DescriptorKey(tableID))
	if err != nil || !found {
		return nil, false, err
	}
	d, err := catalog.DecodeDescriptor(tableID, value)
	if err != nil {
		return nil, false, err
	}
	def, ok := d.(*catalog.Table)
	if !ok {
		return nil, false, fmt.Errorf("the descriptor of the object %d is not of a table", tableID)
	}
	return def, true, nil
}
