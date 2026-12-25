package access

import (
	"fmt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A scan through the entries of a unique constraint or through single-column
// bitmap indexes finds each row by keys that hold a part of the row. The key
// of an entry of a unique constraint holds the values of its columns and the
// primary key of the row. row_id_map holds the primary key of a row ID. The
// 0x01 entry of a single-column bitmap index on a column that is not an Array
// holds the value of the column, and a leaf of the outermost AND of the
// predicate of a bitmap scan that is '=' or IS NULL gives every row of the
// scan the value of its leaf. The tenant column of a row of the scan has the
// tenant ID of the scan.
//
// When the caller gives the columns that the statement reads, and these keys
// hold each of them, the scan gives the row with the values of these columns
// and NULL in each other column, and reads no table_row. A bitmap scan reads
// row_id_map only for a column of the primary key, or to resume a page after
// its boundary, which orders the rows of one value by their primary keys, and
// the 0x01 entry of an index only for a column whose value no leaf gives. So a count of the rows of a bitmap predicate reads the
// ranges of its predicate alone. The reads of the scan are its ranges and
// these keys: a commit that changes a value that a row gives writes into one
// of them, and a commit that changes only other columns of the row does not
// conflict with the scan. The size of such a row is the bytes of the keys that
// the scan read for it, and not the size of the row as the table stores it:
// the caller gives the columns only when no node of the statement holds the
// rows by that size.

// fixedColumn is a column whose value the predicate of a bitmap scan gives
// each row of the scan.
type fixedColumn struct {
	pos   int
	value types.Value
}

// reverseColumn is a column whose value the 0x01 entry of its bitmap index
// gives. given is the place of the encoded value in the values that the scan
// passes to bitmapCover.row, or -1 when the scan reads the entry.
type reverseColumn struct {
	spec  codec.BitmapIndexSpec
	given int
}

// bitmapCover is how a scan of t through single-column bitmap indexes gives
// the columns that the statement reads without the table_row of a row.
type bitmapCover struct {
	t         codec.Table
	kt        keyspace.Tenant
	rowPrefix []byte
	// pk is true when a column is in the primary key: the row decodes its
	// key, and reads row_id_map when the scan did not read it.
	pk bool
	// tenant is the position of the tenant column when the row gives its
	// value without the key of the row, or -1.
	tenant      int
	tenantValue types.Value
	fixed       []fixedColumn
	reverse     []reverseColumn
}

// newBitmapCover returns how a scan of t, of the tenant part kt, through
// single-column bitmap indexes with the predicate where gives the columns at
// the positions cols. given holds the IDs of the indexes whose encoded values
// the scan has for each row. It returns nil when cols is nil, the scan of
// every column, or when no key of the scan holds a column of cols.
func newBitmapCover(t codec.Table, kt keyspace.Tenant, cols []int, where BitmapPredicate, given []ids.IndexID) (*bitmapCover, error) {
	if cols == nil {
		return nil, nil
	}
	specs, err := codec.PublicBitmapIndexSpecs(t.Def)
	if err != nil {
		return nil, err
	}
	fixed := fixedColumns(t.Def, specs, where)
	rowPrefix, err := tablekey.TableRowPrefix(t.Def.ID, kt)
	if err != nil {
		return nil, err
	}
	c := &bitmapCover{t: t, kt: kt, rowPrefix: rowPrefix, tenant: -1}
	d, err := t.Layout()
	if err != nil {
		return nil, err
	}
	for _, pos := range cols {
		if v, ok := fixed[pos]; ok {
			c.fixed = append(c.fixed, fixedColumn{pos: pos, value: v})
			continue
		}
		if at, spec, ok := givenSpec(specs, given, pos); ok {
			c.reverse = append(c.reverse, reverseColumn{spec: spec, given: at})
			continue
		}
		if d.InKey(pos) && pos != d.TenantPos() {
			c.pk = true
			continue
		}
		if pos == d.TenantPos() {
			v, ok := t.Tenant.Value(t.Def.Columns[pos].Type.ValueType().Kind())
			if !ok {
				// No row has a tenant ID that is no value of its tenant
				// column, such as "007" for an INT64 column: the scan finds
				// no row to give.
				return nil, nil
			}
			c.tenant, c.tenantValue = pos, v
			continue
		}
		spec, ok := scalarSpecOn(specs, pos)
		if !ok {
			return nil, nil
		}
		c.reverse = append(c.reverse, reverseColumn{spec: spec, given: -1})
	}
	return c, nil
}

// fixedColumns returns the value that each leaf '=' and IS NULL of the
// outermost AND of where gives every row of the scan, by the position of its
// column. A leaf '=' of a NULL, or of a value that no key holds, gives the
// scan no row.
func fixedColumns(def *catalog.Table, specs []codec.BitmapIndexSpec, where BitmapPredicate) map[int]types.Value {
	out := map[int]types.Value{}
	var walk func(p BitmapPredicate)
	walk = func(p BitmapPredicate) {
		MatchBitmapPredicate(p, BitmapPredicateCases[struct{}]{
			And: func(p AndPred) struct{} {
				for _, ch := range p.Children {
					walk(ch)
				}
				return struct{}{}
			},
			IsNull: func(p IsNullPred) struct{} {
				if spec, ok := specByID(specs, p.IndexID); ok {
					out[spec.ColPos] = types.Null()
				}
				return struct{}{}
			},
			Eq: func(p EqPred) struct{} {
				if spec, ok := specByID(specs, p.IndexID); ok && !spec.IsArray() {
					out[spec.ColPos] = p.Value
				}
				return struct{}{}
			},
			PK: func(p PKPred) struct{} {
				return MatchKeyMatch(p.Match, KeyMatchCases[struct{}]{
					Range: func(m KeyMatchRange) struct{} {
						for i, col := range m.Range.Columns {
							if i >= len(def.PrimaryKey.Columns) {
								break
							}
							v, ok := col.one()
							if !ok {
								break
							}
							if pos, found := def.ColumnIndex(def.PrimaryKey.Columns[i]); found {
								out[int(pos)] = v
							}
						}
						return struct{}{}
					},
					EmptyUnknown:     func(KeyMatchEmptyUnknown) struct{} { return struct{}{} },
					EmptyFalse:       func(KeyMatchEmptyFalse) struct{} { return struct{}{} },
					EmptyNullUnknown: func(KeyMatchEmptyNullUnknown) struct{} { return struct{}{} },
				})
			},
			Or:           func(OrPred) struct{} { return struct{}{} },
			Not:          func(NotPred) struct{} { return struct{}{} },
			IsTrue:       func(IsTruePred) struct{} { return struct{}{} },
			AllRows:      func(AllRowsPred) struct{} { return struct{}{} },
			In:           func(InPred) struct{} { return struct{}{} },
			InEmptyArray: func(InEmptyArrayPred) struct{} { return struct{}{} },
			Range:        func(RangePred) struct{} { return struct{}{} },
			IsNotNull:    func(IsNotNullPred) struct{} { return struct{}{} },
			Has:          func(HasPred) struct{} { return struct{}{} },
			HasAny:       func(HasAnyPred) struct{} { return struct{}{} },
			HasAll:       func(HasAllPred) struct{} { return struct{}{} },
			Unique:       func(UniquePred) struct{} { return struct{}{} },
			Link:         func(LinkPred) struct{} { return struct{}{} },
		})
	}
	if where != nil {
		walk(where)
	}
	return out
}

// specByID returns the index of specs with the ID id.
func specByID(specs []codec.BitmapIndexSpec, id ids.IndexID) (codec.BitmapIndexSpec, bool) {
	for _, s := range specs {
		if s.ID == id {
			return s, true
		}
	}
	return codec.BitmapIndexSpec{}, false
}

// scalarSpecOn returns the index of specs on the column at pos, when the
// column is not an Array.
func scalarSpecOn(specs []codec.BitmapIndexSpec, pos int) (codec.BitmapIndexSpec, bool) {
	for _, s := range specs {
		if s.ColPos == pos && !s.IsArray() {
			return s, true
		}
	}
	return codec.BitmapIndexSpec{}, false
}

// givenSpec returns the place in given of the index on the column at pos,
// and the index, when given has it.
func givenSpec(specs []codec.BitmapIndexSpec, given []ids.IndexID, pos int) (int, codec.BitmapIndexSpec, bool) {
	for i, id := range given {
		if s, ok := specByID(specs, id); ok && s.ColPos == pos && !s.IsArray() {
			return i, s, true
		}
	}
	return 0, codec.BitmapIndexSpec{}, false
}

// row returns the row with the row ID rowID and the columns of c, and the
// bytes of the keys that it read for the row. pk is the primary key of the
// row, or nil when the scan did not read it from row_id_map: row then reads
// it, through src, when c needs it. given holds the encoded values of the
// indexes of the given of newBitmapCover, and src is the source of the reads
// of the keys.
func (c *bitmapCover) row(tx source.ScanSource, src catalog.ReadSource, rowID ids.RowID, pk []byte, given [][]byte) (codec.Row, int, error) {
	t := c.t
	size := 0
	var key []byte
	var values []types.Value
	if c.pk {
		if pk == nil {
			mapKey, err := tablekey.RowIdMapKey(t.Def.ID, c.kt, rowID)
			if err != nil {
				return codec.Row{}, 0, err
			}
			var found bool
			if pk, found, err = tx.Get(src, mapKey); err != nil {
				return codec.Row{}, 0, err
			} else if !found {
				return codec.Row{}, 0, fmt.Errorf("bitmap scan on table %d: row ID %d missing from row_id_map", t.Def.ID, rowID)
			}
			size += len(mapKey) + len(pk)
		}
		key = make([]byte, len(c.rowPrefix)+len(pk))
		copy(key, c.rowPrefix)
		copy(key[len(c.rowPrefix):], pk)
		var err error
		if values, err = t.DecodeKey(key); err != nil {
			return codec.Row{}, 0, err
		}
	} else {
		values = make([]types.Value, len(t.Def.Columns))
	}
	if c.tenant >= 0 {
		values[c.tenant] = c.tenantValue
	}
	for _, f := range c.fixed {
		values[f.pos] = f.value
	}
	for _, r := range c.reverse {
		var enc []byte
		if r.given >= 0 {
			enc = given[r.given]
		} else {
			revKey, err := tablekey.BitmapReverseKey(t.Def.ID, r.spec.ID, c.kt, rowID)
			if err != nil {
				return codec.Row{}, 0, err
			}
			var found bool
			if enc, found, err = tx.Get(src, revKey); err != nil {
				return codec.Row{}, 0, err
			} else if !found {
				return codec.Row{}, 0, fmt.Errorf("bitmap scan on table %d: row ID %d missing 0x01 entry in %s", t.Def.ID, rowID, r.spec.What)
			}
			size += len(revKey) + len(enc)
		}
		v, err := reverseValue(r.spec, enc)
		if err != nil {
			return codec.Row{}, 0, err
		}
		values[r.spec.ColPos] = v
	}
	return codec.NewRow(values, key, rowID, false, nil), size, nil
}

// reverseValue returns the value that enc, the encoded value of a 0x01 entry
// of spec, an index on a column that is not an Array, holds.
func reverseValue(spec codec.BitmapIndexSpec, enc []byte) (types.Value, error) {
	kind, ok := codec.KeyKindOf(spec.ColType.ValueType().Kind())
	if !ok {
		return types.Value{}, fmt.Errorf("%s has a column of the type %s, which a key does not hold", spec.What, spec.ColType)
	}
	bv, err := tablekey.DecodeBitmapScalarValue(enc, kind)
	if err != nil {
		return types.Value{}, fmt.Errorf("%s: %w", spec.What, err)
	}
	if bv.IsNull() {
		return types.Null(), nil
	}
	v, err := codec.KeyValueOf(spec.ColType, bv.Value())
	if err != nil {
		return types.Value{}, fmt.Errorf("%s: %w", spec.What, err)
	}
	return v, nil
}

// entryCover is how a scan of the entries of a unique constraint gives the
// columns that the statement reads without the table_row of a row.
type entryCover struct {
	// none is true when the statement reads no column: the scan decodes no
	// entry.
	none bool
	// key is true when a column is in the primary key or is the tenant
	// column: the row decodes the key of the row of the entry.
	key bool
	// columns holds the place of each column of the entries that the
	// statement reads.
	columns []int
}

// cover returns how a scan of the entries of e gives the columns at the
// positions cols, or nil when cols is nil or no part of the entries holds a
// column of cols.
func newEntryCover(e *codec.EntryKeys, cols []int) (*entryCover, error) {
	if cols == nil {
		return nil, nil
	}
	d, err := e.Table().Layout()
	if err != nil {
		return nil, err
	}
	c := &entryCover{none: len(cols) == 0}
	for _, pos := range cols {
		if i := e.ColumnAt(pos); i >= 0 {
			c.columns = append(c.columns, i)
			continue
		}
		if !d.InKey(pos) {
			return nil, nil
		}
		c.key = true
	}
	return c, nil
}

// row returns the row of the entry with the key key, with the columns of c.
func (c *entryCover) row(e *codec.EntryKeys, key []byte) (codec.Row, error) {
	t := e.Table()
	if c.none {
		return codec.Row{Values: make([]types.Value, len(t.Def.Columns))}, nil
	}
	rowKey, entryVals, err := e.DecodeEntry(key)
	if err != nil {
		return codec.Row{}, err
	}
	var values []types.Value
	if c.key {
		if values, err = t.DecodeKey(rowKey); err != nil {
			return codec.Row{}, err
		}
	} else {
		values = make([]types.Value, len(t.Def.Columns))
	}
	for _, i := range c.columns {
		col := e.Column(i)
		if entryVals[i].IsNull() {
			values[col.Pos] = types.Null()
			continue
		}
		v, err := codec.KeyValueOf(col.Typ, entryVals[i].Value())
		if err != nil {
			return codec.Row{}, fmt.Errorf("the value of the column %d of the key %+v of the table %d: %w", i+1, e.Key(), t.Def.ID, err)
		}
		values[col.Pos] = v
	}
	return codec.NewRow(values, rowKey, 0, false, nil), nil
}
