package access

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// rows is a table as a transaction keeps it with each write of a row: the
// definition that encoded the key and the value of the row, the name, and
// the tenant of the transaction. It builds the row again with another
// definition of the table. The table never changes its tenant column, so the
// row keeps its tenant ID.
type rows Table

var _ txn.Rows = (*rows)(nil)

// BuildPut returns the key and the value of the row that key and value
// encode in t, built again with the definition of the table in the catalog
// c, with the checks of Encode. The value of each column of that definition
// is the value of the row in the column with the same ID, and NULL in a
// column that t does not have. It fails with OBJECT_NOT_FOUND when c has no
// such table.
func (t *rows) BuildPut(c catalog.Reader, key, value []byte) ([]byte, []byte, error) {
	old := Table(*t)
	next, err := old.in(c)
	if err != nil {
		return nil, nil, err
	}
	values, rowID, err := old.DecodeRowWithID(key, value)
	if err != nil {
		return nil, nil, err
	}
	row, err := Encode(next, valuesIn(old.Def, values, next.Def))
	if err != nil {
		return nil, nil, err
	}
	val := row.value
	if rowID != 0 {
		val = prependRowID(val, rowID)
	}
	return row.key, val, nil
}

// BuildDelete returns the key of the row with the key key in t, built again
// as BuildPut builds it. It decodes the key alone, so it checks no other
// value.
func (t *rows) BuildDelete(c catalog.Reader, key []byte) ([]byte, error) {
	old := Table(*t)
	next, err := old.in(c)
	if err != nil {
		return nil, err
	}
	values, err := old.rowDecoder().decodeKey(old.Def, key)
	if err != nil {
		return nil, err
	}
	row := valuesIn(old.Def, values, next.Def)
	id, err := rowTenant(next.Def, next.Name, row)
	if err != nil {
		return nil, err
	}
	kt, err := keyTenant(next.Def, id)
	if err != nil {
		return nil, err
	}
	pk, err := primaryKeyOf(next.Def, row)
	if err != nil {
		return nil, err
	}
	return rowKey(next.Def, kt, pk)
}

// in returns t with the definition of its table in the catalog c. It fails
// with OBJECT_NOT_FOUND when c has no such table.
func (t Table) in(c catalog.Reader) (Table, error) {
	d, found, err := c.Descriptor(t.Def.ID)
	if err != nil {
		return Table{}, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return Table{}, catalog.NotFound("table", t.Name)
	}
	return Table{Def: def, Name: t.Name, Tenant: t.Tenant}, nil
}

// valuesIn returns the values for the columns of def, in the order of its
// columns, of the row values of the definition old: the value of the column
// with the same ID, and NULL for a column that old does not have.
func valuesIn(old *catalog.Table, values []types.Value, def *catalog.Table) []types.Value {
	next := make([]types.Value, len(def.Columns))
	for i, c := range def.Columns {
		next[i] = types.Null()
		if pos, found := old.ColumnIndex(c.ID); found {
			next[i] = values[pos]
		}
	}
	return next
}

// primaryKeyOf returns the values of the primary key of t in row, which has
// a value for each column of t in the order of its columns. The values are
// in the order of the key.
func primaryKeyOf(t *catalog.Table, row []types.Value) ([]types.Value, error) {
	pk := make([]types.Value, len(t.PrimaryKey.Columns))
	for i, id := range t.PrimaryKey.Columns {
		pos, found := t.ColumnIndex(id)
		if !found {
			return nil, fmt.Errorf("encode a row: the primary key %q of the table %d has the column ID %d, which is no column of the table", t.PrimaryKey.Name, t.ID, id)
		}
		pk[i] = row[pos]
	}
	return pk, nil
}
