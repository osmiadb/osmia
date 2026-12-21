package rowwrite

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Conflict finds the row of docs that has the values of a new row in the
// columns of a key: the primary key, or the unique constraint (n, s). A
// row with NULL in s conflicts with no row on the constraint. A row of
// another tenant does not conflict, and a statement without a tenant ID
// finds the row in the tenant of the new row.
func TestConflictFindsTheRowWithTheValuesOfAKey(t *testing.T) {
	str := types.StringValue
	row := func(tbl codec.Table, id int64, s types.Value, n int64, tn string) []types.Value {
		r := []types.Value{types.Int64Value(id), s, types.Int64Value(n), types.ArrayValue(nil)}
		if tbl.Def.HasTenant() {
			r = append(r, str(tn))
		}
		return r
	}
	plain, tenanted := docs(t, 9, false), docs(t, 10, true)
	m := &memTxn{keys: map[string][]byte{}}
	for _, r := range []struct {
		tbl    codec.Table
		values []types.Value
	}{
		{plain, row(plain, 1, str("a"), 1, "")},
		{plain, row(plain, 2, types.Null(), 2, "")},
		{tenanted, row(tenanted, 1, str("a"), 1, "t1")},
	} {
		if err := Apply(m, statement(t), &r.tbl, "the rows", Change{New: encoded(t, r.tbl, r.values)}); err != nil {
			t.Fatal(err)
		}
	}
	pk := catalog.PKKey()
	unique := catalog.UniqueKey(plain.Def.Uniques[0].ID)
	t1 := tenanted
	t1.Tenant = tenantID(t, "t1")
	for _, c := range []struct {
		name string
		tbl  codec.Table
		key  catalog.Key
		new  []types.Value
		// want is the id of the row that the new row conflicts with, or 0.
		want int64
	}{
		{"the primary key of a row", plain, pk, row(plain, 1, str("b"), 9, ""), 1},
		{"a primary key that no row has", plain, pk, row(plain, 3, str("a"), 1, ""), 0},
		{"the values of the constraint of a row", plain, unique, row(plain, 3, str("a"), 1, ""), 1},
		{"the values of the constraint with another n", plain, unique, row(plain, 3, str("a"), 2, ""), 0},
		{"NULL in the constraint", plain, unique, row(plain, 3, types.Null(), 2, ""), 0},
		{"the constraint in the tenant of the row", t1, unique, row(tenanted, 3, str("a"), 1, "t1"), 1},
		{"the constraint in another tenant", tenanted, unique, row(tenanted, 3, str("a"), 1, "t2"), 0},
		{"the constraint without a tenant ID", tenanted, unique, row(tenanted, 3, str("a"), 1, "t1"), 1},
		{"the primary key without a tenant ID", tenanted, pk, row(tenanted, 1, str("b"), 2, "t1"), 1},
	} {
		old, found, err := Conflict(m, statement(t), c.tbl, c.key, *encoded(t, c.tbl, c.new))
		switch {
		case err != nil:
			t.Errorf("%s: Conflict = %v", c.name, err)
		case found != (c.want != 0):
			t.Errorf("%s: Conflict found a row: %v, want %v", c.name, found, c.want != 0)
		case found && old.Values[0].AsInt64() != c.want:
			t.Errorf("%s: Conflict found the row %v, want the row %d", c.name, old.Values, c.want)
		case found && !slices.Equal(old.Key(), encoded(t, c.tbl, old.Values).Key()):
			t.Errorf("%s: Conflict found the row %v with the key %x, want the key of its values", c.name, old.Values, old.Key())
		}
	}
}
