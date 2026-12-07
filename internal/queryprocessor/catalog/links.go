package catalog

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A link is a column of the type REF(<table>) or Nullable(REF(<table>)):
// each value of the column names a row of the table, its target, by the
// value of the primary key of that row. The target has a primary key of one
// column, and the type of the REF holds the type of that column.
//
// A link has a key that begins with the column, so that a read finds the
// rows that point to a row of the target. When the primary key of the table
// of the link begins with the column, the primary key is that key.
// Otherwise the table has a RefKey for the column: entries of the kind of
// the entries of an index, one for each row.
//
// The target lists each link that points to it in its IncomingLinks, so
// that a statement that removes a row of the target, or that drops the
// target, knows the links to check from the definition of the target alone.
// A statement that creates a link writes the definition of the target with
// the link. That write is no conflict of the transactions that used the
// target: when the catalog changed after the snapshot of a transaction, its
// commit builds its writes again with the new definitions, and reads
// nothing again. A link that the new definition of the target adds is a
// rule on the rows of the target that a write checks with a read, so the
// commit of a transaction that wrote rows of the target with the definition
// before conflicts on the definition, and its next run checks the link.

// RefKey is the key of a REF column whose values the primary key of its
// table does not begin with. Its entries hold the value of the column and
// the primary key of the row. It takes its ID from the IDs of the indexes of
// the table, because its entries are of the kind of the entries of an index.
type RefKey struct {
	ID     IndexID
	Column ColumnID
	// KeyVersion is the version of the encoding of the keys of the entries.
	KeyVersion KeyVersion
}

// IncomingLink is a REF column that points to a table: the column Column
// of the table Table. TableName is the name of that table with its
// namespace, for the errors that name the column. Table is the ID of the
// target itself for a column that points to its own table.
type IncomingLink struct {
	Table     ObjectID
	Column    ColumnID
	TableName string
}

// IsLink reports whether c is a link: a column of a REF type.
func (c Column) IsLink() bool { return c.Type.Kind() == types.Ref }

// KeyLeads reports whether the primary key of t begins with the column id,
// so that the primary key is the key of the column.
func (t *Table) KeyLeads(id ColumnID) bool {
	return len(t.PrimaryKey.Columns) > 0 && t.PrimaryKey.Columns[0] == id
}

// AddRefKey adds the key of the REF column id to t. The key gets the ID
// after t.MaxIndexID, as an index does, and the key version of a new index.
// AddRefKey fails when t has given the highest IndexID. EncodeDescriptor
// checks the column.
func (t *Table) AddRefKey(id ColumnID) error {
	if t.MaxIndexID == math.MaxUint32 {
		return fmt.Errorf("add the key of the column %d to the table %d: the table has given every index ID up to %d", id, t.ID, t.MaxIndexID)
	}
	t.MaxIndexID++
	t.RefKeys = append(t.RefKeys, RefKey{ID: t.MaxIndexID, Column: id, KeyVersion: NewEntryKeyVersion})
	return nil
}

// RefKeyOf returns the key of the REF column id of t. found is false when
// t has no such key: the column is no link, or the primary key begins with
// it.
func (t *Table) RefKeyOf(id ColumnID) (k RefKey, found bool) {
	for _, k := range t.RefKeys {
		if k.Column == id {
			return k, true
		}
	}
	return RefKey{}, false
}

// AddIncomingLink adds the link l to the links that point to t, in their
// order. It does nothing when t has the link.
func (t *Table) AddIncomingLink(l IncomingLink) {
	i, found := slices.BinarySearchFunc(t.IncomingLinks, l, compareLinks)
	if !found {
		t.IncomingLinks = slices.Insert(t.IncomingLinks, i, l)
	}
}

// RemoveIncomingLinks removes from the links that point to t each link of
// the table id.
func (t *Table) RemoveIncomingLinks(id ObjectID) {
	t.IncomingLinks = slices.DeleteFunc(t.IncomingLinks, func(l IncomingLink) bool { return l.Table == id })
}

// RemoveIncomingLink removes from the links that point to t the link of the
// column col of the table id, and keeps the other links of that table.
func (t *Table) RemoveIncomingLink(id ObjectID, col ColumnID) {
	t.IncomingLinks = slices.DeleteFunc(t.IncomingLinks, func(l IncomingLink) bool { return l.Table == id && l.Column == col })
}

// compareLinks orders the links by their tables, and then by their columns.
func compareLinks(a, b IncomingLink) int {
	return cmp.Or(cmp.Compare(a.Table, b.Table), cmp.Compare(a.Column, b.Column))
}

// validateLinks checks the links of t: a REF is the type of a column, and
// no part of it. Each REF column whose values the primary key of t does not
// begin with has one key, and no other column has one. Each key has an ID
// from 1 to t.MaxIndexID that no index and no other key has, and a known key
// version. The links that point to t are in their order, each once, and
// each has a table, a column, and the name of the table. A link of t that
// points to t is among them.
func (t *Table) validateLinks() error {
	for _, c := range t.Columns {
		if err := checkNoRefIn(c.Type.NonNull(), c.Name, t.ID); err != nil {
			return err
		}
		_, has := t.RefKeyOf(c.ID)
		switch need := c.IsLink() && !t.KeyLeads(c.ID); {
		case need && !has:
			return fmt.Errorf("the REF column %q of the table %d has no key", c.Name, t.ID)
		case !need && has:
			return fmt.Errorf("the column %q of the table %d has a key of a REF column, and needs none", c.Name, t.ID)
		}
		if c.IsLink() && c.Type.Target().ID == uint64(t.ID) {
			l := IncomingLink{Table: t.ID, Column: c.ID}
			if _, found := slices.BinarySearchFunc(t.IncomingLinks, l, compareLinks); !found {
				return fmt.Errorf("the REF column %q of the table %d points to its table, which does not list it", c.Name, t.ID)
			}
		}
	}
	for i, k := range t.RefKeys {
		what := fmt.Sprintf("the key %d of the REF column %d of the table %d", k.ID, k.Column, t.ID)
		switch {
		case k.ID == 0 || k.ID > t.MaxIndexID:
			return fmt.Errorf("%s has an ID that is not from 1 to the highest index ID %d", what, t.MaxIndexID)
		case k.KeyVersion != KeyVersion1:
			return fmt.Errorf("%s has the key version %d, which this build does not know", what, k.KeyVersion)
		case slices.ContainsFunc(t.Indexes, func(ix Index) bool { return ix.ID == k.ID }) ||
			slices.ContainsFunc(t.RefKeys[:i], func(o RefKey) bool { return o.ID == k.ID }):
			return fmt.Errorf("%s has the ID of another index or key", what)
		case slices.ContainsFunc(t.RefKeys[:i], func(o RefKey) bool { return o.Column == k.Column }):
			return fmt.Errorf("%s is the second key of the column", what)
		}
	}
	for i, l := range t.IncomingLinks {
		switch {
		case l.Table == 0 || l.Column == 0 || l.TableName == "":
			return fmt.Errorf("a link that points to the table %d has no table, no column, or no name of its table", t.ID)
		case i > 0 && compareLinks(t.IncomingLinks[i-1], l) >= 0:
			return fmt.Errorf("the links that point to the table %d are not in their order, or one is there twice", t.ID)
		}
	}
	return nil
}

// checkNoRefIn fails when the type typ of the column name of the table id
// holds a REF in a part: in an element of an Array, a key or a value of a
// Map, or a field of a Struct.
func checkNoRefIn(typ types.Type, name string, id ObjectID) error {
	var parts []types.Type
	// The other kinds have no part.
	//exhaustive:ignore
	switch typ.Kind() {
	case types.Array:
		parts = []types.Type{typ.Elem()}
	case types.Map:
		parts = []types.Type{typ.Key(), typ.Value()}
	case types.Struct:
		for _, f := range typ.Fields() {
			parts = append(parts, f.Type)
		}
	}
	for _, p := range parts {
		if p.Kind() == types.Ref {
			return fmt.Errorf("the column %q of the table %d has a REF in a part of its type", name, id)
		}
		if err := checkNoRefIn(p.NonNull(), name, id); err != nil {
			return err
		}
	}
	return nil
}

// SetID gives t, a new table with the object ID 0, the object ID id. A link
// of t to t itself, which has the target 0 before, gets the target id, in
// the type of its column and in the links that point to t.
func (t *Table) SetID(id ObjectID) {
	t.ID = id
	for i, c := range t.Columns {
		if c.IsLink() && c.Type.Target().ID == 0 {
			t.Columns[i].Type = retarget(c.Type, id)
		}
	}
	for i, l := range t.IncomingLinks {
		if l.Table == 0 {
			t.IncomingLinks[i].Table = id
		}
	}
}

// retarget returns the REF type typ, Nullable or not, with the target id.
func retarget(typ types.Type, id ObjectID) types.Type {
	target := typ.Target()
	target.ID = uint64(id)
	out := types.RefOf(target, typ.KeyType())
	if typ.Nullable() {
		out, _ = types.NullableOf(out)
	}
	return out
}
