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

// Link is a table-level LINK on a standard table: LINK <Name> (<Columns>) TO
// <TargetSchema>.<TargetName>.
type Link struct {
	ID           LinkID
	Name         string
	Columns      []ColumnID
	TargetTable  ObjectID
	TargetSchema string
	TargetName   string
}

// IncomingTableLink is a table-level LINK of a child table that points to a
// table: the link Link of the table Table. Table is the ID of the target
// itself for a self-referencing link.
type IncomingTableLink struct {
	Table     ObjectID
	Link      LinkID
	TableName string
	LinkName  string
}

// AddLink adds a table-level LINK to t and returns its assigned LinkID.
func (t *Table) AddLink(name string, columns []ColumnID, target ObjectID, targetSchema, targetName string) (LinkID, error) {
	if t.MaxLinkID == math.MaxUint32 {
		return 0, fmt.Errorf("add the link %q to the table %d: the table has given every link ID up to %d", name, t.ID, t.MaxLinkID)
	}
	t.MaxLinkID++
	t.Links = append(t.Links, Link{
		ID:           t.MaxLinkID,
		Name:         name,
		Columns:      slices.Clone(columns),
		TargetTable:  target,
		TargetSchema: targetSchema,
		TargetName:   targetName,
	})
	return t.MaxLinkID, nil
}

// LinkByName returns the table-level LINK with the name name, and true, or
// false when t has no such link.
func (t *Table) LinkByName(name string) (Link, bool) {
	for _, l := range t.Links {
		if l.Name == name {
			return l, true
		}
	}
	return Link{}, false
}

// LinkByID returns the table-level LINK with the ID id, and true, or false
// when t has no such link.
func (t *Table) LinkByID(id LinkID) (Link, bool) {
	for _, l := range t.Links {
		if l.ID == id {
			return l, true
		}
	}
	return Link{}, false
}

// HasLink reports whether t has a table-level LINK with the name name.
func (t *Table) HasLink(name string) bool {
	_, ok := t.LinkByName(name)
	return ok
}

// LinkMatchesPKPrefix reports whether l's constituent columns match a prefix
// of t's primary key in exact order. A matching link uses the primary key
// directly and needs no automatic secondary bitmap index.
func (t *Table) LinkMatchesPKPrefix(l Link) bool {
	return len(l.Columns) > 0 && len(l.Columns) <= len(t.PrimaryKey.Columns) &&
		slices.Equal(t.PrimaryKey.Columns[:len(l.Columns)], l.Columns)
}

// IsLinkAutoIndex reports whether col requires an automatic single-column
// bitmap index on t because it participates in at least one non-PK-prefix
// table-level LINK and is not the sole column of a 1-column primary key.
func (t *Table) IsLinkAutoIndex(col ColumnID) bool {
	if t.AppendOnly {
		return false
	}
	if len(t.PrimaryKey.Columns) == 1 && t.PrimaryKey.Columns[0] == col {
		return false
	}
	for _, l := range t.Links {
		if !t.LinkMatchesPKPrefix(l) && slices.Contains(l.Columns, col) {
			return true
		}
	}
	return false
}

// AddIncomingTableLink adds l to IncomingTableLinks in sorted (Table, Link)
// order. It does nothing when t already lists the same (Table, Link).
func (t *Table) AddIncomingTableLink(l IncomingTableLink) {
	i, found := slices.BinarySearchFunc(t.IncomingTableLinks, l, compareTableLinks)
	if !found {
		t.IncomingTableLinks = slices.Insert(t.IncomingTableLinks, i, l)
	}
}

// RemoveIncomingTableLinks removes every incoming table-level link of table id.
func (t *Table) RemoveIncomingTableLinks(id ObjectID) {
	t.IncomingTableLinks = slices.DeleteFunc(t.IncomingTableLinks, func(l IncomingTableLink) bool { return l.Table == id })
}

// RemoveIncomingTableLink removes the incoming table-level link (id, linkID).
func (t *Table) RemoveIncomingTableLink(id ObjectID, linkID LinkID) {
	t.IncomingTableLinks = slices.DeleteFunc(t.IncomingTableLinks, func(l IncomingTableLink) bool { return l.Table == id && l.Link == linkID })
}

func compareTableLinks(a, b IncomingTableLink) int {
	return cmp.Or(cmp.Compare(a.Table, b.Table), cmp.Compare(a.Link, b.Link))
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
	for i, l := range t.Links {
		what := fmt.Sprintf("the link %q of the table %d", l.Name, t.ID)
		switch {
		case l.ID == 0 || l.ID > t.MaxLinkID:
			return fmt.Errorf("%s has the ID %d, which is not from 1 to the highest link ID %d", what, l.ID, t.MaxLinkID)
		case l.Name == "":
			return fmt.Errorf("the link %d of the table %d has no name", l.ID, t.ID)
		case len(l.Columns) == 0:
			return fmt.Errorf("%s has no column", what)
		case l.TargetTable == 0 || l.TargetSchema == "" || l.TargetName == "":
			return fmt.Errorf("%s has no target table", what)
		}
		if _, found := t.ColumnIndexByName(l.Name); found {
			return fmt.Errorf("%s shares a name with a column of the table", what)
		}
		for _, other := range t.Links[:i] {
			if other.ID == l.ID {
				return fmt.Errorf("the table %d has two links with the ID %d", t.ID, l.ID)
			}
			if other.Name == l.Name {
				return fmt.Errorf("the table %d has two links with the name %q", t.ID, l.Name)
			}
		}
		if err := t.checkKeyColumns(what, l.Columns, func(c Column) bool { return c.Generated == nil && c.Type.Keyable() }); err != nil {
			return err
		}
		if !t.LinkMatchesPKPrefix(l) {
			for _, col := range l.Columns {
				if len(t.PrimaryKey.Columns) == 1 && t.PrimaryKey.Columns[0] == col {
					continue
				}
				if _, ok := t.IndexOf(col); !ok {
					return fmt.Errorf("%s needs an automatic index on column %d", what, col)
				}
			}
		}
		if l.TargetTable == t.ID {
			in := IncomingTableLink{Table: t.ID, Link: l.ID}
			if _, found := slices.BinarySearchFunc(t.IncomingTableLinks, in, compareTableLinks); !found {
				return fmt.Errorf("%s points to its table, which does not list it", what)
			}
		}
	}
	for i, l := range t.IncomingTableLinks {
		switch {
		case l.Table == 0 || l.Link == 0 || l.TableName == "" || l.LinkName == "":
			return fmt.Errorf("an incoming link of the table %d has no table, link ID, table name, or link name", t.ID)
		case i > 0 && compareTableLinks(t.IncomingTableLinks[i-1], l) >= 0:
			return fmt.Errorf("the incoming links of the table %d are not in their order, or one is there twice", t.ID)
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
	for i, l := range t.Links {
		if l.TargetTable == 0 {
			t.Links[i].TargetTable = id
		}
	}
	for i, l := range t.IncomingTableLinks {
		if l.Table == 0 {
			t.IncomingTableLinks[i].Table = id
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
