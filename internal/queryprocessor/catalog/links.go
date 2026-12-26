package catalog

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A table-level LINK declares a path from one or more constituent columns of
// a table to a key of a target table: its primary key, or one of its UNIQUE
// constraints (TargetUnique). The constituent columns are in the order of the
// columns of that key. A default LINK is a read path alone: a read that
// follows it reads the target row by that key, and a row whose target does
// not exist gives NULL. An ENFORCED link also keeps referential integrity: a
// write needs the target row, and the removal of a target row, or a change
// of the values of its key, needs no row that still points to it. A row of
// the target whose UNIQUE key holds a NULL is the target of no row.
//
// The check of the rows that point to a removed row reads the child table
// without a scan of the whole table. The tenant column of the child table has
// one value in a tenant, so the check compares the constituent columns and the
// primary key of the child table without it. When the other constituent
// columns are none, or a prefix of the primary key, the check reads a range of
// rows (LinkCoveredByKey). Otherwise each of those columns that is not the
// sole column of a single-column primary key needs an explicit INDEX
// (LinkIndexColumns), and the check intersects their bitmaps. A read that
// finds the rows that point to target rows, for a condition or an order
// across the link, reads them in the same way. A link adds no index: every
// index is an explicit INDEX (<column>).
//
// The target table lists each link that points to it in IncomingTableLinks so
// that DELETE, TRUNCATE TABLE, DROP TABLE, DROP CONSTRAINT, and SET DATA TYPE
// of a column of its keys know all dependent links from the target descriptor
// alone. The links of a
// Stream and of a Queue are there too, and are never ENFORCED. Each item says
// whether its link is ENFORCED: only an ENFORCED link constrains a DELETE or a
// TRUNCATE TABLE of the target, while DROP TABLE, DROP CONSTRAINT, and SET
// DATA TYPE of a column of the key depend on every link.

// Link is a table-level LINK on a standard table: LINK <Name> (<Columns>) TO
// <TargetSchema>.<TargetName> [(<columns of the key>)] [ENFORCED].
type Link struct {
	ID           LinkID
	Name         string
	Columns      []ColumnID
	TargetTable  ObjectID
	TargetSchema string
	TargetName   string
	// Enforced is true for LINK ... ENFORCED.
	Enforced bool
	// TargetUnique is the ID of the UNIQUE constraint of the target whose
	// columns Columns match, or 0 for its primary key.
	TargetUnique ConstraintID
	// Stage is the online schema transition stage of the link. Its zero value
	// is StagePublic.
	Stage SchemaStage
}

// NewLink returns a Link with validated name and target table name.
func NewLink(name types.ValidName, columns []ColumnID, targetTable ObjectID, targetSchema, targetName types.ValidName, enforced bool, targetUnique ConstraintID) Link {
	return Link{
		Name:         name.String(),
		Columns:      columns,
		TargetTable:  targetTable,
		TargetSchema: targetSchema.String(),
		TargetName:   targetName.String(),
		Enforced:     enforced,
		TargetUnique: targetUnique,
	}
}

// IdentName returns the name of the link.
// An error or a log line names the link with it.
func (l Link) IdentName() string { return l.Name }

// TargetSchemaValidName returns the validated schema name of the target.
func (l Link) TargetSchemaValidName() (types.ValidName, error) {
	return types.ParseName("schema", l.TargetSchema)
}

// TargetSchemaIdent returns the validated schema identifier of the target.
func (l Link) TargetSchemaIdent() dberr.Ident {
	if sv, err := l.TargetSchemaValidName(); err == nil {
		return dberr.IdentOf(sv)
	}
	return dberr.Ident{}
}

// TargetNameIdent returns the validated table identifier of the target.
func (l Link) TargetNameIdent() dberr.Ident {
	if nv, err := types.ParseName("table", l.TargetName); err == nil {
		return dberr.IdentOf(nv)
	}
	return dberr.Ident{}
}

// IncomingTableLink is a LINK of a child table, Stream, or Queue that points
// to a table: the link Link of the object Table, whose kind is ChildKind:
// KindTable, KindStream, or KindQueue. Table is the ID of the target itself
// for a self-referencing link. TableName is the name of the child with its
// namespace. Enforced is true for LINK ... ENFORCED. TargetUnique is the
// TargetUnique of the link: the key of the table that it names.
type IncomingTableLink struct {
	ChildKind    ObjectKind
	Table        ObjectID
	Link         LinkID
	TableName    string
	LinkName     string
	Enforced     bool
	TargetUnique ConstraintID
	// Stage is the online schema transition stage of the incoming link. Its
	// zero value is StagePublic.
	Stage SchemaStage
}

// TableIdent returns the validated qualified identifier of the child object.
func (in IncomingTableLink) TableIdent() dberr.Ident {
	s, o := splitIdent(in.TableName)
	return dberr.Qualified(s, o)
}

// LinkIdent returns the validated identifier of the link.
func (in IncomingTableLink) LinkIdent() dberr.Ident {
	if lv, err := types.ParseName("link", in.LinkName); err == nil {
		return dberr.IdentOf(lv)
	}
	return dberr.Ident{}
}

// TargetKey returns the columns of the key of t that a link with the
// TargetUnique id names, in their order: the primary key for 0, and the
// columns of the UNIQUE constraint id otherwise. It returns false when t
// has no UNIQUE constraint id.
func (t *Table) TargetKey(id ConstraintID) ([]ColumnID, bool) {
	if id == 0 {
		return t.PrimaryKey.Columns, true
	}
	u, found := t.UniqueByID(id)
	return u.Columns, found
}

// KeyPositions returns the positions in the columns of t of the columns of
// the key that a link with the TargetUnique id names, in their order, and
// false when t has no such key.
func (t *Table) KeyPositions(id ConstraintID) ([]ColPos, bool) {
	cols, found := t.TargetKey(id)
	if !found {
		return nil, false
	}
	out := make([]ColPos, len(cols))
	for i, c := range cols {
		pos, found := t.ColumnIndex(c)
		if !found {
			return nil, false
		}
		out[i] = pos
	}
	return out, true
}

// UniqueByID returns the public UNIQUE constraint of t with the ID id, and
// true, or false when t has none.
func (t *Table) UniqueByID(id ConstraintID) (Unique, bool) {
	for _, u := range t.Uniques {
		if u.Stage == StagePublic && u.ID == id {
			return u, true
		}
	}
	return Unique{}, false
}

// LinksToUnique returns the links of IncomingTableLinks that name the
// UNIQUE constraint id of t.
func (t *Table) LinksToUnique(id ConstraintID) []IncomingTableLink {
	var out []IncomingTableLink
	for _, l := range t.IncomingTableLinks {
		if id != 0 && l.TargetUnique == id {
			out = append(out, l)
		}
	}
	return out
}

// WithoutTenant returns cols without the tenant column of t, in their order.
func (t *Table) WithoutTenant(cols []ColumnID) []ColumnID {
	if !t.HasTenant() || !slices.Contains(cols, t.TenantColumn) {
		return cols
	}
	return slices.DeleteFunc(slices.Clone(cols), func(c ColumnID) bool { return c == t.TenantColumn })
}

// LinkCoveredByKey reports whether the rows of t that point to one target
// row by l are one range of the keys of the rows of a tenant of t: the
// constituent columns of l without the tenant column of t are none, or a
// prefix of the primary key of t without the tenant column, in its order.
func (t *Table) LinkCoveredByKey(l Link) bool {
	cols := t.WithoutTenant(l.Columns)
	pk := t.WithoutTenant(t.PrimaryKey.Columns)
	return len(cols) <= len(pk) && slices.Equal(pk[:len(cols)], cols)
}

// LinkKeyPrefix returns the columns of the shortest prefix of the primary key
// of t that holds each constituent column of l other than the tenant column of
// t, in the order of the primary key. Each item is the position of that
// column in the columns of l, or -1 for the tenant column of t, which has
// the tenant of the rows. The rows of a tenant of t that point to one target
// row by l are the rows with these values when LinkCoveredByKey holds.
func (t *Table) LinkKeyPrefix(l Link) []int {
	n := 0
	for i, col := range t.PrimaryKey.Columns {
		if (!t.HasTenant() || col != t.TenantColumn) && slices.Contains(l.Columns, col) {
			n = i + 1
		}
	}
	out := make([]int, n)
	for i, col := range t.PrimaryKey.Columns[:n] {
		out[i] = -1
		if !t.HasTenant() || col != t.TenantColumn {
			out[i] = slices.Index(l.Columns, col)
		}
	}
	return out
}

// LinkIndexColumns returns the constituent columns of l that need an INDEX
// on t when l is ENFORCED: none when LinkCoveredByKey, and otherwise every
// constituent column except the tenant column of t and the sole column of a
// single-column primary key, in the order of l.
func (t *Table) LinkIndexColumns(l Link) []ColumnID {
	if t.LinkCoveredByKey(l) {
		return nil
	}
	var out []ColumnID
	for _, col := range t.WithoutTenant(l.Columns) {
		if len(t.PrimaryKey.Columns) == 1 && t.PrimaryKey.Columns[0] == col {
			continue
		}
		out = append(out, col)
	}
	return out
}

// AddIncomingTableLink adds l to IncomingTableLinks in sorted (ChildKind,
// Table, Link) order. It does nothing when t already lists the same
// (ChildKind, Table, Link).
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
	return cmp.Or(cmp.Compare(a.ChildKind, b.ChildKind), cmp.Compare(a.Table, b.Table), cmp.Compare(a.Link, b.Link))
}

// validateLinks checks the table-level links and incoming links of t.
func (t *Table) validateLinks() error {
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
		if l.Enforced {
			for _, col := range t.LinkIndexColumns(l) {
				if _, ok := t.IndexOf(col); !ok {
					return fmt.Errorf("%s is ENFORCED and has no index on column %d", what, col)
				}
			}
		}
		if l.TargetTable == t.ID {
			in := IncomingTableLink{ChildKind: KindTable, Table: t.ID, Link: l.ID}
			i, found := slices.BinarySearchFunc(t.IncomingTableLinks, in, compareTableLinks)
			switch {
			case !found:
				return fmt.Errorf("%s points to its table, which does not list it", what)
			case t.IncomingTableLinks[i].Enforced != l.Enforced:
				return fmt.Errorf("%s points to its table, which lists it with another ENFORCED", what)
			case t.IncomingTableLinks[i].TargetUnique != l.TargetUnique:
				return fmt.Errorf("%s points to its table, which lists it with another key", what)
			case t.IncomingTableLinks[i].Stage != l.Stage:
				return fmt.Errorf("%s points to its table, which lists it with stage %s instead of %s", what, t.IncomingTableLinks[i].Stage, l.Stage)
			}
		}
	}
	for i, l := range t.IncomingTableLinks {
		switch {
		case !eventOrTableKind(l.ChildKind):
			return fmt.Errorf("an incoming link of the table %d is from a %s, and a link is from a table, a stream, or a queue", t.ID, l.ChildKind)
		case l.Enforced && l.ChildKind != KindTable:
			return fmt.Errorf("an incoming link of the table %d is from the %s %d and is ENFORCED, and only a link of a table is ENFORCED", t.ID, l.ChildKind, l.Table)
		case l.Table == 0 || l.Link == 0 || l.TableName == "" || l.LinkName == "":
			return fmt.Errorf("an incoming link of the table %d has no table, link ID, table name, or link name", t.ID)
		case i > 0 && compareTableLinks(t.IncomingTableLinks[i-1], l) >= 0:
			return fmt.Errorf("the incoming links of the table %d are not in their order, or one is there twice", t.ID)
		}
		if _, found := t.TargetKey(l.TargetUnique); !found {
			return fmt.Errorf("the incoming link %q of the table %d names the unique constraint %d, which the table does not have", l.LinkName, t.ID, l.TargetUnique)
		}
	}
	return nil
}

// SetID gives t, a new table with the object ID 0, the object ID id. Self-links
// with target 0 get target id, and self incoming links get table id.
func (t *Table) SetID(id ObjectID) {
	t.ID = id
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
	fixTTLTableIDs(t, id)
}
