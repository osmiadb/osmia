package catalog

import (
	"cmp"
	"fmt"
	"math"
	"slices"
)

// A table-level LINK declares a referential relationship from one or more
// constituent columns of a standard table to the primary key of a target
// standard table. When a link's constituent columns do not match a prefix of
// its table's primary key, each constituent column (other than the sole column
// of a 1-column primary key) maintains an automatic single-column bitmap index
// shared with any explicit INDEX on that column.
//
// The target table lists each link that points to it in IncomingTableLinks so
// that DELETE, primary key UPDATE, TRUNCATE TABLE, and DROP TABLE know all
// dependent links from the target descriptor alone.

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
}
