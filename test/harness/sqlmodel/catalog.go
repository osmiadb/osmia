package sqlmodel

import (
	"fmt"
	"maps"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// Catalog is one version of the catalog of the namespace public: the tables
// and the nominal types by their object IDs, and the ID of the object of each
// name. A statement binds its names against one Catalog (Bind). The model
// does not change a Catalog that a Bound holds: a change of a definition
// makes a new Catalog (Clone).
//
// A Stream or a Queue is a table of the Catalog whose columns are those of
// its events (EventTable), which PutEvents marks: a query reads its events
// with their system columns, and an EMIT writes it.
type Catalog struct {
	layout    TenantLayout
	tables    map[catalog.ObjectID]*catalog.Table
	names     map[string]catalog.ObjectID
	events    map[catalog.ObjectID]bool
	types     map[catalog.ObjectID]*catalog.NominalType
	typeNames map[string]catalog.ObjectID
	// tableName and typeName hold the name of each table and of each nominal
	// type.
	tableName, typeName map[catalog.ObjectID]string
}

// NewCatalog returns a Catalog with no object under DefaultTenantLayout.
func NewCatalog() *Catalog {
	return NewCatalogFor(DefaultTenantLayout())
}

// NewCatalogFor returns a Catalog with no object under layout.
func NewCatalogFor(layout TenantLayout) *Catalog {
	return &Catalog{
		layout: layout,
		tables: map[catalog.ObjectID]*catalog.Table{}, names: map[string]catalog.ObjectID{}, events: map[catalog.ObjectID]bool{},
		types: map[catalog.ObjectID]*catalog.NominalType{}, typeNames: map[string]catalog.ObjectID{},
		tableName: map[catalog.ObjectID]string{}, typeName: map[catalog.ObjectID]string{},
	}
}

// Layout returns the TenantLayout of c.
func (c *Catalog) Layout() TenantLayout {
	if c == nil {
		return DefaultTenantLayout()
	}
	return c.layout
}

// Clone returns a copy of c that shares the definitions, which the model
// does not change.
func (c *Catalog) Clone() *Catalog {
	return &Catalog{
		layout: c.layout,
		tables: maps.Clone(c.tables), names: maps.Clone(c.names), events: maps.Clone(c.events), types: maps.Clone(c.types), typeNames: maps.Clone(c.typeNames),
		tableName: maps.Clone(c.tableName), typeName: maps.Clone(c.typeName),
	}
}

// PutTable gives the name name to the table t, in place of any table or name
// that c had for either. It fails when another object has the name.
func (c *Catalog) PutTable(name string, t *catalog.Table) error {
	if id, ok := c.names[name]; ok && id != t.ID {
		return fmt.Errorf("the name %s names the table %d, and not the table %d", name, id, t.ID)
	}
	if old, ok := c.nameOf(t.ID); ok && old != name {
		delete(c.names, old)
	}
	c.tables[t.ID], c.names[name], c.tableName[t.ID] = t, t.ID, name
	return nil
}

// PutEvents gives the name name to the Stream or the Queue whose events
// have the columns of t (EventTable), as PutTable does for a table.
func (c *Catalog) PutEvents(name string, t *catalog.Table) error {
	if err := c.PutTable(name, t); err != nil {
		return err
	}
	c.events[t.ID] = true
	return nil
}

// IsEvents reports whether the object id is a Stream or a Queue.
func (c *Catalog) IsEvents(id catalog.ObjectID) bool { return c.events[id] }

// DropTable removes the table id and its name.
func (c *Catalog) DropTable(id catalog.ObjectID) {
	if name, ok := c.nameOf(id); ok {
		delete(c.names, name)
	}
	delete(c.tables, id)
	delete(c.tableName, id)
	delete(c.events, id)
}

// PutType gives the name name to the nominal type nt.
func (c *Catalog) PutType(name string, nt *catalog.NominalType) {
	if old, ok := c.typeNameOf(nt.ID); ok && old != name {
		delete(c.typeNames, old)
	}
	c.types[nt.ID], c.typeNames[name], c.typeName[nt.ID] = nt, nt.ID, name
}

// DropType removes the nominal type id and its name.
func (c *Catalog) DropType(id catalog.ObjectID) {
	if name, ok := c.typeNameOf(id); ok {
		delete(c.typeNames, name)
	}
	delete(c.types, id)
	delete(c.typeName, id)
}

// Table returns the table of the name, which can have the namespace public
// before it.
func (c *Catalog) Table(name string) (*catalog.Table, bool) {
	id, ok := c.names[strings.TrimPrefix(name, catalog.PublicName+".")]
	if !ok {
		return nil, false
	}
	t, ok := c.tables[id]
	return t, ok
}

// TableByID returns the table id and its name.
func (c *Catalog) TableByID(id catalog.ObjectID) (*catalog.Table, string, bool) {
	t, ok := c.tables[id]
	if !ok {
		return nil, "", false
	}
	name, _ := c.nameOf(id)
	return t, name, true
}

// Tables returns the tables of c by their IDs. The caller does not change
// the map.
func (c *Catalog) Tables() map[catalog.ObjectID]*catalog.Table { return c.tables }

// Type returns the nominal type of the name.
func (c *Catalog) Type(name string) (*catalog.NominalType, bool) {
	id, ok := c.typeNames[name]
	if !ok {
		return nil, false
	}
	nt, ok := c.types[id]
	return nt, ok && nt != nil
}

// nameOf returns the name of the table id.
func (c *Catalog) nameOf(id catalog.ObjectID) (string, bool) {
	name, ok := c.tableName[id]
	return name, ok
}

// typeNameOf returns the name of the nominal type id.
func (c *Catalog) typeNameOf(id catalog.ObjectID) (string, bool) {
	name, ok := c.typeName[id]
	return name, ok
}
