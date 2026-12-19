package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// namespace returns the ID and the name of the namespace schema, or of the
// namespace public when schema is nil. It reads the name of the namespace
// from c. It returns OBJECT_NOT_FOUND when the namespace does not exist. The
// namespace system holds the system views, which a statement only reads: it
// returns INVALID_REQUEST for it, so each statement that creates, changes,
// or drops an object in it, or writes in it, fails.
func namespace(schema *syntax.Ident, c catalog.Reader) (catalog.ObjectID, string, error) {
	if schema == nil {
		return catalog.PublicID, catalog.PublicName, nil
	}
	name := schema.Name
	if name == catalog.SystemName {
		return 0, "", dberr.New(reasons.InvalidRequest, "the namespace "+catalog.SystemName+" holds the system views, which are read-only")
	}
	target, found, err := c.Name(catalog.NoNamespace, name)
	if err != nil {
		return 0, "", err
	}
	if !found {
		return 0, "", catalog.NotFound(catalog.ObjectSchema, dberr.IdentOf(schema))
	}
	if target.Kind != catalog.KindNamespace {
		return 0, "", fmt.Errorf("the name key of the namespace %q names a %s", name, target.Kind)
	}
	return target.ID, name, nil
}

// table returns the definition of the table name, and the name of its
// namespace. It reads the names and the definition from c. It returns
// OBJECT_NOT_FOUND when the namespace or the table does not exist.
func table(name *syntax.ObjectName, c catalog.Reader) (*catalog.Table, string, error) {
	ns, nsName, err := namespace(name.Schema, c)
	if err != nil {
		return nil, "", err
	}
	target, found, err := c.Name(ns, name.Name.Name)
	if err != nil {
		return nil, "", err
	}
	if !found {
		return nil, "", catalog.NotFound(catalog.ObjectTable, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
	}
	if target.Kind != catalog.KindTable {
		return nil, "", catalog.NotFound(catalog.ObjectTable, dberr.Qualified(nameIdent("schema", nsName), dberr.IdentOf(name.Name)))
	}
	d, found, err := c.Descriptor(target.ID)
	if err != nil {
		return nil, "", err
	}
	if !found {
		return nil, "", fmt.Errorf("the table %d has a name and no descriptor", target.ID)
	}
	t, ok := d.(*catalog.Table)
	if !ok {
		return nil, "", fmt.Errorf("the name of the table %d names a descriptor of a %s", target.ID, d.Object().Kind)
	}
	return t, nsName, nil
}
