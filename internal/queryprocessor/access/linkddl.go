package access

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The definitions of the tables keep the links between them: the type of a
// REF column names its target, and the target lists the column in its
// IncomingLinks. A statement that creates or drops a table writes both
// sides. The statements that remove the rows of a table as a whole check
// the links that point to it, from the definition: a link of another table
// that points to the table makes DROP TABLE, DROP SCHEMA, and TRUNCATE
// TABLE fail with DEPENDENTS_EXIST, whatever the rows are. So the answer
// depends only on the schema, and on what the transaction truncated before.

// linkTargets writes the definition of each table that a link of the new
// table t points to, with the links of t that point to it. name is the name
// of t with its namespace. A link of t that points to t is in the
// definition of t.
func linkTargets(tx Txn, t *catalog.Table, name string) error {
	targets := linkedTargets{}
	for _, c := range t.Columns {
		if !c.IsLink() || catalog.ObjectID(c.Type.Target().ID) == t.ID {
			continue
		}
		target, err := targets.get(tx, c.Type.Target())
		if err != nil {
			return err
		}
		target.AddIncomingLink(catalog.IncomingLink{Table: t.ID, Column: c.ID, TableName: name})
	}
	return targets.put(tx)
}

// linkedTargets holds the definitions of the targets of links that a
// statement changes, in the order of their first change.
type linkedTargets struct {
	defs  []*catalog.Table
	names []string
}

// get returns the definition of the target, a copy that the statement
// changes and then writes with put.
func (ts *linkedTargets) get(tx Txn, target types.RefTarget) (*catalog.Table, error) {
	id := catalog.ObjectID(target.ID)
	if i := slices.IndexFunc(ts.defs, func(t *catalog.Table) bool { return t.ID == id }); i >= 0 {
		return ts.defs[i], nil
	}
	def, err := tableDef(tx, id)
	if err != nil {
		return nil, err
	}
	def = def.Clone()
	ts.defs, ts.names = append(ts.defs, def), append(ts.names, target.Name)
	return def, nil
}

// put writes the definitions that get returned.
func (ts *linkedTargets) put(tx Txn) error {
	for i, def := range ts.defs {
		if err := putDefinition(tx, def, ts.names[i]); err != nil {
			return err
		}
	}
	return nil
}

// tableDef returns the definition of the table id, which tx reads.
func tableDef(tx Txn, id catalog.ObjectID) (*catalog.Table, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return nil, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil, fmt.Errorf("the table %d, which a link points to, has no definition", id)
	}
	return def, nil
}

// droppedTable is a table that a statement drops: its name in the
// namespace ns, its name with its namespace, and its definition.
type droppedTable struct {
	ns         catalog.ObjectID
	name, full string
	def        *catalog.Table
}

// dropTables drops the tables of one statement, as DropTable drops one. It
// fails with DEPENDENTS_EXIST when a link of a table that the statement does
// not drop points to one of them. It writes the definition of each other
// table that a link of the tables points to, without those links. what
// names the statement in the error, such as "DROP TABLE".
func dropTables(tx Txn, tables []droppedTable, what string) error {
	dropped := func(id catalog.ObjectID) bool {
		return slices.ContainsFunc(tables, func(d droppedTable) bool { return d.def.ID == id })
	}
	for _, d := range tables {
		for _, l := range d.def.IncomingLinks {
			if !dropped(l.Table) {
				return linkedTable(tx, d.full, l, what)
			}
		}
	}
	targets := linkedTargets{}
	for _, d := range tables {
		for _, c := range d.def.Columns {
			if !c.IsLink() || dropped(catalog.ObjectID(c.Type.Target().ID)) {
				continue
			}
			target, err := targets.get(tx, c.Type.Target())
			if err != nil {
				return err
			}
			target.RemoveIncomingLinks(d.def.ID)
		}
	}
	if err := targets.put(tx); err != nil {
		return err
	}
	for _, d := range tables {
		tx.Delete(catalog.NameKey(d.ns, d.name))
		tx.Delete(catalog.DescriptorKey(d.def.ID))
		deleteSpans(tx, TableSpans(d.def.ID))
	}
	return nil
}

// checkTruncate fails with DEPENDENTS_EXIST when a link of another table
// points to the table t, whose name with its namespace is name, and whose
// rows of the tenant ten, or of every tenant for the zero ID, a TRUNCATE
// TABLE removes: unless the transaction truncated the rows of that table
// that the link can hold, and wrote no row of it since. Then it records the
// truncation in the transaction.
func checkTruncate(tx Txn, t *catalog.Table, name string, ten tenant.ID) error {
	for _, l := range t.IncomingLinks {
		if l.Table != t.ID && !tx.HasTruncated(l.Table, ten) {
			return linkedTable(tx, name, l, truncateTable)
		}
	}
	tx.Truncated(t, ten)
	return nil
}

// truncateTable is the name of the statement TRUNCATE TABLE in the errors.
const truncateTable = "TRUNCATE TABLE"

// linkedTable returns the DEPENDENTS_EXIST error of the statement what,
// which removes the rows of the table name as a whole, while the link l
// points to it.
func linkedTable(tx Txn, name string, l catalog.IncomingLink, what string) error {
	hint := "drop that table first, or in the same statement"
	if what == truncateTable {
		hint = "truncate that table first in the same transaction"
	}
	def, err := tableDef(tx, l.Table)
	if err != nil {
		return err
	}
	pos, found := def.ColumnIndex(l.Column)
	if !found {
		return fmt.Errorf("the link %d of the table %d, which points to the table %s, is no column of the table", l.Column, l.Table, name)
	}
	column := def.Columns[pos].Name
	//msgcheck:allow the message and the metadata hold the names of tables and of a column, which the rule allows; what is a constant of the callers
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("%s of the table %s, which the column %s of the table %s points to; %s", what, name, column, l.TableName, hint),
		dberr.Field(reasons.MetadataObjectType, "column"),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, LinkName(l.TableName, column)))
}
