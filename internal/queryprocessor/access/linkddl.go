package access

import (
	"fmt"
	"maps"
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
		target, err := targets.get(tx, catalog.ObjectID(c.Type.Target().ID), c.Type.Target().Name)
		if err != nil {
			return err
		}
		target.AddIncomingLink(catalog.IncomingLink{Table: t.ID, Column: c.ID, TableName: name})
	}
	for _, l := range t.Links {
		if l.TargetTable == t.ID {
			continue
		}
		target, err := targets.get(tx, l.TargetTable, l.TargetSchema+"."+l.TargetName)
		if err != nil {
			return err
		}
		target.AddIncomingTableLink(catalog.IncomingTableLink{Table: t.ID, Link: l.ID, TableName: name, LinkName: l.Name})
	}
	return targets.put(tx)
}

// linkedTargets holds the definitions of the targets of links that a
// statement changes, in the order of their first change.
type linkedTargets struct {
	defs  []*catalog.Table
	names []string
}

// get returns the definition of the target id, a copy that the statement
// changes and then writes with put.
func (ts *linkedTargets) get(tx Txn, id catalog.ObjectID, name string) (*catalog.Table, error) {
	if i := slices.IndexFunc(ts.defs, func(t *catalog.Table) bool { return t.ID == id }); i >= 0 {
		return ts.defs[i], nil
	}
	def, err := tableDef(tx, id)
	if err != nil {
		return nil, err
	}
	def = def.Clone()
	ts.defs, ts.names = append(ts.defs, def), append(ts.names, name)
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
		for _, l := range d.def.IncomingTableLinks {
			if !dropped(l.Table) {
				return tableLinkedTable(d.full, l, what)
			}
		}
	}
	targets := linkedTargets{}
	for _, d := range tables {
		for _, c := range d.def.Columns {
			if !c.IsLink() || dropped(catalog.ObjectID(c.Type.Target().ID)) {
				continue
			}
			target, err := targets.get(tx, catalog.ObjectID(c.Type.Target().ID), c.Type.Target().Name)
			if err != nil {
				return err
			}
			target.RemoveIncomingLinks(d.def.ID)
		}
		for _, l := range d.def.Links {
			if dropped(l.TargetTable) {
				continue
			}
			target, err := targets.get(tx, l.TargetTable, l.TargetSchema+"."+l.TargetName)
			if err != nil {
				return err
			}
			target.RemoveIncomingTableLinks(d.def.ID)
		}
	}
	if err := targets.put(tx); err != nil {
		return err
	}
	if err := removeTablesTypeUsers(tx, tables); err != nil {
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
	for _, l := range t.IncomingTableLinks {
		if l.Table != t.ID && !tx.HasTruncated(l.Table, ten) {
			return tableLinkedTable(name, l, truncateTable)
		}
	}
	tx.Truncated(t, ten)
	return nil
}

// tableLinkedTable returns the DEPENDENTS_EXIST error of the statement what
// when a table-level LINK l of another table points to name.
func tableLinkedTable(name string, l catalog.IncomingTableLink, what string) error {
	hint := "drop that link or table first, or in the same statement"
	if what == truncateTable {
		hint = "truncate that table first in the same transaction"
	}
	//msgcheck:allow the message and the metadata hold the names of tables and of a link, which the rule allows; what is a constant of the callers
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("%s of the table %s, which the link %s of the table %s points to; %s", what, name, l.LinkName, l.TableName, hint),
		dberr.Field(reasons.MetadataObjectType, "link"),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, LinkName(l.TableName, l.LinkName)))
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

// droppedType is a nominal type that a statement drops.
type droppedType struct {
	ns         catalog.ObjectID
	name, full string
	id         catalog.ObjectID
}

// typeDef returns the definition of the nominal type id, which tx reads.
func typeDef(tx Txn, id catalog.ObjectID) (*catalog.NominalType, error) {
	d, found, err := catalog.Get(unnamed(tx)).Descriptor(id)
	if err != nil {
		return nil, err
	}
	nt, ok := d.(*catalog.NominalType)
	if !found || !ok {
		return nil, fmt.Errorf("the nominal type %d has no definition", id)
	}
	return nt, nil
}

// dropType removes dt when no table column uses it, or fails with
// DEPENDENTS_EXIST naming the first column that still uses it.
func dropType(tx Txn, dt droppedType, what string) error {
	nt, err := typeDef(tx, dt.id)
	if err != nil {
		return err
	}
	if len(nt.Users) > 0 {
		u := nt.Users[0]
		def, err := tableDef(tx, u.Table)
		if err != nil {
			return err
		}
		pos, found := def.ColumnIndex(u.Column)
		if !found {
			return fmt.Errorf("the column %d of the table %d, which uses the nominal type %s, is no column of the table", u.Column, u.Table, dt.full)
		}
		column := def.Columns[pos].Name
		//msgcheck:allow the message and the metadata hold the names of a type, a table, and a column, which the rule allows; what is a constant of the callers
		return dberr.New(reasons.DependentsExist, fmt.Sprintf("%s of the type %s, which the column %s of the table %s uses; drop or alter that column first", what, dt.full, column, u.TableName),
			dberr.Field(reasons.MetadataObjectType, "column"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, LinkName(u.TableName, column)))
	}
	tx.Delete(catalog.NameKey(dt.ns, dt.name))
	tx.Delete(catalog.DescriptorKey(dt.id))
	return nil
}

// collectNominalTypes adds every nominal type referenced anywhere in t
// (including inside Nullable, Array, Map, and Struct) to out, mapping its
// object ID to its qualified name.
func collectNominalTypes(t types.Type, out map[catalog.ObjectID]string) {
	t = t.NonNull()
	//exhaustive:ignore
	switch t.Kind() {
	case types.Nominal:
		target := t.NominalTarget()
		if target.ID != 0 {
			out[catalog.ObjectID(target.ID)] = target.FullName()
		}
	case types.Array:
		collectNominalTypes(t.Elem(), out)
	case types.Map:
		collectNominalTypes(t.Key(), out)
		collectNominalTypes(t.Value(), out)
	case types.Struct:
		for _, f := range t.Fields() {
			collectNominalTypes(f.Type, out)
		}
	}
}

// addTableTypeUsers registers every column of t that uses a nominal type in
// that nominal type's Users list.
func addTableTypeUsers(tx Txn, t *catalog.Table, full string) error {
	names := map[catalog.ObjectID]string{}
	byType := map[catalog.ObjectID][]catalog.ColumnID{}
	for _, c := range t.Columns {
		used := map[catalog.ObjectID]string{}
		collectNominalTypes(c.Type, used)
		for tid, tname := range used {
			names[tid] = tname
			byType[tid] = append(byType[tid], c.ID)
		}
	}
	for _, tid := range slices.Sorted(maps.Keys(byType)) {
		nt, err := typeDef(tx, tid)
		if err != nil {
			return err
		}
		nt = nt.Clone()
		for _, colID := range byType[tid] {
			nt.AddUser(catalog.TypeUser{Table: t.ID, Column: colID, TableName: full})
		}
		if err := putDefinition(tx, nt, names[tid]); err != nil {
			return err
		}
	}
	return nil
}

// removeTablesTypeUsers removes every column of tables from the Users list of
// each nominal type those tables reference.
func removeTablesTypeUsers(tx Txn, tables []droppedTable) error {
	names := map[catalog.ObjectID]string{}
	byType := map[catalog.ObjectID][]catalog.ObjectID{}
	for _, d := range tables {
		used := map[catalog.ObjectID]string{}
		for _, c := range d.def.Columns {
			collectNominalTypes(c.Type, used)
		}
		for tid, tname := range used {
			names[tid] = tname
			byType[tid] = append(byType[tid], d.def.ID)
		}
	}
	for _, tid := range slices.Sorted(maps.Keys(byType)) {
		nt, err := typeDef(tx, tid)
		if err != nil {
			return err
		}
		nt = nt.Clone()
		for _, tableID := range byType[tid] {
			nt.RemoveTableUsers(tableID)
		}
		if err := putDefinition(tx, nt, names[tid]); err != nil {
			return err
		}
	}
	return nil
}

// syncAlteredTypeUsers updates NominalType.Users for every nominal type whose
// referencing columns on table def changed between old and def.
func syncAlteredTypeUsers(tx Txn, old, def *catalog.Table, full string) error {
	type colType struct {
		col catalog.ColumnID
		tid catalog.ObjectID
	}
	oldSet := map[colType]string{}
	for _, c := range old.Columns {
		used := map[catalog.ObjectID]string{}
		collectNominalTypes(c.Type, used)
		for tid, tname := range used {
			oldSet[colType{col: c.ID, tid: tid}] = tname
		}
	}
	newSet := map[colType]string{}
	for _, c := range def.Columns {
		used := map[catalog.ObjectID]string{}
		collectNominalTypes(c.Type, used)
		for tid, tname := range used {
			newSet[colType{col: c.ID, tid: tid}] = tname
		}
	}
	names := map[catalog.ObjectID]string{}
	removed := map[catalog.ObjectID][]catalog.ColumnID{}
	added := map[catalog.ObjectID][]catalog.ColumnID{}
	for ct, tname := range oldSet {
		if _, ok := newSet[ct]; !ok {
			names[ct.tid] = tname
			removed[ct.tid] = append(removed[ct.tid], ct.col)
		}
	}
	for ct, tname := range newSet {
		if _, ok := oldSet[ct]; !ok {
			names[ct.tid] = tname
			added[ct.tid] = append(added[ct.tid], ct.col)
		}
	}
	for _, tid := range slices.Sorted(maps.Keys(names)) {
		nt, err := typeDef(tx, tid)
		if err != nil {
			return err
		}
		nt = nt.Clone()
		for _, colID := range removed[tid] {
			nt.RemoveUser(def.ID, colID)
		}
		for _, colID := range added[tid] {
			nt.AddUser(catalog.TypeUser{Table: def.ID, Column: colID, TableName: full})
		}
		if err := putDefinition(tx, nt, names[tid]); err != nil {
			return err
		}
	}
	return nil
}

// RenameTableTypeUsers updates TypeUser.TableName to newFull on every nominal
// type referenced by any column of def.
func RenameTableTypeUsers(tx Txn, def *catalog.Table, newFull string) error {
	names := map[catalog.ObjectID]string{}
	byType := map[catalog.ObjectID][]catalog.ColumnID{}
	for _, c := range def.Columns {
		used := map[catalog.ObjectID]string{}
		collectNominalTypes(c.Type, used)
		for tid, tname := range used {
			names[tid] = tname
			byType[tid] = append(byType[tid], c.ID)
		}
	}
	for _, tid := range slices.Sorted(maps.Keys(byType)) {
		nt, err := typeDef(tx, tid)
		if err != nil {
			return err
		}
		nt = nt.Clone()
		for _, colID := range byType[tid] {
			nt.AddUser(catalog.TypeUser{Table: def.ID, Column: colID, TableName: newFull})
		}
		if err := putDefinition(tx, nt, names[tid]); err != nil {
			return err
		}
	}
	return nil
}

// CheckTableLinkTypes verifies at the end of a DDL transaction that every
// outgoing and incoming table-level LINK involving tableID agrees on exact
// non-Nullable column types with the target primary key. It fails with
// DEPENDENTS_EXIST (objectType = "link", objectName = "<child>.<link>") if any
// link is left mismatched.
func CheckTableLinkTypes(c catalog.Reader, tableID catalog.ObjectID, tableFull string) error {
	d, found, err := c.Descriptor(tableID)
	if err != nil {
		return err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil
	}
	for _, l := range def.Links {
		td, tfound, err := c.Descriptor(l.TargetTable)
		if err != nil {
			return err
		}
		target, tok := td.(*catalog.Table)
		if !tfound || !tok {
			continue
		}
		childFull := tableFull
		for _, in := range target.IncomingTableLinks {
			if in.Table == def.ID && in.Link == l.ID {
				childFull = in.TableName
				break
			}
		}
		if err := checkLinkTypesAgree(def, target, l, childFull); err != nil {
			return err
		}
	}
	for _, in := range def.IncomingTableLinks {
		cd, cfound, err := c.Descriptor(in.Table)
		if err != nil {
			return err
		}
		child, cok := cd.(*catalog.Table)
		if !cfound || !cok {
			continue
		}
		l, lfound := child.LinkByID(in.Link)
		if !lfound {
			continue
		}
		if err := checkLinkTypesAgree(child, def, l, in.TableName); err != nil {
			return err
		}
	}
	return nil
}

func checkLinkTypesAgree(child, parent *catalog.Table, l catalog.Link, childFull string) error {
	if len(l.Columns) != len(parent.PrimaryKey.Columns) {
		return linkTypeMismatch(childFull, l)
	}
	for i, colID := range l.Columns {
		cpos, cok := child.ColumnIndex(colID)
		ppos, pok := parent.ColumnIndex(parent.PrimaryKey.Columns[i])
		if !cok || !pok {
			return linkTypeMismatch(childFull, l)
		}
		if !child.Columns[cpos].Type.NonNull().Identical(parent.Columns[ppos].Type) {
			return linkTypeMismatch(childFull, l)
		}
	}
	return nil
}

func linkTypeMismatch(childFull string, l catalog.Link) error {
	//msgcheck:allow the message and the metadata hold the names of a table and a link, which the rule allows
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("the link %s of the table %s no longer matches the primary key column types of %s.%s; update the linked columns and target primary key together in the same DDL transaction", l.Name, childFull, l.TargetSchema, l.TargetName),
		dberr.Field(reasons.MetadataObjectType, "link"),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, LinkName(childFull, l.Name)))
}
