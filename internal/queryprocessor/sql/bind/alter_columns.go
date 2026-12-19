package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// alterColumns binds the actions of ALTER TABLE on the columns, their names,
// and their defaults, and the drops of indexes and constraints, into a:
// ADD COLUMN, DROP COLUMN, RENAME TO, RENAME COLUMN, SET DEFAULT, DROP
// DEFAULT, DROP INDEX, and DROP CONSTRAINT. Each changes the definitions
// alone, so the statement takes the same time whatever the number of the
// rows: the rows keep the values of their columns by the IDs of the
// columns, which no action changes, and the commit removes the entries of
// an index or a constraint that the action drops as ranges.
func (b binder) alterColumns(s *syntax.SchemaAlteration, a *alteration) error {
	switch s.Action {
	case syntax.AlterAddColumn:
		return b.addColumn(s, a)
	case syntax.AlterDropColumn:
		return b.dropColumn(s, a)
	case syntax.AlterRenameTable:
		return b.renameTable(s, a)
	case syntax.AlterRenameColumn:
		return b.renameColumn(s, a)
	case syntax.AlterSetDefault, syntax.AlterDropDefault:
		return b.alterDefault(s, a)
	case syntax.AlterDropIndex:
		return dropIndex(s, a)
	case syntax.AlterDropLink:
		return b.dropLink(s, a)
	case syntax.AlterDropConstraint:
		return dropConstraint(s, a)
	case syntax.AlterSetDataType, syntax.AlterDropExpression,
		syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField,
		syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL,
		syntax.AlterAddIndex, syntax.AlterRebuildIndex,
		syntax.AlterAddConstraint, syntax.AlterRebuildConstraint,
		syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterAddLink:
		panic(fmt.Sprintf("bind: unexpected alter action %s in alterColumns", s.Action))
	}
	panic(fmt.Sprintf("bind: unknown alter action %d", s.Action))
}

// addColumn binds ADD COLUMN <column definition> into a: the column comes
// last, with the ID after every ID that the table gave, and with the
// definition that CREATE TABLE would give it. The rows that are there have
// no value of the column, so they take the value of its DEFAULT at the
// transaction time, or NULL, which the statement keeps in the definition.
//
// A column that the rows take at once is a column that allows NULL, or
// whose DEFAULT has one value for each row: a constant, or now(). A column
// whose values the DB computes for each row is a change in a job: a
// generated column, an AUTO_INCREMENT column, a link, whose values need a
// check, or a DEFAULT that changes at each call, such as uuidv7(). On a
// table that the transaction created, which has no rows, each applies at
// once. A column that does not allow NULL and has none of these has no
// value for the rows that are there, and fails with INVALID_REQUEST on a
// table that existed before the transaction, also one without rows. A table
// that the transaction created takes it.
func (b binder) addColumn(s *syntax.SchemaAlteration, a *alteration) error {
	c, d, full := s.ColumnDef, a.def, a.full
	def := d.columns()
	name := c.Name.Name
	if err := checkColumnName(name); err != nil {
		return err
	}
	if _, dup := def.ColumnIndexByName(name); dup {
		//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a column with the name %s", full, name),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full+"."+name))
	}
	if def.HasLink(name) {
		//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a link with the name %s", full, name),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full+"."+name))
	}
	if c.TTL != nil {
		return notBuilt("this server does not build the TTL of a standard table and of its columns")
	}
	typ, err := b.bindColumnType(c.Type)
	if err != nil {
		return err
	}
	if err := types.CheckStoredColumnType(typ); err != nil {
		return err
	}
	if _, err := def.AddColumn(name, typ); err != nil {
		return err
	}
	pos := len(def.Columns) - 1
	def.Columns[pos].HasOriginDefault = true
	class := immediate
	switch {
	case c.Default != nil:
		def.Columns[pos].Default = &catalog.Expression{SQL: c.DefaultText}
		x, err := b.checkedDefault(d, full, def.Columns[pos], c.Default)
		if err != nil {
			return err
		}
		if x.Volatile {
			class = background
		}
		a.origin = &ColumnExpr{Pos: pos, Value: x.AsEval()}
	case c.Generated != nil:
		def.Columns[pos].Generated = &catalog.Expression{SQL: c.GeneratedText}
		if _, err := b.generatedValue(d, full, def.Columns[pos], c.Generated); err != nil {
			return err
		}
		class = background
	case c.AutoIncrement:
		if err := autoIncrementColumn(def, pos, full); err != nil {
			return err
		}
		class = background
	case !typ.Nullable():
		_, existed, err := b.catalog.Snapshot.Descriptor(a.old.objectID())
		if err != nil {
			return err
		}
		if existed {
			_, word := a.objectType()
			held := "rows"
			if _, isTable := a.def.table(); !isTable {
				held = "events"
			}
			//msgcheck:allow the message holds the names of a column and an object, and the kind of the object, which the rule allows
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("ADD COLUMN %s of the %s %s gives no value to the %s that are there: the column does not allow NULL, and has no DEFAULT; add the column with a DEFAULT, and run DROP DEFAULT after it to keep no DEFAULT", name, word, full, held))
		}
	}
	return b.checkAlterClass(s, a, class)
}

// reaches reports whether the table from is the table to, or ENFORCED links
// that do not allow NULL lead from it to the table to. It reads the definitions
// through Reads, so the transaction conflicts with a change of them.
func (b binder) reaches(from, to catalog.ObjectID) (bool, error) {
	seen := map[catalog.ObjectID]bool{}
	for next := []catalog.ObjectID{from}; len(next) > 0; {
		id := next[len(next)-1]
		next = next[:len(next)-1]
		if id == to {
			return true, nil
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		def, err := b.readTable(id)
		if err != nil {
			return false, err
		}
		for _, l := range def.Links {
			if isMandatoryLink(&def.ColumnSchema, l) {
				next = append(next, l.TargetTable)
			}
		}
	}
	return false, nil
}

// isMandatoryLink reports whether l is ENFORCED and every constituent column
// of l on def is non-Nullable: only such links make a cycle in which no row
// could be inserted first.
func isMandatoryLink(def *catalog.ColumnSchema, l catalog.Link) bool {
	if !l.Enforced {
		return false
	}
	for _, cid := range l.Columns {
		pos, found := def.ColumnIndex(cid)
		if !found || def.Columns[pos].Type.Nullable() {
			return false
		}
	}
	return len(l.Columns) > 0
}

// readTable returns the definition of the table id, which a definition
// names, through Reads.
func (b binder) readTable(id catalog.ObjectID) (*catalog.Table, error) {
	d, found, err := b.catalog.Reads.Descriptor(id)
	if err != nil {
		return nil, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil, fmt.Errorf("the table %d, which a link names, has no definition", id)
	}
	return def, nil
}

// peer returns the definition of the table id, whose name with its
// namespace is name, as the statement a changes it: the definition of a
// when a alters the table, and otherwise a copy that a.peers holds, which
// the statement writes. It reads the definition through Reads, so the
// transaction conflicts with another change of the table.
func (b binder) peer(a *alteration, id catalog.ObjectID, name string) (*catalog.Table, error) {
	if t, ok := a.def.table(); ok && id == t.ID {
		return t, nil
	}
	if i := slices.IndexFunc(a.peers, func(p catalog.TableDefinition) bool { return p.Def.ID == id }); i >= 0 {
		return a.peers[i].Def, nil
	}
	def, err := b.readTable(id)
	if err != nil {
		return nil, err
	}
	def = def.Clone()
	a.peers = append(a.peers, catalog.TableDefinition{Def: def, Name: name})
	return def, nil
}

// eventPeer returns the events of the Stream or the Queue id, whose name
// with its namespace is name, as the statement a changes them: the events
// of a copy of the definition that a.events holds, which the statement
// writes. It reads the definition through Reads, so the transaction
// conflicts with another change of the object.
func (b binder) eventPeer(a *alteration, id catalog.ObjectID, name string) (*catalog.EventSchema, error) {
	if i := slices.IndexFunc(a.events, func(p catalog.Definition) bool { return p.Def.Object().ID == id }); i >= 0 {
		e, _ := catalog.EventsOf(a.events[i].Def)
		return e, nil
	}
	d, found, err := b.catalog.Reads.Descriptor(id)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("the stream or queue %d, whose link points to a table, has no definition", id)
	}
	d, e, ok := cloneEvents(d)
	if !ok {
		return nil, fmt.Errorf("the stream or queue %d, whose link points to a table, has the definition of a %s", id, d.Object().Kind)
	}
	a.events = append(a.events, catalog.Definition{Def: d, Name: name})
	return e, nil
}

// columnOf returns the position of the column name in def, the columns of
// the object full, whose name has its namespace, or OBJECT_NOT_FOUND.
func columnOf(def *catalog.ColumnSchema, name, full string) (int, error) {
	pos, found := def.ColumnIndexByName(name)
	if !found {
		return 0, notFound(catalog.ObjectColumn, full+"."+name)
	}
	return pos, nil
}

// dependentsExist returns the DEPENDENTS_EXIST error of the drop of the
// column column of the table full, whose name has its namespace, which the
// member name of the table of the kind objectType reads.
func dependentsExist(column, full, objectType, name string) error {
	//msgcheck:allow the message and the metadata hold the names of a column, a table, and an object, and the kind of the object, which the rule allows
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("DROP COLUMN %s of the table %s: the %s %s reads the column; drop it first, in the same transaction or before", column, full, catalog.KindWords(objectType), name),
		//msgcheck:allow the type of an object is a constant of the callers
		dberr.Field(reasons.MetadataObjectType, objectType),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, full+"."+name))
}

// dropColumn binds DROP COLUMN <column> into a. A column of the primary key
// and the tenant column decide the keys of the rows, so they stay, and the
// statement fails with INVALID_REQUEST. A unique constraint that has the
// column, and a CHECK constraint or another generated column that reads
// it, stay too, so the statement fails with DEPENDENTS_EXIST. The index of
// the column, and the key of a link, with the link in the definition of
// its target, go with the column. The rows keep the value of the column
// until each is written again, and a read skips it: no column gets its ID
// again.
func (b binder) dropColumn(s *syntax.SchemaAlteration, a *alteration) error {
	def, full := a.def.columns(), a.full
	pos, err := columnOf(def, s.Column.Name, full)
	if err != nil {
		return err
	}
	col := def.Columns[pos]
	t, isTable := a.def.table()
	switch {
	case isTable && slices.Contains(t.PrimaryKey.Columns, col.ID):
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is a column of its primary key, which decides the keys of the rows and cannot change", col.Name, full))
	case col.ID == def.TenantColumn:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is the column of its TENANT KEY, which decides the tenants of the rows and cannot change", col.Name, full))
	}
	if isTable {
		for _, u := range t.Uniques {
			if slices.Contains(u.Columns, col.ID) {
				return dependentsExist(col.Name, full, catalog.ObjectConstraint, u.Name)
			}
		}
	}
	for _, l := range def.Links {
		if slices.Contains(l.Columns, col.ID) {
			return dependentsExist(col.Name, full, catalog.ObjectLink, l.Name)
		}
	}
	use := nameUse{table: a.def.objectID(), column: col.ID}
	err = b.keptNames(a.old, full, func(k keptText, names []namedAt) error {
		if k.col == pos || !slices.ContainsFunc(names, func(n namedAt) bool { return n.use == use }) {
			return nil
		}
		if k.check >= 0 {
			return dependentsExist(col.Name, full, catalog.ObjectConstraint, def.Checks[k.check].Name)
		}
		return dependentsExist(col.Name, full, catalog.ObjectColumn, def.Columns[k.col].Name)
	})
	if err != nil {
		return err
	}
	if isTable {
		t.Indexes = slices.DeleteFunc(t.Indexes, func(ix catalog.Index) bool { return ix.Column == col.ID })
	}
	def.Columns = slices.Delete(def.Columns, pos, pos+1)
	return nil
}

// renameTable binds RENAME TO <name> into a: the name moves in the
// namespace of the table, which has no other object with the new name. The
// definitions keep the names of the tables of the links, so the targets of
// the links of the table, and the tables whose links point to it, get the
// new name too, and a CHECK constraint of the table that writes the name of
// the table in front of a column writes the new name.
func (b binder) renameTable(s *syntax.SchemaAlteration, a *alteration) error {
	to := s.NewName.Name
	objectType, word := a.objectType()
	if err := types.CheckName(word, to); err != nil {
		return err
	}
	ns, nsName, err := namespace(a.name.Schema, b.catalog.Reads)
	if err != nil {
		return err
	}
	full := nsName + "." + to
	_, found, err := b.catalog.Reads.Name(ns, to)
	if err != nil {
		return err
	}
	if found {
		//msgcheck:allow the message and the metadata hold the names of a namespace and an object, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the namespace %s already has an object with the name of the %s %s", nsName, word, full),
			//msgcheck:allow the type of an object is a constant
			dberr.Field(reasons.MetadataObjectType, objectType),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full))
	}
	a.rename = &Rename{Namespace: ns, From: a.name.Name.Name, To: to}
	id := a.def.objectID()
	for _, l := range a.old.columns().Links {
		t, err := b.peer(a, l.TargetTable, l.TargetSchema+"."+l.TargetName)
		if err != nil {
			return err
		}
		for i, in := range t.IncomingTableLinks {
			if in.Table == id {
				t.IncomingTableLinks[i].TableName = full
			}
		}
	}
	var incoming []catalog.IncomingTableLink
	if old, isTable := a.old.table(); isTable {
		incoming = old.IncomingTableLinks
	}
	for _, in := range incoming {
		var links []catalog.Link
		switch in.ChildKind {
		case catalog.KindStream, catalog.KindQueue:
			e, err := b.eventPeer(a, in.Table, in.TableName)
			if err != nil {
				return err
			}
			links = e.Links
		case catalog.KindNamespace, catalog.KindTable, catalog.KindConsumer, catalog.KindType, catalog.KindSchedule:
			t, err := b.peer(a, in.Table, in.TableName)
			if err != nil {
				return err
			}
			links = t.Links
		}
		for i, l := range links {
			if l.ID == in.Link {
				links[i].TargetName = to
			}
		}
	}
	err = b.keptNames(a.old, a.full, func(k keptText, names []namedAt) error {
		old := k.sql(a.old.columns())
		if text := renameIn(old, names, nameUse{table: id}, to); text != old {
			k.set(a.def.columns(), text)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return b.checkKept(a, full)
}

// renameColumn binds RENAME COLUMN <column> TO <name> into a. Any column
// takes a new name, also a column of the primary key, the tenant column,
// and a column that a constraint or an expression reads: the rows, the
// keys, the indexes, and the constraints hold the ID of the column, which
// stays. The expressions of the table that read the column write the new
// name. When the column is the column of the primary key, the expressions
// of the tables whose links point to the table, which read it after the
// name of the link, write the new name too.
func (b binder) renameColumn(s *syntax.SchemaAlteration, a *alteration) error {
	def, full := a.def.columns(), a.full
	pos, err := columnOf(def, s.Column.Name, full)
	if err != nil {
		return err
	}
	to := s.NewName.Name
	if err := checkColumnName(to); err != nil {
		return err
	}
	if _, dup := def.ColumnIndexByName(to); dup {
		//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a column with the name %s", full, to),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full+"."+to))
	}
	if def.HasLink(to) {
		//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a link with the name %s", full, to),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full+"."+to))
	}
	use := nameUse{table: a.def.objectID(), column: def.Columns[pos].ID}
	def.Columns[pos].Name = to
	err = b.keptNames(a.old, full, func(k keptText, names []namedAt) error {
		sql := k.sql(a.old.columns())
		if text := renameIn(sql, names, use, to); text != sql {
			k.set(def, text)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return b.checkKept(a, full)
}

// alterDefault binds ALTER COLUMN <column> SET DEFAULT <expression> and
// DROP DEFAULT into a. The DEFAULT of a column gives the value of a row
// that an INSERT adds later; the rows that are there keep their values,
// also the rows that were there when ADD COLUMN added the column, which
// keep the value that the definition keeps for them. A generated column
// and an AUTO_INCREMENT column take their values from their expression and
// their counter, and take no DEFAULT, so the statement fails with
// INVALID_REQUEST. The column of TENANT KEY decides the tenant of each row,
// which a statement names, and takes no DEFAULT either. A new DEFAULT
// passes the checks of CREATE TABLE.
func (b binder) alterDefault(s *syntax.SchemaAlteration, a *alteration) error {
	def, full := a.def.columns(), a.full
	pos, err := columnOf(def, s.Column.Name, full)
	if err != nil {
		return err
	}
	col := def.Columns[pos]
	switch {
	case col.Generated != nil:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is a generated column, whose value its expression gives, and takes no DEFAULT", col.Name, full))
	case col.AutoIncrement:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is an AUTO_INCREMENT column, whose value its counter gives, and takes no DEFAULT", col.Name, full))
	case col.ID == def.TenantColumn && s.Action == syntax.AlterSetDefault:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is the column of its TENANT KEY, which decides the tenant of each row and takes no DEFAULT", col.Name, full))
	}
	if s.Action == syntax.AlterDropDefault {
		def.Columns[pos].Default = nil
		return nil
	}
	def.Columns[pos].Default = &catalog.Expression{SQL: s.DefaultText}
	_, err = b.checkedDefault(a.def, full, def.Columns[pos], s.Default)
	return err
}

// alteredTable returns the definition of the table that a changes. An
// action of a table alone reaches it only for a table, so another object is
// a defect.
func alteredTable(a *alteration) (*catalog.Table, error) {
	t, ok := a.def.table()
	if !ok {
		return nil, fmt.Errorf("the action of a table binds on the %s %s", a.kind, a.full)
	}
	return t, nil
}

// dropIndex binds DROP INDEX (<column>) into a: the single-column index of
// the column goes, and the commit removes its entries. A column without an
// index fails with OBJECT_NOT_FOUND. An index that the check of an ENFORCED
// link of the table reads stays, and the statement fails with
// DEPENDENTS_EXIST: drop the link first.
func dropIndex(s *syntax.SchemaAlteration, a *alteration) error {
	def, err := alteredTable(a)
	if err != nil {
		return err
	}
	i := -1
	if pos, found := def.ColumnIndexByName(s.Column.Name); found {
		i = slices.IndexFunc(def.Indexes, func(ix catalog.Index) bool { return ix.Column == def.Columns[pos].ID })
	}
	if i < 0 {
		return notFound(catalog.ObjectIndex, a.full+"."+s.Column.Name)
	}
	for _, l := range def.Links {
		if l.Enforced && slices.Contains(def.LinkIndexColumns(l), def.Indexes[i].Column) {
			//msgcheck:allow the message and the metadata hold the names of a column, a table, and a link, which the rule allows
			return dberr.New(reasons.DependentsExist, fmt.Sprintf("DROP INDEX (%s) of the table %s: the ENFORCED link %s reads the index; drop the link first, in the same transaction or before", s.Column.Name, a.full, l.Name),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
				//msgcheck:allow the name of an object is allowed in an error
				dberr.Field(reasons.MetadataObjectName, catalog.LinkName(a.full, l.Name)))
		}
	}
	def.Indexes = slices.Delete(def.Indexes, i, i+1)
	return nil
}

// dropLink binds DROP LINK <name> into a: removes the link from the
// definition of a and the incoming link record from the target table. The
// indexes of its columns stay.
func (b binder) dropLink(s *syntax.SchemaAlteration, a *alteration) error {
	def := a.def.columns()
	name := s.LinkName.Name
	i := slices.IndexFunc(def.Links, func(l catalog.Link) bool { return l.Name == name })
	if i < 0 {
		return notFound(catalog.ObjectLink, a.full+"."+name)
	}
	l := def.Links[i]
	def.Links = slices.Delete(def.Links, i, i+1)
	target, err := b.peer(a, l.TargetTable, l.TargetSchema+"."+l.TargetName)
	if err != nil {
		return err
	}
	target.RemoveIncomingTableLink(a.def.objectID(), l.ID)
	return nil
}

// dropConstraint binds DROP CONSTRAINT <name> into a: the unique constraint
// or the CHECK constraint of the name goes, and the commit removes the
// entries of a unique constraint. The primary key stays, so it fails with
// INVALID_REQUEST. A unique constraint that a link names stays too, so it
// fails with DEPENDENTS_EXIST.
func dropConstraint(s *syntax.SchemaAlteration, a *alteration) error {
	def, name := a.def.columns(), s.ConstraintName.Name
	if t, isTable := a.def.table(); isTable {
		if name == t.PrimaryKey.Name {
			//msgcheck:allow the names of a constraint and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the constraint %s of the table %s is its primary key, which a table keeps", name, a.full))
		}
		if i := slices.IndexFunc(t.Uniques, func(u catalog.Unique) bool { return u.Name == name }); i >= 0 {
			if in := t.LinksToUnique(t.Uniques[i].ID); len(in) > 0 {
				l := in[0]
				//msgcheck:allow the message and the metadata hold the names of objects, a constraint, and a link, and the kind of an object, which the rule allows
				return dberr.New(reasons.DependentsExist, fmt.Sprintf("DROP CONSTRAINT of the unique constraint %s of the table %s, which the link %s of the %s %s points to; drop that link first", name, a.full, l.LinkName, l.ChildKind, l.TableName),
					dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
					//msgcheck:allow the name of an object is allowed in an error
					dberr.Field(reasons.MetadataObjectName, catalog.LinkName(l.TableName, l.LinkName)))
			}
			t.Uniques = slices.Delete(t.Uniques, i, i+1)
			return nil
		}
	}
	if i := slices.IndexFunc(def.Checks, func(c catalog.Check) bool { return c.Name == name }); i >= 0 {
		def.Checks = slices.Delete(def.Checks, i, i+1)
		return nil
	}
	return notFound(catalog.ObjectConstraint, a.full+"."+name)
}
