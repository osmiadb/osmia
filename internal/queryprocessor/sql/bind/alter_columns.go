package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
func (b *binder) alterColumns(s *syntax.AlterTable, a *AlterTable) error {
	short := s.Name.Name.Name
	//exhaustive:ignore
	switch s.Action {
	case syntax.AlterAddColumn:
		return b.addColumn(s, a, short)
	case syntax.AlterDropColumn:
		return b.dropColumn(s, a, short)
	case syntax.AlterRenameTable:
		return b.renameTable(s, a)
	case syntax.AlterRenameColumn:
		return b.renameColumn(s, a, short)
	case syntax.AlterSetDefault, syntax.AlterDropDefault:
		return b.alterDefault(s, a, short)
	case syntax.AlterDropIndex:
		return dropIndex(s, a, short)
	case syntax.AlterDropLink:
		return b.dropLink(s, a, short)
	}
	return dropConstraint(s, a, short)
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
// value for the rows that are there, and fails with INVALID_REQUEST, also
// on a table without rows.
func (b *binder) addColumn(s *syntax.AlterTable, a *AlterTable, short string) error {
	c, def, full := s.ColumnDef, a.Def, a.Full
	name := c.Name.Name
	if err := checkColumnName(name); err != nil {
		return err
	}
	if _, dup := def.ColumnIndexByName(name); dup {
		//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a column with the name %s", full, name),
			dberr.Field(reasons.MetadataObjectType, "column"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, short+"."+name))
	}
	if def.HasLink(name) {
		//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a link with the name %s", full, name),
			dberr.Field(reasons.MetadataObjectType, "column"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, short+"."+name))
	}
	if c.TTL != nil {
		return notBuilt("this server does not build the TTL of a standard table and of its columns")
	}
	typ, err := b.bindColumnType(c.Type, b.existingTarget)
	if err != nil {
		return err
	}
	if err := checkLinkType(typ, name, full); err != nil {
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
		x, err := b.checkedDefault(def, short, full, def.Columns[pos], c.Default)
		if err != nil {
			return err
		}
		if x.Volatile {
			class = background
		}
		a.Origin = &ColumnExpr{Pos: pos, Value: x}
	case c.Generated != nil:
		if def.Columns[pos].IsLink() {
			return generatedLink(name, full)
		}
		def.Columns[pos].Generated = &catalog.Expression{SQL: c.GeneratedText}
		if _, err := b.generatedValue(def, short, def.Columns[pos], c.Generated); err != nil {
			return err
		}
		class = background
	case c.AutoIncrement:
		if err := autoIncrementColumn(def, pos, full); err != nil {
			return err
		}
		class = background
	case !typ.Nullable():
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("ADD COLUMN %s of the table %s gives no value to the rows of the table: the column does not allow NULL, and has no DEFAULT; add the column with a DEFAULT, and run DROP DEFAULT after it to keep no DEFAULT", name, full))
	}
	if def.Columns[pos].IsLink() {
		if err := b.addLink(a, def.Columns[pos]); err != nil {
			return err
		}
		class = background
	}
	return b.checkAlterClass(s, a, class)
}

// addLink gives the table of a the key of its new link col, unless its
// primary key begins with col, and the target of col the link, by the
// rules of the links of CREATE TABLE. A link that does not allow NULL
// closes no cycle of such links (checkNotNullLink).
func (b *binder) addLink(a *AlterTable, col catalog.Column) error {
	def, full := a.Def, a.Full
	target := col.Type.Target()
	id := catalog.ObjectID(target.ID)
	if id != def.ID {
		if err := b.checkLinkTenant(def, col, full); err != nil {
			return err
		}
	}
	if !col.Type.Nullable() {
		if err := b.checkNotNullLink(a, col); err != nil {
			return err
		}
	}
	if err := checkLinksTo(target, b.linksTo(target.ID)+1); err != nil {
		return err
	}
	if !def.KeyLeads(col.ID) {
		if err := def.AddRefKey(col.ID); err != nil {
			return err
		}
	}
	t, err := b.peer(a, id, target.Name)
	if err != nil {
		return err
	}
	t.AddIncomingLink(catalog.IncomingLink{Table: def.ID, Column: col.ID, TableName: full})
	return checkEntrySets(def, full)
}

// checkNotNullLink fails with INVALID_REQUEST when col, a link of the table
// of a that does not allow NULL, closes a cycle of such links: the first
// row of a table of the cycle could not be written. A new link and a link
// that stops allowing NULL check it.
func (b *binder) checkNotNullLink(a *AlterTable, col catalog.Column) error {
	def, full := a.Def, a.Full
	target := col.Type.Target()
	id := catalog.ObjectID(target.ID)
	closes, err := b.reaches(id, def.ID)
	switch {
	case err != nil || !closes:
		return err
	case id == def.ID:
		return selfCycle(col.Name, full)
	}
	//msgcheck:allow the message holds the names of a column and tables, which the rule allows
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is a REF to the table %s that does not allow NULL, and REF columns that do not allow NULL lead from %s back to %s, so no row of them could be the first; give the column the type Nullable(REF(...))", col.Name, full, target.Name, target.Name, full))
}

// reaches reports whether the table from is the table to, or links that do
// not allow NULL lead from it to the table to. It reads the definitions
// through Reads, so the transaction conflicts with a change of them.
func (b *binder) reaches(from, to catalog.ObjectID) (bool, error) {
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
		for _, c := range def.Columns {
			if c.IsLink() && !c.Type.Nullable() {
				next = append(next, catalog.ObjectID(c.Type.Target().ID))
			}
		}
		for _, l := range def.Links {
			if isMandatoryLink(def, l) {
				next = append(next, l.TargetTable)
			}
		}
	}
	return false, nil
}

// isMandatoryLink reports whether every constituent column of l on def is
// non-Nullable.
func isMandatoryLink(def *catalog.Table, l catalog.Link) bool {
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
func (b *binder) readTable(id catalog.ObjectID) (*catalog.Table, error) {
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
// namespace is name, as the statement a changes it: a.Def for the table of
// a, and otherwise a copy that a.Peers holds, which the statement writes.
// It reads the definition through Reads, so the transaction conflicts with
// another change of the table.
func (b *binder) peer(a *AlterTable, id catalog.ObjectID, name string) (*catalog.Table, error) {
	if id == a.Def.ID {
		return a.Def, nil
	}
	if i := slices.IndexFunc(a.Peers, func(p access.Definition) bool { return p.Def.ID == id }); i >= 0 {
		return a.Peers[i].Def, nil
	}
	def, err := b.readTable(id)
	if err != nil {
		return nil, err
	}
	def = def.Clone()
	a.Peers = append(a.Peers, access.Definition{Def: def, Name: name})
	return def, nil
}

// columnOf returns the position of the column name in def, the table
// short, or OBJECT_NOT_FOUND.
func columnOf(def *catalog.Table, name, short string) (int, error) {
	pos, found := def.ColumnIndexByName(name)
	if !found {
		return 0, notFound("column", short+"."+name)
	}
	return pos, nil
}

// dependentsExist returns the DEPENDENTS_EXIST error of the drop of the
// column column of the table full, whose name without its namespace is
// short, which the object name of the type objectType reads.
func dependentsExist(column, full, short, objectType, name string) error {
	//msgcheck:allow the message and the metadata hold the names of a column, a table, and an object, and the type of the object, which the rule allows
	return dberr.New(reasons.DependentsExist, fmt.Sprintf("DROP COLUMN %s of the table %s: the %s %s reads the column; drop it first, in the same transaction or before", column, full, objectType, name),
		//msgcheck:allow the type of an object is a constant of the callers
		dberr.Field(reasons.MetadataObjectType, objectType),
		//msgcheck:allow the name of an object is allowed in an error
		dberr.Field(reasons.MetadataObjectName, short+"."+name))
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
func (b *binder) dropColumn(s *syntax.AlterTable, a *AlterTable, short string) error {
	def, full := a.Def, a.Full
	pos, err := columnOf(def, s.Column.Name, short)
	if err != nil {
		return err
	}
	col := def.Columns[pos]
	switch {
	case slices.Contains(def.PrimaryKey.Columns, col.ID):
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is a column of its primary key, which decides the keys of the rows and cannot change", col.Name, full))
	case col.ID == def.TenantColumn:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is the column of its TENANT KEY, which decides the tenants of the rows and cannot change", col.Name, full))
	}
	for _, u := range def.Uniques {
		if slices.Contains(u.Columns, col.ID) {
			return dependentsExist(col.Name, full, short, "constraint", u.Name)
		}
	}
	for _, l := range def.Links {
		if slices.Contains(l.Columns, col.ID) {
			return dependentsExist(col.Name, full, short, "link", l.Name)
		}
	}
	use := nameUse{table: def.ID, column: col.ID}
	err = b.keptNames(a.Old, full, func(k keptText, names []namedAt) error {
		if k.col == pos || !slices.ContainsFunc(names, func(n namedAt) bool { return n.use == use }) {
			return nil
		}
		if k.check >= 0 {
			return dependentsExist(col.Name, full, short, "constraint", def.Checks[k.check].Name)
		}
		return dependentsExist(col.Name, full, short, "column", def.Columns[k.col].Name)
	})
	if err != nil {
		return err
	}
	def.Indexes = slices.DeleteFunc(def.Indexes, func(ix catalog.Index) bool { return ix.Column == col.ID })
	if col.IsLink() {
		def.RefKeys = slices.DeleteFunc(def.RefKeys, func(k catalog.RefKey) bool { return k.Column == col.ID })
		target := col.Type.Target()
		t, err := b.peer(a, catalog.ObjectID(target.ID), target.Name)
		if err != nil {
			return err
		}
		t.RemoveIncomingLink(def.ID, col.ID)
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
func (b *binder) renameTable(s *syntax.AlterTable, a *AlterTable) error {
	to := s.NewName.Name
	if err := types.CheckName("table", to); err != nil {
		return err
	}
	ns, nsName, err := namespace(s.Name.Schema, b.catalog.Reads)
	if err != nil {
		return err
	}
	full := nsName + "." + to
	_, found, err := b.catalog.Reads.Name(ns, to)
	if err != nil {
		return err
	}
	if found {
		//msgcheck:allow the message and the metadata hold the names of a namespace and a table, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the namespace %s already has an object with the name of the table %s", nsName, full),
			dberr.Field(reasons.MetadataObjectType, "table"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full))
	}
	a.Rename = &Rename{Namespace: ns, From: s.Name.Name.Name, To: to}
	def := a.Def
	for _, c := range a.Old.Columns {
		if !c.IsLink() {
			continue
		}
		target := c.Type.Target()
		t, err := b.peer(a, catalog.ObjectID(target.ID), target.Name)
		if err != nil {
			return err
		}
		for i, l := range t.IncomingLinks {
			if l.Table == def.ID {
				t.IncomingLinks[i].TableName = full
			}
		}
	}
	for _, l := range a.Old.IncomingLinks {
		t, err := b.peer(a, l.Table, l.TableName)
		if err != nil {
			return err
		}
		pos, found := t.ColumnIndex(l.Column)
		if !found {
			return fmt.Errorf("the link %d of the table %d, which points to the table %d, is no column of the table", l.Column, l.Table, def.ID)
		}
		t.Columns[pos].Type = renamedTarget(t.Columns[pos].Type, full)
	}
	for _, l := range a.Old.Links {
		t, err := b.peer(a, l.TargetTable, l.TargetSchema+"."+l.TargetName)
		if err != nil {
			return err
		}
		for i, in := range t.IncomingTableLinks {
			if in.Table == def.ID {
				t.IncomingTableLinks[i].TableName = full
			}
		}
	}
	for _, in := range a.Old.IncomingTableLinks {
		t, err := b.peer(a, in.Table, in.TableName)
		if err != nil {
			return err
		}
		for i, l := range t.Links {
			if l.ID == in.Link {
				t.Links[i].TargetName = to
			}
		}
	}
	err = b.keptNames(a.Old, a.Full, func(k keptText, names []namedAt) error {
		old := k.sql(a.Old)
		if text := renameIn(old, names, nameUse{table: def.ID}, to); text != old {
			k.set(def, text)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return b.checkKept(a, full)
}

// renamedTarget returns the type typ of a link, with the name name of its
// target.
func renamedTarget(typ types.Type, name string) types.Type {
	ref := types.RefOf(types.RefTarget{ID: typ.Target().ID, Name: name}, typ.KeyType())
	if typ.Nullable() {
		ref, _ = types.NullableOf(ref)
	}
	return ref
}

// renameColumn binds RENAME COLUMN <column> TO <name> into a. Any column
// takes a new name, also a column of the primary key, the tenant column,
// and a column that a constraint or an expression reads: the rows, the
// keys, the indexes, and the constraints hold the ID of the column, which
// stays. The expressions of the table that read the column write the new
// name. When the column is the column of the primary key, the expressions
// of the tables whose links point to the table, which read it after the
// name of the link, write the new name too.
func (b *binder) renameColumn(s *syntax.AlterTable, a *AlterTable, short string) error {
	def, full := a.Def, a.Full
	pos, err := columnOf(def, s.Column.Name, short)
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
			dberr.Field(reasons.MetadataObjectType, "column"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, short+"."+to))
	}
	if def.HasLink(to) {
		//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a link with the name %s", full, to),
			dberr.Field(reasons.MetadataObjectType, "column"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, short+"."+to))
	}
	use := nameUse{table: def.ID, column: def.Columns[pos].ID}
	def.Columns[pos].Name = to
	rename := func(old, t *catalog.Table) func(keptText, []namedAt) error {
		return func(k keptText, names []namedAt) error {
			sql := k.sql(old)
			if text := renameIn(sql, names, use, to); text != sql {
				k.set(t, text)
			}
			return nil
		}
	}
	if err := b.keptNames(a.Old, full, rename(a.Old, def)); err != nil {
		return err
	}
	if len(def.PrimaryKey.Columns) == 1 && def.PrimaryKey.Columns[0] == use.column {
		for _, l := range a.Old.IncomingLinks {
			if l.Table == def.ID || slices.ContainsFunc(a.Peers, func(p access.Definition) bool { return p.Def.ID == l.Table }) {
				continue
			}
			t, err := b.peer(a, l.Table, l.TableName)
			if err != nil {
				return err
			}
			old := t.Clone()
			if err := b.keptNames(old, l.TableName, rename(old, t)); err != nil {
				return err
			}
		}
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
// INVALID_REQUEST. A new DEFAULT passes the checks of CREATE TABLE.
func (b *binder) alterDefault(s *syntax.AlterTable, a *AlterTable, short string) error {
	def, full := a.Def, a.Full
	pos, err := columnOf(def, s.Column.Name, short)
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
	}
	if s.Action == syntax.AlterDropDefault {
		def.Columns[pos].Default = nil
		return nil
	}
	def.Columns[pos].Default = &catalog.Expression{SQL: s.DefaultText}
	_, err = b.checkedDefault(def, short, full, def.Columns[pos], s.Default)
	return err
}

// dropIndex binds DROP INDEX (<column>) into a: the single-column index of
// the column goes, and the commit removes its entries. A column without an
// index, such as a link, whose key is no index, fails with
// OBJECT_NOT_FOUND.
func dropIndex(s *syntax.AlterTable, a *AlterTable, short string) error {
	def := a.Def
	i := -1
	if pos, found := def.ColumnIndexByName(s.Column.Name); found {
		i = slices.IndexFunc(def.Indexes, func(ix catalog.Index) bool { return ix.Column == def.Columns[pos].ID && ix.Explicit })
	}
	if i < 0 {
		return notFound("index", short+"."+s.Column.Name)
	}
	if def.IsLinkAutoIndex(def.Indexes[i].Column) {
		def.Indexes[i].Explicit = false
		return nil
	}
	def.Indexes = slices.Delete(def.Indexes, i, i+1)
	return nil
}

// dropLink binds DROP LINK <name> into a: removes the link from a.Def, removes
// the incoming link record from the target table, and drops any automatic
// single-column bitmap index on constituent columns that is neither explicitly
// declared nor required by another non-PK-prefix link.
func (b *binder) dropLink(s *syntax.AlterTable, a *AlterTable, short string) error {
	def := a.Def
	name := s.LinkName.Name
	i := slices.IndexFunc(def.Links, func(l catalog.Link) bool { return l.Name == name })
	if i < 0 {
		return notFound("link", short+"."+name)
	}
	l := def.Links[i]
	def.Links = slices.Delete(def.Links, i, i+1)
	target, err := b.peer(a, l.TargetTable, l.TargetSchema+"."+l.TargetName)
	if err != nil {
		return err
	}
	target.RemoveIncomingTableLink(def.ID, l.ID)
	def.Indexes = slices.DeleteFunc(def.Indexes, func(ix catalog.Index) bool {
		return !ix.Explicit && !def.IsLinkAutoIndex(ix.Column)
	})
	return nil
}

// dropConstraint binds DROP CONSTRAINT <name> into a: the unique constraint
// or the CHECK constraint of the name goes, and the commit removes the
// entries of a unique constraint. The primary key stays, so it fails with
// INVALID_REQUEST.
func dropConstraint(s *syntax.AlterTable, a *AlterTable, short string) error {
	def, name := a.Def, s.ConstraintName.Name
	if name == def.PrimaryKey.Name {
		//msgcheck:allow the names of a constraint and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the constraint %s of the table %s is its primary key, which a table keeps", name, a.Full))
	}
	if i := slices.IndexFunc(def.Uniques, func(u catalog.Unique) bool { return u.Name == name }); i >= 0 {
		def.Uniques = slices.Delete(def.Uniques, i, i+1)
		return nil
	}
	if i := slices.IndexFunc(def.Checks, func(c catalog.Check) bool { return c.Name == name }); i >= 0 {
		def.Checks = slices.Delete(def.Checks, i, i+1)
		return nil
	}
	return notFound("constraint", short+"."+name)
}
