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

// The functions in this file bind the actions of ALTER TABLE on the columns,
// their names, and their defaults, and the drops of indexes, links, and
// constraints, into a: ADD COLUMN, DROP COLUMN, RENAME TO, RENAME COLUMN, SET
// DEFAULT, DROP DEFAULT, DROP INDEX, DROP LINK, and DROP CONSTRAINT. Each
// changes the definitions alone, so the statement takes the same time whatever
// the number of the rows: the rows keep the values of their columns by the IDs
// of the columns, which no action changes, and the commit removes the entries
// of an index or a constraint that the action drops as ranges.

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
func (b ddlBinder) addColumn(s *syntax.SchemaAlteration, a *alteration) (Statement, error) {
	c, d, full := s.ColumnDef, a.def, a.full
	def := d.columns()
	name := c.Name.Name
	if err := checkColumnName(name); err != nil {
		return nil, err
	}
	fullID := qualifiedIdent(full)
	colID := dberr.IdentOf(c.Name)
	if pos, dup := def.ColumnIndexByName(name); dup {
		if b.s.job {
			if oldTbl, isTable := a.old.table(); isTable {
				if jid, ok := pendingBackfillColumnJob(oldTbl, def.Columns[pos].ID); ok {
					return nil, slotErr(jobInProgressErr(jid, full, dberr.Sprintf("ADD COLUMN")))
				}
			}
		}
		return nil, dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the table %s already has a column with the name %s", fullID, colID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(fullID, colID)))
	}
	if def.HasLink(name) {
		return nil, dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the table %s already has a link with the name %s", fullID, colID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(fullID, colID)))
	}
	if c.TTL != nil {
		if t, isTable := a.def.table(); isTable {
			if err := recordAlterTableTTLSelects(b.s.out, b.s.cfg.catalog.Uses, t, schemaNameOf(a.name), a.name.Name.Name, c.TTL, c.TTLSet); err != nil {
				return nil, err
			}
		}
	}
	typ, err := b.bindColumnType(c.Type)
	if err != nil {
		return nil, err
	}
	if err := types.CheckStoredColumnType(typ); err != nil {
		return nil, err
	}
	if _, err := def.AddColumn(name, typ); err != nil {
		return nil, err
	}
	pos := len(def.Columns) - 1
	def.Columns[pos].HasOriginDefault = true
	class := immediate
	switch {
	case c.Default != nil:
		def.Columns[pos].Default = &catalog.Expression{SQL: c.DefaultText}
		x, err := b.checkedDefault(d, full, def.Columns[pos], c.Default)
		if err != nil {
			return nil, err
		}
		if x.Volatile {
			class = background
		}
		a.origin = &ColumnExpr{Pos: pos, Value: x.AsEval()}
	case c.Generated != nil:
		def.Columns[pos].Generated = &catalog.Expression{SQL: c.GeneratedText}
		if _, err := b.generatedValue(d, full, def.Columns[pos], c.Generated); err != nil {
			return nil, err
		}
		class = background
	case c.AutoIncrement:
		if err := autoIncrementColumn(def, pos, full); err != nil {
			return nil, err
		}
		class = background
	case !typ.Nullable():
		if err := checkTargetAddColumnDeleteHooks(b, a, c, typ); err != nil {
			return nil, err
		}
		_, existed, err := b.s.cfg.catalog.Snapshot.Descriptor(a.old.objectID())
		if err != nil {
			return nil, err
		}
		if existed {
			held := dberr.Sprintf("rows")
			if _, isTable := a.def.table(); !isTable {
				held = dberr.Sprintf("events")
			}
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("ADD COLUMN %s of the %s %s gives no value to the %s that are there: the column does not allow NULL, and has no DEFAULT; add the column with a DEFAULT, and run DROP DEFAULT after it to keep no DEFAULT", colID, objectKindWord(a.kind), fullID, held))
		}
	}
	if c.TTL != nil {
		if err := bindAddColumnTTL(b, a, c, pos); err != nil {
			return nil, err
		}
	}
	if err := b.checkAlterClass(s, a, class); err != nil {
		return nil, err
	}
	if class == background && b.s.job {
		return bindStartJobAddColumn(b, a, def.Columns[pos])
	}
	return nil, nil
}

// reaches reports whether the table from is the table to, or ENFORCED links
// that do not allow NULL lead from it to the table to. It reads the definitions
// through Reads, so the transaction conflicts with a change of them.
func (b ddlBinder) reaches(from, to catalog.ObjectID) (bool, error) {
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
			mand, err := isMandatoryLink(def, l)
			if err != nil {
				return false, err
			}
			if mand {
				next = append(next, l.TargetTable)
			}
		}
	}
	return false, nil
}

// isMandatoryLink reports whether l is ENFORCED and every constituent column
// of l on def has a non-Nullable effective write type (including pending
// StageWriteOnly SET NOT NULL and tenant-type conversions): only such links
// make a cycle in which no row could be inserted first.
func isMandatoryLink(def *catalog.Table, l catalog.Link) (bool, error) {
	if !l.Enforced || len(l.Columns) == 0 {
		return false, nil
	}
	for _, cid := range l.Columns {
		wt, err := catalog.WriteColumnType(def, cid)
		if err != nil {
			return false, err
		}
		if wt.Nullable() {
			return false, nil
		}
	}
	return true, nil
}

// readTable returns the definition of the table id, which a definition
// names, through Reads.
func (b ddlBinder) readTable(id catalog.ObjectID) (*catalog.Table, error) {
	d, found, err := b.s.cfg.catalog.Reads.Descriptor(id)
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
func (b ddlBinder) peer(a *alteration, id catalog.ObjectID, name string) (*catalog.Table, error) {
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
func (b ddlBinder) eventPeer(a *alteration, id catalog.ObjectID, name string) (*catalog.EventSchema, error) {
	if i := slices.IndexFunc(a.events, func(p catalog.Definition) bool { return p.Def.Object().ID == id }); i >= 0 {
		e, _ := catalog.EventsOf(a.events[i].Def)
		return e, nil
	}
	d, found, err := b.s.cfg.catalog.Reads.Descriptor(id)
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

// columnOf returns the position of the StagePublic column name in def, the
// columns of the object full, whose name has its namespace, or
// OBJECT_NOT_FOUND.
func columnOf(def *catalog.ColumnSchema, name *syntax.Ident, full string) (catalog.ColPos, error) {
	pos, found := def.ColumnIndexByName(name.Name)
	if !found || def.Columns[pos].Stage != catalog.StagePublic {
		return 0, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(full), dberr.IdentOf(name)))
	}
	return pos, nil
}

// alterColumnOfJob resolves name as a StagePublic column of a. On a table, a
// non-StagePublic column owned by an active PendingDDL job fails with
// JOB_IN_PROGRESS (wrapped in SlotError when job is true); any other missing
// or non-StagePublic column fails with OBJECT_NOT_FOUND.
func alterColumnOfJob(a *alteration, name *syntax.Ident, what dberr.Msg, job bool) (catalog.ColPos, error) {
	def := a.def.columns()
	pos, found := def.ColumnIndexByName(name.Name)
	if !found {
		return 0, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(a.full), dberr.IdentOf(name)))
	}
	col := def.Columns[pos]
	if col.Stage != catalog.StagePublic {
		if t, isTable := a.old.table(); isTable {
			if err := checkPendingColumnAlter(t, a.full, col.ID, what); err != nil {
				if job {
					return 0, slotErr(err)
				}
				return 0, err
			}
		}
		return 0, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(a.full), dberr.IdentOf(name)))
	}
	return pos, nil
}

func alterColumnOf(a *alteration, name *syntax.Ident, what dberr.Msg) (catalog.ColPos, error) {
	return alterColumnOfJob(a, name, what, false)
}

// dependentsExist returns the DEPENDENTS_EXIST error of the drop of the
// column column of the table full, whose name has its namespace, which the
// member name of the table of the kind objectType reads.
func dependentsExist(column dberr.Ident, full string, objectType bindObjectType, name dberr.Ident) error {
	fullID := qualifiedIdent(full)
	return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("DROP COLUMN %s of the table %s: the %s %s reads the column; drop it first, in the same transaction or before", column, fullID, objectType.word(), name),
		objectType.field(),
		dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(fullID, name)))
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
func (b ddlBinder) dropColumn(s *syntax.SchemaAlteration, a *alteration) error {
	def, full := a.def.columns(), a.full
	pos, err := alterColumnOf(a, s.Column, dberr.Sprintf("DROP COLUMN %s", dberr.IdentOf(s.Column)))
	if err != nil {
		return err
	}
	col := def.Columns[pos]
	t, isTable := a.def.table()
	switch {
	case isTable && slices.Contains(t.PrimaryKey.Columns, col.ID):
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is a column of its primary key, which decides the keys of the rows and cannot change", dberr.IdentOf(col), qualifiedIdent(full)))
	case col.ID == def.TenantColumn:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is the column of its TENANT KEY, which decides the tenants of the rows and cannot change", dberr.IdentOf(col), qualifiedIdent(full)))
	}
	if isTable {
		if err := checkPendingColumnAlter(t, full, col.ID, dberr.Sprintf("DROP COLUMN %s", dberr.IdentOf(col))); err != nil {
			return err
		}
		for _, u := range t.Uniques {
			if slices.Contains(u.Columns, col.ID) {
				return dependentsExist(dberr.IdentOf(col), full, objConstraint, dberr.IdentOf(u))
			}
		}
	}
	for _, l := range def.Links {
		if slices.Contains(l.Columns, col.ID) {
			return dependentsExist(dberr.IdentOf(col), full, objLink, dberr.IdentOf(l))
		}
	}
	if isTable {
		if err := checkDropColumnTTL(b, a, col); err != nil {
			return err
		}
		if err := checkDropColumnDeleteHooks(a, col); err != nil {
			return err
		}
	} else {
		if err := checkTargetDeleteHooksAfterColumnDrop(b, a, col); err != nil {
			return err
		}
	}
	use := nameUse{table: a.def.objectID(), column: col.ID}
	err = b.keptNames(a.old, full, func(k keptText, names []namedAt) error {
		switch k := k.(type) {
		case keptRowTTL, keptColumnTTL,
			keptDeleteHookValue, keptDeleteHookOrderingKey, keptDeleteHookHeaders, keptDeleteHookWhere:
			return nil
		case keptGenerated:
			if k.col == int(pos) || !slices.ContainsFunc(names, func(n namedAt) bool { return n.use == use }) {
				return nil
			}
			return dependentsExist(dberr.IdentOf(col), full, objColumn, dberr.IdentOf(def.Columns[k.col]))
		case keptCheck:
			if !slices.ContainsFunc(names, func(n namedAt) bool { return n.use == use }) {
				return nil
			}
			return dependentsExist(dberr.IdentOf(col), full, objConstraint, dberr.IdentOf(def.Checks[k.check]))
		}
		return nil
	})
	if err != nil {
		return err
	}
	if isTable {
		t.Indexes = slices.DeleteFunc(t.Indexes, func(ix catalog.Index) bool { return ix.Column == col.ID })
	}
	def.Columns = slices.Delete(def.Columns, int(pos), int(pos)+1)
	return nil
}

// renameTable binds RENAME TO <name> into a: the name moves in the
// namespace of the table, which has no other object with the new name. The
// definitions keep the names of the tables of the links, so the targets of
// the links of the table, and the tables whose links point to it, get the
// new name too, and a CHECK constraint of the table that writes the name of
// the table in front of a column writes the new name.
func (b ddlBinder) renameTable(s *syntax.SchemaAlteration, a *alteration) error {
	to := s.NewName.Name
	if err := types.CheckNameMsg(objectKindWord(a.kind), to); err != nil {
		return err
	}
	ns, nsName, err := namespace(a.name.Schema, b.s.cfg.catalog.Reads)
	if err != nil {
		return err
	}
	full := nsName + "." + to
	_, found, err := b.s.cfg.catalog.Reads.Name(ns, to)
	if err != nil {
		return err
	}
	if found {
		fullID := dberr.Qualified(schemaIdent(a.name.Schema), dberr.IdentOf(s.NewName))
		return dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the namespace %s already has an object with the name of the %s %s", schemaIdent(a.name.Schema), objectKindWord(a.kind), fullID),
			bindObjectTypeOfKind(a.kind).field(),
			dberr.FieldIdent(reasons.MetadataObjectName, fullID))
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
		old := k.sql(a.old)
		if text := renameIn(old, names, nameUse{table: id}, to); text != old {
			k.set(a.def, text)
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
func (b ddlBinder) renameColumn(s *syntax.SchemaAlteration, a *alteration) error {
	def, full := a.def.columns(), a.full
	pos, err := alterColumnOf(a, s.Column, dberr.Sprintf("RENAME COLUMN %s", dberr.IdentOf(s.Column)))
	if err != nil {
		return err
	}
	to := s.NewName.Name
	toName, err := types.ParseName("column", to)
	if err != nil {
		return err
	}
	if err := checkColumnName(to); err != nil {
		return err
	}
	fullID := qualifiedIdent(full)
	toID := dberr.IdentOf(toName)
	if _, dup := def.ColumnIndexByName(to); dup {
		return dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the table %s already has a column with the name %s", fullID, toID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(fullID, toID)))
	}
	if def.HasLink(to) {
		return dberr.NewMsg(reasons.ObjectAlreadyExists, dberr.Sprintf("the table %s already has a link with the name %s", fullID, toID),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectColumn),
			dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(fullID, toID)))
	}
	use := nameUse{table: a.def.objectID(), column: def.Columns[pos].ID}
	def.RenameColumn(pos, toName)
	err = b.keptNames(a.old, full, func(k keptText, names []namedAt) error {
		sql := k.sql(a.old)
		if text := renameIn(sql, names, use, to); text != sql {
			k.set(a.def, text)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := renameColumnInTTLPeers(b, a, def.Columns[pos].ID, to); err != nil {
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
func (b ddlBinder) alterDefault(s *syntax.SchemaAlteration, a *alteration) error {
	def, full := a.def.columns(), a.full
	what := dberr.Sprintf("SET DEFAULT on column %s", dberr.IdentOf(s.Column))
	if s.Action == syntax.AlterDropDefault {
		what = dberr.Sprintf("DROP DEFAULT on column %s", dberr.IdentOf(s.Column))
	}
	pos, err := alterColumnOf(a, s.Column, what)
	if err != nil {
		return err
	}
	col := def.Columns[pos]
	switch {
	case col.Generated != nil:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is a generated column, whose value its expression gives, and takes no DEFAULT", dberr.IdentOf(col), qualifiedIdent(full)))
	case col.AutoIncrement:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is an AUTO_INCREMENT column, whose value its counter gives, and takes no DEFAULT", dberr.IdentOf(col), qualifiedIdent(full)))
	case col.ID == def.TenantColumn && s.Action == syntax.AlterSetDefault:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is the column of its TENANT KEY, which decides the tenant of each row and takes no DEFAULT", dberr.IdentOf(col), qualifiedIdent(full)))
	}
	if s.Action == syntax.AlterDropDefault {
		def.Columns[pos].Default = nil
		if _, isTable := a.def.table(); !isTable {
			return checkTargetDeleteHooksAfterChange(b, a, col.ID, dberr.Sprintf("DROP DEFAULT on column %s of the %s %s", dberr.IdentOf(col), objectKindWord(a.kind), qualifiedIdent(full)))
		}
		return nil
	}
	if t, isTable := a.def.table(); isTable {
		if err := checkPendingDefaultChange(t, full, col.ID, dberr.Sprintf("SET DEFAULT on column %s", dberr.IdentOf(col))); err != nil {
			return err
		}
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
	if pos, found := def.ColumnIndexByName(s.Column.Name); found && def.Columns[pos].Stage == catalog.StagePublic {
		colID := def.Columns[pos].ID
		if err := checkPendingIndexDrop(def, a.full, colID); err != nil {
			return err
		}
		i = slices.IndexFunc(def.Indexes, func(ix catalog.Index) bool { return ix.Stage == catalog.StagePublic && ix.Column == colID })
	}
	if i < 0 {
		return catalog.NotFound(catalog.ObjectIndex, dberr.Qualified(qualifiedIdent(a.full), dberr.IdentOf(s.Column)))
	}
	for _, l := range def.Links {
		if l.Enforced && slices.Contains(def.LinkIndexColumns(l), def.Indexes[i].Column) {
			fullID := qualifiedIdent(a.full)
			linkID := dberr.IdentOf(l)
			return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("DROP INDEX (%s) of the table %s: the ENFORCED link %s reads the index; drop the link first, in the same transaction or before", dberr.IdentOf(s.Column), fullID, linkID),
				dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
				dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(fullID, linkID)))
		}
	}
	def.Indexes = slices.Delete(def.Indexes, i, i+1)
	return nil
}

// dropLink binds DROP LINK <name> into a: removes the link from the
// definition of a and the incoming link record from the target table. The
// indexes of its columns stay.
func (b ddlBinder) dropLink(s *syntax.SchemaAlteration, a *alteration) error {
	def := a.def.columns()
	name := s.LinkName.Name
	if t, isTable := a.def.table(); isTable {
		if err := checkPendingLinkDrop(t, a.full, name); err != nil {
			return err
		}
	}
	i := slices.IndexFunc(def.Links, func(l catalog.Link) bool { return l.Stage == catalog.StagePublic && l.Name == name })
	if i < 0 {
		return catalog.NotFound(catalog.ObjectLink, dberr.Qualified(qualifiedIdent(a.full), dberr.IdentOf(s.LinkName)))
	}
	l := def.Links[i]
	if err := checkDropLinkTTL(b, a, l.ID, dberr.IdentOf(l)); err != nil {
		return err
	}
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
		fullID := qualifiedIdent(a.full)
		if name == t.PrimaryKey.Name {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the constraint %s of the table %s is its primary key, which a table keeps", dberr.IdentOf(s.ConstraintName), fullID))
		}
		if err := checkPendingConstraintDrop(t, a.full, name); err != nil {
			return err
		}
		if i := slices.IndexFunc(t.Uniques, func(u catalog.Unique) bool { return u.Stage == catalog.StagePublic && u.Name == name }); i >= 0 {
			if in := t.LinksToUnique(t.Uniques[i].ID); len(in) > 0 {
				l := in[0]
				tblID := qualifiedIdent(l.TableName)
				lnkID := nameIdent("link", l.LinkName)
				return dberr.NewMsg(reasons.DependentsExist, dberr.Sprintf("DROP CONSTRAINT of the unique constraint %s of the table %s, which the link %s of the %s %s points to; drop that link first", dberr.IdentOf(s.ConstraintName), fullID, lnkID, objectKindWord(l.ChildKind), tblID),
					dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
					dberr.FieldIdent(reasons.MetadataObjectName, dberr.Qualified(tblID, lnkID)))
			}
			t.Uniques = slices.Delete(t.Uniques, i, i+1)
			return nil
		}
	}
	if i := slices.IndexFunc(def.Checks, func(c catalog.Check) bool { return c.Name == name }); i >= 0 {
		def.Checks = slices.Delete(def.Checks, i, i+1)
		return nil
	}
	return notFoundIdent(catalog.ObjectConstraint, dberr.Qualified(qualifiedIdent(a.full), dberr.IdentOf(s.ConstraintName)))
}
