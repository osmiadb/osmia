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

// maxLinksPerTable is the limit of the table-level LINKs declared on one table.
const maxLinksPerTable = 64

// maxLinksTo is the limit of the links that point to one table. A statement
// that removes a row of the table reads a range for each link, so the limit
// bounds the reads that the removal of one row records.
const maxLinksTo = 64

// sameName reports whether the names a and b name the same object: the
// same name in the same namespace, public when a name has none.
func sameName(a, b *syntax.ObjectName) bool {
	ns := func(n *syntax.ObjectName) string {
		if n.Schema == nil {
			return catalog.PublicName
		}
		return n.Schema.Name
	}
	return a.Name.Name == b.Name.Name && ns(a) == ns(b)
}

// links binds the table-level LINK declarations of CREATE TABLE s into t.
func (b *binder) links(t *catalog.Table, s *syntax.CreateTable, full string) error {
	counts := map[uint64]int{}
	for _, ld := range s.Links {
		if err := b.addTableLink(tableDef{t}, ld, s, full, counts, nil); err != nil {
			return err
		}
	}
	return nil
}

// linkIndexes checks that each ENFORCED link of CREATE TABLE s has the
// indexes that it needs, after the step of the indexes: the order of LINK and
// INDEX in the statement does not matter.
func (*binder) linkIndexes(t *catalog.Table, _ *syntax.CreateTable, full string) error {
	for _, l := range t.Links {
		if err := checkLinkIndexes(t, l, full); err != nil {
			return err
		}
	}
	return nil
}

// checkLinkIndexes fails with INVALID_REQUEST when l, a link of the table t
// whose name with its namespace is full, is ENFORCED and a column that its
// check reads has no INDEX: the check of the removal of a target row would
// read every row of t.
func checkLinkIndexes(t *catalog.Table, l catalog.Link, full string) error {
	if !l.Enforced {
		return nil
	}
	for _, col := range t.LinkIndexColumns(l) {
		if _, found := t.IndexOf(col); found {
			continue
		}
		pos, _ := t.ColumnIndex(col)
		//msgcheck:allow the names of a link, a table, and a column are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the ENFORCED link %s of the table %s needs INDEX (%s): its columns are not a prefix of the primary key; declare INDEX (%s)", l.Name, full, t.Columns[pos].Name, t.Columns[pos].Name))
	}
	return nil
}

// scopeWords returns the words that name the scope s in an error.
func scopeWords(s catalog.TableScope) string {
	switch s {
	case catalog.ScopeTenant:
		return "a TENANT KEY table"
	case catalog.ScopeShared:
		return "a SHARED table"
	case catalog.ScopeGlobal:
	}
	return "a table with neither TENANT KEY nor SHARED"
}

// linkScopeAllowed reports whether a LINK, ENFORCED or not, can point from
// child, a table or the events of a Stream or a Queue, to the table target.
// Both links can join tables of one scope (tenant tables of one tenant
// type), and a table without TENANT KEY and SHARED to a SHARED table: these
// tables are written in one shard. A default LINK can also point from a
// tenant table to a SHARED table, which every tenant reads; an ENFORCED one
// cannot, because the removal of a SHARED row would need to check every
// tenant. Events with TENANT KEY have the scope of a tenant table, and
// events without it the scope of a table with neither TENANT KEY nor
// SHARED.
func linkScopeAllowed(child schemaDef, target *catalog.Table, enforced bool) bool {
	switch cs, ts := scopeOf(child), target.Scope(); {
	case cs == catalog.ScopeTenant && ts == catalog.ScopeTenant:
		return child.columns().TenantType == target.TenantType
	case cs == ts:
		return true
	case ts == catalog.ScopeShared:
		return cs == catalog.ScopeGlobal || !enforced
	}
	return false
}

// addTableLink binds a LINK <name> (<col>, ...) TO <table> [(<col>, ...)]
// [ENFORCED] into d for either CREATE TABLE (a == nil, s != nil), CREATE
// STREAM and CREATE QUEUE (a == nil, s == nil), or ALTER TABLE, ALTER
// STREAM, and ALTER QUEUE ADD LINK (a != nil, s == nil). It validates identifier
// uniqueness against columns and other links, the scopes of the two tables,
// constituent column distinctness and non-generated status, the key of the
// target that the link names (linkTargetKey), the cycle freedom of ENFORCED links
// without a Nullable column, and per-table and incoming link limits. ALTER
// TABLE also checks the indexes of an ENFORCED link, which CREATE TABLE checks
// after its INDEX elements.
func (b *binder) addTableLink(d schemaDef, ld *syntax.LinkDef, s *syntax.CreateTable, full string, counts map[uint64]int, a *alteration) error {
	t, isTable := d.table()
	cs := d.columns()
	name := ld.Name.Name
	if err := types.CheckName("link", name); err != nil {
		return err
	}
	if _, dup := cs.ColumnIndexByName(name); dup {
		//msgcheck:allow the message and the metadata hold the names of a table and a link, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a column with the name %s", full, name),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full+"."+name))
	}
	if cs.HasLink(name) {
		//msgcheck:allow the message and the metadata hold the names of a table and a link, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a link with the name %s", full, name),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectLink),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, full+"."+name))
	}
	if len(cs.Links)+1 > maxLinksPerTable {
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d links, more than the limit of %d links of a table", full, len(cs.Links)+1, maxLinksPerTable))
	}
	var targetDef *catalog.Table
	var targetSchema, targetName, targetFull string
	self := s != nil && sameName(ld.Target, s.Name)
	if self {
		targetDef = t
		targetSchema, targetName = catalog.SplitName(full)
		targetFull = full
	} else {
		var err error
		targetDef, targetSchema, err = table(ld.Target, b.catalog.Reads)
		if err != nil {
			return err
		}
		targetName = ld.Target.Name.Name
		targetFull = targetSchema + "." + targetName
		if a != nil && isTable && targetDef.ID == t.ID {
			self = true
			targetDef = t
		}
	}
	if !self && !linkScopeAllowed(d, targetDef, ld.Enforced) {
		kind := "a LINK"
		if ld.Enforced {
			kind = "an ENFORCED link"
		}
		what := scopeWords(targetDef.Scope())
		if scopeOf(d) == catalog.ScopeTenant && targetDef.Scope() == catalog.ScopeTenant {
			what = "a TENANT KEY table of another tenant type"
		}
		//msgcheck:allow the message holds the names of a link and tables, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s points to the table %s; %s cannot point from %s to %s", name, full, targetFull, kind, scopeWords(scopeOf(d)), what))
	}
	if len(ld.Columns) == 0 {
		//msgcheck:allow the names of a link and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s has no column", name, full))
	}
	colIDs := make([]catalog.ColumnID, len(ld.Columns))
	allNotNull := true
	for i, ident := range ld.Columns {
		pos, ok := cs.ColumnIndexByName(ident.Name)
		if !ok {
			return notFound(catalog.ObjectColumn, full+"."+ident.Name)
		}
		col := cs.Columns[pos]
		if slices.Contains(colIDs[:i], col.ID) {
			//msgcheck:allow the names of a link, a table, and a column are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s names the column %s twice", name, full, col.Name))
		}
		if col.Generated != nil || (s != nil && pos < len(s.Columns) && s.Columns[pos].Generated != nil) {
			//msgcheck:allow the names of a link, a table, and a column are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s includes the generated column %s; a LINK uses only regular columns", name, full, col.Name))
		}
		if col.Type.Nullable() {
			allNotNull = false
		}
		colIDs[i] = col.ID
	}
	targetUnique, colIDs, err := linkTargetKey(cs, targetDef, ld, colIDs, name, full, targetFull)
	if err != nil {
		return err
	}
	if ld.Enforced && allNotNull {
		if self {
			//msgcheck:allow the names of a link and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s points to its own table with no Nullable column, so no row could be inserted first; make at least one constituent column Nullable", name, full))
		}
		if a != nil {
			closes, err := b.reaches(targetDef.ID, d.objectID())
			if err != nil {
				return err
			}
			if closes {
				//msgcheck:allow the names of a link and tables are allowed in an error
				return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s to %s closes a cycle of non-Nullable links, so no row could be inserted first; make at least one constituent column Nullable", name, full, targetFull))
			}
		}
	}
	targetKeyID := uint64(targetDef.ID)
	counts[targetKeyID]++
	existingIncoming := 0
	if !self {
		existingIncoming = len(targetDef.IncomingTableLinks)
	} else if a != nil && isTable {
		existingIncoming = len(t.IncomingTableLinks)
	}
	if total := existingIncoming + counts[targetKeyID]; total > maxLinksTo {
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d links that point to it, more than the limit of %d links that point to one table", targetFull, total, maxLinksTo))
	}
	linkID, err := cs.AddLink(catalog.Link{Name: name, Columns: colIDs, TargetTable: targetDef.ID, TargetSchema: targetSchema, TargetName: targetName, Enforced: ld.Enforced, TargetUnique: targetUnique})
	if err != nil {
		return err
	}
	if self {
		t.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: t.ID, Link: linkID, TableName: full, LinkName: name, Enforced: ld.Enforced, TargetUnique: targetUnique})
	} else if a != nil {
		peer, err := b.peer(a, targetDef.ID, targetFull)
		if err != nil {
			return err
		}
		peer.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: a.kind, Table: d.objectID(), Link: linkID, TableName: full, LinkName: name, Enforced: ld.Enforced, TargetUnique: targetUnique})
	}
	if a != nil && isTable {
		return checkLinkIndexes(t, t.Links[len(t.Links)-1], full)
	}
	return nil
}

// linkTargetKey returns the key of targetDef that the link ld of t, the
// columns of a table or of the events of a Stream or a Queue, names, as the TargetUnique of the link, and the constituent columns
// colIDs of ld in the order of the columns of that key. A link without a list
// of target columns names the primary key. A list names the primary key when
// it has its columns, and otherwise the UNIQUE constraint with its columns,
// in any order. A column that the target does not have fails with
// OBJECT_NOT_FOUND; a column twice, a list of another length, or columns of
// no key fail with INVALID_REQUEST. Each constituent column has the type of
// its column of the key, without NULL, or the link fails with TYPE_MISMATCH.
// name is the name of the link, and full and targetFull are the names of t
// and of the target with their namespaces.
func linkTargetKey(t *catalog.ColumnSchema, targetDef *catalog.Table, ld *syntax.LinkDef, colIDs []catalog.ColumnID, name, full, targetFull string) (catalog.ConstraintID, []catalog.ColumnID, error) {
	keyCols := targetDef.PrimaryKey.Columns
	var targetUnique catalog.ConstraintID
	order := make([]int, len(colIDs))
	for i := range order {
		order[i] = i
	}
	if ld.TargetColumns != nil {
		named := make([]catalog.ColumnID, len(ld.TargetColumns))
		for i, ident := range ld.TargetColumns {
			pos, ok := targetDef.ColumnIndexByName(ident.Name)
			if !ok {
				return 0, nil, notFound(catalog.ObjectColumn, targetFull+"."+ident.Name)
			}
			if slices.Contains(named[:i], targetDef.Columns[pos].ID) {
				//msgcheck:allow the names of a link, tables, and a column are allowed in an error
				return 0, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s names the column %s of %s twice", name, full, ident.Name, targetFull))
			}
			named[i] = targetDef.Columns[pos].ID
		}
		if len(named) != len(colIDs) {
			//msgcheck:allow the message holds the names of a link and tables and counts, which the rule allows
			return 0, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s has %d columns, and names %d columns of %s", name, full, len(colIDs), len(named), targetFull))
		}
		if !sameColumns(named, keyCols) {
			u, found := targetDef.UniqueOn(named)
			if !found {
				//msgcheck:allow the names of a link and tables are allowed in an error
				return 0, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s names columns of %s that are neither its primary key nor the columns of one of its UNIQUE constraints", name, full, targetFull))
			}
			keyCols, targetUnique = u.Columns, u.ID
		}
		for i, id := range keyCols {
			order[i] = slices.Index(named, id)
		}
	}
	if len(colIDs) != len(keyCols) {
		//msgcheck:allow the message holds the names of a link and tables and counts, which the rule allows
		return 0, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s has %d columns, and the primary key of %s has %d columns", name, full, len(colIDs), targetFull, len(keyCols)))
	}
	out := make([]catalog.ColumnID, len(colIDs))
	for i, keyCol := range keyCols {
		j := order[i]
		out[i] = colIDs[j]
		srcPos, _ := t.ColumnIndex(colIDs[j])
		keyPos, found := targetDef.ColumnIndex(keyCol)
		if !found {
			return 0, nil, fmt.Errorf("a key of the table %d has a column that the table does not have", targetDef.ID)
		}
		srcType := t.Columns[srcPos].Type.NonNull()
		keyType := targetDef.Columns[keyPos].Type.NonNull()
		if !srcType.Equal(keyType) {
			return 0, nil, mismatch(ld.Columns[j].At, fmt.Sprintf("the column %s of the link %s of the table %s has the type %s, and the column %s of the key of %s has the type %s", t.Columns[srcPos].Name, name, full, srcType, targetDef.Columns[keyPos].Name, targetFull, keyType))
		}
	}
	return targetUnique, out, nil
}

// sameColumns reports whether a and b, which have no column twice, hold the
// same columns in any order.
func sameColumns(a, b []catalog.ColumnID) bool {
	if len(a) != len(b) {
		return false
	}
	for _, c := range a {
		if !slices.Contains(b, c) {
			return false
		}
	}
	return true
}

// writtenTable returns the table name, whose rows the statement writes, as
// useTable does, with the definitions that the checks of its ENFORCED links
// read: the target of each ENFORCED link of the table, and the table of each
// ENFORCED link that points to it. The statement only uses them. A default
// LINK has no check.
func (b *binder) writtenTable(name *syntax.ObjectName) (Table, error) {
	t, err := b.useTable(name)
	if err != nil {
		return Table{}, err
	}
	def := t.Def
	links := &catalog.Links{}
	for _, l := range def.Links {
		if !l.Enforced {
			continue
		}
		tdef, err := b.usedTable(l.TargetTable, def)
		if err != nil {
			return Table{}, err
		}
		cols := make([]int, len(l.Columns))
		for i, cid := range l.Columns {
			pos, found := def.ColumnIndex(cid)
			if !found {
				return Table{}, fmt.Errorf("the link %q of the table %d references missing column %d", l.Name, def.ID, cid)
			}
			cols[i] = pos
		}
		links.TableTargets = append(links.TableTargets, catalog.TableTarget{
			Link:    l,
			Columns: cols,
			Def:     tdef,
			Name:    l.TargetSchema + "." + l.TargetName,
		})
	}
	for _, in := range def.IncomingTableLinks {
		if !in.Enforced {
			continue
		}
		cdef, err := b.usedTable(in.Table, def)
		if err != nil {
			return Table{}, err
		}
		l, found := cdef.LinkByID(in.Link)
		if !found || !l.Enforced {
			return Table{}, fmt.Errorf("the ENFORCED link %d of the table %d, which points to the table %d, is no ENFORCED link of the table", in.Link, in.Table, def.ID)
		}
		cols := make([]int, len(l.Columns))
		for i, cid := range l.Columns {
			pos, found := cdef.ColumnIndex(cid)
			if !found {
				return Table{}, fmt.Errorf("the link %q of the table %d references missing column %d", l.Name, cdef.ID, cid)
			}
			cols[i] = pos
		}
		key, found := def.KeyPositions(l.TargetUnique)
		if !found {
			return Table{}, fmt.Errorf("the link %q of the table %d names the unique constraint %d, which the table %d does not have", l.Name, cdef.ID, l.TargetUnique, def.ID)
		}
		links.TableIncoming = append(links.TableIncoming, catalog.TableIncoming{
			Def:     cdef,
			Name:    in.TableName,
			Link:    l,
			Columns: cols,
			Key:     key,
		})
	}
	if len(links.TableTargets)+len(links.TableIncoming) > 0 {
		t.Links = links
	}
	return t, nil
}

// usedTable returns the definition of the table id, which the statement
// only uses: self when id is its ID.
func (b *binder) usedTable(id catalog.ObjectID, self *catalog.Table) (*catalog.Table, error) {
	if id == self.ID {
		return self, nil
	}
	d, found, err := b.catalog.Uses.Descriptor(id)
	if err != nil {
		return nil, err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return nil, fmt.Errorf("the table %d, which a link of the table %d names, has no definition", id, self.ID)
	}
	return def, nil
}
