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

// A column of the type REF(<table>) or Nullable(REF(<table>)) is a link: its
// values name the rows of the target table by their primary key. CREATE
// TABLE checks each target: an existing table, or the table that the
// statement creates, with a primary key of one column. A target that does
// not exist gives OBJECT_NOT_FOUND, and every other broken rule
// INVALID_REQUEST.
//
// The rules of a link keep it in its shard: a table with TENANT KEY links
// only to a table with TENANT KEY, and a table without it only to a table
// without it. A link that does not allow NULL and points to its own table
// is a cycle, and so is a cycle of such links among tables: the first row
// of such a table cannot be written. A new table can point to the tables
// that exist, and no table that exists points to it, so the only cycle that
// CREATE TABLE can make is a link of the new table to itself.

// maxLinksPerTable is the limit of the table-level LINKs declared on one table.
const maxLinksPerTable = 64

// maxLinksTo is the limit of the links that point to one table. A statement
// that removes a row of the table reads a range for each link, so the limit
// bounds the reads that the removal of one row records.
const maxLinksTo = 64

// linkTarget returns the REF type of the type st of a column of the table
// that the statement s creates, whose name with its namespace is full. The
// type of the key of a link to that table is not known before its primary
// key: the type has the target 0 and no type of the key, which selfLinks
// fills. The REF reads the name and the definition of an existing target
// through Reads, so the transaction conflicts with a change of the target.
func (b *binder) linkTarget(s *syntax.CreateTable, full string) refType {
	return func(st *syntax.Type) (types.Type, error) {
		if sameName(st.Target, s.Name) {
			return types.RefOf(types.RefTarget{Name: full}, types.Type{}), nil
		}
		return b.existingTarget(st)
	}
}

// existingTarget returns the REF type of the type st, whose target is a
// table that exists. It reads the name and the definition of the target
// through Reads, so the transaction conflicts with a change of the target.
func (b *binder) existingTarget(st *syntax.Type) (types.Type, error) {
	def, nsName, err := table(st.Target, b.catalog.Reads)
	if err != nil {
		return types.Type{}, err
	}
	name := nsName + "." + st.Target.Name.Name
	key, err := linkKey(def, name)
	if err != nil {
		return types.Type{}, err
	}
	return types.RefOf(types.RefTarget{ID: uint64(def.ID), Name: name}, key), nil
}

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

// linkKey returns the type of the key of a link to the table def, whose
// name with its namespace is name: the type of the values of the one column
// of its primary key. It fails with INVALID_REQUEST when the primary key has
// more than one column.
func linkKey(def *catalog.Table, name string) (types.Type, error) {
	if def.AppendOnly {
		//msgcheck:allow the name of a table is allowed in an error
		return types.Type{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s is an Append-Only table, which has no primary key, and a REF points to a table with a primary key", name))
	}
	if n := len(def.PrimaryKey.Columns); n != 1 {
		//msgcheck:allow the message holds the name of a table and a count, which the rule allows
		return types.Type{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s has a primary key of %d columns, and a REF points to a table with a primary key of one column", name, n))
	}
	pos, found := def.ColumnIndex(def.PrimaryKey.Columns[0])
	if !found {
		return types.Type{}, fmt.Errorf("the primary key of the table %d has a column that the table does not have", def.ID)
	}
	return def.Columns[pos].Type.ValueType().NonNull(), nil
}

// checkLinkType fails with INVALID_REQUEST when the type typ of the column
// name of the table full holds a REF in a part: a REF is the type of a
// column, or the type in Nullable.
func checkLinkType(typ types.Type, name, full string) error {
	if typ.NonNull().Kind() == types.Ref || !holdsRef(typ) {
		return nil
	}
	//msgcheck:allow the names of a column and a table are allowed in an error
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s has a REF inside its type; a column has the type REF(<table>) or Nullable(REF(<table>)), and a table with two REF columns holds a relation of many rows to many", name, full))
}

// holdsRef reports whether typ is a REF, or has one in a part.
func holdsRef(typ types.Type) bool {
	// The other kinds have no part.
	//exhaustive:ignore
	switch typ.Kind() {
	case types.Ref:
		return true
	case types.Array:
		return holdsRef(typ.Elem())
	case types.Map:
		return holdsRef(typ.Key()) || holdsRef(typ.Value())
	case types.Struct:
		for _, f := range typ.Fields() {
			if holdsRef(f.Type) {
				return true
			}
		}
	}
	return false
}

// selfLinks gives the links of the new table t, whose name with its
// namespace is full, to t itself the type of their key: the type of the
// column of the primary key pk of the statement. It fails with
// INVALID_REQUEST when the primary key has more than one column, and when
// its column is such a link: the link does not allow NULL then, so it is a
// cycle.
func selfLinks(t *catalog.Table, pk *syntax.Constraint, full string) error {
	var self []int
	for i, c := range t.Columns {
		if c.IsLink() && c.Type.Target().ID == 0 {
			self = append(self, i)
		}
	}
	if len(self) == 0 || pk == nil {
		return nil
	}
	if len(pk.Columns) != 1 {
		//msgcheck:allow the message holds the name of a table and a count, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the table %s has a primary key of %d columns, and a REF points to a table with a primary key of one column", full, len(pk.Columns)))
	}
	pos, found := t.ColumnIndexByName(pk.Columns[0].Name)
	if !found {
		return nil
	}
	keyCol := t.Columns[pos]
	if keyCol.IsLink() && keyCol.Type.Target().ID == 0 {
		return selfCycle(keyCol.Name, full)
	}
	key := keyCol.Type.ValueType().NonNull()
	if key.Nullable() || !key.Kind().Ordered() {
		return nil
	}
	for _, i := range self {
		typ := types.RefOf(types.RefTarget{Name: full}, key)
		if t.Columns[i].Type.Nullable() {
			typ, _ = types.NullableOf(typ)
		}
		t.Columns[i].Type = typ
	}
	return nil
}

// selfCycle returns the INVALID_REQUEST error of the link name of the table
// full to its own table, which does not allow NULL.
func selfCycle(name, full string) error {
	//msgcheck:allow the names of a column and a table are allowed in an error
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is a REF to its own table that does not allow NULL, so no row could be the first; give the column the type Nullable(REF(...))", name, full))
}

// links checks the links of the table t that the statement s creates, whose
// name with its namespace is full, and gives t the keys and the links that
// they need. It is a step of CREATE TABLE.
//
// A generated column has no REF type. A link of a table with TENANT KEY
// points to a table with TENANT KEY, and a link of a table without it to a
// table without it. A link to t itself allows NULL. Each link whose values
// the primary key of t does not begin with gets its key. A link to t itself
// is a link that points to t. No table has more than maxLinksTo links that
// point to it, and t has no more than maxEntrySets indexes, unique
// constraints, and keys of links together.
func (b *binder) links(t *catalog.Table, s *syntax.CreateTable, full string) error {
	counts := map[uint64]int{}
	for i, c := range t.Columns {
		if !c.IsLink() {
			continue
		}
		if s.Columns[i].Generated != nil {
			return generatedLink(c.Name, full)
		}
		target := c.Type.Target()
		if target.ID == 0 {
			if !c.Type.Nullable() {
				return selfCycle(c.Name, full)
			}
			t.AddIncomingLink(catalog.IncomingLink{Column: c.ID, TableName: full})
		} else if err := b.checkLinkTenant(t, c, full); err != nil {
			return err
		}
		if !t.KeyLeads(c.ID) {
			if err := t.AddRefKey(c.ID); err != nil {
				return err
			}
		}
		counts[target.ID]++
		if err := checkLinksTo(target, counts[target.ID]+b.linksTo(target.ID)); err != nil {
			return err
		}
	}
	short := s.Name.Name.Name
	for _, ld := range s.Links {
		if err := b.addTableLink(t, ld, s, short, full, counts, nil); err != nil {
			return err
		}
	}
	return checkEntrySets(t, full)
}

// addTableLink binds a table-level LINK <name> (<col>, ...) TO <table> into t
// for either CREATE TABLE (a == nil, s != nil) or ALTER TABLE ADD LINK (a !=
// nil, s == nil). It validates identifier uniqueness against columns and other
// links, target table kind and shard affinity, constituent column count,
// distinctness, non-generated status, exact non-Nullable type agreement with
// the target primary key, mandatory-only cycle freedom, per-table and incoming
// link limits, and ensures shared per-column bitmap auto-indexes when the link
// does not match a prefix of t's primary key.
func (b *binder) addTableLink(t *catalog.Table, ld *syntax.LinkDef, s *syntax.CreateTable, short, full string, counts map[uint64]int, a *AlterTable) error {
	name := ld.Name.Name
	if err := types.CheckName("link", name); err != nil {
		return err
	}
	if _, dup := t.ColumnIndexByName(name); dup {
		//msgcheck:allow the message and the metadata hold the names of a table and a link, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a column with the name %s", full, name),
			dberr.Field(reasons.MetadataObjectType, "link"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, short+"."+name))
	}
	if t.HasLink(name) {
		//msgcheck:allow the message and the metadata hold the names of a table and a link, which the rule allows
		return dberr.New(reasons.ObjectAlreadyExists, fmt.Sprintf("the table %s already has a link with the name %s", full, name),
			dberr.Field(reasons.MetadataObjectType, "link"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, short+"."+name))
	}
	if len(t.Links)+1 > maxLinksPerTable {
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d links, more than the limit of %d links of a table", full, len(t.Links)+1, maxLinksPerTable))
	}
	var targetDef *catalog.Table
	var targetSchema, targetName, targetFull string
	self := s != nil && sameName(ld.Target, s.Name)
	if self {
		targetDef = t
		targetSchema, targetName = access.SplitName(full)
		targetFull = full
	} else {
		var err error
		targetDef, targetSchema, err = table(ld.Target, b.catalog.Reads)
		if err != nil {
			return err
		}
		targetName = ld.Target.Name.Name
		targetFull = targetSchema + "." + targetName
		if a != nil && targetDef.ID == t.ID {
			self = true
			targetDef = t
		}
	}
	if targetDef.AppendOnly {
		//msgcheck:allow the message holds the names of a link and tables, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s points to the Append-Only table %s; a LINK points only to a standard table", name, full, targetFull))
	}
	if !self && targetDef.HasTenant() != t.HasTenant() {
		has, hasNot := full, targetFull
		if targetDef.HasTenant() {
			has, hasNot = targetFull, full
		}
		//msgcheck:allow the message holds the names of a link and tables, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s points to the table %s; the table %s has TENANT KEY and the table %s has none, and a LINK cannot cross shards", name, full, targetFull, has, hasNot))
	}
	if len(ld.Columns) == 0 {
		//msgcheck:allow the names of a link and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s has no column", name, full))
	}
	colIDs := make([]catalog.ColumnID, len(ld.Columns))
	allNotNull := true
	for i, ident := range ld.Columns {
		pos, ok := t.ColumnIndexByName(ident.Name)
		if !ok {
			return notFound("column", short+"."+ident.Name)
		}
		col := t.Columns[pos]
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
	if len(colIDs) != len(targetDef.PrimaryKey.Columns) {
		//msgcheck:allow the message holds the names of a link and tables and counts, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s has %d columns, and the primary key of %s has %d columns", name, full, len(colIDs), targetFull, len(targetDef.PrimaryKey.Columns)))
	}
	for i, cid := range colIDs {
		srcPos, _ := t.ColumnIndex(cid)
		pkPos, found := targetDef.ColumnIndex(targetDef.PrimaryKey.Columns[i])
		if !found {
			return fmt.Errorf("the primary key of the table %d has a column that the table does not have", targetDef.ID)
		}
		srcType := t.Columns[srcPos].Type.NonNull()
		pkType := targetDef.Columns[pkPos].Type
		if !sameType(srcType, pkType) {
			return mismatch(ld.Columns[i].At, fmt.Sprintf("the column %s of the link %s of the table %s has the type %s, and the primary key column %s of %s has the type %s", t.Columns[srcPos].Name, name, full, srcType, targetDef.Columns[pkPos].Name, targetFull, pkType))
		}
	}
	if allNotNull {
		if self {
			//msgcheck:allow the names of a link and a table are allowed in an error
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the link %s of the table %s points to its own table with no Nullable column, so no row could be inserted first; make at least one constituent column Nullable", name, full))
		}
		if a != nil {
			closes, err := b.reaches(targetDef.ID, t.ID)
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
		existingIncoming = len(targetDef.IncomingLinks) + len(targetDef.IncomingTableLinks)
	} else if a != nil {
		existingIncoming = len(t.IncomingLinks) + len(t.IncomingTableLinks)
	}
	if total := existingIncoming + counts[targetKeyID]; total > maxLinksTo {
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d links that point to it, more than the limit of %d links that point to one table", targetFull, total, maxLinksTo))
	}
	linkID, err := t.AddLink(name, colIDs, targetDef.ID, targetSchema, targetName)
	if err != nil {
		return err
	}
	if self {
		t.AddIncomingTableLink(catalog.IncomingTableLink{Table: t.ID, Link: linkID, TableName: full, LinkName: name})
	} else if a != nil {
		peer, err := b.peer(a, targetDef.ID, targetFull)
		if err != nil {
			return err
		}
		peer.AddIncomingTableLink(catalog.IncomingTableLink{Table: t.ID, Link: linkID, TableName: full, LinkName: name})
	}
	added := t.Links[len(t.Links)-1]
	if !t.LinkMatchesPKPrefix(added) {
		for _, cid := range added.Columns {
			if len(t.PrimaryKey.Columns) == 1 && t.PrimaryKey.Columns[0] == cid {
				continue
			}
			if _, ok := t.IndexOf(cid); !ok {
				if _, err := t.AddLinkAutoIndex(cid); err != nil {
					return err
				}
			}
		}
	}
	return checkEntrySets(t, full)
}

// generatedLink returns the INVALID_REQUEST error of the generated column
// name of the table full with a REF type.
func generatedLink(name, full string) error {
	//msgcheck:allow the names of a column and a table are allowed in an error
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the generated column %s of the table %s has a REF type; a generated column does not have one", name, full))
}

// checkLinksTo fails with INVALID_VALUE when n, the number of the links
// that would point to the table target, is more than maxLinksTo.
func checkLinksTo(target types.RefTarget, n int) error {
	if n > maxLinksTo {
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d REF columns that point to it, more than the limit of %d REF columns that point to one table", target.Name, n, maxLinksTo))
	}
	return nil
}

// linksTo returns the number of the links that point to the table id that
// exists, or 0 for the target 0, the table that the statement creates.
func (b *binder) linksTo(id uint64) int {
	if id == 0 {
		return 0
	}
	d, found, err := b.catalog.Reads.Descriptor(catalog.ObjectID(id))
	if err != nil || !found {
		return 0
	}
	if def, ok := d.(*catalog.Table); ok {
		return len(def.IncomingLinks) + len(def.IncomingTableLinks)
	}
	return 0
}

// checkLinkTenant fails with INVALID_REQUEST when the link c of the table t,
// whose name with its namespace is full, points to a table with TENANT KEY
// and t has none, or the other way: a link stays in the shard of its row.
func (b *binder) checkLinkTenant(t *catalog.Table, c catalog.Column, full string) error {
	target := c.Type.Target()
	d, found, err := b.catalog.Reads.Descriptor(catalog.ObjectID(target.ID))
	if err != nil {
		return err
	}
	def, ok := d.(*catalog.Table)
	if !found || !ok {
		return fmt.Errorf("the target %d of the REF column %q has no definition", target.ID, c.Name)
	}
	if def.HasTenant() == t.HasTenant() {
		return nil
	}
	has, hasNot := full, target.Name
	if def.HasTenant() {
		has, hasNot = target.Name, full
	}
	//msgcheck:allow the message holds the names of tables and a column, which the rule allows
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s points to the table %s; the table %s has TENANT KEY and the table %s has none, and a REF points only to a table with TENANT KEY from a table with TENANT KEY, and to a table without it from a table without it", c.Name, full, target.Name, has, hasNot))
}

// writtenTable returns the table name, whose rows the statement writes, as
// useTable does, with the definitions that the checks of its links read:
// the target of each link of the table, and the table of each link that
// points to it. The statement only uses them.
func (b *binder) writtenTable(name *syntax.ObjectName) (Table, error) {
	t, err := b.useTable(name)
	if err != nil {
		return Table{}, err
	}
	def := t.Def
	links := &access.Links{}
	for i, c := range def.Columns {
		if !c.IsLink() {
			continue
		}
		target := c.Type.Target()
		tdef, err := b.usedTable(catalog.ObjectID(target.ID), def)
		if err != nil {
			return Table{}, err
		}
		links.Targets = append(links.Targets, access.Target{Column: i, Def: tdef, Name: target.Name})
	}
	for _, l := range def.IncomingLinks {
		ldef, err := b.usedTable(l.Table, def)
		if err != nil {
			return Table{}, err
		}
		pos, found := ldef.ColumnIndex(l.Column)
		if !found {
			return Table{}, fmt.Errorf("the link %d of the table %d, which points to the table %d, is no column of the table", l.Column, l.Table, def.ID)
		}
		links.Incoming = append(links.Incoming, access.Incoming{Def: ldef, Name: l.TableName, Column: pos})
	}
	for _, l := range def.Links {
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
		links.TableTargets = append(links.TableTargets, access.TableTarget{
			Link:    l,
			Columns: cols,
			Def:     tdef,
			Name:    l.TargetSchema + "." + l.TargetName,
		})
	}
	for _, in := range def.IncomingTableLinks {
		cdef, err := b.usedTable(in.Table, def)
		if err != nil {
			return Table{}, err
		}
		l, found := cdef.LinkByID(in.Link)
		if !found {
			return Table{}, fmt.Errorf("the link %d of the table %d, which points to the table %d, is no link of the table", in.Link, in.Table, def.ID)
		}
		cols := make([]int, len(l.Columns))
		for i, cid := range l.Columns {
			pos, found := cdef.ColumnIndex(cid)
			if !found {
				return Table{}, fmt.Errorf("the link %q of the table %d references missing column %d", l.Name, cdef.ID, cid)
			}
			cols[i] = pos
		}
		links.TableIncoming = append(links.TableIncoming, access.TableIncoming{
			Def:     cdef,
			Name:    in.TableName,
			Link:    l,
			Columns: cols,
		})
	}
	if len(links.Targets)+len(links.Incoming)+len(links.TableTargets)+len(links.TableIncoming) > 0 {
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
