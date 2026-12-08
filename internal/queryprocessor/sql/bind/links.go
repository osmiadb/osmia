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
		existingIncoming = len(targetDef.IncomingTableLinks)
	} else if a != nil {
		existingIncoming = len(t.IncomingTableLinks)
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
