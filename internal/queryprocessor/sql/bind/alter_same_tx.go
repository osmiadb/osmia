package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A table that the transaction created has no row: DDL and DML do not mix
// in one transaction. So an action that checks or fills the rows of a table
// that exists, in the background, ends at once on such a table, in place:
// the definition changes as if CREATE TABLE had declared it. The actions
// that add an index or a constraint bind with the steps of CREATE TABLE, on
// a statement that declares the one index or constraint. checkAlterClass,
// which bindAlterTable or setDataType calls, lets an action of the
// background reach this file only for a table that the transaction
// created.

// addOrRebuild binds ADD INDEX, ADD CONSTRAINT, REBUILD INDEX, and REBUILD
// CONSTRAINT on a table that the transaction created.
func (b *binder) addOrRebuild(s *syntax.AlterTable, a *AlterTable) error {
	decl := &syntax.CreateTable{Name: s.Name}
	//exhaustive:ignore
	switch s.Action {
	case syntax.AlterAddIndex:
		decl.Indexes = []*syntax.IndexDef{{At: s.ActionAt, Column: s.Column}}
		return b.indexes(a.Def, decl, a.Full)
	case syntax.AlterAddConstraint:
		decl.Constraints = []*syntax.Constraint{s.Constraint}
		if s.Constraint.Kind == syntax.ConstraintUnique {
			return b.uniqueConstraints(a.Def, decl, a.Full)
		}
		return b.checkConstraints(a.Def, decl, a.Full)
	case syntax.AlterRebuildIndex:
		return rebuildIndex(s, a)
	}
	return rebuildConstraint(s, a)
}

// rebuildIndex binds REBUILD INDEX (<column>): the index on the column gets
// the newest version of the encoding of the keys. The table has no entry to
// write again. A column without an index fails with OBJECT_NOT_FOUND.
func rebuildIndex(s *syntax.AlterTable, a *AlterTable) error {
	pos, err := alteredColumn(s, a)
	if err != nil {
		return err
	}
	col := a.Def.Columns[pos]
	i := slices.IndexFunc(a.Def.Indexes, func(ix catalog.Index) bool { return ix.Column == col.ID })
	if i < 0 {
		return notFound("index", s.Name.Name.Name+"."+col.Name)
	}
	a.Def.Indexes[i].KeyVersion = catalog.NewEntryKeyVersion
	return nil
}

// rebuildConstraint binds REBUILD CONSTRAINT <name>: the unique constraint
// gets the newest version of the encoding of the keys. The table has no
// entry to write again. The primary key and a CHECK constraint have no
// entries to build, which fails with INVALID_REQUEST, and a name that no
// constraint has fails with OBJECT_NOT_FOUND.
func rebuildConstraint(s *syntax.AlterTable, a *AlterTable) error {
	name := s.ConstraintName.Name
	i := slices.IndexFunc(a.Def.Uniques, func(u catalog.Unique) bool { return u.Name == name })
	switch {
	case i >= 0:
		a.Def.Uniques[i].KeyVersion = catalog.NewEntryKeyVersion
		return nil
	case a.Def.HasConstraint(name):
		//msgcheck:allow the names of a constraint and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the constraint %s of the table %s is the primary key or a CHECK constraint; REBUILD CONSTRAINT rebuilds the entries of a unique constraint", name, a.Full))
	}
	return notFound("constraint", s.Name.Name.Name+"."+name)
}

// link gives the column col of the table of a, whose type turned into a
// REF, what a link of CREATE TABLE gets, by the rules of links (links.go):
// the column is not generated, not the tenant column, and not an
// AUTO_INCREMENT column; it has no index when it gets its own key, which
// fails with DEPENDENTS_EXIST; it points to a table of its kind of tenant;
// a link that does not allow NULL closes no cycle of such links; the target
// lists the link among the links that point to it, at most maxLinksTo; and
// the column gets its key, at most maxEntrySets with the indexes and the
// unique constraints.
func (b *binder) link(a *AlterTable, col catalog.Column) error {
	t := a.Def
	var what string
	switch {
	case col.Generated != nil:
		what = "a generated column"
	case col.ID == t.TenantColumn:
		what = "the column of TENANT KEY"
	case col.AutoIncrement:
		what = "an AUTO_INCREMENT column"
	}
	if what != "" {
		//msgcheck:allow the message holds the names of a column and a table, which the rule allows; what is a constant
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("SET DATA TYPE gives a REF type to the column %s of the table %s, and it is %s, which does not have one", col.Name, a.Full, what))
	}
	if _, indexed := t.IndexOf(col.ID); indexed && !t.KeyLeads(col.ID) {
		//msgcheck:allow the message and the metadata hold the names of a column and a table, which the rule allows
		return dberr.New(reasons.DependentsExist, fmt.Sprintf("SET DATA TYPE gives a REF type to the column %s of the table %s, which has an index; a REF column has its own key, so drop the index first", col.Name, a.Full),
			dberr.Field(reasons.MetadataObjectType, "index"),
			//msgcheck:allow the name of an object is allowed in an error
			dberr.Field(reasons.MetadataObjectName, access.LinkName(a.Full, col.Name)))
	}
	target := col.Type.Target()
	id := catalog.ObjectID(target.ID)
	if id != t.ID {
		if err := b.checkLinkTenant(t, col, a.Full); err != nil {
			return err
		}
	}
	if !col.Type.Nullable() {
		if err := b.checkNotNullLink(a, col); err != nil {
			return err
		}
	}
	def, err := b.peer(a, id, target.Name)
	if err != nil {
		return err
	}
	def.AddIncomingLink(catalog.IncomingLink{Table: t.ID, Column: col.ID, TableName: a.Full})
	if n := len(def.IncomingLinks); n > maxLinksTo {
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d REF columns that point to it, more than the limit of %d REF columns that point to one table", target.Name, n, maxLinksTo))
	}
	if !t.KeyLeads(col.ID) {
		if err := t.AddRefKey(col.ID); err != nil {
			return err
		}
	}
	return checkEntrySets(t, a.Full)
}

// checkNotNullLink fails with INVALID_REQUEST when col, a link of the table
// of a that does not allow NULL, closes a cycle of such links: when it
// points to its own table, and when its target reaches the table through
// such links (checkLinkCycle). A link that becomes a REF and a REF that
// stops allowing NULL check it.
func (b *binder) checkNotNullLink(a *AlterTable, col catalog.Column) error {
	if catalog.ObjectID(col.Type.Target().ID) == a.Def.ID {
		return selfCycle(col.Name, a.Full)
	}
	return b.checkLinkCycle(a.Def, col, a.Full)
}

// checkLinkCycle fails with INVALID_REQUEST when col, a link of the table t
// to another table that does not allow NULL, closes a cycle of such links:
// its target reaches t through links that do not allow NULL. The first row
// of no table of the cycle could be written. full is the name of t with its
// namespace.
func (b *binder) checkLinkCycle(t *catalog.Table, col catalog.Column, full string) error {
	seen := map[catalog.ObjectID]bool{}
	next := []catalog.ObjectID{catalog.ObjectID(col.Type.Target().ID)}
	for len(next) > 0 {
		id := next[len(next)-1]
		next = next[:len(next)-1]
		if id == t.ID {
			//msgcheck:allow the message holds the names of a column and tables, which the rule allows
			return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s would be a REF that does not allow NULL to the table %s, which reaches the table %s through REF columns that do not allow NULL, so no row of them could be the first; give one of the columns the type Nullable(REF(...))", col.Name, full, col.Type.Target().Name, full))
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		def, err := b.readTable(id)
		if err != nil {
			return err
		}
		for _, c := range def.Columns {
			if c.IsLink() && !c.Type.Nullable() {
				next = append(next, catalog.ObjectID(c.Type.Target().ID))
			}
		}
	}
	return nil
}
