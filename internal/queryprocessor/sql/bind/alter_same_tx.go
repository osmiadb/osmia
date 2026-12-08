package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
	case syntax.AlterAddLink:
		return b.addTableLink(a.Def, s.Link, nil, s.Name.Name.Name, a.Full, map[uint64]int{}, a)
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
