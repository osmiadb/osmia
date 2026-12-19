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

// addOrRebuild binds ADD INDEX, ADD CONSTRAINT, ADD LINK, REBUILD INDEX,
// and REBUILD CONSTRAINT on a table that the transaction created, and ADD
// CONSTRAINT ... CHECK and ADD LINK on the events of a Stream or a Queue.
func (b binder) addOrRebuild(s *syntax.SchemaAlteration, a *alteration) error {
	switch {
	case s.Action == syntax.AlterAddLink:
		return b.addTableLink(a.def, s.Link, nil, a.full, map[uint64]int{}, a)
	case s.Action == syntax.AlterAddConstraint && s.Constraint.Kind == syntax.ConstraintCheck:
		return b.checkConstraints(a.def, []*syntax.Constraint{s.Constraint}, a.full)
	}
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	decl := &syntax.CreateTable{Name: a.name}
	switch s.Action {
	case syntax.AlterAddIndex:
		decl.Indexes = []*syntax.IndexDef{{At: s.ActionAt, Column: s.Column}}
		return b.indexes(t, decl, a.full)
	case syntax.AlterAddConstraint:
		decl.Constraints = []*syntax.Constraint{s.Constraint}
		return b.uniqueConstraints(t, decl, a.full)
	case syntax.AlterRebuildIndex:
		return rebuildIndex(s, t, a.full)
	case syntax.AlterRebuildConstraint:
		return rebuildConstraint(s, t, a.full)
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterSetDataType, syntax.AlterDropExpression,
		syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField,
		syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL,
		syntax.AlterDropIndex, syntax.AlterDropConstraint,
		syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterAddLink, syntax.AlterDropLink:
		panic(fmt.Sprintf("bind: unexpected alter action %s in addOrRebuild", s.Action))
	}
	panic(fmt.Sprintf("bind: unknown alter action %d", s.Action))
}

// rebuildIndex binds REBUILD INDEX (<column>) into t, the table full: the
// index on the column gets the newest version of the encoding of the keys.
// The table has no entry to write again. A column without an index fails
// with OBJECT_NOT_FOUND.
func rebuildIndex(s *syntax.SchemaAlteration, t *catalog.Table, full string) error {
	pos, err := columnOf(&t.ColumnSchema, s.Column.Name, full)
	if err != nil {
		return err
	}
	col := t.Columns[pos]
	i := slices.IndexFunc(t.Indexes, func(ix catalog.Index) bool { return ix.Column == col.ID })
	if i < 0 {
		return notFound(catalog.ObjectIndex, full+"."+col.Name)
	}
	t.Indexes[i].KeyVersion = catalog.NewEntryKeyVersion
	return nil
}

// rebuildConstraint binds REBUILD CONSTRAINT <name> into t, the table
// full: the unique constraint gets the newest version of the encoding of the
// keys. The table has no entry to write again. The primary key and a CHECK
// constraint have no entries to build, which fails with INVALID_REQUEST,
// and a name that no constraint has fails with OBJECT_NOT_FOUND.
func rebuildConstraint(s *syntax.SchemaAlteration, t *catalog.Table, full string) error {
	name := s.ConstraintName.Name
	i := slices.IndexFunc(t.Uniques, func(u catalog.Unique) bool { return u.Name == name })
	switch {
	case i >= 0:
		t.Uniques[i].KeyVersion = catalog.NewEntryKeyVersion
		return nil
	case t.HasConstraint(name):
		//msgcheck:allow the names of a constraint and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the constraint %s of the table %s is the primary key or a CHECK constraint; REBUILD CONSTRAINT rebuilds the entries of a unique constraint", name, full))
	}
	return notFound(catalog.ObjectConstraint, full+"."+name)
}
