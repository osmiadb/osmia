package bind

import (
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

// addIndex binds ADD INDEX (<column>) on a table that the transaction created.
func (b alterBinder) addIndex(s *syntax.SchemaAlteration, a *alteration) error {
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	decl := &syntax.CreateTable{Name: a.name, Indexes: []*syntax.IndexDef{{At: s.ActionAt, Column: s.Column}}}
	return indexes(t, decl, a.full)
}

// addTableConstraint binds ADD CONSTRAINT ... CHECK or UNIQUE on a table that
// the transaction created.
func (b alterBinder) addTableConstraint(s *syntax.SchemaAlteration, a *alteration) error {
	if s.Constraint.Kind == syntax.ConstraintCheck {
		if err := ddlBinder(b).checkConstraints(a.def, []*syntax.Constraint{s.Constraint}, a.full); err != nil {
			return err
		}
		t, err := alteredTable(a)
		if err != nil {
			return err
		}
		return checkTTLForAddedCheck(b, t, t.Checks[len(t.Checks)-1], a.full)
	}
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	decl := &syntax.CreateTable{Name: a.name, Constraints: []*syntax.Constraint{s.Constraint}}
	if err := uniqueConstraints(t, decl, a.full); err != nil {
		return err
	}
	added := t.Uniques[len(t.Uniques)-1]
	return checkTTLForColumns(b, t, added.Columns, a.full, "ADD UNIQUE")
}

// rebuildIndex binds REBUILD INDEX (<column>) into the table of a: the
// index on the column gets the newest version of the encoding of the keys.
// The table has no entry to write again. A column without an index fails
// with OBJECT_NOT_FOUND.
func rebuildIndex(s *syntax.SchemaAlteration, a *alteration) error {
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	full := a.full
	pos, err := columnOf(&t.ColumnSchema, s.Column, full)
	if err != nil {
		return err
	}
	col := t.Columns[pos]
	i := slices.IndexFunc(t.Indexes, func(ix catalog.Index) bool { return ix.Stage == catalog.StagePublic && ix.Column == col.ID })
	if i < 0 {
		return notFoundIdent(catalog.ObjectIndex, dberr.Qualified(qualifiedIdent(full), dberr.IdentOf(col)))
	}
	t.Indexes[i].KeyVersion = catalog.NewEntryKeyVersion
	return nil
}

// rebuildConstraint binds REBUILD CONSTRAINT <name> into the table of a: the
// unique constraint gets the newest version of the encoding of the keys. The
// table has no entry to write again. The primary key and a CHECK constraint
// have no entries to build, which fails with INVALID_REQUEST, and a name that
// no constraint has fails with OBJECT_NOT_FOUND.
func rebuildConstraint(s *syntax.SchemaAlteration, a *alteration) error {
	t, err := alteredTable(a)
	if err != nil {
		return err
	}
	full := a.full
	name := s.ConstraintName.Name
	i := slices.IndexFunc(t.Uniques, func(u catalog.Unique) bool { return u.Stage == catalog.StagePublic && u.Name == name })
	switch {
	case i >= 0:
		t.Uniques[i].KeyVersion = catalog.NewEntryKeyVersion
		return nil
	case t.HasConstraint(name):
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the constraint %s of the table %s is the primary key or a CHECK constraint; REBUILD CONSTRAINT rebuilds the entries of a unique constraint", dberr.IdentOf(s.ConstraintName), qualifiedIdent(full)))
	}
	return notFoundIdent(catalog.ObjectConstraint, dberr.Qualified(qualifiedIdent(full), dberr.IdentOf(s.ConstraintName)))
}
