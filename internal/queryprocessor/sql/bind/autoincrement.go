package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// autoIncrementColumns marks the AUTO_INCREMENT columns of the statement s
// in t, a step of CREATE TABLE. An AUTO_INCREMENT column has the type INT64
// or UINT64 and does not allow NULL, so each number of its counter is a
// value of the column. It is not the tenant column: an INSERT fills the
// tenant column with the tenant ID of the transaction, and the counter of a
// table with a tenant column is a counter of each tenant.
func autoIncrementColumns(t *catalog.Table, s *syntax.CreateTable, full string) error {
	for i, c := range s.Columns {
		if !c.AutoIncrement {
			continue
		}
		if err := autoIncrementColumn(&t.ColumnSchema, i, full); err != nil {
			return err
		}
	}
	return nil
}

// autoIncrementColumn makes the column at the position pos of t, the
// columns of the table full, whose name has its namespace, an AUTO_INCREMENT
// column, by the rules of autoIncrementColumns.
func autoIncrementColumn(t *catalog.ColumnSchema, pos int, full string) error {
	col := t.Columns[pos]
	switch k := col.Type.ValueType().Kind(); {
	case k != types.Int64 && k != types.Uint64:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the AUTO_INCREMENT column %s of the table %s has the type %s; an AUTO_INCREMENT column has the type INT64 or UINT64", dberr.IdentOf(col), qualifiedIdent(full), dberr.IdentOf(col.Type)))
	case col.Type.Nullable():
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the AUTO_INCREMENT column %s of the table %s allows NULL; an AUTO_INCREMENT column does not allow NULL", dberr.IdentOf(col), qualifiedIdent(full)))
	case col.ID == t.TenantColumn:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of TENANT KEY of the table %s is an AUTO_INCREMENT column; the column of TENANT KEY holds the tenant ID of the row, and is not an AUTO_INCREMENT column", dberr.IdentOf(col), qualifiedIdent(full)))
	}
	t.Columns[pos].AutoIncrement = true
	return nil
}

// AutoColumn is an AUTO_INCREMENT column of the table of a statement that
// writes rows.
type AutoColumn struct {
	// Pos is the position of the column in the columns of the table.
	Pos int
	// Written is true when the statement writes the column. The value that
	// it writes then raises the counter of the column. Otherwise the column
	// takes the next number of the counter.
	Written bool
}

// insertAutoColumns returns the AUTO_INCREMENT columns of the table t of an
// INSERT that writes the columns at the positions targets, excluding
// StageDeleteOnly columns.
func insertAutoColumns(t Table, targets []int) []AutoColumn {
	var out []AutoColumn
	for pos, col := range t.Def.Columns {
		if col.AutoIncrement && col.Stage != catalog.StageDeleteOnly {
			out = append(out, AutoColumn{Pos: pos, Written: slices.Contains(targets, pos)})
		}
	}
	return out
}

// setAutoColumns returns the AUTO_INCREMENT columns of the table t that SET
// writes at the positions targets. The value that SET writes raises the
// counter of the column, as the value that an INSERT writes does, so that
// a later number of the counter is not a value that SET wrote.
func setAutoColumns(t Table, targets []int) []AutoColumn {
	var out []AutoColumn
	for _, pos := range targets {
		if t.Def.Columns[pos].AutoIncrement {
			out = append(out, AutoColumn{Pos: pos, Written: true})
		}
	}
	return out
}

// SetAutoIncrement is a SET AUTO_INCREMENT: it raises the counter of the
// AUTO_INCREMENT column at the position Pos of Table, of the tenant of the
// request, to the value of Value at the commit. Value has the type of the
// column.
type SetAutoIncrement struct {
	Nested
	Table Table
	Pos   int
	Value *Expr
}

func (*SetAutoIncrement) bound()                       {}
func (s *SetAutoIncrement) accept(v statementVisitors) { v.dml.setAutoIncrement(s) }

// bindSetAutoIncrement binds SET AUTO_INCREMENT ON <table> (<column>) =
// <expr>. The request reaches the table as a statement that writes it does:
// a request with a tenant raises the counter of its tenant in a TENANT KEY
// table of its tenant type, and a request without a tenant the counter of a
// GLOBAL or SHARED table. The column is an AUTO_INCREMENT column, and the
// expression has its type, as a value that an INSERT writes to the column
// does: a literal and a bare parameter take the type of the column, also a
// nominal type, and an expression of another type fails with TYPE_MISMATCH.
func (b dmlBinder) bindSetAutoIncrement(s *syntax.SetAutoIncrement) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	t, err := stmtBinder(b).useTable(s.Table)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordTablePriv(authz.PrivInsert, t.Schema, t.Object); err != nil {
		return nil, err
	}
	pos, ok := t.Def.ColumnIndexByName(s.Column.Name)
	if !ok || t.Def.Columns[pos].Stage != catalog.StagePublic {
		return nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(t.NameIdent, dberr.IdentOf(s.Column)))
	}
	col := t.Def.Columns[pos]
	if !col.AutoIncrement {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of the table %s is not an AUTO_INCREMENT column, so it has no counter that SET AUTO_INCREMENT raises", dberr.IdentOf(col), qualifiedIdent(t.Name)))
	}
	value, err := exprBinder(b).assigned(s.Value, col, &scope{})
	if err != nil {
		return nil, err
	}
	return &SetAutoIncrement{Table: t, Pos: int(pos), Value: value}, nil
}
