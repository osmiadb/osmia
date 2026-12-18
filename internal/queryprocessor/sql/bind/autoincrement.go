package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
func (b binder) autoIncrementColumns(t *catalog.Table, s *syntax.CreateTable, full string) error {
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
		//msgcheck:allow the message holds the names of a column, a table, and a type, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the AUTO_INCREMENT column %s of the table %s has the type %s; an AUTO_INCREMENT column has the type INT64 or UINT64", col.Name, full, col.Type))
	case col.Type.Nullable():
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the AUTO_INCREMENT column %s of the table %s allows NULL; an AUTO_INCREMENT column does not allow NULL", col.Name, full))
	case col.ID == t.TenantColumn:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of TENANT KEY of the table %s is an AUTO_INCREMENT column; the column of TENANT KEY holds the tenant ID of the row, and is not an AUTO_INCREMENT column", col.Name, full))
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
// INSERT that writes the columns at the positions targets.
func insertAutoColumns(t Table, targets []int) []AutoColumn {
	var out []AutoColumn
	for pos, col := range t.Def.Columns {
		if col.AutoIncrement {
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

// lastInsert is the column that a call of last_insert_value() names: a
// column of a table, by their IDs, with their names for the errors.
type lastInsert struct {
	table  catalog.ObjectID
	column catalog.ColumnID
	// name is the name of the table, with its namespace.
	name string
	typ  types.Type
}

// insertedColumn returns the column that the argument e of a call of
// last_insert_value() names: <table>.<column>, or <namespace>.<table>.<column>.
// It reads the catalog through Uses: the call reads the rows that the
// transaction added, and no definition decides a conflict. It fails with
// INVALID_REQUEST when e is no such name, and with OBJECT_NOT_FOUND when the
// table or the column does not exist.
func (b binder) insertedColumn(e syntax.Expr) (*lastInsert, error) {
	ref, ok := e.(*syntax.ColumnRef)
	if !ok || len(ref.Parts) < 2 || len(ref.Parts) > 3 {
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the argument of last_insert_value at the offset %d is no column written as <table>.<column>; the function takes the name of a column of a table", e.Pos()))
	}
	parts := ref.Parts
	name := &syntax.ObjectName{Name: parts[len(parts)-2]}
	if len(parts) == 3 {
		name.Schema = parts[0]
	}
	t, schema, err := table(name, b.catalog.Uses)
	if err != nil {
		return nil, err
	}
	full := schema + "." + name.Name.Name
	across, err := b.checkTableAccess(t, full)
	if err != nil {
		return nil, err
	}
	b.readsAcross(across)
	column := parts[len(parts)-1].Name
	pos, ok := t.ColumnIndexByName(column)
	if !ok {
		return nil, notFound(catalog.ObjectColumn, full+"."+column)
	}
	col := t.Columns[pos]
	return &lastInsert{table: t.ID, column: col.ID, name: full, typ: col.Type}, nil
}

// LastInsertValue is the kernel of last_insert_value(<table>.<column>): the
// value of the column in the last row that the transaction added to the
// table, up to the evaluation. It fails with INVALID_REQUEST when the
// transaction added no row to the table before the evaluation.
func (scalars) LastInsertValue(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		target, at := c.inserted, c.at
		return newExpr(c.typ, func(_ []types.Value, env *Env) (types.Value, error) {
			if env.Inserts != nil {
				if def, values, ok := env.Inserts.LastInserted(target.table); ok {
					if pos, ok := def.ColumnIndex(target.column); ok {
						return values[pos], nil
					}
				}
			}
			//msgcheck:allow the message holds the name of a table and an offset, which the rule allows
			return types.Value{}, dberr.New(reasons.InvalidRequest, fmt.Sprintf("last_insert_value at the offset %d has no row: the transaction added no row to the table %s before the call", at, target.name))
		}), nil
	}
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

func (*SetAutoIncrement) bound() {}

// bindSetAutoIncrement binds SET AUTO_INCREMENT ON <table> (<column>) =
// <expr>. The request reaches the table as a statement that writes it does:
// a request with a tenant raises the counter of its tenant in a TENANT KEY
// table of its tenant type, and a request without a tenant the counter of a
// GLOBAL or SHARED table. The column is an AUTO_INCREMENT column, and the
// expression has its type, as a value that an INSERT writes to the column
// does: a literal and a bare parameter take the type of the column, also a
// nominal type, and an expression of another type fails with TYPE_MISMATCH.
func (b binder) bindSetAutoIncrement(s *syntax.SetAutoIncrement) (Statement, error) {
	if err := b.checkTableWriteTarget(s.Table); err != nil {
		return nil, err
	}
	t, err := b.useTable(s.Table)
	if err != nil {
		return nil, err
	}
	pos, ok := t.Def.ColumnIndexByName(s.Column.Name)
	if !ok {
		return nil, notFound(catalog.ObjectColumn, t.Name+"."+s.Column.Name)
	}
	col := t.Def.Columns[pos]
	if !col.AutoIncrement {
		//msgcheck:allow the names of a column and a table are allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of the table %s is not an AUTO_INCREMENT column, so it has no counter that SET AUTO_INCREMENT raises", col.Name, t.Name))
	}
	value, err := b.assigned(s.Value, col, &scope{})
	if err != nil {
		return nil, err
	}
	return &SetAutoIncrement{Table: t, Pos: pos, Value: value}, nil
}
