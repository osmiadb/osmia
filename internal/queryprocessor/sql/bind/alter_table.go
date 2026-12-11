package bind

import (
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// AlterTable is an ALTER TABLE of a table that exists: the definition of
// the table before and after the statement, and the definitions of the
// other tables that the statement changes with it.
type AlterTable struct {
	// Full is the name of the table with its namespace.
	Full string
	// Old is the definition of the table before the statement, and Def the
	// definition after it, with the same object ID.
	Old, Def *catalog.Table
	// Peers are the definitions of the other tables that the statement
	// changes, such as the target of a link that the statement removes.
	Peers []access.Definition
	// Origin is the DEFAULT of the column that ADD COLUMN adds, when the
	// rows that are there take it: the statement evaluates it once, at the
	// transaction time, into the OriginDefault of the column in Def. It is
	// nil for another action.
	Origin *ColumnExpr
	// Rename is the name that RENAME TO gives the table, or nil for another
	// action.
	Rename *Rename
	// CheckLinks is true when SET DATA TYPE switched a column between a nominal
	// type and its base scalar type, deferring LINK-to-PK exact type validation
	// to the end of the DDL ExecuteTx.
	CheckLinks bool
}

// Rename is a new name of a table in its namespace.
type Rename struct {
	Namespace catalog.ObjectID
	From, To  string
}

func (*AlterTable) bound() {}

// bindAlterTable binds ALTER TABLE <table> <action> [IN BACKGROUND]. It
// reads the names of the namespace and of the table, and the definition of
// the table, through Reads, so the transaction reads the definition that it
// changes, and conflicts with another change of it. An Append-Only table
// first passes the rules of the actions that an Append-Only table takes, in
// alter_ttl.go. An action whose class the action alone decides passes the
// rules of IN BACKGROUND in alter_class.go, and the binder of each other
// action checks them with the class that it finds. Then the action binds by
// its family into a copy of the definition: the columns, their names, their
// defaults, and the drops of indexes and constraints in alter_columns.go,
// the TTLs in alter_ttl.go, and the types, the fields, and the indexes and
// constraints that a statement adds or rebuilds in alter_types.go.
func (b *binder) bindAlterTable(s *syntax.AlterTable) (Statement, error) {
	if s.Trail {
		return nil, notBuilt("this server does not build ALTER TRAIL")
	}
	if s.Action == syntax.AlterSetSettings {
		return nil, notBuilt("this server does not build ALTER TABLE ... SET (...)")
	}
	if s.Action == syntax.AlterAddLink && s.Link != nil && s.Link.Enforced {
		return nil, notBuilt("this server does not build ENFORCED links")
	}
	t, nsName, err := table(s.Name, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	a := &AlterTable{Full: nsName + "." + s.Name.Name.Name, Old: t, Def: t.Clone()}
	if t.AppendOnly {
		if err := b.appendOnlyAction(s, a); err != nil {
			return nil, err
		}
	}
	if class, fixed := actionClass(s.Action); fixed {
		if err := b.checkAlterClass(s, a, class); err != nil {
			return nil, err
		}
	}
	//exhaustive:ignore
	switch s.Action {
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterDropIndex, syntax.AlterDropConstraint, syntax.AlterDropLink:
		err = b.alterColumns(s, a)
	case syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL:
		err = b.alterTTL(s, a)
	default:
		err = b.alterTypes(s, a)
	}
	if err != nil {
		return nil, err
	}
	return a, nil
}

// unbuiltAction returns the UNIMPLEMENTED error of the action of s, which
// this server does not run.
func unbuiltAction(s *syntax.AlterTable) error {
	return notBuilt("this server does not run ALTER TABLE ... " + s.Action.String())
}

// ColumnDefault returns the value of the DEFAULT of the column col of the
// table t, as an INSERT with the transaction time now writes it, or NULL when
// col has no DEFAULT. ids gives the values of uuidv7() and uuidv4(). The
// commit of a transaction whose catalog changed after its snapshot gives a
// column that the change added this value in a row that the transaction
// inserted. CREATE TABLE and ALTER TABLE checked the DEFAULT, so a DEFAULT
// that does not bind is a defect, which fails with INTERNAL.
func ColumnDefault(t *catalog.Table, col catalog.Column, now time.Time, ids IDs) (types.Value, error) {
	if col.Default == nil {
		return types.Null(), nil
	}
	b := &binder{}
	x, err := b.keptExpr(Table{Table: access.Table{Def: t}}, col, col.Default, b.columnDefault)
	if err != nil {
		return types.Value{}, err
	}
	return x.Eval(nil, &Env{Now: now.Truncate(time.Microsecond), IDs: ids})
}
