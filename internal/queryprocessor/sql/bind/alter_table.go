package bind

import (
	"time"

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
	Peers []catalog.TableDefinition
	// Events are the definitions of the Streams and the Queues that the
	// statement changes, such as those whose links point to a table that
	// RENAME TO renames.
	Events []catalog.Definition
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

// alteration is the state of an ALTER TABLE, an ALTER STREAM, or an ALTER
// QUEUE while its action binds: the definition of the object before and
// after the statement, and what the statement changes with it.
type alteration struct {
	// name is the name of the object in the statement, and full its name
	// with its namespace.
	name *syntax.ObjectName
	full string
	// kind is the kind of the object: KindTable, KindStream, or KindQueue.
	kind catalog.ObjectKind
	// old is the definition of the object before the statement, and def the
	// definition after it, with the same object ID. object is the
	// definition of the whole object that def is a part of.
	old, def schemaDef
	object   catalog.Descriptor
	// peers are the definitions of the other tables that the statement
	// changes, such as the target of a link that the statement removes, and
	// events the definitions of the Streams and the Queues that it changes,
	// such as those whose links point to a table that RENAME TO renames.
	peers  []catalog.TableDefinition
	events []catalog.Definition
	// origin, rename, and checkLinks are as the fields of AlterTable say.
	origin     *ColumnExpr
	rename     *Rename
	checkLinks bool
}

// objectType returns the type of the object of a, as the metadata of an
// error names it, such as "TABLE", and word its kind in the words of a
// message, such as "table".
func (a *alteration) objectType() (objectType, word string) {
	return a.kind.ObjectType(), a.kind.String()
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
// changes, and conflicts with another change of it. An action whose class the action alone decides passes the
// rules of IN BACKGROUND in alter_class.go, and the binder of each other
// action checks them with the class that it finds. Then the action binds by
// its family into a copy of the definition: the columns, their names, their
// defaults, and the drops of indexes and constraints in alter_columns.go,
// and the types, the fields, and the indexes and
// constraints that a statement adds or rebuilds in alter_types.go.
func (b binder) bindAlterTable(s *syntax.AlterTable) (Statement, error) {
	t, nsName, err := table(s.Name, b.catalog.Reads)
	if err != nil {
		return nil, err
	}
	def := t.Clone()
	a := &alteration{name: s.Name, full: nsName + "." + s.Name.Name.Name, kind: catalog.KindTable, old: tableDef{t}, def: tableDef{def}, object: def}
	act := &s.SchemaAlteration
	if class, fixed := actionClass(act); fixed {
		if err := b.checkAlterClass(act, a, class); err != nil {
			return nil, err
		}
	}
	switch s.Action {
	case syntax.AlterAddColumn, syntax.AlterDropColumn, syntax.AlterRenameTable, syntax.AlterRenameColumn,
		syntax.AlterSetDefault, syntax.AlterDropDefault, syntax.AlterDropIndex, syntax.AlterDropConstraint, syntax.AlterDropLink:
		err = b.alterColumns(act, a)
	case syntax.AlterSetTTL, syntax.AlterDropTTL, syntax.AlterSetColumnTTL, syntax.AlterDropColumnTTL:
		err = unbuiltAction(act)
	case syntax.AlterSetDataType, syntax.AlterDropExpression,
		syntax.AlterAddField, syntax.AlterRenameField, syntax.AlterDropField,
		syntax.AlterAddIndex, syntax.AlterRebuildIndex,
		syntax.AlterAddConstraint, syntax.AlterRebuildConstraint, syntax.AlterAddLink:
		err = b.alterTypes(act, a)
	}
	if err != nil {
		return nil, err
	}
	return &AlterTable{Full: a.full, Old: t, Def: def, Peers: a.peers, Events: a.events, Origin: a.origin, Rename: a.rename, CheckLinks: a.checkLinks}, nil
}

// unbuiltAction returns the UNIMPLEMENTED error of the action of s, which
// this server does not run: the TTL of the table and of its columns.
func unbuiltAction(s *syntax.SchemaAlteration) error {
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
	b := newBinder(bindConfig{}, 0)
	x, err := b.keptExpr(writeRow{def: tableDef{t}}, col, col.Default, b.columnDefault)
	if err != nil {
		return types.Value{}, err
	}
	return x.Eval(nil, &Env{Now: now.Truncate(time.Microsecond), IDs: ids})
}
