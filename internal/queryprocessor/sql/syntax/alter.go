package syntax

import "github.com/osmiadb/osmia/internal/dberr"

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// AlterAction is the action of an ALTER TABLE: what the statement changes.
type AlterAction uint8

// The actions of ALTER TABLE.
const (
	// AlterAddColumn is ADD COLUMN <column definition>.
	AlterAddColumn AlterAction = iota + 1
	// AlterDropColumn is DROP COLUMN <column>.
	AlterDropColumn
	// AlterRenameTable is RENAME TO <name>.
	AlterRenameTable
	// AlterRenameColumn is RENAME COLUMN <column> TO <name>.
	AlterRenameColumn
	// AlterSetDefault is ALTER COLUMN <column> SET DEFAULT <expression>.
	AlterSetDefault
	// AlterDropDefault is ALTER COLUMN <column> DROP DEFAULT.
	AlterDropDefault
	// AlterSetDataType is ALTER COLUMN <column> SET DATA TYPE <type>.
	AlterSetDataType
	// AlterDropExpression is ALTER COLUMN <column> DROP EXPRESSION.
	AlterDropExpression
	// AlterAddField is ALTER COLUMN <column> ADD FIELD <field> <type>.
	AlterAddField
	// AlterRenameField is ALTER COLUMN <column> RENAME FIELD <field> TO
	// <name>.
	AlterRenameField
	// AlterDropField is ALTER COLUMN <column> DROP FIELD <field>.
	AlterDropField
	// AlterSetColumnTTL is ALTER COLUMN <column> SET TTL (<expression>) SET
	// <expression>.
	AlterSetColumnTTL
	// AlterDropColumnTTL is ALTER COLUMN <column> DROP TTL.
	AlterDropColumnTTL
	// AlterAddIndex is ADD INDEX (<column>).
	AlterAddIndex
	// AlterDropIndex is DROP INDEX (<column>).
	AlterDropIndex
	// AlterRebuildIndex is REBUILD INDEX (<column>).
	AlterRebuildIndex
	// AlterAddConstraint is ADD [CONSTRAINT <name>] UNIQUE (<column>, ...)
	// or ADD [CONSTRAINT <name>] CHECK (<condition>).
	AlterAddConstraint
	// AlterDropConstraint is DROP CONSTRAINT <name>.
	AlterDropConstraint
	// AlterRebuildConstraint is REBUILD CONSTRAINT <name>.
	AlterRebuildConstraint
	// AlterSetTTL is SET TTL (<expression>).
	AlterSetTTL
	// AlterDropTTL is DROP TTL.
	AlterDropTTL
	// AlterAddLink is ADD LINK <name> (<column>, ...) TO <table>.
	AlterAddLink
	// AlterDropLink is DROP LINK <name>.
	AlterDropLink
	// AlterAddOnDelete is ADD ON DELETE [<name>] EMIT INTO <queue_or_stream> ...
	AlterAddOnDelete
	// AlterDropOnDelete is DROP ON DELETE <name>.
	AlterDropOnDelete
)

// alterActionNames holds the words of each action of ALTER TABLE.
var alterActionNames = [...]string{
	AlterAddColumn:         "ADD COLUMN",
	AlterDropColumn:        "DROP COLUMN",
	AlterRenameTable:       "RENAME TO",
	AlterRenameColumn:      "RENAME COLUMN",
	AlterSetDefault:        "ALTER COLUMN ... SET DEFAULT",
	AlterDropDefault:       "ALTER COLUMN ... DROP DEFAULT",
	AlterSetDataType:       "ALTER COLUMN ... SET DATA TYPE",
	AlterDropExpression:    "ALTER COLUMN ... DROP EXPRESSION",
	AlterAddField:          "ALTER COLUMN ... ADD FIELD",
	AlterRenameField:       "ALTER COLUMN ... RENAME FIELD",
	AlterDropField:         "ALTER COLUMN ... DROP FIELD",
	AlterSetColumnTTL:      "ALTER COLUMN ... SET TTL",
	AlterDropColumnTTL:     "ALTER COLUMN ... DROP TTL",
	AlterAddIndex:          "ADD INDEX",
	AlterDropIndex:         "DROP INDEX",
	AlterRebuildIndex:      "REBUILD INDEX",
	AlterAddConstraint:     "ADD CONSTRAINT",
	AlterDropConstraint:    "DROP CONSTRAINT",
	AlterRebuildConstraint: "REBUILD CONSTRAINT",
	AlterSetTTL:            "SET TTL",
	AlterDropTTL:           "DROP TTL",
	AlterAddLink:           "ADD LINK",
	AlterDropLink:          "DROP LINK",
	AlterAddOnDelete:       "ADD ON DELETE",
	AlterDropOnDelete:      "DROP ON DELETE",
}

// String returns the words of the action a, such as "ADD COLUMN" or "ALTER
// COLUMN ... SET DEFAULT".
func (a AlterAction) String() string { return alterActionNames[a] }

// AlterTable is ALTER TABLE <table> <action>.
type AlterTable struct {
	At   int
	Name *ObjectName
	SchemaAlteration
	// Settings holds the written settings of a SET <name> = <expr>, ...
	// clause. A single written ttl setting is also lowered into
	// SchemaAlteration as AlterSetTTL or AlterDropTTL; Walk skips Settings so
	// expressions are visited once.
	Settings     []*Setting
	SettingsForm SettingsForm
}

// SchemaAlteration is the action of ALTER TABLE, ALTER STREAM, and ALTER
// QUEUE on the columns, the constraints, the LINKs, the indexes, the TTLs,
// or the name of the object. The action fills the fields that its comment
// names, and leaves the others nil.
type SchemaAlteration struct {
	// Action is the action, and ActionAt the offset of its first keyword.
	Action   AlterAction
	ActionAt int
	// Column is the column that the action names: of DROP COLUMN, RENAME
	// COLUMN, ALTER COLUMN, and ADD, DROP, and REBUILD INDEX.
	Column *Ident
	// ColumnDef is the definition of ADD COLUMN.
	ColumnDef *ColumnDef
	// Constraint is the constraint of ADD CONSTRAINT, UNIQUE or CHECK, and
	// ConstraintName the name of DROP CONSTRAINT and REBUILD CONSTRAINT.
	Constraint     *Constraint
	ConstraintName *Ident
	// Link is the link of ADD LINK, and LinkName the name of DROP LINK.
	Link     *LinkDef
	LinkName *Ident
	// NewName is the name after TO: of RENAME TO, RENAME COLUMN, and RENAME
	// FIELD.
	NewName *Ident
	// Field is the path of ADD FIELD, RENAME FIELD, and DROP FIELD: the
	// names of the fields from the type of the column, in their order.
	Field []*Ident
	// Type is the type of SET DATA TYPE and ADD FIELD.
	Type *Type
	// Default is the expression of SET DEFAULT, and DefaultText its text in
	// the statement, from the start of its first token to the end of its
	// last token.
	Default     Expr
	DefaultText string
	// TTL is the expression of SET TTL of the table or of a column, and
	// TTLSet the expression after SET of the TTL of a column. TTLText and
	// TTLSetText hold their SQL text (without the outer parentheses of TTL).
	TTL, TTLSet         Expr
	TTLText, TTLSetText string
	// OnDelete is the hook definition of ADD ON DELETE, and OnDeleteName is
	// the hook name of DROP ON DELETE.
	OnDelete     *OnDeleteEmitDef
	OnDeleteName *Ident
}

// Pos returns the offset of ALTER.
func (n *AlterTable) Pos() int { return n.At }

// Kind returns statements.AlterTable.
func (*AlterTable) Kind() statements.Kind { return statements.AlterTable }
func (*AlterTable) syntaxNode()           {}

// alterTable parses ALTER TABLE <name> <action>.
func (p *parser) alterTable() *AlterTable {
	a := &AlterTable{At: p.advance().pos}
	p.expectKeyword("TABLE")
	a.Name = p.objectName("the name of a table")
	if isWord(p.peek(), "SET") && !p.isLegacyAlterSetTTL() {
		a.ActionAt = p.peek().pos
		a.Settings = p.parseSettingsClause()
		a.SettingsForm = SettingsClauseSet
		lowerAlterTableTTL(p, a)
		return a
	}
	p.alterAction(&a.SchemaAlteration, "the name of a table")
	return a
}

// alterAction parses <action> into a. renameWant describes
// the object name expected after RENAME TO.
func (p *parser) alterAction(a *SchemaAlteration, renameWant dberr.ConstMsg) {
	a.ActionAt = p.peek().pos
	switch {
	case p.acceptKeyword("ADD"):
		p.alterAdd(a)
	case p.acceptKeyword("DROP"):
		p.alterDrop(a)
	case p.acceptKeyword("RENAME"):
		if p.acceptKeyword("TO") {
			a.Action, a.NewName = AlterRenameTable, p.ident(renameWant)
			break
		}
		p.expectKeyword("COLUMN")
		a.Action, a.Column = AlterRenameColumn, p.ident("the name of a column")
		p.expectKeyword("TO")
		a.NewName = p.ident("the name of a column")
	case p.acceptKeyword("ALTER"):
		p.expectKeyword("COLUMN")
		a.Column = p.ident("the name of a column")
		p.alterColumn(a)
	case p.acceptKeyword("REBUILD"):
		switch {
		case p.acceptKeyword("INDEX"):
			a.Action, a.Column = AlterRebuildIndex, p.indexColumn()
		case p.acceptKeyword("CONSTRAINT"):
			a.Action, a.ConstraintName = AlterRebuildConstraint, p.ident("the name of a constraint")
		default:
			p.unexpected("INDEX or CONSTRAINT")
		}
	case p.acceptKeyword("SET"):
		parseLegacyAlterSetTTL(p, a)
	default:
		p.unexpected("ADD, DROP, RENAME, ALTER, REBUILD, or SET")
	}
}

// alterAdd parses the action after ADD: COLUMN <column definition>, INDEX
// (<column>), LINK <name> (...) TO <table>, or [CONSTRAINT <name>] UNIQUE
// (...) or CHECK (...).
func (p *parser) alterAdd(a *SchemaAlteration) {
	t := p.peek()
	switch {
	case p.acceptKeyword("COLUMN"):
		a.Action, a.ColumnDef = AlterAddColumn, p.columnDef()
	case isWord(t, "INDEX") && p.peekAt(1).kind == tLParen:
		p.advance()
		a.Action, a.Column = AlterAddIndex, p.indexColumn()
	case isWord(t, "LINK"):
		a.Action, a.Link = AlterAddLink, p.linkDef()
	case p.acceptKeyword("CONSTRAINT"):
		name := p.ident("the name of a constraint")
		a.Action, a.Constraint = AlterAddConstraint, p.addedConstraint(t.pos, name)
	case p.isKeyword("UNIQUE") || p.isKeyword("CHECK"):
		a.Action, a.Constraint = AlterAddConstraint, p.addedConstraint(t.pos, nil)
	case isKeyword(t, "ON") && isWord(p.peekAt(1), "DELETE"):
		parseAlterAddOnDelete(p, a)
	default:
		p.unexpected("COLUMN, INDEX, LINK, CONSTRAINT, UNIQUE, CHECK, or ON DELETE")
	}
}

// addedConstraint parses UNIQUE (...) or CHECK (...), a constraint that
// ALTER TABLE adds. A table keeps its primary key, so ALTER TABLE adds
// none.
func (p *parser) addedConstraint(at int, name *Ident) *Constraint {
	if !p.isKeyword("UNIQUE") && !p.isKeyword("CHECK") {
		p.unexpected("UNIQUE or CHECK")
	}
	return p.constraint(at, name)
}

// alterDrop parses the action after DROP: COLUMN <column>, INDEX
// (<column>), LINK <name>, CONSTRAINT <name>, or TTL.
func (p *parser) alterDrop(a *SchemaAlteration) {
	switch {
	case p.acceptKeyword("COLUMN"):
		a.Action, a.Column = AlterDropColumn, p.ident("the name of a column")
	case p.acceptKeyword("INDEX"):
		a.Action, a.Column = AlterDropIndex, p.indexColumn()
	case p.acceptKeyword("LINK"):
		a.Action, a.LinkName = AlterDropLink, p.ident("the name of a link")
	case p.acceptKeyword("CONSTRAINT"):
		a.Action, a.ConstraintName = AlterDropConstraint, p.ident("the name of a constraint")
	case p.tryLegacyAlterDropTTL(a):
	case p.acceptKeyword("ON"):
		parseAlterDropOnDelete(p, a)
	default:
		p.unexpected("COLUMN, INDEX, LINK, CONSTRAINT, TTL, or ON DELETE")
	}
}

// alterColumn parses the action after ALTER COLUMN <column>.
func (p *parser) alterColumn(a *SchemaAlteration) {
	switch {
	case p.acceptKeyword("SET"):
		switch {
		case p.acceptKeyword("DEFAULT"):
			a.Action = AlterSetDefault
			a.Default, a.DefaultText = p.exprText()
		case p.acceptKeyword("DATA"):
			p.expectKeyword("TYPE")
			a.Action, a.Type = AlterSetDataType, p.typ()
		case p.acceptKeyword("TTL"):
			parseAlterSetColumnTTL(p, a)
		default:
			p.unexpected("DEFAULT, DATA TYPE, or TTL")
		}
	case p.acceptKeyword("DROP"):
		switch {
		case p.acceptKeyword("DEFAULT"):
			a.Action = AlterDropDefault
		case p.acceptKeyword("EXPRESSION"):
			a.Action = AlterDropExpression
		case p.acceptKeyword("FIELD"):
			a.Action, a.Field = AlterDropField, p.fieldPath()
		case p.acceptKeyword("TTL"):
			a.Action = AlterDropColumnTTL
		default:
			p.unexpected("DEFAULT, EXPRESSION, FIELD, or TTL")
		}
	case p.acceptKeyword("ADD"):
		p.expectKeyword("FIELD")
		a.Action, a.Field = AlterAddField, p.fieldPath()
		a.Type = p.typ()
	case p.acceptKeyword("RENAME"):
		p.expectKeyword("FIELD")
		a.Action, a.Field = AlterRenameField, p.fieldPath()
		p.expectKeyword("TO")
		a.NewName = p.ident("the name of a field")
	default:
		p.unexpected("SET, DROP, ADD FIELD, or RENAME FIELD")
	}
}

// indexColumn parses (<column>), the column of a single-column index.
func (p *parser) indexColumn() *Ident {
	p.expect(tLParen)
	col := p.ident("the name of a column")
	p.expect(tRParen)
	return col
}

// fieldPath parses <name>[.<name>...], the path of a field of a Struct.
func (p *parser) fieldPath() []*Ident {
	path := []*Ident{p.ident("the name of a field")}
	for p.peek().kind == tDot {
		p.advance()
		path = append(path, p.ident("the name of a field"))
	}
	return path
}
