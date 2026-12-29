package syntax

import "github.com/osmiadb/osmia/internal/gen/defs/statements"

// Node is a node of the syntax tree.
type Node interface {
	// Pos returns the byte offset in the statement where the node begins,
	// counted from 0.
	Pos() int
	syntaxNode()
}

// Ident is a name: an unquoted identifier, or a name in double quotes. The
// parser keeps the case of a name; only keywords do not depend on case.
type Ident struct {
	At     int
	Name   string
	Quoted bool
}

// Pos returns the offset of the name.
func (n *Ident) Pos() int { return n.At }

// IdentName returns the name as the statement writes it.
// An error or a log line names the identifier with it.
func (n *Ident) IdentName() string { return n.Name }

// ObjectName is the name of an object, with an optional namespace.
type ObjectName struct {
	// Schema is nil when the statement does not name the namespace.
	Schema *Ident
	Name   *Ident
}

// UnqualifiedObjectName returns an ObjectName with no namespace and the given
// name. It panics when name is nil.
func UnqualifiedObjectName(name *Ident) *ObjectName {
	if name == nil {
		panic("syntax: UnqualifiedObjectName called with nil name") // caller precondition: name must be non-nil
	}
	return &ObjectName{Name: name}
}

// QualifiedObjectName returns an ObjectName with the given namespace schema
// and name. It panics when schema or name is nil.
func QualifiedObjectName(schema, name *Ident) *ObjectName {
	if schema == nil || name == nil {
		panic("syntax: QualifiedObjectName called with nil schema or name") // caller precondition: schema and name must be non-nil
	}
	return &ObjectName{Schema: schema, Name: name}
}

// Pos returns the offset of the name.
func (n *ObjectName) Pos() int {
	if n.Schema != nil {
		return n.Schema.At
	}
	return n.Name.At
}

// IdentName returns the name, qualified by Schema when present.
// An error or a log line names the object with it.
func (n *ObjectName) IdentName() string {
	if n.Schema != nil {
		return n.Schema.Name + "." + n.Name.Name
	}
	return n.Name.Name
}

// Expr is an expression.
type Expr interface {
	Node
	expr()
}

// LiteralKind is the kind of a literal.
type LiteralKind uint8

// The kinds of literals.
const (
	// LiteralInt is digits with no fraction and no exponent.
	LiteralInt LiteralKind = iota + 1
	// LiteralDecimal is digits with a fraction and no exponent.
	LiteralDecimal
	// LiteralFloat is digits with an exponent.
	LiteralFloat
	// LiteralString is text in single quotes.
	LiteralString
	// LiteralBytes is X'...'.
	LiteralBytes
	// LiteralBool is TRUE or FALSE.
	LiteralBool
	// LiteralNull is NULL.
	LiteralNull
	// LiteralInterval is a duration literal such as 30s or 1h30m.
	LiteralInterval
	// LiteralSize is a binary size literal such as 64KiB or 1.5GiB.
	LiteralSize
)

// LiteralText holds the unvalidated text of a SQL literal or typed literal.
// It has no String or LogValue method so literal data cannot be formatted
// directly into an error or log line.
type LiteralText struct {
	s string
}

// NewLiteralText wraps s as a LiteralText.
func NewLiteralText(s string) LiteralText { return LiteralText{s: s} }

// Raw returns the literal text.
func (t LiteralText) Raw() string { return t.s }

// Len returns the number of bytes in t.
func (t LiteralText) Len() int { return len(t.s) }

// IsEmpty reports whether t holds the empty text.
func (t LiteralText) IsEmpty() bool { return t.s == "" }

// Literal is a constant that the statement writes.
type Literal struct {
	At   int
	Kind LiteralKind
	// Text is the text of a number, interval, or size literal as the statement
	// writes it, the value of a string, the hexadecimal digits of bytes, "TRUE"
	// or "FALSE" for a boolean, and empty for NULL. The parser checks neither
	// the range of a number, interval, or size nor the digits of bytes.
	Text LiteralText
}

// TypedLiteral is a string literal after the name of a type, such as
// DATE '2026-01-15'. The parser does not check the text.
type TypedLiteral struct {
	At   int
	Type TypeKind
	Text LiteralText
}

// Param is one occurrence of a parameter, written '$<name>'.
type Param struct {
	At int
	// Index is the position of the occurrence among the occurrences of the
	// statement, counted from 0.
	Index int
	// Name is the name of the parameter after '$'.
	Name string
}

// IdentName returns the name of the parameter after '$'.
// An error or a log line names the parameter with it.
func (p *Param) IdentName() string { return p.Name }

// ColumnRef refers to a column, or to a field of a column: names joined by
// '.', such as a, t.a, ns.t.a, or t.a.b. Parts has one or more names. The
// parser does not decide which names name the table, which the column, and
// which the fields: that depends on the names of the table and its columns.
type ColumnRef struct {
	Parts []*Ident
	// Depth is the level of nesting at the reference, without the items of
	// the FROM of the queries around it: a name can follow links, and each
	// link counts as a level there.
	Depth int
}

// UnaryOp is an operator with one operand.
type UnaryOp uint8

// The operators with one operand.
const (
	OpNeg UnaryOp = iota + 1
	OpNot
)

// Unary applies an operator with one operand.
type Unary struct {
	At int
	Op UnaryOp
	X  Expr
}

// BinaryOp is an operator with two operands.
type BinaryOp uint8

// The operators with two operands.
const (
	OpAdd BinaryOp = iota + 1
	OpSub
	OpMul
	OpDiv
	OpMod
	OpEq
	OpNe
	OpLt
	OpLe
	OpGt
	OpGe
	// OpDistinct is IS DISTINCT FROM.
	OpDistinct
	// OpNotDistinct is IS NOT DISTINCT FROM.
	OpNotDistinct
	// OpJSON is '->'.
	OpJSON
	// OpJSONText is '->>'.
	OpJSONText
	// OpIndex is x[i], an element of an array, or x[k], the value of a key
	// of a map.
	OpIndex
	// OpField is x.name, a field of a struct.
	OpField
	// OpProject is x.(<item>, ...), a multi-field projection of a link or a
	// struct.
	OpProject
)

// Binary applies a comparison or IS [NOT] DISTINCT FROM. These operators do
// not associate. At is the offset of the operator.
type Binary struct {
	At   int
	Op   BinaryOp
	L, R Expr
}

// ChainOp is an operator that the parser keeps as one node for a chain of
// operands: a AND b AND c is one node with three operands.
type ChainOp uint8

// The operators of chains.
const (
	OpAnd ChainOp = iota + 1
	OpOr
	OpConcat
)

// Chain applies one operator to two or more operands, from left to right.
type Chain struct {
	Op    ChainOp
	Terms []Expr
}

// Fold applies left-associative operators of one level from left to right:
// it starts from First, and applies each step to the value so far. The
// levels are '+' and '-'; '*', '/', and '%'; and '[]', '.name', '.(...)',
// '->', and '->>'. The parser keeps a chain of one level as one node, so
// that a long chain does not build a deep tree: a + b - c is one Fold with
// the steps + b and - c, and x[1].a->'k' is one Fold with the steps [1], .a,
// and ->'k'.
type Fold struct {
	First Expr
	Steps []Step
	// Depth is the level of nesting at the chain, without the items of the
	// FROM of the queries around it, as in ColumnRef.
	Depth int
}

// Step is one operator of a Fold and its right operand. At is the offset of
// the operator. For OpIndex, At is the offset of '[', and Y is the
// subscript. For OpField, At is the offset of '.', Name is the name of the
// field, and Y is nil. For OpProject, At is the offset of '.', Project has
// the projected items, and Y and Name are nil.
type Step struct {
	At      int
	Op      BinaryOp
	Y       Expr
	Name    *Ident
	Project []*ProjectItem
}

// ProjectItem is one item of x.(<item>, ...): a relative path Parts of one
// or more names from x, an optional nested projection Items after the path,
// and an optional alias with AS.
type ProjectItem struct {
	Parts []*Ident
	Items []*ProjectItem
	Alias *Ident
}

// IsNull is X IS [NOT] NULL. At is the offset of IS.
type IsNull struct {
	At  int
	X   Expr
	Not bool
}

// Between is X [NOT] BETWEEN Low AND High. At is the offset of BETWEEN, or
// of NOT before it.
type Between struct {
	At        int
	X         Expr
	Not       bool
	Low, High Expr
}

// In is X [NOT] IN (...). It has either a list or a subquery. At is the
// offset of IN, or of NOT before it.
type In struct {
	At    int
	X     Expr
	Not   bool
	List  []Expr
	Query *Query
}

// Tuple is (<expression>, <expression>, ...), two or more expressions in
// parentheses. At is the offset of '('. The parser reads a tuple wherever an
// expression in parentheses can be; the binder takes it only on the left of
// [NOT] IN and as an element of the list of such an IN.
type Tuple struct {
	At    int
	Elems []Expr
}

// Like is X [NOT] LIKE Pattern [ESCAPE Escape]. At is the offset of LIKE, or
// of NOT before it.
type Like struct {
	At      int
	X       Expr
	Not     bool
	Pattern Expr
	// Escape is nil when the expression has no ESCAPE.
	Escape Expr
}

// Case is CASE [Operand] WHEN ... THEN ... [ELSE Else] END.
type Case struct {
	At int
	// Operand is nil in the form CASE WHEN <condition>.
	Operand Expr
	Whens   []*When
	// Else is nil when the expression has no ELSE.
	Else Expr
}

// When is one branch of a CASE.
type When struct {
	Cond, Then Expr
}

// Cast is CAST(X AS Type).
type Cast struct {
	At   int
	X    Expr
	Type *Type
}

// Call calls a function. The parser does not check the name.
type Call struct {
	Name *Ident
	// Star says that the argument is '*', as in count(*).
	Star bool
	// Distinct says that the arguments follow DISTINCT, as in
	// count(DISTINCT x).
	Distinct bool
	Args     []Expr
	// Filter is the condition of FILTER (WHERE <condition>), or nil.
	Filter Expr
}

// Optional is OPTIONAL (<condition>) in a top-level WHERE or HAVING clause.
type Optional struct {
	At   int
	Cond Expr
}

// Exists is EXISTS (subquery).
type Exists struct {
	At    int
	Query *Query
}

// Subquery is a query in parentheses that gives one value.
type Subquery struct {
	At    int
	Query *Query
}

// ArrayLit is ARRAY[...].
type ArrayLit struct {
	At    int
	Elems []Expr
}

// ArrayQuery is ARRAY(<query>), the array of the rows of a query.
type ArrayQuery struct {
	At    int
	Query *Query
}

// StructLit is STRUCT(<expression> [AS <name>], ...). It has at least one
// field. Either every field has a name, or none has.
type StructLit struct {
	At     int
	Fields []*StructField
}

// StructField is one field of a STRUCT(...): its expression, and its name.
// Name is nil when the literal writes no names.
type StructField struct {
	X    Expr
	Name *Ident
}

// MapLit is MAP[<key> => <value>, ...], which can be empty. Keys[i] has the
// value Values[i].
type MapLit struct {
	At           int
	Keys, Values []Expr
}

// Pos returns the offset of the literal.
func (n *Literal) Pos() int { return n.At }

// Pos returns the offset of the name of the type.
func (n *TypedLiteral) Pos() int { return n.At }

// Pos returns the offset of '?'.
func (n *Param) Pos() int { return n.At }

// Pos returns the offset of the first name.
func (n *ColumnRef) Pos() int { return n.Parts[0].At }

// Pos returns the offset of the operator.
func (n *Unary) Pos() int { return n.At }

// Pos returns the offset of the left operand.
func (n *Binary) Pos() int { return n.L.Pos() }

// Pos returns the offset of the first operand.
func (n *Chain) Pos() int { return n.Terms[0].Pos() }

// Pos returns the offset of the first operand.
func (n *Fold) Pos() int { return n.First.Pos() }

// Pos returns the offset of the operand.
func (n *IsNull) Pos() int { return n.X.Pos() }

// Pos returns the offset of the operand.
func (n *Between) Pos() int { return n.X.Pos() }

// Pos returns the offset of the operand.
func (n *In) Pos() int { return n.X.Pos() }

// Pos returns the offset of the operand.
func (n *Like) Pos() int { return n.X.Pos() }

// Pos returns the offset of '('.
func (n *Tuple) Pos() int { return n.At }

// Pos returns the offset of CASE.
func (n *Case) Pos() int { return n.At }

// Pos returns the offset of CAST.
func (n *Cast) Pos() int { return n.At }

// Pos returns the offset of the name of the function.
func (n *Call) Pos() int { return n.Name.At }

// Pos returns the offset of OPTIONAL.
func (n *Optional) Pos() int { return n.At }

// Pos returns the offset of EXISTS.
func (n *Exists) Pos() int { return n.At }

// Pos returns the offset of '('.
func (n *Subquery) Pos() int { return n.At }

// Pos returns the offset of ARRAY.
func (n *ArrayLit) Pos() int { return n.At }

// Pos returns the offset of ARRAY.
func (n *ArrayQuery) Pos() int { return n.At }

// Pos returns the offset of STRUCT.
func (n *StructLit) Pos() int { return n.At }

// Pos returns the offset of MAP.
func (n *MapLit) Pos() int { return n.At }

func (*Literal) expr()      {}
func (*TypedLiteral) expr() {}
func (*Param) expr()        {}
func (*ColumnRef) expr()    {}
func (*Unary) expr()        {}
func (*Binary) expr()       {}
func (*Chain) expr()        {}
func (*Fold) expr()         {}
func (*IsNull) expr()       {}
func (*Between) expr()      {}
func (*In) expr()           {}
func (*Like) expr()         {}
func (*Tuple) expr()        {}
func (*Case) expr()         {}
func (*Cast) expr()         {}
func (*Call) expr()         {}
func (*Optional) expr()     {}
func (*Exists) expr()       {}
func (*Subquery) expr()     {}
func (*ArrayLit) expr()     {}
func (*ArrayQuery) expr()   {}
func (*StructLit) expr()    {}
func (*MapLit) expr()       {}

// TypeKind is the kind of a type.
type TypeKind uint8

// The kinds of types.
const (
	TypeBool TypeKind = iota + 1
	TypeInt64
	TypeUint64
	TypeDecimal
	TypeFloat64
	TypeString
	TypeBytes
	TypeUUID
	TypeTimestamp
	TypeDate
	TypeInterval
	TypeJSON
	TypeArray
	TypeNullable
	TypeStruct
	TypeMap
	TypeNamed
)

// typeNames are the names of the types, in upper case. The name of a type
// does not depend on case.
var typeNames = map[string]TypeKind{
	"BOOL":      TypeBool,
	"INT64":     TypeInt64,
	"UINT64":    TypeUint64,
	"DECIMAL":   TypeDecimal,
	"FLOAT64":   TypeFloat64,
	"STRING":    TypeString,
	"BYTES":     TypeBytes,
	"UUID":      TypeUUID,
	"TIMESTAMP": TypeTimestamp,
	"DATE":      TypeDate,
	"INTERVAL":  TypeInterval,
	"JSON":      TypeJSON,
	"ARRAY":     TypeArray,
	"NULLABLE":  TypeNullable,
	"STRUCT":    TypeStruct,
	"MAP":       TypeMap,
}

// Type is a type that a statement writes. The parser checks the grammar of
// the names and the arguments of the types, and not which type can hold
// which: bind checks the rules of the types.
type Type struct {
	At   int
	Kind TypeKind
	// Precision and Scale are the integer arguments of DECIMAL(p, s). The
	// parser does not check their range; a number that overflows int
	// saturates to math.MaxInt.
	Precision, Scale int
	// Elem is the type in Array(T) and Nullable(T), and the type of the
	// values V in Map(K, V). Key is the type of the keys K.
	Elem, Key *Type
	// Fields are the fields of Struct(<name> T, ...), in their order. A
	// Struct has at least one.
	Fields []*TypeField
	// Name is the name of a named type, [<namespace>.]<name>.
	Name *ObjectName
}

// TypeField is a field of a Struct type: its name and its type.
type TypeField struct {
	Name *Ident
	Type *Type
}

// Pos returns the offset of the name of the type.
func (n *Type) Pos() int { return n.At }

// Statement is a statement.
type Statement interface {
	Node
	// Kind returns the kind of the statement.
	Kind() statements.Kind
}

// Query is a query: SELECT, with an optional WITH, UNION, ORDER BY, and
// LIMIT. It is the statement SELECT, and also the query in a subquery, in
// WITH, and in INSERT ... SELECT.
type Query struct {
	At              int
	CrossTenant     bool
	ExcludingFenced bool
	With            []*CTE
	// Selects has the SELECT parts in order. Unions has one item for each
	// SELECT after the first: Unions[i] joins Selects[i+1] to the result
	// before it.
	Selects     []*Select
	Unions      []Union
	OrderBy     []*OrderItem
	OrderSwitch *OrderSwitch
	// Limit is nil when the query has no LIMIT.
	Limit Expr
}

// Union says how UNION joins two parts of a query.
type Union struct {
	At int
	// All says UNION ALL.
	All bool
}

// CTE is one query of WITH.
type CTE struct {
	Name  *Ident
	Query *Query
}

// Select is one SELECT ... FROM ... WHERE ... GROUP BY ... HAVING part of a
// query.
type Select struct {
	At       int
	Distinct bool
	Items    []*SelectItem
	// From is nil when the SELECT has no FROM.
	From *From
	// Where, Fill, and Having are nil when the SELECT does not have them.
	Where   Expr
	GroupBy []Expr
	Fill    *Fill
	Having  Expr
}

// Fill is the FILL FROM ... TO ... STEP ... [TIME ZONE ...] clause after
// GROUP BY.
type Fill struct {
	At       int
	From     Expr
	To       Expr
	Step     Expr
	TimeZone Expr
}

// SelectItem is one item of the list of a SELECT or of RETURNING. It is
// '*', <table>.*, or an expression with an optional name.
type SelectItem struct {
	At int
	// Star says '*' alone. Table is set with Star for <table>.*.
	Star  bool
	Table *ObjectName
	Expr  Expr
	// Alias is nil when the item has no AS.
	Alias *Ident
}

// From is what a SELECT reads: one item, and after a comma an optional
// unnest(...) whose argument reads the row of the first item. The second
// item gives each row of the first item with each element of its Array.
type From struct {
	First TableRef
	// Unnest is the item unnest(...) after the comma, or nil.
	Unnest *TableFunc
}

// Items returns the number of the items of f.
func (f *From) Items() int {
	if f.Unnest != nil {
		return 2
	}
	return 1
}

// TableRef is a table that a statement reads: a table by its name, or a
// function that returns a table.
type TableRef interface {
	Node
	tableRef()
}

// TableName is a table, a stream, or a query of WITH by its name.
type TableName struct {
	Name *ObjectName
	// Alias is nil when the statement does not give one with AS.
	Alias *Ident
}

// TableFunc is a function in FROM, such as unnest(arr).
type TableFunc struct {
	Name    *Ident
	Args    []Expr
	Alias   *Ident
	Columns []*TableFuncColumn
}

// TableFuncColumn is one column in AS <alias>(<name> [<type>], ...) of
// unnest in FROM. Type is nil when the statement omits the type.
type TableFuncColumn struct {
	Name *Ident
	Type *Type
}

// Pos returns the offset of the name.
func (n *TableName) Pos() int { return n.Name.Pos() }

// Pos returns the offset of the name of the function.
func (n *TableFunc) Pos() int { return n.Name.At }

func (*TableName) tableRef() {}
func (*TableFunc) tableRef() {}

// OrderSwitch is ORDER BY SWITCH $<param> [DEFAULT '<label>'] WHEN '<label>'
// THEN <order_item>, ... END.
type OrderSwitch struct {
	At       int
	Param    *Param
	Default  *Literal
	Branches []*OrderWhen
}

// OrderWhen is one WHEN '<label>' THEN <order_item>, ... branch of ORDER BY
// SWITCH.
type OrderWhen struct {
	At      int
	Label   *Literal
	OrderBy []*OrderItem
}

// OrderItem is one item of ORDER BY.
type OrderItem struct {
	Expr Expr
	Desc bool
	// Nulls is where the item puts NULL: NullsFirst or NullsLast, or 0 when
	// the statement writes no NULLS.
	Nulls Nulls
}

// Nulls is NULLS FIRST or NULLS LAST of an item of ORDER BY.
type Nulls uint8

// The places of NULL in an order.
const (
	NullsFirst Nulls = iota + 1
	NullsLast
)

// Insert is INSERT, into a table or into dead_letters(<target>).
type Insert struct {
	At int
	// The statement has either Table or DeadLetters.
	Table *ObjectName
	// DeadLetters is the argument of dead_letters(<target>).
	DeadLetters Expr
	// Columns are the columns that the statement writes. The list is not
	// empty.
	Columns []*Ident
	// The statement has either Values or Query.
	Values         [][]Expr
	Query          *Query
	OnConflict     *OnConflict
	OnRowErrorSkip bool
	// Returning is nil when the statement has no RETURNING.
	Returning []*SelectItem
}

// OnConflict is the ON CONFLICT part of INSERT.
type OnConflict struct {
	At int
	// Columns is nil when the statement gives no columns.
	Columns []*Ident
	// DoNothing says DO NOTHING. Otherwise the statement says DO UPDATE SET.
	DoNothing bool
	Set       []*Assignment
	Where     Expr
}

// Assignment is [OPTIONAL] <column> = <expression> in SET.
type Assignment struct {
	At       int
	Optional bool
	Column   *Ident
	Value    Expr
}

// Update is UPDATE.
type Update struct {
	At    int
	Table *ObjectName
	// Alias is the name that AS gives the table, or nil.
	Alias *Ident
	Set   []*Assignment
	Where Expr
	// OrderBy holds the items of ORDER BY, and OrderSwitch is ORDER BY
	// SWITCH, which the binder rejects. Both are nil without ORDER BY.
	// Limit is LIMIT, or nil.
	OrderBy     []*OrderItem
	OrderSwitch *OrderSwitch
	Limit       Expr
	Returning   []*SelectItem
}

// Delete is DELETE, from a table or from dead_letters(<target>).
type Delete struct {
	At int
	// The statement has either Table or DeadLetters.
	Table *ObjectName
	// DeadLetters is the argument of dead_letters().
	DeadLetters Expr
	// Alias is the name that AS gives the table or dead_letters(), or nil.
	Alias *Ident
	Where Expr
	// OrderBy holds the items of ORDER BY, and OrderSwitch is ORDER BY
	// SWITCH, which the binder rejects. Both are nil without ORDER BY, and
	// a delete from dead_letters() has neither. Limit is LIMIT, or nil.
	OrderBy     []*OrderItem
	OrderSwitch *OrderSwitch
	Limit       Expr
	Returning   []*SelectItem
}

// CreateTable is CREATE TABLE.
type CreateTable struct {
	At          int
	IfNotExists bool
	Name        *ObjectName
	SchemaElements
	// Scope is the scope clause after the closing parenthesis, ScopeAt is
	// its offset, and TenantKey is the column of TENANT KEY (<column>), or
	// nil when Scope is not ScopeTenant.
	Scope     ObjectScope
	ScopeAt   int
	TenantKey *Ident
	// Settings holds the written settings of a trailing SET clause. A written
	// ttl setting is also lowered into InTupleTTLs; Walk skips Settings so
	// expressions are visited once.
	Settings     []*Setting
	SettingsForm SettingsForm
}

// TTLClause holds a table-level TTL (<expression>) clause and its raw SQL
// text inside the parentheses.
type TTLClause struct {
	Expr Expr
	Text string
}

// SchemaElements are the elements in the parentheses of CREATE TABLE,
// CREATE STREAM, and CREATE QUEUE, each kind in the order of the statement.
type SchemaElements struct {
	Columns     []*ColumnDef
	Constraints []*Constraint
	Indexes     []*IndexDef
	Links       []*LinkDef
	// InTupleTTLs holds the TTL (<expression>) elements, in their order.
	InTupleTTLs []TTLClause
	// OnDeleteEmits holds the ON DELETE EMIT INTO elements, in declaration order.
	OnDeleteEmits []*OnDeleteEmitDef
}

// ObjectScope is the scope clause that follows the elements of CREATE
// TABLE or CREATE STREAM.
type ObjectScope uint8

// The scope clauses.
const (
	// ScopeDefault is no scope clause.
	ScopeDefault ObjectScope = iota
	// ScopeTenant is TENANT KEY (<column>).
	ScopeTenant
	// ScopeShared is SHARED.
	ScopeShared
)

// LinkDef defines a link: LINK <name> (<column>, ...) TO <table>
// [(<column>, ...)] [ENFORCED]. TargetColumns are the columns of the target
// in the list after it, or nil when the statement has no list.
type LinkDef struct {
	At            int
	Name          *Ident
	Columns       []*Ident
	Target        *ObjectName
	TargetColumns []*Ident
	Enforced      bool
}

// IndexDef defines a single-column inline index inside CREATE TABLE:
// INDEX (<column>).
type IndexDef struct {
	At     int
	Column *Ident
}

// ColumnDef defines a column. It has at most one of Default,
// AutoIncrement, and Generated.
type ColumnDef struct {
	Name          *Ident
	Type          *Type
	Default       Expr
	AutoIncrement bool
	// Generated is the expression of AS (...) STORED.
	Generated Expr
	// DefaultText and GeneratedText are the texts of Default and of
	// Generated in the statement, from the start of their first token to
	// the end of their last token.
	DefaultText, GeneratedText string
	// TTL and TTLSet are the expressions of TTL (<expression>) SET
	// <expression> of the column, and nil when the column has none. TTLText
	// and TTLSetText hold their SQL text (without the outer parentheses of
	// TTL). TTLAt is the offset of the word TTL.
	TTL, TTLSet         Expr
	TTLText, TTLSetText string
	TTLAt               int
}

// ConstraintKind is the kind of a constraint.
type ConstraintKind uint8

// The kinds of constraints.
const (
	ConstraintPrimaryKey ConstraintKind = iota + 1
	ConstraintUnique
	ConstraintCheck
)

// Constraint defines a constraint of a table.
type Constraint struct {
	At int
	// Name is nil when the statement has no CONSTRAINT <name>.
	Name *Ident
	Kind ConstraintKind
	// Columns has the columns of a primary key or of a unique constraint.
	Columns []*Ident
	// Check is the condition of a CHECK constraint, and CheckText its text
	// in the statement, from the start of its first token to the end of its
	// last token.
	Check     Expr
	CheckText string
}

// DropTable is DROP TABLE.
type DropTable struct {
	At       int
	IfExists bool
	Name     *ObjectName
	Cascade  bool
}

// CreateType is CREATE [TENANT] TYPE.
type CreateType struct {
	At          int
	Tenant      bool
	IfNotExists bool
	Name        *ObjectName
	Base        *Type
}

// DropType is DROP TYPE.
type DropType struct {
	At       int
	IfExists bool
	Name     *ObjectName
	Cascade  bool
}

// TruncateTable is TRUNCATE TABLE.
type TruncateTable struct {
	At    int
	Table *ObjectName
}

// PurgeTenant is PURGE TENANT [FORCE].
type PurgeTenant struct {
	At    int
	Force bool
}

// FenceTenant is FENCE TENANT [REPLACE <expr> | FORCE]. Replace is the
// fence ID that REPLACE compares, or nil without REPLACE. The tenant of the
// request is the tenant that the statement fences, so the statement names
// none.
type FenceTenant struct {
	At      int
	Replace Expr
	Force   bool
}

// UnfenceTenant is UNFENCE TENANT [FORCE].
type UnfenceTenant struct {
	At    int
	Force bool
}

// SetAutoIncrement is SET AUTO_INCREMENT ON <table> (<column>) = <expr>.
type SetAutoIncrement struct {
	At     int
	Table  *ObjectName
	Column *Ident
	Value  Expr
}

// Explain is EXPLAIN <statement>.
type Explain struct {
	At        int
	Statement Statement
}

// StartJob is START JOB [CROSS TENANT] <statement>: the registration of a
// job that runs the statement in the background. Statement is an
// *AlterTable, which has no CROSS TENANT, or an *Update, a *Delete from a
// table, or an *Insert into a table.
type StartJob struct {
	At          int
	CrossTenant bool
	Statement   Statement
}

// Unparsed is a statement that the parser recognizes by its first keywords
// and does not parse further. Its kind is never one of the kinds that the
// parser parses.
type Unparsed struct {
	At   int
	kind statements.Kind
}

// Pos returns the offset of the query.
func (n *Query) Pos() int { return n.At }

// Pos returns the offset of INSERT.
func (n *Insert) Pos() int { return n.At }

// Pos returns the offset of UPDATE.
func (n *Update) Pos() int { return n.At }

// Pos returns the offset of DELETE.
func (n *Delete) Pos() int { return n.At }

// Pos returns the offset of CREATE.
func (n *CreateTable) Pos() int { return n.At }

// Pos returns the offset of DROP.
func (n *DropTable) Pos() int { return n.At }

// Pos returns the offset of CREATE.
func (n *CreateType) Pos() int { return n.At }

// Pos returns the offset of DROP.
func (n *DropType) Pos() int { return n.At }

// Pos returns the offset of TRUNCATE.
func (n *TruncateTable) Pos() int { return n.At }

// Pos returns the offset of PURGE.
func (n *PurgeTenant) Pos() int { return n.At }

// Pos returns the offset of FENCE.
func (n *FenceTenant) Pos() int { return n.At }

// Pos returns the offset of UNFENCE.
func (n *UnfenceTenant) Pos() int { return n.At }

// Pos returns the offset of SET.
func (n *SetAutoIncrement) Pos() int { return n.At }

// Pos returns the offset of EXPLAIN.
func (n *Explain) Pos() int { return n.At }

// Pos returns the offset of START.
func (n *StartJob) Pos() int { return n.At }

// Pos returns the offset of the first keyword.
func (n *Unparsed) Pos() int { return n.At }

// CountAxes reports whether stmt produces matched_count and changed_count in
// its StepResult. A table INSERT produces matched_count only with ON CONFLICT
// ... DO UPDATE; INSERT INTO dead_letters() never produces matched_count.
func CountAxes(stmt Statement) (matched, changed bool) {
	if stmt == nil {
		return false, false
	}
	k := stmt.Kind()
	matched, changed = k.HasMatchedCount(), k.HasChangedCount()
	if ins, ok := stmt.(*Insert); ok && ins.Table != nil {
		matched = ins.OnConflict != nil && !ins.OnConflict.DoNothing
	}
	return matched, changed
}

// Kind returns statements.Select.
func (*Query) Kind() statements.Kind { return statements.Select }

// Kind returns statements.Insert, or statements.InsertIntoDeadLetters for an
// insert into dead_letters().
func (n *Insert) Kind() statements.Kind {
	if n.DeadLetters != nil {
		return statements.InsertIntoDeadLetters
	}
	return statements.Insert
}

// Kind returns statements.Update.
func (*Update) Kind() statements.Kind { return statements.Update }

// Kind returns statements.Delete, or statements.DeleteFromDeadLetters for a delete from
// dead_letters().
func (n *Delete) Kind() statements.Kind {
	if n.DeadLetters != nil {
		return statements.DeleteFromDeadLetters
	}
	return statements.Delete
}

// Kind returns statements.CreateTable.
func (*CreateTable) Kind() statements.Kind { return statements.CreateTable }

// Kind returns statements.DropTable.
func (*DropTable) Kind() statements.Kind { return statements.DropTable }

// Kind returns statements.CreateType.
func (*CreateType) Kind() statements.Kind { return statements.CreateType }

// Kind returns statements.DropType.
func (*DropType) Kind() statements.Kind { return statements.DropType }

// Kind returns statements.TruncateTable.
func (*TruncateTable) Kind() statements.Kind { return statements.TruncateTable }

// Kind returns statements.PurgeTenant.
func (*PurgeTenant) Kind() statements.Kind { return statements.PurgeTenant }

// Kind returns statements.FenceTenant.
func (*FenceTenant) Kind() statements.Kind { return statements.FenceTenant }

// Kind returns statements.UnfenceTenant.
func (*UnfenceTenant) Kind() statements.Kind { return statements.UnfenceTenant }

// Kind returns statements.SetAutoIncrement.
func (*SetAutoIncrement) Kind() statements.Kind { return statements.SetAutoIncrement }

// Kind returns statements.Explain.
func (*Explain) Kind() statements.Kind { return statements.Explain }

// Kind returns statements.StartJob.
func (*StartJob) Kind() statements.Kind { return statements.StartJob }

func (*Ident) syntaxNode()            {}
func (*ObjectName) syntaxNode()       {}
func (*Type) syntaxNode()             {}
func (*Literal) syntaxNode()          {}
func (*TypedLiteral) syntaxNode()     {}
func (*Param) syntaxNode()            {}
func (*ColumnRef) syntaxNode()        {}
func (*Unary) syntaxNode()            {}
func (*Binary) syntaxNode()           {}
func (*Chain) syntaxNode()            {}
func (*Fold) syntaxNode()             {}
func (*IsNull) syntaxNode()           {}
func (*Between) syntaxNode()          {}
func (*In) syntaxNode()               {}
func (*Like) syntaxNode()             {}
func (*Tuple) syntaxNode()            {}
func (*Case) syntaxNode()             {}
func (*Cast) syntaxNode()             {}
func (*Call) syntaxNode()             {}
func (*Optional) syntaxNode()         {}
func (*Exists) syntaxNode()           {}
func (*Subquery) syntaxNode()         {}
func (*ArrayLit) syntaxNode()         {}
func (*ArrayQuery) syntaxNode()       {}
func (*StructLit) syntaxNode()        {}
func (*MapLit) syntaxNode()           {}
func (*TableName) syntaxNode()        {}
func (*TableFunc) syntaxNode()        {}
func (*Query) syntaxNode()            {}
func (*Insert) syntaxNode()           {}
func (*Update) syntaxNode()           {}
func (*Delete) syntaxNode()           {}
func (*CreateTable) syntaxNode()      {}
func (*DropTable) syntaxNode()        {}
func (*CreateType) syntaxNode()       {}
func (*DropType) syntaxNode()         {}
func (*TruncateTable) syntaxNode()    {}
func (*PurgeTenant) syntaxNode()      {}
func (*FenceTenant) syntaxNode()      {}
func (*UnfenceTenant) syntaxNode()    {}
func (*SetAutoIncrement) syntaxNode() {}
func (*Explain) syntaxNode()          {}
func (*StartJob) syntaxNode()         {}
func (*Unparsed) syntaxNode()         {}

// Kind returns the kind that the first keywords name.
func (n *Unparsed) Kind() statements.Kind { return n.kind }
