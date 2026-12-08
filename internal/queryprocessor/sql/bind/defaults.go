package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The definition of a table keeps expressions: the DEFAULT of a column, the
// expression of a generated column, and the condition of a CHECK
// constraint. It keeps their text. Each statement that writes the table
// binds the text again, so the text must give the same expression at each
// bind, whatever the statement: a kept expression reads no parameter, runs
// no subquery, and calls no function whose value depends on the data. It
// reads at most the row that the statement writes, by the names of the
// columns alone. Its rule says which columns of the row it reads, and
// whether it calls only the functions whose values depend on their
// arguments alone.

// exprRule is the rule of an expression that the definition of a table
// keeps. While the binder checks such an expression, each column,
// parameter, call, and subquery of the expression asks the rule.
type exprRule struct {
	// what names the expression in an error, such as "the DEFAULT of the
	// column status".
	what string
	// table is the table of the expression. The expression reads a row of
	// the table, in the scope that rowScope gives.
	table *catalog.Table
	// refuse returns why the expression does not read the column c, such as
	// "a DEFAULT reads no column", or "" when it reads c. A nil refuse
	// refuses no column.
	refuse func(c catalog.Column) string
	// deterministic is true when the expression calls only the functions
	// whose values depend on their arguments alone. Else it can also call
	// the functions whose values depend on the transaction or change at
	// each call.
	deterministic bool
	// names, when it is not nil, receives each name of the expression that
	// names a table or a column, with what it names, as the binder resolves
	// it. A statement that changes a name finds the names to change in the
	// text with it.
	names func(n *syntax.Ident, use nameUse)
	// reads, when it is not nil, receives the position of each column of
	// the row that the expression reads.
	reads *ColumnSet
}

// kept checks an expression of the definition of the table of the rule r,
// by r: check checks the expression in the scope of a row of the table,
// whose name without its namespace is name.
func (b *binder) kept(r *exprRule, name string, check func(sc *scope) (*Expr, error)) (*Expr, error) {
	b.rule = r
	defer func() { b.rule = nil }()
	return check(rowScope(r.table, name, r.reads))
}

// rowScope returns the scope of an expression that reads a row of the table
// t, whose name without its namespace is name: the columns of t, by their
// names alone, at the slots of their positions. No name in front of a
// column names the row, so the text of a kept expression does not depend on
// the name of its table. reads, when it is not nil, receives the position
// of each column that the expressions of the scope read, as the reads of a
// table that a statement reads do.
func rowScope(t *catalog.Table, name string, reads *ColumnSet) *scope {
	r := &relation{
		name:    name,
		columns: make([]Column, len(t.Columns)),
		reads:   reads,
		table:   t,
		object:  name,
	}
	for i, c := range t.Columns {
		r.columns[i] = Column{Name: c.Name, Type: c.Type}
	}
	if len(t.Links) > 0 {
		r.links = make(map[string]*catalog.Link, len(t.Links))
		for i := range t.Links {
			r.links[t.Links[i].Name] = &t.Links[i]
		}
	}
	s := newScope(nil)
	s.put(r)
	return s
}

// column fails with INVALID_REQUEST when the expression of r does not read
// the column that x reads, at the offset at. x is a column of the row of
// rowScope, so its slot is the position of the column.
func (r *exprRule) column(x *Expr, at int) error {
	if r == nil || r.refuse == nil {
		return nil
	}
	c := r.table.Columns[x.Slot]
	if why := r.refuse(c); why != "" {
		//msgcheck:allow the message holds the names of columns, an offset, and a constant rule, which the rule allows
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s reads the column %s at the offset %d; %s", r.what, c.Name, at, why))
	}
	return nil
}

// param fails with INVALID_REQUEST for a parameter of the expression of r at
// the offset at: the expression outlives the statement that gives the value
// of the parameter.
func (r *exprRule) param(at int) error {
	if r == nil {
		return nil
	}
	//msgcheck:allow the message holds the name of a column and an offset, which the rule allows
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s has a parameter at the offset %d; the table keeps the expression, which has no parameter", r.what, at))
}

// subquery fails with INVALID_REQUEST for a subquery of the expression of r
// at the offset at.
func (r *exprRule) subquery(at int) error {
	if r == nil {
		return nil
	}
	//msgcheck:allow the message holds the name of a column and an offset, which the rule allows
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s has a subquery at the offset %d; the table keeps the expression, which runs no subquery", r.what, at))
}

// path fails with INVALID_REQUEST for a step of a path of the expression of
// r at the offset at, which reads another row.
func (r *exprRule) path(at int) error {
	if r == nil {
		return nil
	}
	//msgcheck:allow the message holds the name of a column and an offset, which the rule allows
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s follows a link at the offset %d; the table keeps the expression, which reads no row but the row that a statement writes", r.what, at))
}

// call fails with INVALID_REQUEST when the expression of r does not call the
// function f, which it calls at the offset at: a function whose value
// depends on the data, and for a deterministic r, every function whose
// value depends on more than its arguments.
func (r *exprRule) call(f functions.Function, at int) error {
	if r == nil {
		return nil
	}
	var why string
	switch d := f.Dependence(); {
	case d == functions.DependenceArguments:
		return nil
	case d == functions.DependenceData:
		why = "depends on the data; the table keeps the expression, which reads no data but the row that a statement writes"
	case !r.deterministic:
		return nil
	case d == functions.DependenceCall:
		why = "changes at each call; the expression calls only functions whose values depend on their arguments alone"
	default:
		why = "depends on the transaction; the expression calls only functions whose values depend on their arguments alone"
	}
	//msgcheck:allow the message holds the names of a column and a function, an offset, and a constant rule, which the rule allows
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("%s calls the function %s at the offset %d, whose value %s", r.what, f.Name(), at, why))
}

// defaultRule returns the rule of the DEFAULT of the column col of t: it
// reads no column, and calls the functions whose values depend on the
// transaction or change at each call, such as now() and uuidv7().
func defaultRule(t *catalog.Table, col catalog.Column) *exprRule {
	return &exprRule{
		what:   "the DEFAULT of the column " + col.Name,
		table:  t,
		refuse: func(catalog.Column) string { return "a DEFAULT reads no column" },
	}
}

// generatedRule returns the rule of the expression of the generated column
// col of t: it reads the columns of the row that are not generated, and
// calls only the functions whose values depend on their arguments alone, so
// that the value that a write stores is the value of the expression for the
// row.
func generatedRule(t *catalog.Table, col catalog.Column) *exprRule {
	return &exprRule{
		what:  "the generated column " + col.Name,
		table: t,
		refuse: func(c catalog.Column) string {
			if c.Generated != nil {
				return "a generated column reads no generated column"
			}
			return ""
		},
		deterministic: true,
	}
}

// ColumnExpr is the expression of the value of a column that a write of a
// row computes: the DEFAULT of a column that an INSERT does not name, or
// the expression of a generated column.
type ColumnExpr struct {
	// Pos is the position of the column in the columns of the table.
	Pos int
	// Value is the expression. It reads the row that the statement writes,
	// with the values of every column that is not generated, as the
	// expression of a generated column does, or no column, as a DEFAULT
	// does.
	Value *Expr
}

// columnExpressions checks the DEFAULT and the AS (...) STORED of the
// columns of the statement s, a step of CREATE TABLE, and keeps their texts
// in t. A generated column is in no primary key and is no tenant column.
// Each DEFAULT passes checkedDefault.
func (b *binder) columnExpressions(t *catalog.Table, s *syntax.CreateTable, full string) error {
	for i, c := range s.Columns {
		if c.Default != nil {
			t.Columns[i].Default = &catalog.Expression{SQL: c.DefaultText}
		}
		if c.Generated != nil {
			t.Columns[i].Generated = &catalog.Expression{SQL: c.GeneratedText}
		}
	}
	short := s.Name.Name.Name
	for i, c := range s.Columns {
		col := t.Columns[i]
		var err error
		switch {
		case c.Default != nil:
			_, err = b.checkedDefault(t, short, full, col, c.Default)
		case c.Generated != nil:
			if err = generatedKey(t, col, full); err == nil {
				_, err = b.generatedValue(t, short, col, c.Generated)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// generatedKey fails with INVALID_REQUEST when the generated column col of
// t, whose name with its namespace is full, is in the primary key or is the
// tenant column: the key of a row decides its place, and a write computes
// the value of a generated column.
func generatedKey(t *catalog.Table, col catalog.Column, full string) error {
	switch {
	case slices.Contains(t.PrimaryKey.Columns, col.ID):
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the primary key of the table %s has the generated column %s; a column of a primary key is not a generated column", full, col.Name))
	case col.ID == t.TenantColumn:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of TENANT KEY of the table %s is a generated column; the column of TENANT KEY is not a generated column", col.Name, full))
	}
	return nil
}

// checkedDefault checks the DEFAULT e of the column col of the table t,
// whose names without and with its namespace are short and full, as
// columnDefault does, and returns it. A DEFAULT of a column that does not
// allow NULL is not NULL alone, which would fail each INSERT that uses it.
func (b *binder) checkedDefault(t *catalog.Table, short, full string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	x, err := b.columnDefault(t, short, col, e)
	if err != nil {
		return nil, err
	}
	if isNull(x.typ) && !col.Type.Nullable() {
		//msgcheck:allow the names of a column and a table are allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the DEFAULT of the column %s of the table %s is NULL, and the column does not allow NULL", col.Name, full))
	}
	return x, nil
}

// columnDefault checks the DEFAULT e of the column col of the table t,
// whose name without its namespace is name, and returns it.
func (b *binder) columnDefault(t *catalog.Table, name string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	return b.kept(defaultRule(t, col), name, func(sc *scope) (*Expr, error) { return b.assigned(e, col, sc) })
}

// generatedValue checks the expression e of the generated column col of the
// table t, whose name without its namespace is name, and returns it.
func (b *binder) generatedValue(t *catalog.Table, name string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	return b.generatedReading(t, name, col, e, nil)
}

// generatedReading checks the expression e as generatedValue does, and adds
// the position of each column that e reads to reads, when reads is not nil.
func (b *binder) generatedReading(t *catalog.Table, name string, col catalog.Column, e syntax.Expr, reads *ColumnSet) (*Expr, error) {
	r := generatedRule(t, col)
	r.reads = reads
	return b.kept(r, name, func(sc *scope) (*Expr, error) { return b.assigned(e, col, sc) })
}

// insertDefaults returns the DEFAULT of each column of the table t that an
// INSERT does not write: whose position is not in targets.
func (b *binder) insertDefaults(t Table, targets []int) ([]ColumnExpr, error) {
	var out []ColumnExpr
	for pos, col := range t.Def.Columns {
		if col.Default == nil || slices.Contains(targets, pos) {
			continue
		}
		x, err := b.keptExpr(t, col, col.Default, b.columnDefault)
		if err != nil {
			return nil, err
		}
		out = append(out, ColumnExpr{Pos: pos, Value: x})
	}
	return out, nil
}

// generatedColumns returns the expression of each generated column of the
// table t, which a write of a row of t computes from the row. The statement
// reads the columns that the expressions read, so they count in the reads
// of t, as the columns that its CHECK conditions read do.
func (b *binder) generatedColumns(t Table) ([]ColumnExpr, error) {
	var out []ColumnExpr
	for pos, col := range t.Def.Columns {
		if col.Generated == nil {
			continue
		}
		x, err := b.keptExpr(t, col, col.Generated, func(def *catalog.Table, name string, col catalog.Column, e syntax.Expr) (*Expr, error) {
			return b.generatedReading(def, name, col, e, t.Reads)
		})
		if err != nil {
			return nil, err
		}
		out = append(out, ColumnExpr{Pos: pos, Value: x})
	}
	return out, nil
}

// keptExpr binds the text of the expression x that the definition of the
// table t keeps for the column col, with check. CREATE TABLE checked the
// expression, so a text that does not parse or bind is a defect, which
// fails with INTERNAL.
func (b *binder) keptExpr(t Table, col catalog.Column, x *catalog.Expression, check func(*catalog.Table, string, catalog.Column, syntax.Expr) (*Expr, error)) (*Expr, error) {
	e, perr := syntax.ParseExpression(x.SQL)
	if perr != nil {
		return nil, dberr.Internal(fmt.Errorf("the table %d keeps an expression of the column %q that does not parse: %w", t.Def.ID, col.Name, perr))
	}
	out, err := check(t.Def, t.Object, col, e)
	if err != nil {
		return nil, dberr.Internal(fmt.Errorf("the table %d keeps an expression of the column %q that does not bind: %w", t.Def.ID, col.Name, err))
	}
	return out, nil
}

// writesGenerated returns the INVALID_REQUEST error of a statement that
// writes the generated column column of the table table.
func writesGenerated(table Table, column string) error {
	//msgcheck:allow the names of a column and a table are allowed in an error
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement writes the generated column %s of the table %s; the DB computes the value of a generated column from the other columns of the row", column, table.Name))
}
