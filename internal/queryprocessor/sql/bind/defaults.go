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
	// def is the definition of the expression. The expression reads a row
	// of the table or an event of the Stream or the Queue, in the scope that
	// rowScope gives.
	def schemaDef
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
// whose name with its namespace is full.
func (b binder) kept(r *exprRule, full string, check func(b binder, sc *scope) (*Expr, error)) (*Expr, error) {
	b.rule = r
	return check(b, rowScope(r.def, full, r.reads))
}

// rowScope returns the scope of an expression that reads a row of d, whose
// name with its namespace is full: the columns of d, by their names alone,
// at the slots of their positions. No name in front of a column names the
// row, so the text of a kept expression does not depend on the name of its
// object. reads, when it is not nil, receives the position of each column
// that the expressions of the scope read, as the reads of a table that a
// statement reads do.
func rowScope(d schemaDef, full string, reads *ColumnSet) *scope {
	schema, name := catalog.SplitName(full)
	s := newScope(nil)
	s.put(defRelation(d, schema, name, reads, false))
	return s
}

// column fails with INVALID_REQUEST when the expression of r does not read
// the column that x reads, at the offset at. x is a column of the row of
// rowScope, so its slot is the position of the column.
func (r *exprRule) column(x *Expr, at int) error {
	if r == nil || r.refuse == nil {
		return nil
	}
	slot, ok := x.LocalSlot()
	if !ok {
		return dberr.Internal(fmt.Errorf("bind: exprRule.column called on expression without a local slot"))
	}
	c := r.def.columns().Columns[slot]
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

// defaultRule returns the rule of the DEFAULT of the column col of d: it
// reads no column, and calls the functions whose values depend on the
// transaction or change at each call, such as now() and uuidv7().
func defaultRule(d schemaDef, col catalog.Column) *exprRule {
	return &exprRule{
		what:   "the DEFAULT of the column " + col.Name,
		def:    d,
		refuse: func(catalog.Column) string { return "a DEFAULT reads no column" },
	}
}

// generatedRule returns the rule of the expression of the generated column
// col of d: it reads the columns of the row that are not generated, and
// calls only the functions whose values depend on their arguments alone, so
// that the value that a write stores is the value of the expression for the
// row.
func generatedRule(d schemaDef, col catalog.Column) *exprRule {
	return &exprRule{
		what: "the generated column " + col.Name,
		def:  d,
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
	Value EvalExpr
}

// columnExpressions checks the DEFAULT and the AS (...) STORED of the
// columns cols of a statement that creates d, and keeps their texts in d. A
// generated column is in no primary key and is no tenant column. Each
// DEFAULT passes checkedDefault.
func (b binder) columnExpressions(d schemaDef, cols []*syntax.ColumnDef, full string) error {
	cs := d.columns()
	for i, c := range cols {
		if c.Default != nil {
			cs.Columns[i].Default = &catalog.Expression{SQL: c.DefaultText}
		}
		if c.Generated != nil {
			cs.Columns[i].Generated = &catalog.Expression{SQL: c.GeneratedText}
		}
	}
	for i, c := range cols {
		col := cs.Columns[i]
		var err error
		switch {
		case c.Default != nil:
			_, err = b.checkedDefault(d, full, col, c.Default)
		case c.Generated != nil:
			if err = generatedKey(d, col, full); err == nil {
				_, err = b.generatedValue(d, full, col, c.Generated)
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// generatedKey fails with INVALID_REQUEST when the generated column col of
// d, whose name with its namespace is full, is in the primary key of a
// table or is the tenant column: the key of a row decides its place, and a
// write computes the value of a generated column.
func generatedKey(d schemaDef, col catalog.Column, full string) error {
	t, isTable := d.table()
	switch {
	case isTable && slices.Contains(t.PrimaryKey.Columns, col.ID):
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the primary key of the table %s has the generated column %s; a column of a primary key is not a generated column", full, col.Name))
	case col.ID == d.columns().TenantColumn:
		//msgcheck:allow the names of a column and a table are allowed in an error
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the column %s of TENANT KEY of the table %s is a generated column; the column of TENANT KEY is not a generated column", col.Name, full))
	}
	return nil
}

// checkedDefault checks the DEFAULT e of the column col of d, whose name
// with its namespace is full, as columnDefault does, and returns it. A
// DEFAULT of a column that does not allow NULL is not NULL alone, which
// would fail each INSERT that uses it.
func (b binder) checkedDefault(d schemaDef, full string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	x, err := b.columnDefault(d, full, col, e)
	if err != nil {
		return nil, err
	}
	if isNull(x.typ) && !col.Type.Nullable() {
		//msgcheck:allow the names of a column and a table are allowed in an error
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the DEFAULT of the column %s of the table %s is NULL, and the column does not allow NULL", col.Name, full))
	}
	return x, nil
}

// columnDefault checks the DEFAULT e of the column col of d, whose name
// with its namespace is full, and returns it.
func (b binder) columnDefault(d schemaDef, full string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	return b.kept(defaultRule(d, col), full, func(b binder, sc *scope) (*Expr, error) { return b.assigned(e, col, sc) })
}

// generatedValue checks the expression e of the generated column col of d,
// whose name with its namespace is full, and returns it.
func (b binder) generatedValue(d schemaDef, full string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	return b.generatedReading(d, full, col, e, nil)
}

// generatedReading checks the expression e as generatedValue does, and adds
// the position of each column that e reads to reads, when reads is not nil.
func (b binder) generatedReading(d schemaDef, full string, col catalog.Column, e syntax.Expr, reads *ColumnSet) (*Expr, error) {
	r := generatedRule(d, col)
	r.reads = reads
	return b.kept(r, full, func(b binder, sc *scope) (*Expr, error) { return b.assigned(e, col, sc) })
}

// insertDefaults returns the DEFAULT of each column of the row w that a
// write does not write: whose position is not in targets.
func (b binder) insertDefaults(w writeRow, targets []int) ([]ColumnExpr, error) {
	var out []ColumnExpr
	for pos, col := range w.def.columns().Columns {
		if col.Default == nil || slices.Contains(targets, pos) {
			continue
		}
		x, err := b.keptExpr(w, col, col.Default, b.columnDefault)
		if err != nil {
			return nil, err
		}
		out = append(out, ColumnExpr{Pos: pos, Value: x.AsEval()})
	}
	return out, nil
}

// generatedColumns returns the expression of each generated column of the
// row w, which a write of the row computes from the row. The statement
// reads the columns that the expressions read, so they count in the reads
// of w, as the columns that its CHECK conditions read do.
func (b binder) generatedColumns(w writeRow) ([]ColumnExpr, error) {
	var out []ColumnExpr
	for pos, col := range w.def.columns().Columns {
		if col.Generated == nil {
			continue
		}
		x, err := b.keptExpr(w, col, col.Generated, func(d schemaDef, name string, col catalog.Column, e syntax.Expr) (*Expr, error) {
			return b.generatedReading(d, name, col, e, w.reads)
		})
		if err != nil {
			return nil, err
		}
		out = append(out, ColumnExpr{Pos: pos, Value: x.AsEval()})
	}
	return out, nil
}

// keptExpr binds the text of the expression x that the definition of the
// row w keeps for the column col, with check. The statement that made the
// column checked the expression, so a text that does not parse or bind is a
// defect, which fails with INTERNAL.
func (b binder) keptExpr(w writeRow, col catalog.Column, x *catalog.Expression, check func(schemaDef, string, catalog.Column, syntax.Expr) (*Expr, error)) (*Expr, error) {
	e, perr := syntax.ParseExpression(x.SQL)
	if perr != nil {
		return nil, dberr.Internal(fmt.Errorf("the object %d keeps an expression of the column %q that does not parse: %w", w.def.objectID(), col.Name, perr))
	}
	out, err := check(w.def, w.full(), col, e)
	if err != nil {
		return nil, dberr.Internal(fmt.Errorf("the object %d keeps an expression of the column %q that does not bind: %w", w.def.objectID(), col.Name, err))
	}
	return out, nil
}

// writesGenerated returns the INVALID_REQUEST error of a statement that
// writes the generated column column of the table table.
func writesGenerated(full, column string) error {
	//msgcheck:allow the names of a column and a table are allowed in an error
	return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement writes the generated column %s of the table %s; the DB computes the value of a generated column from the other columns of the row", column, full))
}
