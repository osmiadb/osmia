package bind

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
	what dberr.Msg
	// def is the definition of the expression. The expression reads a row
	// of the table or an event of the Stream or the Queue, in the scope that
	// rowScope gives.
	def schemaDef
	// refuse returns why the expression does not read the column c, such as
	// "a DEFAULT reads no column", and true when it refuses c, or false when
	// it reads c. A nil refuse refuses no column.
	refuse func(c catalog.Column) (dberr.Msg, bool)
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
	// allowLinks is true when the expression may traverse declared LINKs
	// (row and column TTL expiration expressions).
	allowLinks bool
	// onLinkStep records a traversed LINK hop target when allowLinks is true.
	onLinkStep func(schema, object string, target *catalog.Table, pathIdent dberr.Ident) error
	// onLinkCol records a target column reached via LINK hops when allowLinks is true.
	onLinkCol func(h *linkHandle, col catalog.Column, ident *syntax.Ident) error
}

// kept checks an expression of the definition of the table of the rule r,
// by r: check checks the expression in the scope of a row of the table,
// whose name with its namespace is full.
func (b ddlBinder) kept(r *exprRule, full string, check func(b exprBinder, sc *scope) (*Expr, error)) (*Expr, error) {
	kb := exprBinder(b)
	kb.s.ec.rule = r
	return check(kb, rowScope(r.def, full, r.reads))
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
	if why, refused := r.refuse(c); refused {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s reads the column %s at the offset %d; %s", r.what, dberr.IdentOf(c), at, why))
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
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s has a parameter at the offset %d; the table keeps the expression, which has no parameter", r.what, at))
}

// subquery fails with INVALID_REQUEST for a subquery of the expression of r
// at the offset at.
func (r *exprRule) subquery(at int) error {
	if r == nil {
		return nil
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s has a subquery at the offset %d; the table keeps the expression, which runs no subquery", r.what, at))
}

// path fails with INVALID_REQUEST for a step of a path of the expression of
// r at the offset at, which reads another row, unless r allows LINK traversal.
func (r *exprRule) path(at int) error {
	if r == nil || r.allowLinks {
		return nil
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s follows a link at the offset %d; the table keeps the expression, which reads no row but the row that a statement writes", r.what, at))
}

// checkLinkTargetColumn fails with INVALID_REQUEST when r refuses col reached
// across a LINK hop.
func (r *exprRule) checkLinkTargetColumn(col catalog.Column, at int) error {
	if r == nil || r.refuse == nil {
		return nil
	}
	if why, refused := r.refuse(col); refused {
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s reads the column %s at the offset %d; %s", r.what, dberr.IdentOf(col), at, why))
	}
	return nil
}

// call fails with INVALID_REQUEST when the expression of r does not call the
// function f, which it calls at the offset at: a function whose value
// depends on the data, and for a deterministic r, every function whose
// value depends on more than its arguments.
func (r *exprRule) call(f functions.Function, at int) error {
	if r == nil {
		return nil
	}
	var why dberr.Msg
	switch d := f.Dependence(); {
	case d == functions.DependenceArguments:
		return nil
	case d == functions.DependenceData:
		why = dberr.Sprintf("depends on the data; the table keeps the expression, which reads no data but the row that a statement writes")
	case !r.deterministic:
		return nil
	case d == functions.DependenceCall:
		why = dberr.Sprintf("changes at each call; the expression calls only functions whose values depend on their arguments alone")
	default:
		why = dberr.Sprintf("depends on the transaction; the expression calls only functions whose values depend on their arguments alone")
	}
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("%s calls the function %s at the offset %d, whose value %s", r.what, dberr.IdentOf(f), at, why))
}

// defaultRule returns the rule of the DEFAULT of the column col of d: it
// reads no column, and calls the functions whose values depend on the
// transaction or change at each call, such as now() and uuidv7().
func defaultRule(d schemaDef, col catalog.Column) *exprRule {
	return &exprRule{
		what:   dberr.Sprintf("the DEFAULT of the column %s", dberr.IdentOf(col)),
		def:    d,
		refuse: func(catalog.Column) (dberr.Msg, bool) { return dberr.Sprintf("a DEFAULT reads no column"), true },
	}
}

// generatedRule returns the rule of the expression of the generated column
// col of d: it reads the columns of the row that are not generated, and
// calls only the functions whose values depend on their arguments alone, so
// that the value that a write stores is the value of the expression for the
// row.
func generatedRule(d schemaDef, col catalog.Column) *exprRule {
	return &exprRule{
		what: dberr.Sprintf("the generated column %s", dberr.IdentOf(col)),
		def:  d,
		refuse: func(c catalog.Column) (dberr.Msg, bool) {
			if c.Generated != nil {
				return dberr.Sprintf("a generated column reads no generated column"), true
			}
			return dberr.Msg{}, false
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
func (b ddlBinder) columnExpressions(d schemaDef, cols []*syntax.ColumnDef, full string) error {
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
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the primary key of the table %s has the generated column %s; a column of a primary key is not a generated column", qualifiedIdent(full), dberr.IdentOf(col)))
	case col.ID == d.columns().TenantColumn:
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %s of TENANT KEY of the table %s is a generated column; the column of TENANT KEY is not a generated column", dberr.IdentOf(col), qualifiedIdent(full)))
	}
	return nil
}

// checkedDefault checks the DEFAULT e of the column col of d, whose name
// with its namespace is full, as columnDefault does, and returns it. A
// DEFAULT of a column that does not allow NULL is not NULL alone, which
// would fail each INSERT that uses it.
func (b ddlBinder) checkedDefault(d schemaDef, full string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	x, err := b.columnDefault(d, full, col, e)
	if err != nil {
		return nil, err
	}
	if typerule.IsNull(x.typ) && !col.Type.Nullable() {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the DEFAULT of the column %s of the table %s is NULL, and the column does not allow NULL", dberr.IdentOf(col), qualifiedIdent(full)))
	}
	return x, nil
}

// columnDefault checks the DEFAULT e of the column col of d, whose name
// with its namespace is full, and returns it.
func (b ddlBinder) columnDefault(d schemaDef, full string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	return b.kept(defaultRule(d, col), full, func(b exprBinder, sc *scope) (*Expr, error) { return b.assigned(e, col, sc) })
}

// generatedValue checks the expression e of the generated column col of d,
// whose name with its namespace is full, and returns it.
func (b ddlBinder) generatedValue(d schemaDef, full string, col catalog.Column, e syntax.Expr) (*Expr, error) {
	return b.generatedReading(d, full, col, e, nil)
}

// generatedReading checks the expression e as generatedValue does, and adds
// the position of each column that e reads to reads, when reads is not nil.
func (b ddlBinder) generatedReading(d schemaDef, full string, col catalog.Column, e syntax.Expr, reads *ColumnSet) (*Expr, error) {
	r := generatedRule(d, col)
	r.reads = reads
	return b.kept(r, full, func(b exprBinder, sc *scope) (*Expr, error) { return b.assigned(e, col, sc) })
}

// insertDefaults returns the DEFAULT of each column of the row w that a
// write does not write: whose position is not in targets and whose stage is
// not StageDeleteOnly.
func (b dmlBinder) insertDefaults(w writeRow, targets []int) ([]ColumnExpr, error) {
	var out []ColumnExpr
	for pos, col := range w.def.columns().Columns {
		if col.Stage == catalog.StageDeleteOnly || col.Default == nil || slices.Contains(targets, pos) {
			continue
		}
		x, err := keptExpr(w, col, col.Default, ddlBinder(b).columnDefault)
		if err != nil {
			return nil, err
		}
		out = append(out, ColumnExpr{Pos: pos, Value: x.AsEval()})
	}
	return out, nil
}

// writeOnlyDefaults returns the DEFAULT of each StageWriteOnly column of w
// that has a DEFAULT expression, so UPDATE and ON CONFLICT DO UPDATE populate
// rows whose payload omits the column while preserving explicit NULL values.
func (b dmlBinder) writeOnlyDefaults(w writeRow) ([]ColumnExpr, error) {
	var out []ColumnExpr
	for pos, col := range w.def.columns().Columns {
		if col.Stage != catalog.StageWriteOnly || col.Default == nil {
			continue
		}
		x, err := keptExpr(w, col, col.Default, ddlBinder(b).columnDefault)
		if err != nil {
			return nil, err
		}
		out = append(out, ColumnExpr{Pos: pos, Value: x.AsEval()})
	}
	return out, nil
}

// generatedColumns returns the expression of each generated column of the
// row w (excluding StageDeleteOnly columns), which a write of the row computes
// from the row. The statement reads the columns that the expressions read, so
// they count in the reads of w, as the columns that its CHECK conditions read do.
func (b dmlBinder) generatedColumns(w writeRow) ([]ColumnExpr, error) {
	var out []ColumnExpr
	for pos, col := range w.def.columns().Columns {
		if col.Stage == catalog.StageDeleteOnly || col.Generated == nil {
			continue
		}
		x, err := keptExpr(w, col, col.Generated, func(d schemaDef, name string, col catalog.Column, e syntax.Expr) (*Expr, error) {
			return ddlBinder(b).generatedReading(d, name, col, e, w.reads)
		})
		if err != nil {
			return nil, err
		}
		out = append(out, ColumnExpr{Pos: pos, Value: x.AsEval()})
	}
	return out, nil
}

// CompileDefault parses and binds the DEFAULT expression of col in t (whose
// qualified name is full), resolving nominal types through cat.
func CompileDefault(cat catalog.Reader, t *catalog.Table, full string, col catalog.Column) (EvalExpr, error) {
	schema, object := catalog.SplitName(full)
	b := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: cat}}, nil, 0)
	x, err := keptExpr(writeRow{def: tableDef{t}, schema: schema, object: object}, col, col.Default, ddlBinder(b).columnDefault)
	if err != nil {
		return EvalExpr{}, err
	}
	return x.AsEval(), nil
}

// GeneratedReads returns the column positions referenced by col's generated
// expression in t.
func GeneratedReads(cat catalog.Reader, t *catalog.Table, full string, col catalog.Column) ([]int, error) {
	schema, object := catalog.SplitName(full)
	b := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: cat}}, nil, 0)
	reads := newColumnSet(len(t.Columns))
	if _, err := keptExpr(writeRow{def: tableDef{t}, schema: schema, object: object, reads: reads}, col, col.Generated, func(d schemaDef, name string, col catalog.Column, e syntax.Expr) (*Expr, error) {
		return ddlBinder(b).generatedReading(d, name, col, e, reads)
	}); err != nil {
		return nil, err
	}
	return reads.Positions(), nil
}

// CompileGenerated parses and binds the generated expression of col in t
// (whose qualified name is full), resolving nominal types through cat.
func CompileGenerated(cat catalog.Reader, t *catalog.Table, full string, col catalog.Column) (EvalExpr, error) {
	schema, object := catalog.SplitName(full)
	b := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: cat}}, nil, 0)
	x, err := keptExpr(writeRow{def: tableDef{t}, schema: schema, object: object}, col, col.Generated, ddlBinder(b).generatedValue)
	if err != nil {
		return EvalExpr{}, err
	}
	return x.AsEval(), nil
}

// EvalDefault evaluates a compiled DEFAULT expression with unbounded work
// accounting, preserving the exact reason and metadata of any evaluation error.
func EvalDefault(tableIdent dberr.Ident, col catalog.Column, expr EvalExpr, now time.Time, ids IDs) (types.Value, error) {
	val, err := expr.Eval(nil, &Env{Now: now.Truncate(time.Microsecond), IDs: ids, Work: unbounded{}})
	if err != nil {
		if de, isDB := errors.AsType[*dberr.Error](err); isDB {
			return types.Value{}, de.WithinMsg(dberr.Sprintf("the DEFAULT of the column %s of the table %s", dberr.IdentOf(col), tableIdent))
		}
		return types.Value{}, fmt.Errorf("evaluate the DEFAULT of column %q: %w", col.Name, err)
	}
	return val, nil
}

// EvalGenerated evaluates a compiled generated expression against row with
// unbounded work accounting, preserving the exact reason and metadata of any
// evaluation error.
func EvalGenerated(tableIdent dberr.Ident, col catalog.Column, expr EvalExpr, row []types.Value, now time.Time, ids IDs) (types.Value, error) {
	val, err := expr.Eval(row, &Env{Now: now.Truncate(time.Microsecond), IDs: ids, Work: unbounded{}})
	if err != nil {
		if de, isDB := errors.AsType[*dberr.Error](err); isDB {
			return types.Value{}, de.WithinMsg(dberr.Sprintf("the expression of the generated column %s of the table %s", dberr.IdentOf(col), tableIdent))
		}
		return types.Value{}, fmt.Errorf("evaluate generated column %q: %w", col.Name, err)
	}
	return val, nil
}

// keptExpr binds the text of the expression x that the definition of the
// row w keeps for the column col, with check. The statement that made the
// column checked the expression, so a text that does not parse or bind is a
// defect, which fails with INTERNAL.
func keptExpr(w writeRow, col catalog.Column, x *catalog.Expression, check func(schemaDef, string, catalog.Column, syntax.Expr) (*Expr, error)) (*Expr, error) {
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
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the statement writes the generated column %s of the table %s; the DB computes the value of a generated column from the other columns of the row", nameIdent("column", column), qualifiedIdent(full)))
}
