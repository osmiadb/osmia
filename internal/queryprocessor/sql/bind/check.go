package bind

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// maxChecks is the limit of the CHECK constraints of a table: a write of a
// row evaluates each of them.
const maxChecks = 64

// Check is a CHECK constraint of a table that a statement writes, with its
// condition bound in the scope of the table: the condition reads a row of
// the table, and no parameter.
type Check struct {
	Name      string
	NameIdent dberr.Ident
	Condition EvalExpr
}

// Holds returns whether the row row of the table, with the values of its
// columns in their order, meets the constraint c. The row meets it unless
// the condition is FALSE: a NULL, which is UNKNOWN, meets it. An error of
// the evaluation, such as a division by zero, is the error of the write.
func (c Check) Holds(row []types.Value, env *Env) (bool, error) {
	v, err := c.Condition.Eval(row, env)
	if err != nil {
		return false, err
	}
	return v.IsNull() || v.AsBool(), nil
}

// checkConstraints binds the CHECK constraints of constraints, the
// constraints of a statement that creates or alters d, into d, in the order
// of the statement. The condition of each is a BOOL that reads the columns
// of the row alone, and d keeps its text. The name of each is the name of
// CONSTRAINT, or the name that d gives from the columns that the condition
// reads, in the order of the columns of d. full is the name of d with its
// namespace. d has at most maxChecks CHECK constraints.
func (b ddlBinder) checkConstraints(d schemaDef, constraints []*syntax.Constraint, full string) error {
	t := d.columns()
	for _, c := range constraints {
		if c.Kind != syntax.ConstraintCheck {
			continue
		}
		reads := map[int]bool{}
		if _, err := b.checkCondition(c.Check, defRow(d, full), reads); err != nil {
			return err
		}
		var names []string
		for pos, col := range t.Columns {
			if reads[pos] {
				names = append(names, col.Name)
			}
		}
		name, err := constraintName(d, c.Name, catalog.GiveConstraintName(names, "check", d.hasConstraint), full)
		if err != nil {
			return err
		}
		if _, err := t.AddCheck(name, catalog.Expression{SQL: c.CheckText}); err != nil {
			return err
		}
	}
	if n := len(t.Checks); n > maxChecks {
		return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the table %s would have %d CHECK constraints, more than the limit of %d of a table", qualifiedIdent(full), n, maxChecks))
	}
	return nil
}

// checkCondition checks the condition e of a CHECK constraint of the row
// w, and returns it. It reads the columns of w alone, and adds the position
// of each column that it reads to reads when reads is not nil. The
// definition keeps its text, so it binds by the deterministic rule of a kept
// expression: it has no parameter and no subquery, and calls only the
// functions whose values depend on their arguments alone.
func (b ddlBinder) checkCondition(e syntax.Expr, w writeRow, reads map[int]bool) (*Expr, error) {
	cb := newBinder(bindConfig{catalog: b.s.cfg.catalog, scope: b.s.cfg.scope}, nil, 0)
	cb.s.ec.rule = &exprRule{what: dberr.Sprintf("the condition of a CHECK constraint"), def: w.def, deterministic: true}
	sc := checkScope(w.def, w.full(), w.reads)
	sc.level.reads = reads
	return exprBinder(cb).condition(e, sc, "CHECK")
}

// checkScope returns the scope of the condition of a CHECK constraint of d,
// whose name with its namespace is full: a row of d, whose columns the
// condition names alone, or after the name of the object, with or without
// its namespace. reads is as defRelation says.
func checkScope(d schemaDef, full string, reads *ColumnSet) *scope {
	schema, object := catalog.SplitName(full)
	r := defRelation(d, schema, object, reads, false)
	r.qualifiers = []qualifier{{name: object}, {schema: schema, name: object}}
	s := newScope(nil)
	s.put(r)
	return s
}

// CheckReads returns the column positions referenced by ck's condition in t.
func CheckReads(cat catalog.Reader, t *catalog.Table, full string, ck catalog.Check) ([]int, error) {
	e, perr := syntax.ParseExpression(ck.Condition.SQL)
	if perr != nil {
		return nil, fmt.Errorf("parse the condition of the CHECK constraint %q of the table %d: %s", ck.Name, t.ID, perr.Error())
	}
	schema, object := catalog.SplitName(full)
	b := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: cat}}, nil, 0)
	reads := map[int]bool{}
	if _, err := ddlBinder(b).checkCondition(e, writeRow{def: tableDef{t}, schema: schema, object: object}, reads); err != nil {
		return nil, fmt.Errorf("bind the condition of the CHECK constraint %q of the table %d: %s", ck.Name, t.ID, err.Error())
	}
	out := make([]int, 0, len(reads))
	for pos := range t.Columns {
		if reads[pos] {
			out = append(out, pos)
		}
	}
	return out, nil
}

// CompileCheck parses and binds ck against t (whose qualified name is full),
// resolving nominal types through cat.
func CompileCheck(cat catalog.Reader, t *catalog.Table, full string, ck catalog.Check) (Check, error) {
	e, perr := syntax.ParseExpression(ck.Condition.SQL)
	if perr != nil {
		return Check{}, fmt.Errorf("parse the condition of the CHECK constraint %q of the table %d: %s", ck.Name, t.ID, perr.Error())
	}
	schema, object := catalog.SplitName(full)
	b := newBinder(bindConfig{catalog: Catalog{Uses: cat, Reads: cat}}, nil, 0)
	w := writeRow{def: tableDef{t}, schema: schema, object: object}
	x, err := ddlBinder(b).checkCondition(e, w, nil)
	if err != nil {
		return Check{}, fmt.Errorf("bind the condition of the CHECK constraint %q of the table %d: %s", ck.Name, t.ID, err.Error())
	}
	return Check{Name: ck.Name, NameIdent: dberr.IdentOf(ck), Condition: x.AsEval()}, nil
}

// EvalCheck evaluates a compiled CHECK constraint against row (in t.Columns
// order), returning CHECK_VIOLATION when the condition evaluates to FALSE.
func EvalCheck(tableIdent dberr.Ident, ck Check, row []types.Value) error {
	ok, err := ck.Holds(row, &Env{Work: unbounded{}})
	if err != nil {
		if de, isDB := errors.AsType[*dberr.Error](err); isDB {
			return de.WithinMsg(dberr.Sprintf("the condition of the CHECK constraint %s of the table %s", ck.NameIdent, tableIdent))
		}
		return fmt.Errorf("evaluate the CHECK constraint %q: %w", ck.Name, err)
	}
	if !ok {
		return dberr.NewMsg(reasons.CheckViolation, dberr.Sprintf("a row of the table %s breaks the CHECK constraint %s", tableIdent, ck.NameIdent),
			dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, tableIdent),
			dberr.FieldIdent(reasons.MetadataConstraint, ck.NameIdent))
	}
	return nil
}

// CheckRow parses, binds, and evaluates ck against row (whose values are in the
// order of t.Columns), returning CHECK_VIOLATION when the condition evaluates
// to FALSE. cat resolves nominal types referenced by the condition, full is the
// table's qualified name for binding qualified column references, and
// tableIdent names the table in errors.
func CheckRow(cat catalog.Reader, t *catalog.Table, full string, tableIdent dberr.Ident, ck catalog.Check, row []types.Value) error {
	compiled, err := CompileCheck(cat, t, full, ck)
	if err != nil {
		return err
	}
	return EvalCheck(tableIdent, compiled, row)
}

// rowChecks returns the CHECK constraints of the row w, which the statement
// writes, with their conditions bound. The definition keeps the text of
// each condition, which bound when the constraint was made, so an error
// here is a defect of the DB.
func (b dmlBinder) rowChecks(w writeRow) ([]Check, error) {
	def := w.def.columns()
	if len(def.Checks) == 0 {
		return nil, nil
	}
	checks := make([]Check, len(def.Checks))
	for i, c := range def.Checks {
		e, perr := syntax.ParseExpression(c.Condition.SQL)
		if perr != nil {
			return nil, fmt.Errorf("parse the condition of the CHECK constraint %q of the object %d: %s", c.Name, w.def.objectID(), perr.Error())
		}
		x, err := ddlBinder(b).checkCondition(e, w, nil)
		if err != nil {
			return nil, fmt.Errorf("bind the condition of the CHECK constraint %q of the object %d: %s", c.Name, w.def.objectID(), err.Error())
		}
		checks[i] = Check{Name: c.Name, NameIdent: dberr.IdentOf(c), Condition: x.AsEval()}
	}
	return checks, nil
}
