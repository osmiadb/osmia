package bind

import (
	"fmt"
	"strings"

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
	Condition *Expr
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

// checkConstraints binds the CHECK constraints of the statement s, a step
// of CREATE TABLE, into t, in the order of the statement. The condition of
// each is a BOOL that reads the columns of the row alone, and the table
// keeps its text. The name of each is the name of CONSTRAINT, or the name
// that t gives from the columns that the condition reads, in the order of
// the columns of t. The table has at most maxChecks CHECK constraints.
func (b *binder) checkConstraints(t *catalog.Table, s *syntax.CreateTable, full string) error {
	short := s.Name.Name.Name
	for _, c := range s.Constraints {
		if c.Kind != syntax.ConstraintCheck {
			continue
		}
		reads := map[int]bool{}
		if _, err := b.checkCondition(c.Check, Table{TableRef: catalog.TableRef{Def: t, Name: full}, Schema: strings.TrimSuffix(full, "."+short), Object: short, As: short}, reads); err != nil {
			return err
		}
		var names []string
		for pos, col := range t.Columns {
			if reads[pos] {
				names = append(names, col.Name)
			}
		}
		name, err := constraintName(t, c.Name, t.GiveConstraintName(names, "check"), short, full)
		if err != nil {
			return err
		}
		if _, err := t.AddCheck(name, catalog.Expression{SQL: c.CheckText}); err != nil {
			return err
		}
	}
	if n := len(t.Checks); n > maxChecks {
		//msgcheck:allow the message holds the name of a table and counts, which the rule allows
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the table %s would have %d CHECK constraints, more than the limit of %d of a table", full, n, maxChecks))
	}
	return nil
}

// checkCondition checks the condition e of a CHECK constraint of the table
// t, and returns it. It reads the columns of a row of t alone, and adds the
// position of each column that it reads to reads when reads is not nil. The
// table keeps its text, so it binds by the deterministic rule of a kept
// expression: it has no parameter and no subquery, and calls only the
// functions whose values depend on their arguments alone.
func (b *binder) checkCondition(e syntax.Expr, t Table, reads map[int]bool) (*Expr, error) {
	cb := &binder{catalog: b.catalog, tenant: b.tenant, rule: &exprRule{what: "the condition of a CHECK constraint", table: t.Def, deterministic: true}}
	sc := tableScope(t, nil)
	sc.level.reads = reads
	return cb.condition(e, sc, "CHECK")
}

// rowChecks returns the CHECK constraints of the table t, which the
// statement writes, with their conditions bound. The table keeps the text
// of each condition, which bound when the constraint was made, so an error
// here is a defect of the DB.
func (b *binder) rowChecks(t Table) ([]Check, error) {
	if len(t.Def.Checks) == 0 {
		return nil, nil
	}
	checks := make([]Check, len(t.Def.Checks))
	for i, c := range t.Def.Checks {
		e, perr := syntax.ParseExpression(c.Condition.SQL)
		if perr != nil {
			return nil, fmt.Errorf("parse the condition of the CHECK constraint %q of the table %d: %s", c.Name, t.Def.ID, perr.Error())
		}
		x, err := b.checkCondition(e, t, nil)
		if err != nil {
			return nil, fmt.Errorf("bind the condition of the CHECK constraint %q of the table %d: %s", c.Name, t.Def.ID, err.Error())
		}
		checks[i] = Check{Name: c.Name, Condition: x}
	}
	return checks, nil
}
