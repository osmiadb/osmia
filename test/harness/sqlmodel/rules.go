package sqlmodel

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The model runs the rules of the tables on the writes of the statements,
// as the rules of the tables say, and not with the code of the server:
//
//   - A generated column has the value of its expression on the other
//     columns of its row, after each INSERT and each UPDATE of the row.
//   - An AUTO_INCREMENT column that an INSERT leaves out takes the next
//     number of the counter of its column and of the tenant of its row. The
//     model cannot compute the numbers that the server gives: the caller
//     gives them (TxOptions.Number).
//   - A row whose CHECK condition is FALSE fails the statement with
//     CHECK_VIOLATION.
//   - At the end of a statement, two rows of one tenant with the same values
//     of a unique constraint, none NULL, fail the statement with
//     UNIQUE_VIOLATION, as two rows with one primary key do.
//   - At the end of a statement, a link that the statement wrote and that
//     names no row of its target, in the tenant of its row, fails the
//     statement with REFERENCE_VIOLATION; and a row that the statement
//     deleted and that a link names fails it with DEPENDENTS_EXIST.
//
// Bind binds the expressions of the rules of the table of a write against
// its definition, with the statement.

// rowChange is the change of one row by a statement: the row before it and
// the row after it, either nil for an insert or a delete.
type rowChange struct {
	old, new []Value
}

// tableRules holds the rules of a table that the model runs on its writes.
type tableRules struct {
	t *catalog.Table
	// generated holds the expression of each generated column, and
	// defaults the DEFAULT of each column with one, by its position.
	generated map[int]syntax.Expr
	defaults  map[int]syntax.Expr
	// checks are the conditions of the CHECK constraints.
	checks []checkRule
	// uniques holds the positions of the columns of each unique constraint.
	uniques [][]int
	// links are the table-level LINKs with ENFORCED, whose rows a write
	// checks, and their constituent column positions.
	links []linkRule
	// auto are the positions of the AUTO_INCREMENT columns.
	auto []int
}

// linkRule is a table-level LINK with the positions of its constituent columns.
type linkRule struct {
	link catalog.Link
	pos  []int
}

// checkRule is a CHECK constraint: its name and its condition.
type checkRule struct {
	name string
	cond syntax.Expr
}

// rulesOf binds the rules of the table t: its generated columns and its
// CHECK constraints read the columns of a row of t by their names alone, and
// a DEFAULT reads no row.
func (bd *binder) rulesOf(t *catalog.Table) (*tableRules, error) {
	if r, ok := bd.b.rules[t]; ok {
		return r, nil
	}
	r := &tableRules{t: t, generated: map[int]syntax.Expr{}, defaults: map[int]syntax.Expr{}}
	row := &scope{items: []scopeItem{{def: t}}}
	for i, c := range t.Columns {
		if c.Stage == catalog.StageDeleteOnly {
			continue
		}
		if c.Generated != nil {
			e, err := syntax.ParseExpression(c.Generated.SQL)
			if err != nil {
				return nil, fmt.Errorf("the expression of the generated column %s of the table %d: %w", c.Name, t.ID, err)
			}
			if err := bd.bindExpr(e, row); err != nil {
				return nil, fmt.Errorf("the expression of the generated column %s of the table %d: %w", c.Name, t.ID, err)
			}
			r.generated[i] = e
		}
		if c.Default != nil {
			e, err := syntax.ParseExpression(c.Default.SQL)
			if err != nil {
				return nil, fmt.Errorf("the DEFAULT of the column %s of the table %d: %w", c.Name, t.ID, err)
			}
			if err := bd.bindExpr(e, nil); err != nil {
				return nil, fmt.Errorf("the DEFAULT of the column %s of the table %d: %w", c.Name, t.ID, err)
			}
			r.defaults[i] = e
		}
		if c.AutoIncrement {
			r.auto = append(r.auto, i)
		}
	}
	for _, lnk := range t.Links {
		if !lnk.Enforced || lnk.Stage == catalog.StageDeleteOnly {
			continue
		}
		pos, err := positions(t, lnk.Columns, "the link "+lnk.Name)
		if err != nil {
			return nil, err
		}
		r.links = append(r.links, linkRule{link: lnk, pos: pos})
		if _, _, ok := bd.cat.TableByID(lnk.TargetTable); ok {
			bd.read(lnk.TargetTable)
		}
	}
	for _, ck := range t.Checks {
		if ck.Stage == catalog.StageDeleteOnly {
			continue
		}
		e, err := syntax.ParseExpression(ck.Condition.SQL)
		if err != nil {
			return nil, fmt.Errorf("the condition of the CHECK constraint %s of the table %d: %w", ck.Name, t.ID, err)
		}
		if err := bd.bindExpr(e, row); err != nil {
			return nil, fmt.Errorf("the condition of the CHECK constraint %s of the table %d: %w", ck.Name, t.ID, err)
		}
		r.checks = append(r.checks, checkRule{name: ck.Name, cond: e})
	}
	for _, u := range t.Uniques {
		if u.Stage == catalog.StageDeleteOnly {
			continue
		}
		pos, err := positions(t, u.Columns, "the unique constraint "+u.Name)
		if err != nil {
			return nil, err
		}
		r.uniques = append(r.uniques, pos)
	}
	bd.b.rules[t] = r
	return r, nil
}

// positions returns the positions in t of the columns ids of the rule what.
func positions(t *catalog.Table, ids []catalog.ColumnID, what string) ([]int, error) {
	pos := make([]int, len(ids))
	for i, id := range ids {
		p, ok := t.ColumnIndex(id)
		if !ok {
			return nil, fmt.Errorf("%s of the table %d has the column ID %d, which the table does not have", what, t.ID, id)
		}
		pos[i] = int(p)
	}
	return pos, nil
}

// Eval returns the value of the expression e in a place of the type want on
// the row row of the table t, whose columns e reads by their names alone, as
// the expression of a generated column and the condition of a CHECK
// constraint read them, or on no row when t is nil, as a DEFAULT reads none.
// ok is false when the evaluation fails; fails holds the reasons of the
// errors that it can end with. The values of NOW() and uuidv7() are any
// values of their types.
func Eval(t *catalog.Table, row []Value, e syntax.Expr, want types.Type) (v Value, fails Failures, ok bool, err error) {
	bd := newBinder(NewCatalog(DefaultTenantLayout()), nil, nil)
	var sc *scope
	if t != nil {
		sc = &scope{items: []scopeItem{{def: t}}}
	}
	if err := bd.bindExpr(e, sc); err != nil {
		return Value{}, 0, false, err
	}
	ev := evaluator{b: bd.b, ids: AnyVolatile{}}
	if t != nil {
		ev.frame = (*frame)(nil).one(t, row)
	}
	o, err := ev.eval(e, want)
	if err != nil {
		return Value{}, 0, false, err
	}
	return o.v, o.fails, o.ok, nil
}

// rowEvaluator returns the evaluator of an expression of the rules of the
// table t on the row row, which reads nothing else.
func rowEvaluator(b *Bound, t *catalog.Table, row []Value) evaluator {
	return evaluator{b: b, frame: (*frame)(nil).one(t, row), ids: AnyVolatile{}}
}

// generate sets the generated columns of row to the values of their
// expressions. It returns the reasons of the errors that the evaluations can
// end with, and failed when an evaluation that the row needs fails or gives
// a value that its column does not hold.
func (r *tableRules) generate(b *Bound, row []Value) (fails Failures, failed bool, err error) {
	ev := rowEvaluator(b, r.t, row)
	for _, pos := range slices.Sorted(maps.Keys(r.generated)) {
		c := r.t.Columns[pos]
		o, err := ev.eval(r.generated[pos], c.Type)
		if err != nil {
			return 0, false, fmt.Errorf("the generated column %s: %w", c.Name, err)
		}
		fails |= o.fails
		if !o.ok {
			failed = true
			continue
		}
		v, err := StoreValue(o.v, c.Type)
		if se, ok := errors.AsType[*storeError](err); ok {
			fails, failed = fails|se.fail, true
			continue
		}
		if err != nil {
			return 0, false, fmt.Errorf("the generated column %s: %w", c.Name, err)
		}
		row[pos] = v
	}
	return fails, failed, nil
}

// check runs the CHECK constraints on row. It returns the reasons of the
// errors that the conditions can end with, and failed when a condition is
// FALSE or fails.
func (r *tableRules) check(b *Bound, row []Value) (fails Failures, failed bool, err error) {
	ev := rowEvaluator(b, r.t, row)
	for _, ck := range r.checks {
		o, err := ev.eval(ck.cond, boolType)
		if err != nil {
			return 0, false, fmt.Errorf("the CHECK constraint %s: %w", ck.name, err)
		}
		fails |= o.fails
		switch {
		case !o.ok:
			failed = true
		case o.v.Bool != nil && !*o.v.Bool:
			fails, failed = fails|FailCheck, true
		}
	}
	return fails, failed, nil
}

// complete sets the generated columns of row, and then runs the CHECK
// constraints on it, as a write of the row does. It returns the reasons of
// the errors that the row can end with, and failed when it fails.
func (r *tableRules) complete(b *Bound, row []Value) (fails Failures, failed bool, err error) {
	if fails, failed, err = r.generate(b, row); err != nil || failed {
		return fails, failed, err
	}
	f, failed, err := r.check(b, row)
	return fails | f, failed, err
}
