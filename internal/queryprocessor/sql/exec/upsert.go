package exec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// An INSERT ... ON CONFLICT decides its rows one by one, in their order. It
// builds each row as INSERT does, with its defaults, its numbers, its
// generated columns, and the checks of its values and of its CHECK
// constraints, and then reads the row of the table that the row conflicts
// with, through access.Conflict. It inserts a row that conflicts with no
// row. DO NOTHING leaves a row that conflicts, and DO UPDATE changes the
// row of the table with the row as excluded. A row can conflict with a row
// that an earlier row of the statement wrote, so the statement writes each
// row before it decides the next. It checks the links of its rows at its
// end, as INSERT ... VALUES does.
//
// DO UPDATE changes a row of the table at most once in a statement. A row
// that conflicts with a row that the statement inserted or changed fails
// the statement: which of the two rows the table would keep would depend
// on the order of the rows, which a query does not give.

// upserted is what an INSERT ... ON CONFLICT keeps of the rows that it
// wrote, up to its end.
type upserted struct {
	checks access.Checks
	// keys holds the key of each row that the statement inserted or
	// changed, when it has DO UPDATE.
	keys map[string]bool
	// rows holds the rows that the statement wrote, in their order, when it
	// has RETURNING, and n counts them.
	rows []access.Row
	n    uint64
	// wrote is true when the statement wrote a row.
	wrote bool
}

// upsert runs the plan p of an INSERT ... ON CONFLICT. The count is the
// number of the rows that it inserted and changed. It takes its rows as
// insert does: an INSERT ... SELECT whose query does not stream runs its
// query to the end before it decides a row, and holds each row of the query
// until the statement decided them all. An error of a row names it by
// rowIndex as insert says. last_insert_value() of the transaction gives the
// last row that the statement inserted: an INSERT ... VALUES gives each row
// as it inserts it, and an INSERT ... SELECT gives its last row after it
// decided them all.
func (r *run) upsert(p *plan.Insert, env *bind.Env) (Result, error) {
	t := r.table(p.Table.TableRef)
	u := upserted{}
	if p.OnConflict.Update != nil {
		u.keys = map[string]bool{}
	}
	of, indexed := "VALUES", len(p.Rows) > 1
	if p.Source != nil {
		of, indexed = "the rows of the SELECT", p.RowIndexed
	}
	var last []types.Value
	n := 0
	decide := func(values []types.Value) error {
		row, err := r.insertRow(p, values, env)
		if err != nil {
			return &access.RowError{Row: n, Err: err}
		}
		inserted, err := r.upsertRow(p, &t, &u, row, n, of, env)
		if err != nil {
			return &access.RowError{Row: n, Err: err}
		}
		if inserted {
			if p.Source == nil {
				r.tx.Inserted(t.Def, row.Values)
			}
			last = row.Values
		}
		n++
		return nil
	}
	var err error
	switch {
	case p.Source == nil:
		for _, exprs := range p.Rows {
			if err = r.insertValues(exprs, n, env, decide); err != nil {
				break
			}
		}
	case p.StreamDirect:
		err = r.streamedRows(p.Source, env, decide)
	default:
		err = r.heldRows(p.Source, env, decide)
	}
	if err == nil {
		err = u.checks.Finish(r.tx, r.acct)
	}
	if err != nil {
		if indexed {
			return Result{}, atRow(err)
		}
		return Result{}, err
	}
	if p.Source != nil && last != nil {
		r.tx.Inserted(t.Def, last)
	}
	if u.wrote {
		access.Wrote(r.tx, t)
	}
	return r.returned(p.Returning, u.n, u.rows, env)
}

// upsertRow decides the row row of an INSERT ... ON CONFLICT into the table
// t, the row n of of, and keeps what it wrote in u. It inserts the row when
// the row conflicts with no row of t on a key of ON CONFLICT, and reports
// whether it did. A key that holds a row for the row ends the search, in
// the order of the keys. With such a row, DO NOTHING writes nothing, and DO
// UPDATE changes that row when its WHERE holds for the row of t and the row
// as excluded. A value that SET writes to an AUTO_INCREMENT column raises
// its counter. An assignment whose OPTIONAL item the request omits keeps
// the value of its column; when the request omits every assignment, DO
// UPDATE writes nothing, and counts the row of t as it is. Each generated column of the row after SET gets the value of
// its expression, and the row then meets the CHECK constraints of t.
func (r *run) upsertRow(p *plan.Insert, t *access.Table, u *upserted, row access.Row, n int, of string, env *bind.Env) (bool, error) {
	var old access.Row
	found := false
	for _, k := range p.OnConflict.Keys {
		var err error
		if old, found, err = access.Conflict(r.tx, r.acct, *t, k, row); err != nil {
			return false, err
		}
		if found {
			break
		}
	}
	if !found {
		if err := u.checks.Apply(r.tx, r.acct, t, of, access.Change{New: &row, N: n}); err != nil {
			return false, err
		}
		r.forget()
		u.wrote = true
		return true, u.add(r, p, row)
	}
	set := p.OnConflict.Update
	if set == nil {
		return false, nil
	}
	if u.keys[string(old.Key())] {
		//msgcheck:allow the message holds the name of a table; which is built from constants and numbers
		return false, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the row %d of %s conflicts with a row of the table %s that the statement inserted or changed; DO UPDATE changes a row once in a statement, so give the rows of the statement distinct values in the columns of ON CONFLICT", n+1, of, t.Name))
	}
	both := append(slices.Clone(old.Values), row.Values...)
	ok, err := holds(set.Where, both, env)
	if err != nil || !ok {
		return false, err
	}
	used := usedAssignments(set.Optional, env)
	if len(used) == 0 {
		return false, u.add(r, p, old)
	}
	values := slices.Clone(old.Values)
	if err := assign(values, both, set.Targets, set.Values, used, env); err != nil {
		return false, err
	}
	if err := r.number(*t, usedAutoColumns(set.AutoIncrement, set.Targets, used), values); err != nil {
		return false, err
	}
	next, err := encodeRow(*t, values, p.Generated, env)
	if err != nil {
		return false, err
	}
	if err := checkRow(p.Table, next.Values, env); err != nil {
		return false, err
	}
	if err := u.checks.Apply(r.tx, r.acct, t, of, access.Change{Old: &old, New: &next, N: n}); err != nil {
		return false, err
	}
	r.forget()
	u.wrote = true
	return false, u.add(r, p, next)
}

// add keeps the row row, which the statement of the plan p wrote, and
// counts it. It counts what it keeps in the working memory of the
// statement.
func (u *upserted) add(r *run, p *plan.Insert, row access.Row) error {
	u.n++
	if u.keys != nil {
		if err := r.acct.Hold(len(row.Key())); err != nil {
			return err
		}
		u.keys[string(row.Key())] = true
	}
	if p.Items == nil {
		return nil
	}
	if err := r.acct.Hold(account.RowMemorySize(row.Size(), row.Values)); err != nil {
		return err
	}
	u.rows = append(u.rows, row)
	return nil
}
