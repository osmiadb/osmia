package exec

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
// end, as INSERT ... VALUES does, or with ON ROW ERROR SKIP as it writes
// each row.
//
// DO UPDATE changes a row of the table at most once in a statement. A row
// that conflicts with a row that the statement inserted or changed fails
// the statement: which of the two rows the table would keep would depend
// on the order of the rows, which a query does not give. With ON ROW ERROR
// SKIP, the rows have positions, so such a row fails alone, and the first
// change stays.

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
	// returned collects the position of the input row of each row of rows,
	// or is nil.
	returned *returnedIndicesCollector
}

// upsert runs the plan p of an INSERT ... ON CONFLICT. The count is the
// number of the rows that it inserted and changed. It takes its rows as
// insert does: an INSERT ... SELECT whose query does not stream runs its
// query to the end before it decides a row, and holds each row of the query
// until the statement decided them all. An error of a row names it by
// rowIndex as insert says, and ON ROW ERROR SKIP skips a row as insert
// says. last_insert_value() of the transaction gives the last row that the
// statement inserted: an INSERT ... VALUES gives each row as it inserts it,
// and an INSERT ... SELECT gives its last row after it decided them all.
func (r *writeRun) upsert(p *plan.Insert, env *bind.Env) (Result, error) {
	t := r.table(p.Table.TableRef)
	u := upserted{returned: r.returnedIndices(p)}
	if p.OnConflict.Update != nil {
		u.keys = map[string]bool{}
	}
	of := rowsOf(p)
	var last []types.Value
	decide := func(i int, values []types.Value) error {
		row, err := r.insertRow(p, values, env)
		if err != nil {
			return err
		}
		inserted, err := r.upsertRow(p, &t, &u, row, i, of, env)
		if err != nil {
			return err
		}
		if inserted {
			if p.Source == nil {
				r.inserts.Record(t.Def, row.Values)
			}
			last = row.Values
		}
		return nil
	}
	var rowErrs []dberr.RowError
	var err error
	if p.OnRowErrorSkip {
		rowErrs, err = insertRowPipeline(p).run(r.run, env, decide, nil)
	} else if _, err = insertRowPipeline(p).run(r.run, env, decide, nil); err == nil {
		err = u.checks.Finish(r.tx, r.acct)
	}
	if err != nil {
		if p.ErrorRowIndexed {
			return Result{}, atRow(err)
		}
		return Result{}, err
	}
	if p.Source != nil && last != nil {
		r.inserts.Record(t.Def, last)
	}
	if u.wrote {
		access.Wrote(r.tx, t)
	}
	res, err := r.returned(p.Returning, u.n, u.rows, env)
	if err != nil {
		return Result{}, err
	}
	res.RowErrors, res.ReturnedRowIndices = rowErrs, u.returned.result()
	return res, nil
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
// UPDATE writes nothing, and counts the row of t as it is. Each generated
// column of the row after SET gets the value of its expression, and the row
// then meets the CHECK constraints of t.
//
// A row that DO UPDATE would change a second time fails the statement with
// INVALID_REQUEST, or, with ON ROW ERROR SKIP, fails with the
// UNIQUE_VIOLATION of the key of ON CONFLICT on which it conflicts, before
// WHERE: the statement then skips it, and the row of t keeps the values of
// its first change. With ON ROW ERROR SKIP, a row writes through
// access.ApplyRow, so a failure of the row after SET leaves the row of t as
// it was.
func (r *writeRun) upsertRow(p *plan.Insert, t *access.Table, u *upserted, row access.Row, n int, of string, env *bind.Env) (bool, error) {
	var old access.Row
	var key catalog.Key
	found := false
	for _, k := range p.OnConflict.Keys {
		var err error
		if old, found, err = access.Conflict(r.tx, r.acct, *t, k, row); err != nil {
			return false, err
		}
		if found {
			key = k
			break
		}
	}
	if !found {
		if err := r.applyRow(p, t, u, of, access.Change{New: &row, N: n}); err != nil {
			return false, err
		}
		return true, u.add(r.run, p, row, n)
	}
	set := p.OnConflict.Update
	if set == nil {
		return false, nil
	}
	if u.keys[string(old.Key())] {
		if p.OnRowErrorSkip {
			return false, changedTwice(*t, key, access.RowName(n, of))
		}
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
		return false, u.add(r.run, p, old, n)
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
	if err := r.applyRow(p, t, u, of, access.Change{Old: &old, New: &next, N: n}); err != nil {
		return false, err
	}
	return false, u.add(r.run, p, next, n)
}

// applyRow writes the change ch of the INSERT ... ON CONFLICT of the plan p
// into the table t: through access.ApplyRow with ON ROW ERROR SKIP, and
// otherwise through the checks of u, which keep the checks of the links
// until the end of the statement.
func (r *writeRun) applyRow(p *plan.Insert, t *access.Table, u *upserted, of string, ch access.Change) error {
	var err error
	if p.OnRowErrorSkip {
		err = access.ApplyRow(r.tx, r.acct, t, of, ch)
	} else {
		err = u.checks.Apply(r.tx, r.acct, t, of, ch)
	}
	if err != nil {
		return err
	}
	r.forget()
	u.wrote = true
	return nil
}

// changedTwice returns the UNIQUE_VIOLATION error of the row which of an
// INSERT ... ON CONFLICT DO UPDATE with ON ROW ERROR SKIP that conflicts on
// the key k of the table t with a row that the statement inserted or
// changed.
func changedTwice(t access.Table, k catalog.Key, which string) error {
	name := t.Def.PrimaryKey.Name
	if k.Kind != catalog.PrimaryKeyKind {
		for _, c := range t.Def.Uniques {
			if uint32(c.ID) == k.ID {
				name = c.Name
			}
		}
	}
	//msgcheck:allow the message and the metadata hold the names of a table and a constraint, which the rule allows; which is built from constants and numbers
	return dberr.New(reasons.UniqueViolation, fmt.Sprintf("%s conflicts on the constraint %s with a row of the table %s that the statement inserted or changed; DO UPDATE changes a row once in a statement", which, name, t.Name),
		//msgcheck:allow the name of a table is allowed in an error
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.Field(reasons.MetadataObjectName, t.Name),
		//msgcheck:allow the name of a constraint is allowed in an error
		dberr.Field(reasons.MetadataConstraint, name))
}

// add keeps the row row, which the statement of the plan p wrote for its
// input row i, and counts it. It counts what it keeps in the working memory
// of the statement.
func (u *upserted) add(r *run, p *plan.Insert, row access.Row, i int) error {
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
	return u.returned.add(i)
}
