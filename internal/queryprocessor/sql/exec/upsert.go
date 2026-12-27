package exec

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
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
// with, through rowwrite.Conflict. It inserts a row that conflicts with no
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

// upsertOutcome classifies a row accepted by an INSERT ... ON CONFLICT.
type upsertOutcome uint8

const (
	upsertInserted upsertOutcome = iota
	upsertUpdated
	upsertBackfillOnly
	upsertUnchanged
)

// upserted is what an INSERT ... ON CONFLICT keeps of the rows that it
// accepted, up to its end.
type upserted struct {
	acct   *account.Statement
	checks rowwrite.Checks
	// keys holds the key of each row that the statement inserted or
	// matched for DO UPDATE, when it has DO UPDATE.
	keys map[string]bool
	// rows holds the rows that the statement accepted, in their order, when
	// it has RETURNING.
	rows []codec.Row
	// inserted counts newly inserted rows, matched counts conflicted rows
	// that passed DO UPDATE WHERE (including unchanged rows), and changed
	// counts inserted rows plus DO UPDATE rows whose stored values changed.
	inserted uint64
	matched  uint64
	changed  uint64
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
// says.
func (d *tableDML) upsert(p *plan.Insert, fill opt.Val[types.Value], env *bind.Env) (Result, error) {
	t := d.tables.table(p.Table.TableRef)
	if isMixedUpsert(p, env) {
		return newMixedUpsert(d, p, fill, t, env).execute()
	}
	u := upserted{acct: d.acct, returned: newReturnedIndices(d.acct, p)}
	if p.OnConflict.Update != nil {
		u.keys = map[string]bool{}
	}
	var used []int
	need := codec.None()
	if set := p.OnConflict.Update; set != nil {
		used = usedAssignments(set.Optional, env)
		need = upsertOldNeed(p, used, t, env)
	}
	of := rowsOf(p)
	var pending pendingRaises
	decide := func(i int, values []types.Value) error {
		var insertRaises pendingRaises
		row, err := d.insertRow(p, fill, values, env, &insertRaises)
		if err != nil {
			return err
		}
		return d.upsertRow(p, &t, &u, row, i, of, used, need, env, insertRaises, &pending, &pending)
	}
	rowErrs, err := insertRowPipeline(p).run(d.rows, env, decide)
	if err == nil {
		// Under ON ROW ERROR SKIP, ApplyRow checks each row immediately so
		// u.checks remains empty and Finish is a no-op.
		err = u.checks.Finish(d.tx, d.acct)
	}
	if err == nil && !p.OnRowErrorSkip {
		err = pending.apply(d.tx)
	}
	if err != nil {
		if p.ErrorRowIndexed {
			return Result{}, atRow(err)
		}
		return Result{}, err
	}
	if u.wrote {
		rowwrite.Wrote(d.tx, t)
	}
	counts := Result{ChangedCount: opt.Some(u.changed)}
	if p.OnConflict.Update != nil {
		counts = Result{
			MatchedCount: opt.Some(u.matched),
			ChangedCount: opt.Some(u.changed),
		}
	}
	res, err := returnedRows(d.acct, p.Returning, counts, u.rows, env)
	if err != nil {
		return Result{}, err
	}
	res.RowErrors, res.ReturnedRowIndices = rowErrs, u.returned.result()
	return res, nil
}

// upsertRow decides the row row of an INSERT ... ON CONFLICT into the table
// t, the row n of of, and keeps what it accepted in u. It inserts the row when
// the row conflicts with no row of t on a key of ON CONFLICT. A key that holds
// a row for the row ends the search, in the order of the keys. With such a
// row, DO NOTHING writes nothing, and DO UPDATE evaluates the assignments when
// its WHERE holds for the row of t and the row as excluded. Each generated
// column of the row after SET gets the value of its expression, and the row
// then meets the column and CHECK rules of t before change detection compares
// old and next with types.SameStoredValue. When the stored column values are
// unchanged, or when the request omits every assignment of SET, DO UPDATE
// emits no physical write and raises no AUTO_INCREMENT counter, while still
// recording the key in u.keys, counting the row as matched, and holding old
// for RETURNING. When at least one column changes, a value that SET writes to
// an AUTO_INCREMENT column raises its counter and the row is written and
// counted as both matched and changed.
//
// A row that DO UPDATE would change a second time fails the statement with
// INVALID_REQUEST, or, with ON ROW ERROR SKIP, fails with the
// UNIQUE_VIOLATION of the key of ON CONFLICT on which it conflicts, before
// WHERE: the statement then skips it, and the row of t keeps the values of
// its first change. With ON ROW ERROR SKIP, a row writes through
// rowwrite.ApplyRow, so a failure of the row after SET leaves the row of t as
// it was.
func (d *tableDML) upsertRow(p *plan.Insert, t *codec.Table, u *upserted, row codec.Row, n int, of dberr.ConstMsg, used []int, need codec.Need, env *bind.Env, insertRaises pendingRaises, insertTarget, updateTarget *pendingRaises) error {
	set := p.OnConflict.Update
	var old codec.KVRow
	var key catalog.Key
	found := false
	for _, k := range p.OnConflict.Keys {
		var err error
		if old, found, err = rowwrite.Conflict(d.tx, d.acct, *t, k, row, need); err != nil {
			return err
		}
		if found {
			key = k
			break
		}
	}
	if !found {
		if err := d.applyRow(p, t, u, of, rowwrite.Change{New: &row, N: n}); err != nil {
			return err
		}
		if p.OnRowErrorSkip {
			if err := insertRaises.apply(d.tx); err != nil {
				return err
			}
		} else {
			insertTarget.merge(insertRaises)
		}
		return u.add(p, row, n, upsertInserted)
	}
	if set == nil {
		return nil
	}
	if u.keys[string(old.Key())] {
		if p.OnRowErrorSkip {
			return changedTwice(*t, key, codec.RowName(n, of))
		}
		return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the row %d of %s conflicts with a row of the table %s that the statement inserted or changed; DO UPDATE changes a row once in a statement, so give the rows of the statement distinct values in the columns of ON CONFLICT", n+1, dberr.Const(of), t.NameIdent))
	}
	oldVals := old.Values()
	both := append(slices.Clone(oldVals), row.Values...)
	ok, err := holds(set.Where, both, env)
	if err != nil || !ok {
		return err
	}
	if len(used) == 0 {
		return u.add(p, old.Row(), n, upsertUnchanged)
	}
	values := slices.Clone(oldVals)
	written := make([]bool, len(t.Def.Columns))
	if err := assign(values, both, set.Targets, set.Values, used, env); err != nil {
		return err
	}
	for _, i := range used {
		written[set.Targets[i]] = true
	}
	filledWO, err := fillWriteOnlyDefaults(values, written, t.Def, old, set.WriteOnlyDefaults, env)
	if err != nil {
		return err
	}
	omit := writeOnlyOmitted(t.Def, old)
	look := access.CellLookup(d.src, d.acct)
	next, err := encodeRowOmitFrom(*t, old, values, written, p.Generated, omit, env, look)
	if err != nil {
		return err
	}
	if err := checkRow(p.Table, next.Values, env); err != nil {
		return err
	}
	if err := d.validateDeleteHooks(p.Table, *t, next, env); err != nil {
		return err
	}
	same, err := samePublicStoredRow(old, next, t.Def.Columns, look)
	if err != nil {
		return err
	}
	publicChanged := !same
	if !filledWO && !hasMissingWriteOnlyGen(t.Def, old) && !publicChanged {
		return u.add(p, old.Row(), n, upsertUnchanged)
	}
	var updateRaises pendingRaises
	if publicChanged {
		if err := d.number(*t, usedAutoColumns(set.AutoIncrement, set.Targets, used), next.Values, &updateRaises); err != nil {
			return err
		}
	}
	if err := d.applyRow(p, t, u, of, rowwrite.Change{Old: opt.Some(old), New: &next, N: n}); err != nil {
		return err
	}
	if p.OnRowErrorSkip {
		if err := updateRaises.apply(d.tx); err != nil {
			return err
		}
	} else {
		updateTarget.merge(updateRaises)
	}
	if !publicChanged {
		return u.add(p, old.Row(), n, upsertBackfillOnly)
	}
	return u.add(p, next, n, upsertUpdated)
}

// applyRow writes the change ch of the INSERT ... ON CONFLICT of the plan p
// into the table t: through rowwrite.ApplyRow with ON ROW ERROR SKIP, and
// otherwise through the checks of u, which keep the checks of the links
// until the end of the statement.
func (d *tableDML) applyRow(p *plan.Insert, t *codec.Table, u *upserted, of dberr.ConstMsg, ch rowwrite.Change) error {
	var err error
	if p.OnRowErrorSkip {
		err = rowwrite.ApplyRow(d.tx, d.acct, t, of, ch)
	} else {
		err = u.checks.Apply(d.tx, d.acct, t, of, ch)
	}
	if err != nil {
		return err
	}
	d.paths.forget()
	u.wrote = true
	return nil
}

// changedTwice returns the UNIQUE_VIOLATION error of the row which of an
// INSERT ... ON CONFLICT DO UPDATE with ON ROW ERROR SKIP that conflicts on
// the key k of the table t with a row that the statement inserted or
// changed.
func changedTwice(t codec.Table, k catalog.Key, which dberr.Msg) error {
	name := dberr.IdentOf(t.Def.PrimaryKey)
	if cid, ok := k.Unique(); ok {
		for _, c := range t.Def.Uniques {
			if c.ID == cid {
				name = dberr.IdentOf(c)
			}
		}
	}
	return dberr.NewMsg(reasons.UniqueViolation, dberr.Sprintf("%s conflicts on the constraint %s with a row of the table %s that the statement inserted or changed; DO UPDATE changes a row once in a statement", which, name, t.NameIdent),
		dberr.Field(reasons.MetadataObjectType, catalog.ObjectTable), dberr.FieldIdent(reasons.MetadataObjectName, t.NameIdent),
		dberr.FieldIdent(reasons.MetadataConstraint, name))
}

// add keeps the row row, which the statement of the plan p accepted for its
// input row i with outcome, and counts it. It counts what it keeps in the
// working memory of u.acct.
func (u *upserted) add(p *plan.Insert, row codec.Row, i int, outcome upsertOutcome) error {
	switch outcome {
	case upsertInserted:
		u.inserted++
		u.changed++
	case upsertUpdated:
		u.matched++
		u.changed++
	case upsertBackfillOnly, upsertUnchanged:
		u.matched++
	}
	if u.keys != nil {
		if err := u.acct.Hold(len(row.Key())); err != nil {
			return err
		}
		u.keys[string(row.Key())] = true
	}
	if p.Items == nil {
		return nil
	}
	if err := u.acct.Hold(account.RowMemorySize(row.Size(), row.Values)); err != nil {
		return err
	}
	u.rows = append(u.rows, row)
	return u.returned.add(i)
}
