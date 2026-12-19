package exec

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/drain"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// insert runs the plan p of an INSERT. The count is the number of the rows.
//
// An INSERT writes each row before it takes the next, and reads its primary
// key through Get, so the transaction reads that the key does not exist. It
// checks the links of its rows after the last row, so a row can name a row
// that a later row of the statement inserts. An INSERT ... VALUES and an
// INSERT ... SELECT whose query streams (plan.Insert.StreamDirect) take each
// row as they write the one before: such a query reads no table, so it never
// reads a row of the statement itself, and the statement holds no row of the
// array beyond the row that it writes.
//
// Another INSERT ... SELECT runs its query to the end before it writes a
// row, so the query reads the rows as of the start of the statement, and
// never a row of the statement itself. It holds each row until it writes
// them, and counts it in its working memory.
//
// An error of a row of VALUES with two or more rows, or of a row of a query
// that gives one row for each element of an array (plan.Insert.RowIndexed),
// names the row by rowIndex. With RETURNING, a statement whose input rows
// have positions gives the position of the input row of each row that it
// returns.
//
// With ON ROW ERROR SKIP, the statement skips an input row whose
// evaluation, check, or write fails with an error of the row, as skipRows
// says, and writes the other rows: each row checks its unique constraints
// and its links when the statement writes it, through access.ApplyRow, so a
// row that fails leaves no write.
//
// After it writes a row, last_insert_value() of the transaction gives the
// row: an INSERT ... VALUES gives each row as it writes it, and an INSERT
// ... SELECT gives its last row after it wrote them all, so its query never
// reads a row of the statement through last_insert_value().
func (r *writeRun) insert(p *plan.Insert, env *bind.Env) (Result, error) {
	t := r.table(p.Table.TableRef)
	r.tx.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object)
	if err := r.fillTenant(&p.Table.Def.ColumnSchema, p.Table.Name, p.FillsTenant); err != nil {
		return Result{}, err
	}
	if p.OnConflict != nil {
		return r.upsert(p, env)
	}
	var checks access.Checks
	var written []access.Row
	var last []types.Value
	of := rowsOf(p)
	ret := r.returnedIndices(p)
	n := 0
	write := func(i int, values []types.Value) error {
		next, err := r.insertRow(p, values, env)
		if err != nil {
			return err
		}
		ch := access.Change{New: &next, N: i}
		if p.OnRowErrorSkip {
			err = access.ApplyRow(r.tx, r.acct, &t, of, ch)
		} else {
			err = checks.Apply(r.tx, r.acct, &t, of, ch)
		}
		if err != nil {
			return err
		}
		r.forget()
		if p.Source == nil {
			r.inserts.Record(t.Def, next.Values)
		}
		last = next.Values
		if p.Items != nil {
			if err := r.acct.Hold(account.RowMemorySize(next.Size(), next.Values)); err != nil {
				return err
			}
			written = append(written, next)
			if err := ret.add(i); err != nil {
				return err
			}
		}
		n++
		return nil
	}
	var rowErrs []dberr.RowError
	var err error
	if p.OnRowErrorSkip {
		rowErrs, err = r.skipRows(p, env, write)
	} else if err = r.strictRows(p, env, write); err == nil {
		err = checks.Finish(r.tx, r.acct)
	}
	if err != nil {
		if p.ErrorRowIndexed {
			return Result{}, atRow(err)
		}
		return Result{}, err
	}
	if n > 0 {
		if p.Source != nil {
			r.inserts.Record(t.Def, last)
		}
		access.Wrote(r.tx, t)
	}
	res, err := r.returned(p.Returning, uint64(n), written, env)
	if err != nil {
		return Result{}, err
	}
	res.RowErrors, res.ReturnedRowIndices = rowErrs, ret.result()
	return res, nil
}

// rowsOf names the input rows of the INSERT of the plan p in the errors.
func rowsOf(p *plan.Insert) string {
	if p.Source != nil {
		return "the rows of the SELECT"
	}
	return "VALUES"
}

// strictRows gives each input row of the INSERT of the plan p to write,
// with its position, in their order, as insert says. An error of a row is
// an access.RowError of the row, and the first error stops the statement.
func (r *run) strictRows(p *plan.Insert, env *bind.Env, write func(int, []types.Value) error) error {
	n := 0
	next := func(values []types.Value) error {
		if err := write(n, values); err != nil {
			return &access.RowError{Row: n, Err: err}
		}
		n++
		return nil
	}
	switch {
	case p.Source == nil:
		for _, exprs := range p.Rows {
			if err := r.insertValues(exprs, n, env, next); err != nil {
				return err
			}
		}
		return nil
	case p.StreamDirect:
		return r.streamedRows(p.Source, env, next)
	default:
		return r.heldRows(p.Source, env, next)
	}
}

// skipRows gives each input row of the INSERT of the plan p, which has ON
// ROW ERROR SKIP, to apply, with its position, in their order, and returns
// the RowError of each row that the statement skips, in the order of the
// rows. An input row whose evaluation or apply fails with an error that ON
// ROW ERROR SKIP catches is skipped. Another error stops the statement: it
// is an access.RowError of the row.
//
// When the statement reads no subquery and no path, each row is evaluated
// and then applied before the next, so the statement holds one input row
// at a time. Otherwise, the expressions of a row could read the rows that
// the statement writes, so the statement evaluates every input row first,
// on the state at its start, and holds each row that passes until it
// applied them all, counted in its working memory. The RowErrors of the two
// passes merge in the order of the rows.
func (r *run) skipRows(p *plan.Insert, env *bind.Env, apply func(int, []types.Value) error) ([]dberr.RowError, error) {
	evaluated := rowErrorCollector{acct: r.acct}
	if len(p.Subqueries) == 0 && len(p.Paths) == 0 {
		err := r.eachInput(p, env, func(i int, values []types.Value, err error) error {
			if err == nil {
				err = apply(i, values)
			}
			if err != nil {
				return evaluated.Add(uint32(i), err)
			}
			return nil
		})
		return evaluated.recorded, err
	}
	held := r.acct.Scope()
	defer held.Release()
	type candidate struct {
		row    int
		values []types.Value
	}
	var candidates []candidate
	err := r.eachInput(p, env, func(i int, values []types.Value, err error) error {
		if err != nil {
			return evaluated.Add(uint32(i), err)
		}
		if err := held.Hold(account.RowMemorySize(0, values)); err != nil {
			return err
		}
		candidates = append(candidates, candidate{row: i, values: values})
		return nil
	})
	if err != nil {
		return nil, err
	}
	applied := rowErrorCollector{acct: r.acct}
	for _, c := range candidates {
		if err := apply(c.row, c.values); err != nil {
			if err := applied.Add(uint32(c.row), err); err != nil {
				return nil, &access.RowError{Row: c.row, Err: err}
			}
		}
	}
	return mergeRowErrors(evaluated.recorded, applied.recorded)
}

// eachInput evaluates each input row of the INSERT of the plan p, whose
// input rows have positions, and calls fn with its position and its values,
// or the error of its evaluation, in the order of the rows. It stops at the
// first error of fn, or of the rows of the query of p, and returns it as an
// access.RowError of the row.
func (r *run) eachInput(p *plan.Insert, env *bind.Env, fn func(int, []types.Value, error) error) error {
	if p.Source == nil {
		for i, exprs := range p.Rows {
			values, err := evalAll(exprs, nil, env)
			if err := fn(i, values, err); err != nil {
				return &access.RowError{Row: i, Err: err}
			}
		}
		return nil
	}
	proj, ok := p.Source.(*plan.Project)
	if !ok {
		return fmt.Errorf("the query of an INSERT whose input rows have positions is a %T, and no projection of the elements of an array", p.Source)
	}
	i := 0
	err := r.rows(proj.Input, env, nil, func(row []types.Value, _ int) (bool, error) {
		values, err := evalAll(proj.Items, row, env)
		if err := fn(i, values, err); err != nil {
			return false, err
		}
		i++
		return true, nil
	})
	if err != nil {
		return &access.RowError{Row: i, Err: err}
	}
	return nil
}

// evalAll returns the value of each expression of exprs for the row row.
func evalAll(exprs []bind.EvalExpr, row []types.Value, env *bind.Env) ([]types.Value, error) {
	values := make([]types.Value, len(exprs))
	for j, x := range exprs {
		v, err := x.Eval(row, env)
		if err != nil {
			return nil, err
		}
		values[j] = v
	}
	return values, nil
}

// returnedIndices returns the collector of the positions of the input rows
// of the rows that the INSERT of the plan p returns, or nil when p has no
// RETURNING, or its input rows have no positions.
func (r *run) returnedIndices(p *plan.Insert) *returnedIndicesCollector {
	if !p.RowIndexed || p.Items == nil {
		return nil
	}
	return &returnedIndicesCollector{acct: r.acct, indices: []uint32{}}
}

// add records i, the position of the input row of the next row that the
// statement returns, when c is not nil.
func (c *returnedIndicesCollector) add(i int) error {
	if c == nil {
		return nil
	}
	return c.Add(uint32(i))
}

// result returns the positions that c recorded, or nil when c is nil.
func (c *returnedIndicesCollector) result() []uint32 {
	if c == nil {
		return nil
	}
	return c.indices
}

// heldRows runs the query q to the end, and then gives each row of its
// result to write, in their order. It holds the rows until write took them
// all, and counts them in the working memory of the statement. An error of
// a row of q is an access.RowError of the row.
func (r *run) heldRows(q plan.Node, env *bind.Env, write func([]types.Value) error) error {
	held := r.acct.Scope()
	defer held.Release()
	var rows [][]types.Value
	err := r.rows(q, env, nil, func(values []types.Value, _ int) (bool, error) {
		if err := held.Hold(account.RowMemorySize(0, values)); err != nil {
			return false, err
		}
		rows = append(rows, slices.Clone(values))
		return true, nil
	})
	if err != nil {
		return &access.RowError{Row: len(rows), Err: err}
	}
	for _, values := range rows {
		if err := write(values); err != nil {
			return err
		}
	}
	return nil
}

// streamedRows gives each row of the query q to write as q gives it. An
// error of a row of q is an access.RowError of the row.
func (r *run) streamedRows(q plan.Node, env *bind.Env, write func([]types.Value) error) error {
	n := 0
	err := r.rows(q, env, nil, func(values []types.Value, _ int) (bool, error) {
		if err := write(values); err != nil {
			return false, err
		}
		n++
		return true, nil
	})
	if _, ok := errors.AsType[*access.RowError](err); err != nil && !ok {
		return &access.RowError{Row: n, Err: err}
	}
	return err
}

// insertValues evaluates the expressions exprs of a row of VALUES, and
// writes the row with write. An error of an expression is an
// access.RowError of the row n.
func (r *run) insertValues(exprs []bind.EvalExpr, n int, env *bind.Env, write func([]types.Value) error) error {
	values, err := evalAll(exprs, nil, env)
	if err != nil {
		return &access.RowError{Row: n, Err: err}
	}
	return write(values)
}

// atRow returns err with rowIndex, as bind.AtRow does, when it is an
// access.RowError, which names the input row of a statement. An error of a
// check after the last row names the row that owed the check.
func atRow(err error) error {
	if re, ok := errors.AsType[*access.RowError](err); ok {
		return bind.AtRow(err, re.Row)
	}
	return err
}

// insertRow returns the row that an INSERT writes for the values of its
// targets, values, with the tenant ID of the transaction when the INSERT
// fills the tenant column. A column that the INSERT does not write gets its
// DEFAULT, evaluated for the row, or else NULL. An AUTO_INCREMENT column
// that the INSERT does not write gets the next number of its counter, and
// one that it writes raises its counter to the value. Each generated column
// then gets the value of its expression for the row. It fails with
// CHECK_VIOLATION when the row breaks a CHECK constraint of the table.
func (r *writeRun) insertRow(p *plan.Insert, values []types.Value, env *bind.Env) (access.Row, error) {
	t := r.table(p.Table.TableRef)
	row, err := r.filledRow(p, values, env)
	if err != nil {
		return access.Row{}, err
	}
	next, err := encodeRow(t, row, p.Generated, env)
	if err != nil {
		return access.Row{}, err
	}
	return next, checkRow(p.Table, next.Values, env)
}

// filledRow returns the values of the row that an INSERT writes for the
// values of its targets, values, before its generated columns: with the
// tenant ID of the transaction when the INSERT fills the tenant column, the
// DEFAULT of each column that the INSERT does not write, evaluated for the
// row, and the next number of each AUTO_INCREMENT column that it does not
// write.
func (r *writeRun) filledRow(p *plan.Insert, values []types.Value, env *bind.Env) ([]types.Value, error) {
	t := r.table(p.Table.TableRef)
	row := make([]types.Value, len(t.Def.Columns))
	for j, v := range values {
		row[p.Targets[j]] = v
	}
	if p.FillsTenant {
		row[p.Targets[len(p.Targets)-1]] = r.tenantFill
	}
	for _, d := range p.Defaults {
		v, err := d.Value.Eval(nil, env)
		if err != nil {
			return nil, err
		}
		row[d.Pos] = v
	}
	if err := r.number(t, p.AutoIncrement, row); err != nil {
		return nil, err
	}
	return row, nil
}

// number gives each AUTO_INCREMENT column of auto in the row row of the
// table t its value: the next number of its counter, for a column that the
// statement does not write. A value that the statement writes raises the
// counter to it. The counter of a table with a tenant column is the counter
// of the tenant of the row, so the row has its tenant column already. The
// number is not a read of the transaction. It fails with VALUE_OUT_OF_RANGE
// when the counter gave the largest value of the type of the column.
func (r *writeRun) number(t access.Table, auto []bind.AutoColumn, row []types.Value) error {
	for _, a := range auto {
		col := t.Def.Columns[a.Pos]
		raise, ok := access.Raises(col, row[a.Pos])
		if a.Written && !ok {
			continue
		}
		m, err := access.Counter(t, col, row)
		if err != nil {
			return err
		}
		limit := access.CounterLimit(col)
		if a.Written {
			if err := r.tx.RaiseCounter(m, limit, raise); err != nil {
				return err
			}
			continue
		}
		n, err := r.tx.TakeNumber(m, limit)
		switch {
		case err != nil:
			return err
		case n == 0:
			return access.CounterFull(t, col)
		}
		row[a.Pos] = access.Number(col, n)
	}
	return nil
}

// encodeRow sets each generated column of generated in the row row of the
// table t to the value of its expression for row, and returns the row as
// access.Encode does. The expression of a generated column reads no
// generated column, so the order of generated does not matter.
func encodeRow(t access.Table, row []types.Value, generated []bind.ColumnExpr, env *bind.Env) (access.Row, error) {
	for _, g := range generated {
		v, err := g.Value.Eval(row, env)
		if err != nil {
			return access.Row{}, err
		}
		row[g.Pos] = v
	}
	return access.Encode(t, row)
}

// update runs the plan p of an UPDATE. It reads the range of the scan
// through Scan, and changes each row for which WHERE holds and that ORDER
// BY and LIMIT take (writtenRows), in the order of ORDER BY. The expressions
// of SET read the values of the row before the statement. A row whose
// primary key changes moves to its new key. The primary key stays unique
// over the statement as a whole: the statement first removes the rows that
// move, and then writes them, so that a row can take the key that another
// row of the statement leaves. The count is the number of the rows for
// which WHERE holds, also those whose values do not change. The statement
// holds each change until it writes them, and counts the row before and the
// row after in its working memory. Each generated column gets the value of
// its expression for the row after SET. A value that SET writes to an
// AUTO_INCREMENT column raises its counter. An assignment whose OPTIONAL
// item the request omits keeps the value of its column. When the request
// omits every assignment, the statement writes nothing: it counts the rows
// for which WHERE holds, and RETURNING reads them as they are.
func (r *writeRun) update(p *plan.Update, env *bind.Env) (Result, error) {
	t := r.table(p.Scan.Table.TableRef)
	set := usedAssignments(p.Optional, env)
	if len(set) == 0 {
		return r.matched(p, env)
	}
	auto := usedAutoColumns(p.AutoIncrement, p.Targets, set)
	var changes []access.Change
	err := r.writtenRows(&p.Scan, p.Where, p.Written, env, func(old access.Row, size int) error {
		row := slices.Clone(old.Values)
		if err := assign(row, old.Values, p.Targets, p.Values, set, env); err != nil {
			return err
		}
		if err := r.number(t, auto, row); err != nil {
			return err
		}
		next, err := encodeRow(t, row, p.Generated, env)
		if err != nil {
			return err
		}
		if err := checkRow(p.Scan.Table, next.Values, env); err != nil {
			return err
		}
		if err := r.acct.Hold(account.RowMemorySize(size, old.Values) + account.RowMemorySize(next.Size(), next.Values)); err != nil {
			return err
		}
		changes = append(changes, access.Change{Old: &old, New: &next, N: len(changes)})
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if err := access.Apply(r.tx, r.acct, &t, "the rows that the statement changes", changes...); err != nil {
		return Result{}, err
	}
	r.forget()
	if len(changes) > 0 {
		access.Wrote(r.tx, t)
	}
	written := make([]access.Row, len(changes))
	for i, c := range changes {
		written[i] = *c.New
	}
	return r.returned(p.Returning, uint64(len(changes)), written, env)
}

// matched runs the plan p of an UPDATE whose request omits every
// assignment of SET: it reads the rows for which WHERE holds and that ORDER
// BY and LIMIT take, as update does, and writes nothing. The count is the
// number of those rows. With RETURNING, the statement holds each row until
// it ends, and counts it in its working memory.
func (r *run) matched(p *plan.Update, env *bind.Env) (Result, error) {
	var rows []access.Row
	n := uint64(0)
	err := r.writtenRows(&p.Scan, p.Where, p.Written, env, func(old access.Row, size int) error {
		n++
		if p.Items == nil {
			return nil
		}
		if err := r.acct.Hold(account.RowMemorySize(size, old.Values)); err != nil {
			return err
		}
		rows = append(rows, old)
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	return r.returned(p.Returning, n, rows, env)
}

// usedAssignments returns the indexes of the assignments of SET that a run
// in env uses, in their order: each assignment without OPTIONAL, and each
// whose OPTIONAL item the request sends.
func usedAssignments(optional []opt.Val[bind.OptionalID], env *bind.Env) []int {
	set := make([]int, 0, len(optional))
	for i, item := range optional {
		if id, ok := item.Get(); !ok || !env.Omitted.Omitted(id) {
			set = append(set, i)
		}
	}
	return set
}

// usedAutoColumns returns the AUTO_INCREMENT columns of auto that the
// assignments set of SET write, with the positions targets.
func usedAutoColumns(auto []bind.AutoColumn, targets, set []int) []bind.AutoColumn {
	if len(set) == len(targets) {
		return auto
	}
	return slices.DeleteFunc(slices.Clone(auto), func(a bind.AutoColumn) bool {
		return !slices.ContainsFunc(set, func(i int) bool { return targets[i] == a.Pos })
	})
}

// assign sets in row the value of each assignment of set, an index in
// targets and values, for the row src that the expressions read. It does
// not evaluate the expressions of the other assignments.
func assign(row, src []types.Value, targets []int, values []bind.EvalExpr, set []int, env *bind.Env) error {
	for _, i := range set {
		v, err := values[i].Eval(src, env)
		if err != nil {
			return err
		}
		row[targets[i]] = v
	}
	return nil
}

// delete runs the plan p of a DELETE. It reads the range of the scan through
// Scan, and removes each row for which WHERE holds and that ORDER BY and
// LIMIT take (writtenRows), in the order of ORDER BY. The count is the
// number of the rows that it removes. The statement holds each row that it
// removes until it writes them, and counts it in its working memory.
func (r *writeRun) delete(p *plan.Delete, env *bind.Env) (Result, error) {
	t := r.table(p.Scan.Table.TableRef)
	var removed []access.Change
	err := r.writtenRows(&p.Scan, p.Where, p.Written, env, func(old access.Row, size int) error {
		if err := r.acct.Hold(account.RowMemorySize(size, old.Values)); err != nil {
			return err
		}
		removed = append(removed, access.Change{Old: &old, N: len(removed)})
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if err := access.Apply(r.tx, r.acct, &t, "the rows that the statement removes", removed...); err != nil {
		return Result{}, err
	}
	r.forget()
	if len(removed) > 0 {
		access.Wrote(r.tx, t)
	}
	written := make([]access.Row, len(removed))
	for i, c := range removed {
		written[i] = *c.Old
	}
	return r.returned(p.Returning, uint64(len(removed)), written, env)
}

// writtenRows calls fn with each row of the scan s for which where holds and
// that w takes, with its size, in the order of w. It evaluates LIMIT once,
// before it reads a row: LIMIT 0 reads no row.
//
// Without w.Sort, it calls fn as the scan gives each row, and stops the
// scan after the last row that LIMIT takes, so that the read of the scan
// ends at that row. A scan in the order of bitmap indexes then reads the
// candidates of no more rows than LIMIT takes, as under the Limit of a
// SELECT.
//
// With w.Sort, it holds the first rows of the order of w.Sort that LIMIT
// takes, or every row without LIMIT, in a topHeap, and calls fn for each of
// them only after the scan ends: fn runs for no row that LIMIT does not
// take. The working memory counts the rows that the topHeap holds until the
// last call of fn returns.
func (r *run) writtenRows(s *plan.Scan, where opt.Val[bind.EvalExpr], w plan.Written, env *bind.Env, fn func(old access.Row, size int) error) error {
	limit, err := count(w.Limit, env)
	if err != nil || limit == 0 {
		return err
	}
	if w.Sort != nil {
		type candidate struct {
			row  access.Row
			size int
		}
		scope := r.acct.Scope()
		defer scope.Release()
		top := newTopHeap[candidate](r, w.Sort, limit, scope)
		err := r.scanWhere(s, where, env, func(row access.Row, size int) (bool, error) {
			return true, top.offer(candidate{row: row, size: size}, row.Values, size, env)
		})
		if err != nil {
			return err
		}
		rows, err := top.sorted()
		if err != nil {
			return err
		}
		for _, c := range rows {
			if err := fn(c.item.row, c.item.size); err != nil {
				return err
			}
		}
		return nil
	}
	if limit > 0 && s.Bitmap != nil && len(s.Bitmap.OrderBy) > 0 {
		_, hasWhere := where.Get()
		r.wants[s] = scanWant{n: uint64(limit), residual: hasWhere && !s.Bitmap.Exact}
		defer delete(r.wants, s)
	}
	return r.scanWhere(s, where, env, func(row access.Row, size int) (bool, error) {
		if err := fn(row, size); err != nil {
			return false, err
		}
		if limit > 0 {
			limit--
		}
		return limit != 0, nil
	})
}

// returned returns the result of a statement that wrote the rows rows, with
// the count n. With RETURNING, ret, the result has a row for each row of
// rows, in their order: the values of the items of ret for the row. The
// statement evaluates them after it wrote every row, and holds each row of
// the result in its working memory, as the rows of a SELECT.
func (r *run) returned(ret plan.Returning, n uint64, rows []access.Row, env *bind.Env) (Result, error) {
	if ret.Items == nil {
		return Result{Count: n}, nil
	}
	res := collected{acct: r.acct, columns: ret.Columns, rows: [][]types.Value{}}
	for _, row := range rows {
		values := make([]types.Value, len(ret.Items))
		for j, x := range ret.Items {
			v, err := x.Eval(row.Values, env)
			if err != nil {
				return Result{}, err
			}
			values[j] = v
		}
		if err := res.Row(values); err != nil {
			return Result{}, err
		}
		if err := r.acct.Pass(0); err != nil {
			return Result{}, err
		}
	}
	return Result{Count: n, Columns: res.columns, Rows: res.rows}, nil
}

// truncateTable runs the plan p of a TRUNCATE TABLE. It removes the rows of
// the tenant of the transaction, or every row of a table without a tenant
// column. It removes them as ranges of keys, so it reads no row, and holds
// none. The rows that the transaction writes after it stay. The statement
// has no count.
func (r *writeRun) truncateTable(p *plan.TruncateTable) (Result, error) {
	t := r.table(p.Table.TableRef)
	r.tx.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object)
	if err := access.TruncateTable(r.tx, t); err != nil {
		return Result{}, err
	}
	access.Wrote(r.tx, t)
	return Result{}, nil
}

// setAutoIncrement runs the plan p of a SET AUTO_INCREMENT. It raises the
// counter of the column of the tenant of the transaction, or of the table
// without a tenant column, to the value of the expression at the commit:
// the counter of the leader stays as it is until then, so a transaction
// that does not commit raises nothing. The value 0 raises no counter. It
// reads no row and no counter. It requires the table and the column at the
// commit, also with the value 0, as a write of the column does, so a change
// of the table that drops the table or the column fails the commit with
// OBJECT_NOT_FOUND. A transaction that raises no counter and writes nothing
// else commits nothing, and has no such check. The statement has no count.
func (r *writeRun) setAutoIncrement(p *plan.SetAutoIncrement, env *bind.Env) (Result, error) {
	t := r.table(p.Table.TableRef)
	r.tx.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object)
	access.Wrote(r.tx, t)
	col := t.Def.Columns[p.Pos]
	v, err := p.Value.Eval(nil, env)
	if err != nil {
		return Result{}, err
	}
	n, err := access.Floor(t, col, v)
	if err != nil || n == 0 {
		return Result{}, err
	}
	m, err := access.TenantCounter(t, col)
	if err != nil {
		return Result{}, err
	}
	return Result{}, r.tx.RaiseOnCommit(m, access.CounterLimit(col), n)
}

// purgeTenant runs the plan p of a PURGE TENANT. It removes the rows of the
// tenant of the transaction in each table of its tenant type with a tenant
// column that exists at the commit, as ranges of keys, and the events and
// the outbox of the tenant, so it reads no row and no event, and uses no
// table. The rows that the transaction writes after it stay. Without FORCE,
// it first fails with TENANT_NOT_DRAINED when the tenant has events that
// are not finished, as Tx.CheckDrained says; the commit checks them again.
// The statement has no count.
func (r *writeRun) purgeTenant(p *plan.PurgeTenant) (Result, error) {
	id := r.tx.Tenant()
	if _, ok := id.Get(); !ok {
		return Result{}, errors.New("PURGE TENANT runs in a transaction without a tenant")
	}
	if !p.Force {
		if err := drain.Check(r.tx, r.tx.Catalog(), r.tx.UncommittedDrainOps(), id); err != nil {
			return Result{}, err
		}
	}
	if err := r.tx.DeleteRanges(access.PurgeTenant(id)); err != nil {
		return Result{}, err
	}
	r.tx.PurgeStreams(id, p.Force)
	return Result{}, nil
}

// createTable runs the plan p of a CREATE TABLE. The table gets an object ID
// that the instance never gave, which is not a read of the transaction, so
// two transactions that create tables of other names at the same time do
// not conflict. DDL has no count.
func (r *writeRun) createTable(p *plan.CreateTable) (Result, error) {
	id, err := r.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.SetID(id)
	if err := ddl.CreateTable(r.tx, p.Namespace, p.Name, p.Full, def); err != nil {
		return Result{}, err
	}
	return Result{}, nil
}
