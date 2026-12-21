package exec

import (
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/drain"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
// evaluation, check, or write fails with an error of the row, as rowPipeline
// says, and writes the other rows: each row checks its unique constraints
// and its links when the statement writes it, through access.ApplyRow, so a
// row that fails leaves no write.
func (r *writeRun) insert(p *plan.Insert, env *bind.Env) (Result, error) {
	t := r.table(p.Table.TableRef)
	r.tx.UseObject(t.Def.ID, catalog.KindTable, p.Table.Schema, p.Table.Object, p.Table.NameIdent)
	if err := r.fillTenant(&p.Table.Def.ColumnSchema, p.Table.NameIdent, p.FillsTenant); err != nil {
		return Result{}, err
	}
	if p.OnConflict != nil {
		return r.upsert(p, env)
	}
	var checks rowwrite.Checks
	var pending pendingRaises
	var written []codec.Row
	of := rowsOf(p)
	ret := r.returnedIndices(p)
	n := 0
	write := func(i int, values []types.Value) error {
		var rowRaises pendingRaises
		next, err := r.insertRow(p, values, env, &rowRaises)
		if err != nil {
			return err
		}
		ch := rowwrite.Change{New: &next, N: i}
		if p.OnRowErrorSkip {
			err = rowwrite.ApplyRow(r.tx, r.acct, &t, of, ch)
		} else {
			err = checks.Apply(r.tx, r.acct, &t, of, ch)
		}
		if err != nil {
			return err
		}
		if p.OnRowErrorSkip {
			if err := rowRaises.apply(r.tx); err != nil {
				return err
			}
		} else {
			pending.merge(rowRaises)
		}
		r.forget()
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
	rowErrs, err := insertRowPipeline(p).run(r.run, env, write)
	if err == nil {
		// Under ON ROW ERROR SKIP, ApplyRow checks each row immediately so
		// checks remains empty and Finish is a no-op.
		err = checks.Finish(r.tx, r.acct)
	}
	if err == nil && !p.OnRowErrorSkip {
		err = pending.apply(r.tx)
	}
	if err != nil {
		if p.ErrorRowIndexed {
			return Result{}, atRow(err)
		}
		return Result{}, err
	}
	if n > 0 {
		rowwrite.Wrote(r.tx, t)
	}
	res, err := r.returned(p.Returning, Result{ChangedCount: opt.Some(uint64(n))}, written, env)
	if err != nil {
		return Result{}, err
	}
	res.RowErrors, res.ReturnedRowIndices = rowErrs, ret.result()
	return res, nil
}

// rowsOf names the input rows of the INSERT of the plan p in the errors.
func rowsOf(p *plan.Insert) dberr.ConstMsg {
	if p.Source != nil {
		return "the rows of the SELECT"
	}
	return "VALUES"
}

// insertRowPipeline builds the rowPipeline for an INSERT or UPSERT statement.
// Under ON ROW ERROR SKIP, statements with no subqueries and no path
// expressions stream each row in one pass; otherwise all input rows are
// evaluated and buffered before any row is applied so evaluation never reads
// rows written by the same statement. Buffered rows count toward working
// memory.
func insertRowPipeline(p *plan.Insert) rowPipeline {
	var input rowInputSource
	if p.Source == nil {
		input = valuesRowSource{rows: p.Rows}
	} else {
		input = queryRowSource{node: p.Source}
	}
	var mode rowErrorMode = rowErrorStrict{bufferQuery: p.Source != nil && !p.StreamDirect}
	if p.OnRowErrorSkip {
		if len(p.Subqueries) == 0 && len(p.Paths) == 0 {
			mode = rowErrorSkipStream{}
		} else {
			mode = rowErrorSkipStaged{}
		}
	}
	return rowPipeline{input: input, errors: mode}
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

// atRow returns err with rowIndex, as bind.AtRow does, when it is an
// rowwrite.RowError, which names the input row of a statement. An error of a
// check after the last row names the row that owed the check.
func atRow(err error) error {
	if re, ok := errors.AsType[*rowwrite.RowError](err); ok {
		return bind.AtRow(err, re.Row)
	}
	return err
}

// insertRow returns the row that an INSERT writes for the values of its
// targets, values, with the tenant ID of the transaction when the INSERT
// fills the tenant column. A column that the INSERT does not write gets its
// DEFAULT, evaluated for the row, or else NULL. An AUTO_INCREMENT column
// that the INSERT does not write gets the next number of its counter, and
// one that it writes records its raise in raises so the caller applies
// RaiseOnCommit only after row checks succeed. Each generated column then
// gets the value of its expression for the row. It fails with CHECK_VIOLATION
// when the row breaks a CHECK constraint of the table.
func (r *writeRun) insertRow(p *plan.Insert, values []types.Value, env *bind.Env, raises *pendingRaises) (codec.Row, error) {
	t := r.table(p.Table.TableRef)
	row, err := r.fillDefaults(p, values, env)
	if err != nil {
		return codec.Row{}, err
	}
	if err := r.number(t, p.AutoIncrement, row, raises); err != nil {
		return codec.Row{}, err
	}
	next, err := encodeRow(t, row, p.Generated, env)
	if err != nil {
		return codec.Row{}, err
	}
	return next, checkRow(p.Table, next.Values, env)
}

// fillDefaults returns the values of the row that an INSERT writes for the
// values of its targets, values, before AUTO_INCREMENT numbering and generated
// columns: with the tenant ID of the transaction when the INSERT fills the
// tenant column and the DEFAULT of each omitted column evaluated once.
func (r *writeRun) fillDefaults(p *plan.Insert, values []types.Value, env *bind.Env) ([]types.Value, error) {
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
	return row, nil
}

// pendingRaise is a deferred RaiseOnCommit call for one counter.
type pendingRaise struct {
	mark  commitrequest.Mark
	limit uint64
	floor uint64
}

// pendingRaises collects the highest explicit AUTO_INCREMENT value per counter
// key so RaiseOnCommit runs only after row checks and deferred link checks
// succeed. Items stay in first-touch order for deterministic application.
type pendingRaises struct {
	byKey map[string]int
	items []pendingRaise
}

func (p *pendingRaises) add(m commitrequest.Mark, limit, floor uint64) {
	if p == nil {
		return
	}
	if p.byKey == nil {
		p.byKey = map[string]int{}
	}
	k := string(m.Key)
	if idx, ok := p.byKey[k]; ok {
		p.items[idx].floor = max(p.items[idx].floor, floor)
		p.items[idx].limit = limit
		return
	}
	p.byKey[k] = len(p.items)
	p.items = append(p.items, pendingRaise{mark: m, limit: limit, floor: floor})
}

func (p *pendingRaises) merge(other pendingRaises) {
	for _, it := range other.items {
		p.add(it.mark, it.limit, it.floor)
	}
}

func (p *pendingRaises) floorOf(key []byte) uint64 {
	if p == nil {
		return 0
	}
	if idx, ok := p.byKey[string(key)]; ok {
		return p.items[idx].floor
	}
	return 0
}

func (p *pendingRaises) apply(tx TableDMLContext) error {
	for _, it := range p.items {
		if err := tx.RaiseOnCommit(it.mark, it.limit, it.floor); err != nil {
			return err
		}
	}
	return nil
}

// number gives each AUTO_INCREMENT column of auto in the row row of the
// table t its value: the next number of its counter, for a column that the
// statement does not write. A value that the statement writes records its
// raise in raises so RaiseOnCommit runs after the row is accepted. The counter
// of a table with a tenant column is the counter of the tenant of the row, so
// the row has its tenant column already. The number is not a read of the
// transaction. It fails with VALUE_OUT_OF_RANGE when the counter gave the
// largest value of the type of the column.
func (r *writeRun) number(t codec.Table, auto []bind.AutoColumn, row []types.Value, raises *pendingRaises) error {
	for _, a := range auto {
		col := t.Def.Columns[a.Pos]
		raise, ok := rowwrite.Raises(col, row[a.Pos])
		if a.Written && !ok {
			continue
		}
		m, err := rowwrite.Counter(t, col, row)
		if err != nil {
			return err
		}
		limit := rowwrite.CounterLimit(col)
		if a.Written {
			raises.add(m, limit, raise)
			continue
		}
		n, err := r.tx.TakeNumber(m, limit)
		switch {
		case err != nil:
			return err
		case n == 0:
			return rowwrite.CounterFull(t, col)
		}
		row[a.Pos] = rowwrite.Number(col, n)
	}
	return nil
}

// encodeRow sets each generated column of generated in the row row of the
// table t to the value of its expression for row, and returns the row as
// codec.Encode does. The expression of a generated column reads no
// generated column, so the order of generated does not matter.
func encodeRow(t codec.Table, row []types.Value, generated []bind.ColumnExpr, env *bind.Env) (codec.Row, error) {
	for _, g := range generated {
		v, err := g.Value.Eval(row, env)
		if err != nil {
			return codec.Row{}, err
		}
		row[g.Pos] = v
	}
	return codec.Encode(t, row)
}

// update runs the plan p of an UPDATE. It reads the range of the scan
// through Scan, and evaluates each row for which WHERE holds and that ORDER
// BY and LIMIT take (writtenRows), in the order of ORDER BY. The expressions
// of SET read the values of the row before the statement. Each generated
// column gets the value of its expression for the row after SET, and the row
// meets the column and CHECK rules before change detection compares the
// columns of the table with types.SameStoredValue. A row whose stored column
// values are unchanged emits no physical write, raises no AUTO_INCREMENT
// counter, and holds only its old row when RETURNING reads it. A changed row
// holds the row before and the row after in working memory, raises counters
// for written AUTO_INCREMENT columns, and moves to its new key if its primary
// key changes. The primary key stays unique over the statement as a whole:
// the statement first removes the rows that move, and then writes them, so
// that a row can take the key that another row of the statement leaves.
// MatchedCount counts every row for which WHERE holds, including unchanged
// rows, and ChangedCount counts only rows whose stored values change. An
// assignment whose OPTIONAL item the request omits keeps the value of its
// column. When the request omits every assignment, the statement writes
// nothing: it counts the rows for which WHERE holds, and RETURNING reads them
// as they are.
func (r *writeRun) update(p *plan.Update, env *bind.Env) (Result, error) {
	t := r.table(p.Scan.Table.TableRef)
	set := usedAssignments(p.Optional, env)
	if len(set) == 0 {
		return r.matched(p, env)
	}
	auto := usedAutoColumns(p.AutoIncrement, p.Targets, set)
	var changes []rowwrite.Change
	var pending pendingRaises
	var returned []codec.Row
	var matched uint64
	err := r.writtenRows(&p.Scan, p.Where, p.Written, env, func(old codec.Row, size int) error {
		row := slices.Clone(old.Values)
		if err := assign(row, old.Values, p.Targets, p.Values, set, env); err != nil {
			return err
		}
		next, err := encodeRow(t, row, p.Generated, env)
		if err != nil {
			return err
		}
		if err := checkRow(p.Scan.Table, next.Values, env); err != nil {
			return err
		}
		matched++
		if sameStoredRow(old.Values, next.Values, len(t.Def.Columns)) {
			if p.Items == nil {
				return nil
			}
			if err := r.acct.Hold(account.RowMemorySize(size, old.Values)); err != nil {
				return err
			}
			returned = append(returned, old)
			return nil
		}
		var rowRaises pendingRaises
		if err := r.number(t, auto, next.Values, &rowRaises); err != nil {
			return err
		}
		if err := r.acct.Hold(account.RowMemorySize(size, old.Values) + account.RowMemorySize(next.Size(), next.Values)); err != nil {
			return err
		}
		pending.merge(rowRaises)
		changes = append(changes, rowwrite.Change{Old: &old, New: &next, N: len(changes)})
		if p.Items != nil {
			returned = append(returned, next)
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if len(changes) > 0 {
		if err := rowwrite.Apply(r.tx, r.acct, &t, "the rows that the statement changes", changes...); err != nil {
			return Result{}, err
		}
		if err := pending.apply(r.tx); err != nil {
			return Result{}, err
		}
		r.forget()
		rowwrite.Wrote(r.tx, t)
	}
	counts := Result{
		MatchedCount: opt.Some(matched),
		ChangedCount: opt.Some(uint64(len(changes))),
	}
	return r.returned(p.Returning, counts, returned, env)
}

// sameStoredRow reports whether the first cols columns of oldValues and
// nextValues hold identical canonical stored values.
func sameStoredRow(oldValues, nextValues []types.Value, cols int) bool {
	for i := range cols {
		if !types.SameStoredValue(oldValues[i], nextValues[i]) {
			return false
		}
	}
	return true
}

// matched runs the plan p of an UPDATE whose request omits every
// assignment of SET: it reads the rows for which WHERE holds and that ORDER
// BY and LIMIT take, as update does, and writes nothing. The count is the
// number of those rows. With RETURNING, the statement holds each row until
// it ends, and counts it in its working memory.
func (r *run) matched(p *plan.Update, env *bind.Env) (Result, error) {
	var rows []codec.Row
	n := uint64(0)
	err := r.writtenRows(&p.Scan, p.Where, p.Written, env, func(old codec.Row, size int) error {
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
	return r.returned(p.Returning, Result{MatchedCount: opt.Some(n), ChangedCount: opt.Some[uint64](0)}, rows, env)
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
	var removed []rowwrite.Change
	err := r.writtenRows(&p.Scan, p.Where, p.Written, env, func(old codec.Row, size int) error {
		if err := r.acct.Hold(account.RowMemorySize(size, old.Values)); err != nil {
			return err
		}
		removed = append(removed, rowwrite.Change{Old: &old, N: len(removed)})
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if err := rowwrite.Apply(r.tx, r.acct, &t, "the rows that the statement removes", removed...); err != nil {
		return Result{}, err
	}
	r.forget()
	if len(removed) > 0 {
		rowwrite.Wrote(r.tx, t)
	}
	written := make([]codec.Row, len(removed))
	for i, c := range removed {
		written[i] = *c.Old
	}
	n := uint64(len(removed))
	return r.returned(p.Returning, Result{MatchedCount: opt.Some(n), ChangedCount: opt.Some(n)}, written, env)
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
func (r *run) writtenRows(s *plan.Scan, where opt.Val[bind.EvalExpr], w plan.Written, env *bind.Env, fn func(old codec.Row, size int) error) error {
	limit, err := count(w.Limit, env)
	if err != nil || limit == 0 {
		return err
	}
	if w.Sort != nil {
		type candidate struct {
			row  codec.Row
			size int
		}
		scope := r.acct.Scope()
		defer scope.Release()
		top := newTopHeap[candidate](r, w.Sort, limit, scope)
		err := r.scanWhere(s, where, env, func(row codec.Row, size int) (bool, error) {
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
	return r.scanWhere(s, where, env, func(row codec.Row, size int) (bool, error) {
		if err := fn(row, size); err != nil {
			return false, err
		}
		if limit > 0 {
			limit--
		}
		return limit != 0, nil
	})
}

// returned returns base with the rows of RETURNING, ret, evaluated over rows
// in their order. The statement evaluates them after it wrote every row, and
// holds each row of the result in its working memory, as the rows of a
// SELECT.
func (r *run) returned(ret plan.Returning, base Result, rows []codec.Row, env *bind.Env) (Result, error) {
	if ret.Items == nil {
		return base, nil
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
	base.Columns, base.Rows = res.columns, res.rows
	return base, nil
}

// truncateTable runs the plan p of a TRUNCATE TABLE. It removes the rows of
// the tenant of the transaction, or every row of a table without a tenant
// column. It removes them as ranges of keys, so it reads no row, and holds
// none. The rows that the transaction writes after it stay. The statement
// has no count.
func (r *writeRun) truncateTable(p *plan.TruncateTable) (Result, error) {
	t := r.table(p.Table.TableRef)
	r.tx.UseObject(t.Def.ID, catalog.KindTable, p.Table.Schema, p.Table.Object, p.Table.NameIdent)
	if err := rowwrite.TruncateTable(r.tx, t); err != nil {
		return Result{}, err
	}
	rowwrite.Wrote(r.tx, t)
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
	r.tx.UseObject(t.Def.ID, catalog.KindTable, p.Table.Schema, p.Table.Object, p.Table.NameIdent)
	rowwrite.Wrote(r.tx, t)
	col := t.Def.Columns[p.Pos]
	v, err := p.Value.Eval(nil, env)
	if err != nil {
		return Result{}, err
	}
	n, err := rowwrite.Floor(t, col, v)
	if err != nil || n == 0 {
		return Result{}, err
	}
	m, err := rowwrite.TenantCounter(t, col)
	if err != nil {
		return Result{}, err
	}
	return Result{}, r.tx.RaiseOnCommit(m, rowwrite.CounterLimit(col), n)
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
	if err := r.tx.DeleteRanges(rowwrite.PurgeTenant(id)); err != nil {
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
