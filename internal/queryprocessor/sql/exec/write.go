package exec

import (
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/drain"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// tableDML executes table DML statements (INSERT, UPSERT, UPDATE, DELETE,
// TRUNCATE TABLE, and SET AUTO_INCREMENT) using only TableDMLContext and
// SchemaUseRecorder write capabilities.
//
// # Invariants
//
//   - tableDML holds no Stream, Consumer, DDL, or TenantAdmin capability.
//   - After any table write, paths.forget() clears cached LINK path rows so
//     subsequent evaluations observe uncommitted writes.
//
//exhaustruct:enforce
type tableDML struct {
	tx      TableDMLContext
	src     source.ScanSource
	uses    SchemaUseRecorder
	events  StreamStager
	precond access.PreconditionRecorder
	lead    Leader
	tenant  tenant.Key
	acct    *account.Statement
	tables  *tableCache
	scanner *tableScanner
	paths   *pathFollower
	rows    rowRunner
}

func newTableDML(tx Txn, r *run) *tableDML {
	return &tableDML{
		tx:      tx,
		src:     Transactional(tx).scanSource(),
		uses:    tx,
		events:  tx,
		precond: tx,
		lead:    r.lead,
		tenant:  tx.Tenant(),
		acct:    r.acct,
		tables:  r.tables,
		scanner: r.scanner,
		paths:   r.paths,
		rows:    r.rowRunner(),
	}
}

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
// and its links when the statement writes it, through rowwrite.ApplyRow, so a
// row that fails leaves no write.
func (d *tableDML) insert(p *plan.Insert, env *bind.Env) (Result, error) {
	t := d.tables.table(p.Table.TableRef)
	d.uses.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object, p.Table.NameIdent)
	fill, err := fillTenant(d.tenant, &p.Table.Def.ColumnSchema, p.Table.NameIdent, p.FillsTenant)
	if err != nil {
		return Result{}, err
	}
	if p.OnConflict != nil {
		return d.upsert(p, fill, env)
	}
	var checks rowwrite.Checks
	var pending pendingRaises
	var written []codec.Row
	of := rowsOf(p)
	ret := newReturnedIndices(d.acct, p)
	n := 0
	write := func(i int, values []types.Value) error {
		var rowRaises pendingRaises
		next, err := d.insertRow(p, fill, values, env, &rowRaises)
		if err != nil {
			return err
		}
		ch := rowwrite.Change{New: &next, N: i}
		if p.OnRowErrorSkip {
			err = rowwrite.ApplyRow(d.tx, d.acct, &t, of, ch)
		} else {
			err = checks.Apply(d.tx, d.acct, &t, of, ch)
		}
		if err != nil {
			return err
		}
		if p.OnRowErrorSkip {
			if err := rowRaises.apply(d.tx); err != nil {
				return err
			}
		} else {
			pending.merge(rowRaises)
		}
		d.paths.forget()
		if p.Items != nil {
			if err := d.acct.Hold(account.RowMemorySize(next.Size(), next.Values)); err != nil {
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
	rowErrs, err := insertRowPipeline(p).run(d.rows, env, write)
	if err == nil {
		// Under ON ROW ERROR SKIP, ApplyRow checks each row immediately so
		// checks remains empty and Finish is a no-op.
		err = checks.Finish(d.tx, d.acct)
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
	if n > 0 {
		rowwrite.Wrote(d.tx, t)
	}
	res, err := returnedRows(d.acct, p.Returning, Result{ChangedCount: opt.Some(uint64(n))}, written, env)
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
// expressions stream each row in one pass (rowErrorSkipStream{}); otherwise
// this switches to rowErrorSkipStaged{} so all input rows are evaluated and
// buffered before any row is applied and subqueries/paths never observe
// uncommitted table rows written earlier by the same statement. (By contrast,
// writeEvents always uses rowErrorSkipStream{} because uncommitted stream
// events are invisible before commit.) Buffered rows count toward working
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

// newReturnedIndices returns the collector of the positions of the input rows
// of the rows that the INSERT of the plan p returns, or nil when p has no
// RETURNING, or its input rows have no positions.
func newReturnedIndices(acct *account.Statement, p *plan.Insert) *returnedIndicesCollector {
	if !p.RowIndexed || p.Items == nil {
		return nil
	}
	return &returnedIndicesCollector{acct: acct, indices: []uint32{}}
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
func (d *tableDML) insertRow(p *plan.Insert, fill opt.Val[types.Value], values []types.Value, env *bind.Env, raises *pendingRaises) (codec.Row, error) {
	t := d.tables.table(p.Table.TableRef)
	row, err := d.fillDefaults(p, fill, values, env)
	if err != nil {
		return codec.Row{}, err
	}
	if err := d.number(t, p.AutoIncrement, row, raises); err != nil {
		return codec.Row{}, err
	}
	next, err := encodeRow(t, row, p.Generated, env)
	if err != nil {
		return codec.Row{}, err
	}
	if err := checkRow(p.Table, next.Values, env); err != nil {
		return codec.Row{}, err
	}
	if err := d.validateDeleteHooks(p.Table, t, next, env); err != nil {
		return codec.Row{}, err
	}
	return next, nil
}

// fillDefaults returns the values of the row that an INSERT writes for the
// values of its targets, values, before AUTO_INCREMENT numbering and generated
// columns: with fill when present (when the INSERT fills the tenant column)
// and the DEFAULT of each omitted column evaluated once.
func (d *tableDML) fillDefaults(p *plan.Insert, fill opt.Val[types.Value], values []types.Value, env *bind.Env) ([]types.Value, error) {
	t := d.tables.table(p.Table.TableRef)
	row := make([]types.Value, len(t.Def.Columns))
	for j, v := range values {
		row[p.Targets[j]] = v
	}
	if fillVal, ok := fill.Get(); ok {
		row[p.Targets[len(p.Targets)-1]] = fillVal
	}
	for _, x := range p.Defaults {
		v, err := x.Value.Eval(nil, env)
		if err != nil {
			return nil, err
		}
		row[x.Pos] = v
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
func (d *tableDML) number(t codec.Table, auto []bind.AutoColumn, row []types.Value, raises *pendingRaises) error {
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
		n, err := d.tx.TakeNumber(m, limit)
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

func fillWriteOnlyDefaults(row []types.Value, written []bool, def *catalog.Table, old codec.KVRow, defaults []bind.ColumnExpr, env *bind.Env) (bool, error) {
	filled := false
	for _, x := range defaults {
		if !old.IsMissing(def.Columns[x.Pos].ID) {
			continue
		}
		v, err := x.Value.Eval(nil, env)
		if err != nil {
			return false, err
		}
		row[x.Pos] = v
		written[x.Pos] = true
		filled = true
	}
	return filled, nil
}

func writeOnlyOmitted(def *catalog.Table, old codec.KVRow) []catalog.ColumnID {
	if len(def.PendingDDL) == 0 {
		return nil
	}
	var omit []catalog.ColumnID
	for _, c := range def.Columns {
		if c.Stage == catalog.StageWriteOnly && c.AutoIncrement && old.IsMissing(c.ID) {
			omit = append(omit, c.ID)
		}
	}
	return omit
}

func hasMissingWriteOnlyGen(def *catalog.Table, old codec.KVRow) bool {
	if len(def.PendingDDL) == 0 {
		return false
	}
	return slices.ContainsFunc(def.Columns, func(c catalog.Column) bool {
		return c.Stage == catalog.StageWriteOnly && c.Generated != nil && old.IsMissing(c.ID)
	})
}

// rewrittenRow is the row that the assignments of an UPDATE make from an
// old row.
type rewrittenRow struct {
	next codec.Row
	// write says that the statement must write next: a public column changed,
	// or the row lacks a value that a write-only column needs.
	write         bool
	publicChanged bool
}

// rewriteRow returns the row that the assignments set of SET of p make from
// old, with its generated columns and the values of its write-only columns,
// and checks its column and CHECK rules. Every column that it gives a value
// is encoded from that value, and every other column keeps the bytes of old.
func rewriteRow(p *plan.Update, set []int, t codec.Table, old codec.KVRow, env *bind.Env, look codec.Lookup) (rewrittenRow, error) {
	oldVals := old.Values()
	row := slices.Clone(oldVals)
	written := make([]bool, len(t.Def.Columns))
	if err := assign(row, oldVals, p.Targets, p.Values, set, env); err != nil {
		return rewrittenRow{}, err
	}
	for _, i := range set {
		written[p.Targets[i]] = true
	}
	filledWO, err := fillWriteOnlyDefaults(row, written, t.Def, old, p.WriteOnlyDefaults, env)
	if err != nil {
		return rewrittenRow{}, err
	}
	next, err := encodeRowOmitFrom(t, old, row, written, p.Generated, writeOnlyOmitted(t.Def, old), env, look)
	if err != nil {
		return rewrittenRow{}, err
	}
	if err := checkRow(p.Scan.Table, next.Values, env); err != nil {
		return rewrittenRow{}, err
	}
	same, err := samePublicStoredRow(old, next, t.Def.Columns, look)
	if err != nil {
		return rewrittenRow{}, err
	}
	publicChanged := !same
	return rewrittenRow{
		next:          next,
		write:         filledWO || hasMissingWriteOnlyGen(t.Def, old) || publicChanged,
		publicChanged: publicChanged,
	}, nil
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
func (d *tableDML) update(p *plan.Update, env *bind.Env) (Result, error) {
	t := d.tables.table(p.Scan.Table.TableRef)
	set := usedAssignments(p.Optional, env)
	if len(set) == 0 {
		return d.matched(p, env)
	}
	auto := usedAutoColumns(p.AutoIncrement, p.Targets, set)
	need := updateNeed(p, set, t, env)
	var changes []rowwrite.Change
	var pending pendingRaises
	var returned []codec.Row
	var matched, changed uint64
	look := access.CellLookup(d.src, d.acct)
	err := d.writtenKVRows(&p.Scan, p.Where, p.Written, need, env, func(old codec.KVRow, size int) error {
		oldVals := old.Values()
		rw, err := rewriteRow(p, set, t, old, env, look)
		if err != nil {
			return err
		}
		next, publicChanged := rw.next, rw.publicChanged
		if err := d.validateDeleteHooks(p.Scan.Table, t, next, env); err != nil {
			return err
		}
		matched++
		if !rw.write {
			if p.Items == nil {
				return nil
			}
			if err := d.acct.Hold(account.RowMemorySize(size, oldVals)); err != nil {
				return err
			}
			returned = append(returned, old.Row())
			return nil
		}
		var rowRaises pendingRaises
		if publicChanged {
			if err := d.number(t, auto, next.Values, &rowRaises); err != nil {
				return err
			}
		}
		if err := d.acct.Hold(account.RowMemorySize(size, oldVals) + account.RowMemorySize(next.Size(), next.Values)); err != nil {
			return err
		}
		pending.merge(rowRaises)
		// The encode of next was the last reader of the raw fields, so
		// the statement does not hold them.
		changes = append(changes, rowwrite.Change{Old: opt.Some(old.WithoutRaw()), New: &next, N: len(changes)})
		if publicChanged {
			changed++
		}
		if p.Items != nil {
			if publicChanged {
				returned = append(returned, next)
			} else {
				returned = append(returned, old.Row())
			}
		}
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if len(changes) > 0 {
		if err := rowwrite.Apply(d.tx, d.acct, &t, "the rows that the statement changes", changes...); err != nil {
			return Result{}, err
		}
		if err := pending.apply(d.tx); err != nil {
			return Result{}, err
		}
		d.paths.forget()
		rowwrite.Wrote(d.tx, t)
	}
	counts := Result{
		MatchedCount: opt.Some(matched),
		ChangedCount: opt.Some(changed),
	}
	return returnedRows(d.acct, p.Returning, counts, returned, env)
}

// matched runs the plan p of an UPDATE whose request omits every
// assignment of SET: it reads the rows for which WHERE holds and that ORDER
// BY and LIMIT take, as update does, and writes nothing. The count is the
// number of those rows. With RETURNING, the statement holds each row until
// it ends, and counts it in its working memory.
func (d *tableDML) matched(p *plan.Update, env *bind.Env) (Result, error) {
	var rows []codec.Row
	n := uint64(0)
	err := d.writtenRows(&p.Scan, p.Where, p.Written, env, func(old codec.Row, size int) error {
		n++
		if p.Items == nil {
			return nil
		}
		if err := d.acct.Hold(account.RowMemorySize(size, old.Values)); err != nil {
			return err
		}
		rows = append(rows, old)
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	return returnedRows(d.acct, p.Returning, Result{MatchedCount: opt.Some(n), ChangedCount: opt.Some[uint64](0)}, rows, env)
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
func (d *tableDML) delete(p *plan.Delete, env *bind.Env) (Result, error) {
	t := d.tables.table(p.Scan.Table.TableRef)
	need := deleteNeed(p, t, env)
	var removed []rowwrite.Change
	err := writtenRowsOf(d, &p.Scan, p.Where, p.Written, env, codec.KVRow.Values, func(scanFn func(row codec.KVRow, size int) (bool, error)) error {
		return d.scanner.scanKVWhere(&p.Scan, p.Where, need, env, func(row codec.KVRow, size int) (bool, error) {
			return scanFn(row.WithoutRaw(), size)
		})
	}, func(old codec.KVRow, size int) error {
		if err := d.acct.Hold(account.RowMemorySize(size, old.Values())); err != nil {
			return err
		}
		removed = append(removed, rowwrite.Change{Old: opt.Some(old), N: len(removed)})
		return nil
	})
	if err != nil {
		return Result{}, err
	}
	if err := rowwrite.Apply(d.tx, d.acct, &t, "the rows that the statement removes", removed...); err != nil {
		return Result{}, err
	}
	if len(p.Scan.Table.DeleteHooks) > 0 && len(removed) > 0 {
		recordDeleteHookUses(d.uses, p.Scan.Table)
		if err := d.emitDeleteHooks(p.Scan.Table, t, removed, env); err != nil {
			return Result{}, err
		}
	}
	d.paths.forget()
	if len(removed) > 0 {
		rowwrite.Wrote(d.tx, t)
	}
	written := make([]codec.Row, len(removed))
	for i, c := range removed {
		old, _ := c.Old.Get()
		written[i] = old.Row()
	}
	n := uint64(len(removed))
	return returnedRows(d.acct, p.Returning, Result{MatchedCount: opt.Some(n), ChangedCount: opt.Some(n)}, written, env)
}

func (d *tableDML) writtenKVRows(s *plan.Scan, where opt.Val[bind.EvalExpr], w plan.Written, need codec.Need, env *bind.Env, fn func(old codec.KVRow, size int) error) error {
	return writtenRowsOf(d, s, where, w, env, codec.KVRow.Values, func(scanFn func(row codec.KVRow, size int) (bool, error)) error {
		return d.scanner.scanKVWhere(s, where, need, env, scanFn)
	}, fn)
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
func (d *tableDML) writtenRows(s *plan.Scan, where opt.Val[bind.EvalExpr], w plan.Written, env *bind.Env, fn func(old codec.Row, size int) error) error {
	return writtenRowsOf(d, s, where, w, env, func(r codec.Row) []types.Value { return r.Values }, func(scanFn func(row codec.Row, size int) (bool, error)) error {
		return d.scanner.scanWhere(s, where, env, scanFn)
	}, fn)
}

func writtenRowsOf[R any](
	d *tableDML,
	s *plan.Scan,
	where opt.Val[bind.EvalExpr],
	w plan.Written,
	env *bind.Env,
	valuesOf func(R) []types.Value,
	scan func(func(row R, size int) (bool, error)) error,
	fn func(old R, size int) error,
) error {
	limit, err := count(w.Limit, env)
	if err != nil || limit == 0 {
		return err
	}
	if w.Sort != nil {
		type candidate struct {
			row  R
			size int
		}
		scope := d.acct.Scope()
		defer scope.Release()
		top := newTopHeap[candidate](d.acct, w.Sort, limit, scope)
		err := scan(func(row R, size int) (bool, error) {
			return true, top.offer(candidate{row: row, size: size}, valuesOf(row), size, env)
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
			if err := d.acct.Pass(0); err != nil {
				return err
			}
		}
		return nil
	}
	scanRows := func() error {
		return scan(func(row R, size int) (bool, error) {
			if err := fn(row, size); err != nil {
				return false, err
			}
			if limit > 0 {
				limit--
			}
			return limit != 0, nil
		})
	}
	if limit > 0 && s.Bitmap != nil && (len(s.Bitmap.OrderBy) > 0 || s.Bitmap.CrossLinkOrder != nil) {
		_, hasWhere := where.Get()
		return d.scanner.withWant(s, uint64(limit), hasWhere && !s.Bitmap.Exact, scanRows)
	}
	return scanRows()
}

// returnedRows returns base with the rows of RETURNING, ret, evaluated over
// rows in their order. The statement evaluates them after it wrote every row,
// and holds each row of the result in acct, as the rows of a SELECT.
func returnedRows(acct *account.Statement, ret plan.Returning, base Result, rows []codec.Row, env *bind.Env) (Result, error) {
	if ret.Items == nil {
		return base, nil
	}
	res := collected{acct: acct, columns: ret.Columns, rows: [][]types.Value{}}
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
		if err := acct.Pass(0); err != nil {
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
func (d *tableDML) truncateTable(p *plan.TruncateTable) (Result, error) {
	t := d.tables.table(p.Table.TableRef)
	d.uses.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object, p.Table.NameIdent)
	if err := rowwrite.TruncateTable(d.tx, t); err != nil {
		return Result{}, err
	}
	rowwrite.Wrote(d.tx, t)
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
func (d *tableDML) setAutoIncrement(p *plan.SetAutoIncrement, env *bind.Env) (Result, error) {
	t := d.tables.table(p.Table.TableRef)
	d.uses.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object, p.Table.NameIdent)
	rowwrite.Wrote(d.tx, t)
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
	return Result{}, d.tx.RaiseOnCommit(m, rowwrite.CounterLimit(col), n)
}

// purgeTenant runs the plan p of a PURGE TENANT. It removes the rows of the
// tenant of the transaction in each table of its tenant type with a tenant
// column that exists at the commit, as ranges of keys, and the events and
// the outbox of the tenant, so it reads no row and no event, and uses no
// table. The rows that the transaction writes after it stay. Without FORCE,
// it first fails with TENANT_NOT_DRAINED when the tenant has events that
// are not finished, as Tx.CheckDrained says; the commit checks them again.
// The statement has no count.
func (ta tenantAdmin) purgeTenant(p *plan.PurgeTenant) (Result, error) {
	id := ta.tenant
	if _, ok := id.Get(); !ok {
		return Result{}, errors.New("PURGE TENANT runs in a transaction without a tenant")
	}
	if !p.Force {
		if err := drain.Check(ta.drainReader, ta.catalog, ta.tx.UncommittedDrainOps(), id); err != nil {
			return Result{}, err
		}
	}
	if err := ta.tx.DeleteRanges(rowwrite.PurgeTenant(id)); err != nil {
		return Result{}, err
	}
	ta.tx.PurgeStreams(id, p.Force)
	return Result{}, nil
}

// ddlExecutor executes catalog DDL statements using only CatalogDDLContext.
//
//exhaustruct:enforce
type ddlExecutor struct {
	tx CatalogDDLContext
}

// createTable runs the plan p of a CREATE TABLE. The table gets an object ID
// that the instance never gave, which is not a read of the transaction, so
// two transactions that create tables of other names at the same time do
// not conflict. DDL has no count.
func (d ddlExecutor) createTable(p *plan.CreateTable) (Result, error) {
	id, err := d.tx.NewObjectID()
	if err != nil {
		return Result{}, err
	}
	def := p.Def.Clone()
	def.SetID(id)
	if err := ddl.CreateTable(d.tx, p.Namespace, p.Name, p.Full, def); err != nil {
		return Result{}, err
	}
	return Result{}, nil
}
