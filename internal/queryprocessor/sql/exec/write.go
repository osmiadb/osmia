package exec

import (
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/ddl"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// insert runs the plan p of an INSERT. The count is the number of the rows.
//
// An INSERT ... VALUES writes each row before it evaluates the next, and
// reads its primary key through Get, so the transaction reads that the key
// does not exist. It checks the links of its rows after the last row, so a
// row can name a row that a later row of VALUES inserts. An INSERT ...
// SELECT whose query is a direct FROM unnest(<parameter>) writes each row
// in the same way, as the query gives it: the query reads no table, so it
// never reads a row of the statement itself, and the statement holds no
// row of the array beyond the row that it writes.
//
// Another INSERT ... SELECT runs its query to the end before it writes a
// row, so the query reads the rows as of the start of the statement, and
// never a row of the statement itself. It holds each row until it writes
// them, and counts it in its working memory. It then writes the rows, and
// reads the primary key of each, as an INSERT ... VALUES does.
//
// An error of a row of VALUES with two or more rows, or of a row of a
// direct FROM unnest(<parameter>), names the row by rowIndex.
//
// After it writes a row, last_insert_value() of the transaction gives the
// row: an INSERT ... VALUES or a direct INSERT ... SELECT gives each row as
// it writes it, and another INSERT ... SELECT gives its last row after it
// wrote them all.
func (r *run) insert(p *plan.Insert, env *bind.Env) (Result, error) {
	t := r.table(p.Table.TableRef)
	r.tx.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object)
	if p.OnConflict != nil {
		return r.upsert(p, env)
	}
	if p.Source == nil || p.DirectUnnest {
		return r.insertEach(p, t, env)
	}
	var written []access.Row
	var changes []access.Change
	err := r.rows(p.Source, env, nil, func(values []types.Value, _ int) (bool, error) {
		next, err := r.insertRow(p, values, env)
		if err != nil {
			return false, err
		}
		if err := r.acct.Hold(account.RowMemorySize(next.Size(), next.Values)); err != nil {
			return false, err
		}
		changes = append(changes, access.Change{New: &next, N: len(changes)})
		written = append(written, next)
		return true, nil
	})
	if err != nil {
		return Result{}, err
	}
	if err := access.Apply(r.tx, r.acct, &t, "the rows of the SELECT", changes...); err != nil {
		return Result{}, err
	}
	r.forget()
	if len(changes) > 0 {
		r.tx.Inserted(t.Def, changes[len(changes)-1].New.Values)
		access.Wrote(r.tx, t)
	}
	return r.returned(p.Returning, uint64(len(written)), written, env)
}

// insertEach runs the plan p of an INSERT ... VALUES, or of an INSERT ...
// SELECT with a direct query, into the table t: it writes each row before
// it takes the next, as insert says.
func (r *run) insertEach(p *plan.Insert, t access.Table, env *bind.Env) (Result, error) {
	var checks access.Checks
	var written []access.Row
	of, indexed := "VALUES", len(p.Rows) > 1
	if p.Source != nil {
		of, indexed = "the rows of the SELECT", true
	}
	n := 0
	write := func(values []types.Value) error {
		next, err := r.insertRow(p, values, env)
		if err != nil {
			return err
		}
		if err := checks.Apply(r.tx, r.acct, &t, of, access.Change{New: &next, N: n}); err != nil {
			return err
		}
		r.forget()
		r.tx.Inserted(t.Def, next.Values)
		if p.Items != nil {
			if err := r.acct.Hold(account.RowMemorySize(next.Size(), next.Values)); err != nil {
				return err
			}
			written = append(written, next)
		}
		n++
		return nil
	}
	var err error
	if p.Source == nil {
		for _, exprs := range p.Rows {
			if err = r.insertValues(exprs, env, write); err != nil {
				break
			}
		}
	} else {
		err = r.rows(p.Source, env, nil, func(values []types.Value, _ int) (bool, error) {
			return true, write(values)
		})
	}
	if err == nil {
		err = checks.Finish(r.tx, r.acct)
	}
	if err != nil {
		if indexed {
			return Result{}, atRow(err, n)
		}
		return Result{}, err
	}
	if n > 0 {
		access.Wrote(r.tx, t)
	}
	return r.returned(p.Returning, uint64(n), written, env)
}

// insertValues evaluates the expressions exprs of a row of VALUES, and
// writes the row with write.
func (r *run) insertValues(exprs []*bind.Expr, env *bind.Env, write func([]types.Value) error) error {
	values := make([]types.Value, len(exprs))
	for j, x := range exprs {
		v, err := x.Eval(nil, env)
		if err != nil {
			return err
		}
		values[j] = v
	}
	return write(values)
}

// rowReasons are the reasons of the errors of the check or the write of
// one input row of a statement.
var rowReasons = []reasons.Error{
	reasons.TypeMismatch, reasons.InvalidValue, reasons.ValueOutOfRange, reasons.SizeLimitExceeded,
	reasons.NotNullViolation, reasons.CheckViolation, reasons.UniqueViolation, reasons.TenantMismatch,
	reasons.ReferenceViolation, reasons.NamedEventExists,
}

// atRow returns err, an error of the input row n of a statement, counted
// from 0, with rowIndex when its reason is one of rowReasons. An error of a
// check after the last row names the row that owed the check.
func atRow(err error, n int) error {
	if re, ok := errors.AsType[*access.RowError](err); ok {
		n = re.Row
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || !slices.Contains(rowReasons, e.Reason()) {
		return err
	}
	//msgcheck:allow the value is the decimal digits of the position of the row in the statement
	return e.With(dberr.Field(reasons.MetadataRowIndex, strconv.Itoa(n)))
}

// insertRow returns the row that an INSERT writes for the values of its
// targets, values, with the tenant ID of the transaction when the INSERT
// fills the tenant column. A column that the INSERT does not write gets its
// DEFAULT, evaluated for the row, or else NULL. An AUTO_INCREMENT column
// that the INSERT does not write gets the next number of its counter, and
// one that it writes raises its counter to the value. Each generated column
// then gets the value of its expression for the row. It fails with
// CHECK_VIOLATION when the row breaks a CHECK constraint of the table.
func (r *run) insertRow(p *plan.Insert, values []types.Value, env *bind.Env) (access.Row, error) {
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
func (r *run) filledRow(p *plan.Insert, values []types.Value, env *bind.Env) ([]types.Value, error) {
	t := r.table(p.Table.TableRef)
	row := make([]types.Value, len(t.Def.Columns))
	for j, v := range values {
		row[p.Targets[j]] = v
	}
	if p.Tenant != nil {
		v, err := p.Tenant.Eval(nil, env)
		if err != nil {
			return nil, err
		}
		row[p.Targets[len(p.Targets)-1]] = v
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
func (r *run) number(t access.Table, auto []bind.AutoColumn, row []types.Value) error {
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
// through Scan, and changes each row for which WHERE holds. The expressions
// of SET read the values of the row before the statement. A row whose
// primary key changes moves to its new key. The primary key stays unique
// over the statement as a whole: the statement first removes the rows that
// move, and then writes them, so that a row can take the key that another
// row of the statement leaves. The count is the number of the rows for
// which WHERE holds, also those whose values do not change. The statement
// holds each change until it writes them, and counts the row before and the
// row after in its working memory. Each generated column gets the value of
// its expression for the row after SET. A value that SET writes to an
// AUTO_INCREMENT column raises its counter.
func (r *run) update(p *plan.Update, env *bind.Env) (Result, error) {
	t := r.table(p.Scan.Table.TableRef)
	var changes []access.Change
	err := r.scanWhere(&p.Scan, p.Where, env, func(old access.Row, size int) (bool, error) {
		row := slices.Clone(old.Values)
		for i, x := range p.Values {
			v, err := x.Eval(old.Values, env)
			if err != nil {
				return false, err
			}
			row[p.Targets[i]] = v
		}
		if err := r.number(t, p.AutoIncrement, row); err != nil {
			return false, err
		}
		next, err := encodeRow(t, row, p.Generated, env)
		if err != nil {
			return false, err
		}
		if err := checkRow(p.Scan.Table, next.Values, env); err != nil {
			return false, err
		}
		if err := r.acct.Hold(account.RowMemorySize(size, old.Values) + account.RowMemorySize(next.Size(), next.Values)); err != nil {
			return false, err
		}
		changes = append(changes, access.Change{Old: &old, New: &next, N: len(changes)})
		return true, nil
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

// delete runs the plan p of a DELETE. It reads the range of the scan through
// Scan, and removes each row for which WHERE holds. The count is the number
// of the rows that it removes. The statement holds each row that it removes
// until it writes them, and counts it in its working memory.
func (r *run) delete(p *plan.Delete, env *bind.Env) (Result, error) {
	t := r.table(p.Scan.Table.TableRef)
	var removed []access.Change
	err := r.scanWhere(&p.Scan, p.Where, env, func(old access.Row, size int) (bool, error) {
		if err := r.acct.Hold(account.RowMemorySize(size, old.Values)); err != nil {
			return false, err
		}
		removed = append(removed, access.Change{Old: &old, N: len(removed)})
		return true, nil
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

// returned returns the result of a statement that wrote the rows rows, with
// the count n. With RETURNING, ret, the result has a row for each row of
// rows, in their order: the values of the items of ret for the row. The
// statement evaluates them after it wrote every row, and holds each row of
// the result in its working memory, as the rows of a SELECT.
func (r *run) returned(ret bind.Returning, n uint64, rows []access.Row, env *bind.Env) (Result, error) {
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
func (r *run) truncateTable(p *plan.TruncateTable) (Result, error) {
	t := r.table(p.Table.TableRef)
	r.tx.UseTable(t.Def.ID, p.Table.Schema, p.Table.Object)
	if err := access.TruncateTable(r.tx, t); err != nil {
		return Result{}, err
	}
	access.Wrote(r.tx, t)
	return Result{}, nil
}

// purgeTenant runs the plan p of a PURGE TENANT. It removes the rows of the
// tenant in each table with a tenant column that exists at the commit, as
// ranges of keys, and the events of the tenant in each Stream that
// exists at the commit, so it reads no row and no event, and uses no table.
// The rows that the transaction writes after it stay. The statement has no
// count.
func (r *run) purgeTenant(p *plan.PurgeTenant, env *bind.Env) (Result, error) {
	id, err := r.namedTenant(p.Tenant, "PURGE TENANT", env)
	if err != nil {
		return Result{}, err
	}
	if err := r.tx.DeleteRanges(access.PurgeTenant(id)); err != nil {
		return Result{}, err
	}
	s, _ := id.Get()
	r.tx.PurgeStreams(s)
	return Result{}, nil
}

// namedTenant returns the tenant ID of the value of x, which the clause
// clause of the statement names. It fails with INVALID_VALUE when the value
// is NULL, or breaks the rule of tenant IDs, and with TENANT_MISMATCH when
// the transaction has another tenant ID. A NULL does not stand for every
// tenant, so that a parameter with no value does not widen the statement.
func (r *run) namedTenant(x *bind.Expr, clause string, env *bind.Env) (tenant.ID, error) {
	v, err := x.Eval(nil, env)
	if err != nil {
		return tenant.ID{}, err
	}
	if v.IsNull() {
		return tenant.ID{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the tenant ID of %s is NULL, and a NULL names no tenant", clause))
	}
	id, err := tenant.Of(v, "the tenant ID of "+clause)
	if err != nil {
		return tenant.ID{}, err
	}
	if tx, ok := r.tx.Tenant().Get(); ok {
		if s, _ := id.Get(); s != tx {
			return tenant.ID{}, dberr.New(reasons.TenantMismatch, fmt.Sprintf("%s names another tenant ID than the transaction; a transaction with a tenant ID works only on its tenant", clause))
		}
	}
	return id, nil
}

// createTable runs the plan p of a CREATE TABLE. The table gets an object ID
// that the instance never gave, which is not a read of the transaction, so
// two transactions that create tables of other names at the same time do
// not conflict. DDL has no count.
func (r *run) createTable(p *plan.CreateTable) (Result, error) {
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
