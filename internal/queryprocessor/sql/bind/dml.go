package bind

import (
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// bindInsert binds INSERT INTO <table> [(<column>, ...)] VALUES (...), ...
// and INSERT INTO <table> [(<column>, ...)] <query>, with ON CONFLICT or
// without it. A column that the statement does not name gets its DEFAULT,
// or else NULL, but the tenant column, which gets the tenant ID of the
// transaction when it has one. A generated column gets the value of its
// expression. It checks every expression, so the statement fails before it
// writes a row when one does not bind.
func (b *binder) bindInsert(s *syntax.Insert) (Statement, error) {
	t, err := b.writtenTable(s.Table)
	if err != nil {
		return nil, err
	}
	if b.job {
		if s.Query == nil {
			return nil, dberr.New(reasons.InvalidRequest, "START JOB takes INSERT ... SELECT, and no INSERT ... VALUES; send the INSERT with ExecuteTx")
		}
		if s.OnRowErrorSkip {
			return nil, dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use ON ROW ERROR SKIP")
		}
		if hasStandaloneUnnest(s.Query) {
			return nil, dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot read a standalone unnest in FROM; read a table in FROM, optionally with a second unnest after a comma")
		}
		return nil, notBuilt("this server does not run the job of START JOB INSERT")
	}
	if t.Checks, err = b.rowChecks(t); err != nil {
		return nil, err
	}
	targets, err := insertColumns(s.Columns, t)
	if err != nil {
		return nil, err
	}
	out := &Insert{Table: t}
	if s.Query != nil {
		if out.Query, out.RowIndexed, out.StreamDirect, err = b.bindInsertQuery(s.Query, t, targets); err != nil {
			return nil, err
		}
	} else if out.Rows, err = b.insertValues(s.Values, t, targets); err != nil {
		return nil, err
	}
	if out.Targets, out.Tenant, err = b.fillTenant(t, targets); err != nil {
		return nil, err
	}
	if out.Defaults, err = b.insertDefaults(t, out.Targets); err != nil {
		return nil, err
	}
	out.AutoIncrement = insertAutoColumns(t, out.Targets)
	if out.Generated, err = b.generatedColumns(t); err != nil {
		return nil, err
	}
	if s.OnConflict != nil {
		if out.OnConflict, err = b.onConflict(s.OnConflict, t); err != nil {
			return nil, err
		}
	}
	if out.Returning, err = b.bindReturning(s.Returning, t); err != nil {
		return nil, err
	}
	return out, nil
}

// insertValues binds the rows of VALUES of an INSERT into the columns
// targets of the table t, positions in the columns of t. With two or more
// rows, an error of a row names it by rowIndex, and so does an error of
// the value of a parameter that only one row holds.
func (b *binder) insertValues(values [][]syntax.Expr, t Table, targets []int) ([][]*Expr, error) {
	defer func() { b.valueRow = 0 }()
	rows := make([][]*Expr, len(values))
	for i, row := range values {
		if len(row) != len(targets) {
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the row %d of VALUES has %d values, and the statement inserts %d columns", i+1, len(row), len(targets)))
		}
		if len(values) > 1 {
			b.valueRow = i + 1
		}
		rows[i] = make([]*Expr, len(row))
		for j, e := range row {
			x, err := b.assigned(e, t.Def.Columns[targets[j]], &scope{})
			if err != nil {
				if len(values) > 1 {
					return nil, AtRow(err, i)
				}
				return nil, err
			}
			rows[i][j] = x
		}
	}
	return rows, nil
}

// fillTenant returns targets, the columns that an INSERT names, with the
// tenant column of t at the end, and the tenant ID of the transaction as
// the value of that column. It adds the column when t has a tenant column
// that targets does not have, and the transaction has a tenant ID, and
// returns targets and nil otherwise. It fails with TENANT_MISMATCH when no
// value of the column has the tenant ID of the transaction, such as "007"
// for an INT64 column.
func (b *binder) fillTenant(t Table, targets []int) ([]int, *Expr, error) {
	if _, ok := b.tenant.Get(); !ok || !t.Def.HasTenant() {
		return targets, nil, nil
	}
	pos, _ := t.Def.ColumnIndex(t.Def.TenantColumn)
	if slices.Contains(targets, pos) {
		return targets, nil, nil
	}
	col := t.Def.Columns[pos]
	v, ok := b.tenant.Value(col.Type.ValueType().Kind())
	if !ok {
		//msgcheck:allow the message holds the names of a column, a type, and a table, which the rule allows
		return nil, nil, dberr.New(reasons.TenantMismatch, fmt.Sprintf("no value of the tenant column %s of the type %s of the table %s has the tenant ID of the transaction, so the statement cannot fill the column", col.Name, col.Type, t.Name))
	}
	return append(slices.Clip(targets), pos), constantOf(v, col.Type), nil
}

// insertColumns returns the position in the columns of the table t of each
// column that an INSERT writes, in the order of names. A statement does not
// name a generated column.
func insertColumns(names []*syntax.Ident, t Table) ([]int, error) {
	cols := t.Def.Columns
	targets := make([]int, len(names))
	for i, n := range names {
		pos := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.Name == n.Name })
		if pos < 0 {
			return nil, notFound(catalog.ObjectColumn, t.Schema+"."+t.Object+"."+n.Name)
		}
		if cols[pos].Generated != nil {
			return nil, writesGenerated(t, n.Name)
		}
		if slices.Contains(targets[:i], pos) {
			//msgcheck:allow the name of a column is allowed in an error
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement names the column %s twice", n.Name))
		}
		targets[i] = pos
	}
	return targets, nil
}

// bindUpdate binds UPDATE <table> SET <column> = <expression>, ... [WHERE
// <condition>]. The expressions of SET read the values of the row before the
// statement.
func (b *binder) bindUpdate(s *syntax.Update) (Statement, error) {
	t, err := b.writtenTable(s.Table)
	if err != nil {
		return nil, err
	}
	if t.Checks, err = b.rowChecks(t); err != nil {
		return nil, err
	}
	sc := tableScope(t, nil)
	out := &Update{Table: t}
	if out.Targets, out.Values, out.Optional, err = b.assignments(s.Set, t, sc); err != nil {
		return nil, err
	}
	out.AutoIncrement = setAutoColumns(t, out.Targets)
	if out.Generated, err = b.generatedColumns(t); err != nil {
		return nil, err
	}
	if s.Where != nil {
		if out.Where, err = b.condition(s.Where, sc, "WHERE"); err != nil {
			return nil, err
		}
	}
	if out.Returning, err = b.bindReturning(s.Returning, t); err != nil {
		return nil, err
	}
	return out, nil
}

// assignments binds the assignments set of SET, which change a row of the
// table t, with their expressions in the scope sc. It returns the position
// of each column of set in the columns of t, its expression, and its
// OPTIONAL item: 1 + the index of the item, or 0 for an assignment without
// OPTIONAL. SET names each column once. It cannot name a column of the
// primary key or the tenant column, whatever its value: the primary key and
// the tenant of a row never change, so a link that points to a row keeps
// pointing to it. It cannot name a generated column either: the statement
// computes it from the row after SET.
func (b *binder) assignments(set []*syntax.Assignment, t Table, sc *scope) ([]int, []*Expr, []int, error) {
	targets, values, items := make([]int, len(set)), make([]*Expr, len(set)), make([]int, len(set))
	for i, a := range set {
		pos, ok := t.Def.ColumnIndexByName(a.Column.Name)
		if !ok {
			return nil, nil, nil, notFound(catalog.ObjectColumn, t.Schema+"."+t.Object+"."+a.Column.Name)
		}
		if slices.Contains(targets[:i], pos) {
			//msgcheck:allow the name of a column is allowed in an error
			return nil, nil, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement sets the column %s twice", a.Column.Name))
		}
		if t.Def.Columns[pos].Generated != nil {
			return nil, nil, nil, writesGenerated(t, a.Column.Name)
		}
		if t.Def.Columns[pos].ID == t.Def.TenantColumn {
			//msgcheck:allow the names of a column and a table are allowed in an error
			return nil, nil, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement sets the column %s, which is the column of TENANT KEY of the table %s; the tenant of a row does not change", a.Column.Name, t.Name))
		}
		if slices.Contains(t.Def.PrimaryKey.Columns, t.Def.Columns[pos].ID) {
			//msgcheck:allow the names of a column and a table are allowed in an error
			return nil, nil, nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement sets the column %s, which is a column of the primary key of the table %s; the primary key of a row does not change, so delete the row and insert a new one", a.Column.Name, t.Name))
		}
		targets[i] = pos
		check := func() (err error) {
			values[i], err = b.assigned(a.Value, t.Def.Columns[pos], sc)
			return err
		}
		var err error
		if a.Optional {
			items[i], err = b.inOptional(a.At, check)
		} else {
			err = check()
		}
		if err != nil {
			return nil, nil, nil, err
		}
	}
	return targets, values, items, nil
}

// bindDelete binds DELETE FROM <table> [WHERE <condition>].
func (b *binder) bindDelete(s *syntax.Delete) (Statement, error) {
	t, err := b.writtenTable(s.Table)
	if err != nil {
		return nil, err
	}
	out := &Delete{Table: t}
	if s.Where != nil {
		if out.Where, err = b.condition(s.Where, tableScope(t, nil), "WHERE"); err != nil {
			return nil, err
		}
	}
	if out.Returning, err = b.bindReturning(s.Returning, t); err != nil {
		return nil, err
	}
	return out, nil
}

// bindTruncateTable binds TRUNCATE TABLE <table>. The statement only uses
// the definition of the table, as DELETE does.
func (b *binder) bindTruncateTable(s *syntax.TruncateTable) (Statement, error) {
	t, err := b.useTable(s.Table)
	if err != nil {
		return nil, err
	}
	return &TruncateTable{Table: t}, nil
}

// bindPurgeTenant binds PURGE TENANT <expression>.
func (b *binder) bindPurgeTenant(s *syntax.PurgeTenant) (Statement, error) {
	if s.Tenant == nil || s.Force {
		return nil, notBuilt("this server does not build operand-less PURGE TENANT or FORCE")
	}
	if _, ok := b.tenant.Get(); !ok {
		return nil, dberr.New(reasons.InvalidRequest, "a transaction without a tenant ID cannot run PURGE TENANT; specify the tenant ID on the request")
	}
	x, err := b.tenantID(s.Tenant, "PURGE TENANT")
	if err != nil {
		return nil, err
	}
	return &PurgeTenant{Tenant: x}, nil
}

// tenantID checks the expression e, which names a tenant ID in the clause
// clause of a statement. It reads no column, and has the type STRING, UUID,
// INT64, or UINT64, as a tenant column does. A NULL fails when the statement runs.
func (b *binder) tenantID(e syntax.Expr, clause string) (*Expr, error) {
	x, err := b.compileForParam(e, &scope{}, types.Of(types.String))
	if err != nil {
		return nil, err
	}
	if !isNull(x.typ) && !tenant.ColumnKind(x.typ.ValueType().Kind()) {
		return nil, mismatch(e.Pos(), fmt.Sprintf("%s takes a tenant ID of the type STRING, UUID, INT64, or UINT64, and the expression has the type %s", clause, x.typ))
	}
	return x, nil
}

// paramUnnest reports whether the query q gives one row for each element of
// the array of a parameter, in the order of the array: q is one SELECT whose
// FROM is a standalone unnest(<parameter>), with no WITH, WHERE, GROUP BY,
// HAVING, DISTINCT, UNION, ORDER BY, or LIMIT.
func paramUnnest(q *syntax.Query) bool {
	if len(q.With) > 0 || len(q.Selects) != 1 || len(q.OrderBy) > 0 || q.OrderSwitch != nil || q.Limit != nil {
		return false
	}
	s := q.Selects[0]
	if s.Distinct || s.Where != nil || len(s.GroupBy) > 0 || s.Having != nil || s.From == nil || s.From.Unnest != nil {
		return false
	}
	tf, ok := s.From.First.(*syntax.TableFunc)
	if !ok || lowerASCII(tf.Name.Name) != "unnest" || len(tf.Args) != 1 {
		return false
	}
	_, ok = tf.Args[0].(*syntax.Param)
	return ok
}

// bindRowQuery binds the query q of an INSERT ... SELECT or of an EMIT in
// the scope sc, whose level has the types of the targets. It reports
// whether the query is row-indexed: paramUnnest holds for it, and it calls
// no aggregate function, so it gives one row for each element of the array,
// and an error of a row names the element by rowIndex. It also reports
// whether the query is direct: it is row-indexed, and its items read no
// subquery and no path, so it reads no row of a table, and the statement
// can write each of its rows as the query gives it.
func (b *binder) bindRowQuery(q *syntax.Query, sc *scope) (out *Query, indexed, direct bool, err error) {
	prevLevel, prevSelects := b.insertLevel, b.insertSelects
	b.insertLevel, b.insertSelects = sc.level, q.Selects
	defer func() { b.insertLevel, b.insertSelects = prevLevel, prevSelects }()
	subqueries, paths := len(b.subqueries), len(b.paths)
	if out, err = b.bindQuery(q, sc); err != nil {
		return nil, false, false, err
	}
	indexed = paramUnnest(q) && !out.Grouped()
	if indexed {
		b.rowIndexed(q)
	}
	return out, indexed, indexed && len(b.subqueries) == subqueries && len(b.paths) == paths, nil
}

// hasStandaloneUnnest reports whether any SELECT part of q reads a standalone
// 1-item FROM unnest(...).

func hasStandaloneUnnest(q *syntax.Query) bool {
	if q == nil {
		return false
	}
	for _, s := range q.Selects {
		if s.From == nil || s.From.Unnest != nil {
			continue
		}
		if tf, ok := s.From.First.(*syntax.TableFunc); ok && lowerASCII(tf.Name.Name) == "unnest" {
			return true
		}
	}
	return false
}

// RowReasons are the reasons of the errors of the check or the write of one
// input row of a statement.
var RowReasons = []reasons.Error{
	reasons.TypeMismatch, reasons.InvalidValue, reasons.ValueOutOfRange, reasons.SizeLimitExceeded,
	reasons.NotNullViolation, reasons.CheckViolation, reasons.UniqueViolation, reasons.TenantMismatch,
	reasons.ReferenceViolation, reasons.NamedEventExists,
}

// AtRow returns err, an error of the input row row of a statement, counted
// from 0, with rowIndex when its reason is one of RowReasons.
func AtRow(err error, row int) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || !slices.Contains(RowReasons, e.Reason()) {
		return err
	}
	//msgcheck:allow the value is the decimal digits of the position of the row in the statement
	return e.With(dberr.Field(reasons.MetadataRowIndex, strconv.Itoa(row)))
}

// rowIndexed marks the parameter of the standalone FROM unnest(<parameter>)
// of the query q, for which paramUnnest holds, as RowIndexed: an error of
// an element of its value names the element by rowIndex.
func (b *binder) rowIndexed(q *syntax.Query) {
	p := q.Selects[0].From.First.(*syntax.TableFunc).Args[0].(*syntax.Param)
	if p.Index >= 0 && p.Index < len(b.params) {
		b.params[p.Index].RowIndexed = true
	}
}
