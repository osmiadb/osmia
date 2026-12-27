package bind

import (
	"errors"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// bindInsert binds INSERT INTO <table> [(<column>, ...)] VALUES (...), ...
// and INSERT INTO <table> [(<column>, ...)] <query>, with ON CONFLICT or
// without it. A column that the statement does not name gets its DEFAULT,
// or else NULL, but the tenant column, which gets the tenant ID of the
// transaction when it has one. A generated column gets the value of its
// expression. It checks every expression, so the statement fails before it
// writes a row when one does not bind.
func (b dmlBinder) bindInsert(s *syntax.Insert) (Statement, error) {
	t, err := b.writtenTable(s.Table)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordTablePriv(authz.PrivInsert, t.Schema, t.Object); err != nil {
		return nil, err
	}
	if b.s.ec.job {
		if err := b.s.out.recordTablePriv(authz.PrivJob, t.Schema, t.Object); err != nil {
			return nil, err
		}
		if s.Query != nil {
			if err := b.recordInsertSelectJobSource(s.Query, b.s.ec.cross); err != nil {
				return nil, err
			}
		}
		if s.Query == nil {
			return nil, dberr.New(reasons.InvalidRequest, "START JOB takes INSERT ... SELECT, and no INSERT ... VALUES; send the INSERT with ExecuteTx")
		}
		if s.OnRowErrorSkip {
			return nil, dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot use ON ROW ERROR SKIP")
		}
		if hasStandaloneUnnest(s.Query) {
			return nil, dberr.New(reasons.InvalidRequest, "START JOB INSERT ... SELECT cannot read a standalone unnest in FROM; read a table in FROM, optionally with a second unnest after a comma")
		}
		sc := newScope(nil)
		if targets, terr := insertColumns(s.Columns, t.row()); terr == nil {
			sc.level.targets = make([]types.Type, len(targets))
			for i, pos := range targets {
				sc.level.targets[i] = t.row().cols[pos].Type
			}
		}
		if _, _, _, err := b.bindRowQuery(s.Query, sc); err != nil {
			return nil, err
		}
		if s.OnConflict != nil {
			if _, err := b.onConflict(s.OnConflict, t); err != nil {
				return nil, err
			}
		}
		return nil, notBuilt(dberr.Sprintf("this server does not run the job of START JOB INSERT"))
	}
	if t.Checks, err = b.rowChecks(t.row()); err != nil {
		return nil, err
	}
	if t.DeleteHooks, err = b.deleteHooks(t, false); err != nil {
		return nil, err
	}
	targets, err := insertColumns(s.Columns, t.row())
	if err != nil {
		return nil, err
	}
	out := &Insert{Table: t, OnRowErrorSkip: s.OnRowErrorSkip}
	if s.Query != nil {
		if out.Query, out.RowIndexed, out.StreamDirect, err = b.bindInsertQuery(s.Query, t.row(), targets); err != nil {
			return nil, err
		}
		out.ErrorRowIndexed = out.RowIndexed
	} else {
		rowB := b
		rowB.s.ec.deferRowLiteral = s.OnRowErrorSkip
		out.Rows, err = rowB.insertValues(s.Values, t.row(), targets)
		if err != nil {
			return nil, err
		}
		out.RowIndexed, out.ErrorRowIndexed = true, len(s.Values) > 1
	}
	if s.OnRowErrorSkip && !out.RowIndexed {
		return nil, dberr.New(reasons.InvalidRequest, "ON ROW ERROR SKIP takes the input rows of VALUES or of a standalone SELECT ... FROM unnest($<name>) with no WITH, DISTINCT, WHERE, GROUP BY, HAVING, aggregate function, UNION, ORDER BY, or LIMIT, so that each input row has a position")
	}
	out.Targets, out.FillsTenant = b.fillTenant(t.row(), targets)
	if out.Defaults, err = b.insertDefaults(t.row(), out.Targets); err != nil {
		return nil, err
	}
	out.AutoIncrement = insertAutoColumns(t, out.Targets)
	if out.Generated, err = b.generatedColumns(t.row()); err != nil {
		return nil, err
	}
	if s.OnConflict != nil {
		if out.OnConflict, err = b.onConflict(s.OnConflict, t); err != nil {
			return nil, err
		}
	}
	retSc := tableScope(t, nil)
	if s.OnConflict != nil && !s.OnConflict.DoNothing {
		retSc = tableReadScope(t, nil, b.s.out)
	}
	if out.Returning, err = b.returningIn(s.Returning, retSc); err != nil {
		return nil, err
	}
	return out, nil
}

// insertValues binds the rows of VALUES of a write into the columns
// targets of the row w, positions in the columns of w. With two or more
// rows, an error of a row names it by rowIndex, and so does an error of
// the value of a parameter that only one row holds.
func (b dmlBinder) insertValues(values [][]syntax.Expr, w writeRow, targets []int) ([][]*Expr, error) {
	rows := make([][]*Expr, len(values))
	for i, row := range values {
		if len(row) != len(targets) {
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the row %d of VALUES has %d values, and the statement inserts %d columns", i+1, len(row), len(targets)))
		}
		rowB := b
		if len(values) > 1 {
			rowB.s.ec.valueRow = i + 1
		}
		rows[i] = make([]*Expr, len(row))
		for j, e := range row {
			x, err := exprBinder(rowB).assigned(e, w.cols[targets[j]], &scope{})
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

// fillTenant returns targets, the columns that a write names, with the
// tenant column of w at the end, and true: the run of the statement fills
// that column with the tenant ID of its transaction. It adds the column
// when w has a tenant column that targets does not have, and the request
// has a tenant, and returns targets and false otherwise.
func (b dmlBinder) fillTenant(w writeRow, targets []int) ([]int, bool) {
	spec, has := w.def.columns().TenantSpec()
	if !b.s.cfg.scope.TenantType.IsSome() || !has {
		return targets, false
	}
	pos, _ := w.def.columns().ColumnIndex(spec.Column)
	if slices.Contains(targets, int(pos)) {
		return targets, false
	}
	return append(slices.Clip(targets), int(pos)), true
}

// insertColumns returns the position in the columns of the row w of each
// column that a write writes, in the order of names. A statement does not
// name a generated column.
func insertColumns(names []*syntax.Ident, w writeRow) ([]int, error) {
	cols := w.cols
	targets := make([]int, len(names))
	for i, n := range names {
		pos := slices.IndexFunc(cols, func(c catalog.Column) bool { return c.Name == n.Name })
		if pos < 0 || cols[pos].Stage != catalog.StagePublic {
			return nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(qualifiedIdent(w.full()), dberr.IdentOf(n)))
		}
		if cols[pos].Generated != nil {
			return nil, writesGenerated(w.full(), n.Name)
		}
		if slices.Contains(targets[:i], pos) {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the statement names the column %s twice", dberr.IdentOf(n)))
		}
		targets[i] = pos
	}
	return targets, nil
}

// bindUpdate binds UPDATE <table> [AS <alias>] SET <column> = <expression>,
// ... [WHERE <condition>] [ORDER BY <item>, ...] [LIMIT <count>]. The
// expressions of SET read the values of the row before the statement.
func (b dmlBinder) bindUpdate(s *syntax.Update) (Statement, error) {
	t, err := b.writtenTable(s.Table)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordTablePriv(authz.PrivUpdate, t.Schema, t.Object); err != nil {
		return nil, err
	}
	if b.s.ec.job {
		if err := b.s.out.recordTablePriv(authz.PrivJob, t.Schema, t.Object); err != nil {
			return nil, err
		}
		if b.s.ec.cross && t.Def.HasTenant() {
			if err := b.s.out.recordTenantTypePriv(authz.PrivAnyTenant, t.Def.TenantType); err != nil {
				return nil, err
			}
		}
	}
	if t.Checks, err = b.rowChecks(t.row()); err != nil {
		return nil, err
	}
	if !b.s.ec.job {
		if t.DeleteHooks, err = b.deleteHooks(t, false); err != nil {
			return nil, err
		}
	}
	if s.Alias != nil {
		t.As = s.Alias.Name
		t.AsIdent = dberr.IdentOf(s.Alias)
	}
	sc := tableReadScope(t, s.Alias, b.s.out)
	out := &Update{Table: t}
	if out.Targets, out.Values, out.Optional, err = b.assignments(s.Set, t, sc); err != nil {
		return nil, err
	}
	out.AutoIncrement = setAutoColumns(t, out.Targets)
	if out.Generated, err = b.generatedColumns(t.row()); err != nil {
		return nil, err
	}
	if out.WriteOnlyDefaults, err = b.writeOnlyDefaults(t.row()); err != nil {
		return nil, err
	}
	if s.Where != nil {
		if out.Where, err = exprBinder(b).where(s.Where, sc); err != nil {
			return nil, err
		}
	}
	if out.Rows, err = b.writtenRows(s.OrderBy, s.OrderSwitch, s.Limit, sc); err != nil {
		return nil, err
	}
	if out.Returning, err = b.returningIn(s.Returning, tableReadScope(t, s.Alias, b.s.out)); err != nil {
		return nil, err
	}
	return out, nil
}

// writtenRows binds ORDER BY and LIMIT of an UPDATE or a DELETE, whose
// expressions of ORDER BY read the row of the table of the scope sc. A name
// alone in ORDER BY is a column of the table. ORDER BY calls no aggregate
// function, as WHERE does, and is no ORDER BY SWITCH.
func (b dmlBinder) writtenRows(order []*syntax.OrderItem, sw *syntax.OrderSwitch, limit syntax.Expr, sc *scope) (Rows, error) {
	if sw != nil {
		return Rows{}, topOnlySwitch()
	}
	keys, err := queryBinder(b).orderBy(order, selectPart{sc: sc})
	if err != nil {
		return Rows{}, err
	}
	if len(keys) == 0 {
		keys = nil
	}
	n, err := queryBinder(b).count(limit)
	if err != nil {
		return Rows{}, err
	}
	return Rows{Order: keys, Limit: n}, nil
}

// assignments binds the assignments set of SET, which change a row of the
// table t, with their expressions in the scope sc. It returns the position
// of each column of set in the columns of t, its expression, and its
// OPTIONAL item (or None for an assignment without OPTIONAL). SET names each
// column once. It cannot name a column of the primary key or the tenant
// column, whatever its value: the primary key and the tenant of a row never
// change, so a link that points to a row keeps pointing to it. It cannot
// name a generated column either: the statement computes it from the row
// after SET.
func (b dmlBinder) assignments(set []*syntax.Assignment, t Table, sc *scope) ([]int, []*Expr, []opt.Val[OptionalID], error) {
	targets, values, items := make([]int, len(set)), make([]*Expr, len(set)), make([]opt.Val[OptionalID], len(set))
	for i, a := range set {
		pos, ok := t.Def.ColumnIndexByName(a.Column.Name)
		if !ok || t.Def.Columns[pos].Stage != catalog.StagePublic {
			return nil, nil, nil, notFoundIdent(catalog.ObjectColumn, dberr.Qualified(t.NameIdent, dberr.IdentOf(a.Column)))
		}
		if slices.Contains(targets[:i], int(pos)) {
			return nil, nil, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the statement sets the column %s twice", dberr.IdentOf(a.Column)))
		}
		if t.Def.Columns[pos].Generated != nil {
			return nil, nil, nil, writesGenerated(t.Name, a.Column.Name)
		}
		if t.Def.Columns[pos].ID == t.Def.TenantColumn {
			return nil, nil, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the statement sets the column %s, which is the column of TENANT KEY of the table %s; the tenant of a row does not change", dberr.IdentOf(a.Column), qualifiedIdent(t.Name)))
		}
		if slices.Contains(t.Def.PrimaryKey.Columns, t.Def.Columns[pos].ID) {
			return nil, nil, nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the statement sets the column %s, which is a column of the primary key of the table %s; the primary key of a row does not change, so delete the row and insert a new one", dberr.IdentOf(a.Column), qualifiedIdent(t.Name)))
		}
		targets[i] = int(pos)
		check := func(eb exprBinder) (err error) {
			values[i], err = eb.assigned(a.Value, t.Def.Columns[pos], sc)
			return err
		}
		if a.Optional {
			item, err := exprBinder(b).inOptional(a.At, check)
			if err != nil {
				return nil, nil, nil, err
			}
			items[i] = opt.Some(item)
		} else if err := check(exprBinder(b)); err != nil {
			return nil, nil, nil, err
		}
	}
	return targets, values, items, nil
}

// bindDelete binds DELETE FROM <table> [AS <alias>] [WHERE <condition>]
// [ORDER BY <item>, ...] [LIMIT <count>].
func (b dmlBinder) bindDelete(s *syntax.Delete) (Statement, error) {
	t, err := b.writtenTable(s.Table)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordTablePriv(authz.PrivDelete, t.Schema, t.Object); err != nil {
		return nil, err
	}
	if b.s.ec.job {
		if err := b.s.out.recordTablePriv(authz.PrivJob, t.Schema, t.Object); err != nil {
			return nil, err
		}
		if b.s.ec.cross && t.Def.HasTenant() {
			if err := b.s.out.recordTenantTypePriv(authz.PrivAnyTenant, t.Def.TenantType); err != nil {
				return nil, err
			}
		}
	} else if t.DeleteHooks, err = b.deleteHooks(t, true); err != nil {
		return nil, err
	}
	if s.Alias != nil {
		t.As = s.Alias.Name
		t.AsIdent = dberr.IdentOf(s.Alias)
	}
	sc := tableReadScope(t, s.Alias, b.s.out)
	out := &Delete{Table: t}
	if s.Where != nil {
		if out.Where, err = exprBinder(b).where(s.Where, sc); err != nil {
			return nil, err
		}
	}
	if out.Rows, err = b.writtenRows(s.OrderBy, s.OrderSwitch, s.Limit, sc); err != nil {
		return nil, err
	}
	if out.Returning, err = b.returningIn(s.Returning, tableReadScope(t, s.Alias, b.s.out)); err != nil {
		return nil, err
	}
	return out, nil
}

// bindTruncateTable binds TRUNCATE TABLE <table>. The statement only uses
// the definition of the table, as DELETE does, with the ENFORCED links that
// point to it, which its check reads.
func (b dmlBinder) bindTruncateTable(s *syntax.TruncateTable) (Statement, error) {
	t, err := b.writtenTable(s.Table)
	if err != nil {
		return nil, err
	}
	if err := b.s.out.recordTablePriv(authz.PrivTruncate, t.Schema, t.Object); err != nil {
		return nil, err
	}
	return &TruncateTable{Table: t}, nil
}

// bindPurgeTenant binds PURGE TENANT [FORCE]. The statement removes the
// tenant of the request, which exec.Check requires, and names none itself.
func (b dmlBinder) bindPurgeTenant(s *syntax.PurgeTenant) (Statement, error) {
	if typeID, ok := b.s.cfg.scope.TenantType.Get(); ok {
		if err := b.s.out.recordTenantTypePriv(authz.PrivPurge, typeID); err != nil {
			return nil, err
		}
	}
	return &PurgeTenant{Force: s.Force}, nil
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
	if !ok || typerule.LowerASCII(tf.Name.Name) != "unnest" || len(tf.Args) != 1 {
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
func (b dmlBinder) bindRowQuery(q *syntax.Query, sc *scope) (out *Query, indexed, direct bool, err error) {
	qb := queryBinder(b)
	qb.s.ec.insertLevel, qb.s.ec.insertSelects = sc.level, q.Selects
	subqueries, paths := len(b.s.out.subqueries), len(b.s.out.paths)
	if out, err = qb.bindQuery(q, sc); err != nil {
		return nil, false, false, err
	}
	indexed = paramUnnest(q) && !out.Grouped()
	if indexed {
		b.rowIndexed(q)
	}
	return out, indexed, indexed && len(b.s.out.subqueries) == subqueries && len(b.s.out.paths) == paths, nil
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
		if tf, ok := s.From.First.(*syntax.TableFunc); ok && typerule.LowerASCII(tf.Name.Name) == "unnest" {
			return true
		}
	}
	return false
}

// RowReasons are the reasons of the errors of the check or the write of one
// input row of a statement.
var RowReasons = []reasons.Error{
	reasons.TypeMismatch, reasons.InvalidValue, reasons.ValueOutOfRange, reasons.DivisionByZero, reasons.SizeLimitExceeded,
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
	return e.With(dberr.FieldInt(reasons.MetadataRowIndex, int64(row)))
}

// rowIndexed marks the parameter of the standalone FROM unnest(<parameter>)
// of the query q, for which paramUnnest holds, as RowIndexed: an error of
// an element of its value names the element by rowIndex.
func (b dmlBinder) rowIndexed(q *syntax.Query) {
	p := q.Selects[0].From.First.(*syntax.TableFunc).Args[0].(*syntax.Param)
	if p.Index >= 0 && p.Index < len(b.s.out.params) {
		b.s.out.params[p.Index].RowIndexed = true
	}
}
