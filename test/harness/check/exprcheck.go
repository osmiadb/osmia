package check

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// errorFailures are the failures of the errors of the evaluation of the
// expressions, ruleFailures those of the rules of the tables, and
// typeFailures those of a value of another type than its place, and
// assertFailures that of an assert of a statement whose count does not
// pass, which checkErrors checks.
const (
	errorFailures   = sqlmodel.FailRange | sqlmodel.FailZero | sqlmodel.FailInvalid | sqlmodel.FailNotNull
	ruleFailures    = sqlmodel.FailUnique | sqlmodel.FailCheck | sqlmodel.FailReference | sqlmodel.FailDependents
	typeFailures    = sqlmodel.FailType
	assertFailures  = sqlmodel.FailAssert
	checkedFailures = errorFailures | ruleFailures | typeFailures | assertFailures
)

// checkErrors checks the error of each request that failed with the reason
// of an error of an expression: VALUE_OUT_OF_RANGE, DIVISION_BY_ZERO,
// INVALID_VALUE, or NOT_NULL_VIOLATION, of a rule of the tables: UNIQUE_VIOLATION,
// CHECK_VIOLATION, REFERENCE_VIOLATION, or DEPENDENTS_EXIST, or of a value
// of another type than the column that it goes into: TYPE_MISMATCH, which
// a write of a Struct whose fields a change changed gets, or of an assert
// of a statement whose count does not pass: ASSERTION_FAILED. The statements
// of the request run on the states that it can have read, as in checkReads,
// and one of them gives an error with that reason. The load causes the
// errors of the expressions only with such statements. A request whose
// statements give no such error on any of those states read a state that no
// commit made, or computed another value than the rules give: a violation
// of TX-4. The checks run the requests whose statements read and write rows,
// truncate a table, or purge a tenant, and leave out the insert of the
// marker, which reads nothing, but for the errors of the rules: the marker
// of another send of an idempotency key fails the insert of the marker with
// UNIQUE_VIOLATION. They leave out a request with the error of a rule that
// creates or drops a table, and the TYPE_MISMATCH of a request of the
// worker of the changes and of a Transaction across a committed change,
// which the check of the online changes checks (opcheck.go).
func (c *TxChecker) checkErrors() error {
	done := c.done()
	for i, op := range c.ops {
		want := sqlmodel.FailureOf(op.Reason) & checkedFailures
		if want == sqlmodel.FailType {
			if _, judged := straddleOf(c.ops, i); op.Request.Planned || judged {
				continue
			}
		}
		if op.Outcome != history.Fail || want == 0 || Replayed(op) || isInvalidPageProbe(op) || c.refused[i] {
			continue
		}
		var stmts []int
		names := map[string]bool{}
		runs := true
		for j, s := range c.statements[i] {
			tables, ok := rowStatement(s)
			switch {
			case !ok:
				runs = false
			case len(tables) == 1 && workload.IsMarkerTable(tables[0]) && want&ruleFailures == 0:
				continue
			}
			for _, name := range tables {
				names[name] = true
			}
			stmts = append(stmts, j)
		}
		switch {
		case !runs && want&(ruleFailures|assertFailures) != 0:
			continue
		case !runs:
			c.add("", "operation %d failed with %s, which the load causes only with statements that read and write rows", op.ID, op.Reason)
			continue
		}
		lower, upper, _ := c.window(i, done)
		tables := slices.Sorted(maps.Keys(names))
		var got sqlmodel.Failures
		for _, lsn := range c.model.tableChanges(tables, lower, upper) {
			f, err := c.errorsAt(i, stmts, tables, lsn)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
			if got |= f; got&want != 0 {
				break
			}
		}
		if got&want == 0 {
			c.add("TX-4", "operation %d failed with %s, and its statements give that error on no committed state from LSN %d to LSN %d: they can give %s", op.ID, op.Reason, lower, upper, got&checkedFailures)
		}
	}
	return nil
}

// rowStatement returns the names of the tables of a statement that reads
// or writes rows: the table that it writes, first, and the tables that it
// reads. A read without FROM has none, a TRUNCATE TABLE has its table, and a
// PURGE TENANT, an EMIT, a TRUNCATE STREAM, a SET AUTO_INCREMENT, a FENCE
// TENANT, and an UNFENCE TENANT have none. ok is false for another
// statement, and for a statement of a form that the checks do not run.
func rowStatement(s syntax.Statement) (names []string, ok bool) {
	var target string
	var exprs []syntax.Expr
	var queries []*syntax.Query
	switch s := s.(type) {
	case *syntax.Query:
		queries = []*syntax.Query{s}
	case *syntax.Insert:
		if s.Table == nil {
			// An INSERT INTO dead_letters() writes no row.
			return nil, true
		}
		target = s.Table.Name.Name
		for _, tuple := range s.Values {
			exprs = append(exprs, tuple...)
		}
		if s.Query != nil {
			queries = append(queries, s.Query)
		}
	case *syntax.Update:
		target = s.Table.Name.Name
		for _, a := range s.Set {
			exprs = append(exprs, a.Value)
		}
		exprs = append(exprs, s.Where)
		for _, o := range s.OrderBy {
			exprs = append(exprs, o.Expr)
		}
	case *syntax.Delete:
		if s.Table == nil {
			return nil, false
		}
		target, exprs = s.Table.Name.Name, []syntax.Expr{s.Where}
		for _, o := range s.OrderBy {
			exprs = append(exprs, o.Expr)
		}
	case *syntax.TruncateTable:
		return []string{s.Table.Name.Name}, true
	case *syntax.PurgeTenant, *syntax.Emit, *syntax.TruncateStream, *syntax.SetAutoIncrement, *syntax.FenceTenant, *syntax.UnfenceTenant:
		return nil, true
	default:
		return nil, false
	}
	add := func(name string) {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	if target != "" {
		add(target)
	}
	for _, e := range exprs {
		if err := exprQueries(e, func(q *syntax.Query) error { queries = append(queries, q); return nil }); err != nil {
			return nil, false
		}
	}
	for _, q := range queries {
		if err := queryTables(q, add); err != nil {
			return nil, false
		}
	}
	return names, true
}

// errorsAt returns the reasons of the errors that the statements stmts of
// operation i can give on the state at lsn of the tables: of each statement
// up to the first that fails. A statement with an assert whose count on the
// state does not pass fails with ASSERTION_FAILED, and one whose count the
// model does not give can.
func (c *TxChecker) errorsAt(i int, stmts []int, tables []string, lsn logentry.LSN) (sqlmodel.Failures, error) {
	op := c.ops[i]
	st, err := c.model.stateAt(tables, lsn)
	if err != nil {
		return 0, err
	}
	tn, _ := op.Request.Tenant.Get()
	b := newBatchRun(st, &entryChanges{}, tn)
	c.outcomeHooks(b, c.leaderTime[lsn])
	for _, j := range stmts {
		res, err := b.run(c.statements[i][j], op.Request.Steps()[j].Params)
		rows := b.takeOutcomes()
		if sqlmodel.NotRun(err) {
			return 0, fmt.Errorf("statement %d: %w", j, err)
		}
		if fe, ok := errors.AsType[*sqlmodel.FailError](err); ok {
			return b.fails | fe.Fails, nil
		}
		if err != nil {
			break
		}
		if a := op.Request.Steps()[j].Assert; a != nil {
			if n, ok := modelCount(res, rows); !ok {
				b.fails |= sqlmodel.FailAssert
			} else if !a.Holds(n) {
				return b.fails | sqlmodel.FailAssert, nil
			}
		}
	}
	return b.fails, nil
}

// stateAt returns a model that holds the tables of the names at lsn, for
// the statements that read and write their rows. The keys of the rows are
// the texts of their keys.
func (m *txModel) stateAt(names []string, lsn logentry.LSN) (*txModel, error) {
	s := newTxModel()
	s.types, s.typeNames = m.types, m.typeNames
	for _, name := range m.linked(names) {
		v := m.version(name, lsn)
		if v.table == nil {
			continue
		}
		s.names[name], s.tables[v.table.ID] = v.table.ID, v.table
		for _, r := range v.keyed("") {
			s.putRow(v.table.ID, r.Key, storedRow{key: r.Key, values: r.Values})
		}
	}
	return s, s.buildCatalog()
}

// tableChanges returns the LSNs from lower to upper at which the state of a
// table of the names can differ from the LSN before: lower, and each LSN
// after it up to upper at which a version starts.
func (m *txModel) tableChanges(names []string, lower, upper logentry.LSN) []logentry.LSN {
	return m.changes([]observation{{spec: readSpec{tables: names}}}, lower, upper)
}
