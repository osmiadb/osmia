package check

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func (c *TxChecker) checkErrors() error {
	return tablecheck.CheckErrors(c.historyIndex(), &c.idem, c.modelView(), &c.findings, c.errorsAt)
}

func rowStatement(s syntax.Statement) (names []string, ok bool) {
	return tablecheck.RowStatement(s)
}

func (c *TxChecker) errorsAt(i int, stmts []int, tables []string, lsn logentry.LSN) (tablecheck.ErrorObservation, error) {
	op := c.ops[i]
	st, err := c.model.stateAt(tables, lsn)
	if err != nil {
		return tablecheck.ErrorObservation{}, err
	}
	tn, _ := op.Request.Tenant.Get()
	steps := op.Request.Steps()
	b := newBatchRun(st, &entryChanges{}, tn)
	c.outcomeHooks(b, c.leaderTime[lsn], lsn)
	prior := make([]sqlmodel.Result, len(steps))
	hasStepOrDyn := opUsesStepOrDynamic(op)
	for _, j := range stmts {
		var p *syntax.Parsed
		if i < len(c.parsed) && j < len(c.parsed[i]) {
			p = c.parsed[i][j]
		}
		stmt, params, ra, rerr := resolveOpStep(b.catalog(), op.Request, p, c.statements[i][j], steps[j], j, prior)
		if ref, isRef := errors.AsType[*sqlmodel.Refusal](rerr); isRef {
			return tablecheck.ErrorObservation{
				Fails:     b.fails | sqlmodel.FailureOf(ref.Reason.Reason()),
				StepIndex: checkcore.ExpectedStepIndex(op.Request, j),
				CheckMeta: true,
			}, nil
		}
		if rerr != nil {
			return tablecheck.ErrorObservation{}, fmt.Errorf("statement %d: %w", j, rerr)
		}
		res, err := b.run(stmt, params)
		rows := b.takeOutcomes()
		last := b.takeLastResult()
		if sqlmodel.NotRun(err) {
			return tablecheck.ErrorObservation{}, fmt.Errorf("statement %d: %w", j, err)
		}
		if fe, ok := errors.AsType[*sqlmodel.FailError](err); ok {
			return tablecheck.ErrorObservation{
				Fails:     b.fails | fe.Fails,
				StepIndex: checkcore.ExpectedStepIndex(op.Request, j),
				CheckMeta: hasStepOrDyn,
			}, nil
		}
		if err != nil {
			break
		}
		if res != nil {
			prior[j] = *res
		} else if last != nil {
			prior[j] = *last
		}
		if resolved, hasAssert := ra.Get(); hasAssert {
			m, ch, ok := modelCount(res, rows)
			if !ok && last != nil {
				m, ch, ok = last.MatchedCount, last.ChangedCount, true
			}
			if !ok {
				b.fails |= sqlmodel.FailAssert
			} else if ref := resolved.Check(m, ch); ref != nil {
				return tablecheck.ErrorObservation{
					Fails:        b.fails | sqlmodel.FailAssert,
					MatchedCount: m,
					ChangedCount: ch,
					StepIndex:    checkcore.ExpectedStepIndex(op.Request, j),
					CheckMeta:    true,
				}, nil
			}
		}
	}
	return tablecheck.ErrorObservation{Fails: b.fails}, nil
}

func opUsesStepOrDynamic(op history.Op) bool {
	if op.Request == nil || op.Request.Body == nil {
		return false
	}
	for _, st := range op.Request.Steps() {
		if len(st.StepParams) > 0 {
			return true
		}
		if a, ok := st.Assert.Get(); ok {
			if mb, ok := a.Matched.Get(); ok && !isFixedBound(mb) {
				return true
			}
			if cb, ok := a.Changed.Get(); ok && !isFixedBound(cb) {
				return true
			}
		}
	}
	return false
}

func isFixedBound(b history.CountBound) bool {
	if b.Target == nil {
		return false
	}
	return b.Match(history.BoundTargetCases[bool]{
		Count:    func(history.CountTarget) bool { return true },
		Param:    func(history.ParamTarget) bool { return false },
		ParamLen: func(history.ParamLenTarget) bool { return false },
	})
}

func resolveOpStep(cat *sqlmodel.Catalog, req *history.Request, p *syntax.Parsed, fallback syntax.Statement, st history.Step, j int, prior []sqlmodel.Result) (syntax.Statement, []history.Value, opt.Val[sqlmodel.ResolvedAssert], error) {
	steps := req.Steps()
	base := checkcore.StepScopeBase(req, len(steps))
	params := st.Params
	stmt := fallback
	if len(st.StepParams) > 0 {
		if p == nil {
			var perr *syntax.Error
			if p, perr = syntax.Parse(st.SQL); perr != nil {
				return nil, nil, opt.None[sqlmodel.ResolvedAssert](), perr
			}
		}
		if j < base {
			return nil, nil, opt.None[sqlmodel.ResolvedAssert](), &sqlmodel.Refusal{Reason: reasons.InvalidRequest, Msg: "TransactionRequest.execute does not accept step_params"}
		}
		var err error
		if params, err = sqlmodel.ResolveStepParams(cat, p, st.Params, st.StepParams, j-base, prior[base:]); err != nil {
			return nil, nil, opt.None[sqlmodel.ResolvedAssert](), err
		}
		if stmt, err = sqlmodel.Resolve(p.Statement, params); err != nil {
			return nil, nil, opt.None[sqlmodel.ResolvedAssert](), err
		}
	}
	ra := opt.None[sqlmodel.ResolvedAssert]()
	if a, ok := st.Assert.Get(); ok {
		if p == nil {
			var perr *syntax.Error
			if p, perr = syntax.Parse(st.SQL); perr != nil {
				return nil, nil, opt.None[sqlmodel.ResolvedAssert](), perr
			}
		}
		resolved, err := sqlmodel.ResolveAssert(p, cat, a, params)
		if err != nil {
			return nil, nil, opt.None[sqlmodel.ResolvedAssert](), err
		}
		ra = opt.Some(resolved)
	}
	return stmt, params, ra, nil
}

func (m *txModel) tableChanges(names []string, lower, upper logentry.LSN) []logentry.LSN {
	return tablecheck.TableChanges(txModelView{m: m}, names, lower, upper)
}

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
