package check

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func (c *TxChecker) checkErrors() error {
	var err error
	c.withFindings(func(f *checkcore.Findings) {
		err = tablecheck.CheckErrors(c.historyIndex(), c.idempotencyIndex(), c.modelView(), f, c.errorsAt)
	})
	return err
}

func rowStatement(s syntax.Statement) (names []string, ok bool) {
	return tablecheck.RowStatement(s)
}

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
