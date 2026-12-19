package check

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

type genRow = tablecheck.GenRow
type recorded = tablecheck.Recorded

func genRows(m *txModel, ch *entryChanges) []genRow {
	return tablecheck.GenRows(txModelView{m: m}, func(yield func(*catalog.Table, []history.Value) bool) {
		for k, r := range ch.stored {
			if !yield(ch.rowTables[k], r.values) {
				return
			}
		}
	})
}

func (c *TxChecker) checkIDs() {
	c.withFindings(func(f *checkcore.Findings) {
		tablecheck.CheckIDs(c.historyIndex(), c.idempotencyIndex(), c.genRows, f)
	})
}

// SerialRequest returns the request that the serial run sends for the
// operation of the step.
func (c *TxChecker) SerialRequest(s SerialStep) history.Request {
	return tablecheck.SerialRequest(tablecheck.SerialInputs{
		History:    c.historyIndex(),
		Model:      c.modelView(),
		EntryReads: c.entryReads,
		NowOrigins: c.nowOrigins,
		Numbers:    c.numbers,
		GenRows:    c.genRows,
		LeftOut:    serialLeftOut,
	}, s.Op, s.Commit)
}

const serialSuffix = ".serial"

func renameAfterCancel(steps []history.Step) []history.Step {
	return tablecheck.RenameAfterCancel(steps)
}

func (c *TxChecker) serialValues(s SerialStep) history.Request {
	return c.SerialRequest(s)
}

func replaceSteps(req history.Request, steps []history.Step) history.Request {
	return tablecheck.ReplaceSteps(req, steps)
}
