package check

import (
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

type genRow = tablecheck.GenRow

// SerialRequest returns the request that the serial run sends for the
// operation of the step.
func (c *TxChecker) SerialRequest(s SerialStep) history.Request {
	return tablecheck.SerialRequest(tablecheck.SerialInputs{
		History:    c.historyIndex(),
		Model:      c.modelView(),
		EntryReads: c.probes.EntryReads(),
		NowOrigins: c.probes.NowOrigins(),
		Numbers:    c.tables.NumbersMap(),
		GenRows:    c.tables.GenRowsMap(),
		LeftOut:    serialLeftOut,
	}, s.Op, s.Commit)
}

const serialSuffix = ".serial"

func renameAfterCancel(steps []history.Step) []history.Step {
	return tablecheck.RenameAfterCancel(steps)
}

func replaceSteps(req history.Request, steps []history.Step) history.Request {
	return tablecheck.ReplaceSteps(req, steps)
}
