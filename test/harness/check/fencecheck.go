package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

const (
	FenceCrossSQL     = fencecheck.FenceCrossSQL
	FenceExcludingSQL = fencecheck.FenceExcludingSQL
	FenceViewSQL      = fencecheck.FenceViewSQL
)

type fenceWrite = checkcore.FenceWrite

func (c *TxChecker) beginFences(ch *entryChanges) {
	c.fences.Begin(ch.fences)
}

func (c *TxChecker) applyFences(lsn logentry.LSN, i int, ch *entryChanges) {
	c.fences.Apply(c.historyIndex(), &c.idem, &c.findings, lsn, i, ch.fences, ch.ranges)
}

func (c *TxChecker) checkFences() {
	c.fences.Check(c.historyIndex(), &c.idem, c.modelView(), &c.findings, c.consumes)
}

// CheckFenceTokenLeaks checks EL-1 on the fence tokens of the requests of
// ops: no committed entry of commits and no key or value of the state
// layers holds a fence_token or the random part of one. The DB keeps only
// the SHA-256 digest of a fence_token.
func CheckFenceTokenLeaks(ops []history.Op, commits []history.Commit, layers history.Model) []history.Violation {
	return fencecheck.CheckFenceTokenLeaks(ops, commits, layers)
}
