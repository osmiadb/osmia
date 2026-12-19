package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/history"
)

// keyGroup is the sends of one idempotency key of one tenant belonging to one
// logical request.
type keyGroup = checkcore.KeyGroup

func (c *TxChecker) groupKeys() error {
	return idempotency.GroupKeys(c.ops, c.statements, &c.idem)
}

func (c *TxChecker) countRecordCommits(commits []history.Commit) error {
	return idempotency.CountRecordCommits(c.ops, &c.idem, commits)
}

func (c *TxChecker) sends(i int) []int {
	return c.idem.Sends(c.ops, i)
}

func (c *TxChecker) sentMarker(i int) bool {
	return c.idem.SentMarker(c.ops, c.statements, i)
}

func (c *TxChecker) executor(g int) int {
	return c.idem.Executor(c.ops, c.statements, g)
}

func (c *TxChecker) canCommit(g int) bool {
	return c.idem.CanCommit(c.ops, g)
}

func (c *TxChecker) entryResults(i int) []history.StepResult {
	return c.idem.EntryResults(c.ops, c.statements, i)
}

func (c *TxChecker) started(i int) int {
	return c.idem.Started(c.ops, i)
}

// Replayed reports whether op got the first response of its key replayed.
func Replayed(op history.Op) bool { return checkcore.Replayed(op) }

func (c *TxChecker) checkRecords(lsn logentry.LSN, i int, ch *entryChanges) error {
	return idempotency.CheckRecords(c.ops, &c.idem, &c.findings, lsn, i, ch.records, ch.recordDeletes)
}

func (c *TxChecker) checkKeys(done []int) {
	idempotency.CheckKeys(c.historyIndex(), &c.idem, c.purgeIndex(), &c.findings, done)
}

func (c *TxChecker) emitCommitCandidates(i int, done []int) []logentry.LSN {
	return idempotency.EmitCommitCandidates(c.historyIndex(), &c.idem, c.purgeIndex(), i, done)
}

func (c *TxChecker) purgeAfter(tn string, lsn logentry.LSN) logentry.LSN {
	at, _ := c.purgeIndex().PurgeAfter(tn, lsn)
	return at
}

func formatCandidateLSNs(lsns []logentry.LSN) string {
	return idempotency.FormatCandidateLSNs(lsns)
}
