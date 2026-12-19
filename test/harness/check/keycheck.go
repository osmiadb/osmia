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
	idx := c.idempotencyIndex()
	err := idempotency.GroupKeys(c.ops, c.statements, idx)
	c.group, c.groups = idx.Group, idx.Groups
	return err
}

func (c *TxChecker) countRecordCommits(commits []history.Commit) error {
	idx := c.idempotencyIndex()
	err := idempotency.CountRecordCommits(c.ops, idx, commits)
	c.groups = idx.Groups
	return err
}

func (c *TxChecker) sends(i int) []int {
	return c.idempotencyIndex().Sends(c.ops, i)
}

func (c *TxChecker) sentMarker(i int) bool {
	return c.idempotencyIndex().SentMarker(c.ops, c.statements, i)
}

func (c *TxChecker) executor(g int) int {
	return c.idempotencyIndex().Executor(c.ops, c.statements, g)
}

func (c *TxChecker) canCommit(g int) bool {
	return c.idempotencyIndex().CanCommit(c.ops, g)
}

func (c *TxChecker) entryResults(i int) []history.StepResult {
	return c.idempotencyIndex().EntryResults(c.ops, c.statements, i)
}

func (c *TxChecker) started(i int) int {
	return c.idempotencyIndex().Started(c.ops, i)
}

// Replayed reports whether op got the first response of its key replayed.
func Replayed(op history.Op) bool { return checkcore.Replayed(op) }

func (c *TxChecker) checkRecords(lsn logentry.LSN, i int, ch *entryChanges) error {
	var err error
	c.withFindings(func(f *checkcore.Findings) {
		err = idempotency.CheckRecords(c.ops, c.idempotencyIndex(), f, lsn, i, ch.records, ch.recordDeletes)
	})
	return err
}

func (c *TxChecker) checkKeys(done []int) {
	c.withFindings(func(f *checkcore.Findings) {
		idempotency.CheckKeys(c.historyIndex(), c.idempotencyIndex(), c.purgeIndex(), f, done)
	})
}

func (c *TxChecker) emitCommitCandidates(i int, done []int) []logentry.LSN {
	return idempotency.EmitCommitCandidates(c.historyIndex(), c.idempotencyIndex(), c.purgeIndex(), i, done)
}

func (c *TxChecker) purgeAfter(tn string, lsn logentry.LSN) logentry.LSN {
	at, _ := c.purgeIndex().PurgeAfter(tn, lsn)
	return at
}

func formatCandidateLSNs(lsns []logentry.LSN) string {
	return idempotency.FormatCandidateLSNs(lsns)
}
