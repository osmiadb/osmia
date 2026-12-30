package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The methods and the functions of this file show what the checks of the
// transactions read from a history, for the tests of the runs on a server,
// which check the checks on the histories of those runs. The callers do not
// change what they return.

// BoundSteps returns the statements of the commit at lsn of a transaction
// that ran across a rename, in the names of the state before its entry
// (tablecheck.RenamedSteps), and false for another commit.
func (c *TxChecker) BoundSteps(lsn logentry.LSN) ([]history.Step, bool) {
	return c.idem.BoundSteps(lsn)
}

// CommitOp returns the operation of the commit at lsn of a batch, and false
// for another commit.
func (c *TxChecker) CommitOp(lsn logentry.LSN) (int, bool) {
	return c.idem.CommitOp(lsn)
}

// CommitOps returns the candidate operation indices that may have produced
// the commit at lsn (never a Fail or replayed send), and false when no
// committing operation is attributed to lsn.
func (c *TxChecker) CommitOps(lsn logentry.LSN) ([]int, bool) {
	return c.idem.CommitOps(c.ops, c.probes.Statements(), lsn)
}

// Committed returns the LSNs of the commits of operation i.
func (c *TxChecker) Committed(i int) []logentry.LSN { return c.idem.Committed(i) }

// ShardCausalFloor returns the lowest Shard 0 state that the commit at lsn
// on a Data Shard follows.
func (c *TxChecker) ShardCausalFloor(lsn logentry.LSN) logentry.LSN {
	return c.shared.ShardCausalFloorAt(lsn)
}

// SharedSeen returns the Shard 0 state that the commit at lsn read its
// SHARED tables at, or 0.
func (c *TxChecker) SharedSeen(lsn logentry.LSN) logentry.LSN { return c.shared.SharedSeenAt(lsn) }

// MetaLSNs returns the LSNs of the commits on Meta that change the catalog.
func (c *TxChecker) MetaLSNs() []logentry.LSN { return c.shared.MetaLSNs() }

// MatchedSharedSnap returns the Shard 0 state and the state of the Data
// Shard of the tenant that the reads of operation i matched.
func (c *TxChecker) MatchedSharedSnap(i int) (shard0, tenant logentry.LSN, ok bool) {
	s, ok := c.probes.MatchedSharedSnap(i)
	return s.Shard0, s.Tenant, ok
}

// SerialNumbers returns the statements that the serial run sends for
// operation i, whose commit is at lsn, with the numbers of the
// AUTO_INCREMENT columns of the commit.
func (c *TxChecker) SerialNumbers(i int, lsn logentry.LSN) []history.Step {
	return tablecheck.SerialNumbers(c.modelView(), c.probes.Statements()[i], c.probes.EntryReads(), lsn, *c.ops[i].Request, c.tables.Numbers(lsn))
}

// CommitView is what the checks decode of a commit: the markers of its
// entry, and the tables of the names of the state after it.
type CommitView = txmodel.CommitView

// CommitViews decodes the commits in their order as the checks do, and
// returns what they decode of each.
func CommitViews(commits []history.Commit) ([]CommitView, error) {
	return txmodel.DecodeCommitViews(commits)
}
