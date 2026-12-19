package check

import (
	"iter"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

// ErrSharedOrderCycle reports that cross-shard SHARED linearization edges form
// a cycle with per-shard commit order or Meta catalog epoch boundaries.
var ErrSharedOrderCycle = sharedcheck.ErrSharedOrderCycle

type sharedSnap = checkcore.SharedSnap
type objectScope = sharedcheck.ObjectScope
type sharedRows = sharedcheck.SharedRows
type tableScope = sharedcheck.TableScope

func (c *TxChecker) extractMetaScope(ch *entryChanges) *objectScope {
	return sharedcheck.ExtractMetaScope(c.modelView(), sharedcheck.MetaScopeChanges{
		System:         ch.system,
		Other:          ch.other,
		Ranges:         ch.ranges,
		Names:          ch.names,
		Tables:         ch.tables,
		StreamNames:    ch.streamNames,
		Streams:        ch.streams,
		TypeNames:      ch.typeNames,
		Types:          ch.types,
		Consumers:      ch.consumers,
		ConsumerNames:  ch.consumerNames,
		DroppedObjects: ch.droppedObjects,
		Deletes:        ch.deletes,
		StreamNamesOf: func(id catalog.ObjectID) iter.Seq[string] {
			return func(yield func(string) bool) {
				for name, sid := range c.model.streams {
					if sid == id && !yield(name) {
						return
					}
				}
			}
		},
		TypeNamesOf: func(id catalog.ObjectID) iter.Seq[string] {
			return func(yield func(string) bool) {
				for name, tid := range c.model.typeNames {
					if tid == id && !yield(name) {
						return
					}
				}
			}
		},
		HasStreamName: func(name string) bool { return c.model.streams[name] != 0 },
		HasTypeName:   func(name string) bool { return c.model.typeNames[name] != 0 },
	})
}

func (c *TxChecker) extractOpScope(i int) *objectScope {
	return sharedcheck.ExtractOpScope(c.sharedEnv(), i)
}

func (c *TxChecker) extractCommitScope(i int, stmts []syntax.Statement, ch *entryChanges) *objectScope {
	return sharedcheck.ExtractCommitScope(c.sharedEnv(), i, stmts, sharedcheck.CommitScopeChanges{
		Events:      len(ch.events),
		ConsumerOps: len(ch.cstate),
		RowTables:   ch.rowTables,
		DeletedTables: func(yield func(catalog.ObjectID) bool) {
			for _, ref := range ch.deletedRows {
				if !yield(ref.table) {
					return
				}
			}
		},
	})
}

func (c *TxChecker) lowerShard0By(start int) logentry.LSN {
	return sharedcheck.LowerShard0By(&c.shared, c.sharedEnv(), start)
}

func (c *TxChecker) entryReadsMatch(outcome ProbeOutcome, i int) bool {
	return sharedcheck.EntryReadsMatch(c.historyIndex(), outcome, i)
}

func stmtReadTables(s syntax.Statement, add func(string)) bool {
	return sharedcheck.StmtReadTables(s, add)
}

func (c *TxChecker) readsShared(stmts []syntax.Statement) bool {
	return sharedcheck.ReadsShared(c.modelView(), stmts)
}

func (c *TxChecker) sharedCommitCandidates(sid ids.ShardID, lsn logentry.LSN) []logentry.LSN {
	return sharedcheck.SharedCommitCandidates(&c.shared, sid, lsn)
}

func (c *TxChecker) renamedSharedCandidates(sid ids.ShardID, lsn, at logentry.LSN) []logentry.LSN {
	return sharedcheck.RenamedSharedCandidates(&c.shared, c.sharedEnv(), sid, lsn, at)
}

func (c *TxChecker) linearizesBefore(lsn logentry.LSN, i int, sid ids.ShardID, at logentry.LSN) bool {
	return sharedcheck.LinearizesBefore(&c.shared, c.sharedEnv(), lsn, i, sid, at)
}

func (c *TxChecker) recordSharedSeen(lsn logentry.LSN, stmts []syntax.Statement, sharedLSN logentry.LSN, fits func(logentry.LSN) (bool, error)) error {
	return sharedcheck.RecordSharedSeen(&c.shared, c.sharedEnv(), lsn, stmts, sharedLSN, fits)
}

func (c *TxChecker) obsReadsShared(obs []observation) bool {
	return sharedcheck.ObsReadsShared(c.modelView(), obs)
}

func (c *TxChecker) matchTenantSharedIn(i int, obs []observation, done []int, accept acceptState) (sharedSnap, bool, error) {
	return sharedcheck.MatchTenantSharedIn(&c.shared, c.sharedEnv(), i, obs, done, accept)
}

func (m *txModel) sharedAt(s0 logentry.LSN) map[catalog.ObjectID]*sharedRows {
	return sharedcheck.SharedAt(txModelView{m: m}, s0)
}

func (m *txModel) tenantSharedSource(mLSN, tLSN, s0LSN logentry.LSN, tn string) source {
	return checkcore.TenantSharedSource(txModelView{m: m}, mLSN, tLSN, s0LSN, tn)
}

func (c *TxChecker) checkSharedIsolation() {
	sharedcheck.CheckSharedIsolation(c.historyIndex(), c.modelView(), &c.findings)
}

func (c *TxChecker) reorderSharedCommits(commits []logentry.LSN) ([]logentry.LSN, bool) {
	return sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), commits)
}

func (c *TxChecker) reorderedReadSlots(opIdx int, obs []observation, commits []logentry.LSN, done []int) []int {
	return sharedcheck.ReorderedReadSlots(&c.shared, c.sharedEnv(), opIdx, obs, commits, done)
}

func tableScopes(stmts [][]syntax.Statement) map[string]tableScope {
	return sharedcheck.TableScopes(stmts)
}

func staticRefusal(req *history.Request, stmts []syntax.Statement, scopes map[string]tableScope) (why, inv string) {
	return sharedcheck.StaticRefusal(req, stmts, scopes)
}

func writtenTable(s syntax.Statement) (name string, rows bool) {
	return sharedcheck.WrittenTable(s)
}
