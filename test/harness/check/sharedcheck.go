package check

import (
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

func (c *TxChecker) sharedState() *sharedcheck.State {
	return &sharedcheck.State{
		History:          c.historyIndex(),
		Idempotency:      c.idempotencyIndex(),
		Model:            c.modelView(),
		TokenBounds:      c.tokenBounds,
		MetaLSNs:         c.metaLSNs,
		Shard0LSNs:       c.shard0LSNs,
		MaxSharedLSN:     c.maxSharedLSN,
		ShardCausalFloor: c.shardCausalFloor,
		SharedLinearize:  c.sharedLinearize,
		SharedSeen:       c.sharedSeen,
		MetaChanged:      c.metaChanged,
		CommitScope:      c.commitScope,
		BeforeMeta:       c.beforeMeta,
	}
}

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
		StreamNameOf: func(id catalog.ObjectID) (string, bool) {
			for name, sid := range c.model.streams {
				if sid == id {
					return name, true
				}
			}
			return "", false
		},
		TypeNameOf: func(id catalog.ObjectID) (string, bool) {
			for name, tid := range c.model.typeNames {
				if tid == id {
					return name, true
				}
			}
			return "", false
		},
		HasStreamName: func(name string) bool { return c.model.streams[name] != 0 },
		HasTypeName:   func(name string) bool { return c.model.typeNames[name] != 0 },
	})
}

func (c *TxChecker) extractOpScope(i int) *objectScope {
	return sharedcheck.ExtractOpScope(c.sharedState(), i)
}

func (c *TxChecker) extractCommitScope(i int, stmts []syntax.Statement, ch *entryChanges) *objectScope {
	return sharedcheck.ExtractCommitScope(c.sharedState(), i, stmts, sharedcheck.CommitScopeChanges{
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
	return sharedcheck.LowerShard0By(c.sharedState(), start)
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
	return sharedcheck.SharedCommitCandidates(c.sharedState(), sid, lsn)
}

func (c *TxChecker) renamedSharedCandidates(sid ids.ShardID, lsn, at logentry.LSN) []logentry.LSN {
	return sharedcheck.RenamedSharedCandidates(c.sharedState(), sid, lsn, at)
}

func (c *TxChecker) linearizesBefore(lsn logentry.LSN, i int, sid ids.ShardID, at logentry.LSN) bool {
	return sharedcheck.LinearizesBefore(c.sharedState(), lsn, i, sid, at)
}

func (c *TxChecker) recordSharedSeen(lsn logentry.LSN, stmts []syntax.Statement, sharedLSN logentry.LSN, fits func(logentry.LSN) (bool, error)) error {
	return sharedcheck.RecordSharedSeen(c.sharedState(), lsn, stmts, sharedLSN, fits)
}

func (c *TxChecker) obsReadsShared(obs []observation) bool {
	return sharedcheck.ObsReadsShared(c.modelView(), obs)
}

func (c *TxChecker) matchTenantSharedIn(i int, obs []observation, done []int, accept acceptState) (sharedSnap, bool, error) {
	return sharedcheck.MatchTenantSharedIn(c.sharedState(), i, obs, done, accept)
}

func (m *txModel) sharedAt(s0 logentry.LSN) map[catalog.ObjectID]*sharedRows {
	return sharedcheck.SharedAt(txModelView{m: m}, s0)
}

func (m *txModel) tenantSharedSource(mLSN, tLSN, s0LSN logentry.LSN, tn string) source {
	return checkcore.TenantSharedSource(txModelView{m: m}, mLSN, tLSN, s0LSN, tn)
}

func (c *TxChecker) checkSharedIsolation() {
	c.withFindings(func(f *checkcore.Findings) {
		sharedcheck.CheckSharedIsolation(c.historyIndex(), c.modelView(), f)
	})
}

func (c *TxChecker) reorderSharedCommits(commits []logentry.LSN) ([]logentry.LSN, bool) {
	return sharedcheck.ReorderSharedCommits(c.sharedState(), commits)
}

func (c *TxChecker) reorderedReadSlots(opIdx int, obs []observation, commits []logentry.LSN, done []int) []int {
	return sharedcheck.ReorderedReadSlots(c.sharedState(), opIdx, obs, commits, done)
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
