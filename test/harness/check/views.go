package check

import (
	"iter"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

var (
	_ checkcore.EventSchemaView = eventSchemaView{}
	_ checkcore.StreamView      = (*streamcheck.Checker)(nil)
	_ checkcore.FenceView       = (*fencecheck.Checker)(nil)
	_ checkcore.ConsumerView    = (*consumercheck.Checker)(nil)
)

type eventSchemaView struct {
	c *TxChecker
}

func (e eventSchemaView) EventsCatalog(tables *sqlmodel.Catalog, at logentry.LSN) (*sqlmodel.Catalog, error) {
	return e.c.ddl.EventsCatalog(tables, at, e.c.streams.StreamTableNames, e.c.streams.StreamTable)
}

func (e eventSchemaView) StreamTable(name string) (catalog.Table, bool) {
	return e.c.streams.StreamTable(name)
}

func (e eventSchemaView) StreamID(name string) (logentry.StreamID, bool) {
	return e.c.streams.StreamID(name)
}

func (e eventSchemaView) StreamIDsOf(name string) iter.Seq[logentry.StreamID] {
	return e.c.streams.StreamIDsOf(name)
}

func (e eventSchemaView) StreamName(id logentry.StreamID) (string, bool) {
	return e.c.streams.StreamName(id)
}

func (e eventSchemaView) QueueDef(id catalog.ObjectID) (catalog.Queue, bool) {
	return e.c.consumers.QueueDef(id)
}

func (e eventSchemaView) ConsumerDef(id ids.ObjectID) (catalog.Consumer, bool) {
	return e.c.consumers.ConsumerDef(id)
}

func (e eventSchemaView) ScheduleDef(id catalog.ObjectID) (catalog.Schedule, bool) {
	return e.c.schedules.ScheduleDef(id)
}

func (e eventSchemaView) EventDefAt(id catalog.ObjectID, at logentry.LSN) (sqlmodel.EventDef, bool) {
	return e.c.ddl.EventDefAt(id, at)
}

func (c *TxChecker) historyIndex() *checkcore.HistoryIndex {
	h := c.idem.HistoryIndex(c.ops, c.probes.Statements(), c.probes.RefusedMap(), c.multiShard, c.shardOf)
	h.TenantLayout = c.layout
	h.WallClockMovedFromLife = c.wallClockMovedFromLife
	h.WallClockBackLives = c.wallClockBackLives
	h.ClockPatternLives = c.clockPatternLives
	return h
}

func (c *TxChecker) purgeIndex() *checkcore.PurgeIndex {
	return c.idem.PurgeIndex(c.ops, c.probes.Statements(), c.probes.RefusedMap(), c.multiShard, c.shardOf)
}

func (c *TxChecker) modelView() checkcore.ModelView {
	return c.model.View(tablecheck.MatchPageResult)
}

func (c *TxChecker) sharedEnv() sharedcheck.Env {
	return sharedcheck.Env{
		History:     c.historyIndex(),
		Idempotency: c.idem.Index(),
		Model:       c.modelView(),
		TokenBounds: c.probes.TokenBounds(),
	}
}

func (c *TxChecker) streamEnv() streamcheck.Env {
	return streamcheck.Env{
		History:  c.historyIndex(),
		Idem:     c.idem.Index(),
		Purges:   c.purgeIndex(),
		Model:    c.modelView(),
		Findings: &c.findings,
		Hooks:    streamHooks{c: c},
	}
}

func (c *TxChecker) consumerEnv() consumercheck.Env {
	return consumercheck.Env{
		History:                c.historyIndex(),
		Idem:                   c.idem.Index(),
		Model:                  c.modelView(),
		EventSchema:            eventSchemaView{c: c},
		Streams:                &c.streams,
		Fences:                 &c.fences,
		Findings:               &c.findings,
		Consumes:               c.consumes,
		Hooks:                  consumerHooks{c: c},
		WallClockMovedFromLife: c.wallClockMovedFromLife,
		CanSnapshotExpire: func(life, sent, recorded int) bool {
			return clockcheck.CanSnapshotExpireRecorded(c.lives, c.events, life, sent, recorded)
		},
	}
}

func (c *TxChecker) scheduleEnv() schedulecheck.Env {
	return schedulecheck.Env{
		History:     c.historyIndex(),
		Idem:        c.idem.Index(),
		EventSchema: eventSchemaView{c: c},
		Streams:     &c.streams,
		Consumers:   &c.consumers,
		Findings:    &c.findings,
		Consumes:    c.consumes,
	}
}

func (c *TxChecker) ddlEnv() ddlcheck.Env {
	return ddlcheck.Env{
		History:          c.historyIndex(),
		Idempotency:      c.idem.Index(),
		Model:            c.modelView(),
		Streams:          &c.streams,
		StreamTable:      c.streams.StreamTable,
		StreamTableNames: c.streams.StreamTableNames,
		CheckReadOrder: func(i, j int, name string, read []ddlcheck.ReadOrderEvent) {
			events := make([]streamcheck.ReadEvent, len(read))
			for k, e := range read {
				events[k] = streamcheck.ReadEvent{Seq: e.Seq, Visible: e.Visible}
			}
			c.streams.CheckReadOrder(c.streamEnv(), i, j, name, events)
		},
		Findings: &c.findings,
	}
}

func (c *TxChecker) eventStraddleEnv() ddlcheck.EventStraddleEnv {
	// checkPlanned gives the violations of the plan to CheckOnlineChanges.
	_, brokenAt := checkPlanned(c.ops, c.windows, c.lives, c.events)
	return ddlcheck.EventStraddleEnv{
		Ops:     c.ops,
		Windows: c.windows,
		CanSnapshotExpire: func(op history.Op) bool {
			return clockcheck.CanSnapshotExpire(c.lives, c.events, op)
		},
		PlanBrokenAt: brokenAt,
		Findings:     &c.findings,
	}
}

func (c *TxChecker) probeEnv() probecheck.Env {
	return probecheck.Env{
		History:         c.historyIndex(),
		Idempotency:     c.idem.Index(),
		Model:           c.modelView(),
		Findings:        &c.findings,
		Consumes:        c.consumes,
		StaticRefusal:   staticRefusalAll(c.probes.Statements),
		WrittenTable:    writtenTable,
		RowStatement:    rowStatement,
		DryRunAt:        c.dryRunAt,
		MatchPageResult: tablecheck.MatchPageResult,
		CanSnapshotExpire: func(op history.Op) bool {
			return clockcheck.CanSnapshotExpire(c.lives, c.events, op)
		},
		ObsReadsShared: func(obs []observation) bool {
			return sharedcheck.ObsReadsShared(c.modelView(), obs)
		},
		MatchTenantShared: func(i int, obs []observation, done []int, accept acceptState) (sharedSnap, bool, error) {
			return sharedcheck.MatchTenantSharedIn(&c.shared, c.sharedEnv(), i, obs, done, accept)
		},
		CompositeSource: c.model.CompositeSource,
		CommitResults: func(lsn logentry.LSN, op int) (int, []history.StepResult, bool) {
			return c.idem.CommitResults(c.ops, c.probes.Statements(), lsn, op)
		},
		TableChanges: func(tables []string, lower, upper logentry.LSN) []logentry.LSN {
			return tablecheck.TableChanges(c.modelView(), tables, lower, upper)
		},
	}
}

func extractMetaScope(m *txmodel.Model, mv checkcore.ModelView, ch *txmodel.EntryChanges) *objectScope {
	return sharedcheck.ExtractMetaScope(mv, sharedcheck.MetaScopeChanges{
		System:         ch.System,
		Other:          ch.Other,
		Ranges:         ch.Ranges,
		Names:          ch.Names,
		Tables:         ch.Tables,
		StreamNames:    ch.StreamNames,
		Streams:        ch.Streams,
		TypeNames:      ch.TypeNames,
		Types:          ch.Types,
		Consumers:      ch.Consumers,
		ConsumerNames:  ch.ConsumerNames,
		DroppedObjects: ch.DroppedObjects,
		Deletes:        ch.Deletes,
		StreamNamesOf:  m.StreamNamesOf,
		TypeNamesOf:    m.TypeNamesOf,
		HasStreamName:  m.HasStreamName,
		HasTypeName:    m.HasTypeName,
	})
}

func extractCommitScope(env sharedcheck.Env, i int, stmts []syntax.Statement, ch *txmodel.EntryChanges) *objectScope {
	return sharedcheck.ExtractCommitScope(env, i, stmts, sharedcheck.CommitScopeChanges{
		Events:      len(ch.Events),
		ConsumerOps: len(ch.CState),
		RowTables:   ch.RowTables,
		DeletedTables: func(yield func(catalog.ObjectID) bool) {
			for _, k := range slices.Sorted(maps.Keys(ch.DeletedRows)) {
				if !yield(ch.DeletedRows[k].Table) {
					return
				}
			}
		},
	})
}
