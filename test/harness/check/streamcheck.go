package check

import (
	"iter"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func EventText(e logentry.StreamEvent) (typ, payload string) {
	return checkcore.EventText(e)
}
func PayloadTag(p []byte) string {
	return checkcore.PayloadTag(p)
}
func EventIDText(id [16]byte) string {
	return checkcore.EventIDText(id)
}
func StreamRead(s syntax.Statement) (name string, scheduled, ok bool) {
	return checkcore.StreamRead(s)
}

func (c *TxChecker) checkReadOrder(i, j int, name string, read []streamcheck.ReadEvent) {
	c.streams.CheckReadOrder(c.streamEnv(), i, j, name, read)
}

func (c *TxChecker) quietWindows() func(i int) (lo, hi logentry.LSN, ok bool) {
	return c.streams.QuietWindows(c.streamEnv())
}

func (c *TxChecker) checkExtends() {
	c.streams.CheckExtends(c.streamEnv())
}

func (c *TxChecker) loadEmits(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error) {
	return c.streams.LoadEmits(c.streamEnv(), i, j, w, s, params)
}

func eventHeldScope(ev checkcore.StreamEventView) [2]checkcore.HeldScope {
	var ts checkcore.HeldScope = checkcore.NoTenantHeld{}
	if tn, ok := ev.Tenant.Get(); ok {
		ts = checkcore.TenantHeld{Tenant: tn}
	}
	return [2]checkcore.HeldScope{checkcore.AllHeld{}, ts}
}

type streamHooks struct{ c *TxChecker }

var _ streamcheck.Hooks = streamHooks{}

func (h streamHooks) CommitStatements(i int) ([]history.Step, []syntax.Statement, error) {
	return h.c.commitStatements(i)
}

func (h streamHooks) AlterEmits(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error) {
	return h.c.alterEmits(i, j, w, s, params)
}

func (h streamHooks) AlterEventContent(lsn logentry.LSN, ev checkcore.StreamEventView, payload []byte, w checkcore.WantEvent) checkcore.WantEvent {
	return h.c.alterEventContent(lsn, ev, payload, w)
}

func (h streamHooks) CheckEventLimits(lsn logentry.LSN, appended iter.Seq[checkcore.StreamEventView]) {
	h.c.checkEventLimits(&h.c.streams, lsn, appended)
}

func (h streamHooks) DLQInserts(i int) ([]checkcore.WantEvent, error) {
	return h.c.consumers.DLQInserts(h.c.consumerEnv(), i)
}

func (h streamHooks) EmitCommitCandidates(i int, done []int) []logentry.LSN {
	return h.c.emitCommitCandidates(i, done)
}

func (c *TxChecker) streamEnv() streamcheck.Env {
	return streamcheck.Env{
		History:  c.historyIndex(),
		Idem:     &c.idem,
		Purges:   c.purgeIndex(),
		Model:    c.modelView(),
		Findings: &c.findings,
		Hooks:    streamHooks{c: c},
	}
}

func (c *TxChecker) eventsLinkTo(b *batchRun, ch *entryChanges, target catalog.ObjectID) bool {
	links := func(e catalog.EventSchema) bool {
		return slices.ContainsFunc(e.Links, func(l catalog.Link) bool { return l.TargetTable == target })
	}
	for name, id := range ch.streamNames {
		if d := ch.streams[id]; d != nil && links(d.Schema) {
			return true
		}
		if d := ch.queues[id]; d != nil && !IsAlterEventsName(name) && links(d.Schema) {
			return true
		}
	}
	for name := range b.ddl.DroppedStreams() {
		if t, ok := c.streams.StreamTable(name); ok && slices.ContainsFunc(t.Links, func(l catalog.Link) bool { return l.TargetTable == target }) {
			return true
		}
	}
	return false
}

func (c *TxChecker) applyEvents(lsn logentry.LSN, i int, ch *entryChanges) error {
	return c.streams.Apply(c.streamEnv(), lsn, i, streamcheck.ApplyChanges{
		Events:         ch.events,
		Outbox:         ch.outbox,
		StreamNames:    ch.streamNames,
		Streams:        ch.streams,
		Queues:         ch.queues,
		ScheduleNames:  ch.scheduleNames,
		DroppedObjects: ch.droppedObjects,
	})
}

func (c *TxChecker) emitFails(s *syntax.Emit, params []history.Value, tn string, at time.Time) (*sqlmodel.RowOutcomes, error) {
	return c.streams.EmitFails(c.modelView(), s, params, tn, at)
}

func (c *TxChecker) checkStreamReads() error {
	return c.streams.CheckReads(c.streamEnv())
}

func (c *TxChecker) checkEmitResults() error {
	return c.streams.CheckEmitResults(c.streamEnv())
}
