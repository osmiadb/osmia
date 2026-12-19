package check

import (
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

type wantEvent = checkcore.WantEvent

func isStreamKey(key []byte) bool                    { return streamcheck.IsStreamKey(key) }
func isStreamRange(r logentry.TableDeleteRange) bool { return streamcheck.IsStreamRange(r) }
func droppedObject(key []byte) (catalog.ObjectID, bool) {
	return streamcheck.DroppedObject(key)
}
func sameStream(s *syntax.CreateStream, d *catalog.Stream) error {
	return streamcheck.SameStream(s, d)
}
func sameQueue(s *syntax.CreateQueue, d *catalog.Queue) error {
	return streamcheck.SameQueue(s, d)
}
func EventText(e logentry.StreamEvent) (typ, payload string) {
	return checkcore.EventText(e)
}
func PayloadTag(p []byte) string {
	return checkcore.PayloadTag(p)
}
func eventSize(e logentry.StreamEvent) uint64 {
	return checkcore.EventSize(e)
}
func EventIDText(id [16]byte) string {
	return checkcore.EventIDText(id)
}
func describeTenant(has bool, tn string) string {
	return checkcore.DescribeTenant(has, tn)
}
func StreamRead(s syntax.Statement) (name string, scheduled, ok bool) {
	return checkcore.StreamRead(s)
}
func onlyStreamReads(stmts []syntax.Statement) bool {
	return checkcore.OnlyStreamReads(stmts)
}
func selectsAll(q *syntax.Query) bool {
	return checkcore.SelectsAll(q)
}
func wholeRead(q *syntax.Query, step history.Step) bool {
	return checkcore.WholeRead(q, step)
}

type readEvent = streamcheck.ReadEvent

func (c *TxChecker) checkReadOrder(i, j int, name string, read []readEvent) {
	c.streams.CheckReadOrder(c.streamEnv(), i, j, name, read)
}

func (c *TxChecker) quietWindows() func(i int) (lo, hi logentry.LSN, ok bool) {
	return c.streams.QuietWindows(c.streamEnv())
}

func (c *TxChecker) checkExtends() {
	c.streams.CheckExtends(c.streamEnv())
}

func (c *TxChecker) loadEmits(i, j int, w wantEvent, s *syntax.Emit, params []history.Value) ([]wantEvent, error) {
	return c.streams.LoadEmits(c.streamEnv(), i, j, w, s, params)
}

func eventHeldScope(ev checkcore.StreamEventView) []checkcore.HeldScope {
	var ts checkcore.HeldScope = checkcore.NoTenantHeld{}
	if tn, ok := ev.Tenant.Get(); ok {
		ts = checkcore.TenantHeld{Tenant: tn}
	}
	return []checkcore.HeldScope{checkcore.AllHeld{}, ts}
}

func (c *TxChecker) streamEnv() streamcheck.Env {
	return streamcheck.Env{
		History:           c.historyIndex(),
		Idem:              &c.idem,
		Purges:            c.purgeIndex(),
		Model:             c.modelView(),
		Findings:          &c.findings,
		CommitStatements:  c.commitStatements,
		AlterEmits:        c.alterEmits,
		AlterEventContent: c.alterEventContent,
		CheckEventLimits: func(lsn logentry.LSN, appended []checkcore.StreamEventView) {
			c.checkEventLimits(&c.streams, lsn, appended)
		},
		DLQInserts: func(i int) ([]checkcore.WantEvent, error) {
			return c.consumers.DLQInserts(c.consumerEnv(), i)
		},
		EmitCommitCandidates: c.emitCommitCandidates,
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
