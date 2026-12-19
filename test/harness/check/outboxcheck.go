package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check/outboxcheck"
)

func (c *TxChecker) usesOutbox() bool {
	return outboxcheck.UsesOutbox(c.historyIndex(), c.consumes)
}

func (c *TxChecker) applyOutbox(lsn logentry.LSN, batch int, ch *entryChanges) error {
	return c.outbox.Apply(c.historyIndex(), lsn, batch, outboxcheck.ApplyChanges{
		Outbox:         ch.outbox,
		Fences:         ch.fences,
		Events:         ch.events,
		DroppedObjects: ch.droppedObjects,
	})
}

func (c *TxChecker) finishOutbox() {
	c.outbox.Finish(c.historyIndex(), eventSchemaView{c: c}, &c.findings, c.consumes)
}
