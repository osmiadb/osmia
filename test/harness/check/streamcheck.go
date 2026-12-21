package check

import (
	"iter"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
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

type streamHooks struct{ c *TxChecker }

var _ streamcheck.Hooks = streamHooks{}

func (h streamHooks) CommitStatements(i int) ([]history.Step, []syntax.Statement, error) {
	return tablecheck.CommitStatements(h.c.historyIndex(), i)
}

func (h streamHooks) AlterEmits(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error) {
	return h.c.ddl.AlterEmits(h.c.ddlEnv(), i, j, w, s, params)
}

func (h streamHooks) AlterEventContent(lsn logentry.LSN, ev checkcore.StreamEventView, payload []byte, w checkcore.WantEvent) checkcore.WantEvent {
	return h.c.ddl.AlterEventContent(lsn, ev, payload, w)
}

func (h streamHooks) CheckEventLimits(lsn logentry.LSN, appended iter.Seq[checkcore.StreamEventView]) {
	h.c.ddl.CheckEventLimits(&h.c.streams, &h.c.findings, lsn, appended)
}

func (h streamHooks) DLQInserts(i int) ([]checkcore.WantEvent, error) {
	return h.c.consumers.DLQInserts(h.c.consumerEnv(), i)
}

func (h streamHooks) EmitCommitCandidates(i int, done []int) []logentry.LSN {
	return idempotency.EmitCommitCandidates(h.c.historyIndex(), h.c.idem.Index(), h.c.purgeIndex(), i, done)
}
