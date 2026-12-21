package check

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

const StatePaused = checkcore.StatePaused

func ConsumerRead(s syntax.Statement) (consumer string, ok bool) {
	return checkcore.ConsumerRead(s)
}

type consumerHooks struct{ c *TxChecker }

var _ consumercheck.Hooks = consumerHooks{}

func (h consumerHooks) LoadEmits(i, j int, w checkcore.WantEvent, s *syntax.Emit, params []history.Value) ([]checkcore.WantEvent, error) {
	return h.c.streams.LoadEmits(h.c.streamEnv(), i, j, w, s, params)
}

func (h consumerHooks) QuietWindows() func(i int) (lo, hi logentry.LSN, ok bool) {
	return h.c.streams.QuietWindows(h.c.streamEnv())
}

func (h consumerHooks) CommitResults(lsn logentry.LSN, op int) (int, []history.StepResult, bool) {
	return h.c.idem.CommitResults(h.c.ops, h.c.probes.Statements(), lsn, op)
}
