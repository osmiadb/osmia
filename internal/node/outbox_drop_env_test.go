package node

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// outboxDropEnv is a node whose outbox is paused, with the tenant type
// tk_string and the targets of EMIT ASYNC INTO: the Stream ev and the Queue
// q with TENANT KEY, and the Stream g without.
type outboxDropEnv struct {
	n    *Node
	lead *queryprocessor.Processor
}

// newOutboxDropEnv leads the node n, creates the targets, and pauses the
// outbox, so that no send takes the events that the tests discard.
func newOutboxDropEnv(t *testing.T, n *Node) *outboxDropEnv {
	t.Helper()
	e := &outboxDropEnv{n: n, lead: n.leader}
	tkTenant(t, e.lead, "x")
	if err := runSQL(t, e.lead,
		"CREATE STREAM ev (ws tk_string, n INT64) TENANT KEY (ws)",
		"CREATE QUEUE q (ws tk_string, n INT64) TENANT KEY (ws)",
		"CREATE STREAM g (n INT64)",
	); err != nil {
		t.Fatalf("create the targets: %v", err)
	}
	e.control(t, "PAUSE OUTBOX")
	return e
}

// emit sends the statements sql from the tenant from of tk_string, or from
// no tenant for "".
func (e *outboxDropEnv) emit(t *testing.T, from string, sql ...string) {
	t.Helper()
	var tn tenant.Key
	if from != "" {
		tn = tkTenant(t, e.lead, from)
	}
	steps := make([]queryprocessor.Step, len(sql))
	for i, s := range sql {
		steps[i] = queryprocessor.Step{SQL: s}
	}
	if _, err := e.lead.ExecuteTx(t.Context(), tn, steps, nil, nil); err != nil {
		t.Fatalf("emit from %q: %v", from, err)
	}
}

// control runs sql with Control, and fails the test on an error.
func (e *outboxDropEnv) control(t *testing.T, sql string) queryprocessor.ControlResult {
	t.Helper()
	res, err := e.lead.Control(t.Context(), sql, nil, internalcap.MintLoopbackControl())
	if err != nil {
		t.Fatalf("Control %q: %v", sql, err)
	}
	return res
}

// drop runs sql, a DROP OUTBOX, and fails the test unless it discards
// want events.
func (e *outboxDropEnv) drop(t *testing.T, sql string, want uint64) {
	t.Helper()
	if res := e.control(t, sql); res != (queryprocessor.ControlResult{Count: want, Changed: want > 0}) {
		t.Errorf("%s = %+v, want the count %d", sql, res, want)
	}
}
