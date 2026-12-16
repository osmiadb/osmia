package queryprocessor

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// drainEnv starts a leader on the clock c with the tenant type tk_string,
// the Stream events with no Consumer, the Stream tasks with the Consumer
// tw, and the Stream later with the Consumer w that starts at a time far
// ahead, all of tk_string, and returns the leader and the tenant acme. The
// Adjudicator of these tests has no Consumers, so the statement of PURGE
// TENANT alone counts the events that wait for a Consumer. No node makes
// the due scheduled events visible: only a commit does, before its own
// operations.
func drainEnv(t *testing.T, c *fixedClock) (*Processor, tenant.Key) {
	t.Helper()
	e := newEnv(t, true)
	l := e.start(t, c)
	batch(t, l, step(createTenantType),
		step("CREATE STREAM events (tn tk_string, type Nullable(STRING)) TENANT KEY (tn)"),
		step("CREATE STREAM tasks (tn tk_string, type Nullable(STRING)) TENANT KEY (tn)"), step("CREATE CONSUMER tw ON tasks"),
		step("CREATE STREAM later (tn tk_string, type Nullable(STRING)) TENANT KEY (tn)"),
		step("CREATE CONSUMER w ON later START AT TIMESTAMP '2099-01-01T00:00:00Z'"))
	tn, err := tkString(l, "acme")
	if err != nil {
		t.Fatal(err)
	}
	return l, tn
}

// PURGE TENANT checks the state at the time of its transaction: a
// scheduled event whose visible_at passed is visible then, though no entry
// made it visible yet. In a Stream with no Consumer, nothing waits for it,
// so PURGE TENANT commits.
func TestPurgeTenantCountsADueScheduledEventOfAStreamAsVisible(t *testing.T) {
	c := &fixedClock{t0}
	l, tn := drainEnv(t, c)
	if _, err := executeTx(l, t.Context(), tn, []Step{step("EMIT INTO events (type) VALUES ('s') VISIBLE AFTER INTERVAL '1 second'")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	c.now = t0.Add(2 * time.Second)
	if _, err := executeTx(l, t.Context(), tn, []Step{step("PURGE TENANT")}, nil, nil); err != nil {
		t.Fatalf("PURGE TENANT after the visible_at of the scheduled event of a Stream with no Consumer = %v, want a commit", err)
	}
}

// A scheduled event whose visible_at passed waits for each Consumer of its
// Stream at the time of the transaction, so PURGE TENANT fails with the
// pendingCategory pending, not scheduled.
func TestPurgeTenantCountsADueScheduledEventForAConsumerAsPending(t *testing.T) {
	c := &fixedClock{t0}
	l, tn := drainEnv(t, c)
	if _, err := executeTx(l, t.Context(), tn, []Step{step("EMIT INTO tasks (type) VALUES ('s') VISIBLE AFTER INTERVAL '1 second'")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	c.now = t0.Add(2 * time.Second)
	_, err := executeTx(l, t.Context(), tn, []Step{step("PURGE TENANT")}, nil, nil)
	wantFailure(t, "PURGE TENANT after the visible_at of the scheduled event of a Stream with a Consumer", err, reasons.TenantNotDrained,
		map[string]string{"pendingCategory": "pending", "pendingCount": "1", "stepIndex": "0"})
}

// An EMIT before PURGE TENANT adds an event only to the Consumers that take
// it: a Consumer that starts after the visible_at of the event does not, so
// PURGE TENANT commits.
func TestPurgeTenantSkipsAConsumerThatDoesNotTakeAnEmit(t *testing.T) {
	c := &fixedClock{t0}
	l, tn := drainEnv(t, c)
	if _, err := executeTx(l, t.Context(), tn, []Step{step("EMIT INTO later (type) VALUES ('x')"), step("PURGE TENANT")}, nil, nil); err != nil {
		t.Fatalf("EMIT and PURGE TENANT with a Consumer that starts later = %v, want a commit", err)
	}
}
