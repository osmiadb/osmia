package conformance

import (
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// drainTargets are the statements that create the objects of the tests of
// the drain check of PURGE TENANT: a Stream with a Consumer and a Queue of
// tk_string, and a Stream without TENANT KEY that EMIT ASYNC INTO sends
// to. tk_int64 has no Stream and no Queue.
var drainTargets = []*osmiav1.SqlStep{
	sqlStep(createTKString), sqlStep(createTKInt64),
	sqlStep("CREATE STREAM events " + tenantEvents),
	sqlStep("CREATE CONSUMER w ON events"),
	sqlStep("CREATE QUEUE jobs (ws tk_string, type Nullable(STRING)) TENANT KEY (ws)"),
	sqlStep("CREATE STREAM inbox (n INT64)"),
}

// notDrained fails the test unless got is TENANT_NOT_DRAINED with the
// pendingCategory category and the pendingCount count. The failure can come
// from the statement or from the commit, so the index of a statement does
// not count.
func notDrained(t *testing.T, what string, got outcome, category string, count int) {
	t.Helper()
	if got.code != connect.CodeFailedPrecondition || got.reason != "TENANT_NOT_DRAINED" ||
		got.metadata["pendingCategory"] != category || got.metadata["pendingCount"] != strconv.Itoa(count) {
		t.Errorf("%s = %v, want FAILED_PRECONDITION with TENANT_NOT_DRAINED, the pendingCategory %s, and the pendingCount %d", what, got, category, count)
	}
}

// PURGE TENANT without FORCE fails with TENANT_NOT_DRAINED while the tenant
// has events that are not finished, and names the first kind of them in the
// order pending, dlq, scheduled, outbox, with their number: the events that
// wait for a Queue, the events in the DLQ of a Consumer, the events that are
// not visible yet, and the events of EMIT ASYNC INTO that the outbox holds,
// which PAUSE OUTBOX keeps there. It checks the state of the transaction at
// the statement: the statements before it in the same transaction count,
// and the ones after it do not. A tenant of a tenant type with no Stream and
// no Queue is checked too. PURGE TENANT FORCE removes them all, and an EMIT
// ASYNC INTO after it in the same transaction stays. A PURGE TENANT FORCE
// after FENCE TENANT keeps the fence.
func TestPurgeTenantChecksTheEventsThatAreNotFinished(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, drainTargets...)
			controlled(t, cl, "PAUSE OUTBOX", true)
			purge := func(tenant string, steps ...*osmiav1.SqlStep) outcome {
				t.Helper()
				return cl.executeTx(t, inTenant(tenant, append(steps, sqlStep("PURGE TENANT"))...))
			}

			cl.emitIn(t, "acme",
				sqlStep("EMIT INTO jobs (type) VALUES ('p1'), ('p2')"),
				sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('d1')"),
				sqlStep("EMIT INTO events (type) VALUES ('s1') VISIBLE AFTER INTERVAL '1 hour'"),
				sqlStep("EMIT ASYNC INTO inbox (n) VALUES (1), (2), (3)"),
			)
			truncateJobs, truncateEvents := sqlStep("TRUNCATE QUEUE jobs"), sqlStep("TRUNCATE STREAM events")
			notDrained(t, "PURGE TENANT of a tenant with each kind", purge("acme"), "pending", 2)
			notDrained(t, "PURGE TENANT after TRUNCATE QUEUE", purge("acme", truncateJobs), "dlq", 1)
			notDrained(t, "PURGE TENANT after TRUNCATE QUEUE and DELETE FROM dead_letters()", purge("acme", truncateJobs, sqlStep("DELETE FROM dead_letters(w)")), "scheduled", 1)
			notDrained(t, "PURGE TENANT after TRUNCATE QUEUE and TRUNCATE STREAM", purge("acme", truncateJobs, truncateEvents), "outbox", 3)
			notDrained(t, "PURGE TENANT after an EMIT of the same transaction", purge("acme", sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT INTO jobs (type) VALUES ('p3')")), "pending", 1)
			notDrained(t, "PURGE TENANT after an INSERT INTO dead_letters() of the same transaction", purge("acme", sqlStep("PURGE TENANT FORCE"), sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('d2')")), "dlq", 1)
			notDrained(t, "PURGE TENANT after a scheduled EMIT of the same transaction", purge("acme", sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT INTO jobs (type) VALUES ('s2') VISIBLE AFTER INTERVAL '1 hour'")), "scheduled", 1)
			notDrained(t, "PURGE TENANT after an EMIT ASYNC INTO of the same transaction", purge("acme", sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT ASYNC INTO inbox (n) VALUES (4)")), "outbox", 1)
			notDrained(t, "PURGE TENANT after an EMIT VISIBLE AT of the same transaction", purge("acme", sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT INTO jobs (type) VALUES ('s3') VISIBLE AT NOW() + INTERVAL '1 hour'")), "scheduled", 1)
			notDrained(t, "PURGE TENANT after the failures", purge("acme"), "pending", 2)

			cl.emitIn(t, "acme", sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT ASYNC INTO inbox (n) VALUES (5)"))
			notDrained(t, "PURGE TENANT after PURGE TENANT FORCE and EMIT ASYNC INTO", purge("acme"), "outbox", 1)
			cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type) VALUES ('p4')"), sqlStep("PURGE TENANT FORCE"), sqlStep("PURGE TENANT"), sqlStep("EMIT INTO jobs (type) VALUES ('p5')"))
			notDrained(t, "PURGE TENANT after an EMIT that followed PURGE TENANT", purge("acme"), "pending", 1)
			cl.checkTx(t, "acme", "SELECT type FROM dead_letters(w)", typeColumn, nil, false)
			cl.checkTx(t, "acme", "SELECT type FROM scheduled_events(events)", typeColumn, nil, false)
			cl.emitIn(t, "acme", sqlStep("TRUNCATE QUEUE jobs"), sqlStep("PURGE TENANT"))

			seven := ofType("tk_int64", "7")
			cl.emitIn(t, seven, sqlStep("EMIT ASYNC INTO inbox (n) VALUES (6), (7)"))
			notDrained(t, "PURGE TENANT of a tenant type with no Stream and no Queue", purge(seven), "outbox", 2)
			cl.emitIn(t, seven, sqlStep("PURGE TENANT FORCE"))
			cl.emitIn(t, seven, sqlStep("PURGE TENANT"))

			cl.emitIn(t, "beta", sqlStep("EMIT INTO jobs (type) VALUES ('b1')"))
			f := fenceClient{cl}
			if got := f.send1(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("beta"), FenceToken: fenceToken("beta"), Steps: []*osmiav1.SqlStep{sqlStep("FENCE TENANT"), sqlStep("PURGE TENANT FORCE")}}); got.code != 0 {
				t.Fatalf("FENCE TENANT and PURGE TENANT FORCE of beta = %v, want a commit", got)
			}
			if got := f.send1(t, inTenant("beta", sqlStep("EMIT INTO jobs (type) VALUES ('b2')"))); got.code != connect.CodeFailedPrecondition || got.reason != "TENANT_FENCED" {
				t.Errorf("a request of beta without its fence_token after PURGE TENANT FORCE = %v, want TENANT_FENCED", got)
			}
			if got := f.send1(t, &osmiav1.ExecuteTxRequest{Tenant: tenantKey("beta"), FenceToken: fenceToken("beta"), Steps: []*osmiav1.SqlStep{sqlStep("PURGE TENANT")}}); got.code != 0 {
				t.Errorf("PURGE TENANT of beta with its fence_token after PURGE TENANT FORCE = %v, want a commit", got)
			}
		},
	})
}

// A dry run and a statement of an interactive transaction before its
// commit fail with TENANT_NOT_DRAINED as the commit would: the dry run
// changes nothing, and the interactive transaction fails at the statement.
func TestPurgeTenantFailsInADryRunAndAtTheStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test sends a dry run with ExecuteTx and the statements of a Transaction one by one itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, drainTargets...)
			cl.emitIn(t, "acme", sqlStep("EMIT INTO events (type) VALUES ('s1') VISIBLE AFTER INTERVAL '1 hour'"))
			res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("acme"), DryRun: true, Steps: []*osmiav1.SqlStep{sqlStep("PURGE TENANT")}})
			notDrained(t, "a dry run of PURGE TENANT", record(t, "ExecuteTx", res, err), "scheduled", 1)
			res, err = cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("acme"), DryRun: true, Steps: []*osmiav1.SqlStep{sqlStep("PURGE TENANT FORCE"), sqlStep("PURGE TENANT")}})
			if got := record(t, "ExecuteTx", res, err); got.code != 0 {
				t.Errorf("a dry run of PURGE TENANT FORCE and PURGE TENANT = %v, want its results", got)
			}
			cl.checkTx(t, "acme", "SELECT type FROM scheduled_events(events)", typeColumn, typeRows("s1"), false)

			g := newClient(t, s, entryGRPC)
			tx := g.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("acme")})
			got, _ := tx.execute(t, sqlStep("PURGE TENANT"))
			notDrained(t, "PURGE TENANT in an interactive transaction", got, "scheduled", 1)
		},
	})
}

// A dry run of PURGE TENANT checks the state of the transaction at the
// statement, as the commit would: a TERM before it moves its event to the
// DLQ, an EMIT VISIBLE AT a later time adds an event that is not visible
// yet, and a PURGE TENANT FORCE before it removes what the statements
// before the FORCE did, a SEEK too, so the EMIT after the FORCE counts.
func TestPurgeTenantInADryRunCountsTheStatementsBeforeIt(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test sends dry runs with ExecuteTx itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, drainTargets...)
			dryRun := func(what, category string, count int, steps ...*osmiav1.SqlStep) {
				t.Helper()
				res, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Tenant: tenantKey("acme"), DryRun: true, Steps: append(steps, sqlStep("PURGE TENANT"))})
				notDrained(t, what, record(t, "ExecuteTx", res, err), category, count)
			}
			later := sqlStep("EMIT INTO jobs (type) VALUES ('s') VISIBLE AT NOW() + INTERVAL '1 hour'")
			dryRun("a dry run of an EMIT VISIBLE AT a later time and PURGE TENANT", "scheduled", 1, later)
			dryRun("a dry run of an EMIT VISIBLE AT a later time, PURGE TENANT FORCE, an EMIT, and PURGE TENANT", "pending", 1,
				later, sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT INTO jobs (type) VALUES ('p1')"))
			dryRun("a dry run of a SEEK, PURGE TENANT FORCE, an EMIT, and PURGE TENANT", "pending", 1,
				sqlStep("SEEK CONSUMER w TO TIMESTAMP NOW() - INTERVAL '1 hour'"), sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT INTO jobs (type) VALUES ('p1')"))

			cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type) VALUES ('r1')"))
			worker := newClient(t, s, entryGRPC)
			cs := worker.consumeFor(t, "jobs", "acme")
			cs.credit(t, 1)
			r1 := stringValue(cs.next(t).GetReceipt())
			dryRun("a dry run of a TERM and PURGE TENANT", "dlq", 1, sqlStep("TERM ON jobs $p1", r1))
			cl.emitIn(t, "acme", sqlStep("ACK ON jobs $p1", r1), sqlStep("PURGE TENANT"))
		},
	})
}

// An EMIT before PURGE TENANT adds an event only to the Consumers that take
// it: a Consumer whose SEEK of the tenant went to a later time does not take
// it, so PURGE TENANT commits.
func TestPurgeTenantSkipsAConsumerThatSoughtPastAnEmit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, drainTargets...)
			cl.emitIn(t, "acme", sqlStep("SEEK CONSUMER w TO TIMESTAMP '2099-01-01T00:00:00Z'"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO events (type) VALUES ('x')"), sqlStep("PURGE TENANT"))
		},
	})
}

// After a statement whose effect only the commit knows, a PURGE TENANT
// without FORCE does not hide it from the PURGE TENANT that follows: the
// commit fails at the first one, not with what a later statement added.
func TestPurgeTenantKeepsTheEffectOfASeekAfterAPurgeWithoutForce(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, drainTargets...)
			cl.emitIn(t, "acme", sqlStep("SEEK CONSUMER w TO TIMESTAMP '2099-01-01T00:00:00Z'"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO events (type) VALUES ('x')"))
			got := cl.executeTx(t, inTenant("acme", sqlStep("SEEK CONSUMER w TO EARLIEST"), sqlStep("PURGE TENANT"),
				sqlStep("EMIT ASYNC INTO inbox (n) VALUES (1)"), sqlStep("PURGE TENANT")))
			notDrained(t, "a SEEK, PURGE TENANT, an EMIT ASYNC INTO, and PURGE TENANT", got, "pending", 1)
		},
	})
}

// A TERM of a receipt whose event a statement before it removed or finished
// puts no event in a DLQ, so the commit fails with RECEIPT_INVALID and not
// with TENANT_NOT_DRAINED.
func TestPurgeTenantCountsNoDeadLetterForATermOfAFinishedEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, drainTargets...)
			cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type) VALUES ('r1')"))
			worker := newClient(t, s, entryGRPC)
			cs := worker.consumeFor(t, "jobs", "acme")
			cs.credit(t, 1)
			r1 := stringValue(cs.next(t).GetReceipt())
			term := func(what string, before ...*osmiav1.SqlStep) {
				t.Helper()
				got := cl.executeTx(t, inTenant("acme", append(before, sqlStep("TERM ON jobs $p1", r1), sqlStep("PURGE TENANT"))...))
				if got.reason != "RECEIPT_INVALID" {
					t.Errorf("%s, a TERM of the same receipt, and PURGE TENANT = %v, want RECEIPT_INVALID", what, got)
				}
			}
			term("PURGE TENANT FORCE", sqlStep("PURGE TENANT FORCE"))
			cl.emitIn(t, "acme", sqlStep("ACK ON jobs $p1", r1))
			term("an ACK in an earlier transaction")
		},
	})
}

// An INSERT INTO dead_letters() takes a sequence number of its Stream, so an
// EMIT after it gets the next one, which a Consumer that sought to that
// number takes.
func TestPurgeTenantCountsTheSequenceNumberOfAnInsertedDeadLetter(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, drainTargets...)
			cl.emitIn(t, "acme", sqlStep("SEEK CONSUMER w TO SEQ 2"))
			got := cl.executeTx(t, inTenant("acme", sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('d1')"),
				sqlStep("EMIT INTO events (type) VALUES ('x')"), sqlStep("PURGE TENANT")))
			notDrained(t, "an INSERT INTO dead_letters(), an EMIT, and PURGE TENANT", got, "pending", 1)
		},
	})
}
