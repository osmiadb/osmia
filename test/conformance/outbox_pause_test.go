package conformance

import (
	"maps"
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	dto "github.com/prometheus/client_model/go"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// outboxPaused returns outbox_paused of system.server.
func outboxPaused(t *testing.T, cl *client) bool {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", "SELECT outbox_paused FROM system.server")
	if len(rows) != 1 {
		t.Fatalf("system.server has %d rows, want 1", len(rows))
	}
	return rows[0].GetValues()[0].GetBoolValue()
}

// checkOutboxMetrics fails the test unless /metrics of s has
// osmia_outbox_paused with the value of paused, and a series of each of the
// other metrics of the outbox for each shard of osmia_outbox_pending_events,
// one of osmia_outbox_discarded_events_total for each cause, each 0: the
// outbox holds no event.
func checkOutboxMetrics(t *testing.T, s *osmiaServer, paused bool) {
	t.Helper()
	families := endpointsScrape(t, s)
	want := 0.0
	if paused {
		want = 1
	}
	if got := consumerSeries(families, "osmia_outbox_paused", nil); !maps.Equal(got, map[string]float64{"": want}) {
		t.Errorf("osmia_outbox_paused = %v, want %v", got, want)
	}
	pending := consumerSeries(families, "osmia_outbox_pending_events", nil)
	if len(pending) == 0 {
		t.Fatal("/metrics has no series of osmia_outbox_pending_events")
	}
	shards := slices.Sorted(maps.Keys(pending))
	for _, name := range []string{"osmia_outbox_pending_events", "osmia_outbox_pending_bytes", "osmia_outbox_oldest_age_seconds", "osmia_outbox_delivered_events_total"} {
		got := consumerSeries(families, name, nil)
		if !slices.Equal(slices.Sorted(maps.Keys(got)), shards) || slices.ContainsFunc(slices.Collect(maps.Values(got)), func(v float64) bool { return v != 0 }) {
			t.Errorf("%s = %v, want 0 for each of the shards %v", name, got, shards)
		}
	}
	for _, cause := range []string{"target_dropped", "manual_drop"} {
		got := consumerSeries(families, "osmia_outbox_discarded_events_total", map[string]string{"cause": cause})
		if !slices.Equal(slices.Sorted(maps.Keys(got)), shards) || slices.ContainsFunc(slices.Collect(maps.Values(got)), func(v float64) bool { return v != 0 }) {
			t.Errorf("osmia_outbox_discarded_events_total with the cause %s = %v, want 0 for each of the shards %v", cause, got, shards)
		}
	}
	if fam := families["osmia_outbox_discarded_events_total"]; fam.GetType() != dto.MetricType_COUNTER {
		t.Errorf("osmia_outbox_discarded_events_total has the type %v, want a counter", fam.GetType())
	}
}

// PAUSE OUTBOX pauses the outbox, which system.server and osmia_outbox_paused
// show, and RESUME OUTBOX resumes it. Each succeeds with the count 0, and
// with changed true when it changes the state, and false when the outbox is
// in the state already. /metrics has the series of the outbox of each shard.
// The state holds across a restart of a server on the disk. Control alone
// sends the statements: ControlJob refuses them with INVALID_REQUEST.
func TestOutboxPauseChangesTheStateOfTheOutbox(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("PAUSE OUTBOX and RESUME OUTBOX go through Control, which runs no transaction"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			if outboxPaused(t, cl) {
				t.Fatal("a new server has outbox_paused true")
			}
			checkOutboxMetrics(t, s, false)
			for _, step := range []struct {
				sql             string
				changed, paused bool
			}{
				{"PAUSE OUTBOX", true, true},
				{"PAUSE OUTBOX", false, true},
				{"RESUME OUTBOX", true, false},
				{"RESUME OUTBOX", false, false},
				{"PAUSE OUTBOX", true, true},
			} {
				controlled(t, cl, step.sql, step.changed)
				if got := outboxPaused(t, cl); got != step.paused {
					t.Errorf("after %s system.server has outbox_paused %t, want %t", step.sql, got, step.paused)
				}
			}
			checkOutboxMetrics(t, s, true)
			job, err := cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: "RESUME OUTBOX"})
			if got := record(t, "ControlJob", job, err); got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
				t.Errorf("ControlJob of RESUME OUTBOX = %v, want INVALID_ARGUMENT with INVALID_REQUEST", got)
			}
			if !outboxPaused(t, cl) {
				t.Error("a refused RESUME OUTBOX resumed the outbox")
			}
			if c.configuration != configSingleNode {
				return
			}
			s = s.restart(t)
			cl = newClient(t, s, c.entryPoint)
			if !outboxPaused(t, cl) {
				t.Error("after a restart system.server has outbox_paused false")
			}
			checkOutboxMetrics(t, s, true)
			controlled(t, cl, "PAUSE OUTBOX", false)
			controlled(t, cl, "RESUME OUTBOX", true)
			checkOutboxMetrics(t, s, false)
		},
	})
}

// PURGE TENANT without FORCE fails with TENANT_NOT_DRAINED and
// pendingCategory "outbox" while the tenant has events of EMIT ASYNC INTO
// that PAUSE OUTBOX keeps in the outbox, checked after pending, dlq, and
// scheduled events are drained, including an EMIT ASYNC INTO before it in
// the same transaction and on a tenant of a tenant type with no Stream and
// no Queue. An EMIT ASYNC INTO after PURGE TENANT FORCE in the same
// transaction stays.
func TestOutboxPurgeTenantChecksPendingOutboxEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, append(slices.Clone(drainTargets), sqlStep("CREATE STREAM inbox (n INT64)"))...)
			controlled(t, cl, "PAUSE OUTBOX", true)
			purge := func(tenant string, steps ...*osmiav1.SqlStep) outcome {
				t.Helper()
				return cl.executeTx(t, inTenant(tenant, append(steps, sqlStep("PURGE TENANT"))...))
			}

			cl.emitIn(t, "acme",
				sqlStep("EMIT INTO jobs (type) VALUES ('p1'), ('p2')"),
				sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('d1')"),
				sqlStep("EMIT INTO events (type) VALUES ('s1') VISIBLE AFTER 1h"),
				sqlStep("EMIT ASYNC INTO inbox (n) VALUES (1), (2), (3)"),
			)
			truncateJobs, truncateEvents := sqlStep("TRUNCATE QUEUE jobs"), sqlStep("TRUNCATE STREAM events")
			notDrained(t, "PURGE TENANT after TRUNCATE QUEUE and TRUNCATE STREAM", purge("acme", truncateJobs, truncateEvents), "outbox", 3)
			notDrained(t, "PURGE TENANT after an EMIT ASYNC INTO of the same transaction", purge("acme", sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT ASYNC INTO inbox (n) VALUES (4)")), "outbox", 1)

			cl.emitIn(t, "acme", sqlStep("PURGE TENANT FORCE"), sqlStep("EMIT ASYNC INTO inbox (n) VALUES (5)"))
			notDrained(t, "PURGE TENANT after PURGE TENANT FORCE and EMIT ASYNC INTO", purge("acme"), "outbox", 1)
			cl.emitIn(t, "acme", sqlStep("PURGE TENANT FORCE"), sqlStep("PURGE TENANT"))

			seven := ofType("tk_int64", "7")
			cl.emitIn(t, seven, sqlStep("EMIT ASYNC INTO inbox (n) VALUES (6), (7)"))
			notDrained(t, "PURGE TENANT of a tenant type with no Stream and no Queue", purge(seven), "outbox", 2)
			cl.emitIn(t, seven, sqlStep("PURGE TENANT FORCE"))
			cl.emitIn(t, seven, sqlStep("PURGE TENANT"))
		},
	})
}
