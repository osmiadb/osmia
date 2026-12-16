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
