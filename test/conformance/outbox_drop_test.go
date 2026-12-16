package conformance

import (
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file hold the events of EMIT ASYNC INTO with PAUSE
// OUTBOX, so that no delivery takes an event that DROP OUTBOX counts.

// dropOutbox calls Control with sql and the named parameters params, and
// fails the test unless it succeeds with the count count, and with changed
// true just when the count is 1 or more.
func dropOutbox(t *testing.T, cl *client, sql string, params map[string]*osmiav1.Value, count uint64) {
	t.Helper()
	res, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: sql, Params: params})
	if got := record(t, "Control", res, err); got.code != 0 || res.GetCount() != count || res.GetChanged() != (count > 0) {
		t.Errorf("%s = %v, want the count %d", sql, got, count)
	}
}

// manualDrops returns the sum over the shards of
// osmia_outbox_discarded_events_total with the cause manual_drop, and the
// sum of osmia_outbox_pending_events.
func manualDrops(t *testing.T, s *osmiaServer) (dropped, pending float64) {
	t.Helper()
	families := endpointsScrape(t, s)
	for _, v := range consumerSeries(families, "osmia_outbox_discarded_events_total", map[string]string{"cause": "manual_drop"}) {
		dropped += v
	}
	for _, v := range consumerSeries(families, "osmia_outbox_pending_events", nil) {
		pending += v
	}
	return dropped, pending
}

// DROP OUTBOX discards the undelivered events of EMIT ASYNC INTO that it
// names: TO those for a receiver tenant or for the global Streams and
// Queues from every sender, FROM those of a sender tenant or of the Global
// Shard to every receiver, and with ON only those to one Stream or Queue.
// It runs on fenced tenants without a fence_token, takes a tenant ID as a
// named parameter, and returns the count of the discarded events, with
// changed true just when it discarded one. osmia_outbox_discarded_events_total
// counts them with the cause manual_drop, and no outbox_event_discarded
// line comes out.
func TestOutboxDropDiscardsTheEventsThatItNames(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DROP OUTBOX goes through Control, and the events that it discards come from batches"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, asyncTargets...)
			controlled(t, cl, "PAUSE OUTBOX", true)
			cl.emitIn(t, "snd",
				sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('acme', 1), ('acme', 2), ('beta', 3)"),
				sqlStep("EMIT ASYNC INTO jobs (k, n) VALUES (7, 4)"),
				sqlStep("EMIT ASYNC INTO global_events (n) VALUES (5)"),
				sqlStep("EMIT ASYNC INTO gq (n) VALUES (6)"),
			)
			cl.emitIn(t, "", sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('acme', 7)"), sqlStep("EMIT ASYNC INTO gq (n) VALUES (8)"))
			cl.emitIn(t, ofType("tk_int64", "8"), sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('acme', 9)"))
			for _, tn := range []string{"snd", "acme"} {
				cl.fenceOf(t, "FENCE TENANT", tn, fenceToken(tn), sqlStep("FENCE TENANT"))
			}
			if dropped, pending := manualDrops(t, s); dropped != 0 || pending != 9 {
				t.Fatalf("before DROP OUTBOX the outboxes hold %v events, and %v are discarded; want 9 and 0", pending, dropped)
			}
			dropOutbox(t, cl, "DROP OUTBOX TO TENANT tk_string 'acme' ON shop_events", nil, 4)
			dropOutbox(t, cl, "DROP OUTBOX TO TENANT public.tk_string 'acme' ON shop_events", nil, 0)
			dropOutbox(t, cl, "DROP OUTBOX TO TENANT tk_int64 $k", map[string]*osmiav1.Value{"k": int64Value(7)}, 1)
			dropOutbox(t, cl, "DROP OUTBOX FROM TENANT tk_string $t ON global_events", map[string]*osmiav1.Value{"t": stringValue("snd")}, 1)
			dropOutbox(t, cl, "DROP OUTBOX FROM TENANT tk_string 'snd'", nil, 2)
			dropOutbox(t, cl, "DROP OUTBOX TO GLOBAL", nil, 1)
			dropOutbox(t, cl, "DROP OUTBOX FROM GLOBAL", nil, 0)
			if dropped, pending := manualDrops(t, s); dropped != 9 || pending != 0 {
				t.Errorf("after DROP OUTBOX the outboxes hold %v events, and %v are discarded; want 0 and 9", pending, dropped)
			}
			for _, l := range s.p.logLines() {
				if l.fields["event"] == "outbox_event_discarded" {
					t.Errorf("DROP OUTBOX wrote the line %q", l.text)
				}
			}
		},
	})
}

// osmia sql prints the count of DROP OUTBOX, {"count":N} with --format
// json.
func TestOutboxDropCountInTheCLI(t *testing.T) {
	parallel(t)
	s := startIn(t, configInMemory)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, asyncTargets...)
	controlled(t, cl, "PAUSE OUTBOX", true)
	cl.emitIn(t, "snd", sqlStep("EMIT ASYNC INTO gq (n) VALUES (1), (2)"))
	r := sqlCLI(t, s, "", "--format", "json", "-c", "DROP OUTBOX TO GLOBAL ON gq")
	r.wantExit(t, 0)
	if got := strings.TrimSpace(r.stdout); got != `{"count":2}` {
		t.Errorf("osmia sql of DROP OUTBOX writes %q, want {\"count\":2}", got)
	}
}

// DROP OUTBOX checks its tenant type, its tenant ID, and the target of ON
// in the catalog, and discards nothing when one fails.
func TestOutboxDropChecksItsStatement(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("the checks of a statement do not depend on the storage"),
		send:   BatchOnly("DROP OUTBOX goes through Control, and the events that it discards come from batches"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, asyncTargets...)
			cl.execDDL(t, sqlStep("CREATE TYPE plain AS STRING"), sqlStep("CREATE TABLE tbl (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE SCHEDULE tick WITH (cron = '0 * * * *')"))
			controlled(t, cl, "PAUSE OUTBOX", true)
			cl.emitIn(t, "snd", sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('acme', 1)"), sqlStep("EMIT ASYNC INTO gq (n) VALUES (2)"))
			for _, f := range []struct {
				sql    string
				params map[string]*osmiav1.Value
				reason string
			}{
				{"DROP OUTBOX TO TENANT nope 'acme'", nil, "OBJECT_NOT_FOUND"},
				{"DROP OUTBOX TO TENANT plain 'acme'", nil, "INVALID_REQUEST"},
				{"DROP OUTBOX TO TENANT STRING 'acme'", nil, "INVALID_REQUEST"},
				{"DROP OUTBOX FROM TENANT public.STRING 'acme'", nil, "INVALID_REQUEST"},
				{"DROP OUTBOX TO TENANT tk_string 1", nil, "TYPE_MISMATCH"},
				{"DROP OUTBOX TO TENANT tk_string NULL", nil, "INVALID_VALUE"},
				{"DROP OUTBOX FROM TENANT tk_string $t", map[string]*osmiav1.Value{"t": nullValue()}, "INVALID_VALUE"},
				{"DROP OUTBOX TO TENANT tk_string 'acme' ON nope", nil, "OBJECT_NOT_FOUND"},
				{"DROP OUTBOX TO TENANT tk_string 'acme' ON tbl", nil, "OBJECT_NOT_FOUND"},
				{"DROP OUTBOX FROM GLOBAL ON tick", nil, "OBJECT_NOT_FOUND"},
				{"DROP OUTBOX TO GLOBAL ON shop_events", nil, "INVALID_REQUEST"},
				{"DROP OUTBOX TO TENANT tk_string 'acme' ON gq", nil, "INVALID_REQUEST"},
				{"DROP OUTBOX TO TENANT tk_string 'acme' ON jobs", nil, "INVALID_REQUEST"},
			} {
				res, err := cl.db.Control(t.Context(), &osmiav1.ControlRequest{Sql: f.sql, Params: f.params})
				if got := record(t, "Control", res, err); got.reason != f.reason {
					t.Errorf("%s = %v, want %s", f.sql, got, f.reason)
				}
			}
			dropOutbox(t, cl, "DROP OUTBOX FROM TENANT tk_string 'snd' ON gq", nil, 1)
			dropOutbox(t, cl, "DROP OUTBOX FROM TENANT tk_string 'snd' ON shop_events", nil, 1)
		},
	})
}
