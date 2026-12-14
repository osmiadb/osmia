package conformance

import (
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
)

// The tests in this file read the state of the Consumers in the system views
// and in /metrics. They stop the clock of the server, so the ages and the
// deadlines are the same in each run.

// consumerFixture is a server with the Consumers of the tests of this file,
// in a known state at the time now, which is 3 seconds after the events:
//
//   - The Consumer w of the Stream jobs has, with no tenant, the event n1 of
//     the ordering key k in delivery, the event n2 of the key k waiting
//     behind it, and the event n3 waiting for a redelivery after a NAK; and
//     for the tenant acme, the event a1 in delivery and the event a2 in the
//     DLQ after a TERM. One worker is connected.
//   - The Consumer q of the 'WORKQUEUE' Stream wq takes the TYPE a.#, so of
//     its events a.x, b.y, and b.z, two match no Consumer.
type consumerFixture struct {
	s       *osmiaServer
	cl, g   *client
	cs      *consumeStream
	advance func(time.Duration)
	// n1 and a1 are the deliveries in process, and bad a receipt of no
	// delivery.
	n1, a1 *osmiav1.DeliveredMessage
}

func newConsumerFixture(t *testing.T, c combination) *consumerFixture {
	t.Helper()
	s, control := startControlledIn(t, c.configuration)
	f := &consumerFixture{s: s, cl: newClient(t, s, c.entryPoint), g: newClient(t, s, entryGRPC)}
	f.cl.execDDL(t,
		sqlStep(createTKString), sqlStep("CREATE STREAM jobs"),
		sqlStep("CREATE CONSUMER w ON jobs (max_inflight_per_tenant = 5, ack_wait = '10 seconds', max_deliver = 2, retry_delay_min = '2 seconds', retry_delay_max = '1 minute', dead_letter_max_age = '1 day', dead_letter_max_size = '2 MiB')"),
		sqlStep("CREATE STREAM wq (retention = 'WORKQUEUE')"),
		sqlStep("CREATE CONSUMER q ON wq (filter = 'a.#')"),
	)
	f.advance = stopClock(t, c.configuration, f.cl, control)
	f.cl.emitIn(t, "",
		sqlStep("EMIT INTO jobs TYPE 'n1' ORDERING KEY 'k' PAYLOAD X'01'"),
		sqlStep("EMIT INTO jobs TYPE 'n2' ORDERING KEY 'k' PAYLOAD X'02'"),
		sqlStep("EMIT INTO jobs TYPE 'n3' PAYLOAD X'03'"),
		sqlStep("EMIT INTO wq TYPE 'a.x' PAYLOAD X''"),
		sqlStep("EMIT INTO wq TYPE 'b.y' PAYLOAD X''"),
		sqlStep("EMIT INTO wq TYPE 'b.z' PAYLOAD X''"),
	)
	f.cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs TYPE 'a1' PAYLOAD X'04'"), sqlStep("EMIT INTO jobs TYPE 'a2' PAYLOAD X'0506'"))
	f.advance(time.Second)
	f.cs = f.g.consume(t, "w")
	f.cs.credit(t, 10)
	got := map[string]*osmiav1.DeliveredMessage{}
	for _, m := range f.cs.take(t, 4) {
		got[m.GetType()] = m
	}
	f.n1, f.a1 = got["n1"], got["a1"]
	f.advance(time.Second)
	f.g.settleOK(t, termAction(got["a2"].GetReceipt(), ""))
	f.advance(time.Second)
	f.g.settleOK(t, nakAction(got["n3"].GetReceipt(), durationpb.New(time.Hour), ""))
	return f
}

// system.consumers has a row for each Consumer, with its settings, and
// system.consumer_stats with the number of its workers and its counts
// summed over its tenants, both read by a Query without a tenant alone.
// system.consumer_tenants has a row for each tenant with events that a
// Consumer has not finished, with its tenant type, and system.inflight a
// row for each event in process. A Query with a tenant sees the rows of its
// tenant in the views per tenant, a Query without one the events without a
// tenant in system.inflight, and a CROSS TENANT query the rows of every
// tenant.
func TestTheConsumerViewsShowTheStateOfTheConsumers(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		f := newConsumerFixture(t, c)
		cl := f.cl
		consumers := []string{
			"schema_name", "consumer_name", "stream_schema", "stream_name", "filter", "max_inflight_per_tenant", "ack_wait", "max_deliver",
			"retry_delay_min", "retry_delay_max", "dead_letter_max_age", "dead_letter_max_size_bytes",
		}
		sql := "SELECT * FROM system.consumers ORDER BY consumer_name"
		want := []*osmiav1.Row{
			values(stringValue("public"), stringValue("q"), stringValue("public"), stringValue("wq"), stringValue("a.#"), uint64Value(16), intervalValue(30, 0), uint64Value(20),
				intervalValue(1, 0), intervalValue(300, 0), intervalValue(14*24*3600, 0), uint64Value(1<<30)),
			values(stringValue("public"), stringValue("w"), stringValue("public"), stringValue("jobs"), stringValue("#"), uint64Value(5), intervalValue(10, 0), uint64Value(2),
				intervalValue(2, 0), intervalValue(60, 0), intervalValue(24*3600, 0), uint64Value(2<<20)),
		}
		cl.checkQueryIn(t, "", sql, columnsOf(t, systemviews.Consumers, consumers...), want, true)
		invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
		cl.queryFailsIn(t, "acme", sql, invalid)

		stats := []string{
			"schema_name", "consumer_name", "stream_schema", "stream_name", "state", "paused_at", "worker_count", "lag_count",
			"inflight_count", "oldest_pending_age", "blocked_ordering_keys", "dropped_unconsumed_count", "dead_letter_count",
			"dead_letter_size_bytes", "dead_letter_dropped_count",
		}
		statsSQL := "SELECT * FROM system.consumer_stats ORDER BY consumer_name"
		cl.checkQueryIn(t, "", statsSQL, columnsOf(t, systemviews.ConsumerStats, stats...), []*osmiav1.Row{
			values(stringValue("public"), stringValue("q"), stringValue("public"), stringValue("wq"), stringValue("ACTIVE"), nullValue(), uint64Value(0), uint64Value(1),
				uint64Value(0), intervalValue(3, 0), uint64Value(0), uint64Value(0), uint64Value(0),
				uint64Value(0), uint64Value(0)),
			values(stringValue("public"), stringValue("w"), stringValue("public"), stringValue("jobs"), stringValue("ACTIVE"), nullValue(), uint64Value(1), uint64Value(1),
				uint64Value(3), intervalValue(3, 0), uint64Value(1), uint64Value(0), uint64Value(1),
				uint64Value(2), uint64Value(0)),
		}, true)
		cl.queryFailsIn(t, "acme", statsSQL, invalid)
		cl.queryFailsIn(t, "", "CROSS TENANT "+statsSQL, invalid)

		tenants := "SELECT consumer_name, tenant_type, tenant, lag_count, inflight_count, oldest_pending_age, blocked_ordering_keys, dead_letter_count, dead_letter_size_bytes FROM system.consumer_tenants WHERE consumer_name = 'w' ORDER BY tenant"
		tenantCols := columnsOf(t, systemviews.ConsumerTenants, "consumer_name", "tenant_type", "tenant", "lag_count", "inflight_count", "oldest_pending_age", "blocked_ordering_keys", "dead_letter_count", "dead_letter_size_bytes")
		acme := values(stringValue("w"), stringValue("public.tk_string"), stringValue("acme"), uint64Value(0), uint64Value(1), nullValue(), uint64Value(0), uint64Value(1), uint64Value(2))
		cl.checkQueryIn(t, "", "CROSS TENANT "+tenants, tenantCols, []*osmiav1.Row{acme}, true)
		cl.checkQueryIn(t, "acme", tenants, tenantCols, []*osmiav1.Row{acme}, true)
		cl.queryFailsIn(t, "", tenants, invalid)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT consumer_name, tenant, lag_count FROM system.consumer_tenants WHERE consumer_name = 'q'",
			columnsOf(t, systemviews.ConsumerTenants, "consumer_name", "tenant", "lag_count"), nil, true)

		inflight := "SELECT consumer_name, seq, tenant, ordering_key, deliver_count, state, delivered_at - TIMESTAMP '" + clockStart + "' AS delivered, ack_deadline_at - delivered_at AS window FROM system.inflight ORDER BY tenant, seq"
		inflightCols := append(columnsOf(t, systemviews.Inflight, "consumer_name", "seq", "tenant", "ordering_key", "deliver_count", "state"),
			&osmiav1.Column{Name: "delivered", Type: "INTERVAL"}, &osmiav1.Column{Name: "window", Type: "INTERVAL"})
		a1 := values(stringValue("w"), uint64Value(f.a1.GetSeq()), stringValue("acme"), nullValue(), uint64Value(1), stringValue("INFLIGHT"), intervalValue(1, 0), intervalValue(10, 0))
		n1 := values(stringValue("w"), uint64Value(f.n1.GetSeq()), nullValue(), stringValue("k"), uint64Value(1), stringValue("INFLIGHT"), intervalValue(1, 0), intervalValue(10, 0))
		n3 := values(stringValue("w"), uint64Value(3), nullValue(), nullValue(), uint64Value(1), stringValue("RETRY_WAITING"), intervalValue(1, 0), intervalValue(3602, 0))
		cl.checkQueryIn(t, "", "CROSS TENANT "+inflight, inflightCols, []*osmiav1.Row{a1, n1, n3}, true)
		cl.checkQueryIn(t, "", inflight, inflightCols, []*osmiav1.Row{n1, n3}, true)
		cl.checkQueryIn(t, "acme", inflight, inflightCols, []*osmiav1.Row{a1}, true)
		cl.queryFailsIn(t, "", "CROSS TENANT EXCLUDING FENCED "+inflight, invalid)
	}))
}

// The unmatched_count of system.stream_stats and system.stream_tenants
// counts the visible events of a 'WORKQUEUE' Stream that the filter of no
// Consumer matches, and oldest_unmatched_age is the age of the oldest of
// them. A 'LIMITS' Stream has none. system.stream_tenants has no row of the
// events without a tenant.
func TestTheStreamViewsCountTheEventsThatMatchNoConsumer(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		f := newConsumerFixture(t, c)
		names := []string{"stream_name", "unmatched_count", "oldest_unmatched_age"}
		want := []*osmiav1.Row{
			values(stringValue("jobs"), uint64Value(0), nullValue()),
			values(stringValue("wq"), uint64Value(2), intervalValue(3, 0)),
		}
		f.cl.checkQueryIn(t, "", "SELECT stream_name, unmatched_count, oldest_unmatched_age FROM system.stream_stats ORDER BY stream_name", columnsOf(t, systemviews.StreamStats, names...), want, true)
		f.cl.checkQueryIn(t, "", "CROSS TENANT SELECT stream_name, unmatched_count, oldest_unmatched_age FROM system.stream_tenants WHERE tenant IS NULL ORDER BY stream_name", columnsOf(t, systemviews.StreamTenants, names...), nil, true)
	}))
}

// consumerSeries returns the value of each series of the metric name whose
// labels have the values of labels, by the values of its other labels.
func consumerSeries(families map[string]*dto.MetricFamily, name string, labels map[string]string) map[string]float64 {
	out := map[string]float64{}
	for _, m := range families[name].GetMetric() {
		l := endpointsLabels(m)
		key := ""
		match := true
		for _, k := range slices.Sorted(mapKeys(l)) {
			if want, ok := labels[k]; ok {
				match = match && l[k] == want
				continue
			}
			key += k + "=" + l[k] + ";"
		}
		if !match {
			continue
		}
		switch {
		case m.GetGauge() != nil:
			out[key] = m.GetGauge().GetValue()
		default:
			out[key] = m.GetCounter().GetValue()
		}
	}
	return out
}

// mapKeys returns the keys of m.
func mapKeys(m map[string]string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

// /metrics gives the state of each Consumer with the words of
// system.consumer_stats, the events in process of each shard apart, and the
// counters of its deliveries, settlements, expiries, and moves to the DLQ.
// osmia_settle_failures_total counts the actions of Settle that failed. A
// worker that disconnects leaves its deliveries in process until their
// ack_wait passes, which the counter of the expiries counts. The unmatched
// events of a 'WORKQUEUE' Stream are those that match no Consumer.
func TestMetricsOfConsumers(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the metrics do not depend on the send mode"), func(t *testing.T, c combination) {
		f := newConsumerFixture(t, c)
		if got := f.g.settleReasons(t, ackAction(f.n1.GetReceipt()+"x"), termAction(f.a1.GetReceipt()+"x", "")); !slices.Equal(got, []string{"RECEIPT_INVALID", "RECEIPT_INVALID"}) {
			t.Fatalf("Settle of receipts of no delivery = %v, want RECEIPT_INVALID", got)
		}
		w := map[string]string{"schema_name": "public", "consumer_name": "w"}
		// A Settle answers when its entry commits, and /metrics shows the
		// state that the shard applied, which can be behind it. A Query
		// reads everything that committed before it starts, so after a
		// Query of every tenant, /metrics shows the Settles of the fixture.
		f.cl.queryNotRecorded(t, "", "SELECT dead_letter_count FROM system.consumer_stats")
		families := endpointsScrape(t, f.s)
		for name, want := range map[string]map[string]float64{
			"osmia_consumer_workers":                          {"": 1},
			"osmia_consumer_lag_events":                       {"": 1},
			"osmia_consumer_oldest_pending_age_seconds":       {"": 3},
			"osmia_consumer_blocked_ordering_keys":            {"": 1},
			"osmia_consumer_dead_letter_events":               {"": 1},
			"osmia_consumer_dead_letter_size_bytes":           {"": 2},
			"osmia_consumer_paused":                           {"": 0},
			"osmia_consumer_delivered_events_total":           {"": 4},
			"osmia_consumer_settled_events_total":             {"action=ACK;": 0, "action=NAK;": 1, "action=TERM;": 1},
			"osmia_consumer_expired_deliveries_total":         {"": 0},
			"osmia_consumer_dropped_unconsumed_events_total":  {"": 0},
			"osmia_consumer_dead_lettered_events_total":       {"dead_letter_reason=MAX_DELIVER;": 0, "dead_letter_reason=TERM;": 1},
			"osmia_consumer_dead_letter_dropped_events_total": {"": 0},
			"osmia_consumer_redriven_events_total":            {"": 0},
		} {
			if got := consumerSeries(families, name, w); !mapsEqual(got, want) {
				t.Errorf("%s of public.w = %v, want %v", name, got, want)
			}
		}
		var inflight float64
		for key, n := range consumerSeries(families, "osmia_consumer_inflight_events", w) {
			if key == "" || key == "shard_id=;" {
				t.Errorf("osmia_consumer_inflight_events of public.w has a series with no shard_id")
			}
			inflight += n
		}
		if inflight != 3 {
			t.Errorf("the series of osmia_consumer_inflight_events of public.w sum to %v, want 3", inflight)
		}
		if got := consumerSeries(families, "osmia_settle_failures_total", nil); got["action=ACK;reason=RECEIPT_INVALID;"] != 1 || got["action=TERM;reason=RECEIPT_INVALID;"] != 1 {
			t.Errorf("osmia_settle_failures_total = %v, want 1 for ACK and for TERM with RECEIPT_INVALID", got)
		}
		wq := map[string]string{"schema_name": "public", "stream_name": "wq"}
		if got := consumerSeries(families, "osmia_stream_unmatched_events", wq); !mapsEqual(got, map[string]float64{"": 2}) {
			t.Errorf("osmia_stream_unmatched_events of public.wq = %v, want 2", got)
		}
		if got := consumerSeries(families, "osmia_stream_oldest_unmatched_age_seconds", wq); !mapsEqual(got, map[string]float64{"": 3}) {
			t.Errorf("osmia_stream_oldest_unmatched_age_seconds of public.wq = %v, want 3", got)
		}

		f.cs.close(t)
		f.advance(10 * time.Second)
		deadline := osClock.Now().Add(streamPatience)
		for {
			families = endpointsScrape(t, f.s)
			expired := consumerSeries(families, "osmia_consumer_expired_deliveries_total", w)
			workers := consumerSeries(families, "osmia_consumer_workers", w)
			if expired[""] == 2 && workers[""] == 0 {
				break
			}
			if osClock.Now().After(deadline) {
				t.Fatalf("after ack_wait, osmia_consumer_expired_deliveries_total = %v and osmia_consumer_workers = %v, want 2 and 0", expired, workers)
			}
			pause(t, 10*time.Millisecond)
		}
	}))
}

// mapsEqual reports whether a and b have the same keys and values.
func mapsEqual(a, b map[string]float64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// system.consumer_stats counts the events that the limits of the Stream deleted
// before the Consumer finished them, and /metrics counts them too.
func TestTheConsumersCountTheEventsThatTheStreamDropped(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the test checks the counts of the Consumers, which do not depend on the send mode"), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM old (max_age = '1 minute')"), sqlStep("CREATE CONSUMER o ON old"))
		advance := stopClock(t, c.configuration, cl, control)
		cl.emitIn(t, "", sqlStep("EMIT INTO old TYPE 'e1' PAYLOAD X''"))
		advance(2 * time.Minute)
		cl.emitIn(t, "", sqlStep("EMIT INTO old TYPE 'e2' PAYLOAD X''"))
		cl.checkQueryIn(t, "", "SELECT lag_count, dropped_unconsumed_count FROM system.consumer_stats",
			columnsOf(t, systemviews.ConsumerStats, "lag_count", "dropped_unconsumed_count"), []*osmiav1.Row{values(uint64Value(1), uint64Value(1))}, true)
		got := consumerSeries(endpointsScrape(t, s), "osmia_consumer_dropped_unconsumed_events_total", map[string]string{"schema_name": "public", "consumer_name": "o"})
		if !mapsEqual(got, map[string]float64{"": 1}) {
			t.Errorf("osmia_consumer_dropped_unconsumed_events_total of public.o = %v, want 1", got)
		}
	}))
}
