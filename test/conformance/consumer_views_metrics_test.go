package conformance

import (
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tests in this file read the state of the Consumers in the system views
// and in /metrics. They stop the clock of the server, so the ages and the
// deadlines are the same in each run.

// consumerFixture is a server with the Consumers of the tests of this file,
// in a known state at the time now, which is 3 seconds after the events:
//
//   - The Consumer w of the Stream jobs with TENANT KEY has, for the tenant
//     beta, the event n1 of the ordering key k in delivery, the event n2 of
//     the key k waiting behind it, and the event n3 waiting for a
//     redelivery after a NAK; and for the tenant acme, the event a1
//     deferred after a DEFER and the event a2 in the DLQ after a TERM. One
//     worker is connected.
type consumerFixture struct {
	s       *osmiaServer
	cl, g   *client
	cs      *consumeStream
	advance func(time.Duration)
	// n1 is the delivery in delivery, and a1 the deferred one.
	n1, a1 *osmiav1.DeliveredMessage
}

func newConsumerFixture(t *testing.T, c combination) *consumerFixture {
	t.Helper()
	s, control := startControlledIn(t, c.configuration)
	f := &consumerFixture{s: s, cl: newClient(t, s, c.entryPoint), g: newClient(t, s, entryGRPC)}
	f.cl.execDDL(t,
		sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents),
		sqlStep("CREATE CONSUMER w ON jobs WITH (max_inflight_per_tenant = 5, ack_wait = '10 seconds', max_deliver = 2, retry_delay_min = '2 seconds', retry_delay_max = '1 minute', dead_letter_max_age = '1 day', dead_letter_max_size = '2 MiB', dead_letter_max_size_per_tenant = '1 MiB')"),
	)
	f.advance = stopClock(t, c.configuration, f.cl, control)
	f.cl.emitIn(t, "beta",
		sqlStep("EMIT INTO jobs (type, payload) VALUES ('n1', X'01') ORDERING KEY 'k'"),
		sqlStep("EMIT INTO jobs (type, payload) VALUES ('n2', X'02') ORDERING KEY 'k'"),
		sqlStep("EMIT INTO jobs (type, payload) VALUES ('n3', X'03')"),
	)
	f.cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type, payload) VALUES ('a1', X'04')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('a2', X'0506')"))
	f.advance(time.Second)
	f.cs = f.g.consume(t, "w")
	f.cs.credit(t, 10)
	got := map[string]*osmiav1.DeliveredMessage{}
	for _, m := range f.cs.take(t, 4) {
		got[typeOf(m)] = m
	}
	f.n1, f.a1 = got["n1"], got["a1"]
	f.advance(time.Second)
	f.g.settleOK(t, termAction(got["a2"].GetReceipt(), ""))
	f.advance(time.Second)
	f.g.settleOK(t, nakAction(got["n3"].GetReceipt(), durationpb.New(time.Hour), ""))
	f.g.settleOK(t, &settleAction{kind: "DEFER", receipt: f.a1.GetReceipt(), delay: durationpb.New(time.Hour)})
	return f
}

// system.consumers has a row for each Consumer, with its settings, and
// system.consumer_stats with the number of its workers and its counts
// summed over its tenants, both read by a Query without a tenant alone.
// system.consumer_tenants has a row for each tenant with events that a
// Consumer has not finished, with its tenant type. In both, inflight_count
// is delivering_count + retry_waiting_count + deferred_count. A Query with a
// tenant sees the rows of its tenant in the view per tenant, and a CROSS
// TENANT query the rows of every tenant.
func TestTheConsumerViewsShowTheStateOfTheConsumers(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		f := newConsumerFixture(t, c)
		cl := f.cl
		consumers := []string{
			"schema_name", "consumer_name", "stream_schema", "stream_name", "max_inflight_per_tenant", "max_inflight", "ack_wait", "max_deliver",
			"max_defer", "retry_delay_min", "retry_delay_max", "dead_letter_max_age", "dead_letter_max_size_bytes", "dead_letter_max_size_per_tenant_bytes",
			"completed_max_age", "completed_max_size_bytes",
		}
		sql := "SELECT * FROM system.consumers ORDER BY consumer_name"
		want := []*osmiav1.Row{
			values(stringValue("public"), stringValue("w"), stringValue("public"), stringValue("jobs"), uint64Value(5), nullValue(), intervalValue(10, 0), uint64Value(2),
				uint64Value(100), intervalValue(2, 0), intervalValue(60, 0), intervalValue(24*3600, 0), uint64Value(2<<20), uint64Value(1<<20),
				intervalValue(24*3600, 0), uint64Value(64<<20)),
		}
		cl.checkQueryIn(t, "", sql, columnsOf(t, systemviews.Consumers, consumers...), want, true)
		invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
		cl.queryFailsIn(t, "acme", sql, invalid)

		stats := []string{
			"schema_name", "consumer_name", "stream_schema", "stream_name", "state", "paused_at", "worker_count", "pending_count",
			"inflight_count", "delivering_count", "retry_waiting_count", "deferred_count", "oldest_pending_age", "blocked_ordering_key_count",
			"dropped_unconsumed_count", "dead_letter_count", "dead_letter_dropped_count",
		}
		statsSQL := "SELECT " + strings.Join(stats, ", ") + " FROM system.consumer_stats ORDER BY consumer_name"
		cl.checkQueryIn(t, "", statsSQL, columnsOf(t, systemviews.ConsumerStats, stats...), []*osmiav1.Row{
			values(stringValue("public"), stringValue("w"), stringValue("public"), stringValue("jobs"), stringValue("ACTIVE"), nullValue(), uint64Value(1), uint64Value(1),
				uint64Value(3), uint64Value(1), uint64Value(1), uint64Value(1), intervalValue(3, 0), uint64Value(1),
				uint64Value(0), uint64Value(1), uint64Value(0)),
		}, true)
		// The DLQ counts at least the bytes of the payload of a2, and the
		// view of the Consumer sums the views of its tenants.
		size := cl.queryNotRecorded(t, "", "SELECT dead_letter_size_bytes FROM system.consumer_stats WHERE consumer_name = 'w'")
		tenantSize := cl.queryNotRecorded(t, "acme", "SELECT dead_letter_size_bytes FROM system.consumer_tenants WHERE consumer_name = 'w'")
		if len(size) != 1 || len(tenantSize) != 1 || size[0].GetValues()[0].GetUint64Value() < 2 || !proto.Equal(size[0], tenantSize[0]) {
			t.Errorf("the dead_letter_size_bytes of w = %v, and of its tenant acme %v, want the same size of 2 or more", size, tenantSize)
		}
		// With no event that a REDRIVE moved back, the limits of the DLQ
		// count the DLQ alone.
		held := []*osmiav1.Column{{Type: "BOOL"}}
		cl.checkQueryIn(t, "", "SELECT dead_letter_held_bytes = dead_letter_size_bytes FROM system.consumer_stats WHERE consumer_name = 'w'", held, []*osmiav1.Row{values(boolValue(true))}, true)
		cl.checkQueryIn(t, "acme", "SELECT dead_letter_held_bytes = dead_letter_size_bytes FROM system.consumer_tenants WHERE consumer_name = 'w'", held, []*osmiav1.Row{values(boolValue(true))}, true)
		cl.queryFailsIn(t, "acme", statsSQL, invalid)
		cl.queryFailsIn(t, "", "CROSS TENANT "+statsSQL, invalid)

		tenantNames := []string{
			"consumer_name", "tenant_type", "tenant", "pending_count", "inflight_count", "delivering_count", "retry_waiting_count", "deferred_count",
			"oldest_pending_age", "blocked_ordering_key_count", "dead_letter_count",
		}
		tenants := "SELECT " + strings.Join(tenantNames, ", ") + " FROM system.consumer_tenants WHERE consumer_name = 'w' ORDER BY tenant"
		tenantCols := columnsOf(t, systemviews.ConsumerTenants, tenantNames...)
		acme := values(stringValue("w"), stringValue("public.tk_string"), stringValue("acme"), uint64Value(0), uint64Value(1), uint64Value(0), uint64Value(0), uint64Value(1),
			nullValue(), uint64Value(0), uint64Value(1))
		beta := values(stringValue("w"), stringValue("public.tk_string"), stringValue("beta"), uint64Value(1), uint64Value(2), uint64Value(1), uint64Value(1), uint64Value(0),
			intervalValue(3, 0), uint64Value(1), uint64Value(0))
		cl.checkQueryIn(t, "", "CROSS TENANT "+tenants, tenantCols, []*osmiav1.Row{acme, beta}, true)
		cl.checkQueryIn(t, "acme", tenants, tenantCols, []*osmiav1.Row{acme}, true)
		cl.queryFailsIn(t, "", tenants, invalid)
		cl.queryFailsIn(t, "", "CROSS TENANT EXCLUDING FENCED "+tenants, invalid)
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
// system.consumer_stats and the object_type CONSUMER, the events in process
// of each shard and state apart, and the counters of its deliveries,
// settlements, expiries, and moves to the DLQ.
// osmia_consume_streams_active counts the open streams of Consume. A
// worker that disconnects leaves its deliveries in process until their
// ack_wait passes, which the counter of the expiries counts; a deferred
// event waits for its DEFER, and does not expire.
func TestMetricsOfConsumers(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the metrics do not depend on the send mode"), func(t *testing.T, c combination) {
		f := newConsumerFixture(t, c)
		w := map[string]string{"object_type": "CONSUMER", "schema_name": "public", "object_name": "w"}
		// A settlement answers when its entry commits, and /metrics shows
		// the state that the shard applied, which can be behind it. A Query
		// reads everything that committed before it starts, so after a
		// Query of every tenant, /metrics shows the settlements of the
		// fixture.
		f.cl.queryNotRecorded(t, "", "SELECT dead_letter_count FROM system.consumer_stats")
		families := endpointsScrape(t, f.s)
		for name, want := range map[string]map[string]float64{
			"osmia_delivery_workers":                    {"": 1},
			"osmia_delivery_pending_events":             {"": 1},
			"osmia_delivery_oldest_pending_age_seconds": {"": 3},
			"osmia_delivery_blocked_ordering_keys":      {"": 1},
			"osmia_dead_letter_events":                  {"": 1},
			"osmia_delivery_paused":                     {"": 0},
			"osmia_delivered_events_total":              {"": 4},
			"osmia_settled_events_total":                {"action=ACK;": 0, "action=NAK;": 1, "action=DEFER;": 1, "action=TERM;": 1},
			"osmia_expired_deliveries_total":            {"": 0},
			"osmia_dead_lettered_events_total":          {"dead_letter_reason=MAX_DELIVER;": 0, "dead_letter_reason=MAX_DEFER;": 0, "dead_letter_reason=TERM;": 1},
			"osmia_dead_letter_dropped_events_total":    {"": 0},
			"osmia_redriven_events_total":               {"": 0},
		} {
			if got := consumerSeries(families, name, w); !mapsEqual(got, want) {
				t.Errorf("%s of public.w = %v, want %v", name, got, want)
			}
		}
		if got := consumerSeries(families, "osmia_consumer_dropped_unconsumed_events_total", map[string]string{"schema_name": "public", "consumer_name": "w"}); !mapsEqual(got, map[string]float64{"": 0}) {
			t.Errorf("osmia_consumer_dropped_unconsumed_events_total of public.w = %v, want 0", got)
		}
		// The series of osmia_delivery_inflight_events of each shard have
		// the events in process of the shard in each state, and sum over
		// the shards to inflight_count of system.consumer_stats in each
		// state.
		byState := map[string]float64{}
		for key, n := range consumerSeries(families, "osmia_delivery_inflight_events", w) {
			shard, state, ok := strings.Cut(strings.TrimSuffix(key, ";"), ";")
			if !ok || shard == "shard_id=" || !strings.HasPrefix(shard, "shard_id=") {
				t.Errorf("osmia_delivery_inflight_events of public.w has the series %q, want the labels shard_id and state", key)
			}
			byState[state] += n
		}
		if want := map[string]float64{"state=INFLIGHT": 1, "state=RETRY_WAITING": 1, "state=DEFERRED": 1}; !mapsEqual(byState, want) {
			t.Errorf("the series of osmia_delivery_inflight_events of public.w sum to %v by state, want %v", byState, want)
		}
		if got := consumerSeries(families, "osmia_consume_streams_active", nil); !mapsEqual(got, map[string]float64{"": 1}) {
			t.Errorf("osmia_consume_streams_active = %v, want the one stream of the fixture", got)
		}
		if got := consumerSeries(families, "osmia_dead_letter_size_bytes", w); len(got) != 1 || got[""] < 2 {
			t.Errorf("osmia_dead_letter_size_bytes of public.w = %v, want 2 or more", got)
		}

		f.cs.close(t)
		f.advance(10 * time.Second)
		var expired, workers map[string]float64
		if !procrunner.Until(streamPatience, func() bool {
			families = endpointsScrape(t, f.s)
			expired = consumerSeries(families, "osmia_expired_deliveries_total", w)
			workers = consumerSeries(families, "osmia_delivery_workers", w)
			return expired[""] == 1 && workers[""] == 0
		}) {
			t.Fatalf("after ack_wait, osmia_expired_deliveries_total = %v and osmia_delivery_workers = %v, want 1 and 0", expired, workers)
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
		cl.execDDL(t, sqlStep("CREATE STREAM old (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_age = '1 minute')"), sqlStep("CREATE CONSUMER o ON old"))
		advance := stopClock(t, c.configuration, cl, control)
		cl.emitIn(t, "", sqlStep("EMIT INTO old (type, payload) VALUES ('e1', X'')"))
		advance(2 * time.Minute)
		cl.emitIn(t, "", sqlStep("EMIT INTO old (type, payload) VALUES ('e2', X'')"))
		cl.checkQueryIn(t, "", "SELECT pending_count, dropped_unconsumed_count FROM system.consumer_stats",
			columnsOf(t, systemviews.ConsumerStats, "pending_count", "dropped_unconsumed_count"), []*osmiav1.Row{values(uint64Value(1), uint64Value(1))}, true)
		got := consumerSeries(endpointsScrape(t, s), "osmia_consumer_dropped_unconsumed_events_total", map[string]string{"schema_name": "public", "consumer_name": "o"})
		if !mapsEqual(got, map[string]float64{"": 1}) {
			t.Errorf("osmia_consumer_dropped_unconsumed_events_total of public.o = %v, want 1", got)
		}
	}))
}

// system.queues has the settings of each Queue, and system.queue_stats and
// system.queue_tenants the counts of the events that it keeps and of their
// deliveries, with inflight_count = delivering_count + retry_waiting_count
// + deferred_count, for Queues with TENANT KEY of two tenant types and a
// global Queue. A Query without a tenant reads the definitions and the
// totals alone, a Query with a tenant the rows of its tenant of the view
// per tenant alone, and a CROSS TENANT query every row of it; a global Queue
// has no row there. /metrics gives the same state with the object_type
// QUEUE: the events that each Queue keeps, its deliveries in process on
// each shard by state, and the counters of its deliveries.
func TestTheQueueViewsAndMetricsShowTheStateOfTheQueues(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the views and the metrics do not depend on the send mode"), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl, g := newClient(t, s, c.entryPoint), newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep(createTKString), sqlStep(createTKInt64),
			sqlStep("CREATE QUEUE tq (ws tk_string, type STRING) TENANT KEY (ws) WITH (max_size_per_tenant = '1 MiB', max_inflight_per_tenant = 5, max_deliver = 2, dead_letter_max_size_per_tenant = '1 MiB')"),
			sqlStep("CREATE QUEUE uq (org tk_int64, type STRING) TENANT KEY (org)"),
			sqlStep("CREATE QUEUE gq (type STRING) WITH (max_size = '2 MiB', max_inflight = 8, max_defer = 3)"),
		)
		advance := stopClock(t, c.configuration, cl, control)
		start, err := time.Parse(time.RFC3339, clockStart)
		if err != nil {
			t.Fatal(err)
		}
		later := timestampValue(start.Add(time.Hour).Unix(), 0)
		org := ofType("tk_int64", "7")
		cl.emitIn(t, "acme",
			sqlStep("EMIT INTO tq (type) VALUES ('q1') ORDERING KEY 'k'"),
			sqlStep("EMIT INTO tq (type) VALUES ('q2') ORDERING KEY 'k'"),
			sqlStep("EMIT INTO tq (type) VALUES ('q3')"),
		)
		cl.emitIn(t, "beta", sqlStep("EMIT INTO tq (type) VALUES ('b1')"), sqlStep("EMIT INTO tq (type) VALUES ('b2') VISIBLE AT $p1", later))
		cl.emitIn(t, org, sqlStep("EMIT INTO uq (type) VALUES ('u1')"))
		cl.emitIn(t, "", sqlStep("EMIT INTO gq (type) VALUES ('g1')"), sqlStep("EMIT INTO gq (type) VALUES ('g2')"))
		advance(time.Second)
		tq, gq := g.consume(t, "tq"), g.consume(t, "gq")
		tq.credit(t, 10)
		gq.credit(t, 1)
		got := map[string]*osmiav1.DeliveredMessage{}
		for _, m := range append(tq.take(t, 3), gq.take(t, 1)...) {
			got[typeOf(m)] = m
		}
		advance(time.Second)
		hour := durationpb.New(time.Hour)
		g.settleOK(t,
			nakAction(got["q3"].GetReceipt(), hour, ""),
			&settleAction{kind: "DEFER", receipt: got["b1"].GetReceipt(), delay: hour},
			termAction(got["g1"].GetReceipt(), ""),
		)
		advance(time.Second)

		str, u64, null, yes := stringValue, uint64Value, nullValue(), boolValue(true)
		queues := []string{
			"schema_name", "queue_name", "scope", "tenant_type", "tenant_key_column", "max_size_bytes", "max_size_per_tenant_bytes",
			"max_inflight_per_tenant", "max_inflight", "max_deliver", "max_defer", "dead_letter_max_size_per_tenant_bytes",
		}
		queuesSQL := "SELECT " + strings.Join(queues, ", ") + " FROM system.queues ORDER BY queue_name"
		cl.checkQueryIn(t, "", queuesSQL, columnsOf(t, systemviews.Queues, queues...), []*osmiav1.Row{
			values(str("public"), str("gq"), str("GLOBAL"), null, null, u64(2<<20), null, null, u64(8), u64(20), u64(3), null),
			values(str("public"), str("tq"), str("TENANT"), str("public.tk_string"), str("ws"), null, u64(1<<20), u64(5), null, u64(2), u64(100), u64(1<<20)),
			values(str("public"), str("uq"), str("TENANT"), str("public.tk_int64"), str("org"), null, null, u64(16), null, u64(20), u64(100), null),
		}, true)

		stats := []string{
			"queue_name", "scope", "state", "paused_at", "worker_count", "pending_count", "inflight_count", "delivering_count", "retry_waiting_count",
			"deferred_count", "oldest_pending_age", "blocked_ordering_key_count", "scheduled_event_count", "next_scheduled_at", "dead_letter_count",
			"dead_letter_dropped_count",
		}
		statsSQL := "SELECT " + strings.Join(stats, ", ") + ", size_bytes > 0, utilization_pct IS NULL, dead_letter_size_bytes > 0, dead_letter_held_bytes = dead_letter_size_bytes FROM system.queue_stats ORDER BY queue_name"
		statsCols := append(columnsOf(t, systemviews.QueueStats, stats...), &osmiav1.Column{Type: "BOOL"}, &osmiav1.Column{Type: "BOOL"}, &osmiav1.Column{Type: "BOOL"}, &osmiav1.Column{Type: "BOOL"})
		cl.checkQueryIn(t, "", statsSQL, statsCols, []*osmiav1.Row{
			values(str("gq"), str("GLOBAL"), str("ACTIVE"), null, u64(1), u64(1), u64(0), u64(0), u64(0),
				u64(0), intervalValue(3, 0), u64(0), u64(0), null, u64(1),
				u64(0), yes, boolValue(false), yes, yes),
			values(str("tq"), str("TENANT"), str("ACTIVE"), null, u64(1), u64(1), u64(3), u64(1), u64(1),
				u64(1), intervalValue(3, 0), u64(1), u64(1), later, u64(0),
				u64(0), yes, yes, boolValue(false), yes),
			values(str("uq"), str("TENANT"), str("ACTIVE"), null, u64(0), u64(1), u64(0), u64(0), u64(0),
				u64(0), intervalValue(3, 0), u64(0), u64(0), null, u64(0),
				u64(0), yes, yes, boolValue(false), yes),
		}, true)

		tenantNames := []string{
			"queue_name", "tenant_type", "tenant", "pending_count", "inflight_count", "delivering_count", "retry_waiting_count", "deferred_count",
			"oldest_pending_age", "blocked_ordering_key_count", "scheduled_event_count", "next_scheduled_at", "dead_letter_count",
		}
		tenantsSQL := "SELECT " + strings.Join(tenantNames, ", ") + ", utilization_pct IS NULL FROM system.queue_tenants ORDER BY queue_name, tenant"
		tenantCols := append(columnsOf(t, systemviews.QueueTenants, tenantNames...), &osmiav1.Column{Type: "BOOL"})
		acme := values(str("tq"), str("public.tk_string"), str("acme"), u64(1), u64(2), u64(1), u64(1), u64(0), intervalValue(3, 0), u64(1), u64(0), null, u64(0), boolValue(false))
		beta := values(str("tq"), str("public.tk_string"), str("beta"), u64(0), u64(1), u64(0), u64(0), u64(1), null, u64(0), u64(1), later, u64(0), boolValue(false))
		seven := values(str("uq"), str("public.tk_int64"), str("7"), u64(1), u64(0), u64(0), u64(0), u64(0), intervalValue(3, 0), u64(0), u64(0), null, u64(0), yes)
		cl.checkQueryIn(t, "", "CROSS TENANT "+tenantsSQL, tenantCols, []*osmiav1.Row{acme, beta, seven}, true)
		cl.checkQueryIn(t, "beta", tenantsSQL, tenantCols, []*osmiav1.Row{beta}, true)
		cl.checkQueryIn(t, org, tenantsSQL, tenantCols, []*osmiav1.Row{seven}, true)

		invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
		for _, sql := range []string{queuesSQL, statsSQL} {
			cl.queryFailsIn(t, "acme", sql, invalid)
			cl.queryFailsIn(t, "", "CROSS TENANT "+sql, invalid)
		}
		cl.queryFailsIn(t, "", tenantsSQL, invalid)
		cl.queryFailsIn(t, "", "CROSS TENANT EXCLUDING FENCED "+tenantsSQL, invalid)

		families := endpointsScrape(t, s)
		queue := func(name string) map[string]string {
			return map[string]string{"object_type": "QUEUE", "schema_name": "public", "object_name": name}
		}
		for _, m := range []struct {
			metric, queue string
			want          map[string]float64
		}{
			{"osmia_emitted_events_total", "tq", map[string]float64{"": 5}},
			{"osmia_emitted_events_total", "uq", map[string]float64{"": 1}},
			{"osmia_emitted_events_total", "gq", map[string]float64{"": 2}},
			{"osmia_buffer_max_size_bytes", "gq", map[string]float64{"": 2 << 20}},
			{"osmia_buffer_max_size_bytes", "tq", map[string]float64{}},
			{"osmia_delivery_workers", "tq", map[string]float64{"": 1}},
			{"osmia_delivery_pending_events", "tq", map[string]float64{"": 1}},
			{"osmia_delivery_pending_events", "uq", map[string]float64{"": 1}},
			{"osmia_delivery_blocked_ordering_keys", "tq", map[string]float64{"": 1}},
			{"osmia_delivered_events_total", "tq", map[string]float64{"": 3}},
			{"osmia_delivered_events_total", "gq", map[string]float64{"": 1}},
			{"osmia_settled_events_total", "tq", map[string]float64{"action=ACK;": 0, "action=NAK;": 1, "action=DEFER;": 1, "action=TERM;": 0}},
			{"osmia_dead_lettered_events_total", "gq", map[string]float64{"dead_letter_reason=MAX_DELIVER;": 0, "dead_letter_reason=MAX_DEFER;": 0, "dead_letter_reason=TERM;": 1}},
			{"osmia_dead_letter_events", "gq", map[string]float64{"": 1}},
		} {
			if got := consumerSeries(families, m.metric, queue(m.queue)); !mapsEqual(got, m.want) {
				t.Errorf("%s of public.%s = %v, want %v", m.metric, m.queue, got, m.want)
			}
		}
		if got := consumerSeries(families, "osmia_buffer_events", queue("tq")); len(got) != 1 || got[""] < 1 {
			t.Errorf("osmia_buffer_events of public.tq = %v, want the events that it keeps", got)
		}
		byState := map[string]float64{}
		for key, n := range consumerSeries(families, "osmia_delivery_inflight_events", queue("tq")) {
			_, state, _ := strings.Cut(strings.TrimSuffix(key, ";"), ";")
			byState[state] += n
		}
		if want := map[string]float64{"state=INFLIGHT": 1, "state=RETRY_WAITING": 1, "state=DEFERRED": 1}; !mapsEqual(byState, want) {
			t.Errorf("the series of osmia_delivery_inflight_events of public.tq sum to %v by state, want %v", byState, want)
		}
		if got := consumerSeries(families, "osmia_consumer_dropped_unconsumed_events_total", map[string]string{"consumer_name": "tq"}); len(got) != 0 {
			t.Errorf("osmia_consumer_dropped_unconsumed_events_total has the series %v of the Queue tq, want none", got)
		}
	}))
}
