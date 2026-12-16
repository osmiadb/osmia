package conformance

import (
	"maps"
	"testing"
)

// outboxSeries returns the value of each series of the metric of the
// outbox name, by the ID of its shard, without the shards whose value is 0.
func outboxSeries(t *testing.T, s *osmiaServer, name string) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	for k, v := range consumerSeries(endpointsScrape(t, s), name, nil) {
		if v != 0 {
			out[k] = v
		}
	}
	return out
}

// System.outbox shows a row for each group of events that the outbox of a
// shard holds: the shard of the sender, the sender and the receiver, which
// are NULL for the Global Shard and for a global target, the number and the
// bytes of the events, and the commit time of the oldest. The metrics of the
// outbox show the same events and bytes on the same shards, and an age of
// the oldest event. Once the receivers stored the events, system.outbox has
// no row, the metrics of the pending events are 0, and
// osmia_outbox_delivered_events_total counts the events on their shards.
func TestSystemOutboxAndTheMetricsShowThePendingEvents(t *testing.T) {
	parallel(t)
	runScenario(t, consumeScenario(AllConfigs(), func(t *testing.T, cl *client) {
		cl.execDDL(t, deliveryTargets...)
		controlled(t, cl, "PAUSE OUTBOX", true)
		acme := cl.emitIn(t, "acme", sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('beta', 1), ('beta', 2) RETURNING _emitted_at"))
		global := cl.emitIn(t, "", sqlStep("EMIT ASYNC INTO gq (n) VALUES (3) RETURNING _emitted_at"))
		rows := cl.queryNotRecorded(t, "", "CROSS TENANT SELECT shard_id, source_tenant, target_type, target_name, target_tenant, pending_count, pending_bytes, oldest_emitted_at, last_error_reason FROM system.outbox")
		if len(rows) != 2 {
			t.Fatalf("system.outbox has %d rows, want 2", len(rows))
		}
		events, bytes := map[string]float64{}, map[string]float64{}
		var acmeShard string
		for _, r := range rows {
			v := r.GetValues()
			shard, count, size := v[0].GetStringValue(), v[5].GetUint64Value(), v[6].GetUint64Value()
			events["shard_id="+shard+";"] += float64(count)
			bytes["shard_id="+shard+";"] += float64(size)
			at := v[7].GetTimestampValue().AsTime()
			switch v[1].GetStringValue() {
			case "acme":
				acmeShard = shard
				if shard == "global" || v[2].GetStringValue() != "STREAM" || v[3].GetStringValue() != "shop_events" || v[4].GetStringValue() != "beta" || count != 2 ||
					!at.Equal(acme[0].GetRows().GetRows()[0].GetValues()[0].GetTimestampValue().AsTime()) {
					t.Errorf("the row of acme is %v, want 2 events for beta of shop_events on a Tenant Shard since the commit of the sender", v)
				}
			default:
				if shard != "global" || !isNull(v[1]) || v[2].GetStringValue() != "QUEUE" || v[3].GetStringValue() != "gq" || !isNull(v[4]) || count != 1 ||
					!at.Equal(global[0].GetRows().GetRows()[0].GetValues()[0].GetTimestampValue().AsTime()) {
					t.Errorf("the row of the Global Shard is %v, want 1 event for gq on the shard global since the commit of the sender", v)
				}
			}
			if size == 0 || !isNull(v[8]) {
				t.Errorf("a row of system.outbox is %v, want bytes and no reason", v)
			}
		}
		if got := outboxSeries(t, cl.srv, "osmia_outbox_pending_events"); !maps.Equal(got, events) {
			t.Errorf("osmia_outbox_pending_events = %v, want the counts of system.outbox %v", got, events)
		}
		if got := outboxSeries(t, cl.srv, "osmia_outbox_pending_bytes"); !maps.Equal(got, bytes) {
			t.Errorf("osmia_outbox_pending_bytes = %v, want the bytes of system.outbox %v", got, bytes)
		}
		ages := consumerSeries(endpointsScrape(t, cl.srv), "osmia_outbox_oldest_age_seconds", nil)
		for shard := range events {
			if age, ok := ages[shard]; !ok || age < 0 {
				t.Errorf("osmia_outbox_oldest_age_seconds of %s = %v, %v, want an age", shard, age, ok)
			}
		}

		controlled(t, cl, "RESUME OUTBOX", true)
		cl.takeEvents(t, "se", 2)
		cl.takeEvents(t, "gq", 1)
		want := map[string]float64{"shard_id=" + acmeShard + ";": 2, "shard_id=global;": 1}
		eventually(t, "the delivered events in /metrics", func() bool {
			return maps.Equal(outboxSeries(t, cl.srv, "osmia_outbox_delivered_events_total"), want)
		})
		for _, name := range []string{"osmia_outbox_pending_events", "osmia_outbox_pending_bytes", "osmia_outbox_oldest_age_seconds"} {
			if got := outboxSeries(t, cl.srv, name); len(got) != 0 {
				t.Errorf("%s after the delivery = %v, want 0 on each shard", name, got)
			}
		}
		if got := outboxRows(t, cl); len(got) != 0 {
			t.Errorf("system.outbox after the delivery = %q, want no row", got)
		}
	}))
}
