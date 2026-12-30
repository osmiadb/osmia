package node

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The metrics of the outbox read the catalog of the Meta Shard and each
// Data Shard at each scrape: osmia_outbox_paused follows the control_state
// key, and each Data Shard has its pending events and bytes from its counts,
// the age of the oldest group from the commit time of its oldest event,
// which is 0 with no pending event, its counters, and a series of each
// cause of a discard, 0 before a discard. A shard that counts events with no
// group fails the scrape.
func TestTheOutboxMetricsReadEachDataShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		clk := clock.NewVirtual(clock.Real{})
		n := streamNode(t, clk, reg)
		lines := scrapeMetricLines(t, reg)
		if got := lines["osmia_outbox_paused"]; got != "osmia_outbox_paused 0" {
			t.Errorf("a new node has %q, want osmia_outbox_paused 0", got)
		}
		of := func(name, shard string) string { return fmt.Sprintf("%s{shard_id=%q}", name, shard) }
		discarded := func(shard, cause string) string {
			return fmt.Sprintf("osmia_outbox_discarded_events_total{cause=%q,shard_id=%q}", cause, shard)
		}
		for _, sh := range n.dataShards {
			for _, name := range []string{
				of("osmia_outbox_pending_events", string(sh.id)), of("osmia_outbox_pending_bytes", string(sh.id)), of("osmia_outbox_oldest_age_seconds", string(sh.id)),
				of("osmia_outbox_delivered_events_total", string(sh.id)), discarded(string(sh.id), metrics.OutboxTargetDropped), discarded(string(sh.id), metrics.OutboxManualDrop),
			} {
				if got := lines[name]; got != name+" 0" {
					t.Errorf("a new node has %q, want %s 0", got, name)
				}
			}
		}

		sh := n.dataShards[1]
		g := outboxkey.OutboxGroup{Src: keyspace.ForTenant(testTenantType, "a"), Target: 9}
		older := clk.WallNow().Time().Add(-30 * time.Second).UnixMicro()
		// Stamp sits 20s ahead of date to confirm the gauge uses EmittedDate.
		olderStamp := ids.Stamp(older + 20*time.Second.Microseconds())
		oldKey, err := outboxkey.OutboxGroupAgeKey(olderStamp, g)
		if err != nil {
			t.Fatal(err)
		}
		olderHour, ok := outboxkey.OutboxHour(olderStamp)
		if !ok {
			t.Fatal("invalid olderHour")
		}
		oldPos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1, EmitOrdinal: 0}
		var oldEventID [16]byte
		oldEventID[15] = 1
		oldEntryKey, err := outboxkey.OutboxEntryKey(g, oldPos)
		if err != nil {
			t.Fatal(err)
		}
		oldPayloadKey, err := outboxkey.OutboxPayloadKey(olderHour, g, oldPos)
		if err != nil {
			t.Fatal(err)
		}
		oldPayloadVal, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
			OriginShardID:   sh.id,
			EventID:         oldEventID,
			EmittedAtMicros: olderStamp,
			EmittedDate:     opt.Some(ids.EpochMicros(older)),
		})
		if err != nil {
			t.Fatal(err)
		}
		g.Target = 10
		newKey, err := outboxkey.OutboxGroupAgeKey(ids.StampOf(clk.WallNow().Time()), g)
		if err != nil {
			t.Fatal(err)
		}
		commitOn(t, sh, commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion()), Mutations: []logentry.Mutation{
			logentry.TablePut{Key: outboxkey.OutboxShardStatsKey(), Value: outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: 3, Bytes: 120})},
			logentry.TablePut{Key: newKey},
			logentry.TablePut{Key: oldKey},
			logentry.TablePut{Key: oldEntryKey, Value: outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{EmitHour: olderHour, EmittedAtMicros: olderStamp, EventID: oldEventID})},
			logentry.TablePut{Key: oldPayloadKey, Value: oldPayloadVal},
		}})
		if _, err := clk.Advance(60 * time.Second); err != nil {
			t.Fatal(err)
		}
		n.metricsAgg.ForShard(sh.id).OutboxDelivered(4)
		n.metricsAgg.ForShard(sh.id).OutboxDiscarded(metrics.OutboxManualDrop, 2)
		v, err := catalog.EncodeControlState(catalog.ControlState{OutboxPaused: true})
		if err != nil {
			t.Fatal(err)
		}
		changeCatalog(t, n, []logentry.Mutation{logentry.TablePut{Key: keyspace.ControlStateKey(), Value: v}}, nil)
		lines = scrapeMetricLines(t, reg)
		for _, want := range []string{
			"osmia_outbox_paused 1",
			of("osmia_outbox_pending_events", string(sh.id)) + " 3",
			of("osmia_outbox_pending_bytes", string(sh.id)) + " 120",
			of("osmia_outbox_oldest_age_seconds", string(sh.id)) + " 90",
			of("osmia_outbox_delivered_events_total", string(sh.id)) + " 4",
			discarded(string(sh.id), metrics.OutboxManualDrop) + " 2",
			discarded(string(sh.id), metrics.OutboxTargetDropped) + " 0",
			of("osmia_outbox_oldest_age_seconds", string(n.dataShards[0].id)) + " 0",
		} {
			name := want[:strings.LastIndex(want, " ")]
			if got := lines[name]; got != want {
				t.Errorf("/metrics has %q, want %q", got, want)
			}
		}

		other := n.dataShards[2]
		commitOn(t, other, commitrequest.Request{Snapshot: other.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(other.catalogVersion()), Mutations: []logentry.Mutation{
			logentry.TablePut{Key: outboxkey.OutboxShardStatsKey(), Value: outboxkey.EncodeOutboxStats(outboxkey.OutboxStats{Count: 1, Bytes: 10})},
		}})
		rec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Errorf("GET /metrics with a shard that counts events with no group = %d, want 500", rec.Code)
		}
	})
}
