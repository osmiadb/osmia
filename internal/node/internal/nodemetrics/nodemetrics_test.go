package nodemetrics

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

func TestAggregatorPrunesDroppedAndClonesOutboxMap(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	agg := NewAggregator(reg)
	s1 := agg.ForShard("shard_1")
	s2 := agg.ForShard("shard_2")
	s1.TxHistorySize(1024)
	s2.TxHistorySize(4096)
	s1.InProgress("batch", 2)
	s2.InProgress("batch", 3)
	s1.IdempotencyRecords(10, 100)
	s2.IdempotencyRecords(5, 50)
	s1.StreamEmitted(ids.ObjectID(1), 4)
	s1.StreamEmitted(ids.ObjectID(2), 7)
	s1.StreamEmitted(ids.ObjectID(5), 11)
	s1.StreamEmitted(ids.ObjectID(10), 9)
	s1.ConsumerCounted(ids.ObjectID(1), adjudicator.ConsumerCounts{Delivered: 2})
	s1.ConsumerCounted(ids.ObjectID(2), adjudicator.ConsumerCounts{Delivered: 3})
	s1.ConsumerCounted(ids.ObjectID(5), adjudicator.ConsumerCounts{Delivered: 13})
	s1.ConsumerCounted(ids.ObjectID(10), adjudicator.ConsumerCounts{Delivered: 5})
	s1.OutboxDelivered(2)
	s1.OutboxDiscarded("target_dropped", 3)

	// Prune objects <= 5 except ID 2 (including boundary id == highest = 5);
	// ID 10 is above highest and must remain.
	agg.forgetDroppedStreams([]bufferTarget{{id: 2}}, 5)
	if agg.emittedInto(1) != 0 || agg.emittedInto(2) != 7 || agg.emittedInto(5) != 0 || agg.emittedInto(10) != 9 || agg.emittedLen() != 2 {
		t.Fatalf("emitted after prune: 1=%d 2=%d 5=%d 10=%d len=%d", agg.emittedInto(1), agg.emittedInto(2), agg.emittedInto(5), agg.emittedInto(10), agg.emittedLen())
	}
	agg.forgetDroppedConsumers([]deliveryTarget{{id: 2}}, 5)
	if agg.counted(1).Delivered != 0 || agg.counted(2).Delivered != 3 || agg.counted(5).Delivered != 0 || agg.counted(10).Delivered != 5 || agg.consumerCountLen() != 2 {
		t.Fatalf("counted after prune: 1=%d 2=%d 5=%d 10=%d len=%d", agg.counted(1).Delivered, agg.counted(2).Delivered, agg.counted(5).Delivered, agg.counted(10).Delivered, agg.consumerCountLen())
	}

	deliv, disc := agg.outboxOf("shard_1")
	if deliv != 2 || disc["target_dropped"] != 3 {
		t.Fatalf("outboxOf = (%d, %v), want (2, target_dropped:3)", deliv, disc)
	}
	disc["target_dropped"] = 999
	_, disc2 := agg.outboxOf("shard_1")
	if disc2["target_dropped"] != 3 {
		t.Fatalf("mutating returned map mutated aggregator state: %v", disc2)
	}
}

// The counters of the outbox of each shard add up what its entries
// delivered and discarded, by the cause of the discard.
func TestTheOutboxCountersAddUpTheEntriesOfEachShard(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	agg := NewAggregator(reg)
	one, two := agg.ForShard("shard_1"), agg.ForShard("global")
	one.OutboxDelivered(2)
	one.OutboxDelivered(3)
	one.OutboxDiscarded("target_dropped", 4)
	one.OutboxDiscarded("manual_drop", 1)
	one.OutboxDiscarded("target_dropped", 1)
	two.OutboxDelivered(7)
	if d, x := agg.outboxOf("shard_1"); d != 5 || !maps.Equal(x, map[string]uint64{"target_dropped": 5, "manual_drop": 1}) {
		t.Errorf("the counters of shard_1 = %d delivered, %v discarded, want 5 and target_dropped 5, manual_drop 1", d, x)
	}
	if d, x := agg.outboxOf("global"); d != 7 || len(x) != 0 {
		t.Errorf("the counters of global = %d delivered, %v discarded, want 7 and none", d, x)
	}
	if d, x := agg.outboxOf("shard_2"); d != 0 || len(x) != 0 {
		t.Errorf("the counters of shard_2, which recorded nothing, = %d delivered, %v discarded, want none", d, x)
	}
}

func TestForShardNilWhenMetricsDisabled(t *testing.T) {
	agg := NewAggregator(nil)
	if agg.ForShard("global") != nil {
		t.Fatal("ForShard returned non-nil sink when Registry is nil")
	}
	agg.ClearTxHistorySize("global")
}

func TestClearTxHistorySizeRecomputesMaxAndZeroesLastShard(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	historyLine := func() string {
		t.Helper()
		rec := httptest.NewRecorder()
		reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
		for line := range strings.SplitSeq(rec.Body.String(), "\n") {
			if strings.HasPrefix(line, "osmia_tx_history_bytes ") {
				return line
			}
		}
		return ""
	}
	agg := NewAggregator(reg)
	agg.ForShard("shard_1").TxHistorySize(1024)
	agg.ForShard("shard_2").TxHistorySize(4096)
	if got := historyLine(); got != "osmia_tx_history_bytes 4096" {
		t.Fatalf("after setting two shards: got %q, want 4096", got)
	}
	agg.ClearTxHistorySize("shard_2")
	if got := historyLine(); got != "osmia_tx_history_bytes 1024" {
		t.Fatalf("after clearing max shard: got %q, want 1024", got)
	}
	agg.ClearTxHistorySize("shard_1")
	if got := historyLine(); got != "osmia_tx_history_bytes 0" {
		t.Fatalf("after clearing last shard: got %q, want 0", got)
	}
}

func TestCollectorStorageAggregatesUnverifiedOldestAgeAcrossShardsAndRefKV(t *testing.T) {
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	pool := kv.NewPool(kv.PoolOptions{MemoryBudget: 64 << 20})
	t.Cleanup(func() { _ = pool.Close() })
	empty := Shard{ID: "", Machine: nil, CatalogVersion: nil, OldestSnapshotAge: nil}
	agg := NewAggregator(reg)
	c := NewCollector(Config{
		Clock: nil,
		Pool:  pool,
		RefStats: func() (kv.EngineStats, error) {
			return kv.EngineStats{UnverifiedOldestAge: 42 * time.Hour}, nil
		},
		Meta:   empty,
		Global: empty,
		AllShards: []Shard{
			{ID: ids.ShardID("meta"), Machine: nil, CatalogVersion: nil, OldestSnapshotAge: nil},
		},
		DataShards:      nil,
		Agg:             agg,
		RouterEpoch:     nil,
		LagVersions:     nil,
		ConsumerWorkers: nil,
		ScheduleOverdue: nil,
		Backup:          nil,
	})
	agg.ForShard("shard_1").WriteStalled(150 * time.Millisecond)
	agg.ForShard("shard_2").WriteStalled(350 * time.Millisecond)
	st, err := c.Storage()
	if err != nil {
		t.Fatalf("Storage: %v", err)
	}
	if st.UnverifiedOldestAge != 42*time.Hour {
		t.Fatalf("UnverifiedOldestAge = %s, want 42h from RefKV", st.UnverifiedOldestAge)
	}
	if st.WriteStall != 500*time.Millisecond {
		t.Fatalf("WriteStall = %s, want 500ms summed across shards", st.WriteStall)
	}
}

func openTestMachine(t *testing.T, name string, pool *kv.Pool, clk clock.Clock, ex *background.Executor) *statemachine.Machine {
	t.Helper()
	m, err := statemachine.Open(vfs.NewMem(), name, statemachine.Options{
		Tables: kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
		Streams: stream.Options{
			OnBroken:    func(error) {},
			Files:       pool.Files(),
			SegmentSize: 1 << 20,
			Timeline:    stream.LiveTimeline{Now: func() time.Duration { return 0 }},
		},
		Columnar: columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func applyMutations(t *testing.T, m *statemachine.Machine, muts ...logentry.Mutation) {
	t.Helper()
	data, err := logentry.EncodeEntry(logentry.Entry{Mutations: muts})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(1, data); err != nil {
		t.Fatal(err)
	}
}

func TestCollectorBuffersPrunesDroppedEvents(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	t.Cleanup(func() { _ = ex.Close() })
	pool := kv.NewPool(kv.PoolOptions{MemoryBudget: 64 << 20})
	t.Cleanup(func() { _ = pool.Close() })

	meta := openTestMachine(t, "meta", pool, clk, ex)
	data := openTestMachine(t, "shard_1", pool, clk, ex)

	liveEv := catalog.NewEvent(2)
	liveEv.MaxSize = opt.Some(uint64(2 << 20))
	liveTarget, err := catalog.EncodeNameTarget(liveEv.Object())
	if err != nil {
		t.Fatal(err)
	}
	liveDesc, err := catalog.EncodeDescriptor(liveEv)
	if err != nil {
		t.Fatal(err)
	}
	counter, err := catalog.EncodeIDCounter(10)
	if err != nil {
		t.Fatal(err)
	}
	pubTarget, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	applyMutations(t, meta,
		logentry.TablePut{Key: catalog.IDCounterKey(), Value: counter},
		logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: pubTarget},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "live_ev"), Value: liveTarget},
		logentry.TablePut{Key: catalog.DescriptorKey(liveEv.ID), Value: liveDesc},
	)
	applyMutations(t, data,
		logentry.TablePut{
			Key:   eventkey.EventShardStatsKey(liveEv.ID),
			Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{Count: 3, Bytes: 4096}),
		},
	)

	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	agg := NewAggregator(reg)
	sink := agg.ForShard("shard_1")
	sink.StreamEmitted(2, 7)  // live EVENT
	sink.StreamEmitted(5, 11) // dropped EVENT (<= highest=10)
	sink.StreamEmitted(12, 9) // ID above highest=10 must stay

	c := NewCollector(Config{
		Clock:           clk,
		Pool:            pool,
		RefStats:        nil,
		Meta:            Shard{ID: "meta", Machine: meta, CatalogVersion: nil, OldestSnapshotAge: nil},
		Global:          Shard{ID: "global", Machine: data, CatalogVersion: nil, OldestSnapshotAge: nil},
		AllShards:       []Shard{{ID: "meta", Machine: meta, CatalogVersion: nil, OldestSnapshotAge: nil}, {ID: "global", Machine: data, CatalogVersion: nil, OldestSnapshotAge: nil}},
		DataShards:      []Shard{{ID: "global", Machine: data, CatalogVersion: nil, OldestSnapshotAge: nil}},
		Agg:             agg,
		RouterEpoch:     nil,
		LagVersions:     nil,
		ConsumerWorkers: nil,
		ScheduleOverdue: nil,
		Backup:          nil,
	})
	bufs, err := c.Buffers()
	if err != nil {
		t.Fatalf("Buffers: %v", err)
	}
	if len(bufs) != 1 {
		t.Fatalf("Buffers = %+v, want 1 live EVENT entry", bufs)
	}
	got := bufs[0]
	if got.ObjectType != metrics.ObjectEvent || got.SchemaName != catalog.PublicName || got.ObjectName != "live_ev" ||
		got.Events != 3 || got.SizeBytes != 4096 || got.EmittedEvents != 7 || got.MaxSizeBytes != opt.Some(uint64(2<<20)) {
		t.Fatalf("Buffer = %+v, want live_ev EVENT with events=3 size=4096 emitted=7 maxSize=2MiB", got)
	}
	if agg.emittedInto(2) != 7 || agg.emittedInto(5) != 0 || agg.emittedInto(12) != 9 || agg.emittedLen() != 2 {
		t.Fatalf("emitted after Buffers(): 2=%d 5=%d 12=%d len=%d, want 7, 0, 9, len=2",
			agg.emittedInto(2), agg.emittedInto(5), agg.emittedInto(12), agg.emittedLen())
	}
}
