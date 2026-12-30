package consumerupkeep

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func TestConsumerUpkeepAgeUsesDeletableWhileSizeEvictsImmediately(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		base := ids.EpochMicrosOf(clk.WallNow().Time())
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		const (
			streamID   ids.ObjectID = 20
			consumerID ids.ObjectID = 21
		)
		metaRaw := consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{
			BackfillDone:  true,
			ShardDLQCount: 1,
			ShardDLQBytes: 100,
		})
		dlqAgeKey, err := consumerkey.ConsumerDLQAgeKey(consumerID, base, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		compRaw, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{
			Count:             1,
			SizeBytes:         200,
			OldestCompletedAt: opt.Some(base),
		})
		if err != nil {
			t.Fatal(err)
		}
		streamDef := catalog.NewStream(streamID)
		streamDef.Consumers = []catalog.AttachedConsumer{{ID: consumerID, Namespace: catalog.PublicID, Schema: catalog.PublicName, Name: "c"}}
		streamRaw, err := catalog.EncodeDescriptor(streamDef)
		if err != nil {
			t.Fatal(err)
		}
		consDef := &catalog.Consumer{
			ID:                   consumerID,
			Stream:               streamID,
			StreamSchema:         catalog.PublicName,
			StreamName:           "s",
			Start:                catalog.StartEarliest{},
			DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000, DeadLetterMaxAge: opt.Some(ids.DurationMicrosOf(time.Hour)), CompletedMaxAge: opt.Some(ids.DurationMicrosOf(time.Hour)), CompletedMaxSize: opt.Some[uint64](2 << 20)},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
		}
		consRaw, err := catalog.EncodeDescriptor(consDef)
		if err != nil {
			t.Fatal(err)
		}
		entry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime:     ids.StampOf(base.Time()),
			CatalogVersion: 1,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: catalog.DescriptorKey(streamID), Value: streamRaw},
				logentry.TablePut{Key: catalog.DescriptorKey(consumerID), Value: consRaw},
				logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(consumerID), Value: metaRaw},
				logentry.TablePut{Key: dlqAgeKey, Value: nil},
				logentry.TablePut{Key: consumerkey.CompletedShardCountsKey(consumerID), Value: compRaw},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, entry); err != nil {
			t.Fatal(err)
		}
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := v.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()

		// W is 24h past base, D is still at base (before 1h expiry).
		nowW := base.Add(ids.DurationMicrosOf(24 * time.Hour))
		deletable := base

		dlqC := adjudicator.Consumer{ID: consumerID, DeadLetterMaxAge: opt.Some(ids.DurationMicrosOf(time.Hour))}
		dlqMeta := consumerkey.ConsumerShardMeta{ShardDLQCount: 1, ShardDLQBytes: 100}
		dlqAt, due, err := dlqDue(v, dlqC, dlqMeta, deletable)
		if err != nil {
			t.Fatal(err)
		}
		if due {
			t.Fatalf("dlqDue age fired while D behind W: at=%v", dlqAt)
		}
		if got, ok := dlqAt.Get(); !ok || got != base.Add(ids.DurationMicrosOf(time.Hour)) {
			t.Fatalf("dlqDue at = (%v, %v), want %v", got, ok, base.Add(ids.DurationMicrosOf(time.Hour)))
		}
		// Size limit fires immediately even while D is behind.
		dlqC.DeadLetterMaxSize = opt.Some[uint64](50)
		if _, sizeDue, err := dlqDue(v, dlqC, dlqMeta, deletable); err != nil || !sizeDue {
			t.Fatalf("dlqDue size = (%v, %v), want (true, nil)", sizeDue, err)
		}

		compC := adjudicator.Consumer{ID: consumerID, CompletedMaxAgeMicros: ids.DurationMicrosOf(time.Hour), CompletedMaxSizeBytes: 500}
		compAt, compDue, err := completedDue(v, compC, deletable)
		if err != nil {
			t.Fatal(err)
		}
		if compDue {
			t.Fatalf("completedDue age fired while D behind W: at=%v", compAt)
		}
		if got, ok := compAt.Get(); !ok || got != base.Add(ids.DurationMicrosOf(time.Hour)) {
			t.Fatalf("completedDue at = (%v, %v), want %v", got, ok, base.Add(ids.DurationMicrosOf(time.Hour)))
		}
		// Size limit fires immediately even while D is behind.
		compC.CompletedMaxSizeBytes = 100
		if _, sizeDue, err := completedDue(v, compC, deletable); err != nil || !sizeDue {
			t.Fatalf("completedDue size = (%v, %v), want (true, nil)", sizeDue, err)
		}

		// RunConsumers with W=+24h and D=base must NOT commit ConsumerExpire.
		leader := &stubLeader{}
		r := New(Config{
			DataShards: []Shard{{
				ID:             ids.ShardID("global"),
				IsGlobal:       true,
				Machine:        m,
				CommittedLSN:   func() logentry.LSN { return 1 },
				CatalogVersion: func() logentry.LSN { return 1 },
				Leading:        func() (shardcommit.Leader, error) { return leader, nil },
				ConsumerState: func(context.Context, ids.ObjectID) (adjudicator.ConsumerState, error) {
					return adjudicator.ConsumerState{Loaded: true}, nil
				},
				WaitCatalogApplied: func(context.Context) error { return nil },
			}},
			CatchUpCatalog:  func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:        func() bool { return false },
			OnScheduleFired: nil,
		})
		sh := streamupkeep.Shard{
			ID:           ids.ShardID("global"),
			IsGlobal:     true,
			Machine:      m,
			CommittedLSN: nil,
			Leading:      nil,
			LeaderTime:   nil,
			HasLeader:    nil,
			WaitApplied:  nil,
		}
		var pass streamupkeep.Pass
		pass.Begin()
		ran, err := r.RunConsumers(t.Context(), sh, v, nowW, deletable, &pass)
		if err != nil || ran || leader.commits != 0 {
			t.Fatalf("RunConsumers with D behind W = (%v, %v) commits=%d, want (false, nil) commits=0", ran, err, leader.commits)
		}
	})
}
