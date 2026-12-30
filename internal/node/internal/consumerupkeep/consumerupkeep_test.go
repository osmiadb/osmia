package consumerupkeep

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"google.golang.org/protobuf/encoding/protowire"
)

type stubLeader struct {
	answers  []commitrequest.Answer
	errs     []error
	policies []commitrequest.DiskFullPolicy
	commits  int
}

func (s *stubLeader) Commit(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	i := s.commits
	s.commits++
	s.policies = append(s.policies, req.DiskFullPolicy)
	if i < len(s.errs) && s.errs[i] != nil {
		return commitrequest.Answer{}, s.errs[i]
	}
	if i < len(s.answers) {
		return s.answers[i], nil
	}
	return commitrequest.Answer{Kind: commitrequest.Committed}, nil
}

func (s *stubLeader) Release(logentry.Ticket) {}

func openTestMachine(t *testing.T, clk clock.Clock, ex *background.Executor) *statemachine.Machine {
	t.Helper()
	pool := kv.NewPool(kv.PoolOptions{})
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("close pool: %v", err)
		}
	})
	m, err := statemachine.Open(vfs.NewMem(), "global", statemachine.Options{
		Tables:      kv.Options{OnBroken: func(error) {}, Clock: clk, Pool: pool, Executor: ex},
		Streams:     stream.Options{OnBroken: func(error) {}, Files: pool.Files()},
		Columnar:    columnar.Options{Cache: columnar.NewChunkCache(0), OnCorrupt: func(error) {}, OnFatalIO: func(error) {}, Files: pool.Files()},
		CatalogOnly: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("close machine: %v", err)
		}
	})
	return m
}

func TestCommitOfAbortedReturnsLeaderUnavailableWithoutRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		leader := &stubLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Aborted}}}
		r := New(Config{
			DataShards: []Shard{{
				ID:                 ids.ShardID("global"),
				IsGlobal:           true,
				Machine:            m,
				CommittedLSN:       func() logentry.LSN { return 0 },
				CatalogVersion:     func() logentry.LSN { return 0 },
				Leading:            func() (shardcommit.Leader, error) { return leader, nil },
				ConsumerState:      nil,
				WaitCatalogApplied: func(context.Context) error { return nil },
			}},
			CatchUpCatalog:  func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:        nil,
			OnScheduleFired: nil,
		})
		_, err := r.CommitOf(t.Context(), ids.ShardID("global"), commitrequest.ConsumerDeliver{Stream: 1, Consumer: 2, Max: 1}, keyspace.NoTenant(), commitrequest.DiskFullRejectClient)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.LeaderUnavailable {
			t.Fatalf("Commit(Aborted) err = %v, want LEADER_UNAVAILABLE", err)
		}
		if leader.commits != 1 {
			t.Fatalf("Commit(Aborted) attempted %d commits, want 1", leader.commits)
		}
	})
}

func TestCommitOfBuildAgainWaitsForCatalogAndRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		leader := &stubLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.BuildAgain},
			{Kind: commitrequest.Committed, LSN: 3},
		}}
		waited := 0
		r := New(Config{
			DataShards: []Shard{{
				ID:                 ids.ShardID("global"),
				IsGlobal:           true,
				Machine:            m,
				CommittedLSN:       func() logentry.LSN { return 0 },
				CatalogVersion:     func() logentry.LSN { return 0 },
				Leading:            func() (shardcommit.Leader, error) { return leader, nil },
				ConsumerState:      nil,
				WaitCatalogApplied: func(context.Context) error { waited++; return nil },
			}},
			CatchUpCatalog:  func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:        nil,
			OnScheduleFired: nil,
		})
		ans, err := r.CommitOf(t.Context(), ids.ShardID("global"), commitrequest.ConsumerDeliver{Stream: 1, Consumer: 2, Max: 1}, keyspace.NoTenant(), commitrequest.DiskFullRejectClient)
		if err != nil || ans.LSN != 3 {
			t.Fatalf("Commit(BuildAgain) = (%+v, %v), want LSN 3", ans, err)
		}
		if leader.commits != 2 || waited != 1 {
			t.Fatalf("commits=%d waited=%d, want 2, 1", leader.commits, waited)
		}
	})
}

func TestUnknownShardReturnsErrorInsteadOfPanicking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := v.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		r := New(Config{
			DataShards:      nil,
			CatchUpCatalog:  func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:        nil,
			OnScheduleFired: nil,
		})
		unknown := ids.ShardID("meta")
		if _, err := r.Source(unknown)(t.Context(), 0); err == nil {
			t.Error("Source(meta) returned nil error, want error for unknown shard")
		}
		if _, err := r.Stream(unknown, ids.ObjectID(1)); err == nil {
			t.Error("Stream(meta) returned nil error, want error for unknown shard")
		}
		if _, err := r.CommitOf(t.Context(), unknown, commitrequest.ConsumerDeliver{Stream: 1, Consumer: 2, Max: 1}, keyspace.NoTenant(), commitrequest.DiskFullRejectClient); err == nil {
			t.Error("CommitOf(meta) returned nil error, want error for unknown shard")
		}
		sh := streamupkeep.Shard{
			ID:           unknown,
			IsGlobal:     true,
			Machine:      m,
			CommittedLSN: func() logentry.LSN { return 0 },
			Leading:      func() (shardcommit.Leader, error) { return &stubLeader{}, nil },
			LeaderTime:   func() (time.Time, error) { return clk.WallNow().Time(), nil },
			HasLeader:    func() bool { return true },
			WaitApplied:  func(context.Context) error { return nil },
		}
		if _, err := r.RunConsumers(t.Context(), sh, v, 0, 0, &streamupkeep.Pass{}); err == nil {
			t.Error("RunConsumers(meta) returned nil error, want error for unknown shard")
		}
		if _, err := r.RunSchedules(t.Context(), sh, v, 0, &streamupkeep.Pass{}); err == nil {
			t.Error("RunSchedules(meta) returned nil error, want error for unknown shard")
		}
	})
}

func TestConsumerBackfillDiskFullFinishesWorkAndExpirePropagatesDiskFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		const (
			streamID   ids.ObjectID = 10
			consumerID ids.ObjectID = 11
		)
		metaRaw := consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ShardDeliveringCount: 0, BackfillDone: false})
		pubName, err := catalog.EncodeNameTarget(catalog.NameTarget{ID: catalog.PublicID, Kind: catalog.KindNamespace})
		if err != nil {
			t.Fatal(err)
		}
		stWithCons := catalog.NewStream(streamID)
		stWithCons.Consumers = []catalog.AttachedConsumer{{ID: consumerID, Namespace: catalog.PublicID, Schema: catalog.PublicName, Name: "c"}}
		streamWithCons, err := catalog.EncodeDescriptor(stWithCons)
		if err != nil {
			t.Fatal(err)
		}
		streamName, err := catalog.EncodeNameTarget(catalog.NameTarget{ID: streamID, Kind: catalog.KindStream})
		if err != nil {
			t.Fatal(err)
		}
		consDesc, err := catalog.EncodeDescriptor(&catalog.Consumer{
			ID:                   consumerID,
			Stream:               streamID,
			StreamSchema:         catalog.PublicName,
			StreamName:           "s",
			Start:                catalog.StartEarliest{},
			DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
			TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
		})
		if err != nil {
			t.Fatal(err)
		}
		entry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime:     ids.StampOf(clk.WallNow().Time()),
			CatalogVersion: 1,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: keyspace.NameKey(catalog.NoNamespace, catalog.PublicName), Value: pubName},
				logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, "s"), Value: streamName},
				logentry.TablePut{Key: catalog.DescriptorKey(streamID), Value: streamWithCons},
				logentry.TablePut{Key: catalog.DescriptorKey(consumerID), Value: consDesc},
				logentry.TablePut{Key: consumerkey.ConsumerShardMetaKey(consumerID), Value: metaRaw},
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

		leader := &stubLeader{errs: []error{dberr.New(reasons.DiskFull, "mid-flight disk full")}}
		r := New(Config{
			DataShards: []Shard{{
				ID:                 ids.ShardID("global"),
				IsGlobal:           true,
				Machine:            m,
				CommittedLSN:       func() logentry.LSN { return 1 },
				CatalogVersion:     func() logentry.LSN { return 1 },
				Leading:            func() (shardcommit.Leader, error) { return leader, nil },
				ConsumerState:      nil,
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
		ran, err := r.RunConsumers(t.Context(), sh, v, 0, 0, &pass)
		if err != nil || !ran {
			t.Fatalf("RunConsumers(backfill DISK_FULL) = (%v, %v), want (true, nil)", ran, err)
		}
		if len(leader.policies) != 1 || leader.policies[0] != commitrequest.DiskFullRejectClient {
			t.Fatalf("ConsumerBackfill policies = %v, want [reject_client]", leader.policies)
		}
		// Calling again in the same pass must not hot-spin on the finished backfill work item.
		ran, err = r.RunConsumers(t.Context(), sh, v, 0, 0, &pass)
		if err != nil || ran || leader.commits != 1 {
			t.Fatalf("second RunConsumers in same pass = (%v, %v) commits=%d, want (false, nil) commits=1", ran, err, leader.commits)
		}

		// ConsumerExpire uses DiskFullAllowInternal and must NOT swallow DISK_FULL.
		leaderExp := &stubLeader{errs: []error{dberr.New(reasons.DiskFull, "unexpected disk full")}}
		rExp := New(Config{
			DataShards: []Shard{{
				ID:                 ids.ShardID("global"),
				IsGlobal:           true,
				Machine:            m,
				CommittedLSN:       func() logentry.LSN { return 1 },
				CatalogVersion:     func() logentry.LSN { return 1 },
				Leading:            func() (shardcommit.Leader, error) { return leaderExp, nil },
				ConsumerState:      nil,
				WaitCatalogApplied: func(context.Context) error { return nil },
			}},
			CatchUpCatalog:  func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:        func() bool { return false },
			OnScheduleFired: nil,
		})
		var passExp streamupkeep.Pass
		err = rExp.consumerOp(t.Context(), ids.ShardID("global"), commitrequest.ConsumerExpire{Stream: streamID, Consumer: consumerID}, streamupkeep.Work{Kind: streamupkeep.ConsumerExpireWork, ID: consumerID}, &passExp, commitrequest.DiskFullAllowInternal)
		if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.DiskFull {
			t.Fatalf("ConsumerExpire on DISK_FULL = %v, want DISK_FULL error", err)
		}
		if len(leaderExp.policies) != 1 || leaderExp.policies[0] != commitrequest.DiskFullAllowInternal {
			t.Fatalf("ConsumerExpire policies = %v, want [allow_internal]", leaderExp.policies)
		}
	})
}

func TestFireScheduleReportsStatsCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		commitTime := clk.WallNow().Time().Round(time.Microsecond)
		leader := &stubLeader{answers: []commitrequest.Answer{{
			Kind:       commitrequest.Committed,
			LSN:        7,
			CommitTime: commitTime,
			Emits:      []commitrequest.AssignedEmit{{}, {}},
		}}}
		type firedCall struct {
			shardID    ids.ShardID
			origin     logentry.LSN
			commitTime time.Time
			count      uint64
		}
		var calls []firedCall
		r := New(Config{
			DataShards: []Shard{{
				ID:                 ids.ShardID("global"),
				IsGlobal:           true,
				Machine:            m,
				CommittedLSN:       func() logentry.LSN { return 0 },
				CatalogVersion:     func() logentry.LSN { return 0 },
				Leading:            func() (shardcommit.Leader, error) { return leader, nil },
				ConsumerState:      nil,
				WaitCatalogApplied: func(context.Context) error { return nil },
			}},
			CatchUpCatalog: func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady: func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:       nil,
			OnScheduleFired: func(shardID ids.ShardID, origin logentry.LSN, ct time.Time, count uint64) {
				calls = append(calls, firedCall{shardID: shardID, origin: origin, commitTime: ct, count: count})
			},
		})
		var pass streamupkeep.Pass
		pass.Begin()
		if err := r.fireSchedule(t.Context(), ids.ShardID("global"), ids.ObjectID(42), streamupkeep.Work{Kind: streamupkeep.ScheduleFireWork, ID: 42}, &pass); err != nil {
			t.Fatal(err)
		}
		if len(calls) != 1 || calls[0].shardID != ids.ShardID("global") || calls[0].origin != 7 || !calls[0].commitTime.Equal(commitTime) || calls[0].count != 2 {
			t.Fatalf("OnScheduleFired calls = %+v, want single (global, 7, %v, 2)", calls, commitTime)
		}
	})
}

func TestWithDeliveryCompletedDefaultsAndZero(t *testing.T) {
	c, err := adjudicatorConsumer(&catalog.Consumer{
		ID: 1, Stream: 2, Start: catalog.StartLatest{},
		DeliveryPolicy: catalog.DeliveryPolicy{AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if c.CompletedMaxAgeMicros != catalog.ConsumerCompletedMaxAgeDefaultMicros || c.CompletedMaxSizeBytes != catalog.CompletedMaxSizeDefaultBytes {
		t.Errorf("default consumer completed = (%d, %d), want (%d, %d)", c.CompletedMaxAgeMicros, c.CompletedMaxSizeBytes, catalog.ConsumerCompletedMaxAgeDefaultMicros, catalog.CompletedMaxSizeDefaultBytes)
	}
	if _, err := adjudicatorConsumer(&catalog.Consumer{
		ID: 2, Stream: 2, Start: catalog.StartTime{At: 100},
		DeliveryPolicy: catalog.DeliveryPolicy{AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1},
	}); err == nil {
		t.Fatal("adjudicatorConsumer should fail when StartTime decision is pending")
	}
	s, err := adjudicatorSchedule(&catalog.Schedule{
		ID: 3, Cron: "* * * * *", TimeZone: "UTC", MaxSizeBytes: 1 << 20, Anchor: catalog.StampAt(1),
		DeliveryPolicy: catalog.DeliveryPolicy{AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1},
	}, dberr.Ident{})
	if err != nil {
		t.Fatal(err)
	}
	if s.CompletedMaxAgeMicros != catalog.ScheduleCompletedMaxAgeDefaultMicros || s.CompletedMaxSizeBytes != catalog.CompletedMaxSizeDefaultBytes {
		t.Errorf("default schedule completed = (%d, %d), want (%d, %d)", s.CompletedMaxAgeMicros, s.CompletedMaxSizeBytes, catalog.ScheduleCompletedMaxAgeDefaultMicros, catalog.CompletedMaxSizeDefaultBytes)
	}
	s0, err := adjudicatorSchedule(&catalog.Schedule{
		ID: 4, Cron: "* * * * *", TimeZone: "UTC", MaxSizeBytes: 1 << 20, Anchor: catalog.StampAt(1),
		DeliveryPolicy: catalog.DeliveryPolicy{
			AckWait: 1_000_000, MaxDeliver: 1, MaxDefer: 1,
			CompletedMaxAge: opt.Some[ids.DurationMicros](0), CompletedMaxSize: opt.Some[uint64](catalog.CompletedMaxSizeMinBytes),
		},
	}, dberr.Ident{})
	if err != nil {
		t.Fatal(err)
	}
	if s0.CompletedMaxAgeMicros != 0 || s0.CompletedMaxSizeBytes != catalog.CompletedMaxSizeMinBytes {
		t.Errorf("explicit zero schedule completed = (%d, %d), want (0, %d)", s0.CompletedMaxAgeMicros, s0.CompletedMaxSizeBytes, catalog.CompletedMaxSizeMinBytes)
	}
}

func TestCompletedDueTriggersAgeZeroAndSize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		const id ids.ObjectID = 9
		raw, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{
			Count: 3, SizeBytes: 2 << 20, OldestCompletedAt: opt.Some[ids.EpochMicros](100),
		})
		if err != nil {
			t.Fatal(err)
		}
		entry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime:     ids.StampOf(clk.WallNow().Time()),
			CatalogVersion: 1,
			Mutations:      []logentry.Mutation{logentry.TablePut{Key: consumerkey.CompletedShardCountsKey(id), Value: raw}},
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

		// Future age, within size: not due, returns oldest + maxAge.
		c, err := adjudicatorConsumer(&catalog.Consumer{ID: id, Stream: 8, Start: catalog.StartLatest{}, DeliveryPolicy: catalog.DeliveryPolicy{
			CompletedMaxAge: opt.Some[ids.DurationMicros](500), CompletedMaxSize: opt.Some[uint64](4 << 20),
		}})
		if err != nil {
			t.Fatal(err)
		}
		at, due, err := completedDue(v, c, 200)
		if err != nil || due || at != opt.Some[ids.EpochMicros](600) {
			t.Fatalf("future age: (%v, %v, %v), want (Some(600), false, nil)", at, due, err)
		}
		// Age reached: due.
		at, due, err = completedDue(v, c, 600)
		if err != nil || !due || at != opt.Some[ids.EpochMicros](600) {
			t.Fatalf("reached age: (%v, %v, %v), want (Some(600), true, nil)", at, due, err)
		}
		// Size exceeded even when age is in the future: due.
		c.CompletedMaxSizeBytes = 1 << 20
		at, due, err = completedDue(v, c, 200)
		if err != nil || !due || at != opt.Some[ids.EpochMicros](600) {
			t.Fatalf("size exceeded: (%v, %v, %v), want (Some(600), true, nil)", at, due, err)
		}
		// completed_max_age == 0 with Count > 0: due immediately for drain.
		c.CompletedMaxAgeMicros, c.CompletedMaxSizeBytes = 0, 4<<20
		at, due, err = completedDue(v, c, 0)
		if err != nil || !due || at.IsSome() {
			t.Fatalf("age zero: (%v, %v, %v), want (None, true, nil)", at, due, err)
		}
	})
}

func TestBuildConsumerSetSinglePassEquivalenceAndSharedCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		const (
			appNSID         ids.ObjectID = 2
			streamID        ids.ObjectID = 10
			consumerID      ids.ObjectID = 11
			queueID         ids.ObjectID = 12
			schedHighID     ids.ObjectID = 14
			schedLowID      ids.ObjectID = 13
			tenantTypeID    ids.ObjectID = 20
			nonTenantTypeID ids.ObjectID = 21
		)
		putName := func(ns ids.ObjectID, name string, id ids.ObjectID, kind catalog.ObjectKind) logentry.TablePut {
			raw, err := catalog.EncodeNameTarget(catalog.NameTarget{ID: id, Kind: kind})
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{Key: keyspace.NameKey(ns, name), Value: raw}
		}
		putDesc := func(id ids.ObjectID, desc catalog.Descriptor) logentry.TablePut {
			raw, err := catalog.EncodeDescriptor(desc)
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{Key: catalog.DescriptorKey(id), Value: raw}
		}
		policy := catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}
		tenLimits := catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)}
		st := catalog.NewStream(streamID)
		st.Consumers = []catalog.AttachedConsumer{{ID: consumerID, Namespace: catalog.PublicID, Schema: catalog.PublicName, Name: "c"}}
		cons := &catalog.Consumer{ID: consumerID, Stream: streamID, StreamSchema: catalog.PublicName, StreamName: "s", Start: catalog.StartLatest{}, DeliveryPolicy: policy, TenantDeliveryLimits: tenLimits}
		q := &catalog.Queue{ID: queueID, MaxSize: opt.Some[uint64](catalog.StreamMaxSizeMinBytes), DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](4), AckWait: 30_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}}
		schedPolicy := catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 30_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}
		schA := &catalog.Schedule{ID: schedHighID, Cron: "* * * * *", TimeZone: "UTC", MaxSizeBytes: 1 << 20, Anchor: catalog.StampAt(1), DeliveryPolicy: schedPolicy}
		schZ := &catalog.Schedule{ID: schedLowID, Cron: "* * * * *", TimeZone: "UTC", MaxSizeBytes: 1 << 20, Anchor: catalog.StampAt(1), DeliveryPolicy: schedPolicy}
		encodeTypeDesc := func(isTenant bool) []byte {
			var inner []byte
			if isTenant {
				inner = protowire.AppendVarint(protowire.AppendTag(nil, 3, protowire.VarintType), 1)
			}
			return protowire.AppendBytes(protowire.AppendTag(nil, 5, protowire.BytesType), inner)
		}
		ctrlRaw, err := catalog.EncodeControlState(catalog.ControlState{OutboxPaused: true})
		if err != nil {
			t.Fatal(err)
		}
		entry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime:     ids.StampOf(clk.WallNow().Time()),
			CatalogVersion: 1,
			Mutations: []logentry.Mutation{
				putName(catalog.NoNamespace, catalog.PublicName, catalog.PublicID, catalog.KindNamespace),
				putName(catalog.NoNamespace, "app", appNSID, catalog.KindNamespace),
				putName(appNSID, "org", tenantTypeID, catalog.KindType),
				logentry.TablePut{Key: catalog.DescriptorKey(tenantTypeID), Value: encodeTypeDesc(true)},
				putName(catalog.PublicID, "plain", nonTenantTypeID, catalog.KindType),
				logentry.TablePut{Key: catalog.DescriptorKey(nonTenantTypeID), Value: encodeTypeDesc(false)},
				putName(catalog.PublicID, "s", streamID, catalog.KindStream),
				putDesc(streamID, st),
				putDesc(consumerID, cons),
				putName(catalog.PublicID, "q", queueID, catalog.KindQueue),
				putDesc(queueID, q),
				// Name order ("a_sc" < "z_sc") opposes ID order (14 > 13).
				putName(catalog.PublicID, "a_sc", schedHighID, catalog.KindSchedule),
				putDesc(schedHighID, schA),
				putName(catalog.PublicID, "z_sc", schedLowID, catalog.KindSchedule),
				putDesc(schedLowID, schZ),
				logentry.TablePut{Key: keyspace.ControlStateKey(), Value: ctrlRaw},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		mg := openTestMachine(t, clk, ex)
		m1 := openTestMachine(t, clk, ex)
		m2 := openTestMachine(t, clk, ex)
		for _, m := range []*statemachine.Machine{mg, m1, m2} {
			if err := m.Apply(1, entry); err != nil {
				t.Fatal(err)
			}
		}
		var sh2Waits atomic.Int32
		r := New(Config{
			DataShards: []Shard{
				{ID: "global", IsGlobal: true, Machine: mg, CommittedLSN: func() logentry.LSN { return 1 }, CatalogVersion: func() logentry.LSN { return 1 }, Leading: nil, ConsumerState: nil, WaitCatalogApplied: func(context.Context) error { return nil }},
				{ID: "shard_1", IsGlobal: false, Machine: m1, CommittedLSN: func() logentry.LSN { return 1 }, CatalogVersion: func() logentry.LSN { return 1 }, Leading: nil, ConsumerState: nil, WaitCatalogApplied: func(context.Context) error { return nil }},
				{ID: "shard_2", IsGlobal: false, Machine: m2, CommittedLSN: func() logentry.LSN { return 1 }, CatalogVersion: func() logentry.LSN { return 1 }, Leading: nil, ConsumerState: nil, WaitCatalogApplied: func(context.Context) error { sh2Waits.Add(1); return nil }},
			},
			CatchUpCatalog:  func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:        nil,
			OnScheduleFired: nil,
		})
		v1, err := m1.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v1.Close() }()
		v2, err := m2.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v2.Close() }()
		vg, err := mg.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = vg.Close() }()

		set1, err := r.SetAt("shard_1", v1)
		if err != nil {
			t.Fatal(err)
		}
		set2, err := r.SetAt("shard_2", v2)
		if err != nil {
			t.Fatal(err)
		}
		if set1 != set2 {
			t.Fatal("tenant shards did not share immutable ConsumerSet at catalog version 1")
		}
		if !set1.OutboxPaused() || set1.BackgroundPaused() {
			t.Fatalf("control state = (outbox=%v bg=%v), want (true, false)", set1.OutboxPaused(), set1.BackgroundPaused())
		}
		if ids, ok := set1.Stream(streamID); !ok || len(ids) != 1 || ids[0] != consumerID {
			t.Fatalf("stream consumers = (%v, %v), want ([%d], true)", ids, ok, consumerID)
		}
		if _, ok := set1.Consumer(queueID); !ok {
			t.Fatal("queue missing from ConsumerSet")
		}
		if name, ok := set1.TenantTypeName(ids.TenantTypeID(tenantTypeID)); !ok || name != "app.org" {
			t.Fatalf("TenantTypeName(%d) = (%q, %v), want (\"app.org\", true)", tenantTypeID, name, ok)
		}
		if name, ok := set1.TenantTypeName(ids.TenantTypeID(nonTenantTypeID)); ok || name != "" {
			t.Fatalf("non-tenant TenantTypeName(%d) = (%q, %v), want (\"\", false)", nonTenantTypeID, name, ok)
		}
		if _, ok := set1.Consumer(schedLowID); ok {
			t.Fatal("schedule unexpectedly included in non-global ConsumerSet")
		}
		if _, ok := set1.Consumer(schedHighID); ok {
			t.Fatal("schedule unexpectedly included in non-global ConsumerSet")
		}
		setG, err := r.SetAt("global", vg)
		if err != nil {
			t.Fatal(err)
		}
		wantScheds := []ids.ObjectID{schedLowID, schedHighID}
		if _, ok := setG.Consumer(schedLowID); !ok || !slices.Equal(setG.schedules, wantScheds) {
			t.Fatalf("global ConsumerSet schedules = %v, want %v", setG.schedules, wantScheds)
		}
		// versionCache.get reports (set, true) on hit and (nil, false) on miss or version 0.
		cache := r.catalogs["shard_1"]
		if got, ok := cache.get(0); ok || got != nil {
			t.Fatalf("versionCache.get(0) = (%p, %v), want (nil, false)", got, ok)
		}
		if got, ok := cache.get(99); ok || got != nil {
			t.Fatalf("versionCache.get(99) = (%p, %v), want (nil, false)", got, ok)
		}
		if got, ok := cache.get(1); !ok || got != set1 {
			t.Fatalf("versionCache.get(1) = (%p, %v), want (%p, true)", got, ok, set1)
		}
		// Source on shard_2 for already-cached version 1 must return immediately without WaitCatalogApplied.
		srcSet, err := r.Source("shard_2")(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if srcSet != set1 {
			t.Fatal("Source(shard_2, 1) did not return shared cached ConsumerSet")
		}
		if got := sh2Waits.Load(); got != 0 {
			t.Fatalf("WaitCatalogApplied called %d times on cache hit, want 0", got)
		}
		// ResetShard clears the shared tenant cache, so Source waits and rebuilds.
		r.ResetShard("shard_1")
		if _, err := r.Source("shard_2")(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
		if got := sh2Waits.Load(); got != 1 {
			t.Fatalf("WaitCatalogApplied called %d times after ResetShard, want 1", got)
		}
	})
}

func TestBuildConsumerSetRejectsInvalidTenantTypeName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		const badTypeID ids.ObjectID = 30
		pubName, err := catalog.EncodeNameTarget(catalog.NameTarget{ID: catalog.PublicID, Kind: catalog.KindNamespace})
		if err != nil {
			t.Fatal(err)
		}
		badName, err := catalog.EncodeNameTarget(catalog.NameTarget{ID: badTypeID, Kind: catalog.KindType})
		if err != nil {
			t.Fatal(err)
		}
		inner := protowire.AppendVarint(protowire.AppendTag(nil, 3, protowire.VarintType), 1)
		badDesc := protowire.AppendBytes(protowire.AppendTag(nil, 5, protowire.BytesType), inner)
		entry, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime:     ids.StampOf(clk.WallNow().Time()),
			CatalogVersion: 1,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: keyspace.NameKey(catalog.NoNamespace, catalog.PublicName), Value: pubName},
				logentry.TablePut{Key: keyspace.NameKey(catalog.PublicID, "Bad"), Value: badName},
				logentry.TablePut{Key: catalog.DescriptorKey(badTypeID), Value: badDesc},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		m := openTestMachine(t, clk, ex)
		if err := m.Apply(1, entry); err != nil {
			t.Fatal(err)
		}
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = v.Close() }()
		_, err = buildConsumerSet(v, false)
		if err == nil || !strings.Contains(err.Error(), "type") {
			t.Fatalf("buildConsumerSet err = %v, want error identifying kind type", err)
		}
	})
}

func TestVersionCacheBoundsToFourAndEvictsOldest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m1 := openTestMachine(t, clk, ex)
		m2 := openTestMachine(t, clk, ex)
		applyVer := func(m *statemachine.Machine, ver logentry.LSN) {
			stamp := ids.StampOf(clk.WallNow().Time())
			if last, ok := m.LeaderTime().Get(); ok && stamp <= last {
				stamp = last.Next()
			}
			entry, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime:     stamp,
				CatalogVersion: ver,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(ver, entry); err != nil {
				t.Fatal(err)
			}
		}
		applyVer(m2, 1)
		var sh2Waits atomic.Int32
		r := New(Config{
			DataShards: []Shard{
				{ID: "shard_1", IsGlobal: false, Machine: m1, CommittedLSN: func() logentry.LSN { return 5 }, CatalogVersion: func() logentry.LSN { return 5 }, Leading: nil, ConsumerState: nil, WaitCatalogApplied: func(context.Context) error { return nil }},
				{ID: "shard_2", IsGlobal: false, Machine: m2, CommittedLSN: func() logentry.LSN { return 1 }, CatalogVersion: func() logentry.LSN { return 1 }, Leading: nil, ConsumerState: nil, WaitCatalogApplied: func(context.Context) error { sh2Waits.Add(1); return nil }},
			},
			CatchUpCatalog:  nil,
			ConsumersReady:  nil,
			DiskFull:        nil,
			OnScheduleFired: nil,
		})
		cached := make(map[logentry.LSN]*ConsumerSet, 5)
		for ver := logentry.LSN(1); ver <= 4; ver++ {
			applyVer(m1, ver)
			v, err := m1.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			set, err := r.SetAt("shard_1", v)
			_ = v.Close()
			if err != nil {
				t.Fatal(err)
			}
			cached[ver] = set
		}
		if got, err := r.Source("shard_2")(t.Context(), 1); err != nil || got != cached[1] || sh2Waits.Load() != 0 {
			t.Fatalf("Source(1) before eviction = (%p, %v, waits=%d), want (%p, nil, waits=0)", got, err, sh2Waits.Load(), cached[1])
		}
		// Inserting version 5 must evict the oldest entry (version 1) and retain 2..5.
		applyVer(m1, 5)
		v5, err := m1.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		set5, err := r.SetAt("shard_1", v5)
		_ = v5.Close()
		if err != nil {
			t.Fatal(err)
		}
		cached[5] = set5
		for ver := logentry.LSN(2); ver <= 5; ver++ {
			got, err := r.Source("shard_2")(t.Context(), ver)
			if err != nil || got != cached[ver] || sh2Waits.Load() != 0 {
				t.Fatalf("Source(%d) after eviction = (%p, %v, waits=%d), want (%p, nil, waits=0)", ver, got, err, sh2Waits.Load(), cached[ver])
			}
		}
		// Version 1 must miss the cache, wait, and rebuild a distinct ConsumerSet.
		rebuilt, err := r.Source("shard_2")(t.Context(), 1)
		if err != nil {
			t.Fatal(err)
		}
		if sh2Waits.Load() != 1 {
			t.Fatalf("WaitCatalogApplied calls for evicted version 1 = %d, want 1", sh2Waits.Load())
		}
		if rebuilt == cached[1] {
			t.Fatal("evicted version 1 returned the stale cached pointer")
		}
	})
}
