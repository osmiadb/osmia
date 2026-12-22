package consumerupkeep

import (
	"context"
	"errors"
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
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/node/internal/streamupkeep"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

type stubLeader struct {
	answers []commitrequest.Answer
	commits int
}

func (s *stubLeader) Commit(_ context.Context, _ commitrequest.Request) (commitrequest.Answer, error) {
	i := s.commits
	s.commits++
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
			CatchUpCatalog: func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady: func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:       nil,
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
			CatchUpCatalog: func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady: func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:       nil,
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
			DataShards:     nil,
			CatchUpCatalog: func(context.Context, ids.ShardID) error { return nil },
			ConsumersReady: func(ids.ShardID, []ids.ObjectID) {},
			DiskFull:       nil,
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
			LeaderTime:   func() (time.Time, error) { return clk.Now(), nil },
			HasLeader:    func() bool { return true },
			WaitApplied:  func(context.Context) error { return nil },
		}
		if _, err := r.RunConsumers(t.Context(), sh, v, 0, &streamupkeep.Pass{}); err == nil {
			t.Error("RunConsumers(meta) returned nil error, want error for unknown shard")
		}
		if _, err := r.RunSchedules(t.Context(), sh, v, 0, &streamupkeep.Pass{}); err == nil {
			t.Error("RunSchedules(meta) returned nil error, want error for unknown shard")
		}
	})
}
