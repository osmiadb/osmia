package outbox

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

type wallJumpClock struct {
	*clock.Virtual
	offset atomic.Int64
}

func (c *wallJumpClock) WallNow() clock.Wall {
	return c.Virtual.WallNow().Add(time.Duration(c.offset.Load()))
}

func TestUpkeepRechecksWithinOneMinuteOnWallClockJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		clk := &wallJumpClock{Virtual: v}
		// Start 30 minutes before the next hour boundary so the un-capped wait is 30m.
		base := time.Date(2030, 5, 1, 10, 30, 0, 0, time.UTC)
		clk.offset.Store(int64(base.Sub(v.WallNow().Time())))
		hour, ok := outboxkey.OutboxHour(ids.StampOf(clk.WallNow().Time()))
		if !ok {
			t.Fatal("failed to compute outbox hour")
		}
		kv := newFakeKV()
		kv.put(outboxkey.OutboxHourRefKey(hour), outboxkey.EncodeOutboxCount(1))
		leader := &fakeLeader{time: clk.WallNow().Time()}
		sh := &fakeShard{id: "shard_1", kv: kv, leader: leader}

		var sweeps atomic.Int64
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		e := New(Config{
			Transport: &fakeTransport{
				deliverFn: func(context.Context, Send) (Receipt, error) { return Receipt{}, nil },
				retireFn:  func(context.Context, keyspace.Tenant, [][16]byte, opt.Val[ids.Stamp]) error { return nil },
				shardFn:   func(keyspace.Tenant) (ids.ShardID, error) { return sh.id, nil },
			},
			Committer: &fakeCommitter{
				outboxFn: func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
					if _, isSweep := op.(commitrequest.OutboxSweep); isSweep {
						sweeps.Add(1)
					}
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				},
				dropFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, CommitPolicy) (commitrequest.Answer, error) {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				},
			},
			Placement: &fakePlacement{
				m:     shardmap.Map{Epoch: 1},
				mapFn: func(shardmap.Map, keyspace.Tenant) (ids.ShardID, error) { return sh.id, nil },
			},
			Shards:        []Shard{sh},
			Executor:      ex,
			Clock:         clk,
			StopOnFailure: func(err error) { t.Errorf("unexpected outbox failure: %v", err) },
		})
		e.Register()
		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Error(err)
			}
		})

		// First sweep completes for the current hour and schedules the next wait.
		e.WakeUpkeep()
		ex.RunUntilQuiet()
		if got := sweeps.Load(); got != 1 {
			t.Fatalf("initial sweeps = %d, want 1", got)
		}

		// Jump W forward 3h (past the next hour boundary). Upkeep must re-check within 1m.
		newNow := base.Add(3 * time.Hour)
		clk.offset.Store(int64(newNow.Sub(v.WallNow().Time())))
		leader.mu.Lock()
		leader.time = newNow
		leader.mu.Unlock()

		if _, err := v.Advance(time.Minute); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := sweeps.Load(); got != 2 {
			t.Fatalf("sweeps 1m after +3h wall jump = %d, want 2", got)
		}
	})
}

func TestRetryBackoffIgnoresBackwardWallJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		clk := &wallJumpClock{Virtual: v}
		now := clk.WallNow().Time()
		kv := newFakeKV()
		g := outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: keyspace.NoTenant(), Target: 1}
		pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1}
		putFakeEvent(t, kv, g, pos, now, [16]byte{1})
		sh := &fakeShard{id: "shard_1", kv: kv, leader: &fakeLeader{time: now}}

		var tries atomic.Int64
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		e := New(Config{
			Transport: &fakeTransport{
				deliverFn: func(context.Context, Send) (Receipt, error) {
					tries.Add(1)
					return Receipt{}, dberr.New(reasons.LeaderUnavailable, "unavailable")
				},
				retireFn: func(context.Context, keyspace.Tenant, [][16]byte, opt.Val[ids.Stamp]) error { return nil },
				shardFn:  func(keyspace.Tenant) (ids.ShardID, error) { return sh.id, nil },
			},
			Committer: &fakeCommitter{
				outboxFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				},
				dropFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, CommitPolicy) (commitrequest.Answer, error) {
					return commitrequest.Answer{Kind: commitrequest.Committed}, nil
				},
			},
			Placement: &fakePlacement{
				m:     shardmap.Map{Epoch: 1},
				mapFn: func(shardmap.Map, keyspace.Tenant) (ids.ShardID, error) { return sh.id, nil },
			},
			Shards:        []Shard{sh},
			Executor:      ex,
			Clock:         clk,
			StopOnFailure: func(err error) { t.Errorf("unexpected outbox failure: %v", err) },
		})
		e.Register()
		t.Cleanup(func() {
			if err := e.Close(); err != nil {
				t.Error(err)
			}
		})

		e.WakeEmit(sh.id)
		ex.RunUntilQuiet()
		if got := tries.Load(); got != 1 {
			t.Fatalf("initial delivery tries = %d, want 1", got)
		}
		clk.offset.Store(-int64(time.Hour))
		if _, err := v.Advance(RetryMin); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := tries.Load(); got != 2 {
			t.Fatalf("delivery tries after RetryMin with -1h wall jump = %d, want 2", got)
		}
		if _, err := v.Advance(2 * RetryMin); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		if got := tries.Load(); got != 3 {
			t.Fatalf("delivery tries after second backoff with -1h wall jump = %d, want 3", got)
		}
	})
}

func newHourRefEngine(t *testing.T, base time.Time, onSweep func() error) (*Engine, *background.Executor, *clock.Virtual, *fakeLeader) {
	t.Helper()
	v := clock.NewVirtual(clock.Real{})
	v.Freeze()
	clk := &wallJumpClock{Virtual: v}
	clk.offset.Store(int64(base.Sub(v.WallNow().Time())))
	hour, ok := outboxkey.OutboxHour(ids.StampOf(clk.WallNow().Time()))
	if !ok {
		t.Fatal("failed to compute outbox hour")
	}
	kv := newFakeKV()
	kv.put(outboxkey.OutboxHourRefKey(hour), outboxkey.EncodeOutboxCount(1))
	leader := &fakeLeader{time: clk.WallNow().Time()}
	sh := &fakeShard{id: "shard_1", kv: kv, leader: leader}

	ex := background.New(background.Options{Clock: clk, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	e := New(Config{
		Transport: &fakeTransport{
			deliverFn: func(context.Context, Send) (Receipt, error) { return Receipt{}, nil },
			retireFn:  func(context.Context, keyspace.Tenant, [][16]byte, opt.Val[ids.Stamp]) error { return nil },
			shardFn:   func(keyspace.Tenant) (ids.ShardID, error) { return sh.id, nil },
		},
		Committer: &fakeCommitter{
			outboxFn: func(_ context.Context, _ ids.ShardID, op commitrequest.StreamOp, _ opt.Val[ids.Stamp]) (commitrequest.Answer, error) {
				if _, isSweep := op.(commitrequest.OutboxSweep); isSweep {
					if err := onSweep(); err != nil {
						return commitrequest.Answer{}, err
					}
				}
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
			dropFn: func(context.Context, ids.ShardID, commitrequest.StreamOp, CommitPolicy) (commitrequest.Answer, error) {
				return commitrequest.Answer{Kind: commitrequest.Committed}, nil
			},
		},
		Placement: &fakePlacement{
			m:     shardmap.Map{Epoch: 1},
			mapFn: func(shardmap.Map, keyspace.Tenant) (ids.ShardID, error) { return sh.id, nil },
		},
		Shards:        []Shard{sh},
		Executor:      ex,
		Clock:         clk,
		StopOnFailure: func(err error) { t.Errorf("unexpected outbox failure: %v", err) },
	})
	e.Register()
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	return e, ex, v, leader
}

func TestUpkeepSweepsAtExactHourBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rem = 10 * time.Second
		nextHour := time.Date(2030, 5, 1, 11, 0, 0, 0, time.UTC)
		base := nextHour.Add(-rem)
		var sweeps atomic.Int64
		e, ex, v, leader := newHourRefEngine(t, base, func() error {
			sweeps.Add(1)
			return nil
		})
		e.WakeUpkeep()
		ex.RunUntilQuiet()
		if got := sweeps.Load(); got != 1 {
			t.Fatalf("initial sweeps = %d, want 1", got)
		}

		if _, err := v.Advance(rem - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		leader.mu.Lock()
		leader.time = nextHour.Add(-time.Nanosecond)
		leader.mu.Unlock()
		ex.RunUntilQuiet()
		if got := sweeps.Load(); got != 1 {
			t.Fatalf("sweeps at 1ns before hour boundary = %d, want 1", got)
		}

		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		leader.mu.Lock()
		leader.time = nextHour
		leader.mu.Unlock()
		ex.RunUntilQuiet()
		if got := sweeps.Load(); got != 2 {
			t.Fatalf("sweeps at hour boundary = %d, want 2", got)
		}
	})
}

func TestUpkeepRetryCapsWaitAtHourBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const rem = RetryMax / 2
		nextHour := time.Date(2030, 5, 1, 11, 0, 0, 0, time.UTC)
		base := nextHour.Add(-rem)
		var sweeps atomic.Int64
		e, ex, v, leader := newHourRefEngine(t, base, func() error {
			sweeps.Add(1)
			return dberr.New(reasons.LeaderUnavailable, "unavailable")
		})
		e.WakeUpkeep()
		ex.RunUntilQuiet()
		if got := sweeps.Load(); got != 1 {
			t.Fatalf("initial failed sweeps = %d, want 1", got)
		}

		if _, err := v.Advance(rem - time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		leader.mu.Lock()
		leader.time = nextHour.Add(-time.Nanosecond)
		leader.mu.Unlock()
		ex.RunUntilQuiet()
		if got := sweeps.Load(); got != 1 {
			t.Fatalf("sweeps at 1ns before hour boundary during retry = %d, want 1", got)
		}

		if _, err := v.Advance(time.Nanosecond); err != nil {
			t.Fatal(err)
		}
		leader.mu.Lock()
		leader.time = nextHour
		leader.mu.Unlock()
		ex.RunUntilQuiet()
		if got := sweeps.Load(); got != 2 {
			t.Fatalf("sweeps at hour boundary during retry = %d, want 2", got)
		}
	})
}
