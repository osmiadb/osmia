package streamupkeep

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

type stubLeader struct {
	answers  []commitrequest.Answer
	commits  int
	released []logentry.Ticket
}

func (s *stubLeader) Commit(_ context.Context, _ commitrequest.Request) (commitrequest.Answer, error) {
	i := s.commits
	s.commits++
	if i < len(s.answers) {
		return s.answers[i], nil
	}
	return commitrequest.Answer{Kind: commitrequest.Committed}, nil
}

func (s *stubLeader) Release(t logentry.Ticket) {
	s.released = append(s.released, t)
}

func (s *stubLeader) LeaderTime() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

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

func newTestRunner(t *testing.T, clk clock.Clock, ex *background.Executor, m *statemachine.Machine, leader *stubLeader) (*Runner, Shard) {
	t.Helper()
	sh := Shard{
		ID:           ids.ShardID("global"),
		IsGlobal:     true,
		Machine:      m,
		CommittedLSN: func() logentry.LSN { return 0 },
		Leading:      func() (shardcommit.Leader, error) { return leader, nil },
		LeaderTime:   func() (time.Time, error) { return leader.LeaderTime(), nil },
		HasLeader:    func() bool { return true },
		WaitApplied:  func(context.Context) error { return nil },
	}
	r := New(Config{
		Clock:         clk,
		Executor:      ex,
		DataShards:    []Shard{sh},
		StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
		WakeRoom:      func(outbox.Room) {},
		WakeUpkeep:    func() {},
		WakeEmit:      func(ids.ShardID) {},
		SyncSchedules: func(context.Context) error { return nil },
		SyncDrops:     func(context.Context, ids.ShardID) error { return nil },
		Checkpoint:    func() error { return nil },
		UptimeWake:    func(d time.Duration) time.Time { return clk.Now().Add(max(0, d)) },
		RunConsumers: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
			return false, nil
		},
		RunSchedules: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
			return false, nil
		},
		DiskFull: nil,
	})
	return r, sh
}

func TestTransitionIsSingleShotOnAbortedAndBuildAgain(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind commitrequest.Kind
	}{
		{"aborted", commitrequest.Aborted},
		{"build_again", commitrequest.BuildAgain},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
					{Kind: tc.kind},
					{Kind: commitrequest.Committed, LSN: 1, Ticket: logentry.NewTicket(1, 1)},
				}}
				r, sh := newTestRunner(t, clk, ex, m, leader)
				r.transitions.done = map[Work]bool{}
				w := Work{Kind: PromoteWork, ID: ids.ObjectID(42)}
				err := r.transition(t.Context(), sh, 1, commitrequest.StreamPromote{Stream: 42}, w)
				if err != nil {
					t.Fatalf("Transition(%s) err = %v, want nil", tc.name, err)
				}
				if leader.commits != 1 {
					t.Fatalf("Transition(%s) performed %d commits, want 1", tc.name, leader.commits)
				}
				if !r.transitions.Finished(w) {
					t.Fatalf("Transition(%s) did not finish work %+v", tc.name, w)
				}
				if len(leader.released) != 0 {
					t.Fatalf("Transition(%s) released %v, want none", tc.name, leader.released)
				}
			})
		})
	}

	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		leaderZero := &stubLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.Committed, LSN: 0, NextDue: opt.Some[ids.EpochMicros](100)},
		}}
		r, sh := newTestRunner(t, clk, ex, m, leaderZero)
		r.transitions.done = map[Work]bool{}
		wZero := Work{Kind: PromoteWork, ID: ids.ObjectID(43)}
		sh.Leading = func() (shardcommit.Leader, error) { return leaderZero, nil }
		if err := r.transition(t.Context(), sh, 1, commitrequest.StreamPromote{Stream: 43}, wZero); err != nil {
			t.Fatalf("Transition zero LSN err = %v", err)
		}
		if !r.transitions.Finished(wZero) || len(leaderZero.released) != 0 {
			t.Errorf("zero LSN: finished=%v released=%v, want true and []", r.transitions.Finished(wZero), leaderZero.released)
		}

		r.transitions.done = map[Work]bool{}
		wLive := Work{Kind: PromoteWork, ID: ids.ObjectID(44)}
		ticket := logentry.NewTicket(2, 9)
		leaderLive := &stubLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.Committed, LSN: 9, Ticket: ticket},
		}}
		sh.Leading = func() (shardcommit.Leader, error) { return leaderLive, nil }
		if err := r.transition(t.Context(), sh, 1, commitrequest.StreamPromote{Stream: 44}, wLive); err != nil {
			t.Fatalf("Transition committed err = %v", err)
		}
		if r.transitions.Finished(wLive) {
			t.Errorf("committed transition finished work %+v prematurely", wLive)
		}
		if len(leaderLive.released) != 1 || leaderLive.released[0] != ticket {
			t.Errorf("released = %v, want [%+v]", leaderLive.released, ticket)
		}
	})
}

func TestRetireIsSingleShotAndMarksRetry(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind commitrequest.Kind
	}{
		{"aborted", commitrequest.Aborted},
		{"build_again", commitrequest.BuildAgain},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
				leader := &stubLeader{answers: []commitrequest.Answer{
					{Kind: tc.kind},
					{Kind: commitrequest.Committed, LSN: 2, Ticket: logentry.NewTicket(1, 2)},
				}}
				r, sh := newTestRunner(t, clk, ex, m, leader)
				r.retirement.done = map[Work]bool{}
				r.retirement.retry = false
				w := Work{Kind: RetireWork, ID: ids.ObjectID(77)}
				del := logentry.StreamDelete{Stream: 77, Ranges: []logentry.StreamPosRange{{Start: 0, End: 5}}}
				if err := r.retire(t.Context(), sh, v, del, w); err != nil {
					t.Fatalf("Retire(%s) err = %v, want nil", tc.name, err)
				}
				if leader.commits != 1 {
					t.Fatalf("Retire(%s) performed %d commits, want 1", tc.name, leader.commits)
				}
				if !r.retirement.Finished(w) || !r.retirement.retry || len(leader.released) != 0 {
					t.Fatalf("Retire(%s): finished=%v retry=%v released=%v", tc.name, r.retirement.Finished(w), r.retirement.retry, leader.released)
				}
			})
		})
	}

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
		ticket := logentry.NewTicket(3, 12)
		leader := &stubLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.Committed, LSN: 12, Ticket: ticket},
		}}
		r, sh := newTestRunner(t, clk, ex, m, leader)
		r.retirement.done = map[Work]bool{}
		r.retirement.retry = false
		w := Work{Kind: RetireWork, ID: ids.ObjectID(78)}
		del := logentry.StreamDelete{Stream: 78, Ranges: []logentry.StreamPosRange{{Start: 0, End: 3}}}
		if err := r.retire(t.Context(), sh, v, del, w); err != nil {
			t.Fatalf("Retire committed err = %v", err)
		}
		if !r.retirement.Finished(w) || r.retirement.retry {
			t.Errorf("committed Retire: finished=%v retry=%v, want true, false", r.retirement.Finished(w), r.retirement.retry)
		}
		if len(leader.released) != 1 || leader.released[0] != ticket {
			t.Errorf("released = %v, want [%+v]", leader.released, ticket)
		}
	})
}

// TestWakeForCommitMoreWorkSurvivesMidPassWake forces WakeForCommit(More:true)
// to run while a transition pass is already executing inside RunConsumers and
// asserts a second pass runs immediately without advancing the clock.
func TestWakeForCommitMoreWorkSurvivesMidPassWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		leader := &stubLeader{}
		sh := Shard{
			ID:           ids.ShardID("global"),
			IsGlobal:     true,
			Machine:      m,
			CommittedLSN: func() logentry.LSN { return 0 },
			Leading:      func() (shardcommit.Leader, error) { return leader, nil },
			LeaderTime:   func() (time.Time, error) { return leader.LeaderTime(), nil },
			HasLeader:    func() bool { return true },
			WaitApplied:  func(context.Context) error { return nil },
		}
		var calls atomic.Int32
		entered, release := make(chan struct{}), make(chan struct{})
		r := New(Config{
			Clock:         clk,
			Executor:      ex,
			DataShards:    []Shard{sh},
			StopOnFailure: func(err error) { t.Errorf("unexpected stop: %v", err) },
			WakeRoom:      func(outbox.Room) {},
			WakeUpkeep:    func() {},
			WakeEmit:      func(ids.ShardID) {},
			SyncSchedules: func(context.Context) error { return nil },
			SyncDrops:     func(context.Context, ids.ShardID) error { return nil },
			Checkpoint:    func() error { return nil },
			UptimeWake:    func(d time.Duration) time.Time { return clk.Now().Add(max(0, d)) },
			RunConsumers: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
				if calls.Add(1) == 1 {
					close(entered)
					<-release
				}
				return false, nil
			},
			RunSchedules: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
				return false, nil
			},
			DiskFull: nil,
		})
		r.Start()
		t.Cleanup(func() {
			if err := r.Close(); err != nil {
				t.Error(err)
			}
		})

		quiet := make(chan struct{})
		go func() {
			ex.RunUntilQuiet()
			close(quiet)
		}()
		<-entered
		r.WakeForCommit(sh.ID, commitrequest.Request{}, commitrequest.Answer{Kind: commitrequest.Committed, More: true}, nil)
		close(release)
		<-quiet
		if got := calls.Load(); got != 2 {
			t.Fatalf("RunConsumers ran %d times, want 2 (second pass after mid-pass More wake)", got)
		}
	})
}

// TestWakeForCommitConsumerSettleScopesRoomOnly verifies a Queue settlement
// calls WakeRoom without calling WakeUpkeep or WakeEmit.
func TestWakeForCommitConsumerSettleScopesRoomOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		ex := background.New(background.Options{Clock: clk, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		m := openTestMachine(t, clk, ex)
		var rooms []outbox.Room
		var upkeeps, emits int
		sh := Shard{
			ID:           ids.ShardID("global"),
			IsGlobal:     true,
			Machine:      m,
			CommittedLSN: func() logentry.LSN { return 0 },
			Leading:      func() (shardcommit.Leader, error) { return &stubLeader{}, nil },
			LeaderTime:   func() (time.Time, error) { return time.Time{}, nil },
			HasLeader:    func() bool { return true },
			WaitApplied:  func(context.Context) error { return nil },
		}
		r := New(Config{
			Clock:         clk,
			Executor:      ex,
			DataShards:    []Shard{sh},
			StopOnFailure: func(error) {},
			WakeRoom:      func(room outbox.Room) { rooms = append(rooms, room) },
			WakeUpkeep:    func() { upkeeps++ },
			WakeEmit:      func(ids.ShardID) { emits++ },
			SyncSchedules: func(context.Context) error { return nil },
			SyncDrops:     func(context.Context, ids.ShardID) error { return nil },
			Checkpoint:    func() error { return nil },
			UptimeWake:    func(d time.Duration) time.Time { return clk.Now().Add(max(0, d)) },
			RunConsumers: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
				return false, nil
			},
			RunSchedules: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
				return false, nil
			},
			DiskFull: nil,
		})
		queueSettle := commitrequest.ConsumerSettle{Stream: 10, Consumer: 10, Action: commitrequest.SettleAck}
		r.WakeForCommit(sh.ID, commitrequest.Request{StreamOps: []commitrequest.StreamOp{queueSettle}}, commitrequest.Answer{Kind: commitrequest.Committed}, nil)
		if len(rooms) != 1 || upkeeps != 0 || emits != 0 {
			t.Fatalf("queue settle woke rooms=%v upkeeps=%d emits=%d, want 1 room, 0 upkeeps, 0 emits", rooms, upkeeps, emits)
		}
		streamSettle := commitrequest.ConsumerSettle{Stream: 10, Consumer: 11, Action: commitrequest.SettleAck}
		r.WakeForCommit(sh.ID, commitrequest.Request{StreamOps: []commitrequest.StreamOp{streamSettle}}, commitrequest.Answer{Kind: commitrequest.Committed}, nil)
		if len(rooms) != 1 || upkeeps != 0 || emits != 0 {
			t.Fatalf("stream settle woke rooms=%v upkeeps=%d emits=%d, want unchanged", rooms, upkeeps, emits)
		}
	})
}

func TestStreamTimesNextExpiryWithOptVal(t *testing.T) {
	const maxAge = ids.DurationMicros(500)

	st := streamTimes{oldest: opt.Some(ids.EpochMicros(1000)), next: opt.Some(ids.EpochMicros(400))}
	if at, ok := st.nextExpiry(maxAge); !ok || at != 900 {
		t.Errorf("nextExpiry with oldest=1000, next=400, maxAge=500 = (%d, %t), want (900, true)", at, ok)
	}
	if at, ok := (streamTimes{oldest: opt.Some(ids.EpochMicros(1000))}).nextExpiry(maxAge); !ok || at != 1500 {
		t.Errorf("nextExpiry with oldest=1000 only = (%d, %t), want (1500, true)", at, ok)
	}
	if at, ok := (streamTimes{next: opt.Some(ids.EpochMicros(700))}).nextExpiry(maxAge); !ok || at != 1200 {
		t.Errorf("nextExpiry with next=700 only = (%d, %t), want (1200, true)", at, ok)
	}
	if at, ok := (streamTimes{}).nextExpiry(maxAge); ok || at != 0 {
		t.Errorf("nextExpiry with no timestamps = (%d, %t), want (0, false)", at, ok)
	}
	if at, ok := (streamTimes{oldest: opt.Some(ids.EpochMicros(1<<63 - 101))}).nextExpiry(maxAge); ok || at != 0 {
		t.Errorf("nextExpiry overflowing MaxInt64 = (%d, %t), want (0, false)", at, ok)
	}
}
