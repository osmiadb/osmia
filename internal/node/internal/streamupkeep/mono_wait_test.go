package streamupkeep

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// wallShiftClock reads MonoNow from Real (synctest virtual time) and lets a
// test shift Now independently to simulate a wall-clock step backward.
type wallShiftClock struct {
	mu     sync.Mutex
	offset time.Duration
}

func (c *wallShiftClock) Now() time.Time {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return (clock.Real{}).Now().Add(off)
}

func (c *wallShiftClock) MonoNow() clock.Mono { return (clock.Real{}).MonoNow() }

func (c *wallShiftClock) shiftWall(d time.Duration) {
	c.mu.Lock()
	c.offset += d
	c.mu.Unlock()
}

func newFreeTransitionRunner(t *testing.T, clk clock.Clock, ex *background.Executor, runConsumers func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error)) (*Runner, Shard) {
	t.Helper()
	m := openTestMachine(t, clk, ex)
	leader := &stubLeader{}
	sh := Shard{
		ID:           ids.ShardID("global"),
		IsGlobal:     true,
		Machine:      m,
		CommittedLSN: func() logentry.LSN { return 0 },
		Leading:      func() (shardcommit.Leader, error) { return leader, nil },
		LeaderTime:   func() (time.Time, error) { return clk.Now(), nil },
		HasLeader:    func() bool { return true },
		WaitApplied:  func(context.Context) error { return nil },
	}
	r := New(Config{
		Clock:            clk,
		Executor:         ex,
		DataShards:       []Shard{sh},
		StopOnFailure:    func(err error) { t.Errorf("unexpected stop: %v", err) },
		DiskFull:         nil,
		WakeRoom:         func(outbox.Room) {},
		WakeUpkeep:       func() {},
		WakeEmit:         func(ids.ShardID) {},
		SyncSchedules:    func(context.Context) error { return nil },
		SyncControlState: func(context.Context, ids.ShardID) error { return nil },
		SyncDrops:        func(context.Context, ids.ShardID) error { return nil },
		Checkpoint:       func() error { return nil },
		UptimeWake:       func(d time.Duration) time.Time { return clk.Now().Add(max(0, d)) },
		RunConsumers:     runConsumers,
		RunSchedules: func(context.Context, Shard, *statemachine.View, ids.EpochMicros, *Pass) (bool, error) {
			return false, nil
		},
	})
	return r, sh
}

func waitElapsed(d time.Duration) {
	tm := clock.NewElapsedTimer(d)
	defer tm.Stop()
	<-tm.C()
}

func TestTransitionPassIgnoresWallStepBack(t *testing.T) {
	t.Run("mono_only", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := &wallShiftClock{}
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Error(err)
				}
			})
			var calls atomic.Int32
			r, sh := newFreeTransitionRunner(t, clk, ex, func(_ context.Context, _ Shard, _ *statemachine.View, _ ids.EpochMicros, p *Pass) (bool, error) {
				if calls.Add(1) == 1 {
					p.PendMono(clk.MonoNow().Add(10 * time.Second))
				}
				return false, nil
			})
			r.Start()
			t.Cleanup(func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			})
			synctest.Wait()
			if got := calls.Load(); got != 1 {
				t.Fatalf("initial calls = %d, want 1", got)
			}
			// W jumps back by 1 hour while the pass waits for the 10s monotonic end.
			clk.shiftWall(-time.Hour)
			waitElapsed(10 * time.Second)
			synctest.Wait()
			if got := calls.Load(); got < 2 {
				t.Fatalf("after 10s elapsed with W 1h behind, calls = %d, want >= 2 (shard %q)", got, sh.ID)
			}
		})
	})

	t.Run("date_only", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := &wallShiftClock{}
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Error(err)
				}
			})
			var calls atomic.Int32
			r, sh := newFreeTransitionRunner(t, clk, ex, func(_ context.Context, _ Shard, _ *statemachine.View, _ ids.EpochMicros, p *Pass) (bool, error) {
				if calls.Add(1) == 1 {
					p.Pend(ids.EpochMicrosOf(clk.Now().Add(10 * time.Second)))
				}
				return false, nil
			})
			r.Start()
			t.Cleanup(func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			})
			synctest.Wait()
			if got := calls.Load(); got != 1 {
				t.Fatalf("initial calls = %d, want 1", got)
			}
			// W jumps back by 1 hour while the pass waits for the 10s date deadline;
			// the pass must wake within sweepInterval (1m) and not stall for 1h.
			clk.shiftWall(-time.Hour)
			waitElapsed(sweepInterval)
			synctest.Wait()
			if got := calls.Load(); got < 2 {
				t.Fatalf("after sweepInterval with W 1h behind, calls = %d, want >= 2 (shard %q)", got, sh.ID)
			}
		})
	})

	t.Run("NoteTransition mono deadline wakes sleeping pass early", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := &wallShiftClock{}
			ex := background.New(background.Options{Clock: clk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Error(err)
				}
			})
			var calls atomic.Int32
			r, sh := newFreeTransitionRunner(t, clk, ex, func(_ context.Context, _ Shard, _ *statemachine.View, _ ids.EpochMicros, _ *Pass) (bool, error) {
				calls.Add(1)
				return false, nil
			})
			r.Start()
			t.Cleanup(func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			})
			synctest.Wait()
			if got := calls.Load(); got != 1 {
				t.Fatalf("initial calls = %d, want 1", got)
			}
			// Note a monotonic deadline 5s ahead (earlier than the 1m sweep).
			r.NoteTransition(sh.ID, commitrequest.NextDue{Mono: opt.Some(clk.MonoNow().Add(5 * time.Second))})
			waitElapsed(5 * time.Second)
			synctest.Wait()
			if got := calls.Load(); got < 2 {
				t.Fatalf("after 5s mono deadline, calls = %d, want >= 2", got)
			}
		})
	})

	t.Run("frozen virtual clock right before mono deadline backs off instead of spinning", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vclk := clock.NewVirtual(clock.Real{})
			vclk.Freeze()
			ex := background.New(background.Options{Clock: vclk})
			t.Cleanup(func() {
				if err := ex.Close(); err != nil {
					t.Error(err)
				}
			})
			var calls atomic.Int32
			r, sh := newFreeTransitionRunner(t, vclk, ex, func(_ context.Context, _ Shard, _ *statemachine.View, _ ids.EpochMicros, p *Pass) (bool, error) {
				calls.Add(1)
				p.PendMono(vclk.MonoNow().Add(time.Millisecond))
				return false, nil
			})
			r.Start()
			t.Cleanup(func() {
				if err := r.Close(); err != nil {
					t.Error(err)
				}
			})
			synctest.Wait()
			waitElapsed(2 * time.Second)
			synctest.Wait()
			if got := calls.Load(); got > 20 {
				t.Fatalf("frozen clock spun pass %d times in 2s, want bounded backoff (<= 20)", got)
			}
			// Explicitly waking runs the pass immediately.
			before := calls.Load()
			r.WakeTransitions()
			synctest.Wait()
			if calls.Load() <= before {
				t.Fatalf("WakeTransitions did not run pass on frozen clock (before=%d after=%d, shard=%q)", before, calls.Load(), sh.ID)
			}
		})
	})
}
