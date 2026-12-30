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

func (c *wallShiftClock) WallNow() clock.Wall {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return (clock.Real{}).WallNow().Add(off)
}

func (c *wallShiftClock) MonoNow() clock.Mono { return (clock.Real{}).MonoNow() }

func (c *wallShiftClock) shiftWall(d time.Duration) {
	c.mu.Lock()
	c.offset += d
	c.mu.Unlock()
}

func newFreeTransitionRunner(t *testing.T, clk clock.Clock, ex *background.Executor, runConsumers func(context.Context, Shard, *statemachine.View, ids.EpochMicros, ids.EpochMicros, *Pass) (bool, error)) (*Runner, Shard) {
	t.Helper()
	m := openTestMachine(t, clk, ex)
	leader := &stubLeader{}
	sh := Shard{
		ID:           ids.ShardID("global"),
		IsGlobal:     true,
		Machine:      m,
		CommittedLSN: func() logentry.LSN { return 0 },
		Leading:      func() (shardcommit.Leader, error) { return leader, nil },
		LeaderTime:   func() (time.Time, error) { return clk.WallNow().Time(), nil },
		HasLeader:    func() bool { return true },
		WaitApplied:  func(context.Context) error { return nil },
	}
	r := New(Config{
		Clock:         clk,
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
		WaitFor: func(d ids.EpochMicros) time.Duration {
			return waitUntilDate(d, ids.EpochMicrosOf(clk.WallNow().Time()), sweepInterval)
		},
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
			r, sh := newFreeTransitionRunner(t, clk, ex, func(_ context.Context, _ Shard, _ *statemachine.View, _, _ ids.EpochMicros, p *Pass) (bool, error) {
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
			r, sh := newFreeTransitionRunner(t, clk, ex, func(_ context.Context, _ Shard, _ *statemachine.View, _, _ ids.EpochMicros, p *Pass) (bool, error) {
				if calls.Add(1) == 1 {
					p.Pend(ids.EpochMicrosOf(clk.WallNow().Time().Add(10 * time.Second)))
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
			r, sh := newFreeTransitionRunner(t, clk, ex, func(_ context.Context, _ Shard, _ *statemachine.View, _, _ ids.EpochMicros, _ *Pass) (bool, error) {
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
}

func TestTransitionPassRunsAtExactNotedMonoDeadline(t *testing.T) {
	for _, stepped := range []bool{true, false} {
		mode := "free"
		if stepped {
			mode = "stepped"
		}
		for _, ends := range [][]time.Duration{
			{5 * time.Millisecond},
			{500 * time.Millisecond, 400 * time.Millisecond, 300 * time.Millisecond, 200 * time.Millisecond, 100 * time.Millisecond},
		} {
			last := ends[len(ends)-1]
			t.Run(mode+"/"+last.String(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					vclk := clock.NewVirtual(clock.Real{})
					vclk.Freeze()
					ex := background.New(background.Options{Clock: vclk, Stepped: stepped})
					t.Cleanup(func() {
						if err := ex.Close(); err != nil {
							t.Error(err)
						}
					})
					var calls atomic.Int32
					r, sh := newFreeTransitionRunner(t, vclk, ex, func(context.Context, Shard, *statemachine.View, ids.EpochMicros, ids.EpochMicros, *Pass) (bool, error) {
						calls.Add(1)
						return false, nil
					})
					r.Start()
					t.Cleanup(func() {
						if err := r.Close(); err != nil {
							t.Error(err)
						}
					})
					quiet := func() {
						ex.RunUntilQuiet()
						synctest.Wait()
					}
					quiet()
					before := calls.Load()
					if before != 1 {
						t.Fatalf("initial calls = %d, want 1", before)
					}
					m0 := vclk.MonoNow()
					for _, d := range ends {
						r.NoteTransition(sh.ID, commitrequest.NextDue{Mono: opt.Some(m0.Add(d))})
						quiet()
					}
					if got := calls.Load(); got != before {
						t.Fatalf("pass ran early before Advance(%s): calls = %d, want %d", last, got, before)
					}
					if _, err := vclk.Advance(last); err != nil {
						t.Fatal(err)
					}
					quiet()
					if calls.Load() == before {
						var late time.Duration
						for calls.Load() == before && late < 2*time.Second {
							late += time.Millisecond
							if _, err := vclk.Advance(time.Millisecond); err != nil {
								t.Fatal(err)
							}
							quiet()
						}
						t.Fatalf("Advance(%s) to exact monotonic deadline did not run pass; ran %s late", last, late)
					}
				})
			})
		}
	}
}

func TestTransitionPassFreeFrozenAdvancePrecisionAfterElapsed(t *testing.T) {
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
		due := vclk.MonoNow().Add(5 * time.Millisecond)
		r, _ := newFreeTransitionRunner(t, vclk, ex, func(_ context.Context, _ Shard, _ *statemachine.View, _, _ ids.EpochMicros, p *Pass) (bool, error) {
			calls.Add(1)
			if vclk.MonoNow().Before(due) {
				p.PendMono(due)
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
		waitElapsed(50 * time.Millisecond)
		synctest.Wait()
		before := calls.Load()
		if before > 10 {
			t.Fatalf("frozen clock spun pass %d times in 50ms, want <= 10", before)
		}
		if _, err := vclk.Advance(5 * time.Millisecond); err != nil {
			t.Fatal(err)
		}
		ex.RunUntilQuiet()
		synctest.Wait()
		if got := calls.Load(); got <= before {
			t.Fatalf("frozen Virtual Advance(5ms)+RunUntilQuiet did not run pass (before=%d after=%d)", before, got)
		}
	})
}
