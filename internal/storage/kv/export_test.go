package kv

import (
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
)

// RangeDeletionsLast returns a copy of b in which each delete of a range
// comes after the other writes of b. A store with a deliberate defect of the
// tests writes it in place of b, so that a delete of a range removes the
// sets that come after it in the same batch.
func RangeDeletionsLast(b *Batch) *Batch {
	out := &Batch{buf: b.buf, large: b.large, applied: b.applied, onDurable: b.onDurable}
	for _, last := range []bool{false, true} {
		for _, o := range b.ops {
			if (o.kind == opDeleteRange) == last {
				out.ops = append(out.ops, o)
			}
		}
	}
	return out
}

// NewPoolWith allocates a Pool with the fixed values f for tests.
func NewPoolWith(f base.Fixed) *Pool { return newPool(f, nil, nil, nil) }

// NewPoolWithMemtables allocates a Pool with the fixed values f, whose
// active and frozen memtables of all its stores hold at most limit() bytes,
// for tests.
func NewPoolWithMemtables(f base.Fixed, limit func() int64) *Pool {
	return newPool(f, limit, nil, nil)
}

// OpenWith opens a Store as Open does, with the fixed values f in place of
// the fixed values of the memory budget when f is not nil.
func OpenWith(fsys vfs.FS, dir string, o Options, f *base.Fixed) (*EngineStore, error) {
	o.fixed = f
	return Open(fsys, dir, o)
}

// WithFlushPass returns o with the function f, which the stage of the
// flushes calls at the start of each pass, while it reports that it holds
// work.
func WithFlushPass(o Options, f func()) Options {
	o.flushPass = f
	return o
}

// WithFlushPassEnd returns o with the function f, which the stage of the
// flushes calls at the end of each pass, after it reports that it caught
// up.
func WithFlushPassEnd(o Options, f func()) Options {
	o.flushPassEnd = f
	return o
}

// ChargePool adds the pace of n bytes of a step that holds no turn to the
// Pool, at the reading now of the time that passes, as an urgent step that
// is no flush does.
func ChargePool(p *Pool, now time.Duration, n uint64) { p.pacer.charge(now, n) }

// Executor returns the executor of the background work of the Store.
func (s *EngineStore) Executor() *background.Executor { return s.executor }

// Fixed returns the fixed values of the Store.
func (s *EngineStore) Fixed() base.Fixed { return s.fixed }

// NextPlan returns the plan of the next step of the storage engine of s.
func NextPlan(s *EngineStore) (engine.Plan, error) { return s.e.Plan() }

// TestClock is a clock that a test moves. It moves only when the test moves
// it. It is safe for concurrent use.
type TestClock struct {
	mu      sync.Mutex
	t       time.Time
	elapsed time.Duration
}

// NewTestClock returns a TestClock at t.
func NewTestClock(t time.Time) *TestClock { return &TestClock{t: t} }

// WallNow returns the wall-clock time of the clock.
func (c *TestClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.t)
}

// MonoNow returns the monotonic reading of the clock.
func (c *TestClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

// Advance moves the clock forward by d.
func (c *TestClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	c.elapsed += d
}

// SteppedStore is a Store whose background work runs on the executor of a
// test, which runs the steps of the task of the Store only when the test
// asks, in the stepped mode. The clock of the Store is Clock, which moves
// only when the test moves it.
type SteppedStore struct {
	*EngineStore
	Clock    *clock.Virtual
	Executor *background.Executor
}

// Step freezes the active memtable, so that the stage flushes it, and runs
// the background work of the Store until the executor is quiet. It returns
// the error that broke the Store.
func (s SteppedStore) Step() error {
	if err := s.Freeze(); err != nil {
		return err
	}
	s.Executor.RunUntilQuiet()
	return storeErr(s.e.Err())
}

// Advance moves the clock of the Store forward by d.
func (s SteppedStore) Advance(d time.Duration) error {
	_, err := s.Clock.Advance(d)
	return err
}

// RunStorageStep runs the next step of the storage engine of the Store on the
// caller, and returns its error. It takes the lock of the steps, also after a
// break, so a caller that holds that lock cannot return from it.
func RunStorageStep(s *EngineStore) error {
	_, err := s.e.Step()
	return err
}
