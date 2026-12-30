package streamupkeep

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// WorkKind identifies the operation kind of a Pass work item.
type WorkKind uint8

const (
	PromoteWork WorkKind = iota
	ExpireWork
	BackfillWork
	ConsumerExpireWork
	RetireWork
	ScheduleFireWork
)

// Work identifies one stream, consumer, or schedule operation within a Pass
// step on a shard.
type Work struct {
	Kind WorkKind
	ID   ids.ObjectID
}

// Pass runs a background task over a node's Data Shards, one step per shard.
//
// Invariants:
//   - A wake arriving during a pass increments wakes past seen so another pass
//     starts immediately after the last shard completes.
//   - Only the task's step function accesses the non-atomic cursor fields
//     (seen, shard, done, retry, started, pending, pendingDelete, pendingMono,
//     retryMono, again); background.Executor guarantees steps of one task
//     never overlap.
//   - A pass counts its idle interval from started on clock.Mono rather than
//     completion or wall clock so a deadline missed while walking earlier
//     shards or during a wall-clock step back runs without extra delay.
//   - waitMu guards waiting, waitDate, waitDeleteDate, and waitMono so
//     wakeBeforeDate, wakeBeforeDeleteDate, and wakeBeforeMono wake a sleeping
//     task without tearing or incrementing wakes.
type Pass struct {
	name          string
	task          atomic.Pointer[background.Task]
	wakes         atomic.Uint64
	seen          uint64
	shard         int
	done          map[Work]bool
	retry         bool
	started       clock.Mono
	pending       ids.EpochMicros
	pendingDelete ids.EpochMicros
	pendingMono   opt.Val[clock.Mono]
	retryMono     bool
	again         bool

	waitMu         sync.Mutex
	waiting        bool
	waitDate       ids.EpochMicros
	waitDeleteDate ids.EpochMicros
	waitMono       clock.Mono
}

func (p *Pass) register(ex *background.Executor, class background.Class, step background.Step, stop func(error)) {
	p.task.Store(ex.Register(p.name, class, step, stop))
	p.wake()
}

func (p *Pass) wake() {
	t := p.task.Load()
	if t == nil {
		return
	}
	p.wakes.Add(1)
	t.Wake()
}

func (p *Pass) at(clk clock.Clock, shards []*shardState) *shardState {
	if !p.running() {
		p.waitMu.Lock()
		p.waiting = false
		p.waitDate = noTransition
		p.waitDeleteDate = noTransition
		p.waitMono = clock.Mono{}
		p.waitMu.Unlock()
		p.seen = p.wakes.Load()
		p.again = false
		p.Begin()
		p.started = clk.MonoNow()
		p.pending = noTransition
		p.pendingDelete = noTransition
		p.pendingMono = opt.None[clock.Mono]()
		p.retryMono = false
	}
	return shards[p.shard]
}

func (p *Pass) running() bool { return p.shard != 0 || p.done != nil }

func (p *Pass) woken() bool { return p.again || p.wakes.Load() != p.seen }

func (p *Pass) waitUntil(date, deleteDate ids.EpochMicros, mono clock.Mono) {
	p.waitMu.Lock()
	p.waiting = true
	p.waitDate = date
	p.waitDeleteDate = deleteDate
	p.waitMono = mono
	p.waitMu.Unlock()
}

func (p *Pass) wakeBeforeDate(at ids.EpochMicros) {
	p.waitMu.Lock()
	wake := p.waiting && at < p.waitDate
	p.waitMu.Unlock()
	if wake {
		if t := p.task.Load(); t != nil {
			t.Wake()
		}
	}
}

func (p *Pass) wakeBeforeDeleteDate(at ids.EpochMicros) {
	p.waitMu.Lock()
	wake := p.waiting && at < p.waitDeleteDate
	p.waitMu.Unlock()
	if wake {
		if t := p.task.Load(); t != nil {
			t.Wake()
		}
	}
}

func (p *Pass) wakeBeforeMono(at clock.Mono) {
	p.waitMu.Lock()
	wake := p.waiting && at.Before(p.waitMono)
	p.waitMu.Unlock()
	if wake {
		if t := p.task.Load(); t != nil {
			t.Wake()
		}
	}
}

func (p *Pass) after(interval time.Duration) clock.Mono { return p.started.Add(interval) }

// Begin starts a fresh per-shard work set for the current pass step.
func (p *Pass) Begin() { p.done = map[Work]bool{} }

// Finished reports whether the current shard step already finished w.
func (p *Pass) Finished(w Work) bool { return p.done[w] }

// Finish records that the current shard step finished w.
func (p *Pass) Finish(w Work) { p.done[w] = true }

// Pend records an upcoming wall-clock deadline found on the current shard during this pass.
func (p *Pass) Pend(at ids.EpochMicros) { p.pending = min(p.pending, at) }

// PendDelete records an upcoming age-deletion deadline found on the current
// shard during this pass. Callers wait on it via WaitFor instead of the wall
// clock alone.
func (p *Pass) PendDelete(at ids.EpochMicros) { p.pendingDelete = min(p.pendingDelete, at) }

// PendMono records an upcoming ack_wait end on clock.Mono found on the current shard during this pass.
func (p *Pass) PendMono(at clock.Mono) {
	if cur, ok := p.pendingMono.Get(); !ok || at.Before(cur) {
		p.pendingMono = opt.Some(at)
	}
}

// PendDue records wall-clock, age-deletion, and monotonic deadlines from due.
func (p *Pass) PendDue(due commitrequest.NextDue) {
	if at, ok := due.Date.Get(); ok {
		p.Pend(at)
	}
	if at, ok := due.DeleteDate.Get(); ok {
		p.PendDelete(at)
	}
	if at, ok := due.Mono.Get(); ok {
		p.PendMono(at)
	}
}

// RetryMono records that a due monotonic delivery remained unhandled after its
// pass step finished so the next transition waits at most retryInterval.
func (p *Pass) RetryMono() { p.retryMono = true }

func (p *Pass) advance(total int) bool {
	p.Begin()
	p.pending = noTransition
	p.pendingDelete = noTransition
	p.pendingMono = opt.None[clock.Mono]()
	p.retryMono = false
	p.shard++
	if p.shard < total {
		return true
	}
	return p.stop()
}

func (p *Pass) stop() bool {
	p.end()
	return p.wakes.Load() != p.seen
}

func (p *Pass) end() { p.shard, p.done = 0, nil }

func (p *Pass) failed(ctx context.Context, retry time.Duration, err error) (background.Next, error) {
	if ctx.Err() != nil {
		return background.Next{}, ctx.Err()
	}
	if _, ok := errors.AsType[*dberr.Error](err); !ok {
		return background.Next{}, err
	}
	p.end()
	p.again = true
	return background.Next{After: retry}, nil
}

func (p *Pass) close() error {
	t := p.task.Load()
	if t == nil {
		return nil
	}
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", p.name, err)
	}
	return nil
}
