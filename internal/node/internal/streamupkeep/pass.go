package streamupkeep

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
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
//     (seen, shard, done, retry, started, pending, again); background.Executor
//     guarantees steps of one task never overlap.
//   - A pass counts its idle interval from started rather than completion so a
//     deadline missed while walking earlier shards runs immediately afterward.
//   - waitAt holds math.MinInt64 while a pass is running and the published wait
//     deadline otherwise, allowing wakeBefore to wake a sleeping task without
//     incrementing wakes.
type Pass struct {
	name    string
	task    atomic.Pointer[background.Task]
	wakes   atomic.Uint64
	seen    uint64
	shard   int
	done    map[Work]bool
	retry   bool
	started time.Time
	pending ids.EpochMicros
	again   bool
	waitAt  atomic.Int64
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
		p.waitAt.Store(math.MinInt64)
		p.seen = p.wakes.Load()
		p.again = false
		p.Begin()
		p.started = clk.Now()
		p.pending = noTransition
	}
	return shards[p.shard]
}

func (p *Pass) running() bool { return p.shard != 0 || p.done != nil }

func (p *Pass) woken() bool { return p.again || p.wakes.Load() != p.seen }

func (p *Pass) waitUntil(at ids.EpochMicros) { p.waitAt.Store(int64(at)) }

func (p *Pass) wakeBefore(at ids.EpochMicros) {
	if t := p.task.Load(); t != nil && int64(at) < p.waitAt.Load() {
		t.Wake()
	}
}

func (p *Pass) after(interval time.Duration) time.Time { return p.started.Add(interval) }

// Begin starts a fresh per-shard work set for the current pass step.
func (p *Pass) Begin() { p.done = map[Work]bool{} }

// Finished reports whether the current shard step already finished w.
func (p *Pass) Finished(w Work) bool { return p.done[w] }

// Finish records that the current shard step finished w.
func (p *Pass) Finish(w Work) { p.done[w] = true }

// Pend records an upcoming deadline found on the current shard during this pass.
func (p *Pass) Pend(at ids.EpochMicros) { p.pending = min(p.pending, at) }

func (p *Pass) advance(total int) bool {
	p.Begin()
	p.pending = noTransition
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
