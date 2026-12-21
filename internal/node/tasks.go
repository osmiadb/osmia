package node

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
)

// The background work of the node runs as tasks of the executor of its
// options. Each task is a step function: a step does a bounded amount of
// work, at most one request to the Adjudicator of a shard, or one
// checkpoint, and returns when the task has work again. Its class says whether it stops at a pause of the autonomous work.
//
//   - The checkpoint by time (Maintenance) waits for the time at which the
//     checkpoint is due, on the clock of the node. The apply of the first
//     entry after a checkpoint sets that time, and wakes it.
//   - The removal of the expired records of the idempotency keys
//     (Maintenance) reads and removes one chunk of the records each, as the
//     Removal of the Query Processor says.
//   - The transitions of the Streams and of their Consumers, and the
//     automatic firing of the Schedules (Autonomous),
//     and the retirement of the positions of the Streams (Maintenance), run
//     one request each, as streams.go says.
//   - Each Consumer with workers has a dispatcher (Autonomous), which runs
//     one request of deliveries each, as consumers.go says.
//   - The steps of the Columnar Store (Maintenance) seal or rewrite the
//     .cpart files of one table of one shard each, as
//     internal/node/internal/colbuild does.
//   - The delivery of the outboxes of EMIT ASYNC INTO (Autonomous) sends one
//     group of events each, and their upkeep (Maintenance) retires the
//     records of one ack or sweeps one shard each, as package outbox says.
//
// startNode registers the checkpoint by time, Lead the tasks that need the
// leader and a stage for each shard that watches its leadership, and the
// attach of the first worker of a Consumer its dispatcher. The passes skip a
// shard that the node does not lead, and the start of a term wakes them. A step that fails with an error of
// the DB tries again: the next pass, or a retry after a time. A step that
// fails with any other error stops the process through Stop of the options,
// and its task runs no more steps. Close closes the tasks of the leader and
// the dispatchers before the leader drains, and the others after the
// Journals stopped, before the stores that the tasks use close.

// shardPass is a task that goes over the Data Shards, one step at a time:
// each step works on one shard, and the pass ends after the last shard. A
// wake that comes during a pass makes another pass after it, so that the
// shards before the one that the pass works on see the work of the wake.
// Only the steps of the task use the fields after wakes, one at a time.
//
// A pass that runs again after an interval of the clock counts the
// interval from the start of the pass, not from its end: a shard that the
// pass left can get work later in the pass, such as a delivery, which the
// pass did not see. When the clock passes the end of the interval during
// the pass, because the pass was slow or the clock jumped, the next pass
// is due at once, and sees that work.
type shardPass struct {
	name string
	task atomic.Pointer[background.Task]
	// wakes counts the wakes, and seen holds wakes at the start of the
	// pass.
	wakes atomic.Uint64
	seen  uint64
	// shard is the index of the Data Shard of the next step, and 0 at the
	// start of a pass. done holds the work on that shard that the pass
	// finished, which the pass does not run again. retry is true when a
	// work of the pass did not commit, and the task tries it again later.
	// started is the time of the clock of the node at the start of the
	// pass. pending is the earliest deadline that a read of the pass on its
	// shard found not due yet, in microseconds since the Unix epoch, or
	// noTransition.
	shard   int
	done    map[passWork]bool
	retry   bool
	started time.Time
	pending ids.EpochMicros
	// again is true after a pass failed, until the next pass starts.
	// waitAt is the time in microseconds since the Unix epoch for which
	// the task waits, or math.MinInt64 while a step runs a pass: a
	// deadline before it wakes the task.
	again  bool
	waitAt atomic.Int64
}

// passWork names the work of a pass on one stream or one Consumer of a
// shard: the kind of the operation, and the ID of the object.
type passWork struct {
	kind passKind
	id   ids.ObjectID
}

// passKind is the kind of the operation of a passWork.
type passKind uint8

const (
	promoteWork passKind = iota
	expireWork
	backfillWork
	consumerExpireWork
	retireWork
	scheduleFireWork
)

// register registers the task of the pass on n with the class and the step,
// and runs a pass at once.
func (p *shardPass) register(n *Node, class background.Class, step background.Step) {
	p.task.Store(n.o.Executor.Register(p.name, class, step, n.stopOnFailure))
	p.wake()
}

// wake makes the pass run, and another pass after a pass in progress. It
// does not wait. Before the task registers, it does nothing: the task runs
// a pass when it registers.
func (p *shardPass) wake() {
	t := p.task.Load()
	if t == nil {
		return
	}
	p.wakes.Add(1)
	t.Wake()
}

// at returns the Data Shard of the next step of n, and starts a pass when
// no pass is in progress.
func (p *shardPass) at(n *Node) *shardUnit {
	if !p.running() {
		p.waitAt.Store(math.MinInt64)
		p.seen = p.wakes.Load()
		p.again = false
		p.done = map[passWork]bool{}
		p.started = n.o.Clock.Now()
		p.pending = noTransition
	}
	return n.dataShards[p.shard]
}

// running reports whether a pass is in progress.
func (p *shardPass) running() bool { return p.shard != 0 || p.done != nil }

// woken reports whether the next step must start a pass: a wake came since
// the start of the last pass, or the last pass failed.
func (p *shardPass) woken() bool { return p.again || p.wakes.Load() != p.seen }

// waitUntil records that the task waits until at, in microseconds since
// the Unix epoch.
func (p *shardPass) waitUntil(at ids.EpochMicros) { p.waitAt.Store(int64(at)) }

// wakeBefore wakes the task when it waits for a time after at, in
// microseconds since the Unix epoch, so that its next step sees the
// earlier time. A step that runs a pass reads the times of the shards
// after it publishes the time of its wait, and needs no wake.
func (p *shardPass) wakeBefore(at ids.EpochMicros) {
	if t := p.task.Load(); t != nil && int64(at) < p.waitAt.Load() {
		t.Wake()
	}
}

// after returns the time on the clock of the node at which the pass that
// ended is due again, interval after its start.
func (p *shardPass) after(interval time.Duration) time.Time { return p.started.Add(interval) }

// finished reports whether the pass finished the work w on its shard.
func (p *shardPass) finished(w passWork) bool { return p.done[w] }

// finish records that the pass finished the work w on its shard.
func (p *shardPass) finish(w passWork) { p.done[w] = true }

// pend records that a read of the pass on its shard found the deadline at,
// in microseconds since the Unix epoch, not due yet.
func (p *shardPass) pend(at ids.EpochMicros) { p.pending = min(p.pending, at) }

// advance moves the pass to the next Data Shard of n, and reports whether
// the task has work now: the pass has a next shard, or, after the last
// shard, a wake came during the pass, and another pass starts at the next
// step.
func (p *shardPass) advance(n *Node) bool {
	p.done = map[passWork]bool{}
	p.pending = noTransition
	p.shard++
	if p.shard < len(n.dataShards) {
		return true
	}
	return p.stop()
}

// stop ends the pass, and reports whether a wake came during it, and then
// another pass starts at the next step.
func (p *shardPass) stop() bool {
	p.end()
	return p.wakes.Load() != p.seen
}

// end ends the pass, so that the next step starts a pass at the first shard.
func (p *shardPass) end() { p.shard, p.done = 0, nil }

// failed returns what a step of the pass that failed with err returns: the
// error, when the context of the step ended or the error is not an error of
// the DB, and otherwise a new pass after retry.
func (p *shardPass) failed(ctx context.Context, retry time.Duration, err error) (background.Next, error) {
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

// close closes the task of the pass, when it registered.
func (p *shardPass) close() error {
	t := p.task.Load()
	if t == nil {
		return nil
	}
	return closeTask(p.name, t)
}

// stopOnFailure is the failure function of the tasks of the node: it stops
// the process through Stop of the options.
func (n *Node) stopOnFailure(err error) { _ = n.o.Stop(context.Background(), err) }

// closeTask closes the task t with the name, and returns the error of a
// step that ended while Close waited, unless the step ended because Close
// ended its context.
func closeTask(name string, t *background.Task) error {
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", name, err)
	}
	return nil
}
