// Package checkpointer coordinates shard checkpoints across a node's State
// Machines and Journals.
//
// Invariants:
//   - turn is a single-slot semaphore channel (not a mutex, so testing/synctest
//     treats waiting as durable) that serializes Checkpoint calls with snapshot
//     installs acquired through Acquire and with Close.
//   - due is protected by dueMu and holds the deadline for the next time-driven
//     checkpoint, or the zero time while no uncheckpointed entry is waiting.
//   - Checkpoint acquires each shard's apply lock only to read AppliedLSN and
//     Unflushed and to Freeze its memtable; entries arriving afterward apply
//     concurrently while the flush syncs.
//   - On the global shard, Checkpoint flushes the SHARED-table projection after
//     the State Machine flush finishes and before reading CheckpointLSN.
//   - If any shard still has CommittedLSN above its saved LSN after updating
//     journal checkpoints, SetDue arms the next time-driven checkpoint.
package checkpointer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

const taskName = "checkpoint by time"

// Shard exposes the per-shard operations that Checkpointer needs without
// importing node internals.
//
//exhaustruct:enforce
type Shard struct {
	ID           ids.ShardID
	IsGlobal     bool
	Machine      *statemachine.Machine
	CommittedLSN func() logentry.LSN
	Checkpointed func(logentry.LSN) error
	// LockApply acquires the shard's apply lock and returns its unlock
	// function.
	LockApply func() func()
	// Saved and SetSaved read and update the shard's last checkpointed LSN.
	// Callers must hold the shard's apply lock.
	Saved    func() logentry.LSN
	SetSaved func(logentry.LSN)
}

// Config configures a Checkpointer. Every field is required.
//
//exhaustruct:enforce
type Config struct {
	Clock         clock.Clock
	Executor      *background.Executor
	Interval      time.Duration
	PendingBytes  func() int64
	FlushRef      func() error
	Shards        []Shard
	StopOnFailure func(error)
}

// Checkpointer serializes checkpoints with snapshot installs and schedules the
// time-driven checkpoint task.
type Checkpointer struct {
	clock         clock.Clock
	executor      *background.Executor
	interval      time.Duration
	pendingBytes  func() int64
	flushRef      func() error
	shards        []Shard
	stopOnFailure func(error)

	task  *background.Task
	turn  chan struct{}
	dueMu sync.Mutex
	due   time.Time
}

// New constructs a Checkpointer without registering its background task.
func New(cfg Config) *Checkpointer {
	shards := make([]Shard, len(cfg.Shards))
	copy(shards, cfg.Shards)
	return &Checkpointer{
		clock:         cfg.Clock,
		executor:      cfg.Executor,
		interval:      cfg.Interval,
		pendingBytes:  cfg.PendingBytes,
		flushRef:      cfg.FlushRef,
		shards:        shards,
		stopOnFailure: cfg.StopOnFailure,
		turn:          make(chan struct{}, 1),
	}
}

// Start registers the time-driven checkpoint task.
func (c *Checkpointer) Start() {
	c.task = c.executor.Register(taskName, background.Maintenance, c.step, c.stopOnFailure)
}

// Close stops the time-driven checkpoint task if it was started.
func (c *Checkpointer) Close() error {
	if c.task == nil {
		return nil
	}
	if err := c.task.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", taskName, err)
	}
	return nil
}

// Acquire takes the checkpoint turn to exclude concurrent checkpoints during
// snapshot install and returns a function that releases it.
func (c *Checkpointer) Acquire() func() {
	c.turn <- struct{}{}
	return func() { <-c.turn }
}

// Pending returns the pending CommitLog bytes waiting for a checkpoint.
func (c *Checkpointer) Pending() int64 {
	return c.pendingBytes()
}

// Due returns the time at which the next time-driven checkpoint is due, or the
// zero time while no uncheckpointed entry waits.
func (c *Checkpointer) Due() time.Time {
	c.dueMu.Lock()
	defer c.dueMu.Unlock()
	return c.due
}

// SetDue arms the time-driven checkpoint deadline to interval after now if no
// deadline is currently armed, and wakes the task.
func (c *Checkpointer) SetDue() {
	c.dueMu.Lock()
	if !c.due.IsZero() {
		c.dueMu.Unlock()
		return
	}
	c.due = c.clock.Now().Add(c.interval)
	task := c.task
	c.dueMu.Unlock()
	if task != nil {
		task.Wake()
	}
}

func (c *Checkpointer) step(context.Context) (background.Next, error) {
	if due := c.Due(); due.IsZero() || c.clock.Now().Before(due) {
		return background.Next{At: due}, nil
	}
	if err := c.Checkpoint(); err != nil {
		return background.Next{}, err
	}
	return background.Next{At: c.Due()}, nil
}

// Checkpoint flushes every shard whose AppliedLSN advanced past its saved LSN
// or whose State Machine holds an unflushed batch, flushes the SHARED-table
// projection on the global shard, updates journal checkpoints, and re-arms the
// deadline if any shard still has committed entries beyond its saved LSN.
func (c *Checkpointer) Checkpoint() error {
	release := c.Acquire()
	defer release()
	c.dueMu.Lock()
	c.due = time.Time{}
	c.dueMu.Unlock()

	flushed := make([]logentry.LSN, len(c.shards))
	errs := make([]error, len(c.shards))
	background.ForkJoin(len(c.shards), func(i int) {
		flushed[i], errs[i] = c.checkpointShard(c.shards[i])
	})
	for _, err := range errs {
		if err != nil {
			return err
		}
	}

	pendingCommit := false
	for i, sh := range c.shards {
		unlock := sh.LockApply()
		if flushed[i] > sh.Saved() {
			if err := sh.Checkpointed(flushed[i]); err != nil {
				unlock()
				return fmt.Errorf("pass the checkpoint on shard %q at LSN %d to the journal: %w", sh.ID, flushed[i], err)
			}
			sh.SetSaved(flushed[i])
		}
		if sh.CommittedLSN() > sh.Saved() {
			pendingCommit = true
		}
		unlock()
	}
	if pendingCommit {
		c.SetDue()
	}
	return nil
}

func (c *Checkpointer) checkpointShard(sh Shard) (logentry.LSN, error) {
	unlock := sh.LockApply()
	target := sh.Machine.AppliedLSN()
	if target <= sh.Saved() && !sh.Machine.Unflushed() {
		unlock()
		return 0, nil
	}
	fl, err := sh.Machine.Freeze()
	unlock()
	if err != nil {
		return 0, fmt.Errorf("make a checkpoint on shard %q at LSN %d: %w", sh.ID, target, err)
	}
	if err := fl.Wait(); err != nil {
		return 0, fmt.Errorf("make a checkpoint on shard %q at LSN %d: %w", sh.ID, target, err)
	}
	if sh.IsGlobal {
		if err := c.flushRef(); err != nil {
			return 0, fmt.Errorf("make a checkpoint on shard %q at LSN %d: %w", sh.ID, target, err)
		}
	}
	cp, err := sh.Machine.CheckpointLSN()
	if err != nil {
		return 0, fmt.Errorf("read the checkpoint on shard %q at LSN %d: %w", sh.ID, target, err)
	}
	return cp, nil
}
