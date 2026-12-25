// Package checkpointer coordinates shard checkpoints across a node's State
// Machines and Journals.
//
// Invariants:
//   - turn is a single-slot semaphore channel (not a mutex, so testing/synctest
//     treats waiting as durable) that serializes Checkpoint calls with snapshot
//     installs acquired through Acquire and with Close.
//   - dueAt and amountDue are protected by dueMu. dueAt holds the deadline for
//     the next time-driven checkpoint, or the zero time while no
//     uncheckpointed entry is waiting. amountDue records whether an apply
//     requested an amount-driven checkpoint check.
//   - The background task makes the checkpoints at the deadline and at the
//     configured amount of pending CommitLog bytes, so the shards apply entries
//     while a flush syncs. AfterApply arms dueAt via SetDue without setting
//     amountDue, and sets amountDue and wakes the task when the pending bytes
//     both before and after the apply reach the amount or when waiting for the
//     turn at limitAmounts times the amount drops the pending bytes into
//     [amount, limitAmounts*amount). step consumes amountDue before checking
//     pending bytes, so a timer-arm wake from SetDue never triggers an
//     amount-driven checkpoint.
//   - The apply of an entry makes a checkpoint itself, and so holds its shard,
//     only when the pending bytes reach limitAmounts times the amount. It
//     reads them again once it has the turn, so the shards that waited for one
//     checkpoint do not each make another one.
//   - An apply of the startup replay never makes a checkpoint itself. The
//     oldest segment holds entries that wait for their replay, so a checkpoint
//     at each entry would free nothing. No entry comes to the CommitLog then,
//     so the pending bytes do not grow.
//   - Checkpoint acquires each shard's apply lock through LockApply, which
//     returns an ApplyGuard granting access to the shard's saved LSN only
//     while the lock is held. It freezes the memtable under the lock so entries
//     arriving afterward apply concurrently while the flush syncs.
//   - On the global shard, Checkpoint flushes the SHARED-table projection after
//     the State Machine flush finishes and before reading CheckpointLSN.
//   - journalSynced tracks whether each shard's durable CheckpointLSN has been
//     reported to the Journal at least once since New, closing crashes between
//     State Machine flush and ShardLog.Checkpointed on zero-write restarts.
//   - TriggerAfterReplay records each shard's open CommittedLSN when any shard
//     lags its committed log and calls TriggerNow only after every lagging
//     shard replays up to that LSN (or installs a snapshot), preventing a
//     startup checkpoint from firing ahead of WAL replay and arming a fresh
//     checkpoint timer on short crash loops.
//   - If any shard still has CommittedLSN above its saved LSN after updating
//     journal checkpoints, runCheckpoint arms dueAt via armDue without waking
//     the task. step returns Next{At: c.due()}, and callers outside step
//     (Checkpoint and AfterApply) wake the task when armDue reports true.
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

const taskName = "checkpoint"

// limitAmounts is how many times Config.Amount the pending CommitLog bytes
// reach before an apply makes the checkpoint itself.
const limitAmounts = 4

// ApplyGuard represents an acquired shard apply lock and grants access to the
// shard's last checkpointed LSN while the lock is held.
type ApplyGuard interface {
	Saved() logentry.LSN
	SetSaved(logentry.LSN)
	Unlock()
}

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
	// LockApply acquires the shard's apply lock and returns a guard granting
	// access to the shard's saved checkpoint LSN until Unlock is called.
	LockApply func() ApplyGuard
}

// Config configures a Checkpointer. Every field is required.
//
//exhaustruct:enforce
type Config struct {
	Clock         clock.Clock
	Executor      *background.Executor
	Amount        int64
	Interval      time.Duration
	PendingBytes  func() int64
	SaveUptime    func() error
	FlushRef      func() error
	WakeDisk      func()
	Shards        []Shard
	StopOnFailure func(error)
}

// Checkpointer serializes checkpoints with snapshot installs and schedules
// both amount-driven and time-driven checkpoints.
type Checkpointer struct {
	clock         clock.Clock
	amount        int64
	interval      time.Duration
	pendingBytes  func() int64
	saveUptime    func() error
	flushRef      func() error
	wakeDisk      func()
	shards        []Shard
	journalSynced []bool

	task           *background.Task
	turn           chan struct{}
	dueMu          sync.Mutex
	dueAt          time.Time
	amountDue      bool
	waitingReplay  bool
	startupTargets []logentry.LSN
}

// New constructs a Checkpointer and registers its checkpoint task.
func New(cfg Config) *Checkpointer {
	shards := make([]Shard, len(cfg.Shards))
	copy(shards, cfg.Shards)
	c := &Checkpointer{
		clock:         cfg.Clock,
		amount:        cfg.Amount,
		interval:      cfg.Interval,
		pendingBytes:  cfg.PendingBytes,
		saveUptime:    cfg.SaveUptime,
		flushRef:      cfg.FlushRef,
		wakeDisk:      cfg.WakeDisk,
		shards:        shards,
		journalSynced: make([]bool, len(shards)),
		turn:          make(chan struct{}, 1),
	}
	c.task = cfg.Executor.Register(taskName, background.Maintenance, c.step, cfg.StopOnFailure)
	return c
}

// Close stops the checkpoint task.
func (c *Checkpointer) Close() error {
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

// MarkSnapshotInstalled records that shard id installed a snapshot whose LSN
// supersedes the pre-install journal history, so the next checkpoint does not
// pass that snapshot LSN to Checkpointed before the local journal reaches it.
// The caller must hold the checkpoint turn via Acquire.
func (c *Checkpointer) MarkSnapshotInstalled(id ids.ShardID) {
	var trigger bool
	c.dueMu.Lock()
	for i, sh := range c.shards {
		if sh.ID == id {
			c.journalSynced[i] = true
			if c.waitingReplay && i < len(c.startupTargets) {
				c.startupTargets[i] = 0
				trigger = c.startupReplayDoneLocked()
			}
			break
		}
	}
	c.dueMu.Unlock()
	if trigger {
		c.TriggerNow()
	}
}

// Pending returns the pending CommitLog bytes waiting for a checkpoint.
func (c *Checkpointer) Pending() int64 {
	return c.pendingBytes()
}

// AfterApply arms the time-driven checkpoint deadline and advances startup
// replay tracking for shard id at applied lsn. When pendingBefore and the
// current pending CommitLog bytes both reach the amount, it requests an
// amount-driven check on the task, which makes the checkpoint. When both reach
// limitAmounts times the amount and the startup replay is over, it waits for
// the turn and makes the checkpoint itself, unless the bytes are under that
// limit by then (in which case it requests an amount-driven check if they
// remain at least the amount).
func (c *Checkpointer) AfterApply(id ids.ShardID, lsn logentry.LSN, pendingBefore int64) error {
	c.SetDue()
	replaying := c.markStartupApplied(id, lsn)
	pending := min(pendingBefore, c.pendingBytes())
	if pending < c.amount {
		return nil
	}
	if replaying || pending < limitAmounts*c.amount {
		c.requestAmount()
		return nil
	}
	release := c.Acquire()
	p := c.pendingBytes()
	if p < limitAmounts*c.amount {
		if p >= c.amount {
			// Set amountDue before releasing turn so a checkpoint starting
			// right after clears it instead of leaving a stale request.
			c.setAmountDue()
			release()
			c.task.Wake()
			return nil
		}
		release()
		return nil
	}
	armed, err := c.runCheckpoint()
	release()
	if armed {
		c.task.Wake()
	}
	return err
}

func (c *Checkpointer) setAmountDue() {
	c.dueMu.Lock()
	c.amountDue = true
	c.dueMu.Unlock()
}

func (c *Checkpointer) requestAmount() {
	c.setAmountDue()
	c.task.Wake()
}

func (c *Checkpointer) takeStepState() (amountDue bool, due time.Time) {
	c.dueMu.Lock()
	defer c.dueMu.Unlock()
	amountDue = c.amountDue
	c.amountDue = false
	return amountDue, c.dueAt
}

func (c *Checkpointer) due() time.Time {
	c.dueMu.Lock()
	defer c.dueMu.Unlock()
	return c.dueAt
}

func (c *Checkpointer) armDue() bool {
	c.dueMu.Lock()
	defer c.dueMu.Unlock()
	if !c.dueAt.IsZero() {
		return false
	}
	c.dueAt = c.clock.Now().Add(c.interval)
	return true
}

// SetDue arms the time-driven checkpoint deadline to interval after now if no
// deadline is currently armed, and wakes the task.
func (c *Checkpointer) SetDue() {
	if c.armDue() {
		c.task.Wake()
	}
}

// TriggerAfterReplay schedules an immediate checkpoint once every shard has
// replayed the entries committed when this method ran. Call it before starting
// journal replay loops so AppliedLSN reads observe no concurrent apply. If
// every shard is already caught up, it calls TriggerNow immediately.
func (c *Checkpointer) TriggerAfterReplay() {
	targets := make([]logentry.LSN, len(c.shards))
	waiting := false
	for i, sh := range c.shards {
		target := sh.CommittedLSN()
		if sh.Machine.AppliedLSN() < target {
			targets[i] = target
			waiting = true
		}
	}
	if !waiting {
		c.TriggerNow()
		return
	}
	c.dueMu.Lock()
	c.waitingReplay = true
	c.startupTargets = targets
	c.dueMu.Unlock()
}

// markStartupApplied records that shard id applied lsn, and reports whether
// the startup replay still runs on a shard.
func (c *Checkpointer) markStartupApplied(id ids.ShardID, lsn logentry.LSN) bool {
	var trigger bool
	c.dueMu.Lock()
	if c.waitingReplay {
		for i, sh := range c.shards {
			if sh.ID == id {
				if lsn >= c.startupTargets[i] {
					c.startupTargets[i] = 0
					trigger = c.startupReplayDoneLocked()
				}
				break
			}
		}
	}
	replaying := c.waitingReplay
	c.dueMu.Unlock()
	if trigger {
		c.TriggerNow()
	}
	return replaying
}

func (c *Checkpointer) startupReplayDoneLocked() bool {
	if !c.waitingReplay {
		return false
	}
	for _, target := range c.startupTargets {
		if target > 0 {
			return false
		}
	}
	c.waitingReplay = false
	c.startupTargets = nil
	return true
}

// TriggerNow schedules an immediate checkpoint on the background task unless
// an earlier deadline is already armed.
func (c *Checkpointer) TriggerNow() {
	now := c.clock.Now()
	c.dueMu.Lock()
	if !c.dueAt.IsZero() && !now.Before(c.dueAt) {
		c.dueMu.Unlock()
		return
	}
	c.dueAt = now
	c.dueMu.Unlock()
	c.task.Wake()
}

func (c *Checkpointer) step(context.Context) (background.Next, error) {
	amountDue, due := c.takeStepState()
	if !amountDue || c.pendingBytes() < c.amount {
		if due.IsZero() || c.clock.Now().Before(due) {
			return background.Next{At: due}, nil
		}
	}
	release := c.Acquire()
	_, err := c.runCheckpoint()
	release()
	if err != nil {
		return background.Next{}, err
	}
	return background.Next{At: c.due()}, nil
}

// Checkpoint flushes every shard whose AppliedLSN advanced past its saved LSN
// or whose State Machine holds an unflushed batch, flushes the SHARED-table
// projection on the global shard, updates journal checkpoints, and re-arms the
// deadline (waking the task if newly armed) if any shard still has committed
// entries beyond its saved LSN.
func (c *Checkpointer) Checkpoint() error {
	release := c.Acquire()
	armed, err := c.runCheckpoint()
	release()
	if armed {
		c.task.Wake()
	}
	return err
}

// runCheckpoint runs a checkpoint for a caller that holds the turn and reports
// whether it armed dueAt from zero. It never wakes the task, so callers
// outside step wake the task when it returns true.
func (c *Checkpointer) runCheckpoint() (bool, error) {
	c.dueMu.Lock()
	c.dueAt = time.Time{}
	c.amountDue = false
	c.dueMu.Unlock()

	if err := c.saveUptime(); err != nil {
		return false, fmt.Errorf("save uptime before checkpoint: %w", err)
	}

	flushed := make([]logentry.LSN, len(c.shards))
	errs := make([]error, len(c.shards))
	background.ForkJoin(len(c.shards), func(i int) {
		flushed[i], errs[i] = c.checkpointShard(c.shards[i])
	})
	for _, err := range errs {
		if err != nil {
			return false, err
		}
	}

	pendingCommit := false
	anyFlushed := false
	for i, sh := range c.shards {
		g := sh.LockApply()
		callCP := flushed[i]
		if !c.journalSynced[i] && callCP == 0 {
			cp, err := sh.Machine.CheckpointLSN()
			if err != nil {
				g.Unlock()
				return false, fmt.Errorf("read the checkpoint on shard %q: %w", sh.ID, err)
			}
			callCP = cp
		}
		if callCP > g.Saved() || (!c.journalSynced[i] && callCP > 0) {
			if err := sh.Checkpointed(callCP); err != nil {
				g.Unlock()
				return false, fmt.Errorf("pass the checkpoint on shard %q at LSN %d to the journal: %w", sh.ID, callCP, err)
			}
			if callCP > g.Saved() {
				g.SetSaved(callCP)
			}
			anyFlushed = true
		}
		c.journalSynced[i] = true
		if sh.CommittedLSN() > g.Saved() {
			pendingCommit = true
		}
		g.Unlock()
	}
	if anyFlushed && c.wakeDisk != nil {
		c.wakeDisk()
	}
	if pendingCommit {
		return c.armDue(), nil
	}
	return false, nil
}

func (c *Checkpointer) checkpointShard(sh Shard) (logentry.LSN, error) {
	g := sh.LockApply()
	target := sh.Machine.AppliedLSN()
	if target <= g.Saved() && !sh.Machine.Unflushed() {
		g.Unlock()
		return 0, nil
	}
	fl, err := sh.Machine.Freeze()
	g.Unlock()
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
