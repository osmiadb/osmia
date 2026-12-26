// Package checkpointer coordinates shard checkpoints across a node's State
// Machines and Journals.
//
// Invariants:
//   - Two handles separate control from apply: *Checkpointer exposes Start,
//     Close, Acquire, MarkSnapshotInstalled, Pending, SetDue,
//     TriggerAfterReplay, TriggerNow, and Checkpoint, while Applier exposes
//     only Pending and AfterApply to the journal apply loop.
//   - Each checkpoint follows four steps:
//     1. In Checkpoint and runStageCycle, consume dueAt, amountDue, and
//     timeDue under dueMu, read each shard's CommittedLSN as target, and call
//     Cut so entries <= target sit in sealed CommitLog segments.
//     2. In the background stage loop only, wait for every shard's WaitApplied
//     up to target (or context cancellation) with no lock held and before
//     acquiring turn. Direct Checkpoint calls and AfterApply fallbacks
//     never wait for apply, avoiding cycles with InstallSnapshot (which
//     runs on the apply goroutine and takes turn) and with colbuild (which
//     holds AcquireShard before calling Checkpoint).
//     3. Acquire turn (a single-slot semaphore channel so testing/synctest
//     treats waiting as durable), save uptime, and freeze/flush every shard
//     in parallel.
//     4. Under each shard's apply lock, read CheckpointLSN if the journal has
//     not been synced since New and the shard did not flush, update saved
//     with the LSN returned by Machine.CheckpointLSN (never target), and
//     unlock the apply lock before calling Checkpointed so the apply lock
//     never covers a CommitLog fsync or segment removal. If Checkpointed
//     fails, saved is restored under the apply lock and journalSynced stays
//     false so a later retry reports the LSN again.
//   - Lock ordering is strictly turn -> commitlog.checkpointer.mu, turn ->
//     dueMu, and turn -> shard apply lock. dueMu is a leaf relative to turn.
//     No apply lock or dueMu is held across Cut, WaitApplied, SaveUptime,
//     shard flushes, FlushRef, or Checkpointed.
//   - Because Checkpoint and runStageCycle consume triggers before Cut rather
//     than under turn, any request arriving after Cut and before turn remains
//     set and starts the next checkpoint on the stage without waiting for the
//     timer. The AfterApply fallback acquires turn first before re-checking
//     pending bytes, consuming triggers, and calling Cut, so concurrent
//     waiting shards re-check under turn and do not issue redundant cuts.
//     This cannot deadlock because Checkpoint and runStageCycle do not hold
//     turn across Cut, and Cut never acquires turn, dueMu, or a shard's apply
//     lock.
//   - The background stage marks running = true and ensures stageDone is
//     non-nil under dueMu before unlocking to check pendingBytes, and clears
//     running via setIdleLocked if pendingBytes < Config.Amount skips the
//     cycle, so caughtUp never reports idle while the stage is still
//     evaluating or executing a committed trigger.
//   - The background stage executes checkpoints driven by amountDue, timeDue,
//     and dueAt; its stageDone channel is non-nil whenever running ||
//     amountDue || timeDue. A small Maintenance task ("checkpoint") waits only
//     on dueAt, sets timeDue, and wakes the stage when dueAt arrives.
//   - AfterApply arms dueAt via SetDue without setting amountDue, and sets
//     amountDue and wakes the stage when pending bytes both before and after
//     the apply reach Config.Amount (or when waiting for turn at limitAmounts
//     times Config.Amount drops pending bytes into [amount, limitAmounts*amount)).
//     At limitAmounts times Config.Amount outside startup replay, AfterApply
//     acquires turn, re-checks pending bytes, and runs cut, flush, and notify
//     inline without waiting for apply.
//   - journalSynced tracks whether each shard's durable CheckpointLSN has been
//     reported to the Journal at least once since New (guarded by turn),
//     closing crashes between State Machine flush and ShardLog.Checkpointed on
//     zero-write restarts.
//   - TriggerAfterReplay records each shard's open CommittedLSN when any shard
//     lags its committed log and calls TriggerNow only after every lagging
//     shard replays up to that LSN (or installs a snapshot).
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

const (
	taskName  = "checkpoint"
	stageName = "checkpoint"
)

// limitAmounts is how many times Config.Amount the pending CommitLog bytes
// reach before an apply makes the checkpoint itself.
const limitAmounts = 4

// closedChan is returned by caughtUp when the stage holds no pending or active
// checkpoint work.
var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// Applier is the apply-path handle of a Checkpointer exposed to journalRun.
type Applier interface {
	Pending() int64
	AfterApply(id ids.ShardID, lsn logentry.LSN, pendingBefore int64) error
}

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
	WaitApplied  func(logentry.LSN) <-chan struct{}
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
	Cut           func() error
	SaveUptime    func() error
	FlushRef      func() error
	WakeDisk      func()
	Shards        []Shard
	StopOnFailure func(error)
}

// Checkpointer serializes checkpoints with snapshot installs and schedules
// both amount-driven and time-driven checkpoints on a background stage.
type Checkpointer struct {
	clock         clock.Clock
	executor      *background.Executor
	amount        int64
	interval      time.Duration
	pendingBytes  func() int64
	cut           func() error
	saveUptime    func() error
	flushRef      func() error
	wakeDisk      func()
	stopOnFailure func(error)
	shards        []Shard
	journalSynced []bool

	timer *background.Task
	stage *background.Stage
	wake  chan struct{}
	turn  chan struct{}

	dueMu          sync.Mutex
	dueAt          time.Time
	amountDue      bool
	timeDue        bool
	running        bool
	stageDone      chan struct{}
	waitingReplay  bool
	startupTargets []logentry.LSN

	hooks faultHooks
}

// New constructs a Checkpointer and registers its timer task. Call Start once
// every shard's WaitApplied target is initialized to start the stage loop.
func New(cfg Config) *Checkpointer {
	shards := make([]Shard, len(cfg.Shards))
	copy(shards, cfg.Shards)
	c := &Checkpointer{
		clock:         cfg.Clock,
		executor:      cfg.Executor,
		amount:        cfg.Amount,
		interval:      cfg.Interval,
		pendingBytes:  cfg.PendingBytes,
		cut:           cfg.Cut,
		saveUptime:    cfg.SaveUptime,
		flushRef:      cfg.FlushRef,
		wakeDisk:      cfg.WakeDisk,
		stopOnFailure: cfg.StopOnFailure,
		shards:        shards,
		journalSynced: make([]bool, len(shards)),
		wake:          make(chan struct{}, 1),
		turn:          make(chan struct{}, 1),
	}
	c.timer = cfg.Executor.Register(taskName, background.Maintenance, c.timerStep, cfg.StopOnFailure)
	return c
}

// Start starts the background checkpoint stage. Call it once per Checkpointer.
func (c *Checkpointer) Start() {
	c.stage = c.executor.Stage(stageName, c.loop, c.caughtUp)
}

// Close stops the timer task and the checkpoint stage.
func (c *Checkpointer) Close() error {
	var errs []error
	if err := c.timer.Close(); err != nil && !errors.Is(err, context.Canceled) {
		errs = append(errs, fmt.Errorf("close the background task %s: %w", taskName, err))
	}
	if c.stage != nil {
		if err := c.stage.Stop(); err != nil && !errors.Is(err, context.Canceled) {
			errs = append(errs, fmt.Errorf("stop the background stage %s: %w", stageName, err))
		}
	}
	return errors.Join(errs...)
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
// amount-driven check on the stage, which makes the checkpoint. When both
// reach limitAmounts times the amount and the startup replay is over, it waits
// for the turn and runs cut, flush, and notify inline without waiting for
// apply, unless pending bytes dropped below that limit by then.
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
			c.wakeStage()
			return nil
		}
		release()
		return nil
	}
	c.consumeTriggers()
	if err := c.cut(); err != nil {
		release()
		return fmt.Errorf("cut CommitLog before checkpoint: %w", err)
	}
	armed, err := c.flushAndNotify()
	release()
	if armed {
		c.timer.Wake()
	}
	return err
}

func (c *Checkpointer) ensureActiveLocked() {
	if c.stageDone == nil {
		c.stageDone = make(chan struct{})
	}
}

func (c *Checkpointer) setIdleLocked() {
	c.running = false
	if !c.amountDue && !c.timeDue && c.stageDone != nil {
		close(c.stageDone)
		c.stageDone = nil
	}
}

func (c *Checkpointer) wakeStage() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Checkpointer) caughtUp() <-chan struct{} {
	c.dueMu.Lock()
	defer c.dueMu.Unlock()
	if c.stageDone == nil {
		return closedChan
	}
	return c.stageDone
}

func (c *Checkpointer) setAmountDue() {
	c.dueMu.Lock()
	c.amountDue = true
	c.ensureActiveLocked()
	c.dueMu.Unlock()
}

func (c *Checkpointer) requestAmount() {
	c.setAmountDue()
	c.wakeStage()
}

func (c *Checkpointer) consumeTriggers() {
	c.dueMu.Lock()
	c.dueAt = time.Time{}
	c.amountDue = false
	c.timeDue = false
	if !c.running && c.stageDone != nil {
		close(c.stageDone)
		c.stageDone = nil
	}
	c.dueMu.Unlock()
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
// deadline is currently armed, and wakes the timer task.
func (c *Checkpointer) SetDue() {
	if c.armDue() {
		c.timer.Wake()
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

// TriggerNow schedules an immediate checkpoint on the background stage unless
// an immediate checkpoint is already due and queued.
func (c *Checkpointer) TriggerNow() {
	now := c.clock.Now()
	c.dueMu.Lock()
	if !c.dueAt.IsZero() && !now.Before(c.dueAt) && c.timeDue {
		c.dueMu.Unlock()
		return
	}
	c.dueAt = now
	c.timeDue = true
	c.ensureActiveLocked()
	c.dueMu.Unlock()
	c.wakeStage()
}

func (c *Checkpointer) timerStep(context.Context) (background.Next, error) {
	c.dueMu.Lock()
	due := c.dueAt
	alreadyDue := c.timeDue
	c.dueMu.Unlock()
	if alreadyDue || due.IsZero() {
		return background.Next{}, nil
	}
	if c.clock.Now().Before(due) {
		return background.Next{At: due}, nil
	}
	c.dueMu.Lock()
	if !c.dueAt.IsZero() && !c.clock.Now().Before(c.dueAt) {
		c.timeDue = true
		c.ensureActiveLocked()
		c.dueMu.Unlock()
		c.wakeStage()
		return background.Next{}, nil
	}
	next := c.dueAt
	c.dueMu.Unlock()
	return background.Next{At: next}, nil
}

func (c *Checkpointer) loop(ctx context.Context) error {
	for {
		if err := c.hooks.waitIfHeld(ctx); err != nil {
			c.dueMu.Lock()
			c.setIdleLocked()
			c.dueMu.Unlock()
			return err
		}
		c.dueMu.Lock()
		amountDue := c.amountDue
		timeDue := c.timeDue
		due := c.dueAt
		c.amountDue = false
		c.timeDue = false
		if !amountDue && !timeDue && (due.IsZero() || c.clock.Now().Before(due)) {
			c.setIdleLocked()
			c.dueMu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-c.wake:
				continue
			}
		}
		c.running = true
		c.ensureActiveLocked()
		c.dueMu.Unlock()

		if !timeDue && (due.IsZero() || c.clock.Now().Before(due)) {
			if c.pendingBytes() < c.amount {
				c.dueMu.Lock()
				c.setIdleLocked()
				c.dueMu.Unlock()
				continue
			}
		}

		if err := c.hooks.waitIfHeld(ctx); err != nil {
			c.dueMu.Lock()
			c.setIdleLocked()
			c.dueMu.Unlock()
			return err
		}

		c.dueMu.Lock()
		c.dueAt = time.Time{}
		c.amountDue = false
		c.timeDue = false
		c.dueMu.Unlock()

		armed, err := c.runStageCycle(ctx)
		if armed {
			c.timer.Wake()
		}
		if err != nil {
			c.dueMu.Lock()
			c.setIdleLocked()
			c.dueMu.Unlock()
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return err
			}
			c.stopOnFailure(err)
			return err
		}
		c.dueMu.Lock()
		c.setIdleLocked()
		c.dueMu.Unlock()
	}
}

func (c *Checkpointer) runStageCycle(ctx context.Context) (bool, error) {
	targets := c.readTargets()
	if err := c.cut(); err != nil {
		return false, fmt.Errorf("cut CommitLog before checkpoint: %w", err)
	}
	c.hooks.onAfterCut()
	for i, sh := range c.shards {
		if targets[i] == 0 {
			continue
		}
		ch := sh.WaitApplied(targets[i])
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-ch:
		}
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	release := c.Acquire()
	armed, err := c.flushAndNotify()
	release()
	return armed, err
}

func (c *Checkpointer) readTargets() []logentry.LSN {
	targets := make([]logentry.LSN, len(c.shards))
	for i, sh := range c.shards {
		targets[i] = sh.CommittedLSN()
	}
	return targets
}

// Checkpoint consumes pending triggers, cuts the CommitLog, acquires turn,
// flushes every shard whose AppliedLSN advanced past its saved LSN or whose
// State Machine holds an unflushed batch, flushes the SHARED-table projection
// on the global shard, notifies journals outside applyMu, and re-arms the
// timer if any shard still has committed entries beyond its saved LSN. It
// never waits for apply.
func (c *Checkpointer) Checkpoint() error {
	c.consumeTriggers()
	if err := c.cut(); err != nil {
		return fmt.Errorf("cut CommitLog before checkpoint: %w", err)
	}
	release := c.Acquire()
	armed, err := c.flushAndNotify()
	release()
	if armed {
		c.timer.Wake()
	}
	return err
}

// flushAndNotify runs steps 3 and 4 for a caller that holds turn and reports
// whether it armed dueAt from zero. It never clears triggers and never wakes
// the timer task, so callers wake the timer when it returns true.
func (c *Checkpointer) flushAndNotify() (bool, error) {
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
		savedBefore := g.Saved()
		needNotify := callCP > savedBefore || (!c.journalSynced[i] && callCP > 0)
		saved := savedBefore
		if callCP > savedBefore {
			g.SetSaved(callCP)
			saved = callCP
		}
		g.Unlock()
		if needNotify {
			if err := sh.Checkpointed(callCP); err != nil {
				if saved != savedBefore {
					g2 := sh.LockApply()
					if g2.Saved() == saved {
						g2.SetSaved(savedBefore)
					}
					g2.Unlock()
				}
				return false, fmt.Errorf("pass the checkpoint on shard %q at LSN %d to the journal: %w", sh.ID, callCP, err)
			}
			anyFlushed = true
		}
		c.journalSynced[i] = true
		if sh.CommittedLSN() > saved {
			pendingCommit = true
		}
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
