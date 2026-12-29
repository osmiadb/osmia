package commithistory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

const (
	trimTaskName = "commit history trim"

	// DefaultPoolSegmentFloor is the minimum member-scaled segment key-byte
	// limit applied when a Pool enforces a node-wide memory limit.
	DefaultPoolSegmentFloor int64 = 16 << 10
)

type poolConfig struct {
	limit    opt.Val[int64]
	mem      *memlimit.Account
	segFloor int64
}

// PoolOption configures a Pool at construction time.
type PoolOption func(*poolConfig)

// WithPoolBudget binds the Pool to the HistoryLimit and one shared
// CommitHistory account of b. A nil Budget or a Budget with no limit disables
// the node-wide limit; an unlimited non-nil Budget still tracks bytes in
// b.Used(memlimit.CommitHistory).
func WithPoolBudget(b *memlimit.Budget) PoolOption {
	return func(cfg *poolConfig) {
		cfg.limit = b.HistoryLimit()
		cfg.mem = b.Account(memlimit.CommitHistory)
	}
}

// WithPoolLimit overrides the node-wide counted heap-byte limit of the Pool.
// Values <= 0 disable the node-wide limit.
func WithPoolLimit(limit int64) PoolOption {
	return func(cfg *poolConfig) {
		if limit > 0 {
			cfg.limit = opt.Some(limit)
			return
		}
		cfg.limit = opt.None[int64]()
	}
}

// WithPoolSegmentFloor overrides the minimum member-scaled segment key-byte
// limit. Values <= 0 use DefaultPoolSegmentFloor.
func WithPoolSegmentFloor(floor int64) PoolOption {
	return func(cfg *poolConfig) {
		if floor > 0 {
			cfg.segFloor = floor
		}
	}
}

// Pool owns the periodic age-trim maintenance task, shared memory-budget
// reservation, and node-wide counted heap-byte cap for all CommitHistory
// instances on one node (every shard replica and RefKV).
//
// Invariants:
//   - Lock order is Pool.mu -> CommitHistory.mu -> memlimit.Account.mu.
//   - relieve never blocks: it acquires Pool.mu and each member's lock with
//     TryLock. So whoever makes a TryLock fail runs relieve after it releases
//     the lock, and no excess stays behind once all locks are free.
//     A member's lock is a historyMutex, whose read and write release run
//     relieve. A holder of Pool.mu other than relieve releases it with
//     unlock. relieve itself repeats when a caller found Pool.mu busy
//     (relieveWanted) since it acquired it. CheckInvariants alone releases its
//     locks without relief, so a relief that meets it waits for the next
//     release.
//   - Victim selection under Pool.mu reads only each member's atomic
//     countedBytes and hasDroppable fields (zero member locks during scan) and
//     breaks ties by lowest registration index.
//   - used equals the sum of countedBytes across all registered members, and
//     mem (when non-nil) tracks the same total via matching Add deltas under
//     each member's CommitHistory.mu (and during Add). A member's current
//     bytes are charged before its lock is released in Add, so no later delta
//     of that member can make used negative.
//   - When limit is Some(cap), segBytes holds max(segFloor, cap/(16*members))
//     so dropping one segment removes a small fraction of one member's share.
//   - Members are stored in a slice and trimmed in registration order so
//     iteration is deterministic.
//   - Every member reads the Pool's monotonic clock. Add adopts h onto
//     p.clk.MonoNow and rebases any previously recorded timestamps so no
//     CommitHistory ever compares clock.Mono readings from two origins.
type Pool struct {
	mu       sync.Mutex
	members  []*CommitHistory
	task     *background.Task
	clk      clock.Clock
	onFail   func(error)
	limit    opt.Val[int64]
	segFloor int64
	trimSpan time.Duration
	mem      *memlimit.Account

	used          atomic.Int64
	segBytes      atomic.Int64
	relieveWanted atomic.Bool

	// The hooks are nil outside the package tests, which set them before any
	// concurrent use. beforeRelieveUnlock runs right before relieve releases
	// mu, beforeReadRelease right before a member's read lock is released, and
	// afterMemberRelease right after Add releases the new member's lock.
	beforeRelieveUnlock func()
	beforeReadRelease   func()
	afterMemberRelease  func()
}

// historyMutex guards one CommitHistory. A Pool never waits for it, so each
// release runs the relief that holding it may have blocked.
type historyMutex struct {
	rw sync.RWMutex
	// pool is written once, under rw.
	pool *Pool
}

func (m *historyMutex) Lock() { m.rw.Lock() }

func (m *historyMutex) TryLock() bool { return m.rw.TryLock() }

func (m *historyMutex) RLock() { m.rw.RLock() }

func (m *historyMutex) Unlock() {
	p := m.pool
	m.rw.Unlock()
	p.relieve()
}

func (m *historyMutex) RUnlock() {
	p := m.pool
	if p != nil && p.beforeReadRelease != nil {
		p.beforeReadRelease()
	}
	m.rw.RUnlock()
	p.relieve()
}

// unlockNoRelieve releases the write lock without relief, for a caller that
// holds Pool.mu or runs relieve itself afterwards.
func (m *historyMutex) unlockNoRelieve() { m.rw.Unlock() }

// runlockNoRelieve releases the read lock without relief, for a read that must
// leave the Pool unchanged. A relief that found the member locked stays owed to
// the next release.
func (m *historyMutex) runlockNoRelieve() { m.rw.RUnlock() }

// NewPool returns a Pool that schedules trim runs on clk and reports task
// errors through onFail.
func NewPool(clk clock.Clock, onFail func(error), opts ...PoolOption) *Pool {
	if clk == nil {
		clk = clock.Real{}
	}
	if onFail == nil {
		onFail = func(error) {}
	}
	cfg := poolConfig{segFloor: DefaultPoolSegmentFloor}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.segFloor <= 0 {
		cfg.segFloor = DefaultPoolSegmentFloor
	}
	trimSpan := SegmentSpan
	if w := historyWindowOverride(); w > 0 {
		trimSpan = max(time.Nanosecond, w/2)
	}
	return &Pool{
		clk:      clk,
		onFail:   onFail,
		limit:    cfg.limit,
		segFloor: cfg.segFloor,
		trimSpan: trimSpan,
		mem:      cfg.mem,
	}
}

// Add registers h with p, switches h to p's monotonic clock (rebasing any
// recorded timestamps onto p.clk.MonoNow), updates the member-scaled segment
// limit, charges h's current counted heap bytes to p, and relieves any excess
// after unlocking.
func (p *Pool) Add(h *CommitHistory) {
	if h == nil {
		return
	}
	p.mu.Lock()
	defer p.unlock()
	if slices.Contains(p.members, h) {
		return
	}
	p.members = append(p.members, h)
	if limit, ok := p.limit.Get(); ok {
		p.segBytes.Store(max(p.segFloor, limit/(16*int64(len(p.members)))))
	}
	h.mu.Lock()
	h.mu.pool = p
	h.setClockLocked(p.clk.MonoNow)
	cur := h.memoryLocked()
	h.countedBytes.Store(cur)
	h.hasDroppable.Store(len(h.segments) > 0 || len(h.pending) > 0)
	p.addUsed(cur)
	h.mu.unlockNoRelieve()
	if p.afterMemberRelease != nil {
		p.afterMemberRelease()
	}
}

// Start registers the Maintenance trim task on ex and schedules its first
// run one trimSpan (SegmentSpan, or half the overridden window) after start so
// opening a node remains quiet.
func (p *Pool) Start(ex *background.Executor) {
	if ex == nil {
		return
	}
	t := ex.Register(trimTaskName, background.Maintenance, p.step, p.onFail)
	p.mu.Lock()
	p.task = t
	p.unlock()
	t.ScheduleAfter(p.trimSpan)
}

// Close stops the periodic trim task if started and releases the shared
// memory reservation.
func (p *Pool) Close() error {
	p.mu.Lock()
	t := p.task
	p.task = nil
	mem := p.mem
	p.unlock()
	var err error
	if t != nil {
		if terr := t.Close(); terr != nil && !errors.Is(terr, context.Canceled) {
			err = fmt.Errorf("close the background task %s: %w", trimTaskName, terr)
		}
	}
	mem.Close()
	return err
}

// Used returns the total counted heap bytes across all registered members.
func (p *Pool) Used() int64 {
	if p == nil {
		return 0
	}
	return p.used.Load()
}

// Limit returns the node-wide counted heap-byte limit of p, if configured.
func (p *Pool) Limit() opt.Val[int64] {
	if p == nil {
		return opt.None[int64]()
	}
	return p.limit
}

// Trim drops expired segments from every registered CommitHistory in order and
// then relieves any remaining node-wide memory excess. Trim itself drops no live
// segment before every member has lost its expired ones. It does not hold mu
// while it waits for a member, so other members relieve their excess meanwhile.
func (p *Pool) Trim() {
	p.mu.Lock()
	members := slices.Clone(p.members)
	// The relief that this hold of mu may block runs at the end, after every
	// member lost its expired segments.
	p.mu.Unlock()
	anyApplied := false
	for _, h := range members {
		h.mu.Lock()
		prev := h.totalSizeLocked()
		h.trimExpiredLocked(h.nowLocked())
		if len(h.segments) > 0 {
			anyApplied = true
		}
		h.finishMutationLocked(prev)
		h.mu.unlockNoRelieve()
	}
	p.relieve()
	if len(members) > 0 && !anyApplied {
		sceneAgeEmptied()
	}
}

// CheckInvariants verifies each registered member's invariants and that used
// equals the sum of all members' counted heap bytes. It only reads: it drops
// nothing and requests no relief. The sum is meaningful only while no member
// changes.
func (p *Pool) CheckInvariants() error {
	p.mu.Lock()
	members := slices.Clone(p.members)
	// unlock would run a relief.
	p.mu.Unlock()
	var total int64
	for i, h := range members {
		h.mu.RLock()
		err := h.checkInvariantsLocked()
		total += h.memoryLocked()
		h.mu.runlockNoRelieve()
		if err != nil {
			return fmt.Errorf("member %d: %w", i, err)
		}
	}
	if got := p.used.Load(); got != total {
		return fmt.Errorf("pool used=%d want %d", got, total)
	}
	return nil
}

func (p *Pool) step(context.Context) (background.Next, error) {
	p.Trim()
	return background.Next{After: p.trimSpan}, nil
}

func (p *Pool) addUsed(delta int64) {
	p.used.Add(delta)
	p.mem.Add(delta)
}

func (p *Pool) overLimit() bool {
	limit, ok := p.limit.Get()
	return ok && p.used.Load() > limit
}

// unlock releases mu and runs the relief that holding it may have blocked.
func (p *Pool) unlock() {
	p.mu.Unlock()
	p.relieve()
}

// relieve drops segments from the largest members without ever blocking on
// Pool.mu or any CommitHistory.mu. relieveWanted is set before TryLock and
// cleared after it succeeds, so a caller that finds mu busy either is seen by
// the holder after it unlocks or changed the state before the holder's scan.
// The holder repeats only for such a caller, so a member that stays locked
// does not make it spin.
func (p *Pool) relieve() {
	if p == nil {
		return
	}
	for p.overLimit() {
		p.relieveWanted.Store(true)
		if !p.mu.TryLock() {
			return
		}
		p.relieveWanted.Store(false)
		for p.overLimit() && p.dropOneLocked() {
		}
		if p.beforeRelieveUnlock != nil {
			p.beforeRelieveUnlock()
		}
		p.mu.Unlock()
		if !p.relieveWanted.Load() {
			return
		}
	}
}

func (p *Pool) dropOneLocked() bool {
	n := len(p.members)
	if n == 0 {
		return false
	}
	limit, ok := p.limit.Get()
	if !ok {
		return false
	}
	fairShare := limit / int64(n)
	var (
		tried     []int
		contended bool
	)
	for {
		bestIdx := -1
		var bestBytes int64
		for i, h := range p.members {
			if slices.Contains(tried, i) || !h.hasDroppable.Load() {
				continue
			}
			used := h.countedBytes.Load()
			if contended && used <= fairShare {
				continue
			}
			if bestIdx < 0 || used > bestBytes {
				bestIdx = i
				bestBytes = used
			}
		}
		if bestIdx < 0 {
			return false
		}
		locked, dropped := p.members[bestIdx].tryDropOneForPool()
		if dropped {
			return true
		}
		if !locked {
			contended = true
		}
		tried = append(tried, bestIdx)
	}
}

func (p *Pool) effectiveSegBytes(shardSeg int64) int64 {
	if p != nil {
		if ps := p.segBytes.Load(); ps > 0 && ps < shardSeg {
			return ps
		}
	}
	return shardSeg
}

// tryDropOneForPool attempts to acquire c.mu without blocking and drop c's
// oldest applied segment, or oldest pending segment if no applied segment
// exists. Caller holds the Pool.mu of c.
func (c *CommitHistory) tryDropOneForPool() (locked, dropped bool) {
	if !c.mu.TryLock() {
		return false, false
	}
	prev := c.totalSizeLocked()
	skipLimited := defectHistoryDropSkipsLimited()
	switch {
	case len(c.segments) > 0:
		c.dropOldestLocked(true, skipLimited)
		dropped = true
	case len(c.pending) > 0:
		c.dropOldestLocked(false, skipLimited)
		dropped = true
	}
	if dropped {
		c.finishMutationLocked(prev)
	}
	c.mu.unlockNoRelieve()
	if dropped {
		scenePoolDropped()
	}
	return true, dropped
}
