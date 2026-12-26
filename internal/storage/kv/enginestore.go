package kv

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Options are the options of Open.
type Options struct {
	// OnBroken is the function that the Store calls once when it breaks,
	// with the error that broke it. The task of the Store calls it from the
	// failure function of the task, with no lock of the Store, of the
	// storage engine, or of the executor held, so it may call the Store,
	// also Close. Close calls it when the Store breaks while Close runs, or
	// broke before and did not call it yet. The Store does not call it for
	// a failure while Open runs: Open returns that error. It can be nil.
	OnBroken func(err error)
	// Clock gives the time of the storage engine, and the time of the
	// deadlines of the task of the Store on the executor.
	Clock clock.Clock
	// Timeline selects how erasure timestamps are interpreted and persisted.
	// A nil Timeline behaves as InspectMode.
	Timeline TimelineMode
	// OwnStepSlot, when true, gives the Store its own private 1-slot temp-file
	// step gate instead of sharing Pool's gate while still sharing cache, file
	// pool, pinned budget, memtable limit, and pacer.
	OwnStepSlot bool
	// Group gives the group of a key: the length of the prefix of the key
	// that names its group. The storage engine puts the large values of one
	// group into value files of that group alone. It returns the same
	// length for the same key, from 0 to the length of the key.
	Group func(key []byte) int
	// BeforeFlush is called before each flush, as the package documentation
	// says, with no lock of the Store held. It must not call the Store. It
	// can be nil.
	BeforeFlush func() error
	// AfterFlush is called by each flush after the durable state holds its
	// batches, with the number of the last batch that the durable state
	// holds, as Batches numbers them. The goroutine of the flush calls it
	// with no lock of the Store held, so it may call Batches and
	// DurableApplied. It must not call another method of the Store. A Flush
	// that waits for the batches of the flush returns after the call. It can
	// be nil.
	AfterFlush func(durable uint64)
	// MemoryBudget is the memory that the owner of the Store gives it, in
	// bytes. The cache of blocks takes a part of it. 0 means no budget, and
	// the cache takes the size of the build for no memory limit. The Store
	// does not read the memory limit of the Go runtime. Ignored for the four
	// node-wide limits when Pool is non-nil.
	MemoryBudget int64
	// Pool, when non-nil, shares block_cache_size, open_files_max,
	// background_speed, and pinned_memtable_memory_max across all stores on the
	// Pool, while each store keeps its own LSM structural limits. When nil,
	// Open allocates an internal single-store Pool owned by this EngineStore.
	// The stores on one Pool run on one executor.
	Pool *Pool
	// Executor is the executor of the background work of the Store: the
	// stage of its flushes, and the task of its other steps. It runs on
	// Clock. When it is nil, Open makes one of its own in the free mode on
	// Clock, and Close closes it last.
	Executor *background.Executor

	// fixed, when it is not nil, takes the place of the fixed values of
	// the memory budget, for a test.
	fixed *base.Fixed
	// flushPass, when it is not nil, is called by the stage of the flushes
	// at the start of each pass, while the stage reports that it holds
	// work, for a test that holds a pass there. flushPassEnd, when it is
	// not nil, is called by the stage at the end of each pass, after the
	// stage reports that it caught up, for a test that holds the stage
	// there.
	flushPass, flushPassEnd func()
}

// EngineStore is the Store on the storage engine of this module, as the
// package documentation describes it.
type EngineStore struct {
	e        *engine.Engine
	pool     *Pool
	ownsPool bool
	dir      string
	clock    clock.Clock
	fixed    base.Fixed
	onBroken func(err error)

	// task runs the steps while no frozen memtable waits, and stage the steps
	// while one waits. turn is the place of the task in the queue of the turns
	// of the Pool. stepSlot bounds concurrent temp-file steps across stores.
	executor     *background.Executor
	ownsExecutor bool
	task         *background.Task
	stage        *background.Stage
	turn         *Turn
	stepSlot     *poolStepGate
	taskWaiter   *stepWaiter
	activeLease  atomic.Pointer[stepLease]
	brokenCtx    context.Context
	cancelBroken context.CancelFunc
	liveNow      func() time.Duration
	liveWakeAt   func(remaining time.Duration) time.Time

	// flush owns flush-stage wake scheduling, catch-up signaling, and
	// no-room / View-release retry coordination.
	flush *flushScheduler
	// pace owns urgent-step pacing for this store and routes unheld
	// non-urgent steps to the Pool pacer.
	pace urgentPace
	// metrics owns write-stall duration and per-kind step-byte counters.
	metrics storeMetrics

	// reported is true after the Store called OnBroken. The storage engine
	// keeps whether it broke or closed, and the error that broke it.
	reported atomic.Bool
}

// The kinds of the steps, as the metric of the bytes that the steps write
// names them.
const (
	kindFlush = iota
	kindMergeLevel0
	kindPushDown
	kindRewriteData
	kindRewriteValue
	stepKinds
)

// StepKindNames are the names of the kinds of the steps in the label kind of
// the metric of the bytes that the steps write, in the order of
// EngineStats.StepBytes.
var StepKindNames = [stepKinds]string{"flush", "level0_merge", "push_down", "data_file_rewrite", "value_file_rewrite"}

// kindIndex returns the index of the kind k in StepKindNames, and false for
// no step.
func kindIndex(k engine.StepKind) (int, bool) {
	switch k {
	case engine.StepFlush:
		return kindFlush, true
	case engine.StepMergeLevel0:
		return kindMergeLevel0, true
	case engine.StepPushDown:
		return kindPushDown, true
	case engine.StepRewrite:
		return kindRewriteData, true
	case engine.StepRewriteValue:
		return kindRewriteValue, true
	case engine.StepNone:
	}
	return 0, false
}

var _ Store = (*EngineStore)(nil)

// sceneMemTableFlushed is the scene of a flush of a memtable that a Write
// froze because it was full, while no call of Flush or Freeze asked for it.
const sceneMemTableFlushed = "memtable_flushed"

// closedChan is a closed channel, which flushCaughtUp returns when the stage
// holds no work.
var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// Open opens the Store in the directory dir on fsys, and makes the directory
// when it does not exist. A Store that opens finds every batch that a Flush
// or a Close made durable before. The size of the cache of blocks comes from
// o.MemoryBudget. The Store registers its task and starts its stage on the
// executor, and closes them at Close. Only one Store can be open on a
// directory at a time.
func Open(fsys vfs.FS, dir string, o Options) (*EngineStore, error) {
	if o.Clock == nil || o.Group == nil {
		return nil, fmt.Errorf("open the key-value store in %s: the options have no clock or no function for the groups of the keys", dir)
	}
	fixed := base.LoadFixed(o.MemoryBudget)
	if o.fixed != nil {
		fixed = *o.fixed
	}
	pool := o.Pool
	ownsPool := false
	if pool != nil {
		if pool.closed.Load() {
			return nil, fmt.Errorf("open the key-value store in %s: the shared pool is closed", dir)
		}
		fixed.BlockCacheSize = pool.fixed.BlockCacheSize
		fixed.OpenFilesMax = pool.fixed.OpenFilesMax
		fixed.BackgroundSpeed = pool.fixed.BackgroundSpeed
		fixed.PinnedMemtableMemoryMax = pool.fixed.PinnedMemtableMemoryMax
	} else {
		pool = newPool(fixed, nil, nil)
		ownsPool = true
	}
	var engineTimeline engine.TimelineMode
	if o.Timeline != nil {
		engineTimeline = o.Timeline.engineMode()
	}
	stepSlot := pool.steps
	if o.OwnStepSlot {
		stepSlot = newPoolStepGate()
	}
	brokenCtx, cancelBroken := context.WithCancel(context.Background())
	openOK := false
	defer func() {
		if !openOK {
			cancelBroken()
		}
	}()
	s := &EngineStore{
		pool: pool, ownsPool: ownsPool,
		dir: dir, clock: o.Clock, fixed: fixed, onBroken: o.OnBroken,
		stepSlot:     stepSlot,
		brokenCtx:    brokenCtx,
		cancelBroken: cancelBroken,
		flush:        newFlushScheduler(fixed.RoomRetryInterval, o.flushPass, o.flushPassEnd),
		pace:         newUrgentPace(fixed.BackgroundSpeed, pool.pacer),
		metrics:      newStoreMetrics(o.Clock),
	}
	if live, ok := engineTimeline.(engine.LiveTimeline); ok {
		s.liveNow = live.Now
		s.liveWakeAt = live.WakeAt
	}
	e, err := engine.Open(engine.Options{
		FS: fsys, Dir: dir, Fixed: fixed, Group: o.Group, Clock: o.Clock,
		Timeline:    engineTimeline,
		AcquireStep: s.acquireStep,
		ReleaseStep: s.releaseActiveStep,
		OnBroken:    s.brokenBy,
		Wake:        s.flush.signalWake,
		OnStall:     s.metrics.startStall,
		BeforeFlush: o.BeforeFlush,
		AfterFlush:  o.AfterFlush,
		Helped:      s.helped,
		Pool:        pool.ep,
	})
	if err != nil {
		if ownsPool {
			err = errors.Join(err, pool.Close())
		}
		return nil, fmt.Errorf("open the key-value store in %s: %w", dir, err)
	}
	s.e = e
	s.executor = o.Executor
	if s.executor == nil {
		s.executor, s.ownsExecutor = background.New(background.Options{Clock: o.Clock}), true
	}
	s.task = s.executor.Register("kv store "+dir, background.Maintenance, s.step, s.stepFailed)
	s.taskWaiter = &stepWaiter{wake: s.task.Wake}
	s.turn = pool.Turn(s.task.Wake)
	s.stage = s.executor.Stage("kv flush "+dir, s.flushLoop, s.flush.caughtUp)
	// The state that the Store opens on can hold steps, or a time at which
	// one starts, such as the rewrite of a file that a range deletion
	// narrowed before a Close. Then the task plans them.
	if p, err := e.Plan(); err != nil || p.Kind != engine.StepNone || !p.Rewrite.IsZero() {
		s.task.Wake()
	}
	openOK = true
	return s, nil
}

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// brokenBy is the function that the storage engine calls once, from the
// goroutine that broke it, which can hold a lock of the storage engine,
// after the channel Broken of the engine closed: the stage sees that
// channel, and ends. It wakes the task, whose failure function calls
// OnBroken. It does not wait.
func (s *EngineStore) brokenBy(error) {
	s.cancelBroken()
	if s.task != nil {
		s.task.Wake()
	}
}

// Broken returns the error that broke the Store, or nil. The Store breaks
// at once when a write, a step, or a read fails, also before it calls
// OnBroken.
func (s *EngineStore) Broken() error { return s.e.Failure() }

// report calls OnBroken with err, the error that broke the Store, once. The
// caller holds no lock.
func (s *EngineStore) report(err error) {
	if s.onBroken == nil || skipReport || !s.reported.CompareAndSwap(false, true) {
		return
	}
	s.onBroken(err)
}

// stepFailed is the failure function of the task: a step of the task fails
// only when the Store broke, with the error that broke it. It calls
// OnBroken.
func (s *EngineStore) stepFailed(err error) {
	if broke := s.e.Failure(); broke != nil {
		err = broke
	}
	s.report(err)
}

// acquireStep acquires a private lease closure without mutating activeLease,
// so concurrent Engine.help callers can wait and release independently.
func (s *EngineStore) acquireStep(wait bool, brokenCtx context.Context) func() {
	var (
		l  *stepLease
		ok bool
	)
	if wait {
		l, ok = s.stepSlot.waitFlush(context.Background(), brokenCtx)
	} else {
		l, ok = s.stepSlot.tryAcquire()
	}
	if !ok {
		return nil
	}
	return l.release
}

func (s *EngineStore) releaseActiveStep() {
	if l := s.activeLease.Swap(nil); l != nil {
		l.release()
	}
}

func (s *EngineStore) wakeAtDeadline(at time.Time) time.Time {
	if at.IsZero() || s.liveNow == nil || s.liveWakeAt == nil {
		return time.Time{}
	}
	rem := at.Sub(base.UptimeOrigin()) - max(0, s.liveNow())
	return s.liveWakeAt(rem)
}

// step is the step of the task. It runs one step of the storage engine
// while no frozen memtable waits, as the package documentation says, and
// returns when the task has work again. It returns the error that broke
// the Store.
func (s *EngineStore) step(context.Context) (background.Next, error) {
	p, err := s.e.Plan()
	if err != nil {
		s.stepSlot.leaveTask(s.taskWaiter)
		s.turn.Leave()
		return background.Next{}, err
	}
	switch {
	case p.Frozen:
		s.stepSlot.leaveTask(s.taskWaiter)
		s.turn.Leave()
		next, wakeStage := s.flush.retryAction(s.executor.Elapsed())
		if wakeStage {
			s.flush.signalWake()
		}
		return next, nil
	case p.Kind == engine.StepNone:
		s.stepSlot.leaveTask(s.taskWaiter)
		s.turn.Leave()
		return background.Next{At: s.wakeAtDeadline(p.Rewrite)}, nil
	}
	var lease *stepLease
	heldTurn := false
	if p.Urgent {
		s.turn.Leave()
		var ok bool
		lease, ok = s.stepSlot.claimTask(s.taskWaiter, stepPrioUrgent)
		if !ok {
			return background.Next{}, nil
		}
	} else {
		now := s.executor.Elapsed()
		if rest := s.pace.remaining(now); rest > 0 {
			s.stepSlot.leaveTask(s.taskWaiter)
			s.turn.Leave()
			return background.Next{After: rest}, nil
		}
		var ok bool
		lease, ok = s.stepSlot.claimTask(s.taskWaiter, stepPrioNormal)
		if !ok {
			s.turn.Leave()
			return background.Next{}, nil
		}
		if ok, rest := s.turn.Claim(now); !ok {
			lease.release()
			return background.Next{After: rest}, nil
		}
		heldTurn = true
	}
	s.activeLease.Store(lease)
	seen := s.flush.seenReleases()
	r, err := s.e.StepIfRoomWhile(false)
	s.activeLease.Store(nil)
	lease.release()
	if heldTurn {
		var bytes uint64
		if err == nil && r.Ran() && !stepWasUrgent(r) {
			bytes = r.Read + r.Written
		}
		s.turn.Done(s.executor.Elapsed(), bytes)
	}
	switch {
	case err != nil:
		return background.Next{}, err
	case r.NoRoom:
		if s.flush.roomFreed(seen) {
			return background.Next{More: true}, nil
		}
		return background.Next{After: s.fixed.RoomRetryInterval}, nil
	case r.Ran():
		s.ran(r, heldTurn)
	}
	return background.Next{More: true}, nil
}

// stepWasUrgent reports whether the step r runs with no pace: a flush, or a
// step of RowUrgent or RowSlices of the order of the steps.
func stepWasUrgent(r engine.Result) bool {
	return r.Kind == engine.StepFlush || r.Row == engine.RowUrgent || r.Row == engine.RowSlices
}

// ran records the pace of the step r that ran: an urgent step paces the
// next step of the store that is not urgent, and another step that did not
// hold the turn, as held says, paces the steps of the Pool.
func (s *EngineStore) ran(r engine.Result, held bool) {
	if r.Kind == engine.StepFlush && r.Full {
		testport.Scene(sceneMemTableFlushed)
	}
	s.pace.record(s.executor.Elapsed(), r, held)
}

// helped is the function Helped of the storage engine: it paces the step
// r that a Write of another store on the Pool ran on the store, and wakes
// the task, which plans the steps after it. It does not wait.
func (s *EngineStore) helped(r engine.Result) {
	s.ran(r, false)
	s.task.Wake()
}

// flushLoop is the loop of the stage. After each wake, it runs the steps
// while a frozen memtable waits for its flush, with no pace, until ctx ends
// or the Store breaks. The task reports the break. It waits for a wake
// before each pass, also before the first: a memtable freezes only in a
// call that wakes the stage, and a pass that no wake asked for would report
// work that the stage does not hold.
func (s *EngineStore) flushLoop(ctx context.Context) error {
	for {
		//detcheck:allow the stage of the flushes waits for its next wake, the break, or its stop
		select {
		case <-s.flush.wakeCh():
		case <-s.e.Broken():
		case <-ctx.Done():
			return nil
		}
		s.flush.beginPass()
		ran, err := s.flushSteps(ctx)
		// The task gets the work that the steps left before the stage
		// reports that it caught up, so that a wait for a quiet executor
		// sees the work in one of the two.
		if ran || err != nil {
			s.task.Wake()
		}
		s.flush.endPass()
		if err != nil {
			return nil
		}
	}
}

// flushSteps runs the steps while a frozen memtable waits for its flush, and
// reports whether one ran. When the disk has no room for a step, it keeps
// the time at which the task wakes it, and wakes the task. It returns the
// error that broke the Store.
func (s *EngineStore) flushSteps(ctx context.Context) (bool, error) {
	ran := false
	for {
		p, err := s.e.Plan()
		if err != nil {
			return ran, err
		}
		if !p.Frozen {
			return ran, nil
		}
		lease, ok := s.stepSlot.waitFlush(ctx, s.brokenCtx)
		if !ok {
			return ran, nil
		}
		s.activeLease.Store(lease)
		seen := s.flush.seenReleases()
		r, err := s.e.StepIfRoomWhile(true)
		s.activeLease.Store(nil)
		lease.release()
		if err != nil {
			return ran, err
		}
		if r.NoRoom {
			if s.flush.markNoRoom(s.executor.Elapsed(), seen) {
				continue
			}
			s.task.Wake()
			return ran, nil
		}
		s.flush.clearNoRoom()
		if !r.Ran() {
			return ran, nil
		}
		ran = true
		s.ran(r, false)
	}
}

// storeErr returns ErrClosed in place of the error of a call of the storage
// engine for a closed engine. The storage engine returns that error first
// after Close, also after a break.
func storeErr(err error) error {
	if errors.Is(err, engine.ErrClosed) {
		return ErrClosed
	}
	return err
}

func (s *EngineStore) Get(key []byte) ([]byte, bool, error) {
	v, ok, err := s.e.Get(key)
	return v, ok, storeErr(err)
}

func (s *EngineStore) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return storeErr(s.e.Scan(rangeOf(lower, upper), fn))
}

func (s *EngineStore) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return storeErr(s.e.ScanReverse(rangeOf(lower, upper), fn))
}

// rangeOf returns the range of the storage engine from lower up to upper. A
// nil upper is after every key.
func rangeOf(lower, upper []byte) base.Range {
	r := base.Range{Lower: lower, Upper: base.NoUpper()}
	if upper != nil {
		r.Upper = base.UpperAt(upper)
	}
	return r
}

// Write gives the writes of b to the storage engine as one batch. It waits
// while a memtable waits for its flush and the active memtable is full. A
// Write that waits when the Store breaks returns the error that broke it.
// The storage engine keeps the large values of b and its applied record, and
// b never changes them. Write is ReserveWrite, and then Insert of the
// Reservation with no function for the durability.
func (s *EngineStore) Write(b *Batch) error {
	if len(b.ops) == 0 && b.applied == nil {
		return storeErr(s.e.Err())
	}
	ops, err := s.engineOps(b)
	if err != nil {
		return err
	}
	return storeErr(s.e.Write(ops, b.applied))
}

// engineOps returns the operations of b for the storage engine.
func (s *EngineStore) engineOps(b *Batch) ([]memtable.Op, error) {
	ops := make([]memtable.Op, 0, len(b.ops))
	for i := range b.ops {
		o := &b.ops[i]
		switch o.kind {
		case opSet:
			ops = append(ops, memtable.Set(b.keyOf(o), b.valueOf(o)))
		case opDelete:
			ops = append(ops, memtable.Delete(b.keyOf(o)))
		case opDeleteRange:
			ops = append(ops, memtable.DeleteRangeElapsed(rangeOf(b.keyOf(o), b.endOf(o)), o.elapsed))
		default:
			return nil, fmt.Errorf("write a batch to the key-value store in %s: the write %d of the batch has the kind %d, which is not a kind", s.dir, i, o.kind)
		}
	}
	return ops, nil
}

// Reservation is the room of the next batch of a Store, which ReserveWrite
// returns. While it is open, no other write of the Store runs. The caller
// ends it with Insert or with Release.
type Reservation struct {
	s *EngineStore
	r *engine.Reservation
}

// ReserveWrite waits until the Store has room for the next batch, as Write
// does, and returns a Reservation of that room. Every wait of a write is in
// ReserveWrite: Insert never waits for a flush. So an owner whose readers
// take a lock that it holds around Insert takes that lock only after
// ReserveWrite returned, and never calls ReserveWrite or Write while it holds
// that lock. A ReserveWrite that waits when the Store breaks returns the
// error that broke it.
func (s *EngineStore) ReserveWrite() (Reservation, error) {
	r, err := s.e.ReserveWrite()
	if err != nil {
		return Reservation{}, storeErr(err)
	}
	return Reservation{s: s, r: r}, nil
}

// Insert gives the writes of b to the storage engine as one batch, in the
// room of r, and ends r. It never waits. When it returns nil, the flush that
// makes the batch durable calls onDurable after the durable state holds the
// batch, and before AfterFlush, from the goroutine of the flush with no lock
// of the Store held: a Flush, a WaitFlushed, or a Close that waits for the
// batch returns after the call. onDurable may call Batches, Unflushed, and
// DurableApplied, and no other method of the Store. When Insert fails, or
// the Store breaks before that flush, no one calls onDurable, and the caller
// keeps what it releases. onDurable can be nil.
func (r Reservation) Insert(b *Batch, onDurable func()) error {
	ops, err := r.s.engineOps(b)
	if err != nil {
		r.r.Release()
		return err
	}
	return storeErr(r.r.Insert(ops, b.applied, onDurable))
}

// Release ends r with no batch. It does nothing after Insert or Release, or
// on the zero Reservation, so a caller may defer it.
func (r Reservation) Release() {
	if r.r != nil {
		r.r.Release()
	}
}

func (s *EngineStore) Applied() ([]byte, error) {
	rec, err := s.e.Applied()
	return rec, storeErr(err)
}

// Batches returns the number of the last batch that a Write finished, and
// the number of the last batch that the durable state holds. The batches
// of an open have the numbers 1, 2, 3, and so on, in the order of their
// Writes, so both are 0 before the first batch. An owner that is the only
// writer reads the number of its own batch right after its Write.
func (s *EngineStore) Batches() (written, durable uint64) { return s.e.Batches() }

// Unflushed reports whether a batch that a Write finished waits for the end
// of the flush that makes it durable: its calls of onDurable and of
// AfterFlush. It stays true while those calls run, also when Batches already
// reports the batch durable, so an owner that flushes when it is true
// waits for them, as Flush does.
func (s *EngineStore) Unflushed() bool { return s.e.Unflushed() }

// DurableApplied returns the applied record of the durable state: the record
// of the last batch that a flush made durable, or nil when there is none.
func (s *EngineStore) DurableApplied() ([]byte, error) {
	rec, err := s.e.DurableApplied()
	return rec, storeErr(err)
}

// Freeze freezes the active memtable, so that the stage flushes it, and
// does not wait for the flush. Flush is Freeze, and then a wait
// until DurableApplied returns the applied record of each batch that a Write
// made before.
func (s *EngineStore) Freeze() error {
	return storeErr(s.e.Freeze())
}

// WaitFlushed waits until each batch up to the number batch, as Batches
// numbers the batches, is durable, and AfterFlush of its flush returned. It
// freezes no memtable: the caller called Freeze after the Write of that
// batch, so that the stage flushes it with no other write. It may run at the
// same time as a Write, so an owner can wait for a checkpoint with no stop
// of the writes. A WaitFlushed that waits when the Store breaks returns the
// error that broke it.
func (s *EngineStore) WaitFlushed(batch uint64) error {
	return storeErr(s.e.WaitFlushed(batch))
}

// Flush freezes the active memtable and waits until the stage flushed it, so that each batch that a Write made before is durable, and AfterFlush of the flush returned. A
// Flush that waits when the Store breaks returns the error that broke it.
func (s *EngineStore) Flush() error {
	return storeErr(s.e.Flush())
}

func (s *EngineStore) View() (View, error) {
	snap, err := s.e.View()
	if err != nil {
		return nil, storeErr(err)
	}
	return &engineView{s: s, snap: snap}, nil
}

// DurableCopy is a hold of the durable state of an EngineStore: the bytes of
// its manifest, and the names and the sizes of the files in the directory of
// the Store that the manifest names. Until Release, the files stay on the
// disk, also when later flushes and steps replace them. The manifest file
// itself does not stay: the next switch of the durable state removes it, so
// a copy of the directory writes Manifest under ManifestName.
//
// A directory that holds the manifest under its name and each file of Files
// opens at the durable state of the copy.
type DurableCopy struct {
	// ManifestName is the name of the manifest in the directory.
	ManifestName string
	// Manifest is the manifest. The caller must not change it.
	Manifest []byte
	// Applied is the applied record of the durable state, or nil when it has
	// none. The caller must not change it.
	Applied []byte
	// Files are the data files and the value files that the manifest names,
	// in the order of their names.
	Files []CopyFile
	c     *manifest.Copy
}

// CopyFile is a file of a DurableCopy.
type CopyFile struct {
	// Name is the name of the file in the directory of the Store.
	Name string
	// Size is the size of the file in bytes.
	Size int64
}

// FileSum returns the SHA-256 of the bytes of the file name of a DurableCopy,
// which is the name of the file. ok is false when name is not the name of a
// data file or a value file.
func FileSum(name string) (sum [sha256.Size]byte, ok bool) {
	n, ok := base.ParseFileName(name)
	return n.Sum(), ok
}

// IsManifestName reports whether name is the name of a manifest, as the
// ManifestName of a DurableCopy is.
func IsManifestName(name string) bool {
	_, ok := manifest.ParseName(name)
	return ok
}

// HoldAttempt is the sealed result of EngineStore.FreezeHold.
type HoldAttempt interface {
	isHoldAttempt()
}

// FrozenHold is an armed durable-copy hold returned by FreezeHold. Wait blocks
// outside caller locks until the frozen batch sequence is durable and returns
// its DurableCopy.
type FrozenHold struct {
	h *engine.FlushHold
}

func (*FrozenHold) isHoldAttempt() {}

// FlushBusy reports that a frozen memtable already awaits flush while the
// active memtable holds unflushed batches. Wait blocks outside caller locks
// until that flush finishes so the caller can retry FreezeHold.
type FlushBusy struct {
	b engine.FlushBusy
}

func (FlushBusy) isHoldAttempt() {}

// Wait blocks until the in-flight frozen memtable finishes flushing, the Store
// closes or breaks, or ctx is canceled.
func (b FlushBusy) Wait(ctx context.Context) error {
	return storeErr(b.b.Wait(ctx))
}

// FreezeHold freezes the active memtable and arms a manifest hold at the
// current batch sequence, or returns FlushBusy when a frozen memtable already
// awaits flush and the active memtable is non-empty.
func (s *EngineStore) FreezeHold() (HoldAttempt, error) {
	attempt, err := engine.ArmHoldAtFlush(s.e)
	if err != nil {
		return nil, storeErr(err)
	}
	switch a := attempt.(type) {
	case *engine.FlushHold:
		return &FrozenHold{h: a}, nil
	case engine.FlushBusy:
		return FlushBusy{b: a}, nil
	default:
		return nil, fmt.Errorf("unexpected flush hold attempt %T", attempt)
	}
}

// WaitForHoldSlot blocks until either no frozen memtable awaits flush
// (returning true) or the active memtable is not full (returning false). It
// returns an error only when the Store closes or breaks.
func (s *EngineStore) WaitForHoldSlot() (canArm bool, err error) {
	canArm, err = engine.WaitForHoldSlot(s.e)
	return canArm, storeErr(err)
}

// Wait waits until the frozen batch sequence is durable and reported, and
// returns its pinned DurableCopy.
func (h *FrozenHold) Wait(ctx context.Context) (*DurableCopy, error) {
	c, err := h.h.Wait(ctx)
	if err != nil {
		return nil, storeErr(err)
	}
	return durableCopyOf(c), nil
}

// Cancel cancels the armed hold and releases any unreturned copy. A second
// Cancel does nothing.
func (h *FrozenHold) Cancel() error {
	return storeErr(h.h.Cancel())
}

// HoldDurable returns a hold of the durable state of the Store. The caller
// releases it.
func (s *EngineStore) HoldDurable() (*DurableCopy, error) {
	c, err := s.e.HoldCopy()
	if err != nil {
		return nil, storeErr(err)
	}
	return durableCopyOf(c), nil
}

func durableCopyOf(c *manifest.Copy) *DurableCopy {
	dc := &DurableCopy{ManifestName: manifest.Name(c.Generation()), Manifest: c.Manifest, c: c}
	if rec, ok := c.Applied(); ok {
		dc.Applied = rec
	}
	for _, f := range c.Files {
		dc.Files = append(dc.Files, CopyFile{Name: f.Name.String(), Size: int64(f.Size)})
	}
	return dc
}

// Release ends the hold of the copy. The files that only the copy kept
// leave the disk. A second Release does nothing.
func (c *DurableCopy) Release() error { return c.c.Release() }

// Close makes each batch durable, as Flush does, and closes the Store and
// each View of it. It closes the task and the stage first, and runs the
// flushes itself. After the Store broke, it flushes nothing, and returns
// the error that broke the Store. OnBroken may call Close: the task is not
// in a step then, and the stage ends at the break. A second Close returns
// ErrClosed: the storage engine keeps that it closed.
func (s *EngineStore) Close() error {
	if errors.Is(s.e.Err(), engine.ErrClosed) {
		return ErrClosed
	}
	err := s.task.Close()
	s.stepSlot.leaveTask(s.taskWaiter)
	s.turn.Leave()
	err = errors.Join(err, s.stage.Stop())
	err = errors.Join(err, s.e.Close())
	s.cancelBroken()
	if s.ownsPool {
		err = errors.Join(err, s.pool.Close())
	}
	var xerr error
	if s.ownsExecutor {
		xerr = s.executor.Close()
	}
	if broke := s.e.Failure(); broke != nil {
		s.report(broke)
		if xerr != nil {
			return errors.Join(broke, xerr)
		}
		return broke
	}
	err = errors.Join(err, xerr)
	if errors.Is(err, engine.ErrClosed) {
		return ErrClosed
	}
	if err != nil {
		return fmt.Errorf("close the key-value store in %s: %w", s.dir, err)
	}
	return nil
}

// StepBytesMax returns the most bytes that a step of the storage engine may
// write on its current levels. The threshold of the free space at which the
// owner of the Store refuses writes holds this amount, so that each step can
// start.
func (s *EngineStore) StepBytesMax() int64 { return s.e.StepBytesMax() }

// EngineStats are the numbers of the metrics of the Store.
type EngineStats struct {
	// WriteBufferBytes is the memory of the active memtable and of the
	// memtable that waits for its flush, and WriteBufferRangeDeletions the
	// number of the range deletions of the active memtable.
	WriteBufferBytes          int64
	WriteBufferRangeDeletions int64
	// WriteStall is the time for which Writes waited for a flush, since the
	// open.
	WriteStall time.Duration
	// Level0Runs is the number of the runs of level 0.
	Level0Runs int
	// MergePendingBytes is the sum of the bytes by which each level from 1
	// to 5 is larger than its target.
	MergePendingBytes uint64
	// ExtraSlices is the number of the slices beyond one for each data file.
	ExtraSlices int64
	// ManifestBytes is the size of the manifest.
	ManifestBytes int
	// StepBytes are the bytes that the steps wrote since the open, by the
	// kinds of StepKindNames.
	StepBytes [stepKinds]uint64
	// PinnedMemoryBytes is the memory of the memtables that only Views
	// keep, and PinnedDiskBytes the bytes of the files that only Views keep.
	PinnedMemoryBytes, PinnedDiskBytes int64
	// CacheBytes is the memory of the cache of blocks, and OpenFiles the
	// number of the open files.
	CacheBytes int64
	OpenFiles  int
	// DeletedDataFiles is the number of the files that hold the data of a
	// deleted range and wait for their rewrite, and DeletedDataOldestAge the
	// age of the oldest such deletion, or 0 when there is none.
	// UnverifiedOldestAge is the age since the oldest verification time of a
	// data or value file, or 0 when there is none.
	DeletedDataFiles     int
	DeletedDataOldestAge time.Duration
	UnverifiedOldestAge  time.Duration
	// ValueGarbageBytes is the bytes of the values of the value files that
	// no reference refers to, by the estimate of the manifest.
	ValueGarbageBytes uint64
	// DataFiles and ValueFiles are the numbers of the files of the state.
	DataFiles, ValueFiles int
}

// Stats returns the numbers of the metrics of the Store. The age of the
// oldest deletion is on the clock of the Store.
func (s *EngineStore) Stats() (EngineStats, error) {
	st, err := s.e.Stats()
	if err != nil {
		return EngineStats{}, storeErr(err)
	}
	out := EngineStats{
		WriteBufferBytes: st.MemtableBytes, WriteBufferRangeDeletions: st.RangeDeletions,
		Level0Runs:        st.Level0Runs,
		MergePendingBytes: st.MergePendingBytes, ExtraSlices: st.ExtraSlices, ManifestBytes: st.ManifestBytes,
		PinnedMemoryBytes: st.PinnedMemory, PinnedDiskBytes: st.PinnedDisk,
		CacheBytes: st.CacheBytes, OpenFiles: st.OpenFiles,
		DeletedDataFiles: st.DeletedFiles, ValueGarbageBytes: st.ValueGarbageBytes,
		DataFiles: st.DataFiles, ValueFiles: st.ValueFiles,
	}
	s.metrics.applyTo(&out)
	for kind, n := range st.Written {
		if i, ok := kindIndex(engine.StepKind(kind)); ok {
			out.StepBytes[i] = n
		}
	}
	var now time.Time
	if s.liveNow != nil {
		now = base.UptimeOrigin().Add(max(0, s.liveNow()))
	} else {
		now = s.clock.Now()
	}
	if !st.DeletedOldest.IsZero() {
		out.DeletedDataOldestAge = max(now.Sub(st.DeletedOldest), 0)
	}
	if !st.UnverifiedOldest.IsZero() && s.liveNow != nil {
		out.UnverifiedOldestAge = max(now.Sub(st.UnverifiedOldest), 0)
	}
	return out, nil
}

// engineView is a View on a snapshot of the storage engine.
type engineView struct {
	s    *EngineStore
	snap *engine.Snapshot
}

func (v *engineView) Get(key []byte) ([]byte, bool, error) {
	val, ok, err := v.snap.Get(key)
	return val, ok, storeErr(err)
}

func (v *engineView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return storeErr(v.snap.Scan(rangeOf(lower, upper), fn))
}

func (v *engineView) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return storeErr(v.snap.ScanReverse(rangeOf(lower, upper), fn))
}

func (v *engineView) Cursor() (cursor.RangeCursor, error) {
	c, err := v.snap.Cursor()
	if err != nil {
		return nil, storeErr(err)
	}
	return &engineCursor{c: c}, nil
}

// engineCursor is a Cursor on a snapshot of the storage engine.
type engineCursor struct {
	c *engine.Cursor
}

func (c *engineCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return storeErr(c.c.Scan(rangeOf(lower, upper), fn))
}

func (c *engineCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return storeErr(c.c.ScanReverse(rangeOf(lower, upper), fn))
}

func (c *engineCursor) Close() error { return storeErr(c.c.Close()) }

func (v *engineView) Applied() ([]byte, error) {
	rec, err := v.snap.Applied()
	return rec, storeErr(err)
}

// Close releases the snapshot, which removes the files that only it kept.
// When a step waits for room on the disk, it wakes the task, and the stage
// when the stage waits for room: the free space can let the step start.
func (v *engineView) Close() error {
	err := v.snap.Close()
	s := v.s
	wakeTask, wakeStage := s.flush.viewClosed()
	if wakeTask {
		s.task.Wake()
	}
	if wakeStage {
		s.flush.signalWake()
	}
	return storeErr(err)
}
