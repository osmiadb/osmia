package kv

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Options are the options of Open.
type Options struct {
	// OnBroken is the function that the Store calls once when it breaks,
	// with the error that broke it. The owner goroutine of the Store calls
	// it with no lock of the Store or of the storage engine held, so it may
	// call the Store, also Close. Close calls it when the Store breaks while
	// Close runs. The Store does not call it for a failure while Open runs:
	// Open returns that error. It can be nil.
	OnBroken func(err error)
	// Clock gives the time of the storage engine, and the timers on which
	// the owner goroutine waits, through clock.NewTimer.
	Clock clock.Clock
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
	// can return before the call. It can be nil.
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
	Pool *Pool
	// Executor is the executor of the background work of the Store. When
	// it is nil, Open makes one of its own in the free mode, and Close
	// closes it.
	Executor *background.Executor

	// fixed, when it is not nil, takes the place of the fixed values of
	// the memory budget, for a test.
	fixed *base.Fixed
	// stepped makes the owner goroutine run steps only when a test asks
	// for them, through step.
	stepped bool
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

	// executor is the executor of Options. ownsExecutor is true when Open
	// made it.
	executor     *background.Executor
	ownsExecutor bool

	// writeMu lets one Write at a time use ops, the operations of a batch
	// for the storage engine.
	writeMu sync.Mutex
	ops     []memtable.Op

	// wake gets a value when a Write froze a memtable or asked for a freeze,
	// and at each Freeze and Flush. released gets a value at the Close of
	// each View. Both hold one value at most, so that a send never waits.
	wake, released chan struct{}
	// broken is closed when the storage engine breaks, and err holds the
	// error that broke it.
	broken     chan struct{}
	brokenOnce sync.Once
	err        atomic.Pointer[error]
	// reported is true after the Store called OnBroken.
	reported atomic.Bool
	// quit is closed by Close, and done when the owner goroutine returns.
	quit, done chan struct{}
	closed     atomic.Bool
	// steps takes the steps that a test asks for, when the options ask for
	// steps.
	steps chan chan error

	// stalled is the time in nanoseconds for which Writes waited for a
	// flush, and stepBytes the bytes that the steps wrote, by their kinds.
	stalled   atomic.Int64
	stepBytes [stepKinds]atomic.Uint64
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

// Open opens the Store in the directory dir on fsys, and makes the directory
// when it does not exist. A Store that opens finds every batch that a Flush
// or a Close made durable before. The size of the cache of blocks comes from
// o.MemoryBudget. The Store starts its owner goroutine,
// which ends at Close, and after the Store broke. Only one Store can be open
// on a directory at a time.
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
		pool = newPool(fixed)
		ownsPool = true
	}
	s := &EngineStore{
		pool: pool, ownsPool: ownsPool,
		dir: dir, clock: o.Clock, fixed: fixed, onBroken: o.OnBroken,
		wake: make(chan struct{}, 1), released: make(chan struct{}, 1),
		broken: make(chan struct{}), quit: make(chan struct{}), done: make(chan struct{}),
	}
	if o.stepped {
		s.steps = make(chan chan error)
	}
	e, err := engine.Open(engine.Options{
		FS: fsys, Dir: dir, Fixed: fixed, Group: o.Group, Clock: o.Clock,
		OnBroken:    s.brokenBy,
		Wake:        func() { signal(s.wake) },
		OnStall:     s.stall,
		BeforeFlush: o.BeforeFlush,
		AfterFlush:  o.AfterFlush,
		Pool:        pool.ep,
	})
	if err != nil {
		if ownsPool {
			_ = pool.Close()
		}
		return nil, fmt.Errorf("open the key-value store in %s: %w", dir, err)
	}
	s.e = e
	s.executor = o.Executor
	if s.executor == nil {
		s.executor, s.ownsExecutor = background.New(background.Options{Clock: o.Clock}), true
	}
	//detcheck:allow background flush and compaction owner goroutine
	go s.run()
	return s, nil
}

// signal puts a value in c, unless it holds one. It does not wait.
func signal(c chan struct{}) {
	//detcheck:allow non-blocking wakeup signal to background owner goroutine
	select {
	case c <- struct{}{}:
	default:
	}
}

// brokenBy is the function that the storage engine calls once, from the
// goroutine that broke it, which can hold a lock of the storage engine. It
// keeps the error and wakes the owner goroutine, which calls OnBroken. It
// does not wait.
func (s *EngineStore) brokenBy(err error) {
	s.brokenOnce.Do(func() {
		s.err.Store(&err)
		close(s.broken)
	})
}

// isBroken reports whether the storage engine broke.
func (s *EngineStore) isBroken() bool {
	//detcheck:allow non-blocking check for closed broken channel
	select {
	case <-s.broken:
		return true
	default:
		return false
	}
}

// report calls OnBroken with the error that broke the Store, once. The
// caller holds no lock.
func (s *EngineStore) report() {
	if s.onBroken == nil || skipReport || !s.reported.CompareAndSwap(false, true) {
		return
	}
	s.onBroken(*s.err.Load())
}

// stall is the function OnStall of the storage engine: it measures the
// wait of a Write on the clock of the Store.
func (s *EngineStore) stall() func() {
	start := s.clock.Now()
	return func() { s.stalled.Add(int64(s.clock.Now().Sub(start))) }
}

// run is the owner goroutine. It runs the steps one after another, and waits
// between them, until Close or until the Store breaks. After a break, it
// calls OnBroken, and returns.
func (s *EngineStore) run() {
	defer close(s.done)
	for {
		//detcheck:allow background loop stop check on broken or quit channel
		select {
		case <-s.broken:
			s.report()
			return
		case <-s.quit:
			return
		default:
		}
		if s.steps != nil {
			s.serve()
			continue
		}
		s.next()
	}
}

// next runs the next step and coordinates background pacing on the shared Pool,
// or waits when there is no step to run. A failure ends next: the storage
// engine broke, or it closed.
func (s *EngineStore) next() {
	p, err := s.e.Plan()
	if err != nil {
		s.waitEnd()
		return
	}
	if p.Kind == engine.StepNone {
		s.idle(p.Rewrite)
		return
	}
	paced := false
	if !p.Urgent && s.pool.pacer.speed > 0 {
		proceed, urgent := s.acquirePace()
		if !proceed {
			return
		}
		paced = !urgent
	}
	r, err := s.e.StepIfRoom()
	var nonUrgentBytes uint64
	if err == nil && r.Ran() && !stepWasUrgent(r) {
		nonUrgentBytes = r.Read + r.Written
	}
	if paced {
		s.pool.pacer.release(s.clock, nonUrgentBytes)
	} else if nonUrgentBytes > 0 && s.pool.pacer.speed > 0 {
		s.pool.pacer.charge(s.clock, nonUrgentBytes)
	}
	switch {
	case err != nil:
		s.waitEnd()
	case r.NoRoom:
		s.noRoom()
	case r.Ran():
		if k, ok := kindIndex(r.Kind); ok {
			s.stepBytes[k].Add(r.Written)
		}
		if r.Kind == engine.StepFlush && r.Full {
			testport.Scene(sceneMemTableFlushed)
		}
		if stepWasUrgent(r) {
			s.pace(r)
		}
	}
}

func stepWasUrgent(r engine.Result) bool {
	return r.Kind == engine.StepFlush || r.Row == 2 || r.Row == 3
}

// pace waits after an urgent step r for the bytes that r read and wrote
// divided by the background speed, before a non-urgent step runs. A timer of
// the clock of the Store measures the wait, so a clock that goes back or
// stops does not lengthen it. It ends early if another urgent step arrives or
// there is no next step.
func (s *EngineStore) pace(r engine.Result) {
	d := paceOf(r.Read+r.Written, s.fixed.BackgroundSpeed)
	if d <= 0 {
		return
	}
	t := clock.NewTimer(s.clock, d)
	defer t.Stop()
	for {
		p, err := s.e.Plan()
		if err != nil || p.Urgent || p.Kind == engine.StepNone {
			return
		}
		//detcheck:allow background compaction pacing wait
		select {
		case <-t.C():
			return
		case <-s.wake:
		case <-s.broken:
			return
		case <-s.quit:
			return
		}
	}
}

// waitEnd waits until the Store breaks or Close starts, after a call of the
// storage engine failed. A failed call broke the storage engine, or found it
// closed, so the wait is short.
func (s *EngineStore) waitEnd() {
	//detcheck:allow background owner waits for break or close signal
	select {
	case <-s.broken:
	case <-s.quit:
	}
}

// idle waits while there is no step: until a Write freezes a memtable or
// asks for a freeze, a Freeze, a Flush, the Close of a View, or the time
// rewrite of the engine, when it is not zero.
func (s *EngineStore) idle(rewrite time.Time) {
	var at <-chan time.Time
	if !rewrite.IsZero() {
		t := clock.NewTimer(s.clock, rewrite.Sub(s.clock.Now()))
		defer t.Stop()
		at = t.C()
	}
	//detcheck:allow background owner idle wait for flush, rewrite, break, or close
	select {
	case <-s.wake:
	case <-s.released:
	case <-at:
	case <-s.broken:
	case <-s.quit:
	}
}

// noRoom waits after the disk had no room for the next step: until a Write
// freezes a memtable or asks for a freeze, a Freeze, a Flush, the Close of a
// View, or RoomRetryInterval of the fixed values. A file that leaves the
// disk of the Store wakes the owner goroutine at once through the Close of a
// View, but another process can free space with no such wake.
func (s *EngineStore) noRoom() {
	t := clock.NewTimer(s.clock, s.fixed.RoomRetryInterval)
	defer t.Stop()
	//detcheck:allow background owner retry wait when disk has no room
	select {
	case <-s.wake:
	case <-s.released:
	case <-t.C():
	case <-s.broken:
	case <-s.quit:
	}
}

// acquirePace waits until the shared Pool pacer grants a background-step slot,
// or returns immediately with urgent=true if the next step becomes urgent.
// proceed is false when there is no step left, the store broke, or Close ran.
// A wake plans the next step again, and the step keeps its place in the
// queue of the pacer while it is still not urgent.
func (s *EngineStore) acquirePace() (proceed, urgent bool) {
	var w *waiter
	defer func() { w.leave() }()
	for {
		p, err := s.e.Plan()
		if err != nil {
			w.leave()
			s.waitEnd()
			return false, false
		}
		if p.Kind == engine.StepNone {
			return false, false
		}
		if p.Urgent {
			return true, true
		}
		if w == nil {
			w = s.pool.pacer.join(s.clock)
		}
		claimed, timer := w.poll()
		if claimed {
			return true, false
		}
		//detcheck:allow background compaction pacer turn wait
		select {
		case <-w.signal:
		case <-timer:
			w.elapsed()
		case <-s.wake:
		case <-s.broken:
			return false, false
		case <-s.quit:
			return false, false
		}
	}
}

// serve takes the steps that a test asks for, until Close or until the Store
// breaks.
func (s *EngineStore) serve() {
	//detcheck:allow stepped-mode test driver channel handshake
	select {
	case req := <-s.steps:
		req <- s.runSteps()
	case <-s.broken:
	case <-s.quit:
	}
}

// runSteps runs the steps of the storage engine until there is none, or
// until a step made more batches durable. When there was no step, it
// freezes the active memtable, so that the next step flushes it. So each
// call makes the batches of one flush durable at most.
func (s *EngineStore) runSteps() error {
	before, err := s.e.DurableApplied()
	if err != nil {
		return err
	}
	for n := 0; ; n++ {
		r, err := s.e.StepIfRoom()
		if err != nil {
			return err
		}
		if !r.Ran() {
			if n == 0 {
				return s.e.Freeze()
			}
			return nil
		}
		after, err := s.e.DurableApplied()
		if err != nil {
			return err
		}
		if string(before) != string(after) || (before == nil) != (after == nil) {
			return nil
		}
	}
}

// step asks the owner goroutine to run steps, as runSteps says, and waits
// for them. It returns the error that broke the Store, or ErrClosed after
// Close.
func (s *EngineStore) step() error {
	req := make(chan error, 1)
	//detcheck:allow stepped-mode test driver channel send or done check
	select {
	case s.steps <- req:
	case <-s.done:
		return s.check()
	}
	return s.storeErr(<-req)
}

// check returns the error that every method returns now, or nil.
func (s *EngineStore) check() error {
	if s.closed.Load() {
		return ErrClosed
	}
	if err := s.err.Load(); err != nil {
		return *err
	}
	return nil
}

// storeErr returns ErrClosed after Close, in place of the error of a call of
// the storage engine, which has its own error for a closed engine.
func (s *EngineStore) storeErr(err error) error {
	if err != nil && (s.closed.Load() || errors.Is(err, engine.ErrClosed)) {
		return ErrClosed
	}
	return err
}

func (s *EngineStore) Get(key []byte) ([]byte, bool, error) {
	if s.closed.Load() {
		return nil, false, ErrClosed
	}
	v, ok, err := s.e.Get(key)
	return v, ok, s.storeErr(err)
}

func (s *EngineStore) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if s.closed.Load() {
		return ErrClosed
	}
	return s.storeErr(s.e.Scan(rangeOf(lower, upper), fn))
}

func (s *EngineStore) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if s.closed.Load() {
		return ErrClosed
	}
	return s.storeErr(s.e.ScanReverse(rangeOf(lower, upper), fn))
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
// b never changes them.
func (s *EngineStore) Write(b *Batch) error {
	if s.closed.Load() {
		return ErrClosed
	}
	if len(b.ops) == 0 && b.applied == nil {
		return s.check()
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	ops := s.ops[:0]
	for i := range b.ops {
		o := &b.ops[i]
		switch o.kind {
		case opSet:
			ops = append(ops, memtable.Set(b.keyOf(o), b.valueOf(o)))
		case opDelete:
			ops = append(ops, memtable.Delete(b.keyOf(o)))
		case opDeleteRange:
			ops = append(ops, memtable.DeleteRange(rangeOf(b.keyOf(o), b.endOf(o))))
		default:
			return fmt.Errorf("write a batch to the key-value store in %s: the write %d of the batch has the kind %d, which is not a kind", s.dir, i, o.kind)
		}
	}
	err := s.e.Write(ops, b.applied)
	clear(ops)
	s.ops = ops[:0]
	return s.storeErr(err)
}

func (s *EngineStore) Applied() ([]byte, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	rec, err := s.e.Applied()
	return rec, s.storeErr(err)
}

// Batches returns the number of the last batch that a Write finished, and
// the number of the last batch that the durable state holds. The batches
// of an open have the numbers 1, 2, 3, and so on, in the order of their
// Writes, so both are 0 before the first batch. An owner that is the only
// writer reads the number of its own batch right after its Write.
func (s *EngineStore) Batches() (written, durable uint64) { return s.e.Batches() }

// DurableApplied returns the applied record of the durable state: the record
// of the last batch that a flush made durable, or nil when there is none.
func (s *EngineStore) DurableApplied() ([]byte, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	rec, err := s.e.DurableApplied()
	return rec, s.storeErr(err)
}

// Freeze freezes the active memtable, so that the owner goroutine flushes
// it, and does not wait for the flush. Flush is Freeze, and then a wait
// until DurableApplied returns the applied record of each batch that a Write
// made before.
func (s *EngineStore) Freeze() error {
	if s.closed.Load() {
		return ErrClosed
	}
	return s.storeErr(s.e.Freeze())
}

// Flush freezes the active memtable and waits until the owner goroutine
// flushed it, so that each batch that a Write made before is durable. A
// Flush that waits when the Store breaks returns the error that broke it.
func (s *EngineStore) Flush() error {
	if s.closed.Load() {
		return ErrClosed
	}
	return s.storeErr(s.e.Flush())
}

func (s *EngineStore) View() (View, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	snap, err := s.e.View()
	if err != nil {
		return nil, s.storeErr(err)
	}
	return &engineView{s: s, snap: snap}, nil
}

// Close makes each batch durable, as Flush does, and closes the Store and
// each View of it. It stops the owner goroutine first, and runs the flushes
// itself. After the Store broke, it flushes nothing, and returns the error
// that broke the Store. Then the owner goroutine ends after OnBroken
// returns, so OnBroken may call Close.
func (s *EngineStore) Close() error {
	if s.closed.Swap(true) {
		return ErrClosed
	}
	close(s.quit)
	if !s.isBroken() {
		<-s.done
	}
	err := s.e.Close()
	if s.ownsPool {
		if perr := s.pool.Close(); err == nil {
			err = perr
		}
	}
	if s.ownsExecutor {
		if xerr := s.executor.Close(); err == nil {
			err = xerr
		}
	}
	if s.isBroken() {
		s.report()
		return *s.err.Load()
	}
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
	DeletedDataFiles     int
	DeletedDataOldestAge time.Duration
	// ValueGarbageBytes is the bytes of the values of the value files that
	// no reference refers to, by the estimate of the manifest.
	ValueGarbageBytes uint64
	// DataFiles and ValueFiles are the numbers of the files of the state.
	DataFiles, ValueFiles int
}

// Stats returns the numbers of the metrics of the Store. The age of the
// oldest deletion is on the clock of the Store.
func (s *EngineStore) Stats() (EngineStats, error) {
	if s.closed.Load() {
		return EngineStats{}, ErrClosed
	}
	st, err := s.e.Stats()
	if err != nil {
		return EngineStats{}, s.storeErr(err)
	}
	out := EngineStats{
		WriteBufferBytes: st.MemtableBytes, WriteBufferRangeDeletions: st.RangeDeletions,
		WriteStall: time.Duration(s.stalled.Load()), Level0Runs: st.Level0Runs,
		MergePendingBytes: st.MergePendingBytes, ExtraSlices: st.ExtraSlices, ManifestBytes: st.ManifestBytes,
		PinnedMemoryBytes: st.PinnedMemory, PinnedDiskBytes: st.PinnedDisk,
		CacheBytes: st.CacheBytes, OpenFiles: st.OpenFiles,
		DeletedDataFiles: st.DeletedFiles, ValueGarbageBytes: st.ValueGarbageBytes,
		DataFiles: st.DataFiles, ValueFiles: st.ValueFiles,
	}
	for i := range out.StepBytes {
		out.StepBytes[i] = s.stepBytes[i].Load()
	}
	if !st.DeletedOldest.IsZero() {
		out.DeletedDataOldestAge = max(s.clock.Now().Sub(st.DeletedOldest), 0)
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
	return val, ok, v.s.storeErr(err)
}

func (v *engineView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.s.storeErr(v.snap.Scan(rangeOf(lower, upper), fn))
}

func (v *engineView) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.s.storeErr(v.snap.ScanReverse(rangeOf(lower, upper), fn))
}

func (v *engineView) Cursor() (Cursor, error) {
	c, err := v.snap.Cursor()
	if err != nil {
		return nil, v.s.storeErr(err)
	}
	return &engineCursor{s: v.s, c: c}, nil
}

// engineCursor is a Cursor on a snapshot of the storage engine.
type engineCursor struct {
	s *EngineStore
	c *engine.Cursor
}

func (c *engineCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.storeErr(c.c.Scan(rangeOf(lower, upper), fn))
}

func (c *engineCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.s.storeErr(c.c.ScanReverse(rangeOf(lower, upper), fn))
}

func (c *engineCursor) Close() error { return c.s.storeErr(c.c.Close()) }

func (v *engineView) Applied() ([]byte, error) {
	rec, err := v.snap.Applied()
	return rec, v.s.storeErr(err)
}

// Close releases the snapshot, which removes the files that only it kept,
// and wakes the owner goroutine: the free space can let a step start.
func (v *engineView) Close() error {
	err := v.snap.Close()
	signal(v.s.released)
	return v.s.storeErr(err)
}
