// Package diskmon monitors free disk space for a node and publishes the
// dynamic write-stop threshold, DISK_FULL gate, and 72h/76h forecast state
// through lock-free atomics.
//
// Invariants:
//   - All fields of Monitor are unexported so hub packages holding *Monitor
//     expose no internal synchronization or mutable state.
//   - IsDiskFull, StopBytes, FreeBytes, DiskSpaceLow, and Snapshot perform only
//     atomic loads and never acquire mu, so they are safe under any applyMu,
//     KV gate, or Stream gate.
//   - mu is a leaf lock held only by Refresh, callback registration, and
//     Changed. Refresh never acquires applyMu, KV gates, or Stream gates, and
//     releases mu before calling stopOnFailure, logger.Log, testport.Scene, or
//     transition and recovery callbacks.
//   - The DISK_FULL state is one TransitionGen, which grows by one under mu on
//     each transition. On each transition, mu protects closing and replacing
//     the channel returned by Changed after incrementing TransitionGen, so a
//     caller that observes the closed channel sees the new state from
//     IsDiskFull. Concurrent Refresh calls can deliver callbacks out of
//     order, so a consumer that keeps the state drops a TransitionGen that is
//     not newer than the one it holds. OnRecover callbacks are wake-ups only.
//   - disk_write_stop_bytes is the saturating sum of W_KV (max StepBytesMax
//     across all shards), W_RefKV (ref StepBytesMax), W_Columnar (max of
//     DefaultTargetFileBytes and largestLivePartBytes + FrameOverheadBytes
//     across Data Shards), W_Stream (max of DefaultSegmentSize and
//     MaxSegmentBytes across Data Shards), TxLimitBytes (64 MiB), and
//     ReservedMarginBytes (256 MiB). It is 0 when InMemory is true or Statfs
//     returns errors.ErrUnsupported.
//   - The forecast ring keeps up to ForecastSlots (64) (at, margin) samples
//     over ForecastWindow (1h), spaced at least ForecastWindow/ForecastSlots
//     apart. Backward clock jumps prune samples after the new clock reading.
//     Entry uses a 72h horizon and exit uses a 76h horizon with exact 128-bit
//     integer arithmetic via math/bits.Mul64.
//   - While the margin is positive and the ring spans less than
//     SampleInterval, an active disk_space_low is kept unless the margin is
//     strictly greater than that of the oldest sample. Leaving DISK_FULL does
//     not clear it by itself.
//   - The background step alone reads and writes lastRefresh. It clears
//     wakePending before it reads the disk, so a Wake that arrives during a
//     refresh causes one more refresh.
package diskmon

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// TxLimitBytes is the single-transaction size allowance included in
	// disk_write_stop_bytes.
	TxLimitBytes uint64 = 64 << 20
	// ReservedMarginBytes is the fixed safety margin reserved for control,
	// settlement, and range-delete flushes while DISK_FULL is active.
	ReservedMarginBytes uint64 = 256 << 20

	// RefreshInterval is the cadence of the periodic Maintenance refresh task.
	RefreshInterval = time.Second
	// WakeDebounce limits asynchronous Wake refreshes to at most one per 10ms.
	WakeDebounce = 10 * time.Millisecond

	// ForecastWindow is the duration retained by the forecast ring.
	ForecastWindow = time.Hour
	// ForecastSlots is the capacity of the forecast ring.
	ForecastSlots = 64
	// SampleInterval is the minimum interval between stored ring samples.
	SampleInterval = ForecastWindow / ForecastSlots

	// ForecastEntryHorizon enters disk_space_low when margin reaches 0 within 72h.
	ForecastEntryHorizon = 72 * time.Hour
	// ForecastExitHorizon clears disk_space_low only once ETA exceeds 76h.
	ForecastExitHorizon = 76 * time.Hour

	taskName = "disk space monitor"
)

// Config configures a Monitor. Every field is required.
//
//exhaustruct:enforce
type Config struct {
	FS            vfs.FS
	Dir           string
	InMemory      bool
	Clock         clock.Clock
	Logger        *logging.Logger
	StopOnFailure func(error)
	KVStores      []*kv.EngineStore
	RefStepMax    func() int64
	DataShards    []*statemachine.Machine
}

// TransitionGen numbers the DISK_FULL transitions of a Monitor. It is 0 before
// the first transition and grows by one on each, so it also tells the state.
type TransitionGen uint64

// Full reports whether the transition g left the disk in DISK_FULL.
func (g TransitionGen) Full() bool { return g&1 == 1 }

// Snapshot holds the published values of Monitor.
type Snapshot struct {
	FreeBytes opt.Val[vfs.DiskBytes]
	StopBytes vfs.DiskBytes
	SpaceLow  bool
	DiskFull  bool
}

type signedBytes struct {
	mag uint64
	neg bool
}

type sample struct {
	at     clock.Wall
	margin signedBytes
}

type sampleRing struct {
	buf  [ForecastSlots]sample
	head int
	len  int
}

// Monitor tracks free disk space, dynamic write-stop threshold, and forecast
// hysteresis using a leaf mutex for Refresh and lock-free atomics for reads.
type Monitor struct {
	fs            vfs.FS
	dir           string
	inMemory      bool
	clk           clock.Clock
	logger        *logging.Logger
	stopOnFailure func(error)
	kvStores      []*kv.EngineStore
	refStepMax    func() int64
	dataShards    []*statemachine.Machine

	ex          atomic.Pointer[background.Executor]
	task        atomic.Pointer[background.Task]
	wakePending atomic.Bool
	// lastRefresh is owned solely by step.
	lastRefresh opt.Val[time.Duration]

	hasFree      atomic.Bool
	freeBytes    atomic.Uint64
	stopBytes    atomic.Uint64
	transition   atomic.Uint64
	diskSpaceLow atomic.Bool

	// mu is a leaf lock protecting ring, wasLow, writes of transition,
	// changed, onTransition, and onRecover.
	mu           sync.Mutex
	ring         sampleRing
	wasLow       bool
	changed      chan struct{}
	onTransition []func(TransitionGen)
	onRecover    []func()
}

// New constructs a Monitor without starting its background task or running an
// initial Statfs refresh.
func New(cfg Config) *Monitor {
	m := &Monitor{
		fs:            cfg.FS,
		dir:           cfg.Dir,
		inMemory:      cfg.InMemory,
		clk:           cfg.Clock,
		logger:        cfg.Logger,
		stopOnFailure: cfg.StopOnFailure,
		kvStores:      slices.Clone(cfg.KVStores),
		refStepMax:    cfg.RefStepMax,
		dataShards:    slices.Clone(cfg.DataShards),
		changed:       make(chan struct{}),
	}
	return m
}

// Start registers the 1s Maintenance refresh task on ex unless InMemory is true.
func (m *Monitor) Start(ex *background.Executor) {
	if m.inMemory || ex == nil {
		return
	}
	m.ex.Store(ex)
	t := ex.Register(taskName, background.Maintenance, m.step, m.stopOnFailure)
	m.task.Store(t)
	t.ScheduleAfter(RefreshInterval)
}

// Close stops the background refresh task if started.
func (m *Monitor) Close() error {
	t := m.task.Swap(nil)
	if t == nil {
		return nil
	}
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", taskName, err)
	}
	return nil
}

// OnTransition registers fn to run after mu is released on each transition into
// or out of DISK_FULL. Calls can arrive out of order.
func (m *Monitor) OnTransition(fn func(TransitionGen)) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	m.onTransition = append(m.onTransition, fn)
	m.mu.Unlock()
}

// OnRecover registers fn to run after mu is released whenever the monitor
// transitions out of DISK_FULL.
func (m *Monitor) OnRecover(fn func()) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	m.onRecover = append(m.onRecover, fn)
	m.mu.Unlock()
}

// Changed returns a channel that closes on the next transition into or out of
// DISK_FULL. Callers must capture Changed before checking IsDiskFull or
// attempting a write so a concurrent transition cannot be missed.
func (m *Monitor) Changed() <-chan struct{} {
	m.mu.Lock()
	ch := m.changed
	m.mu.Unlock()
	return ch
}

// IsDiskFull reports whether free disk space is currently below
// disk_write_stop_bytes.
func (m *Monitor) IsDiskFull() bool { return m.State().Full() }

// State returns the TransitionGen of the current DISK_FULL state.
func (m *Monitor) State() TransitionGen { return TransitionGen(m.transition.Load()) }

// StopBytes returns the current disk_write_stop_bytes threshold.
func (m *Monitor) StopBytes() vfs.DiskBytes {
	return vfs.DiskBytes(m.stopBytes.Load())
}

// FreeBytes returns the last measured free disk space, or None when InMemory
// is true, Statfs is unsupported, or no measurement has completed.
func (m *Monitor) FreeBytes() opt.Val[vfs.DiskBytes] {
	if !m.hasFree.Load() {
		return opt.None[vfs.DiskBytes]()
	}
	return opt.Some(vfs.DiskBytes(m.freeBytes.Load()))
}

// DiskSpaceLow reports whether the 72h/76h hysteresis forecast is active.
func (m *Monitor) DiskSpaceLow() bool { return m.diskSpaceLow.Load() }

// Snapshot returns the currently published monitor values.
func (m *Monitor) Snapshot() Snapshot {
	return Snapshot{
		FreeBytes: m.FreeBytes(),
		StopBytes: m.StopBytes(),
		SpaceLow:  m.diskSpaceLow.Load(),
		DiskFull:  m.IsDiskFull(),
	}
}

// Wake schedules an asynchronous Refresh at a rate of at most once per
// WakeDebounce (10ms).
func (m *Monitor) Wake() {
	if m.inMemory {
		return
	}
	t := m.task.Load()
	if t == nil {
		return
	}
	if !m.wakePending.Swap(true) {
		t.Wake()
	}
}

func (m *Monitor) step(context.Context) (background.Next, error) {
	now := m.ex.Load().Elapsed()
	if last, ok := m.lastRefresh.Get(); ok && now-last < WakeDebounce {
		return background.Next{After: WakeDebounce - (now - last)}, nil
	}
	m.lastRefresh = opt.Some(now)
	m.wakePending.Store(false)
	if err := m.refresh(); err != nil {
		return background.Next{}, err
	}
	return background.Next{After: RefreshInterval}, nil
}

// Refresh queries Statfs, recomputes disk_write_stop_bytes from lock-free
// store atomics, updates the forecast ring and published atomics, and emits
// transition events and recovery wakes outside mu. Once started, an unexpected
// Statfs error also triggers stopOnFailure.
func (m *Monitor) Refresh() error {
	err := m.refresh()
	if err != nil && m.task.Load() != nil && m.stopOnFailure != nil {
		m.stopOnFailure(err)
	}
	return err
}

func (m *Monitor) refresh() error {
	if m.inMemory {
		return nil
	}
	var (
		enteredFull, exitedFull bool
		enteredLow, exitedLow   bool
		avail, stop             uint64
		gen                     TransitionGen
		transitionCbs           []func(TransitionGen)
		recoverCbs              []func()
		statErr                 error
	)
	m.mu.Lock()
	space, err := m.fs.Statfs(m.dir)
	switch {
	case errors.Is(err, errors.ErrUnsupported):
		m.ring.reset()
		m.hasFree.Store(false)
		m.freeBytes.Store(0)
		m.stopBytes.Store(0)
		exitedFull = m.State().Full()
		m.diskSpaceLow.Store(false)
		if m.wasLow {
			exitedLow = true
			m.wasLow = false
		}
	case err != nil:
		statErr = fmt.Errorf("read the free space of the data directory %s: %w", m.dir, err)
	default:
		now := m.clk.WallNow()
		avail = space.Avail
		stop = m.computeStopBytes()
		curMargin := marginBytes(avail, stop)
		m.ring.update(now, curMargin)

		full := avail < stop
		low := m.nextLow(avail, stop, curMargin, now)

		m.freeBytes.Store(avail)
		m.stopBytes.Store(stop)
		m.hasFree.Store(true)
		m.diskSpaceLow.Store(low)

		wasFull := m.State().Full()
		enteredFull = !wasFull && full
		exitedFull = wasFull && !full
		enteredLow = !m.wasLow && low
		exitedLow = m.wasLow && !low
		m.wasLow = low
	}
	if enteredFull || exitedFull {
		gen = TransitionGen(m.transition.Add(1))
		close(m.changed)
		m.changed = make(chan struct{})
		transitionCbs = slices.Clone(m.onTransition)
	}
	if exitedFull {
		recoverCbs = slices.Clone(m.onRecover)
	}
	m.mu.Unlock()

	if statErr != nil {
		return statErr
	}
	if m.logger != nil {
		ctx := context.Background()
		if enteredFull {
			m.logger.Log(ctx, events.WritesRejected(avail, stop))
		}
		if exitedFull {
			m.logger.Log(ctx, events.WritesResumed(avail, stop))
		}
		if enteredLow {
			m.logger.Log(ctx, events.DiskSpaceLow(avail, stop))
		}
		if exitedLow {
			m.logger.Log(ctx, events.DiskSpaceRecovered(avail, stop))
		}
	}
	for _, cb := range transitionCbs {
		cb(gen)
	}
	if exitedFull {
		testport.Scene(testport.DiskFullResumed)
		for _, cb := range recoverCbs {
			cb()
		}
	}
	return nil
}

func (m *Monitor) computeStopBytes() uint64 {
	var wKV uint64
	for _, s := range m.kvStores {
		if s == nil {
			continue
		}
		if b := posUint64(s.StepBytesMax()); b > wKV {
			wKV = b
		}
	}
	var wRef uint64
	if m.refStepMax != nil {
		wRef = posUint64(m.refStepMax())
	}
	wCol := uint64(columnar.DefaultTargetFileBytes)
	wStream := uint64(stream.DefaultSegmentSize)
	for _, sh := range m.dataShards {
		if sh == nil {
			continue
		}
		if largest := posUint64(sh.ColumnarStats().LargestLivePartBytes); largest > 0 {
			wCol = max(wCol, addSat(largest, uint64(columnar.FrameOverheadBytes)))
		}
		if _, st := sh.Layers(); st != nil {
			wStream = max(wStream, posUint64(st.MaxSegmentBytes()))
		}
	}
	total := addSat(wKV, wRef)
	total = addSat(total, wCol)
	total = addSat(total, wStream)
	total = addSat(total, TxLimitBytes)
	return addSat(total, ReservedMarginBytes)
}

func wallElapsed(older, newer clock.Wall) time.Duration {
	diffMicros := int64(newer.EpochMicros()) - int64(older.EpochMicros())
	if diffMicros <= 0 {
		return 0
	}
	if diffMicros >= math.MaxInt64/int64(time.Microsecond) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(diffMicros) * time.Microsecond
}

func (m *Monitor) nextLow(avail, stop uint64, curMargin signedBytes, now clock.Wall) bool {
	if avail <= stop {
		return true
	}
	oldest := m.ring.at(0)
	dt := wallElapsed(oldest.at, now)
	if dt < SampleInterval {
		if !m.wasLow {
			return false
		}
		if dt > 0 {
			if _, increased := marginDrop(curMargin, oldest.margin); increased {
				return false
			}
		}
		return true
	}
	drop, shrunk := marginDrop(oldest.margin, curMargin)
	if !shrunk {
		return false
	}
	horizon := ForecastEntryHorizon
	if m.wasLow {
		horizon = ForecastExitHorizon
	}
	return withinHorizon(curMargin.mag, drop, dt, horizon)
}

func (r *sampleRing) reset() {
	clear(r.buf[:])
	r.head = 0
	r.len = 0
}

func (r *sampleRing) at(i int) sample {
	return r.buf[(r.head+i)%ForecastSlots]
}

func (r *sampleRing) update(now clock.Wall, margin signedBytes) {
	// Drop any samples strictly after now after a backward clock jump.
	for r.len > 0 && r.at(r.len-1).at.After(now) {
		r.len--
	}
	// Drop samples outside the 1h window.
	cutoff := now.Add(-ForecastWindow)
	for r.len > 0 && r.at(0).at.Before(cutoff) {
		r.head = (r.head + 1) % ForecastSlots
		r.len--
	}
	if r.len > 0 && wallElapsed(r.at(r.len-1).at, now) < SampleInterval {
		return
	}
	s := sample{at: now, margin: margin}
	if r.len < ForecastSlots {
		r.buf[(r.head+r.len)%ForecastSlots] = s
		r.len++
		return
	}
	r.buf[r.head] = s
	r.head = (r.head + 1) % ForecastSlots
}

func marginBytes(avail, stop uint64) signedBytes {
	if avail >= stop {
		return signedBytes{mag: avail - stop}
	}
	return signedBytes{mag: stop - avail, neg: true}
}

// marginDrop returns (older - newer, true) when margin strictly decreased.
func marginDrop(older, newer signedBytes) (uint64, bool) {
	switch {
	case older.neg && !newer.neg:
		return 0, false
	case !older.neg && !newer.neg:
		if older.mag <= newer.mag {
			return 0, false
		}
		return older.mag - newer.mag, true
	case older.neg && newer.neg:
		if newer.mag <= older.mag {
			return 0, false
		}
		return newer.mag - older.mag, true
	default: // !older.neg && newer.neg
		return addSat(older.mag, newer.mag), true
	}
}

// withinHorizon reports whether margin / (drop / dt) <= horizon using exact
// 128-bit multiplication: margin * dt <= drop * horizon.
func withinHorizon(margin, drop uint64, dt, horizon time.Duration) bool {
	if dt <= 0 || horizon <= 0 || drop == 0 {
		return false
	}
	hi1, lo1 := bits.Mul64(margin, uint64(dt))
	hi2, lo2 := bits.Mul64(drop, uint64(horizon))
	return hi1 < hi2 || (hi1 == hi2 && lo1 <= lo2)
}

func addSat(a, b uint64) uint64 {
	sum, carry := bits.Add64(a, b, 0)
	if carry != 0 {
		return math.MaxUint64
	}
	return sum
}

func posUint64(v int64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}
