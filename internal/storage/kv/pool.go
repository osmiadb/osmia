package kv

import (
	"math"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// PoolOptions are the options of NewPool.
type PoolOptions struct {
	// MemoryBudget is the node-wide memory budget in bytes for the shared
	// block cache. 0 means no budget, and the cache takes the size of the
	// build for no memory limit.
	MemoryBudget int64
	// Memtables, when it is not nil and has a finite limit, is the pool of the
	// node budget that bounds the memory of the active and frozen memtables of
	// all the stores on the Pool. When it is nil or unlimited, the Pool
	// enforces a fixed 256 MiB internal bound.
	Memtables *memlimit.Class
	// MemtableAccount, when it is not nil, tracks the combined active and
	// frozen memtable bytes across all stores on the Pool.
	MemtableAccount *memlimit.Account
	// Files, when it is not nil, is the pool of the open files that the
	// stores of the Pool share with the other stores of the node, such as
	// the Columnar Stores and the Stream layers. When it is nil, NewPool
	// makes one of open_files_max files, which Files returns, and Close
	// closes it.
	Files *filepool.Pool

	// fixed, when non-nil, overrides the fixed values loaded from MemoryBudget
	// for tests.
	fixed *base.Fixed
}

// PoolStats are the shared resource gauges of a Pool.
type PoolStats struct {
	// CacheBytes is the memory of the shared block cache across all stores on
	// the Pool.
	CacheBytes int64
	// OpenFiles is the number of the open files of the pool of open files of
	// the Pool: the data and value files of its stores, and the files of the
	// other stores that share that pool.
	OpenFiles int
	// PinnedMemoryBytes is the memory of in-memory pinned memtables held by
	// snapshots across all stores on the Pool.
	PinnedMemoryBytes int64
	// MemtableBytes is the memory of the active and frozen memtables across
	// all stores on the Pool, and MemtableLimit its limit now.
	MemtableBytes, MemtableLimit int64
	// BlockHits counts the reads of a block that found it in the shared
	// block cache, BlockMisses the reads that read it from its file, and
	// BlockDrops the blocks that the cache dropped, since NewPool.
	BlockHits, BlockMisses, BlockDrops uint64
}

// Pool shares node-wide storage engine resource limits across multiple
// EngineStore instances: block_cache_size, open_files_max, background_speed,
// pinned_memtable_memory_max, and the memory of the active and frozen
// memtables.
type Pool struct {
	fixed  base.Fixed
	ep     *engine.Pool
	pacer  *pacer
	steps  *poolStepGate
	closed atomic.Bool
}

// NewPool allocates a node-level KV resource pool bounded by o.
func NewPool(o PoolOptions) *Pool {
	f := base.LoadFixed(o.MemoryBudget)
	if o.fixed != nil {
		f = *o.fixed
	}
	var limit func() int64
	if o.Memtables != nil {
		limit = func() int64 {
			if l := o.Memtables.Limit(); l != math.MaxInt64 {
				return testport.Threshold(l, smallMemtablesMax)
			}
			return testport.Threshold(memtablesWithoutMemoryLimit, smallMemtablesMax)
		}
	} else {
		limit = func() int64 { return testport.Threshold(memtablesWithoutMemoryLimit, smallMemtablesMax) }
	}
	return newPool(f, limit, o.MemtableAccount, o.Files)
}

// memtablesWithoutMemoryLimit bounds the combined active and frozen memtables
// of a Pool opened with no memory budget (256 MiB).
const memtablesWithoutMemoryLimit = storagefixed.BlockCacheSizeWithoutMemoryLimit

// smallMemtablesMax is the limit of the memory of the memtables of a Pool
// with the small thresholds of the test-only build: about ten small
// memtables, so that the loads of the tests of the harness exercise node-wide
// memtable backpressure without excessive flushing.
const smallMemtablesMax = 128 << 10

func newPool(f base.Fixed, memtables func() int64, memAcct *memlimit.Account, files *filepool.Pool) *Pool {
	return &Pool{
		fixed: f,
		ep:    engine.NewPool(f, memtables, memAcct, files),
		pacer: newPacer(f.BackgroundSpeed),
		steps: newPoolStepGate(),
	}
}

// CacheBytes returns the bytes currently held in the shared block cache.
func (p *Pool) CacheBytes() int64 { return p.ep.CacheBytes() }

// OpenFiles returns the number of the open files of the pool of open files
// of the Pool.
func (p *Pool) OpenFiles() int { return p.ep.OpenFiles() }

// Files returns the pool of the open files of the stores of the Pool, which
// the other stores of the node share.
func (p *Pool) Files() *filepool.Pool { return p.ep.Files() }

// PinnedMemoryBytes returns the in-memory pinned memtable bytes across the Pool.
func (p *Pool) PinnedMemoryBytes() int64 { return p.ep.PinnedMemoryBytes() }

// HasRoom reports whether memtable bytes plus waiting bytes are strictly below
// the current pool limit (or true after any store break or pool close).
func (p *Pool) HasRoom(waiting int64) bool { return p.ep.HasRoom(waiting) }

// MakeRoom reads the pool limit once and, when room is absent and active
// memtables hold at least half of the limit, freezes the largest active
// memtable without a frozen memtable. It reports whether room exists now.
func (p *Pool) MakeRoom(waiting int64) bool { return p.ep.MakeRoom(waiting) }

// OnFreed registers fn to run outside all locks after every flush and when a
// store of the Pool closes or breaks.
func (p *Pool) OnFreed(fn func()) { p.ep.OnFreed(fn) }

// Stats returns the shared resource gauges of the Pool.
func (p *Pool) Stats() PoolStats {
	hits, misses, drops := p.ep.BlockCounts()
	return PoolStats{
		CacheBytes:        p.ep.CacheBytes(),
		OpenFiles:         p.ep.OpenFiles(),
		PinnedMemoryBytes: p.ep.PinnedMemoryBytes(),
		MemtableBytes:     p.ep.MemtableBytes(),
		MemtableLimit:     p.ep.MemtableLimit(),
		BlockHits:         hits,
		BlockMisses:       misses,
		BlockDrops:        drops,
	}
}

// Turn is the place of an owner of background steps in the queue of the
// turns of a Pool, such as the task of a store on the Pool. The steps that are not urgent of all the
// places of a Pool run one at a time, and get their turns in the order in
// which they ask for them. After each step, the next one waits for the
// bytes of the step divided by background_speed: the pace.
//
// A Turn never waits. Claim gives the turn, or says how long to wait, and
// the Pool calls the function wake of the place when the place can claim
// the turn again. The owner measures the time that passes on one source,
// the readings of Executor.Elapsed of its executor, and all the places of a
// Pool measure it on the same source.
type Turn struct {
	p    *pacer
	wake func()
	// queued is true while the place is in the queue. The lock of the
	// pacer guards it.
	queued bool
}

// Turn returns a place in the queue of the turns of the Pool, which is not
// in the queue yet. The Pool calls wake when the place becomes the first of
// the queue while no step holds the turn, and when the step that holds the
// turn ends it while the place is the first. It calls wake with no lock
// held. wake must not wait, and must not call the Pool.
func (p *Pool) Turn(wake func()) *Turn { return &Turn{p: p.pacer, wake: wake} }

// Claim asks for the turn of a step that is not urgent, at the reading now
// of the time that passes. It gives the turn, takes the place out of the
// queue, and returns true, when the place is the first of the queue, no
// step holds the turn, and no pace runs. Otherwise it puts the place at the
// end of the queue, unless it is in it, and returns the time to wait: the
// rest of the pace when the place is the first and no step holds the turn,
// and 0 when the place waits for a call of wake. A place that waits keeps
// its place when it claims again. With no background speed, Claim always
// gives the turn. The step that gets the turn ends it with Done.
func (t *Turn) Claim(now time.Duration) (bool, time.Duration) {
	p := t.p
	if p.speed <= 0 {
		return true, 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if !t.queued {
		p.queue = append(p.queue, t)
		t.queued = true
	}
	if p.queue[0] != t || p.busy {
		return false, 0
	}
	if p.paced && now < p.until {
		return false, p.until - now
	}
	p.busy = true
	p.queue = slices.Delete(p.queue, 0, 1)
	t.queued = false
	return true, 0
}

// Done ends the turn that Claim gave, at the reading now of the time that
// passes, after a step that read and wrote bytes. The next step waits for
// the pace of the bytes. A step that holds the turn and runs as an urgent
// step gives 0 bytes.
func (t *Turn) Done(now time.Duration, bytes uint64) {
	p := t.p
	if p.speed <= 0 {
		return
	}
	p.mu.Lock()
	if d := paceOf(bytes, p.speed); d > 0 {
		p.addLocked(now, d)
	}
	p.busy = false
	wake := p.headLocked()
	p.mu.Unlock()
	wake()
}

// Leave takes the place out of the queue, when its owner does not take the
// turn: the next step of the owner is urgent, there is none, or the owner
// closes. When the place was the first, the next place becomes the first,
// and wakes. Leave does nothing when the place is not in the queue.
func (t *Turn) Leave() {
	p := t.p
	p.mu.Lock()
	if !t.queued {
		p.mu.Unlock()
		return
	}
	i := slices.Index(p.queue, t)
	p.queue = slices.Delete(p.queue, i, i+1)
	t.queued = false
	wake := func() {}
	if i == 0 {
		wake = p.headLocked()
	}
	p.mu.Unlock()
	wake()
}

// Close closes the pool of open files that NewPool made, and the files of
// it that no reader uses. The stores that use that pool must be closed
// before calling Close. Calling Close more than once returns nil.
func (p *Pool) Close() error {
	if p.closed.Swap(true) {
		return nil
	}
	return p.ep.Close()
}

// pacer throttles combined non-urgent background steps across all stores on
// a Pool to speed bytes per second while keeping urgent steps unthrottled.
// It lets one step run at a time. After each step, and after each urgent
// step that it charges, the next step waits for the bytes divided by the
// speed: the pace.
//
// The places that wait for the turn wait in a queue, and get the turn in
// the order in which they joined it: a place whose step ends its turn and
// asks for the next one joins the queue behind the places that wait. So the
// order of the turns does not depend on which owner runs first. The first
// place of the queue takes the turn when no step holds it and no pace runs.
// While a pace runs, the first place alone waits for its end, as a duration
// of its owner, and the others wait for a wake. A place that leaves the
// queue as the first wakes the next one, so a pace always has a place that
// waits for it while any waits.
//
// A pace is a time that passes, on the readings that the owners give, and
// not an instant of a clock: on the monotonic clock of the operating system
// in the server, so a clock that goes back does not lengthen a pace, and a
// clock that stops does not hold it. A pace starts when it begins: a step
// that comes after the pace passed does not wait. A pace that a step adds
// while another runs starts when the one that runs ends.
type pacer struct {
	speed int64

	mu   sync.Mutex
	busy bool
	// paced is true when a pace began, and until is the reading at which
	// the last pace ends.
	paced bool
	until time.Duration
	// queue holds the places in the order in which they joined it.
	queue []*Turn
}

func newPacer(speed int64) *pacer {
	return &pacer{speed: speed}
}

// headLocked returns the function wake of the first place, when one waits
// and no step holds the turn, or a function that does nothing. The caller
// holds mu, and calls the function after it unlocks mu.
func (p *pacer) headLocked() func() {
	if len(p.queue) == 0 || p.busy {
		return func() {}
	}
	return p.queue[0].wake
}

// charge adds the pace of n bytes that a step read and wrote, at the
// reading now, without the turn. The first place needs no wake: it waits
// for the end of a pace that runs, and a pace that starts here starts
// while no pace runs, when a step holds the turn, whose end wakes the
// first place, or when the first place waits for the end of a pace that
// passed, which it finds when it claims again.
func (p *pacer) charge(now time.Duration, n uint64) {
	d := paceOf(n, p.speed)
	if d <= 0 {
		return
	}
	p.mu.Lock()
	p.addLocked(now, d)
	p.mu.Unlock()
}

// addLocked adds the pace d at the reading now: it starts now when no pace
// runs, and after the pace that runs otherwise. The caller holds mu.
func (p *pacer) addLocked(now, d time.Duration) {
	if !p.paced || p.until <= now {
		p.paced, p.until = true, addPace(now, d)
		return
	}
	p.until = addPace(p.until, d)
}

// addPace returns a + d, or the longest pace when the sum is larger.
func addPace(a, d time.Duration) time.Duration {
	if d > maxPace-max(a, 0) {
		return maxPace
	}
	return a + d
}

// maxPace is the longest pace, which a step of more bytes than the speed
// can pace in the range of a Duration waits for.
const maxPace = time.Duration(1<<63 - 1)

// paceOf returns the time to wait after a step that read and wrote n bytes
// at the speed in bytes for each second: n ÷ speed seconds, rounded down to
// a nanosecond. A speed that is not positive waits for no time.
func paceOf(n uint64, speed int64) time.Duration {
	if speed <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(n, uint64(time.Second))
	if hi >= uint64(speed) {
		return time.Duration(1<<63 - 1)
	}
	q, _ := bits.Div64(hi, lo, uint64(speed))
	return time.Duration(min(q, 1<<63-1))
}
