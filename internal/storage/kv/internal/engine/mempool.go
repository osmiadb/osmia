package engine

import (
	"context"
	"math"
	"slices"
	"sync"
)

// memPoolEntry holds one Engine's memtable accounting under memPool.mu so that
// Engine stores no field guarded by memPool.mu.
type memPoolEntry struct {
	engine  *Engine
	storeID uint32
	held    int64
}

// memPool holds the bytes of the active and the frozen memtables of each
// engine of a Pool, and the limit of their sum. A Write that finds the sum
// over the limit flushes the largest memtables of the other engines itself,
// before it inserts its batch (Engine.relieve).
//
// Lock order: versionState.mu -> memPool.mu. The pool reads no Engine field
// and acquires no Engine lock while it holds mu.
type memPool struct {
	// limit returns the limit of the sum, or nil for no limit.
	limit func() int64

	mu sync.Mutex
	// entries holds the open engines of the pool, and used holds the sum of
	// their held bytes.
	entries []*memPoolEntry
	used    int64
}

func newMemPool(limit func() int64) *memPool {
	return &memPool{limit: limit}
}

// set sets the bytes of the memtables of e to n. The caller holds e's
// versionState.mu.
func (p *memPool) set(e *Engine, n int64) {
	p.mu.Lock()
	idx := slices.IndexFunc(p.entries, func(en *memPoolEntry) bool {
		return en.storeID == e.storeID
	})
	var en *memPoolEntry
	if idx >= 0 {
		en = p.entries[idx]
	} else {
		en = &memPoolEntry{engine: e, storeID: e.storeID}
		p.entries = append(p.entries, en)
	}
	p.used += n - en.held
	en.held = n
	p.mu.Unlock()
}

// leave takes e out of the pool, with its bytes. The caller holds e's
// versionState.mu.
func (p *memPool) leave(e *Engine) {
	p.mu.Lock()
	p.entries = slices.DeleteFunc(p.entries, func(en *memPoolEntry) bool {
		if en.storeID != e.storeID {
			return false
		}
		p.used -= en.held
		return true
	})
	p.mu.Unlock()
}

// bytes returns the sum of the bytes of the memtables of the pool.
func (p *memPool) bytes() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.used
}

// max returns the limit of the sum now.
func (p *memPool) max() int64 {
	if p.limit == nil {
		return math.MaxInt64
	}
	return p.limit()
}

// victim returns the engine with the most bytes of memtables of the pool,
// other than writer and the engines of skip, when the sum is over the limit.
// It returns nil when the sum is not over the limit, or no such engine holds
// a byte.
func (p *memPool) victim(writer *Engine, skip []*Engine) *Engine {
	limit := p.max()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.used <= limit {
		return nil
	}
	var best *memPoolEntry
	for _, en := range p.entries {
		if en.engine == writer || en.held == 0 || slices.Contains(skip, en.engine) {
			continue
		}
		if best == nil || en.held > best.held || (en.held == best.held && en.storeID < best.storeID) {
			best = en
		}
	}
	if best == nil {
		return nil
	}
	return best.engine
}

type helpOutcome uint8

const (
	helpSkipped helpOutcome = iota
	helpRan
	helpSlotBusy
	helpDone
)

// relieve flushes the memtables of the other engines of the pool, on the
// goroutine of a Write of e, while the memtables of the pool hold more than
// their limit: it takes the engine with the largest memtables, freezes its
// active memtable, and runs a step of its flush. When a victim's step slot is
// busy and no other victim can run without waiting, it waits on that slot
// with flush priority (canceling if e breaks) so concurrent writers cannot
// bypass the pool memtable limit. The caller holds writeMu, and no other lock
// of e. The time that it takes counts as a stall of the Write.
func (e *Engine) relieve() {
	p := e.pool.mem
	var skip []*Engine
	var busy *Engine
	var endStall func()
	for {
		v := p.victim(e, skip)
		if v == nil {
			if busy == nil {
				break
			}
			v, busy = busy, nil
			if endStall == nil && e.onStall != nil {
				endStall = e.onStall()
			}
			switch v.help(true, e.brokenCtx) {
			case helpDone:
				skip = nil
			case helpRan:
				skip = nil
			case helpSkipped, helpSlotBusy:
				if e.fs.Err() != nil {
					if endStall != nil {
						endStall()
					}
					return
				}
				skip = append(skip, v)
			}
			continue
		}
		if endStall == nil && e.onStall != nil {
			endStall = e.onStall()
		}
		switch v.help(false, e.brokenCtx) {
		case helpRan:
			busy = nil
		case helpDone:
			busy = nil
		case helpSlotBusy:
			if busy == nil {
				busy = v
			}
			skip = append(skip, v)
		case helpSkipped:
			skip = append(skip, v)
		}
	}
	if endStall != nil {
		endStall()
	}
}

// help freezes the active memtable of e, and runs the next step while a
// frozen memtable waits: a flush, or a step that the order puts before it.
// The Write of another engine of the pool calls it, on its goroutine. When
// wait is false, it skips e immediately if its step slot is busy; when wait
// is true, it waits for the step slot with flush priority until granted or
// writerBroken is canceled. It holds the step slot while it takes e.steps, and
// only tries to take it: Close takes the two in the other order.
func (e *Engine) help(wait bool, writerBroken context.Context) helpOutcome {
	var release func()
	if e.acquireStep != nil {
		release = e.acquireStep(wait, writerBroken)
		if release == nil {
			if wait {
				return helpSkipped
			}
			return helpSlotBusy
		}
	}
	releaseOnce := func() {
		if release != nil {
			release()
		}
	}
	if wait && e.pool.mem.bytes() <= e.pool.mem.max() {
		releaseOnce()
		return helpDone
	}
	if !e.steps.tryLock() {
		releaseOnce()
		return helpSkipped
	}
	var r Result
	var err error
	if !e.closed.Load() {
		e.versions.freezeForHelp()
		r, err = e.step(true, whileFrozen, false, release)
	}
	releaseOnce()
	e.steps.unlock()
	ran := err == nil && r.Ran()
	if ran && e.helped != nil {
		e.helped(r)
	}
	e.tell()
	if ran {
		return helpRan
	}
	return helpSkipped
}

// MemtableBytes returns the bytes of the active and the frozen memtables of
// all the engines of the Pool.
func (p *Pool) MemtableBytes() int64 { return p.mem.bytes() }

// MemtableLimit returns the limit of MemtableBytes now, or math.MaxInt64 for
// no limit.
func (p *Pool) MemtableLimit() int64 { return p.mem.max() }
