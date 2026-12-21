package engine

import (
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

// relieve flushes the memtables of the other engines of the pool, on the
// goroutine of a Write of e, while the memtables of the pool hold more than
// their limit: it takes the engine with the largest memtables, freezes its
// active memtable, and runs a step of its flush. It skips an engine whose
// step it cannot run at once, because a step of the engine runs, and an
// engine whose step ran nothing. So it never waits for another goroutine,
// and it ends when the sum is within the limit, or no other engine can
// give back a byte. The caller holds writeMu, and no other lock of e. The
// time that it takes counts as a stall of the Write.
func (e *Engine) relieve() {
	p := e.pool.mem
	var skip []*Engine
	var endStall func()
	for {
		v := p.victim(e, skip)
		if v == nil {
			break
		}
		if endStall == nil && e.onStall != nil {
			endStall = e.onStall()
		}
		if !v.help() {
			skip = append(skip, v)
		}
	}
	if endStall != nil {
		endStall()
	}
}

// help freezes the active memtable of e, and runs the next step while a
// frozen memtable waits: a flush, or a step that the order puts before it.
// The Write of another engine of the pool calls it, on its goroutine. It
// reports whether a step ran. It runs nothing when a step of e runs, or e
// closed: it does not wait for the lock of the steps, nor for the rewrite
// of a value file that checks its values. A step that breaks e
// breaks e alone, and e reports it to its owner.
func (e *Engine) help() bool {
	if !e.steps.tryLock() {
		return false
	}
	var r Result
	var err error
	if !e.closed.Load() {
		e.versions.freezeForHelp()
		r, err = e.step(true, whileFrozen, false)
	}
	e.steps.unlock()
	ran := err == nil && r.Ran()
	if ran && e.helped != nil {
		e.helped(r)
	}
	e.tell()
	return ran
}

// MemtableBytes returns the bytes of the active and the frozen memtables of
// all the engines of the Pool.
func (p *Pool) MemtableBytes() int64 { return p.mem.bytes() }

// MemtableLimit returns the limit of MemtableBytes now, or math.MaxInt64 for
// no limit.
func (p *Pool) MemtableLimit() int64 { return p.mem.max() }
