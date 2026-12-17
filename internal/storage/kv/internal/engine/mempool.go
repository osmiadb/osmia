package engine

import (
	"math"
	"slices"
	"sync"
)

// memPool holds the bytes of the active and the frozen memtables of each
// engine of a Pool, and the limit of their sum. A Write that finds the sum
// over the limit flushes the largest memtables of the other engines itself,
// before it inserts its batch (Engine.relieve).
//
// Lock order: Engine.mu -> memPool.mu. The pool takes no lock of an engine
// while it holds mu.
type memPool struct {
	// limit returns the limit of the sum, or nil for no limit.
	limit func() int64

	mu sync.Mutex
	// engines holds the open engines of the pool, and used the sum of
	// their bytes. The pool keeps the bytes of each engine in its field
	// memHeld.
	engines []*Engine
	used    int64
}

// set sets the bytes of the memtables of e to n. The caller holds e.mu.
func (p *memPool) set(e *Engine, n int64) {
	p.mu.Lock()
	if !e.memJoined {
		e.memJoined = true
		p.engines = append(p.engines, e)
	}
	p.used += n - e.memHeld
	e.memHeld = n
	p.mu.Unlock()
}

// leave takes e out of the pool, with its bytes. The caller holds e.mu.
func (p *memPool) leave(e *Engine) {
	p.mu.Lock()
	if e.memJoined {
		p.engines = slices.DeleteFunc(p.engines, func(o *Engine) bool { return o == e })
		p.used -= e.memHeld
		e.memHeld, e.memJoined = 0, false
	}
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
	var v *Engine
	for _, e := range p.engines {
		if e == writer || e.memHeld == 0 || slices.Contains(skip, e) {
			continue
		}
		if v == nil || e.memHeld > v.memHeld || (e.memHeld == v.memHeld && e.storeID < v.storeID) {
			v = e
		}
	}
	return v
}

// chargeMem sets the bytes of the memtables of e in its pool: the bytes of
// its active memtable and of its frozen one. An active memtable with no
// batch counts no byte, so that the pool chooses no engine that has nothing
// to flush. The caller holds mu.
func (e *Engine) chargeMem() {
	var n int64
	if e.active.m.Last() > 0 {
		n = e.active.m.Size()
	}
	if e.frozen != nil {
		n += e.frozen.m.Size()
	}
	e.pool.mem.set(e, n)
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
	if !e.stepMu.TryLock() {
		return false
	}
	var r Result
	var err error
	if !e.closed.Load() {
		e.mu.Lock()
		if e.usable() == nil && e.active.m.Last() > 0 {
			e.freezeWanted = true
			e.freezeIfWanted()
		}
		e.mu.Unlock()
		r, err = e.step(true, whileFrozen, false)
	}
	e.stepMu.Unlock()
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
