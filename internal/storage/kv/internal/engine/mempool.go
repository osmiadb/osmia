package engine

import (
	"math"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// memPoolEntry holds one Engine's memtable accounting under memPool.mu so that
// Engine stores no field guarded by memPool.mu.
type memPoolEntry struct {
	engine    *Engine
	storeID   uint32
	active    int64
	frozen    int64
	hasFrozen bool
}

func (en *memPoolEntry) held() int64 { return en.active + en.frozen }

// memPool tracks the active and frozen memtable bytes across all engines of a
// Pool, enforces room queries and flush initiation for the node gate and
// startup replay, and invokes OnFreed callbacks outside all locks after every
// flush and when a store closes or breaks.
//
// Lock order: versionState.mu -> memPool.mu -> memlimit.Account.mu. The pool
// reads no Engine field and acquires no Engine lock while it holds mu.
type memPool struct {
	// limit returns the limit of the sum, or nil for no limit.
	limit func() int64
	// acct, when non-nil, tracks used.
	acct *memlimit.Account

	mu sync.Mutex
	// entries holds the open engines of the pool, and used holds the sum of
	// their held bytes.
	entries []*memPoolEntry
	used    int64
	// broken becomes true when any store of the pool breaks or the pool
	// closes, after which hasRoom always returns true. notifyPending stays
	// true between setBroken and the single OnFreed call of notifyBroken.
	broken        bool
	notifyPending bool
	onFreed       []func()
}

func newMemPool(limit func() int64, acct *memlimit.Account) *memPool {
	return &memPool{limit: limit, acct: acct}
}

// set sets the active and frozen memtable bytes of e. The caller holds e's
// versionState.mu.
func (p *memPool) set(e *Engine, active, frozen int64, hasFrozen bool) {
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
	prev := en.held()
	en.active = active
	en.frozen = frozen
	en.hasFrozen = hasFrozen
	p.used += en.held() - prev
	p.acct.Set(p.used)
	p.mu.Unlock()
}

// leave takes e out of the pool, with its bytes. The caller holds e's
// versionState.mu, and calls notifyFreed after releasing its locks.
func (p *memPool) leave(e *Engine) {
	p.mu.Lock()
	p.entries = slices.DeleteFunc(p.entries, func(en *memPoolEntry) bool {
		if en.storeID != e.storeID {
			return false
		}
		p.used -= en.held()
		return true
	})
	p.acct.Set(p.used)
	p.mu.Unlock()
}

func (p *memPool) closeAccount() {
	p.mu.Lock()
	p.acct.Close()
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

func (p *memPool) hasRoomLocked(limit, waiting int64) bool {
	if p.broken || limit == math.MaxInt64 {
		return true
	}
	if waiting < 0 {
		return p.used < limit
	}
	return p.used < limit && waiting < limit-p.used
}

// hasRoom reports whether memtable bytes plus waiting bytes are strictly below
// the current pool limit, or whether the pool is broken or unlimited.
func (p *memPool) hasRoom(waiting int64) bool {
	_, _, ok := p.checkRoom(waiting)
	return ok
}

// checkRoom returns a consistent (used, limit, ok) snapshot evaluated against
// the same limit reading under p.mu.
func (p *memPool) checkRoom(waiting int64) (used, limit int64, ok bool) {
	limit = p.max()
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.used, limit, p.hasRoomLocked(limit, waiting)
}

// makeRoom reads the limit once and, if room is absent and active memtables
// hold at least half of the limit, freezes the largest active memtable that
// has no frozen memtable. It reports whether room exists now.
func (p *memPool) makeRoom(waiting int64) bool {
	limit := p.max()
	p.mu.Lock()
	if p.hasRoomLocked(limit, waiting) {
		p.mu.Unlock()
		return true
	}
	var activeTotal int64
	var best *memPoolEntry
	for _, en := range p.entries {
		activeTotal += en.active
		if en.hasFrozen || en.active == 0 {
			continue
		}
		if best == nil || en.active > best.active || (en.active == best.active && en.storeID < best.storeID) {
			best = en
		}
	}
	var victim *Engine
	if activeTotal >= limit-limit/2 && best != nil {
		victim = best.engine
	}
	p.mu.Unlock()
	if victim != nil {
		if err := victim.Freeze(); err != nil {
			return p.hasRoom(waiting)
		}
	}
	return false
}

// addOnFreed registers fn to run outside all locks after every flush and when
// a store closes or breaks.
func (p *memPool) addOnFreed(fn func()) {
	if fn == nil {
		return
	}
	p.mu.Lock()
	p.onFreed = append(p.onFreed, fn)
	p.mu.Unlock()
}

// notifyFreed invokes all registered OnFreed callbacks outside p.mu.
func (p *memPool) notifyFreed() {
	p.mu.Lock()
	cbs := slices.Clone(p.onFreed)
	p.mu.Unlock()
	for _, fn := range cbs {
		fn()
	}
}

// setBroken disables further memory gating without invoking OnFreed
// callbacks, because a break can happen under an Engine lock.
func (p *memPool) setBroken() {
	p.mu.Lock()
	if !p.broken {
		p.broken = true
		p.notifyPending = true
	}
	p.mu.Unlock()
}

// notifyBroken invokes all registered OnFreed callbacks once after setBroken,
// outside p.mu. Callers must hold no Engine locks.
func (p *memPool) notifyBroken() {
	p.mu.Lock()
	if !p.notifyPending {
		p.mu.Unlock()
		return
	}
	p.notifyPending = false
	cbs := slices.Clone(p.onFreed)
	p.mu.Unlock()
	for _, fn := range cbs {
		fn()
	}
}

// HasRoom reports whether memtable bytes plus waiting bytes are strictly below
// the current pool limit (or true after any store break or pool close).
func (p *Pool) HasRoom(waiting int64) bool { return p.mem.hasRoom(waiting) }

// MakeRoom reads the pool limit once and, when room is absent and active
// memtables hold at least half of the limit, freezes the largest active
// memtable without a frozen memtable. It reports whether room exists now.
func (p *Pool) MakeRoom(waiting int64) bool { return p.mem.makeRoom(waiting) }

// OnFreed registers fn to run outside all locks after every flush and when a
// store of the Pool closes or breaks.
func (p *Pool) OnFreed(fn func()) { p.mem.addOnFreed(fn) }

// MemtableBytes returns the bytes of the active and the frozen memtables of
// all the engines of the Pool.
func (p *Pool) MemtableBytes() int64 { return p.mem.bytes() }

// MemtableLimit returns the limit of MemtableBytes now, or math.MaxInt64 for
// no limit.
func (p *Pool) MemtableLimit() int64 { return p.mem.max() }
