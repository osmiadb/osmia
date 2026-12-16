package memlimit

import (
	"math"
	"sync"
	"sync/atomic"
)

// The parts of the working memory budget of a node that its pools take: a
// pool takes the budget divided by its divisor. The block cache of the
// storage engine takes its part apart from these pools.
const (
	// MemtablesDivisor is the divisor of the active and frozen memtables of
	// all the storage engines of the node.
	MemtablesDivisor = 4
	// ChunksDivisor is the divisor of the cache of the column chunks.
	ChunksDivisor = 32
	// CachesDivisor is the divisor of the caches of the Adjudicators of all
	// the shards that the node leads.
	CachesDivisor = 8
)

// The floors of the pools: the limit of a pool never goes below its floor,
// whatever the reservation.
const (
	// MemtablesFloor holds the active and the frozen memtable of one
	// storage engine, so that each engine can fill its active memtable up
	// to its own size while another flushes.
	MemtablesFloor = 32 << 20
	// ChunksFloor holds a few column chunks.
	ChunksFloor = 4 << 20
	// CachesFloor holds the warm part of the caches of a few Adjudicators.
	CachesFloor = 8 << 20
)

// Budget splits the working memory budget of a node into the pools that all
// its shards share: the memtables, the cache of the column chunks, and the
// caches of the Adjudicators. Each pool has a limit, which is its part of the
// budget, and which the pool keeps by evicting or flushing what it holds.
//
// The memory that no pool can give back, such as the history of the
// committed writes, is a reservation. A reservation takes from the limit of
// each pool in proportion to its part, so that the pools and the
// reservations together stay within the sum of the parts. A reservation
// never makes its owner drop anything: only the pools give memory back. The
// limit of a pool never goes below its floor.
//
// The methods of a nil Budget, of its nil Classes, and of their nil Accounts
// are safe: a nil Class has no limit, and a nil Account counts nothing.
type Budget struct {
	pooled   int64
	reserved atomic.Int64
	// memtables, chunks, and caches are the pools.
	memtables, chunks, caches *Class
}

// Class is a pool of a Budget.
type Class struct {
	b     *Budget
	share int64
	floor int64
	used  atomic.Int64
}

// NewBudget returns the Budget of the working memory budget memoryBudget, in
// bytes. It returns nil for no budget: 0, a negative budget, and
// math.MaxInt64, which is the memory limit of the Go runtime when there is no
// limit.
func NewBudget(memoryBudget int64) *Budget {
	if memoryBudget <= 0 || memoryBudget == math.MaxInt64 {
		return nil
	}
	b := &Budget{}
	class := func(divisor, floor int64) *Class {
		c := &Class{b: b, share: max(memoryBudget/divisor, floor), floor: floor}
		b.pooled += c.share
		return c
	}
	b.memtables = class(MemtablesDivisor, MemtablesFloor)
	b.chunks = class(ChunksDivisor, ChunksFloor)
	b.caches = class(CachesDivisor, CachesFloor)
	return b
}

// Memtables returns the pool of the active and frozen memtables of all the
// storage engines of the node, or nil for a nil Budget.
func (b *Budget) Memtables() *Class {
	if b == nil {
		return nil
	}
	return b.memtables
}

// Chunks returns the pool of the cache of the column chunks, or nil for a
// nil Budget.
func (b *Budget) Chunks() *Class {
	if b == nil {
		return nil
	}
	return b.chunks
}

// Caches returns the pool of the caches of the Adjudicators of all the
// shards that the node leads, or nil for a nil Budget.
func (b *Budget) Caches() *Class {
	if b == nil {
		return nil
	}
	return b.caches
}

// Reservation returns a new Account of the reservations of b.
func (b *Budget) Reservation() *Account {
	if b == nil {
		return nil
	}
	return &Account{total: &b.reserved}
}

// Reserved returns the bytes that the Accounts of the reservations of b
// hold.
func (b *Budget) Reserved() int64 {
	if b == nil {
		return 0
	}
	return b.reserved.Load()
}

// Limit returns the limit of c now: its part of the budget, less its part of
// the reservations, and at least its floor. A nil Class has no limit, and
// returns math.MaxInt64.
func (c *Class) Limit() int64 {
	if c == nil {
		return math.MaxInt64
	}
	r := max(c.b.reserved.Load(), 0)
	if r >= c.b.pooled {
		return c.floor
	}
	// share × r ÷ pooled, without the overflow of the product: r < pooled.
	taken := int64(float64(c.share) * (float64(r) / float64(c.b.pooled)))
	return max(c.share-taken, c.floor)
}

// Account returns a new Account of the bytes of c.
func (c *Class) Account() *Account {
	if c == nil {
		return nil
	}
	return &Account{total: &c.used}
}

// Used returns the bytes that the Accounts of c hold.
func (c *Class) Used() int64 {
	if c == nil {
		return 0
	}
	return c.used.Load()
}

// Over reports whether the Accounts of c hold more than its limit.
func (c *Class) Over() bool {
	return c != nil && c.used.Load() > c.Limit()
}

// Account holds a part of the bytes of a Class or of the reservations of a
// Budget: the bytes of one owner. Close gives them back at once, so an owner
// that ends gives back what it held, also when a call that ran before its
// end adds bytes after it. Its methods are safe for concurrent use.
type Account struct {
	total *atomic.Int64

	mu     sync.Mutex
	held   int64
	closed bool
}

// Add adds delta bytes to a. It does nothing after Close.
func (a *Account) Add(delta int64) {
	if a == nil || delta == 0 {
		return
	}
	a.mu.Lock()
	if !a.closed {
		a.held += delta
		a.total.Add(delta)
	}
	a.mu.Unlock()
}

// Set sets the bytes of a to n. It does nothing after Close.
func (a *Account) Set(n int64) {
	if a == nil {
		return
	}
	a.mu.Lock()
	if !a.closed {
		a.total.Add(n - a.held)
		a.held = n
	}
	a.mu.Unlock()
}

// Close gives back the bytes of a. Later calls of Add and Set do nothing.
func (a *Account) Close() {
	if a == nil {
		return
	}
	a.mu.Lock()
	if !a.closed {
		a.closed = true
		a.total.Add(-a.held)
		a.held = 0
	}
	a.mu.Unlock()
}
