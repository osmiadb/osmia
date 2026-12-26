package memlimit

import (
	"math"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/opt"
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
	// MemtablesFloor is the smallest floor of the active and frozen memtables
	// of the storage engines of the node.
	MemtablesFloor = 32 << 20
	// MemtablesFloorMax caps the floor of the memtables pool at G/4 for
	// larger node budgets so reservations cannot shrink it below 64 MiB when
	// the budget is at least 256 MiB.
	MemtablesFloorMax = 64 << 20
	// ChunksFloor holds a few column chunks.
	ChunksFloor = 4 << 20
	// CachesFloor holds the warm part of the caches of a few Adjudicators.
	CachesFloor = 8 << 20
	// HistoryDivisor is the divisor of the node-wide cap on counted heap bytes
	// across all commit histories.
	HistoryDivisor = 8
	// HistoryFloor is the smallest node-wide cap on counted heap bytes across
	// all commit histories when a budget is set.
	HistoryFloor = 16 << 20
)

// Budget splits the working memory budget of a node into the pools that all
// its shards share: the memtables, the cache of the column chunks, and the
// caches of the Adjudicators. Each pool has a limit, which is its part of the
// budget, and which the pool keeps by evicting or flushing what it holds.
//
// Every Account belongs to a User. Reserved users (such as CommitHistory)
// take from the limit of each pool in proportion to its part, so that the
// pools and the reservations together stay within the sum of the parts. A
// reservation does not itself evict its owner; commit histories enforce their
// own node-wide cap via HistoryLimit. Apart and Unbounded users track live
// bytes without shrinking any pool. The limit of a pool never goes below its
// floor. The pool of the caches can pass its limit, because an owner that is
// within its own part gives nothing back; see Class.OverPart.
//
// NewBudget always returns a non-nil Budget. When memoryBudget <= 0 or
// memoryBudget == math.MaxInt64, HasLimit reports false, pool limits are
// math.MaxInt64, HistoryLimit is None, and Account and Used remain active.
// The methods of a nil Budget, of its nil Classes, and of their nil Accounts
// are also safe no-ops.
type Budget struct {
	limited  bool
	total    int64
	pooled   int64
	reserved atomic.Int64
	// memtables, chunks, and caches are the pools.
	memtables, chunks, caches *Class
	// users tracks the open Account count and live bytes of each User.
	users [CommitLogBuffers + 1]tally
}

// Class is a pool of a Budget.
type Class struct {
	b     *Budget
	share int64
	floor int64
	used  *tally
}

// tally is the sum of the bytes that the Accounts of one User hold, and the
// number of those that are open.
type tally struct{ bytes, open atomic.Int64 }

// NewBudget returns the Budget of the working memory budget memoryBudget, in
// bytes. It always returns a non-nil Budget. For 0, a negative budget, or
// math.MaxInt64 (the Go runtime value for no limit), HasLimit is false, pool
// limits are math.MaxInt64, and Account/Used continue tracking live bytes.
func NewBudget(memoryBudget int64) *Budget {
	b := &Budget{}
	if memoryBudget <= 0 || memoryBudget == math.MaxInt64 {
		b.memtables = &Class{b: b, share: math.MaxInt64, floor: math.MaxInt64, used: &b.users[Memtables]}
		b.chunks = &Class{b: b, share: math.MaxInt64, floor: math.MaxInt64, used: &b.users[ColumnarChunkCache]}
		b.caches = &Class{b: b, share: math.MaxInt64, floor: math.MaxInt64, used: &b.users[AdjudicatorCaches]}
		return b
	}
	b.limited = true
	b.total = memoryBudget
	class := func(u User, divisor, floor int64) *Class {
		c := &Class{b: b, share: max(memoryBudget/divisor, floor), floor: floor, used: &b.users[u]}
		b.pooled += c.share
		return c
	}
	memFloor := max(MemtablesFloor, min(MemtablesFloorMax, memoryBudget/MemtablesDivisor))
	b.memtables = class(Memtables, MemtablesDivisor, memFloor)
	b.chunks = class(ColumnarChunkCache, ChunksDivisor, ChunksFloor)
	b.caches = class(AdjudicatorCaches, CachesDivisor, CachesFloor)
	return b
}

// HasLimit reports whether b enforces a finite memory budget.
func (b *Budget) HasLimit() bool {
	return b != nil && b.limited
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

// Account returns a new open Account charged to u in b, or nil for a nil
// Budget.
func (b *Budget) Account(u User) *Account {
	if b == nil {
		return nil
	}
	rule := u.Rule()
	var group *atomic.Int64
	switch rule.Kind {
	case Pooled, Apart, Unbounded:
	case Reserved:
		group = &b.reserved
	}
	t := &b.users[u]
	t.open.Add(1)
	return &Account{total: t, group: group}
}

// Used returns the live bytes held by all Accounts of u in b.
func (b *Budget) Used(u User) int64 {
	if b == nil {
		return 0
	}
	_ = u.Rule()
	return b.users[u].bytes.Load()
}

// Reserved returns the bytes held by all Reserved Accounts of b.
func (b *Budget) Reserved() int64 {
	if b == nil {
		return 0
	}
	return b.reserved.Load()
}

// HistoryLimit returns the node-wide cap on counted heap bytes across all
// commit histories for b, or opt.None when there is no budget.
func (b *Budget) HistoryLimit() opt.Val[int64] {
	if b == nil || !b.limited {
		return opt.None[int64]()
	}
	return opt.Some(max(b.total/HistoryDivisor, HistoryFloor))
}

// Limit returns the limit of c now: its part of the budget, less its part of
// the reservations, and at least its floor. A nil Class or an unlimited Budget
// has no limit, and returns math.MaxInt64.
func (c *Class) Limit() int64 {
	if c == nil || !c.b.limited {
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

// Used returns the bytes that the Accounts of c hold.
func (c *Class) Used() int64 {
	if c == nil {
		return 0
	}
	return c.used.bytes.Load()
}

// OverPart reports whether an owner that holds held bytes of c has to give
// some of them back: c is over its limit, and held is more than the part of
// the owner, which is the limit divided by the number of the open Accounts
// of c. An owner within its part gives nothing back, so the owners that do
// nothing take from no other owner. The parts together are the limit. So
// while the limit and the number of open Accounts stay the same, owners that
// give back what they hold over their parts when they add bytes pass the
// limit by at most that limit once more, however many they are. What an
// owner cannot give back comes on top: entries not yet applied, and the
// newest entry per cache. When the limit falls, or when another Account opens,
// an owner that adds no bytes keeps what it held. If Accounts open one after
// another while owners fill them, the earlier ones keep more (up to 4.0 times
// the limit in a model with 30 owners), so the Accounts of a node must open
// before it serves.
func (c *Class) OverPart(held int64) bool {
	if c == nil || !c.b.limited {
		return false
	}
	limit := c.Limit()
	return c.Used() > limit && held > limit/max(c.used.open.Load(), 1)
}

// Account holds a part of the bytes of one User of a Budget: the bytes of one
// owner. Close gives them back at once, so an owner that ends gives back what
// it held, also when a call that ran before its end adds bytes after it. Its
// methods are safe for concurrent use.
type Account struct {
	total *tally
	group *atomic.Int64

	mu     sync.Mutex
	held   int64
	closed bool
}

func (a *Account) addLocked(delta int64) {
	a.held += delta
	a.total.bytes.Add(delta)
	if a.group != nil {
		a.group.Add(delta)
	}
}

// Add adds delta bytes to a. It does nothing after Close.
func (a *Account) Add(delta int64) {
	if a == nil || delta == 0 {
		return
	}
	a.mu.Lock()
	if !a.closed {
		a.addLocked(delta)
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
		a.addLocked(n - a.held)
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
		a.total.open.Add(-1)
		a.addLocked(-a.held)
	}
	a.mu.Unlock()
}
