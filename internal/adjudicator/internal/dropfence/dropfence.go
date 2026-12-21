// Package dropfence tracks active drop leases for one Consumer across
// chunked detach entries without exposing mutable state to callers.
//
// Invariants:
//
//   - Active reports true if and only if at least one acquired Lease has not
//     been released.
//   - Each Acquire assigns a unique monotonic token; Release clears the
//     Lease's token and matches by token, so a second release or releasing a
//     copied Lease cannot affect another concurrent holder's lease.
package dropfence

import (
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
)

type leaseToken uint64

// DropFence guards a Consumer against concurrent operations while one or more
// chunked drops detach its state. Its zero value is inactive and allocates no
// memory.
type DropFence struct {
	next leaseToken
	held []leaseToken
}

// Lease represents one caller's hold on a DropFence. Only the owning
// DropFence can issue or release a held Lease.
type Lease struct {
	owner *DropFence
	token opt.Val[leaseToken]
}

// Active reports whether at least one drop lease is currently held.
func (f *DropFence) Active() bool {
	return len(f.held) > 0
}

// Acquire records a new drop lease on f and returns its Lease.
func (f *DropFence) Acquire() Lease {
	f.next++
	tok := f.next
	f.held = append(f.held, tok)
	return Lease{owner: f, token: opt.Some(tok)}
}

// Release releases l if held by f and clears l's token. Because each Lease
// carries a unique monotonic token, a second release or releasing a copy of l
// cannot affect another holder's Lease. Releasing a nil, zero, already
// released, or foreign Lease does nothing.
func (f *DropFence) Release(l *Lease) {
	if l == nil {
		return
	}
	tok, ok := l.token.Get()
	if !ok || l.owner != f {
		return
	}
	l.token = opt.None[leaseToken]()
	if i := slices.Index(f.held, tok); i >= 0 {
		f.held = slices.Delete(f.held, i, i+1)
		if len(f.held) == 0 {
			f.held = nil
		}
	}
}
