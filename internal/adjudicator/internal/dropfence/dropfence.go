// Package dropfence tracks active drop leases for one Consumer across
// chunked detach entries without exposing mutable state to callers.
//
// Invariants:
//
//   - Active reports true if and only if at least one acquired Lease has not
//     been released.
//   - Release is idempotent for a Lease and clears its token so a second
//     release cannot drop another concurrent holder's lease.
package dropfence

import "slices"

// DropFence guards a Consumer against concurrent operations while one or more
// chunked drops detach its state. Its zero value is inactive and allocates no
// memory.
type DropFence struct {
	next   uint64
	active uint64
	extra  []uint64
}

// Lease represents one caller's hold on a DropFence. Only the owning
// DropFence can issue or release a non-zero Lease.
type Lease struct {
	owner *DropFence
	token uint64
}

// Active reports whether at least one drop lease is currently held.
func (f *DropFence) Active() bool {
	return f.active != 0
}

// Acquire records a new drop lease on f and returns its Lease.
func (f *DropFence) Acquire() Lease {
	f.next++
	tok := f.next
	if f.active == 0 {
		f.active = tok
	} else {
		f.extra = append(f.extra, tok)
	}
	return Lease{owner: f, token: tok}
}

// Release releases l if held by f and clears l. Releasing a zero, already
// released, or foreign Lease does nothing.
func (f *DropFence) Release(l *Lease) {
	if l.token == 0 || l.owner != f {
		return
	}
	tok := l.token
	l.owner = nil
	l.token = 0
	if f.active == tok {
		if len(f.extra) == 0 {
			f.active = 0
			return
		}
		f.active = f.extra[0]
		f.extra = f.extra[1:]
		if len(f.extra) == 0 {
			f.extra = nil
		}
		return
	}
	if i := slices.Index(f.extra, tok); i >= 0 {
		f.extra = slices.Delete(f.extra, i, i+1)
		if len(f.extra) == 0 {
			f.extra = nil
		}
	}
}
