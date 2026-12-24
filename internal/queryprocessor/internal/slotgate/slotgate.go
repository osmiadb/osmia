// Package slotgate tracks in-flight transactions and queries against a
// per-shard concurrency limit and coordinates graceful drain.
//
// # Invariants
//
//   - Gate.counted equals the sum of all per-kind counts in Gate.kinds plus the
//     number of active anonymous slots acquired via BeginSlot(Counted).
//   - Gate.bypass equals the number of active bypass slots acquired via
//     BeginSlot(Bypass).
//   - Once StartDrain or WaitDrain runs, draining remains true permanently and
//     every subsequent Begin or BeginSlot fails with LEADER_UNAVAILABLE
//     without changing counted, bypass, or kinds.
//   - counted never exceeds MaxInProgress; bypass is not bounded by
//     MaxInProgress and never changes kinds or invokes onInProgress. A failed
//     Begin or BeginSlot changes no state and invokes no callback.
//   - WaitDrain returns nil only after draining is true and both counted and
//     bypass reach 0.
//   - Gate.onInProgress is non-nil (enforced as a constructor precondition of
//     New).
package slotgate

import (
	"context"
	"fmt"
	"sync"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// MaxInProgress is the limit of the transactions and the queries in progress,
// for one shard. One is in progress from Begin to End.
const MaxInProgress = 1000

// Admission selects whether an acquired anonymous slot counts against
// MaxInProgress or bypasses it while still honoring drain.
type Admission uint8

const (
	// Counted acquires an anonymous slot counted against MaxInProgress.
	Counted Admission = iota + 1
	// Bypass acquires a diagnostic or job-control slot that bypasses
	// MaxInProgress while still honoring drain.
	Bypass
)

// Kind identifies the category of an in-flight transaction or query counted by
// Gate.
type Kind uint8

const (
	KindBatch Kind = iota + 1
	KindInteractive
	KindQuery
)

// String returns the metrics label for k.
func (k Kind) String() string {
	switch k {
	case KindBatch:
		return "BATCH_TX"
	case KindInteractive:
		return "INTERACTIVE_TX"
	case KindQuery:
		return "QUERY"
	}
	return fmt.Sprintf("UNKNOWN_KIND_%d", k)
}

// Gate tracks active request counts by Kind, rejects new requests once draining
// starts or MaxInProgress is reached, and wakes WaitDrain when active drops to
// zero. Its methods are safe for concurrent use.
type Gate struct {
	onInProgress func(kind Kind, n int)

	mu       sync.Mutex
	counted  int
	bypass   int
	kinds    map[Kind]int
	draining bool
	idle     chan struct{}
}

// New returns an empty Gate reporting per-kind active count changes to
// onInProgress, which must be non-nil.
func New(onInProgress func(kind Kind, n int)) *Gate {
	return &Gate{onInProgress: onInProgress, kinds: map[Kind]int{}}
}

// Begin counts a transaction or a query of the kind kind that starts. It fails
// with LEADER_UNAVAILABLE after StartDrain began, and with SERVER_BUSY when
// MaxInProgress transactions and queries are in progress. A Begin that fails
// counts nothing. The caller calls End with the same kind when the request
// ends.
func (g *Gate) Begin(kind Kind) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.admitLocked(); err != nil {
		return err
	}
	g.counted++
	g.kinds[kind]++
	g.onInProgress(kind, g.kinds[kind])
	return nil
}

// End counts the end of a transaction or a query of the kind kind that Begin
// counted.
func (g *Gate) End(kind Kind) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.counted--
	g.kinds[kind]--
	g.onInProgress(kind, g.kinds[kind])
	g.notifyIdleLocked()
}

// BeginSlot acquires one anonymous in-flight slot using mode without changing
// per-kind active metrics. Counted slots enforce MaxInProgress; Bypass slots
// ignore MaxInProgress. Both fail with LEADER_UNAVAILABLE once drain starts
// and block WaitDrain until the returned release function runs.
func (g *Gate) BeginSlot(mode Admission) (func(), error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch mode {
	case Counted:
		if err := g.admitLocked(); err != nil {
			return nil, err
		}
		g.counted++
		return func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			g.counted--
			g.notifyIdleLocked()
		}, nil
	case Bypass:
		release, _, err := g.beginBypassLocked()
		return release, err
	}
	return nil, dberr.Internal(fmt.Errorf("invalid slotgate admission mode %d", mode))
}

// BeginBypass acquires an anonymous slot bypassing MaxInProgress while still
// honoring drain, and reports whether counted slots were at or above
// MaxInProgress at admission time.
func (g *Gate) BeginBypass() (release func(), atCapacity bool, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.beginBypassLocked()
}

func (g *Gate) beginBypassLocked() (func(), bool, error) {
	if g.draining {
		return nil, false, dberr.New(reasons.LeaderUnavailable, "the server is stopping, and starts no new transaction or query")
	}
	atCapacity := g.counted >= MaxInProgress
	g.bypass++
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.bypass--
		g.notifyIdleLocked()
	}, atCapacity, nil
}

// Counted returns the number of active counted foreground slots.
func (g *Gate) Counted() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.counted
}

// StartDrain marks the gate draining so subsequent Begin and BeginSlot calls
// fail with LEADER_UNAVAILABLE.
func (g *Gate) StartDrain() {
	g.mu.Lock()
	g.draining = true
	g.mu.Unlock()
}

// WaitDrain marks the gate draining and waits until all active counted and
// bypass slots finish, returning ctx's error if ctx ends first. After
// WaitDrain returns nil, no counted or bypass transaction or query reads the
// state.
func (g *Gate) WaitDrain(ctx context.Context) error {
	g.mu.Lock()
	g.draining = true
	active := g.counted + g.bypass
	if active == 0 {
		g.mu.Unlock()
		return nil
	}
	if g.idle == nil {
		g.idle = make(chan struct{})
	}
	idle := g.idle
	g.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for the %d transactions and queries in progress: %w", active, ctx.Err())
	}
}

func (g *Gate) admitLocked() error {
	if g.draining {
		return dberr.New(reasons.LeaderUnavailable, "the server is stopping, and starts no new transaction or query")
	}
	if g.counted >= MaxInProgress {
		return dberr.New(reasons.ServerBusy, fmt.Sprintf("the server did not run the request, because %d transactions and queries are in progress, at the limit of %d", g.counted, MaxInProgress),
			dberr.Field(reasons.MetadataLimit, "transactions_in_progress"))
	}
	return nil
}

func (g *Gate) notifyIdleLocked() {
	if g.counted+g.bypass == 0 && g.idle != nil {
		close(g.idle)
		g.idle = nil
	}
}
