// Package slotgate tracks in-flight transactions and queries against a global
// concurrency limit and coordinates graceful drain.
//
// # Invariants
//
//   - Gate.active equals the sum of all per-kind counts in Gate.kinds plus the
//     number of active anonymous slots acquired via BeginSlot.
//   - Once StartDrain or WaitDrain runs, draining remains true permanently and
//     every subsequent Begin or BeginSlot fails with LEADER_UNAVAILABLE without
//     changing active or kinds.
//   - active never exceeds MaxInProgress; a failed Begin or BeginSlot changes
//     no state and invokes no callback.
//   - WaitDrain returns nil only after draining is true and active reaches 0.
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
// for the whole instance. One is in progress from Begin to End.
const MaxInProgress = 1000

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
	active   int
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
	g.active++
	g.kinds[kind]++
	g.onInProgress(kind, g.kinds[kind])
	return nil
}

// End counts the end of a transaction or a query of the kind kind that Begin
// counted.
func (g *Gate) End(kind Kind) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active--
	g.kinds[kind]--
	g.onInProgress(kind, g.kinds[kind])
	g.notifyIdleLocked()
}

// BeginSlot acquires one in-flight slot without changing per-kind active
// metrics, for queries that borrow slots on target shards.
func (g *Gate) BeginSlot() (func(), error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.admitLocked(); err != nil {
		return nil, err
	}
	g.active++
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.active--
		g.notifyIdleLocked()
	}, nil
}

// StartDrain marks the gate draining so subsequent Begin and BeginSlot calls
// fail with LEADER_UNAVAILABLE.
func (g *Gate) StartDrain() {
	g.mu.Lock()
	g.draining = true
	g.mu.Unlock()
}

// WaitDrain marks the gate draining and waits until all active slots finish,
// returning ctx's error if ctx ends first. After WaitDrain returns nil, no
// counted transaction or query reads the state.
func (g *Gate) WaitDrain(ctx context.Context) error {
	g.mu.Lock()
	g.draining = true
	if g.active == 0 {
		g.mu.Unlock()
		return nil
	}
	if g.idle == nil {
		g.idle = make(chan struct{})
	}
	idle, active := g.idle, g.active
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
	if g.active >= MaxInProgress {
		return dberr.New(reasons.ServerBusy, fmt.Sprintf("the server did not run the request, because %d transactions and queries are in progress, at the limit of %d", g.active, MaxInProgress),
			dberr.Field(reasons.MetadataLimit, "transactions_in_progress"))
	}
	return nil
}

func (g *Gate) notifyIdleLocked() {
	if g.active == 0 && g.idle != nil {
		close(g.idle)
		g.idle = nil
	}
}
