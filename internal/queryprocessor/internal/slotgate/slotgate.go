// Package slotgate tracks in-flight transactions and queries against a global
// concurrency limit and coordinates graceful drain.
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

// Gate tracks active request counts by kind, rejects new requests once draining
// starts or MaxInProgress is reached, and wakes WaitDrain when active drops to
// zero. Its methods are safe for concurrent use.
type Gate struct {
	onInProgress func(kind string, n int)

	mu       sync.Mutex
	active   int
	kinds    map[string]int
	draining bool
	idle     chan struct{}
}

// New returns an empty Gate reporting per-kind active count changes to
// onInProgress when non-nil.
func New(onInProgress func(kind string, n int)) *Gate {
	return &Gate{onInProgress: onInProgress, kinds: map[string]int{}}
}

// Begin counts a transaction or a query of the kind kind that starts. It fails
// with LEADER_UNAVAILABLE after StartDrain began, and with SERVER_BUSY when
// MaxInProgress transactions and queries are in progress.
func (g *Gate) Begin(kind string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.admitLocked(); err != nil {
		return err
	}
	g.active++
	g.kinds[kind]++
	if g.onInProgress != nil {
		g.onInProgress(kind, g.kinds[kind])
	}
	return nil
}

// End counts the end of a transaction or a query of the kind kind that Begin
// counted.
func (g *Gate) End(kind string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active--
	g.kinds[kind]--
	if g.onInProgress != nil {
		g.onInProgress(kind, g.kinds[kind])
	}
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
// returning ctx's error if ctx ends first.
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
