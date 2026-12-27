package journaltest

import (
	"context"
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/opt"
)

// ApplyGate blocks a single shard's journal.Log from passing committed entries
// or snapshots past a configured LSN to its StateMachine. Because LSNs are
// per-shard, wrap each target shard's journal.Log with its own ApplyGate.
//
// Waiting happens inside the journal.StateMachine decorator before invoking
// the wrapped StateMachine, outside production apply locks. Callers passing a
// gated log to a durable node.Node must call Release before Node.Close,
// because Node.Close drains committed entries using context.Background.
type ApplyGate struct {
	mu    sync.Mutex
	cond  *sync.Cond
	limit opt.Val[logentry.LSN]
}

// NewApplyGate returns an open ApplyGate.
func NewApplyGate() *ApplyGate {
	g := &ApplyGate{}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// Log returns a journal.Log that forwards all methods to l and waits inside
// Run before applying entries or installing snapshots whose LSN exceeds the
// gate's limit.
func (g *ApplyGate) Log(l journal.Log) journal.Log {
	return &gatedLog{Log: l, gate: g}
}

// HoldAfter blocks entries and snapshots with LSN > lsn until a subsequent
// HoldAfter raises the limit or Release opens the gate.
func (g *ApplyGate) HoldAfter(lsn logentry.LSN) {
	g.mu.Lock()
	g.limit = opt.Some(lsn)
	g.cond.Broadcast()
	g.mu.Unlock()
}

// Release clears the hold limit and wakes all waiting Run calls.
func (g *ApplyGate) Release() {
	g.mu.Lock()
	g.limit = opt.None[logentry.LSN]()
	g.cond.Broadcast()
	g.mu.Unlock()
}

// Limit returns the current hold limit, or None when the gate is open.
func (g *ApplyGate) Limit() opt.Val[logentry.LSN] {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.limit
}

func (g *ApplyGate) broadcast() {
	g.mu.Lock()
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *ApplyGate) wait(ctx context.Context, lsn logentry.LSN) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	for {
		limit, held := g.limit.Get()
		if !held || lsn <= limit {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		g.cond.Wait()
	}
}

type gatedLog struct {
	journal.Log
	gate *ApplyGate
}

func (l *gatedLog) Run(ctx context.Context, sm journal.StateMachine) error {
	stop := context.AfterFunc(ctx, l.gate.broadcast)
	defer stop()
	return l.Log.Run(ctx, gatedStateMachine{StateMachine: sm, gate: l.gate, ctx: ctx})
}

type gatedStateMachine struct {
	journal.StateMachine
	gate *ApplyGate
	ctx  context.Context
}

func (s gatedStateMachine) Apply(ticket logentry.Ticket, data []byte) error {
	if err := s.gate.wait(s.ctx, ticket.LSN()); err != nil {
		return err
	}
	return s.StateMachine.Apply(ticket, data)
}

func (s gatedStateMachine) InstallSnapshot(snap journal.Snapshot) error {
	if err := s.gate.wait(s.ctx, snap.LSN()); err != nil {
		return err
	}
	return s.StateMachine.InstallSnapshot(snap)
}
