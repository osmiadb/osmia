package queryprocessor

import (
	"context"

	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
)

// maxInProgress mirrors slotgate.MaxInProgress for package tests.
const maxInProgress = slotgate.MaxInProgress

// BeginSlot acquires one in-flight transaction or query slot on p without
// changing osmia_queries_active, for top-level MultiView queries that borrow
// slots on target shards.
func (p *Processor) BeginSlot() (func(), error) {
	return p.slots.BeginSlot()
}

func (p *Processor) allShardProcessors() []*Processor {
	if !p.multiShard {
		return []*Processor{p}
	}
	seen := map[*Processor]bool{p: true}
	out := []*Processor{p}
	add := func(sh Shard) {
		if sh == nil {
			return
		}
		if sub, ok := sh.Processor(); ok && !seen[sub] {
			seen[sub] = true
			out = append(out, sub)
		}
	}
	add(p.router.Meta())
	add(p.router.Global())
	for _, sh := range p.router.DataShards() {
		add(sh)
	}
	return out
}

// Drain makes the Query Processor refuse each new transaction and query with
// LEADER_UNAVAILABLE and waits until all active transactions and queries end.
func (p *Processor) Drain(ctx context.Context) error {
	procs := p.allShardProcessors()
	for _, sp := range procs {
		sp.slots.StartDrain()
	}
	for _, sp := range procs {
		if err := sp.slots.WaitDrain(ctx); err != nil {
			return err
		}
	}
	return nil
}

// StopWaiting ends the wait of each commit for the Journal across all shards
// and returns the waiting commit contexts.
func (p *Processor) StopWaiting() []context.Context {
	var all []context.Context
	for _, sp := range p.allShardProcessors() {
		all = append(all, sp.waiter.StopWaiting()...)
	}
	return all
}

// EndInProgress ends each transaction and query in progress on p with err.
func (p *Processor) EndInProgress(err error) { p.snapshots.EndAll(err) }

// ResumeNew makes snapshots taken after EndInProgress live again.
func (p *Processor) ResumeNew() { p.snapshots.Resume() }
