package queryprocessor

import (
	"context"

	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
)

// SlotAdmission selects whether an acquired in-flight slot counts against
// slotgate.MaxInProgress or bypasses it while still honoring drain.
type SlotAdmission = slotgate.Admission

const (
	// SlotCounted counts the slot against slotgate.MaxInProgress.
	SlotCounted = slotgate.Counted
	// SlotBypass bypasses slotgate.MaxInProgress while still honoring drain.
	SlotBypass = slotgate.Bypass
)

// BeginSlot acquires one in-flight transaction or query slot on p using mode
// without changing osmia_queries_active, for top-level MultiView queries that
// borrow slots on target shards.
func (p *Processor) BeginSlot(mode SlotAdmission) (func(), error) {
	return p.slots.BeginSlot(mode)
}

func (p *Processor) allShardProcessors() []*Processor {
	if !p.sharedRefs.IsMultiShard() {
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
// LEADER_UNAVAILABLE. Then it waits until the transactions and the queries
// in progress end, and returns nil. It returns an error when ctx ends first.
// After Drain returned nil, no transaction and no query reads the state.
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

// StopWaiting ends the wait of each commit for the Journal. A commit whose
// entry the Journal has not committed returns COMMIT_RESULT_UNKNOWN at
// once, because the Journal took the entry and can still commit it. A
// commit whose entry is committed returns nil at once, without waiting for
// the State Machine to apply the entry. The commits that hand their entries
// to the Journal after StopWaiting do not wait either.
//
// StopWaiting returns the contexts of the commits that wait for the Log
// Layer or for the State Machine when it is called: the commits that hand
// their entries to the Journal, and the commits whose entries it took.
// Each context is the one that the caller gave to ExecuteTx. The server
// calls StopWaiting when the limit of the wait after SIGTERM passes, and
// answers these commits before it closes their connections.
func (p *Processor) StopWaiting() []context.Context {
	var all []context.Context
	for _, sp := range p.allShardProcessors() {
		all = append(all, sp.adj.StopWaiting()...)
	}
	return all
}

// EndInProgress ends each transaction and each query in progress on p, the
// Processor of one shard, with err: a transaction or a query that waits for
// its client ends at once and closes its views, and one that runs a
// statement fails at its next check of its snapshot. Each snapshot that p
// takes until ResumeNew fails in the same way. The node calls it when the
// shard stops leading, so that no request of the term reads its views.
func (p *Processor) EndInProgress(err error) { p.snapshots.EndAll(err) }

// ResumeNew makes the snapshots that p takes after it live again, after
// EndInProgress.
func (p *Processor) ResumeNew() { p.snapshots.Resume() }

// ClosePlanCache clears the plan cache of p and releases its memory account.
func ClosePlanCache(p *Processor) {
	if p == nil || p.reader == nil {
		return
	}
	p.plans.Close()
}
