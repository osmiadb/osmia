package queryprocessor

import (
	"context"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// maxInProgress is the limit of the transactions and the queries in
// progress, for the whole instance. One is in progress from begin to end.
const maxInProgress = 1000

// begin counts a transaction or a query of the kind kind that starts. It
// fails with LEADER_UNAVAILABLE after Drain began, and with SERVER_BUSY when
// maxInProgress transactions and queries are in progress. A begin that
// fails counts nothing. The caller calls end with the same kind when the
// transaction or the query ends.
func (p *Processor) begin(kind string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.draining {
		return dberr.New(reasons.LeaderUnavailable, "the server is stopping, and starts no new transaction or query")
	}
	if p.active >= maxInProgress {
		return dberr.New(reasons.ServerBusy, fmt.Sprintf("the server did not run the request, because %d transactions and queries are in progress, at the limit of %d", p.active, maxInProgress),
			dberr.Field(reasons.MetadataLimit, "transactions_in_progress"))
	}
	p.active++
	p.kinds[kind]++
	p.metrics.InProgress(kind, p.kinds[kind])
	return nil
}

// end counts the end of a transaction or a query of the kind kind that
// begin counted.
func (p *Processor) end(kind string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.active--
	p.kinds[kind]--
	p.metrics.InProgress(kind, p.kinds[kind])
	if p.active == 0 && p.idle != nil {
		close(p.idle)
		p.idle = nil
	}
}

// BeginSlot acquires one in-flight transaction or query slot on p without
// changing osmia_queries_active, for top-level MultiView queries that borrow
// slots on target shards.
func (p *Processor) BeginSlot() (func(), error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.draining {
		return nil, dberr.New(reasons.LeaderUnavailable, "the server is stopping, and starts no new transaction or query")
	}
	if p.active >= maxInProgress {
		return nil, dberr.New(reasons.ServerBusy, fmt.Sprintf("the server did not run the request, because %d transactions and queries are in progress, at the limit of %d", p.active, maxInProgress),
			dberr.Field(reasons.MetadataLimit, "transactions_in_progress"))
	}
	p.active++
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.active--
		if p.active == 0 && p.idle != nil {
			close(p.idle)
			p.idle = nil
		}
	}, nil
}

func (p *Processor) allShardProcessors() []*Processor {
	if !p.multiShard {
		return []*Processor{p}
	}
	seen := map[*Processor]bool{p: true}
	out := []*Processor{p}
	add := func(sh Shard) {
		if sp, ok := sh.(ShardProcessor); ok {
			if sub := sp.Processor(); sub != nil && !seen[sub] {
				seen[sub] = true
				out = append(out, sub)
			}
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
		sp.mu.Lock()
		sp.draining = true
		sp.mu.Unlock()
	}
	for _, sp := range procs {
		if err := sp.drainSelf(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (p *Processor) drainSelf(ctx context.Context) error {
	p.mu.Lock()
	p.draining = true
	if p.active == 0 {
		p.mu.Unlock()
		return nil
	}
	if p.idle == nil {
		p.idle = make(chan struct{})
	}
	idle, active := p.idle, p.active
	p.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait for the %d transactions and queries in progress: %w", active, ctx.Err())
	}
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
func (p *Processor) EndInProgress(err error) { p.snapshots.endAll(err) }

// ResumeNew makes the snapshots that p takes after it live again, after
// EndInProgress.
func (p *Processor) ResumeNew() { p.snapshots.resume() }
