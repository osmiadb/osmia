package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/eventlog"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/node/internal/catsync"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// The leadership of each shard follows its Journal. Lead waits until the
// Journal of each shard says that the node leads it and is ready, and the
// State Machine of the shard applied the entries up to the ReadyLSN of the
// term. Then it starts the Adjudicator of the term of each shard, on the
// state at that LSN: its highest object ID, its leader time, and its
// catalog version. A term whose state of the leadership changes before the
// node applied its ReadyLSN does not start: a later term has its own
// ReadyLSN, and its own state to start on. After Lead, a stage of the
// executor watches the LeaderState of each shard.
//
// When the Journal says that the node no longer leads the shard, or leads a
// later term, the watch ends the term of the shard at once: the shard has no
// Adjudicator from then on, so each request to it fails with
// LEADER_UNAVAILABLE; the Query Processor of the shard ends its transactions
// and queries in progress, and the snapshots that it takes before the next
// term; the Adjudicator of the term stops its waits for the Journal; and the
// workers of the Consumers of the node that read the shard are detached with
// LEADER_UNAVAILABLE, so that they attach again to the leader: every worker
// at the end of a term of Meta, whose catalog each Consumer reads, and at
// the end of a term of a Data Shard, the workers of the tenants of the
// shard, the workers of every tenant, and, for the Global Shard, the
// workers of the Schedules. The workers of the tenants of the other shards
// stay. Subscribe fails unless the node leads Meta and the shards whose
// events the worker takes. The passes of the Streams skip a shard without a
// term.
// When the node leads the shard and is ready again, the watch starts the
// next term as Lead does, recounts the records of the idempotency keys, and
// wakes the passes. The delivery of the outboxes forgets what it kept of the
// shard at the end and at the start of a term, and the start wakes it.
//
// The Query Processors that Lead starts live across the terms: they reach
// the Adjudicator of the term of their shard through termAdjudicator.

// notLeading returns the LEADER_UNAVAILABLE error of a request to the shard
// id while the node does not lead it.
func shardMsg(id ids.ShardID) dberr.Msg {
	if sn, ok := shardmap.ShardNameOf(id); ok {
		return dberr.Sprintf("%q", dberr.IdentOf(sn))
	}
	return dberr.Sprintf("unknown")
}

func notLeading(id ids.ShardID) error {
	return dberr.NewMsg(reasons.LeaderUnavailable, dberr.Sprintf("this node does not lead shard %s now; send the request to the leader", shardMsg(id)))
}

// readLSNError returns the error of a request whose ReadLSN on the Journal
// of sh failed with err: the end of ctx as it is, and LEADER_UNAVAILABLE
// otherwise, because the node could not confirm that it leads sh.
func readLSNError(ctx context.Context, sh *shardUnit, err error) error {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return err
	}
	return dberr.NewMsg(reasons.LeaderUnavailable, dberr.Sprintf("the node could not confirm with a quorum that it leads shard %s, so it reads nothing that can miss a commit", shardMsg(sh.id)))
}

// leading returns the Adjudicator of the term that the node leads on sh, or
// LEADER_UNAVAILABLE when the node does not lead sh.
func (sh *shardUnit) leading() (*adjudicator.Adjudicator, error) {
	if adj := sh.currentAdj(); adj != nil {
		return adj, nil
	}
	return nil, notLeading(sh.id)
}

// journalsLead reports whether the Journal of every shard says that the node
// leads it. A node that does not lead leaves the backup to the leader.
func (n *Node) journalsLead() bool {
	for _, sh := range n.shards {
		if st, _ := sh.log.LeaderState(); !st.Leading {
			return false
		}
	}
	return true
}

// waitLeading waits until the Journal of sh says that the node leads sh and
// is ready, and the State Machine of sh applied the entries up to the
// ReadyLSN of the term.
func (n *Node) waitLeading(ctx context.Context, sh *shardUnit) (journal.LeaderState, error) {
	for {
		st, changed := sh.log.LeaderState()
		if st.Leading && st.Ready {
			current, err := n.appliedReady(ctx, sh, st, changed)
			if err != nil || current {
				return st, err
			}
			continue
		}
		select {
		case <-changed:
		case <-n.stopCh:
			return st, n.failureErr()
		case <-ctx.Done():
			return st, ctx.Err()
		}
	}
}

// waitLeadingAll waits until the node leads each shard and is ready, as
// waitLeading does, one shard after another, and returns the state of the
// leadership of each shard that its wait saw. A shard whose state changes
// after its wait starts its term on that state: the watch of its
// leadership then ends the term, as for a change after Lead.
func (n *Node) waitLeadingAll(ctx context.Context) ([]journal.LeaderState, error) {
	states := make([]journal.LeaderState, len(n.shards))
	for i, sh := range n.shards {
		st, err := n.waitLeading(ctx, sh)
		if err != nil {
			return nil, err
		}
		states[i] = st
	}
	return states, nil
}

// appliedReady waits until the State Machine of sh applied the entries up to
// the ReadyLSN of the term st, which the Journal gave with the channel
// changed, and reports whether st is still the state of the leadership of
// sh after it. It reports false at once when the state changes first: the
// state of a later term has another ReadyLSN, and the node starts a term
// only on the state at its own ReadyLSN.
func (n *Node) appliedReady(ctx context.Context, sh *shardUnit, st journal.LeaderState, changed <-chan struct{}) (bool, error) {
	select {
	case <-sh.machine.Views().Wait(st.ReadyLSN):
	case <-changed:
		return false, nil
	case <-n.stopCh:
		return false, n.failureErr()
	case <-ctx.Done():
		return false, ctx.Err()
	}
	if applied, err := sh.machine.Views().Applied(); err != nil || applied < st.ReadyLSN {
		return false, dberr.New(reasons.LeaderUnavailable, "the shard state machine stopped before applying the entries of the term")
	}
	now, _ := sh.log.LeaderState()
	return now == st, nil
}

// DatabaseHistory returns the immutable database history identity of this
// instance once Lead has loaded or initialized it on Meta.
func (n *Node) DatabaseHistory() opt.Val[ids.DatabaseHistory] {
	return n.dbID.Get()
}

// AdvanceWatermarkFloor durably persists t to <data-dir>/watermark-floor
// whenever t is strictly greater than the recorded floor, and advances the
// active LeaderClock past t so no subsequent timestamp on this node (including
// after a restart with a backward OS clock step) is at or before t.
func (n *Node) AdvanceWatermarkFloor(t time.Time) error {
	return n.termClock.AdvanceWatermarkFloor(ids.StampOf(t))
}

// CloseShardTime closes the leader timestamp on shardID and waits until every
// entry on shardID with LeaderTime <= closed is durably committed.
func (n *Node) CloseShardTime(ctx context.Context, shardID ids.ShardID) (time.Time, error) {
	sh := n.byID[shardID]
	if sh == nil {
		return time.Time{}, fmt.Errorf("close shard time: unknown shard %q", shardID)
	}
	adj, err := sh.leading()
	if err != nil {
		return time.Time{}, err
	}
	closed, err := adj.CloseTime(ctx)
	if err != nil {
		return time.Time{}, err
	}
	return closed.Time(), nil
}

// ReserveClosedCut reserves a single closed timestamp across the node's shared
// LeaderClock and waits until every shard's already-appended entries are
// durably committed in the WAL. After ReserveClosedCut returns closed, no
// shard on this node can commit an entry with LeaderTime <= closed.
func (n *Node) ReserveClosedCut(ctx context.Context) (time.Time, error) {
	closed, _, err := n.reserveClosedCutWithDate(ctx)
	return closed.Time(), err
}

func (n *Node) reserveClosedCutWithDate(ctx context.Context) (cut ids.Stamp, date ids.EpochMicros, err error) {
	adjs := make([]*adjudicator.Adjudicator, len(n.shards))
	for i, sh := range n.shards {
		adj, err := sh.leading()
		if err != nil {
			return 0, 0, err
		}
		adjs[i] = adj
	}
	closed, w := n.termClock.Clock().ReserveClosedCut()
	for _, adj := range adjs {
		if err := adj.WaitClosed(ctx); err != nil {
			return 0, 0, err
		}
	}
	return closed, w, nil
}

// startTerm starts the Adjudicator of the term st of sh, on the state of sh,
// which applied the entries up to st.ReadyLSN. The Query Processor of sh,
// when it has one, takes live snapshots and counts its records again before
// the Adjudicator serves the term, so that no request sees the term while
// its snapshots still fail with the end of the term before.
func (n *Node) startTerm(sh *shardUnit, st journal.LeaderState) error {
	views := sh.machine.Views()
	state := stateViews{views}
	highest, err := queryprocessor.HighestObjectID(state)
	if err != nil {
		return err
	}
	fences, err := n.loadFences(sh)
	if err != nil {
		return err
	}
	var adjM adjudicator.Metrics
	if sm := n.metricsAgg.ForShard(sh.id); sm != nil {
		adjM = sm
	}
	c := adjudicator.Config{
		Journal:                    sh.log,
		Closed:                     journal.ErrClosed,
		NotLeader:                  journal.ErrNotLeader,
		EntryLost:                  journal.ErrEntryLost,
		Clock:                      n.o.Clock,
		LeaderClock:                n.termClock.ForShard(sh.id, views.LeaderTime()),
		LeaderTime:                 views.LeaderTime(),
		Floor:                      st.ReadyLSN,
		Term:                       st.Term,
		History:                    sh.history,
		CatalogVersion:             sh.catalogVersion(),
		ExternalCatalog:            sh != n.meta,
		ObjectIDs:                  uint64(highest),
		ShardMapEpoch:              func() ids.ShardMapEpoch { return n.router.currentMap().Epoch },
		ShardID:                    sh.id,
		Fences:                     fences,
		FenceChanged:               n.fenceChanged(),
		Metrics:                    adjM,
		ReadChunk:                  queryprocessor.ReadChunk(state),
		ReadState:                  stateReader(views),
		IsDiskFull:                 n.diskMon.IsDiskFull,
		DiskChanged:                n.diskMon.Changed,
		DeletableUpTo:              n.uptime.DeletableUpTo,
		StrictClientDiskFullPolicy: true,
	}
	if sh != n.meta {
		shID := sh.id
		c.Extensions = []kvstage.DomainExtension{eventlog.NewDecider()}
		c.Consumers = opt.Some(adjudicator.ConsumersConfig{
			Source:  n.consumerUpkeep.Source(shID),
			Ready:   func(consumers []ids.ObjectID) { n.consumers.Ready(shID, consumers) },
			NextDue: func(due commitrequest.NextDue) { n.streamUpkeep.NoteTransition(shID, due) },
		})
	}
	if sh == n.global {
		c.SharedData = opt.Some(adjudicator.SharedDataConfig{MaxBytes: n.o.MaxSharedDataBytes, Applied: n.ref.SharedData})
	}
	c.WaitApplied = views.Wait
	c.Memory = n.memory
	adj := adjudicator.Start(c)
	if sh.proc != nil {
		sh.proc.RecountIdempotencyRecords()
		sh.proc.ResumeNew()
		queryprocessor.ResetTableJobLeases(sh.proc)
	}
	n.hooks.onBeforeTerm(sh)
	n.jobs.ResetTerm(sh.id)
	n.tableTTL.ResetTerm(sh.id)
	sh.state.Store(&termState{term: st.Term, adj: adj})
	if n.stats != nil {
		n.stats.OnBecameLeader(sh.id)
	}
	return nil
}

// endTerm ends the term of sh, as the package documentation says. The
// shard has no Adjudicator before its Query Processor ends the requests in
// progress, so that a request that takes its snapshot later fails too.
func (n *Node) endTerm(sh *shardUnit) {
	cur := sh.state.Swap(nil)
	if cur == nil {
		return
	}
	n.jobs.ResetTerm(sh.id)
	n.tableTTL.ResetTerm(sh.id)
	adj := cur.adj
	err := dberr.NewMsg(reasons.LeaderUnavailable, dberr.Sprintf("this node stopped leading shard %s; send the request to the new leader", shardMsg(sh.id)))
	if sh.proc != nil {
		sh.proc.EndInProgress(err)
		queryprocessor.ResetTableJobLeases(sh.proc)
	}
	adj.StopWaiting()
	sh.history.SetSizeObserver(nil)
	sh.history.DropTermPending(cur.term)
	n.metricsAgg.ClearTxHistorySize(sh.id)
	if n.stats != nil {
		n.stats.OnSteppedDown(sh.id)
	}
	sh.pendingAudits.Discard()
	n.outbox.Reset(sh.id)
	n.consumers.DetachShard(sh.id, err)
}

// watchLeadership is the loop of the stage that watches the leadership of
// sh after Lead. It ends the term of sh when the Journal no longer says
// that the node leads it and is ready in that term, and starts the next
// term when the Journal says that it does.
func (n *Node) watchLeadership(ctx context.Context, sh *shardUnit) (retErr error) {
	defer func() {
		if n.stats != nil {
			if cerr := n.stats.CloseShard(sh.id); cerr != nil && !errors.Is(cerr, context.Canceled) {
				retErr = errors.Join(retErr, fmt.Errorf("close statement stats for shard %q: %w", sh.id, cerr))
			}
		}
	}()
	for {
		st, changed := sh.log.LeaderState()
		if cur := sh.state.Load(); cur != nil && (!st.Leading || !st.Ready || st.Term != cur.term) {
			n.endTerm(sh)
		}
		if sh.state.Load() == nil && st.Leading && st.Ready {
			current, err := n.appliedReady(ctx, sh, st, changed)
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				n.recordFailure(err)
				return err
			}
			if !current {
				continue
			}
			if err := n.startTerm(sh, st); err != nil {
				n.recordFailure(err)
				return err
			}
			n.outbox.Reset(sh.id)
			n.streamUpkeep.WakeTransitions()
			n.streamUpkeep.WakeRetirement()
			n.eventUpkeep.WakeTransitions()
			n.eventUpkeep.WakeRetirement()
			n.removal.Wake()
			n.outbox.WakeShard(sh.id)
			n.jobs.WakeShard(sh.id, true)
			n.tableTTL.WakeShard(sh.id, true)
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// watchLeaderships starts the stages that watch the leadership of each
// shard.
func (n *Node) watchLeaderships() {
	for _, sh := range n.shards {
		if n.stats != nil {
			n.stats.StartShard(sh.id)
		}
		sh.watch = n.o.Executor.Stage("leadership of "+string(sh.id), func(ctx context.Context) error { return n.watchLeadership(ctx, sh) }, nil)
	}
}

// termAdjudicator is the Adjudicator of a shard as its Query Processor uses
// it: the Adjudicator of the term that the node leads on the shard. Each
// call fails with LEADER_UNAVAILABLE while the node does not lead it.
type termAdjudicator struct {
	n  *Node
	sh *shardUnit
}

func (a termAdjudicator) NewObjectID() (uint64, error) {
	adj, err := a.sh.leading()
	if err != nil {
		return 0, err
	}
	return adj.NewObjectID()
}

func (a termAdjudicator) TakeNumber(ctx context.Context, mark commitrequest.Mark, limit, floor uint64, snapshot logentry.LSN, read commitrequest.ReadCounter) (uint64, error) {
	adj, err := a.sh.leading()
	if err != nil {
		return 0, err
	}
	return adj.TakeNumber(ctx, mark, limit, floor, snapshot, read)
}

func (a termAdjudicator) TakeNumbersIfMatch(ctx context.Context, takes []commitrequest.CounterTake, snapshot logentry.LSN, read func([]byte) commitrequest.ReadCounter) (commitrequest.CounterTakeOutcome, error) {
	adj, err := a.sh.leading()
	if err != nil {
		return nil, err
	}
	return adj.TakeNumbersIfMatch(ctx, takes, snapshot, read)
}

func (a termAdjudicator) SaveNumbers(ctx context.Context, saves []commitrequest.Save) error {
	adj, err := a.sh.leading()
	if err != nil {
		return err
	}
	return adj.SaveNumbers(ctx, saves)
}

func (a termAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	adj, err := a.sh.leading()
	if err != nil {
		return commitrequest.Answer{}, err
	}
	return adj.Commit(ctx, req)
}

func (a termAdjudicator) Alone(ctx context.Context) (queryprocessor.Alone, error) {
	adj, err := a.sh.leading()
	if err != nil {
		return nil, err
	}
	return adj.Alone(ctx)
}

// Release releases the commit of ticket in the Adjudicator of the term. The
// Adjudicator of an ended term stopped its waits, and keeps no commit.
func (a termAdjudicator) Release(ticket logentry.Ticket) {
	if adj := a.sh.currentAdj(); adj != nil {
		adj.Release(ticket)
	}
}

// StopWaiting stops the waits of the term. The node stopped the waits of
// each ended term.
func (a termAdjudicator) StopWaiting() []context.Context {
	if adj := a.sh.currentAdj(); adj != nil {
		return adj.StopWaiting()
	}
	return nil
}

// Stopped returns the channel of the term, or a closed channel while the
// node does not lead the shard: the term that answered a commit stopped its
// waits.
func (a termAdjudicator) Stopped() <-chan struct{} {
	if adj := a.sh.currentAdj(); adj != nil {
		return adj.Stopped()
	}
	return closedChan
}

// StoppedFor returns the stop channel of term if term is still the active term
// installed on the shard, or a closed channel otherwise.
func (a termAdjudicator) StoppedFor(term logentry.Term) <-chan struct{} {
	if cur := a.sh.state.Load(); cur != nil && cur.term == term {
		return cur.adj.Stopped()
	}
	return closedChan
}

// LeaderTime returns the leader time of the term, or of the clock of the
// terms of the node while it does not lead the shard.
func (a termAdjudicator) LeaderTime() time.Time {
	if adj := a.sh.currentAdj(); adj != nil {
		return adj.LeaderTime()
	}
	return a.n.termClock.Clock().Now().Time()
}

// NewV7 returns a UUID of the term, or of the clock of the terms of the node
// while it does not lead the shard.
func (a termAdjudicator) NewV7() uuid.UUID {
	if adj := a.sh.currentAdj(); adj != nil {
		return adj.NewV7()
	}
	return a.n.termClock.Clock().NewV7()
}

// WaitRefTickets waits until each ticket of the tenant tn that the
// Adjudicator of the term gave before the call is released. Before the
// Adjudicator of a term serves it, no commit of the term holds a ticket,
// and it returns at once: the read of the leadership of the request
// decides whether the request runs.
func (a termAdjudicator) WaitRefTickets(ctx context.Context, tn keyspace.Tenant) error {
	adj := a.sh.currentAdj()
	if adj == nil {
		return nil
	}
	return adj.WaitRefTickets(ctx, tn)
}

// WaitAllRefTickets waits for the tickets of every tenant of the term, as
// WaitRefTickets does for one.
func (a termAdjudicator) WaitAllRefTickets(ctx context.Context) error {
	adj := a.sh.currentAdj()
	if adj == nil {
		return nil
	}
	return adj.WaitAllRefTickets(ctx)
}

// TenantFence returns the fence of the tenant t in the Adjudicator of the
// term. It fails with LEADER_UNAVAILABLE while the node does not lead the
// shard: the node then does not know the fence of the last entry.
func (a termAdjudicator) TenantFence(t keyspace.Tenant) (keyspace.TenantFence, bool, error) {
	adj, err := a.sh.leading()
	if err != nil {
		return keyspace.TenantFence{}, false, err
	}
	f, ok := adj.TenantFence(t)
	return f, ok, nil
}

func metaSyncShard(n *Node) catsync.MetaShard {
	return catsync.MetaShard{
		View:               n.meta.machine.Views().View,
		WaitApplied:        func(ctx context.Context) error { return n.waitShardApplied(ctx, n.meta) },
		WaitCatalogApplied: func(ctx context.Context) error { return n.waitShardCatalogApplied(ctx, n.meta) },
		CatalogVersion:     n.meta.catalogVersion,
	}
}

func (n *Node) waitShardApplied(ctx context.Context, sh *shardUnit) error {
	return n.waitShardAppliedLSN(ctx, sh, sh.log.CommittedLSN())
}

func (n *Node) waitShardCatalogApplied(ctx context.Context, sh *shardUnit) error {
	target := sh.log.CommittedLSN()
	if adj := sh.currentAdj(); adj != nil {
		target = max(target, adj.CatalogLSN())
	}
	return n.waitShardAppliedLSN(ctx, sh, target)
}

func (n *Node) waitShardAppliedLSN(ctx context.Context, sh *shardUnit, target logentry.LSN) error {
	var stopped <-chan struct{}
	if adj := sh.currentAdj(); adj != nil {
		stopped = adj.Stopped()
	}
	select {
	case <-sh.machine.Views().Wait(target):
		applied, err := sh.machine.Views().Applied()
		if err != nil || applied < target {
			return dberr.New(reasons.LeaderUnavailable, "the shard state machine stopped before applying the target entry")
		}
		return nil
	case <-stopped:
		return dberr.New(reasons.LeaderUnavailable, "the server is stopping, so catalog sync did not wait for apply")
	case <-n.stopCh:
		return n.failureErr()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// shardAdjudicator is the Adjudicator of a shard as its Query Processor uses
// it: a commit of a Tenant Shard that read SHARED tables checks its reads
// of them against the projection first, and a commit that leaves work for the
// pass of the transitions wakes it.
type shardAdjudicator struct {
	termAdjudicator
}

func (a shardAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	release, err := a.n.outboxGate.Quiesce(ctx, req)
	if err != nil {
		return commitrequest.Answer{}, err
	}
	defer release()
	var ans commitrequest.Answer
	if len(req.SharedReads) > 0 && a.sh != a.n.global {
		var adj *adjudicator.Adjudicator
		if adj, err = a.sh.leading(); err == nil {
			ans, err = a.n.refSrc.CommitShared(ctx, a.sh.machine.Views().Wait, adj, req, adj.Commit, a.n.refSrc.CatchUp)
		}
	} else {
		ans, err = a.termAdjudicator.Commit(ctx, req)
	}
	a.n.streamUpkeep.WakeForCommit(a.sh.id, req, ans, err)
	a.n.eventUpkeep.WakeForCommit(a.sh.id, req, ans, err)
	a.n.outboxGate.InvalidateCommit(req, ans, err)
	return ans, err
}

func (a shardAdjudicator) Alone(ctx context.Context) (queryprocessor.Alone, error) {
	adj, err := a.sh.leading()
	if err != nil {
		return nil, err
	}
	r, err := adj.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return shardAlone{Alone: r, adj: adj, a: a}, nil
}

// shardAlone is a run alone of a shard: its commit checks the reads of
// SHARED tables as a commit of shardAdjudicator does, and its commit that
// leaves work for the pass of the transitions wakes it.
//
// A run alone holds the Adjudicator's serial token, so a commit that read
// SHARED tables catches up the projection through Alone.Outside and rechecks
// its reads against the shard's entries after reacquiring the token; waiting
// for the Global Shard while holding the token would deadlock.
type shardAlone struct {
	*adjudicator.Alone
	adj *adjudicator.Adjudicator
	a   shardAdjudicator
}

func (r shardAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	var ans commitrequest.Answer
	var err error
	if len(req.SharedReads) > 0 && r.a.sh != r.a.n.global {
		catchUp := func(ctx context.Context) error { return r.Outside(ctx, r.a.n.refSrc.CatchUp) }
		ans, err = r.a.n.refSrc.CommitShared(ctx, r.a.sh.machine.Views().Wait, r.adj, req, r.Alone.Commit, catchUp)
		r.End()
	} else {
		ans, err = r.Alone.Commit(ctx, req)
	}
	r.a.n.streamUpkeep.WakeForCommit(r.a.sh.id, req, ans, err)
	r.a.n.eventUpkeep.WakeForCommit(r.a.sh.id, req, ans, err)
	r.a.n.outboxGate.InvalidateCommit(req, ans, err)
	return ans, err
}

var errScanStop = errors.New("the scan read enough keys")

// stateReader returns a commitrequest.ReadState backed by views.
func stateReader(views *statemachine.Views) commitrequest.ReadState {
	return func(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		select {
		case <-views.Wait(from):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		v, err := views.View()
		if err != nil {
			return nil, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server reads no state")
		}
		return viewRead{v}, nil
	}
}

type viewRead struct{ v *statemachine.View }

func (r viewRead) LSN() logentry.LSN { return r.v.LSN() }

func (r viewRead) Get(key []byte) (opt.Val[[]byte], error) {
	value, found, err := r.v.Get(key)
	if err != nil || !found {
		return opt.None[[]byte](), err
	}
	return opt.Some(bytes.Clone(value)), nil
}

func (r viewRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	var out []commitrequest.KeyValue
	if limit <= 0 {
		return out, nil
	}
	err := r.v.Scan(lower, upper, func(key, value []byte) error {
		out = append(out, commitrequest.KeyValue{Key: bytes.Clone(key), Value: bytes.Clone(value)})
		if len(out) == limit {
			return errScanStop
		}
		return nil
	})
	if errors.Is(err, errScanStop) {
		err = nil
	}
	return out, err
}

func (r viewRead) Close() error { return r.v.Close() }
