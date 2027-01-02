package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/delivery"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/node/internal/catsync"
	"github.com/osmiadb/osmia/internal/node/internal/checkpointer"
	"github.com/osmiadb/osmia/internal/node/internal/refkv"
	"github.com/osmiadb/osmia/internal/node/internal/watchreg"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// applyGate selects how shardApplier.apply interacts with the node's WAL and
// memory gate for one entry.
//
//sumtype:decl
type applyGate interface {
	isApplyGate()
}

type (
	ungatedApply  struct{}
	replayedApply struct{ replay *gate.Replay }
	takenApply    struct{ gate *gate.Gate }
)

func (ungatedApply) isApplyGate()  {}
func (replayedApply) isApplyGate() {}
func (takenApply) isApplyGate()    {}

// replayCursor tracks startup replay bounding up to openCommitted before
// switching to live walGate accounting.
type replayCursor struct {
	walGate       *gate.Gate
	openCommitted logentry.LSN
	replay        *gate.Replay
}

func (c *replayCursor) modeFor(lsn logentry.LSN) applyGate {
	if lsn <= c.openCommitted {
		if c.replay != nil {
			return replayedApply{replay: c.replay}
		}
		return ungatedApply{}
	}
	c.closeReplay()
	if c.walGate != nil {
		return takenApply{gate: c.walGate}
	}
	return ungatedApply{}
}

func (c *replayCursor) closeReplay() {
	if c.replay != nil {
		c.replay.Close()
		c.replay = nil
	}
}

// journalRun is the run of the Journal of a shard, a stage of the executor
// of the node: Run passes the committed entries of the shard to the
// shardApplier. The stage has caught up when Apply returned for each
// committed entry. So the checkpoint that the Apply of an entry can make is
// part of the stage, and the publication of the entry by the State Machine
// is not the end of it.
type journalRun struct {
	applier shardApplier
	cp      checkpointer.Applier
	stage   *background.Stage
	gate    replayCursor
	ctx     context.Context

	mu sync.Mutex
	// passed is the LSN of the last entry whose Apply returned, or the LSN
	// of the State Machine when the run started.
	passed logentry.LSN
	// waits holds the channels of caughtUp, in the order of their LSNs,
	// each LSN once. Apply closes each whose LSN it passed, and run closes
	// any remaining waiters when it exits.
	waits  []passWait
	closed bool
}

// passWait is a channel of journalRun.caughtUp, which Apply closes when it
// passed lsn.
type passWait struct {
	lsn  logentry.LSN
	done chan struct{}
}

// closedChan is a closed channel, which journalRun.caughtUp returns when the
// shard caught up.
var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// newJournalRun constructs the run of the Journal of sh with its passed LSN
// initialized to sh.machine.AppliedLSN() without starting its stage goroutine.
// walGate is nil when Options.Journals supplies per-shard logs without a
// clusterLog.
func newJournalRun(n *Node, sh *shardUnit, walGate *gate.Gate) *journalRun {
	openCommitted := sh.log.CommittedLSN()
	var replay *gate.Replay
	if sh.machine.AppliedLSN() < openCommitted {
		replay = gate.NewReplay(n.pool, openCommitted)
	}
	return &journalRun{
		applier: shardApplier{n: n, sh: sh},
		passed:  sh.machine.AppliedLSN(),
		gate: replayCursor{
			walGate:       walGate,
			openCommitted: openCommitted,
			replay:        replay,
		},
	}
}

// start starts the run of the Journal of r as a stage of the executor, using
// cp to report applied entries.
func (r *journalRun) start(cp checkpointer.Applier) {
	r.cp = cp
	r.stage = r.applier.n.o.Executor.Stage("journal run of "+string(r.applier.sh.id), r.run, r.caughtUp)
}

// run is the loop of the stage. A Run that ends for another reason than
// the end of its context is a failure of the node.
func (r *journalRun) run(ctx context.Context) error {
	defer r.closeWaits()
	r.ctx = ctx
	defer func() { r.ctx = nil }()
	err := r.applier.sh.log.Run(ctx, r)
	if ctx.Err() == nil {
		r.applier.n.recordFailure(err)
	}
	return err
}

func (r *journalRun) closeWaits() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	for _, w := range r.waits {
		close(w.done)
	}
	r.waits = nil
}

func (r *journalRun) isClosed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed
}

func (r *journalRun) AppliedLSN() logentry.LSN { return r.applier.AppliedLSN() }

func (r *journalRun) Apply(ticket logentry.Ticket, data []byte) error {
	lsn := ticket.LSN()
	if err := r.applier.apply(r.ctx, ticket, data, r.cp, r.gate.modeFor(lsn)); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.passed = lsn
	n := 0
	for n < len(r.waits) && r.waits[n].lsn <= lsn {
		close(r.waits[n].done)
		n++
	}
	r.waits = slices.Delete(r.waits, 0, n)
	return nil
}

func (r *journalRun) TakeSnapshot() (journal.Snapshot, error) { return r.applier.TakeSnapshot() }

// InstallSnapshot installs snap, and then counts the entries up to its LSN
// as passed: it closes the channels of caughtUp up to that LSN.
func (r *journalRun) InstallSnapshot(snap journal.Snapshot) error {
	return r.applier.install(snap, r.passedSnapshot)
}

// passedSnapshot counts the entries up to lsn, the LSN of an installed
// snapshot, as passed: it closes the channels of caughtUp up to lsn.
func (r *journalRun) passedSnapshot(lsn logentry.LSN) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.passed = max(r.passed, lsn)
	n := 0
	for n < len(r.waits) && r.waits[n].lsn <= lsn {
		close(r.waits[n].done)
		n++
	}
	r.waits = slices.Delete(r.waits, 0, n)
}

// waitPassed returns a channel that closes once Apply returned for lsn (or
// InstallSnapshot installed at least lsn), or when run exits. It returns an
// already-closed channel when passed already reached lsn or run has exited.
func (r *journalRun) waitPassed(lsn logentry.LSN) <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.passed >= lsn {
		return closedChan
	}
	i, found := slices.BinarySearchFunc(r.waits, lsn, func(w passWait, target logentry.LSN) int { return cmp.Compare(w.lsn, target) })
	if !found {
		r.waits = slices.Insert(r.waits, i, passWait{lsn: lsn, done: make(chan struct{})})
	}
	return r.waits[i].done
}

// caughtUp returns a channel that is closed once Apply returned for the
// entries that the Journal committed before the call, or at once when it
// returned for them already.
func (r *journalRun) caughtUp() <-chan struct{} {
	return r.waitPassed(r.applier.sh.log.CommittedLSN())
}

// stoppingLog is a Journal that passes each call to another Journal, and
// calls a stop function when that Journal could not make a write durable, or
// could not read committed data correctly: the failures of halt.Fatal. The
// errors of a lost leadership, ErrNotLeader, ErrEntryLost, and
// ErrCommitUnknown, are not among them: the process keeps running. Run
// also calls it when it ends for another reason than the end of its context
// or Close: then a write of the Journal failed, the State Machine refused a
// committed entry, or the Journal has a defect. So the owner stops after a
// failed write also when no caller waits for the commit of its entry.
//
// With Stop of a halt.Halter as the stop function, the call that stops the
// process does not return while the process ends. So no caller sees the
// error, and no caller can try the operation again.
type stoppingLog struct {
	log  journal.Log
	stop func(ctx context.Context, err error) error
}

// StopOnFailure returns a Journal that passes each call to l, and calls stop
// with each failure after which the owner stops. The call returns the error
// of stop.
func StopOnFailure(l journal.Log, stop func(ctx context.Context, err error) error) journal.Log {
	return &stoppingLog{log: l, stop: stop}
}

// stopOnFatal calls the stop function when err is fatal, and returns err
// otherwise.
func (l *stoppingLog) stopOnFatal(ctx context.Context, err error) error {
	if err != nil && halt.Fatal(err) {
		return l.stop(ctx, err)
	}
	return err
}

func (l *stoppingLog) Append(ctx context.Context, data []byte) (logentry.Appended, error) {
	res, err := l.log.Append(ctx, data)
	if err != nil {
		return nil, l.stopOnFatal(ctx, err)
	}
	return res, nil
}

func (l *stoppingLog) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	return l.stopOnFatal(ctx, l.log.WaitCommitted(ctx, ticket))
}

func (l *stoppingLog) CommittedLSN() logentry.LSN { return l.log.CommittedLSN() }

func (l *stoppingLog) LeaderState() (journal.LeaderState, <-chan struct{}) {
	return l.log.LeaderState()
}

func (l *stoppingLog) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	lsn, err := l.log.ReadLSN(ctx)
	if err != nil {
		return 0, l.stopOnFatal(ctx, err)
	}
	return lsn, nil
}

func (l *stoppingLog) Run(ctx context.Context, sm journal.StateMachine) error {
	err := l.log.Run(ctx, sm)
	switch {
	case err == nil, errors.Is(err, journal.ErrClosed):
		return err
	case ctx.Err() != nil && errors.Is(err, ctx.Err()):
		return err
	}
	return l.stop(ctx, err)
}

func (l *stoppingLog) Checkpointed(lsn logentry.LSN) error {
	return l.stopOnFatal(context.Background(), l.log.Checkpointed(lsn))
}

func (l *stoppingLog) Close() error {
	return l.stopOnFatal(context.Background(), l.log.Close())
}

type shardApplier struct {
	n  *Node
	sh *shardUnit
}

func (a *shardApplier) AppliedLSN() logentry.LSN {
	a.sh.applyMu.Lock()
	defer a.sh.applyMu.Unlock()
	return a.sh.machine.AppliedLSN()
}

func (a *shardApplier) apply(ctx context.Context, ticket logentry.Ticket, data []byte, cp checkpointer.Applier, mode applyGate) error {
	lsn := ticket.LSN()
	sh := a.sh
	n := a.n
	e, decErr := logentry.DecodeEntry(lsn, data)
	var effects catsync.DeltaEffects
	if sh.id == shardmap.MetaID && decErr == nil && slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
		var rerr error
		effects, rerr = n.syncer.RecordDelta(lsn, opt.Some(e.LeaderTime), e.Mutations)
		if rerr != nil {
			return fmt.Errorf("record the catalog changes of the entry at LSN %d on shard %q: %w", lsn, sh.id, rerr)
		}
	}
	n.hooks.onBeforeApply(sh, lsn)
	if sh != n.meta && testport.Enabled {
		testport.Stall(testport.Clock, testport.WatchApplyHold)
	}
	switch g := mode.(type) {
	case replayedApply:
		var storeErr func() error
		if kvStore, _ := sh.machine.Layers(); kvStore != nil {
			storeErr = kvStore.Broken
		}
		if err := g.replay.Wait(ctx, lsn, storeErr); err != nil {
			return err
		}
	case takenApply, ungatedApply:
	default:
		panic(fmt.Sprintf("unexpected apply gate mode %T", mode))
	}
	sh.applyMu.Lock()
	if n.stats != nil && decErr == nil {
		n.stats.PreApplyEntry(sh.id, lsn, e.Mutations)
	}
	catalogBefore := sh.machine.CatalogVersion()
	rangeBefore := sh.machine.RangeDeletes()
	var err error
	var refApplied refkv.Applied
	if sh == n.global {
		refApplied, err = n.ref.ApplyEntry(lsn, data, sh.machine.Apply)
	} else {
		err = sh.machine.Apply(lsn, data)
	}
	var watchWrites []commitrequest.Range
	if err == nil && decErr == nil {
		watchWrites = adjudicator.DeriveEntryWrites(e.Mutations)
		sh.history.AddApplied(ticket, watchWrites)
	}
	catVer := ids.CatalogVersion(sh.machine.CatalogVersion())
	catalogChanged := logentry.LSN(catVer) != catalogBefore
	rangeDeleted := sh.machine.RangeDeletes() != rangeBefore
	if err == nil && sh != n.meta {
		if changes := sh.machine.TakeColumnarChanges(); !changes.Empty() {
			n.columnar.ApplyChanges(sh.id, changes)
		}
	}
	sh.applyMu.Unlock()
	if err != nil {
		return err
	}
	switch g := mode.(type) {
	case takenApply:
		g.gate.Applied(gate.EntryBytes(data))
	case replayedApply, ungatedApply:
	default:
		panic(fmt.Sprintf("unexpected apply gate mode %T", mode))
	}
	if sh == n.global && decErr == nil {
		n.watches.OnRefApplied(refApplied.Root.Published, ids.CatalogVersion(refApplied.Root.Catalog), refApplied.Writes)
	}
	if sh != n.meta && decErr == nil {
		if err := applyWatchFences(n, sh, e.Mutations); err != nil {
			n.stopOnFailure(err)
			return err
		}
	}
	n.watches.OnShardApplied(sh.id, watchreg.ShardPos{LSN: lsn, CatalogVersion: catVer}, watchWrites)
	sh.pendingAudits.Flush(lsn)
	if rangeDeleted {
		n.diskMon.Wake()
	}
	if sh.id == shardmap.MetaID && catalogChanged {
		n.hooks.onBeforeDetachInvalid(sh, lsn)
		if err := n.detachInvalidSubscriptions(sh); err != nil {
			n.stopOnFailure(err)
			return err
		}
		if err := n.notifyMetaCatalog(sh); err != nil {
			n.stopOnFailure(err)
			return err
		}
	}
	if effects.Schedules {
		// The pass of the transitions catches the Global Shard up with the
		// change of a Schedule, which Meta applied now.
		n.streamUpkeep.WakeTransitions()
	}
	if effects.Events {
		// Event upkeep catches Data Shards up with EVENT descriptor and
		// ControlState changes applied on Meta.
		n.eventUpkeep.WakeTransitions()
	}
	if effects.Drops || effects.ControlState {
		// The pass of the retirement catches every Data Shard up with the
		// drop of a Stream, Queue, Consumer, Schedule, Event, or
		// TableDeleteRange span, or with a ControlState change, which Meta
		// applied now.
		n.streamUpkeep.WakeRetirement()
		n.eventUpkeep.WakeRetirement()
	}
	if catalogChanged && sh != n.meta {
		if err := n.syncer.WakeUnpaused(sh.id, lsn, data); err != nil {
			return fmt.Errorf("find the Consumers and the Queues that the entry at LSN %d on shard %q puts not paused: %w", lsn, sh.id, err)
		}
	}
	if decErr == nil {
		jobOrControl := slices.ContainsFunc(e.Mutations, touchesJobOrControl)
		jobDataPoint := slices.ContainsFunc(e.Mutations, touchesJobDataPoint)
		if sh.id == shardmap.MetaID {
			if slices.ContainsFunc(e.Mutations, touchesControlState) {
				n.jobs.WakeAll()
			} else {
				if catalogChanged || jobOrControl {
					n.jobs.WakeMeta()
				}
				if jobOrControl {
					n.jobs.WakeRetention(sh.id)
				} else if jobDataPoint {
					n.jobs.InvalidateJobMetrics(sh.id)
				}
			}
		} else {
			if catalogChanged || jobOrControl {
				n.jobs.WakeShard(sh.id, false)
			}
			if jobOrControl {
				n.jobs.WakeRetention(sh.id)
			} else if jobDataPoint {
				n.jobs.InvalidateJobMetrics(sh.id)
			}
		}
		wakeTableTTLForApply(n, sh, e, catalogChanged)
	}
	n.hooks.onAfterApply(lsn)
	if sh != n.meta {
		n.columnar.Applied()
	}
	cp.AfterApply(sh.id, lsn)
	return nil
}

type shardApplyGuard struct{ sh *shardUnit }

func (g shardApplyGuard) Saved() logentry.LSN       { return g.sh.saved }
func (g shardApplyGuard) SetSaved(lsn logentry.LSN) { g.sh.saved = lsn }
func (g shardApplyGuard) Unlock()                   { g.sh.applyMu.Unlock() }

// detachInvalidSubscriptions detaches active subscriptions whose name binding
// no longer resolves to (kind, id) in Meta's committed catalog.
func (n *Node) detachInvalidSubscriptions(sh *shardUnit) error {
	v, err := sh.machine.Views().View()
	if err != nil {
		return fmt.Errorf("open the catalog view of shard %q to detach invalid subscriptions: %w", sh.id, err)
	}
	derr := n.consumers.DetachInvalid(func(id ids.ObjectID, kind catalog.ObjectKind, schema, object string) (bool, error) {
		return delivery.SubscriptionValid(v.Get, id, kind, schema, object)
	})
	return errors.Join(derr, v.Close())
}

func (n *Node) applyCommitted() error {
	for _, sh := range n.shards {
		target := sh.log.CommittedLSN()
		if sh.machine.AppliedLSN() >= target {
			sh.run.gate.closeReplay()
			continue
		}
		ctx, cancel := context.WithCancel(context.Background())
		err := sh.log.Run(ctx, &untilApplied{
			applier: shardApplier{n: n, sh: sh},
			cp:      n.checkpointer,
			ctx:     ctx,
			gate:    &sh.run.gate,
			target:  target,
			done:    cancel,
		})
		cancel()
		sh.run.gate.closeReplay()
		if !errors.Is(err, context.Canceled) || sh.machine.AppliedLSN() < target {
			return fmt.Errorf("pass the committed entries on shard %q up to LSN %d to the state machine before the checkpoint: %w", sh.id, target, err)
		}
	}
	return nil
}

type untilApplied struct {
	applier shardApplier
	cp      checkpointer.Applier
	ctx     context.Context
	gate    *replayCursor
	target  logentry.LSN
	done    func()
}

func (u *untilApplied) AppliedLSN() logentry.LSN { return u.applier.AppliedLSN() }

func (u *untilApplied) TakeSnapshot() (journal.Snapshot, error) { return u.applier.TakeSnapshot() }

func (u *untilApplied) InstallSnapshot(snap journal.Snapshot) error {
	return u.applier.InstallSnapshot(snap)
}

func (u *untilApplied) Apply(ticket logentry.Ticket, data []byte) error {
	err := u.applier.apply(u.ctx, ticket, data, u.cp, u.gate.modeFor(ticket.LSN()))
	if u.AppliedLSN() >= u.target {
		u.done()
	}
	return err
}
