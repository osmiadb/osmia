// Package joblease owns Data-Shard table_job_lease (0x29) slot tracking and
// DROP ... CASCADE kill planning for single-partition DML jobs (0x2a).
//
// # Invariants
//
//   - Every single-partition DML registration (both 0 -> 1 and 1 -> 2+) adds
//     its JobID to slot.inflightJobs under Tracker.mu before inspecting
//     slot.epoch, and retains that entry until commit resolution completes.
//     A concurrent terminal completion or partner-table release therefore
//     cannot clear slot.epoch or release 0x29 while a registration is in
//     flight, and if a completion clears slot.epoch first, the next
//     registration acquires a new LeaseEpoch from Meta.
//   - Multi-table registrations (INSERT ... SELECT) acquire and roll back
//     table slots in strictly ascending ids.ObjectID order, preventing AB/BA
//     deadlocks.
//   - Every Registration is bound to the leader term in which it began:
//     BeginRegistration derives Registration.Context from the caller context
//     and registers its cancel func on Tracker. Reset cancels every open
//     Registration's context synchronously with ErrTrackerReset before the next
//     term installs its Adjudicator, and Resolve removes the handle, cancels
//     the derived context, and returns ErrTrackerReset when the term has
//     changed.
//   - If a job is released (for example killed by catalog sync) while its
//     BeginRegistration handle has not yet resolved, slot.releasedInflight
//     records that release so Resolve(OutcomeCommitted) does not resurrect
//     the job into slot.committedJobs.
//   - When releasing a table slot whose epoch is Some(ep), slot.epoch is
//     cleared and the slot is removed from Tracker.slots before unlocking and
//     calling MetaClient.Release(expectedEpoch); NoteJobLeft instead removes
//     the slot under Tracker.mu without calling MetaClient.Release and marks
//     the tracker dirty so an owed Settle deletes 0x29.
//   - An OutcomeUnknownIndeterminate resolution keeps its JobID and optional
//     EntryLSN in slot.undecidedJobs so slot.empty stays false and 0x29 cannot
//     be released by another job's abort or completion. Reconcile clears an
//     undecided job only when it observes the job in 0x2a, or when the job is
//     absent from 0x2a and EntryLSN is Some(lsn) with view.LSN() >= lsn. When
//     EntryLSN is None, an absent undecided job stays held until observed in
//     0x2a, released by ReleaseJob or NoteJobLeft, or discarded by Reset.
//   - A newly constructed or Reset Tracker starts unreconciled.
//     BeginRegistration runs (or awaits) an initial Reconcile before admitting
//     any registration so an aborted registration cannot release a live job's
//     0x29 lease from an earlier startup or leader term.
//   - Reconcile increments reconciling before capturing the Meta position
//     bound and calling openView; openView MUST run its read barrier (readLSN
//     and waitApplied) after being called so every commit resolved before
//     touch recording started is visible in the scanned view. Reconcile never
//     overwrites a slot mutated concurrently during the scan, excludes jobs
//     recorded by ReleaseJob or NoteJobLeft while reconciling > 0 (including
//     nil-slot releases during an initial reconcile) from both committedJobs
//     and SmallestJobID without dropping surviving sibling jobs on the table,
//     reports in-flight slots without an epoch in Protected, and passes the
//     pre-snapshot bound to MetaClient.Sync so leases acquired after the
//     snapshot are never deleted or downgraded.
//   - ReleaseJob and NoteJobLeft record (tableID, jobID) while reconciling > 0
//     even when the table slot is nil, and delete jobID from committedJobs and
//     undecidedJobs before checking inflightJobs so a killed job never leaves
//     a phantom committed entry after Resolve(OutcomeCommitted) or an initial
//     Reconcile.
//   - Tracker tracks monotonic dirtyGen, settledGen, writerStarts, and
//     activePeers for background lease settlement. A lost and regained
//     leadership on one node is closed by rechecking termGen after
//     MetaClient.Sync (including on error) and in acquireTable after
//     MetaClient.Acquire (on Acquire error or failed compensating Release),
//     bumping dirtyGen and waking outside Tracker.mu. Across nodes,
//     or when a Sync commit returns Unknown and applies after a later clean
//     Settle, Meta's bound (LeaseEpoch, a Meta LSN) protects newer
//     acquisitions only (epoch > bound) and does not fence an old Data Shard
//     leader that writes epoch <= bound again. A job that finishes on the
//     shard calls ReleaseJob for its own table only and runs no full
//     Reconcile. A stale 0x29 key cannot block DDL or cross-tenant DML forever
//     because DROP TABLE, DROP SCHEMA, START JOB CROSS TENANT, and KILL JOB
//     retries reconcile the holding shard before returning JOB_IN_PROGRESS;
//     PURGE TENANT, a Data Shard term change, or an owed Settle also removes
//     it.
//   - Background Settle coalesces immediately without scanning 0x2a or calling
//     Meta whenever activePeers > 0, and overlapping reconcile passes bump
//     dirtyGen after Sync returns so the last exiting foreground peer wakes
//     the background worker.
//   - PlanDropTableKills always includes [0x2a, 0x2b) in Reads, includes a
//     Point read of each killed job's row cursor (0x2b subkey 0x02), deletes
//     0x2a plus 0x2b subkeys 0x01 and 0x02 while leaving subkey 0x03 intact,
//     and emits the terminal KILLED summary (0x28 on Tenant Shards, 0x06 on
//     the Global Shard) inside Finalize stamped with CommitTime.
package joblease

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

// ErrTrackerReset reports that the Tracker was reset for a new leader term
// while an operation or registration was active.
var ErrTrackerReset = errors.New("table job lease tracker reset")

// ErrCorruptRecord reports that an active_dml_job (0x2a) key or record
// scanned during Reconcile could not be decoded or failed validation.
var ErrCorruptRecord = errors.New("corrupt active DML job record")

// ErrBackgroundPaused reports that a SyncBackground Meta sync was skipped
// because ControlState.BackgroundPaused is true.
var ErrBackgroundPaused = errors.New("table job lease sync paused while background is paused")

// SyncMode distinguishes foreground lease reconciliations (which run even
// while background work is paused) from background settlement passes.
type SyncMode uint8

const (
	// SyncForeground reconciles Meta 0x29 leases on behalf of a foreground
	// operation regardless of ControlState.BackgroundPaused.
	SyncForeground SyncMode = iota
	// SyncBackground reconciles Meta 0x29 leases for background settlement and
	// aborts with ErrBackgroundPaused when ControlState.BackgroundPaused holds.
	SyncBackground
)

// CorruptRecordError reports an active_dml_job (0x2a) key or record that could
// not be decoded or failed validation during reconciliation.
//
//exhaustruct:enforce
type CorruptRecordError struct {
	JobID opt.Val[ids.JobID]
	Err   error
}

// Error returns a diagnostic string matching ErrCorruptRecord.
func (e *CorruptRecordError) Error() string {
	if jid, ok := e.JobID.Get(); ok {
		return fmt.Sprintf("%s: active_dml_job %s: %v", ErrCorruptRecord, jid, e.Err)
	}
	return fmt.Sprintf("%s: %v", ErrCorruptRecord, e.Err)
}

// Unwrap returns the underlying decode or validation error.
func (e *CorruptRecordError) Unwrap() error { return e.Err }

// Is matches ErrCorruptRecord so sentinel checks continue to succeed.
func (e *CorruptRecordError) Is(target error) bool { return target == ErrCorruptRecord }

// View reads committed state for lease reconciliation and drop-kill planning.
type View interface {
	LSN() logentry.LSN
	Get(key []byte) (value []byte, found bool, err error)
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
}

// MetaClient performs Meta-Shard table_job_lease (0x29) coordination calls on
// behalf of a Data Shard Tracker.
type MetaClient interface {
	Acquire(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID) (ids.LeaseEpoch, error)
	Release(ctx context.Context, tableID ids.ObjectID, shardID ids.ShardID, expectedEpoch ids.LeaseEpoch) error
	// ReadBound returns Meta's current committed LSN as an ids.LeaseEpoch
	// before Reconcile reads Tracker slots or opens its 0x2a view.
	ReadBound(ctx context.Context) (ids.LeaseEpoch, error)
	// Sync reconciles Meta's 0x29 keys for shardID against active and
	// protected, modifying or deleting existing leases only when their stored
	// epoch is <= bound. Under SyncBackground, Meta skips committing and
	// returns ErrBackgroundPaused while ControlState.BackgroundPaused holds.
	Sync(ctx context.Context, shardID ids.ShardID, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, mode SyncMode) error
}

// ResolveOutcome reports the commit outcome of a registered DML job.
type ResolveOutcome interface {
	resolveOutcome()
}

// OutcomeCommitted means the 0x2a record committed on the Data Shard.
type OutcomeCommitted struct{}

// OutcomeAborted means the registration definitively did not commit.
type OutcomeAborted struct{}

// OutcomeUnknownAbsent means an unknown outcome was confirmed absent after
// waiting for the proposal barrier and checking the shard view.
type OutcomeUnknownAbsent struct{}

// OutcomeUnknownIndeterminate means the outcome could not be confirmed.
// EntryLSN carries commitrequest.Answer.LSN when available; when None, the job
// stays in undecidedJobs until Reconcile observes it in 0x2a, ReleaseJob
// releases it, or Reset discards tracker state.
//
//exhaustruct:enforce
type OutcomeUnknownIndeterminate struct {
	EntryLSN opt.Val[logentry.LSN]
}

func (OutcomeCommitted) resolveOutcome()            {}
func (OutcomeAborted) resolveOutcome()              {}
func (OutcomeUnknownAbsent) resolveOutcome()        {}
func (OutcomeUnknownIndeterminate) resolveOutcome() {}

// ReconcileResult summarizes the active 0x2a records observed during
// Reconcile.
//
//exhaustruct:enforce
type ReconcileResult struct {
	SmallestJobID map[ids.ObjectID]ids.JobID
	Active        map[ids.ObjectID]ids.LeaseEpoch
	Protected     []ids.ObjectID
}

type tableSlot struct {
	epoch            opt.Val[ids.LeaseEpoch]
	committedJobs    map[ids.JobID]struct{}
	inflightJobs     map[ids.JobID]struct{}
	undecidedJobs    map[ids.JobID]opt.Val[logentry.LSN]
	releasedInflight map[ids.JobID]struct{}
	acquiring        bool
	wait             chan struct{}
}

func newTableSlot() *tableSlot {
	return &tableSlot{
		epoch:            opt.None[ids.LeaseEpoch](),
		committedJobs:    nil,
		inflightJobs:     nil,
		undecidedJobs:    nil,
		releasedInflight: nil,
		acquiring:        false,
		wait:             nil,
	}
}

func (s *tableSlot) empty() bool {
	return len(s.committedJobs) == 0 && len(s.inflightJobs) == 0 && len(s.undecidedJobs) == 0 && !s.acquiring
}

func (s *tableSlot) addCommitted(jobID ids.JobID) {
	if s.committedJobs == nil {
		s.committedJobs = map[ids.JobID]struct{}{}
	}
	s.committedJobs[jobID] = struct{}{}
}

func (s *tableSlot) addInflight(jobID ids.JobID) {
	if s.inflightJobs == nil {
		s.inflightJobs = map[ids.JobID]struct{}{}
	}
	s.inflightJobs[jobID] = struct{}{}
}

func (s *tableSlot) addUndecided(jobID ids.JobID, entryLSN opt.Val[logentry.LSN]) {
	if s.undecidedJobs == nil {
		s.undecidedJobs = map[ids.JobID]opt.Val[logentry.LSN]{}
	}
	s.undecidedJobs[jobID] = entryLSN
}

func (s *tableSlot) markReleasedInflight(jobID ids.JobID) {
	if s.releasedInflight == nil {
		s.releasedInflight = map[ids.JobID]struct{}{}
	}
	s.releasedInflight[jobID] = struct{}{}
}

// Tracker owns the in-memory table_job_lease (0x29) slot state for one Data
// Shard. All methods are safe for concurrent use.
type Tracker struct {
	shardID  ids.ShardID
	isGlobal bool
	meta     MetaClient
	openView func(context.Context) (View, error)
	wake     func()

	mu                      sync.Mutex
	termGen                 uint64
	dirtyGen                uint64
	settledGen              uint64
	writerStarts            uint64
	activePeers             int
	reconciled              bool
	reconcileWait           chan struct{}
	slots                   map[ids.ObjectID]*tableSlot
	reconciling             int
	touched                 map[ids.ObjectID]struct{}
	releasedDuringReconcile map[ids.ObjectID]map[ids.JobID]struct{}
	nextRegID               uint64
	openRegs                map[uint64]context.CancelCauseFunc
}

// NewTracker constructs an unreconciled Tracker for shardID. isGlobal is true
// only for the Global Shard, which stores tenantless DMLGlobal records.
// openView opens a shard view after running the shard's read barrier (readLSN
// and waitApplied); BeginRegistration and Reconcile use it to scan 0x2a.
// wake, when non-nil, wakes the shard's background settlement worker outside
// Tracker.mu when dirty work becomes owed with no active foreground peer.
func NewTracker(shardID ids.ShardID, isGlobal bool, meta MetaClient, openView func(context.Context) (View, error), wake func()) *Tracker {
	return &Tracker{
		shardID:                 shardID,
		isGlobal:                isGlobal,
		meta:                    meta,
		openView:                openView,
		wake:                    wake,
		termGen:                 0,
		dirtyGen:                1,
		settledGen:              0,
		writerStarts:            0,
		activePeers:             0,
		reconciled:              false,
		reconcileWait:           nil,
		slots:                   map[ids.ObjectID]*tableSlot{},
		reconciling:             0,
		touched:                 map[ids.ObjectID]struct{}{},
		releasedDuringReconcile: map[ids.ObjectID]map[ids.JobID]struct{}{},
		nextRegID:               0,
		openRegs:                map[uint64]context.CancelCauseFunc{},
	}
}

// ShardID returns the shard ID tracked by t.
func (t *Tracker) ShardID() ids.ShardID { return t.shardID }

// Reset discards in-memory slot state, cancels every open Registration's
// term-bound context synchronously with ErrTrackerReset, bumps termGen and
// dirtyGen, clears activePeers and reconciling, and marks the Tracker
// unreconciled so the next registration reconciles from 0x2a before acquiring
// or releasing any lease. Call it on every leader term transition before the
// next term installs its Adjudicator.
func (t *Tracker) Reset() {
	t.mu.Lock()
	t.termGen++
	t.dirtyGen++
	t.reconciled = false
	t.reconciling = 0
	t.activePeers = 0
	clear(t.slots)
	clear(t.touched)
	clear(t.releasedDuringReconcile)
	for id, cancel := range t.openRegs {
		cancel(ErrTrackerReset)
		delete(t.openRegs, id)
	}
	if t.reconcileWait != nil {
		close(t.reconcileWait)
		t.reconcileWait = nil
	}
	t.mu.Unlock()
}

func (t *Tracker) markDirtyLocked() bool {
	t.dirtyGen++
	return t.activePeers == 0
}

func (t *Tracker) wakeIf(should bool) {
	if should && t.wake != nil {
		t.wake()
	}
}

func (t *Tracker) ensureReconciled(ctx context.Context) (uint64, error) {
	for {
		t.mu.Lock()
		if t.reconciled {
			gen := t.termGen
			t.mu.Unlock()
			return gen, nil
		}
		if ch := t.reconcileWait; ch != nil {
			t.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		ch := make(chan struct{})
		t.reconcileWait = ch
		gen := t.termGen
		t.mu.Unlock()

		_, err := t.Reconcile(ctx)

		t.mu.Lock()
		if t.termGen == gen && t.reconcileWait == ch {
			t.reconcileWait = nil
			close(ch)
		}
		t.mu.Unlock()
		if err != nil {
			return 0, err
		}
	}
}

func (t *Tracker) markTouchedLocked(tableID ids.ObjectID) {
	if t.reconciling > 0 {
		t.touched[tableID] = struct{}{}
	}
}

func (t *Tracker) markReleasedDuringReconcileLocked(tableID ids.ObjectID, jobID ids.JobID) {
	if t.releasedDuringReconcile[tableID] == nil {
		t.releasedDuringReconcile[tableID] = map[ids.JobID]struct{}{}
	}
	t.releasedDuringReconcile[tableID][jobID] = struct{}{}
}

func (t *Tracker) slotLocked(tableID ids.ObjectID) *tableSlot {
	slot := t.slots[tableID]
	if slot == nil {
		slot = newTableSlot()
		t.slots[tableID] = slot
	}
	return slot
}

func (t *Tracker) releaseIfIdleLocked(tableID ids.ObjectID, slot *tableSlot) (ids.LeaseEpoch, bool) {
	if !slot.empty() {
		return 0, false
	}
	ep, hasEpoch := slot.epoch.Get()
	slot.epoch = opt.None[ids.LeaseEpoch]()
	delete(t.slots, tableID)
	t.markTouchedLocked(tableID)
	return ep, hasEpoch
}

// Registration tracks one in-flight single-partition DML registration holding
// table slot guards until Resolve is called. Its Context is bound to the
// leader term in which BeginRegistration ran and is canceled with
// ErrTrackerReset by Reset.
type Registration struct {
	tracker      *Tracker
	gen          uint64
	startGen     uint64
	regID        uint64
	commitCtx    context.Context
	commitCancel context.CancelCauseFunc
	jobID        ids.JobID
	tableIDs     []ids.ObjectID
	epochs       map[ids.ObjectID]ids.LeaseEpoch

	mu       sync.Mutex
	resolved bool
}

// Context returns the term-bound context that commits for this Registration
// must pass to the shard Adjudicator. Reset cancels it synchronously with
// ErrTrackerReset, and Resolve cancels it once registration completes.
func (r *Registration) Context() context.Context {
	return r.commitCtx
}

// Epoch returns the LeaseEpoch acquired for tableID.
func (r *Registration) Epoch(tableID ids.ObjectID) (ids.LeaseEpoch, bool) {
	ep, ok := r.epochs[tableID]
	return ep, ok
}

// BeginRegistration ensures the Tracker has reconciled for the current term,
// then acquires in-flight guards (and Meta 0x29 leases on 0 -> 1 transitions)
// for tableIDs in strictly ascending ObjectID order.
func (t *Tracker) BeginRegistration(ctx context.Context, jobID ids.JobID, tableIDs []ids.ObjectID) (*Registration, error) {
	if jobID.IsZero() {
		return nil, errors.New("begin table job lease registration: job ID is zero")
	}
	sorted, err := sortedUniqueTableIDs(tableIDs)
	if err != nil {
		return nil, fmt.Errorf("begin table job lease registration: %w", err)
	}
	gen, err := t.ensureReconciled(ctx)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	if t.termGen != gen {
		t.mu.Unlock()
		return nil, ErrTrackerReset
	}
	startGen := t.dirtyGen
	regCtx, regCancel := context.WithCancelCause(ctx)
	t.nextRegID++
	regID := t.nextRegID
	t.openRegs[regID] = regCancel
	t.mu.Unlock()

	cleanupReg := func() {
		t.mu.Lock()
		delete(t.openRegs, regID)
		t.mu.Unlock()
		regCancel(nil)
	}

	epochs := make(map[ids.ObjectID]ids.LeaseEpoch, len(sorted))
	acquired := make([]ids.ObjectID, 0, len(sorted))
	rollback := func() error {
		var errs []error
		for _, id := range acquired {
			errs = append(errs, t.abortTable(ctx, gen, jobID, id))
		}
		var shouldWake bool
		t.mu.Lock()
		if t.termGen == gen && t.dirtyGen > startGen {
			shouldWake = t.markDirtyLocked()
		}
		t.mu.Unlock()
		t.wakeIf(shouldWake)
		return errors.Join(errs...)
	}
	for _, tableID := range sorted {
		ep, err := t.acquireTable(ctx, regCtx, gen, jobID, tableID)
		if err != nil {
			cleanupReg()
			return nil, errors.Join(err, rollback())
		}
		epochs[tableID] = ep
		acquired = append(acquired, tableID)
	}
	return &Registration{
		tracker:      t,
		gen:          gen,
		startGen:     startGen,
		regID:        regID,
		commitCtx:    regCtx,
		commitCancel: regCancel,
		jobID:        jobID,
		tableIDs:     sorted,
		epochs:       epochs,
	}, nil
}

func (t *Tracker) acquireTable(ctx, regCtx context.Context, gen uint64, jobID ids.JobID, tableID ids.ObjectID) (ids.LeaseEpoch, error) {
	t.mu.Lock()
	if t.termGen != gen {
		t.mu.Unlock()
		return 0, ErrTrackerReset
	}
	slot := t.slotLocked(tableID)
	for slot.acquiring {
		ch := slot.wait
		t.mu.Unlock()
		select {
		case <-ch:
		case <-regCtx.Done():
			t.mu.Lock()
			reset := t.termGen != gen
			t.mu.Unlock()
			if reset {
				return 0, ErrTrackerReset
			}
			return 0, context.Cause(regCtx)
		}
		t.mu.Lock()
		if t.termGen != gen {
			t.mu.Unlock()
			return 0, ErrTrackerReset
		}
		slot = t.slotLocked(tableID)
	}
	if _, dup := slot.inflightJobs[jobID]; dup {
		t.mu.Unlock()
		return 0, fmt.Errorf("job %s already holds an in-flight registration on table %d", jobID, tableID)
	}
	// Hold inflight before checking slot.epoch so a concurrent 1 -> 0 release
	// sees the active registration and cannot drop the lease.
	slot.addInflight(jobID)
	t.markTouchedLocked(tableID)

	if ep, ok := slot.epoch.Get(); ok {
		t.mu.Unlock()
		return ep, nil
	}

	slot.acquiring = true
	waitCh := make(chan struct{})
	slot.wait = waitCh
	t.mu.Unlock()

	ep, err := t.meta.Acquire(regCtx, tableID, t.shardID)
	if err == nil && ep == 0 {
		err = fmt.Errorf("meta returned zero lease epoch for table %d on shard %q", tableID, t.shardID)
	}

	t.mu.Lock()
	slot.acquiring = false
	slot.wait = nil
	close(waitCh)
	if t.termGen != gen {
		if err != nil {
			// Meta may have committed 0x29 (possibly with epoch > term 2's
			// ReadBound) before returning err; mark the new term dirty so its
			// worker re-settles even if term 2 already ran a clean Settle.
			shouldWake := t.markDirtyLocked()
			t.mu.Unlock()
			t.wakeIf(shouldWake)
			return 0, errors.Join(ErrTrackerReset, err)
		}
		t.mu.Unlock()
		if relErr := t.meta.Release(ctx, tableID, t.shardID, ep); relErr != nil {
			t.mu.Lock()
			shouldWake := t.markDirtyLocked()
			t.mu.Unlock()
			t.wakeIf(shouldWake)
			return 0, errors.Join(ErrTrackerReset, relErr)
		}
		return 0, ErrTrackerReset
	}
	t.markTouchedLocked(tableID)
	if err != nil {
		// Meta may have committed the 0x29 key even though Acquire returned an
		// error, and this slot has no epoch to release directly.
		shouldWake := t.markDirtyLocked()
		delete(slot.inflightJobs, jobID)
		delete(slot.releasedInflight, jobID)
		relEpoch, doRelease := t.releaseIfIdleLocked(tableID, slot)
		t.mu.Unlock()
		var relErr error
		if doRelease {
			relErr = t.meta.Release(ctx, tableID, t.shardID, relEpoch)
		}
		t.wakeIf(shouldWake)
		return 0, errors.Join(err, relErr)
	}
	slot.epoch = opt.Some(ep)
	t.mu.Unlock()
	return ep, nil
}

func (t *Tracker) abortTable(ctx context.Context, gen uint64, jobID ids.JobID, tableID ids.ObjectID) error {
	t.mu.Lock()
	if t.termGen != gen {
		t.mu.Unlock()
		return nil
	}
	slot := t.slots[tableID]
	if slot == nil {
		t.mu.Unlock()
		return nil
	}
	delete(slot.inflightJobs, jobID)
	delete(slot.releasedInflight, jobID)
	t.markTouchedLocked(tableID)
	relEpoch, doRelease := t.releaseIfIdleLocked(tableID, slot)
	t.mu.Unlock()
	if doRelease {
		rerr := t.meta.Release(ctx, tableID, t.shardID, relEpoch)
		if rerr != nil {
			var shouldWake bool
			t.mu.Lock()
			if t.termGen == gen {
				shouldWake = t.markDirtyLocked()
			}
			t.mu.Unlock()
			t.wakeIf(shouldWake)
		}
		return rerr
	}
	return nil
}

// Resolve completes r according to outcome, cleans up its term-bound context,
// and releases any table slot that drops to zero committed, in-flight, and
// undecided jobs. It returns ErrTrackerReset if the Tracker was reset since
// BeginRegistration ran. Calling Resolve more than once is a no-op.
func (r *Registration) Resolve(ctx context.Context, outcome ResolveOutcome) error {
	switch o := outcome.(type) {
	case OutcomeCommitted, OutcomeAborted, OutcomeUnknownAbsent:
	case OutcomeUnknownIndeterminate:
		if lsn, ok := o.EntryLSN.Get(); ok && lsn == 0 {
			return errors.New("resolve table job lease: indeterminate outcome has zero entry LSN")
		}
	case nil:
		return errors.New("resolve table job lease: outcome is nil")
	default:
		return fmt.Errorf("unknown table job lease resolve outcome %T", outcome)
	}

	r.mu.Lock()
	if r.resolved {
		r.mu.Unlock()
		return nil
	}
	r.resolved = true
	r.mu.Unlock()

	t := r.tracker
	t.mu.Lock()
	delete(t.openRegs, r.regID)
	reset := t.termGen != r.gen
	t.mu.Unlock()
	defer r.commitCancel(nil)
	if reset {
		return ErrTrackerReset
	}

	var (
		errs          []error
		releaseFailed bool
	)
	for _, tableID := range r.tableIDs {
		t.mu.Lock()
		if t.termGen != r.gen {
			t.mu.Unlock()
			errs = append(errs, ErrTrackerReset)
			break
		}
		slot := t.slots[tableID]
		if slot == nil {
			t.mu.Unlock()
			continue
		}
		delete(slot.inflightJobs, r.jobID)
		_, killed := slot.releasedInflight[r.jobID]
		delete(slot.releasedInflight, r.jobID)
		t.markTouchedLocked(tableID)

		var (
			relEpoch  ids.LeaseEpoch
			doRelease bool
		)
		switch o := outcome.(type) {
		case OutcomeCommitted:
			if !killed {
				slot.addCommitted(r.jobID)
			} else {
				relEpoch, doRelease = t.releaseIfIdleLocked(tableID, slot)
			}
		case OutcomeAborted, OutcomeUnknownAbsent:
			relEpoch, doRelease = t.releaseIfIdleLocked(tableID, slot)
		case OutcomeUnknownIndeterminate:
			if !killed {
				slot.addUndecided(r.jobID, o.EntryLSN)
			} else {
				relEpoch, doRelease = t.releaseIfIdleLocked(tableID, slot)
			}
		}
		t.mu.Unlock()
		if doRelease {
			if rerr := t.meta.Release(ctx, tableID, t.shardID, relEpoch); rerr != nil {
				releaseFailed = true
				errs = append(errs, rerr)
			}
		}
	}
	var shouldWake bool
	t.mu.Lock()
	if t.termGen == r.gen && (releaseFailed || t.dirtyGen > r.startGen) {
		shouldWake = t.markDirtyLocked()
	}
	t.mu.Unlock()
	t.wakeIf(shouldWake)
	return errors.Join(errs...)
}

// NoteJobLeft removes jobID from local table slots under t.mu without issuing
// Meta I/O, marks the tracker dirty, and wakes the background settlement
// worker when no foreground peer is active. It is a no-op on a nil Tracker.
func (t *Tracker) NoteJobLeft(jobID ids.JobID, tableIDs []ids.ObjectID) {
	if t == nil || jobID.IsZero() || len(tableIDs) == 0 {
		return
	}
	t.mu.Lock()
	for _, tableID := range tableIDs {
		if tableID == 0 {
			continue
		}
		if t.reconciling > 0 {
			t.markReleasedDuringReconcileLocked(tableID, jobID)
		}
		slot := t.slots[tableID]
		if slot == nil {
			continue
		}
		t.markTouchedLocked(tableID)
		delete(slot.committedJobs, jobID)
		delete(slot.undecidedJobs, jobID)
		if _, inflight := slot.inflightJobs[jobID]; inflight {
			slot.markReleasedInflight(jobID)
			continue
		}
		_, _ = t.releaseIfIdleLocked(tableID, slot)
	}
	shouldWake := t.markDirtyLocked()
	t.mu.Unlock()
	t.wakeIf(shouldWake)
}

// NoteUnsettled marks the tracker dirty without issuing Meta I/O and wakes the
// background settlement worker when no foreground peer is active. It is a
// no-op on a nil Tracker.
func (t *Tracker) NoteUnsettled() {
	if t == nil {
		return
	}
	t.mu.Lock()
	shouldWake := t.markDirtyLocked()
	t.mu.Unlock()
	t.wakeIf(shouldWake)
}

// ReleaseJob records that jobID left active_dml_job (0x2a) on each table in
// tableIDs. For tables in dropped, local slot state is dropped without issuing
// a Meta Release RPC because DROP ... CASCADE already point-deletes 0x29.
func (t *Tracker) ReleaseJob(ctx context.Context, jobID ids.JobID, tableIDs []ids.ObjectID, dropped map[ids.ObjectID]bool) error {
	if jobID.IsZero() || len(tableIDs) == 0 {
		return nil
	}
	sorted, err := sortedUniqueTableIDs(tableIDs)
	if err != nil {
		return fmt.Errorf("release table job lease: %w", err)
	}
	var (
		errs       []error
		shouldWake bool
	)
	t.mu.Lock()
	gen := t.termGen
	t.mu.Unlock()
	for _, tableID := range sorted {
		t.mu.Lock()
		if t.reconciling > 0 {
			t.markReleasedDuringReconcileLocked(tableID, jobID)
			if t.markDirtyLocked() {
				shouldWake = true
			}
		}
		slot := t.slots[tableID]
		if slot == nil {
			t.mu.Unlock()
			continue
		}
		t.markTouchedLocked(tableID)
		delete(slot.committedJobs, jobID)
		delete(slot.undecidedJobs, jobID)
		if _, inflight := slot.inflightJobs[jobID]; inflight {
			slot.markReleasedInflight(jobID)
			t.mu.Unlock()
			continue
		}
		relEpoch, doRelease := t.releaseIfIdleLocked(tableID, slot)
		t.mu.Unlock()
		if doRelease && !dropped[tableID] {
			if rerr := t.meta.Release(ctx, tableID, t.shardID, relEpoch); rerr != nil {
				errs = append(errs, rerr)
				t.mu.Lock()
				if t.termGen == gen && t.markDirtyLocked() {
					shouldWake = true
				}
				t.mu.Unlock()
			}
		}
	}
	t.wakeIf(shouldWake)
	return errors.Join(errs...)
}

type scannedJob struct {
	id    ids.JobID
	epoch ids.LeaseEpoch
}

// Reconcile rebuilds committed table slot state from the 0x2a records returned
// by the Tracker's openView, preserves slots touched by concurrent
// registrations, resolutions, or releases, excludes jobs released while
// reconciling > 0 (including nil-slot releases), clears undecided jobs only
// when observed in 0x2a or absent at view.LSN() >= entryLSN, and sends the
// active/protected lease sets to Meta in SyncForeground mode bounded by the
// Meta position captured before reading Tracker slots. It registers as an
// active foreground peer so background Settle coalesces until all peers exit.
//
// openView is called strictly after touch recording starts (reconciling++).
// The opener MUST run the shard read barrier (readLSN and waitApplied) inside
// openView so commits resolved before touch recording began are visible in the
// returned View.
func (t *Tracker) Reconcile(ctx context.Context) (ReconcileResult, error) {
	t.mu.Lock()
	gen := t.termGen
	t.activePeers++
	t.mu.Unlock()
	defer func() {
		var shouldWake bool
		t.mu.Lock()
		if t.termGen == gen {
			t.activePeers--
			shouldWake = t.activePeers == 0 && t.dirtyGen > t.settledGen
		}
		t.mu.Unlock()
		t.wakeIf(shouldWake)
	}()
	return t.reconcile(ctx, SyncForeground)
}

// Settle runs one SyncBackground reconciliation pass when dirtyGen > settledGen
// and no foreground Reconcile peer is active. When activePeers > 0 it
// coalesces immediately without scanning 0x2a or calling Meta and returns
// (true, nil). It returns stillOwed=true whenever settlement remains due after
// the call.
func (t *Tracker) Settle(ctx context.Context) (stillOwed bool, err error) {
	t.mu.Lock()
	if t.dirtyGen <= t.settledGen {
		t.mu.Unlock()
		return false, nil
	}
	if t.activePeers > 0 {
		t.mu.Unlock()
		return true, nil
	}
	t.mu.Unlock()

	_, err = t.reconcile(ctx, SyncBackground)
	if err != nil {
		return true, err
	}
	t.mu.Lock()
	stillOwed = t.dirtyGen > t.settledGen
	t.mu.Unlock()
	return stillOwed, nil
}

func (t *Tracker) reconcile(ctx context.Context, mode SyncMode) (ReconcileResult, error) {
	t.mu.Lock()
	gen := t.termGen
	snapGen := t.dirtyGen
	myStart := t.writerStarts + 1
	t.writerStarts = myStart
	soleAtStart := t.reconciling == 0
	t.reconciling++
	t.mu.Unlock()
	defer func() {
		t.mu.Lock()
		if t.termGen == gen {
			t.reconciling--
			if t.reconciling == 0 {
				clear(t.touched)
				clear(t.releasedDuringReconcile)
			}
		}
		t.mu.Unlock()
	}()

	bound, err := t.meta.ReadBound(ctx)
	if err != nil {
		return ReconcileResult{}, err
	}
	v, err := t.openView(ctx)
	if err != nil {
		return ReconcileResult{}, err
	}
	viewLSN := v.LSN()
	scannedByTable := map[ids.ObjectID][]scannedJob{}
	scanErr := v.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(key, value []byte) error {
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		tn, jid, derr := keyspace.DecodeActiveDmlJobKey(key)
		if derr != nil {
			return &CorruptRecordError{JobID: opt.None[ids.JobID](), Err: derr}
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return &CorruptRecordError{JobID: opt.Some(jid), Err: derr}
		}
		if rec.ID != jid {
			return &CorruptRecordError{JobID: opt.Some(jid), Err: fmt.Errorf("active_dml_job key %s holds record ID %s", jid, rec.ID)}
		}
		spec, ep, derr := dmlSpecAndEpoch(rec.Spec, tn, t.isGlobal)
		if derr != nil {
			return &CorruptRecordError{JobID: opt.Some(jid), Err: derr}
		}
		tables, derr := spec.SlotTableIDs()
		if derr != nil {
			return &CorruptRecordError{JobID: opt.Some(jid), Err: derr}
		}
		for _, tableID := range tables {
			scannedByTable[tableID] = append(scannedByTable[tableID], scannedJob{id: jid, epoch: ep})
		}
		return nil
	})
	if scanErr != nil {
		return ReconcileResult{}, scanErr
	}

	active := map[ids.ObjectID]ids.LeaseEpoch{}
	smallestByTable := map[ids.ObjectID]ids.JobID{}
	var protected []ids.ObjectID

	t.mu.Lock()
	if t.termGen != gen {
		t.mu.Unlock()
		return ReconcileResult{}, ErrTrackerReset
	}
	unresolved := len(t.touched) > 0 || len(t.releasedDuringReconcile) > 0
	allTables := map[ids.ObjectID]struct{}{}
	for id := range scannedByTable {
		allTables[id] = struct{}{}
	}
	for id := range t.slots {
		allTables[id] = struct{}{}
	}
	for _, tableID := range slices.Sorted(maps.Keys(allTables)) {
		slot := t.slots[tableID]
		released := t.releasedDuringReconcile[tableID]
		if _, wasTouched := t.touched[tableID]; wasTouched {
			for _, sj := range scannedByTable[tableID] {
				if _, killed := released[sj.id]; !killed {
					recordSmallestJob(smallestByTable, tableID, sj.id)
				}
			}
			if slot != nil {
				for jid := range slot.committedJobs {
					recordSmallestJob(smallestByTable, tableID, jid)
				}
				if !slot.empty() {
					if ep, ok := slot.epoch.Get(); ok {
						active[tableID] = ep
					} else {
						protected = append(protected, tableID)
					}
				}
				if slot.acquiring || len(slot.inflightJobs) > 0 || hasPendingUndecided(slot.undecidedJobs, viewLSN) {
					unresolved = true
				}
			}
			continue
		}
		var (
			liveJobs map[ids.JobID]struct{}
			maxEp    ids.LeaseEpoch
		)
		for _, sj := range scannedByTable[tableID] {
			if _, killed := released[sj.id]; killed {
				continue
			}
			if liveJobs == nil {
				liveJobs = map[ids.JobID]struct{}{}
			}
			liveJobs[sj.id] = struct{}{}
			maxEp = max(maxEp, sj.epoch)
			recordSmallestJob(smallestByTable, tableID, sj.id)
		}
		if len(liveJobs) > 0 {
			if slot == nil {
				slot = newTableSlot()
				t.slots[tableID] = slot
			}
			slot.committedJobs = liveJobs
			pruneUndecided(slot.undecidedJobs, liveJobs, viewLSN)
			curEp, hasCur := slot.epoch.Get()
			switch {
			case !hasCur:
				slot.epoch = opt.Some(maxEp)
			case len(slot.undecidedJobs) > 0:
				slot.epoch = opt.Some(max(curEp, maxEp))
			case len(slot.inflightJobs) == 0 && !slot.acquiring:
				slot.epoch = opt.Some(maxEp)
			}
			if ep, ok := slot.epoch.Get(); ok {
				active[tableID] = ep
			}
			if slot.acquiring || len(slot.inflightJobs) > 0 || hasPendingUndecided(slot.undecidedJobs, viewLSN) {
				unresolved = true
			}
			continue
		}
		if slot == nil {
			continue
		}
		clear(slot.committedJobs)
		pruneUndecided(slot.undecidedJobs, nil, viewLSN)
		if !slot.empty() {
			if ep, ok := slot.epoch.Get(); ok {
				active[tableID] = ep
			} else {
				protected = append(protected, tableID)
			}
			if slot.acquiring || len(slot.inflightJobs) > 0 || hasPendingUndecided(slot.undecidedJobs, viewLSN) {
				unresolved = true
			}
			continue
		}
		slot.epoch = opt.None[ids.LeaseEpoch]()
		delete(t.slots, tableID)
	}
	t.mu.Unlock()

	slices.Sort(protected)
	syncErr := t.meta.Sync(ctx, t.shardID, bound, active, protected, mode)
	t.mu.Lock()
	if t.termGen != gen {
		// Even when Sync failed, it may have committed before returning; mark
		// the new term dirty so its worker re-settles 0x29.
		shouldWake := t.markDirtyLocked()
		t.mu.Unlock()
		t.wakeIf(shouldWake)
		return ReconcileResult{}, errors.Join(ErrTrackerReset, syncErr)
	}
	overlapped := !soleAtStart || t.writerStarts != myStart
	var shouldWake bool
	if overlapped {
		shouldWake = t.markDirtyLocked()
	}
	if syncErr != nil {
		t.mu.Unlock()
		t.wakeIf(shouldWake)
		return ReconcileResult{}, syncErr
	}
	t.reconciled = true
	if !overlapped && !unresolved && len(t.touched) == 0 && len(t.releasedDuringReconcile) == 0 {
		t.settledGen = max(t.settledGen, snapGen)
	}
	t.mu.Unlock()
	t.wakeIf(shouldWake)
	return ReconcileResult{
		SmallestJobID: smallestByTable,
		Active:        active,
		Protected:     protected,
	}, nil
}

func hasPendingUndecided(undecided map[ids.JobID]opt.Val[logentry.LSN], viewLSN logentry.LSN) bool {
	for _, entryLSN := range undecided {
		if lsn, known := entryLSN.Get(); known && viewLSN < lsn {
			return true
		}
	}
	return false
}

func pruneUndecided(undecided map[ids.JobID]opt.Val[logentry.LSN], liveJobs map[ids.JobID]struct{}, viewLSN logentry.LSN) {
	maps.DeleteFunc(undecided, func(jid ids.JobID, entryLSN opt.Val[logentry.LSN]) bool {
		if _, isLive := liveJobs[jid]; isLive {
			return true
		}
		lsn, known := entryLSN.Get()
		return known && viewLSN >= lsn
	})
}

func recordSmallestJob(dst map[ids.ObjectID]ids.JobID, tableID ids.ObjectID, jid ids.JobID) {
	prev, exists := dst[tableID]
	if !exists || jid.Compare(prev) < 0 {
		dst[tableID] = jid
	}
}

func sortedUniqueTableIDs(in []ids.ObjectID) ([]ids.ObjectID, error) {
	if len(in) == 0 {
		return nil, errors.New("table ID list is empty")
	}
	out := slices.Clone(in)
	if slices.Contains(out, 0) {
		return nil, errors.New("table ID is zero")
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func dmlSpecAndEpoch(spec jobfmt.JobSpec, tn keyspace.Tenant, isGlobal bool) (jobfmt.DMLJobSpec, ids.LeaseEpoch, error) {
	dml, ok := spec.(jobfmt.DMLJobSpec)
	if !ok {
		return jobfmt.DMLJobSpec{}, 0, fmt.Errorf("spec is %T, want DMLJobSpec", spec)
	}
	switch sc := dml.Scope.(type) {
	case jobfmt.DMLSingleTenant:
		if isGlobal {
			return jobfmt.DMLJobSpec{}, 0, errors.New("single-tenant DML job stored on global shard")
		}
		if !tn.HasTenant() {
			return jobfmt.DMLJobSpec{}, 0, errors.New("single-tenant DML key has no tenant")
		}
		if sc.LeaseEpoch == 0 {
			return jobfmt.DMLJobSpec{}, 0, errors.New("single-tenant DML job has zero lease epoch")
		}
		return dml, sc.LeaseEpoch, nil
	case jobfmt.DMLGlobal:
		if !isGlobal {
			return jobfmt.DMLJobSpec{}, 0, errors.New("global DML job stored on tenant shard")
		}
		if tn.HasTenant() {
			return jobfmt.DMLJobSpec{}, 0, errors.New("global DML key carries a tenant")
		}
		if sc.LeaseEpoch == 0 {
			return jobfmt.DMLJobSpec{}, 0, errors.New("global DML job has zero lease epoch")
		}
		return dml, sc.LeaseEpoch, nil
	default:
		return jobfmt.DMLJobSpec{}, 0, fmt.Errorf("unsupported active_dml_job scope %T", dml.Scope)
	}
}
