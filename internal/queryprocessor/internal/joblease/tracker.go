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
//   - If a job is released (for example killed by catalog sync) while its
//     BeginRegistration handle has not yet resolved, slot.releasedInflight
//     records that release so Resolve(OutcomeCommitted) does not resurrect
//     the job into slot.committedJobs.
//   - When releasing a table slot whose epoch is Some(ep), slot.epoch is
//     cleared and the slot is removed from Tracker.slots before unlocking and
//     calling MetaClient.Release(expectedEpoch).
//   - An OutcomeUnknownIndeterminate resolution keeps its JobID in
//     slot.undecidedJobs so slot.empty stays false and 0x29 cannot be released
//     by another job's abort or completion until Reconcile observes 0x2a.
//   - A newly constructed or Reset Tracker starts unreconciled.
//     BeginRegistration runs (or awaits) an initial Reconcile before admitting
//     any registration so an aborted registration cannot release a live job's
//     0x29 lease from an earlier startup or leader term.
//   - Reconcile increments reconciling before capturing the Meta position
//     bound and calling openView; openView MUST run its read barrier (readLSN
//     and waitApplied) after being called so every commit resolved before
//     touch recording started is visible in the scanned view. Reconcile never
//     overwrites a slot mutated concurrently during the scan, reports
//     in-flight slots without an epoch in Protected, and passes the
//     pre-snapshot bound to MetaClient.Sync so leases acquired after the
//     snapshot are never deleted or downgraded.
//   - ReleaseJob deletes jobID from committedJobs and undecidedJobs before
//     checking inflightJobs so a killed job never leaves a phantom committed
//     entry after Resolve(OutcomeCommitted).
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
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

// View reads committed state for lease reconciliation and drop-kill planning.
type View interface {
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
	// epoch is <= bound.
	Sync(ctx context.Context, shardID ids.ShardID, bound ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID) error
}

// ResolveOutcome reports the commit outcome of a registered DML job.
type ResolveOutcome uint8

const (
	// OutcomeCommitted means the 0x2a record committed on the Data Shard.
	OutcomeCommitted ResolveOutcome = iota + 1
	// OutcomeAborted means the registration definitively did not commit.
	OutcomeAborted
	// OutcomeUnknownAbsent means an unknown outcome was confirmed absent after
	// waiting for the proposal barrier and checking the shard view.
	OutcomeUnknownAbsent
	// OutcomeUnknownIndeterminate means the outcome could not be confirmed;
	// the job stays in undecidedJobs so 0x29 stays held until Reconcile runs.
	OutcomeUnknownIndeterminate
)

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
	undecidedJobs    map[ids.JobID]struct{}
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

func (s *tableSlot) addUndecided(jobID ids.JobID) {
	if s.undecidedJobs == nil {
		s.undecidedJobs = map[ids.JobID]struct{}{}
	}
	s.undecidedJobs[jobID] = struct{}{}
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

	mu            sync.Mutex
	termGen       uint64
	reconciled    bool
	reconcileWait chan struct{}
	slots         map[ids.ObjectID]*tableSlot
	reconciling   int
	touched       map[ids.ObjectID]struct{}
}

// NewTracker constructs an unreconciled Tracker for shardID. isGlobal is true
// only for the Global Shard, which stores tenantless DMLGlobal records.
// openView opens a shard view after running the shard's read barrier (readLSN
// and waitApplied); BeginRegistration uses it to reconcile before admitting
// any registration.
func NewTracker(shardID ids.ShardID, isGlobal bool, meta MetaClient, openView func(context.Context) (View, error)) *Tracker {
	return &Tracker{
		shardID:       shardID,
		isGlobal:      isGlobal,
		meta:          meta,
		openView:      openView,
		termGen:       0,
		reconciled:    false,
		reconcileWait: nil,
		slots:         map[ids.ObjectID]*tableSlot{},
		reconciling:   0,
		touched:       map[ids.ObjectID]struct{}{},
	}
}

// Reset discards in-memory slot state and marks the Tracker unreconciled so
// the next registration reconciles from 0x2a before acquiring or releasing any
// lease. Call it on every new leader term.
func (t *Tracker) Reset() {
	t.mu.Lock()
	t.termGen++
	t.reconciled = false
	t.reconciling = 0
	clear(t.slots)
	clear(t.touched)
	if t.reconcileWait != nil {
		close(t.reconcileWait)
		t.reconcileWait = nil
	}
	t.mu.Unlock()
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
		if t.openView == nil {
			t.mu.Unlock()
			return 0, errors.New("begin table job lease registration: tracker has not reconciled and has no view opener")
		}
		ch := make(chan struct{})
		t.reconcileWait = ch
		gen := t.termGen
		openView := t.openView
		t.mu.Unlock()

		_, err := t.Reconcile(ctx, openView)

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
// table slot guards until Resolve is called.
type Registration struct {
	tracker  *Tracker
	gen      uint64
	jobID    ids.JobID
	tableIDs []ids.ObjectID
	epochs   map[ids.ObjectID]ids.LeaseEpoch

	mu       sync.Mutex
	resolved bool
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
	epochs := make(map[ids.ObjectID]ids.LeaseEpoch, len(sorted))
	acquired := make([]ids.ObjectID, 0, len(sorted))
	rollback := func() error {
		var errs []error
		for _, id := range acquired {
			errs = append(errs, t.abortTable(ctx, gen, jobID, id))
		}
		return errors.Join(errs...)
	}
	for _, tableID := range sorted {
		ep, err := t.acquireTable(ctx, gen, jobID, tableID)
		if err != nil {
			return nil, errors.Join(err, rollback())
		}
		epochs[tableID] = ep
		acquired = append(acquired, tableID)
	}
	return &Registration{
		tracker:  t,
		gen:      gen,
		jobID:    jobID,
		tableIDs: sorted,
		epochs:   epochs,
	}, nil
}

func (t *Tracker) acquireTable(ctx context.Context, gen uint64, jobID ids.JobID, tableID ids.ObjectID) (ids.LeaseEpoch, error) {
	t.mu.Lock()
	if t.termGen != gen {
		t.mu.Unlock()
		return 0, errors.New("table job lease tracker reset during registration")
	}
	slot := t.slotLocked(tableID)
	for slot.acquiring {
		ch := slot.wait
		t.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
		t.mu.Lock()
		if t.termGen != gen {
			t.mu.Unlock()
			return 0, errors.New("table job lease tracker reset during registration")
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

	ep, err := t.meta.Acquire(ctx, tableID, t.shardID)
	if err == nil && ep == 0 {
		err = fmt.Errorf("meta returned zero lease epoch for table %d on shard %q", tableID, t.shardID)
	}

	t.mu.Lock()
	slot.acquiring = false
	slot.wait = nil
	close(waitCh)
	if t.termGen != gen {
		t.mu.Unlock()
		if err == nil {
			return 0, errors.Join(
				errors.New("table job lease tracker reset during acquire"),
				t.meta.Release(ctx, tableID, t.shardID, ep),
			)
		}
		return 0, err
	}
	t.markTouchedLocked(tableID)
	if err != nil {
		delete(slot.inflightJobs, jobID)
		delete(slot.releasedInflight, jobID)
		relEpoch, doRelease := t.releaseIfIdleLocked(tableID, slot)
		t.mu.Unlock()
		if doRelease {
			return 0, errors.Join(err, t.meta.Release(ctx, tableID, t.shardID, relEpoch))
		}
		return 0, err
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
		return t.meta.Release(ctx, tableID, t.shardID, relEpoch)
	}
	return nil
}

// Resolve completes r according to outcome and releases any table slot that
// drops to zero committed, in-flight, and undecided jobs. Calling Resolve more
// than once is a no-op.
func (r *Registration) Resolve(ctx context.Context, outcome ResolveOutcome) error {
	r.mu.Lock()
	if r.resolved {
		r.mu.Unlock()
		return nil
	}
	r.resolved = true
	r.mu.Unlock()

	t := r.tracker
	var errs []error
	for _, tableID := range r.tableIDs {
		t.mu.Lock()
		if t.termGen != r.gen {
			t.mu.Unlock()
			continue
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
		switch outcome {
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
				slot.addUndecided(r.jobID)
			} else {
				relEpoch, doRelease = t.releaseIfIdleLocked(tableID, slot)
			}
		default:
			t.mu.Unlock()
			errs = append(errs, fmt.Errorf("unknown table job lease resolve outcome %d", outcome))
			continue
		}
		t.mu.Unlock()
		if doRelease {
			errs = append(errs, t.meta.Release(ctx, tableID, t.shardID, relEpoch))
		}
	}
	return errors.Join(errs...)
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
	var errs []error
	for _, tableID := range sorted {
		t.mu.Lock()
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
			errs = append(errs, t.meta.Release(ctx, tableID, t.shardID, relEpoch))
		}
	}
	return errors.Join(errs...)
}

// Reconcile rebuilds committed table slot state from openView's 0x2a records,
// preserves slots touched by concurrent registrations, resolutions, or
// releases, and sends the active/protected lease sets to Meta bounded by the
// Meta position captured before reading Tracker slots.
//
// openView is called strictly after touch recording starts (reconciling++).
// Callers MUST run the shard read barrier (readLSN and waitApplied) inside
// openView so commits resolved before touch recording began are visible in the
// returned View.
func (t *Tracker) Reconcile(ctx context.Context, openView func(context.Context) (View, error)) (ReconcileResult, error) {
	t.mu.Lock()
	gen := t.termGen
	t.reconciling++
	t.mu.Unlock()
	defer func() {
		t.mu.Lock()
		if t.termGen == gen {
			t.reconciling--
			if t.reconciling == 0 {
				clear(t.touched)
			}
		}
		t.mu.Unlock()
	}()

	bound, err := t.meta.ReadBound(ctx)
	if err != nil {
		return ReconcileResult{}, err
	}
	v, err := openView(ctx)
	if err != nil {
		return ReconcileResult{}, err
	}
	jobsByTable := map[ids.ObjectID]map[ids.JobID]struct{}{}
	maxEpochByTable := map[ids.ObjectID]ids.LeaseEpoch{}
	smallestByTable := map[ids.ObjectID]ids.JobID{}
	scanErr := v.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(key, value []byte) error {
		tn, jid, derr := keyspace.DecodeActiveDmlJobKey(key)
		if derr != nil {
			return derr
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return derr
		}
		if rec.ID != jid {
			return fmt.Errorf("active_dml_job key %s holds record ID %s", jid, rec.ID)
		}
		spec, ep, derr := dmlSpecAndEpoch(rec.Spec, tn, t.isGlobal)
		if derr != nil {
			return fmt.Errorf("active_dml_job %s: %w", jid, derr)
		}
		tables, derr := specTableIDs(spec)
		if derr != nil {
			return fmt.Errorf("active_dml_job %s: %w", jid, derr)
		}
		for _, tableID := range tables {
			if jobsByTable[tableID] == nil {
				jobsByTable[tableID] = map[ids.JobID]struct{}{}
			}
			jobsByTable[tableID][jid] = struct{}{}
			maxEpochByTable[tableID] = max(maxEpochByTable[tableID], ep)
			recordSmallestJob(smallestByTable, tableID, jid)
		}
		return nil
	})
	if scanErr != nil {
		return ReconcileResult{}, scanErr
	}

	active := map[ids.ObjectID]ids.LeaseEpoch{}
	var protected []ids.ObjectID

	t.mu.Lock()
	if t.termGen != gen {
		t.mu.Unlock()
		return ReconcileResult{}, errors.New("table job lease tracker reset during reconcile")
	}
	allTables := map[ids.ObjectID]struct{}{}
	for id := range jobsByTable {
		allTables[id] = struct{}{}
	}
	for id := range t.slots {
		allTables[id] = struct{}{}
	}
	for _, tableID := range slices.Sorted(maps.Keys(allTables)) {
		slot := t.slots[tableID]
		if _, wasTouched := t.touched[tableID]; wasTouched {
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
			}
			continue
		}
		liveJobs := jobsByTable[tableID]
		if len(liveJobs) > 0 {
			if slot == nil {
				slot = newTableSlot()
				t.slots[tableID] = slot
			}
			slot.committedJobs = liveJobs
			clear(slot.undecidedJobs)
			if len(slot.inflightJobs) == 0 && !slot.acquiring || !slot.epoch.IsSome() {
				slot.epoch = opt.Some(maxEpochByTable[tableID])
			}
			if ep, ok := slot.epoch.Get(); ok {
				active[tableID] = ep
			}
			continue
		}
		if slot == nil {
			continue
		}
		clear(slot.committedJobs)
		clear(slot.undecidedJobs)
		if !slot.empty() {
			if ep, ok := slot.epoch.Get(); ok {
				active[tableID] = ep
			} else {
				protected = append(protected, tableID)
			}
			continue
		}
		slot.epoch = opt.None[ids.LeaseEpoch]()
		delete(t.slots, tableID)
	}
	t.mu.Unlock()

	slices.Sort(protected)
	if err := t.meta.Sync(ctx, t.shardID, bound, active, protected); err != nil {
		return ReconcileResult{}, err
	}
	t.mu.Lock()
	if t.termGen == gen {
		t.reconciled = true
	}
	t.mu.Unlock()
	return ReconcileResult{
		SmallestJobID: smallestByTable,
		Active:        active,
		Protected:     protected,
	}, nil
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

func specTableIDs(spec jobfmt.DMLJobSpec) ([]ids.ObjectID, error) {
	switch stmt := spec.Statement.(type) {
	case jobfmt.DMLUpdate, jobfmt.DMLDelete:
		return sortedUniqueTableIDs([]ids.ObjectID{spec.TargetTableID})
	case jobfmt.DMLInsertSelect:
		return sortedUniqueTableIDs([]ids.ObjectID{spec.TargetTableID, stmt.Source})
	default:
		return nil, fmt.Errorf("unsupported DML statement %T", spec.Statement)
	}
}
