// Package catsync replicates committed Meta catalog mutations to Data Shards
// and enforces the schema lease around catalog-changing commits on Meta.
//
// Invariants:
//   - RecordDelta keeps catalog mutations (excluding unrelated Meta keys) in
//     increasing catalog version order, adding drop mutations for deleted
//     Streams, Consumers, Queues, and Schedules read from Meta before apply.
//   - syncShard (via SyncAllTo and SyncShardsTo) serializes catalog
//     synchronization per Data Shard through a single-slot gate on Syncer.
//   - ApplyDelta commits at most one entry per catalog version through
//     shardcommit.Committer with RetryLoop, skipping definition puts in the
//     conflict write set so concurrent DML rebuilds instead of aborting.
//     When a dropped-table catalog sync aborts dropAloneConflictThreshold
//     times, Build acquires Shard.Alone, refreshes from Alone.LSN(), Leading
//     returns a Leader adapter ending Alone right after Commit returns, and
//     End is deferred on every exit path.
//   - commitCatalog builds req.Snapshot, diff_pending mutations, and
//     OnDroppedTables kill plans from one unified View per attempt.
//   - Post-commit drop callbacks (partner 0x29 release) run only after the
//     Adjudicator entry Ticket and the per-shard sync gate are released, and
//     cannot fail an already-committed catalog sync.
//   - Reset drops deltas up to the installed Meta snapshot version and raises
//     baseVersion, schedules, drops, controlState, and events to that version
//     so lagging Data Shards catch up via catalog.Diff.
//   - RecordDelta tracks controlState and events alongside schedules and
//     drops; New seeds controlState and events from BaseVersion so lagging
//     Data Shards catch up autonomously after restart or leader takeover.
//   - MetaAdjudicator serializes catalog-changing commits and Alone runs on
//     Meta through ddlGate, waiting for every Data Shard to apply V_k before
//     Meta commits V_{k+1}.
package catsync

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

type catalogDelta struct {
	version    logentry.LSN
	leaderTime opt.Val[ids.Stamp]
	mutations  []logentry.Mutation
}

// DropJobKillPlan carries the conflict reads, write ranges, staged mutations,
// CommitTime fill templates, killed-job metadata, and post-commit hook
// returned by Config.OnDroppedTables. Committed runs after both the
// Adjudicator entry Ticket and the per-shard sync gate are released and cannot
// fail the committed catalog sync.
//
//exhaustruct:enforce
type DropJobKillPlan struct {
	Reads       []commitrequest.Range
	Writes      []commitrequest.Range
	Mutations   []logentry.Mutation
	CommitFills []commitrequest.CommitFill
	Killed      []queryprocessor.KilledJob
	Committed   func(ctx context.Context)
}

// Shard exposes the Data Shard operations that Syncer needs without importing
// node internals.
//
//exhaustruct:enforce
type Shard struct {
	ID                 ids.ShardID
	IsGlobal           bool
	CatalogVersion     func() logentry.LSN
	CommittedLSN       func() logentry.LSN
	Leading            func() (shardcommit.Leader, error)
	Alone              func(ctx context.Context) (queryprocessor.Alone, error)
	View               func() (*statemachine.View, error)
	WaitCatalogApplied func(ctx context.Context) error
	WaitAppliedLSN     func(ctx context.Context, target logentry.LSN) error
	StoppedFor         func(logentry.Term) <-chan struct{}
	AddPendingAudit    func(lsn logentry.LSN, stopped <-chan struct{}, emit func(applied bool))
	EmitDropKillEvents func(killed []queryprocessor.KilledJob)
	NoteDropKillsLeft  func(killed []queryprocessor.KilledJob)
}

// MetaShard exposes the Meta Shard operations that Syncer and MetaAdjudicator
// need.
//
//exhaustruct:enforce
type MetaShard struct {
	View               func() (*statemachine.View, error)
	WaitApplied        func(ctx context.Context) error
	WaitCatalogApplied func(ctx context.Context) error
	CatalogVersion     func() logentry.LSN
}

// Config configures a Syncer. Every field except BaseVersion and
// OnDroppedTables is required.
//
//exhaustruct:enforce
type Config struct {
	BaseVersion     logentry.LSN
	Meta            MetaShard
	DataShards      []Shard
	WakeTransitions func()
	WakeRetirement  func()
	WakeOutboxRetry func()
	ConsumersReady  func(shardID ids.ShardID, consumers []ids.ObjectID)
	OnDroppedTables func(v *statemachine.View, shardID ids.ShardID, dropped []ids.ObjectID) (DropJobKillPlan, error)
}

// dropAloneConflictThreshold is the number of OCC aborts after which a drop
// catalog sync serializes via Shard.Alone so continuous 0x2a writers cannot
// starve it.
const dropAloneConflictThreshold = 2

var errAlreadySynced = errors.New("catalog version already synced")

type aloneLeader struct {
	alone   queryprocessor.Alone
	release func(logentry.Ticket)
	end     func()
}

func (l aloneLeader) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	ans, err := l.alone.Commit(ctx, req)
	l.end()
	return ans, err
}

func (l aloneLeader) Release(ticket logentry.Ticket) {
	l.release(ticket)
}

// Syncer replicates committed Meta catalog mutations (NameKey, DescriptorKey,
// IdCounter, auth keys, and the TableDeleteRange spans of dropped tables and
// of keys removed by table alterations) to Data Shards through each Data
// Shard's Adjudicator and Journal.
type Syncer struct {
	meta            MetaShard
	dataShards      []Shard
	byID            map[ids.ShardID]Shard
	gates           map[ids.ShardID]chan struct{}
	wakeTransitions func()
	wakeRetirement  func()
	wakeOutboxRetry func()
	consumersReady  func(shardID ids.ShardID, consumers []ids.ObjectID)
	onDroppedTables func(v *statemachine.View, shardID ids.ShardID, dropped []ids.ObjectID) (DropJobKillPlan, error)

	mu          sync.Mutex
	baseVersion logentry.LSN
	deltas      []catalogDelta
	// schedules is the last catalog version that changed the definition of
	// a Schedule, or a version at or after it: the Global Shard fires the
	// Schedules of its own catalog, so the pass of the transitions catches
	// it up to this version.
	schedules logentry.LSN
	// drops is the last catalog version that deleted a Stream, Queue,
	// Consumer, or Schedule, or recorded a TableDeleteRange span (such as
	// DROP TABLE, DROP SCHEMA, or ALTER TABLE dropping spans), or a version
	// at or after it: the retirement pass catches every Data Shard up to this
	// version so dropped data is removed without waiting for a later request.
	drops logentry.LSN
	// controlState is the last catalog version that modified ControlState
	// (0x23), or a version at or after it (initialized to BaseVersion): the
	// retirement pass catches every Data Shard up to this version so
	// pause/resume changes propagate even if a caller cancels after Meta
	// commits.
	controlState logentry.LSN
	// events is the last catalog version that modified a *catalog.Event
	// descriptor or ControlState (0x23), or a version at or after it
	// (initialized to BaseVersion): event upkeep catches lagging Data Shards
	// up to this version even when no EMIT or read arrives on the shard.
	events logentry.LSN
}

// DeltaEffects summarizes which background sync passes a recorded Meta catalog
// delta must wake after Meta applies the entry.
type DeltaEffects struct {
	Schedules    bool
	Drops        bool
	ControlState bool
	Events       bool
}

// New constructs a Syncer rooted at cfg.BaseVersion.
func New(cfg Config) *Syncer {
	byID := make(map[ids.ShardID]Shard, len(cfg.DataShards))
	gates := make(map[ids.ShardID]chan struct{}, len(cfg.DataShards))
	for _, sh := range cfg.DataShards {
		byID[sh.ID] = sh
		gates[sh.ID] = make(chan struct{}, 1)
	}
	return &Syncer{
		meta:            cfg.Meta,
		dataShards:      slices.Clone(cfg.DataShards),
		byID:            byID,
		gates:           gates,
		wakeTransitions: cfg.WakeTransitions,
		wakeRetirement:  cfg.WakeRetirement,
		wakeOutboxRetry: cfg.WakeOutboxRetry,
		consumersReady:  cfg.ConsumersReady,
		onDroppedTables: cfg.OnDroppedTables,
		baseVersion:     cfg.BaseVersion,
		controlState:    cfg.BaseVersion,
		events:          cfg.BaseVersion,
	}
}

// RecordDelta records a committed Meta catalog-changing entry at version,
// before Meta applies it. Mutations unrelated to catalog sync (such as Meta
// idempotency keys or ShardMap) are excluded while catalog keys and
// dropped-table TableDeleteRange spans are preserved. Deletions of Streams,
// Consumers, Queues, and Schedules read from Meta before apply receive their
// corresponding drop mutations. It reports whether the entry changed a
// Schedule definition, or dropped a Stream, Consumer, Queue, Schedule, or
// table/column span via TableDeleteRange.
func (s *Syncer) RecordDelta(version logentry.LSN, leaderTime opt.Val[ids.Stamp], mutations []logentry.Mutation) (effects DeltaEffects, err error) {
	if !slices.ContainsFunc(mutations, logentry.ChangesCatalog) {
		return DeltaEffects{}, nil
	}
	var kept []logentry.Mutation
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if logentry.ChangesCatalog(m) {
				kept = append(kept, logentry.TablePut{
					Key:   bytes.Clone(m.Key),
					Value: bytes.Clone(m.Value),
				})
				if bytes.Equal(m.Key, keys.ControlState.Tag()) {
					effects.Schedules = true
					effects.ControlState = true
					effects.Events = true
				}
				isSchedule, isEvent, err := descriptorFlags(m)
				if err != nil {
					return DeltaEffects{}, err
				}
				effects.Schedules = effects.Schedules || isSchedule
				effects.Events = effects.Events || isEvent
			}
		case logentry.TableDelete:
			if logentry.ChangesCatalog(m) {
				kept = append(kept, logentry.TableDelete{Key: bytes.Clone(m.Key)})
				if bytes.Equal(m.Key, keys.ControlState.Tag()) {
					effects.Schedules = true
					effects.ControlState = true
					effects.Events = true
				}
				drop, err := s.droppedObject(m.Key)
				if err != nil {
					return DeltaEffects{}, err
				}
				if len(drop) > 0 {
					effects.Drops = true
				}
				effects.Schedules = effects.Schedules || slices.ContainsFunc(drop, deletesScheduleState)
				kept = append(kept, drop...)
			}
		case logentry.TableDeleteRange:
			effects.Drops = true
			kept = append(kept, logentry.TableDeleteRange{
				Lower: bytes.Clone(m.Lower),
				Upper: bytes.Clone(m.Upper),
			})
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.deltas) == 0 || s.deltas[len(s.deltas)-1].version < version {
		s.deltas = append(s.deltas, catalogDelta{version: version, leaderTime: leaderTime, mutations: kept})
	}
	if effects.Schedules {
		s.schedules = max(s.schedules, version)
	}
	if effects.Drops {
		s.drops = max(s.drops, version)
	}
	if effects.ControlState {
		s.controlState = max(s.controlState, version)
	}
	if effects.Events {
		s.events = max(s.events, version)
	}
	return effects, nil
}

// descriptorFlags decodes m when it puts a descriptor key so RecordDelta
// rejects corrupt or invalid payloads before Meta applies the entry and
// classifies Schedule and Event descriptors in one pass.
func descriptorFlags(m logentry.TablePut) (isSchedule, isEvent bool, err error) {
	if !bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) {
		return false, false, nil
	}
	id, err := catalog.DecodeDescriptorKey(m.Key)
	if err != nil {
		return false, false, err
	}
	d, err := catalog.DecodeDescriptor(id, m.Value)
	if err != nil {
		return false, false, err
	}
	switch d.(type) {
	case *catalog.Schedule:
		return true, false, nil
	case *catalog.Event:
		return false, true, nil
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Stream, *catalog.Queue, *catalog.Consumer:
		return false, false, nil
	default:
		return false, false, nil
	}
}

// putsSchedule reports whether m puts a Schedule descriptor.
func putsSchedule(m logentry.TablePut) (bool, error) {
	isSchedule, _, err := descriptorFlags(m)
	return isSchedule, err
}

func deletesScheduleState(m logentry.Mutation) bool {
	d, ok := m.(logentry.TableDelete)
	return ok && bytes.HasPrefix(d.Key, keys.ScheduleState.Tag())
}

// ScheduleVersion returns the catalog version that the Global Shard needs to
// fire the Schedules of the catalog of Meta.
func (s *Syncer) ScheduleVersion() logentry.LSN {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.schedules
}

// DropVersion returns the catalog version that every Data Shard needs to
// apply deletions of Streams, Queues, Consumers, Schedules, and
// TableDeleteRange spans from Meta.
func (s *Syncer) DropVersion() logentry.LSN {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.drops
}

// ControlStateVersion returns the catalog version that every Data Shard needs
// to apply ControlState (0x23) changes from Meta.
func (s *Syncer) ControlStateVersion() logentry.LSN {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.controlState
}

// EventVersion returns the catalog version that every Data Shard needs to
// apply EVENT descriptor and ControlState (0x23) changes from Meta.
func (s *Syncer) EventVersion() logentry.LSN {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.events
}

func (s *Syncer) droppedObject(key []byte) ([]logentry.Mutation, error) {
	if !bytes.HasPrefix(key, keys.Descriptor.Tag()) {
		return nil, nil
	}
	id, err := catalog.DecodeDescriptorKey(key)
	if err != nil {
		return nil, err
	}
	v, err := s.meta.View()
	if err != nil {
		return nil, err
	}
	d, found, err := catalog.Get(v.Get).Descriptor(id)
	err = errors.Join(err, v.Close())
	if err != nil || !found {
		return nil, err
	}
	return catalog.DropMutations(d), nil
}

func (s *Syncer) deltasFor(cur, target logentry.LSN) ([]catalogDelta, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur < s.baseVersion {
		return nil, false
	}
	var out []catalogDelta
	for _, d := range s.deltas {
		if d.version > cur && d.version <= target {
			out = append(out, d)
		}
	}
	if len(out) > 0 && out[len(out)-1].version < target {
		return nil, false
	}
	return out, true
}

// Reset drops catalog changes up to version and sets version as the base.
// Meta installed a snapshot at version, so Data Shards behind version catch up
// via catalog.Diff.
func (s *Syncer) Reset(version logentry.LSN) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for n < len(s.deltas) && s.deltas[n].version <= version {
		n++
	}
	s.deltas = slices.Clone(s.deltas[n:])
	s.baseVersion = version
	s.schedules = max(s.schedules, version)
	s.drops = max(s.drops, version)
	s.controlState = max(s.controlState, version)
	s.events = max(s.events, version)
}

// LagVersions returns the number of committed Meta catalog versions after
// applied up to metaVer.
func (s *Syncer) LagVersions(applied, metaVer logentry.LSN) uint64 {
	if applied >= metaVer {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if applied >= s.baseVersion {
		var lag uint64
		for _, d := range s.deltas {
			if d.version > applied && d.version <= metaVer {
				lag++
			}
		}
		if lag == 0 {
			return 1
		}
		return lag
	}
	lag := uint64(1)
	for _, d := range s.deltas {
		if d.version <= metaVer {
			lag++
		}
	}
	return lag
}

func (s *Syncer) prune() {
	if len(s.dataShards) == 0 {
		return
	}
	minVer := s.dataShards[0].CatalogVersion()
	for _, sh := range s.dataShards[1:] {
		if v := sh.CatalogVersion(); v < minVer {
			minVer = v
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for n < len(s.deltas) && s.deltas[n].version <= minVer {
		s.baseVersion = s.deltas[n].version
		n++
	}
	if n > 0 {
		s.deltas = slices.Clone(s.deltas[n:])
	}
}

// SyncAllTo ensures every Data Shard has applied at least catalog version
// target.
func (s *Syncer) SyncAllTo(ctx context.Context, target logentry.LSN) error {
	if target == 0 {
		return nil
	}
	return s.syncShards(ctx, target, s.dataShards)
}

// SyncShardsTo ensures each named Data Shard has applied at least target.
func (s *Syncer) SyncShardsTo(ctx context.Context, target logentry.LSN, shardIDs ...ids.ShardID) error {
	if target == 0 || len(shardIDs) == 0 {
		return nil
	}
	var targets []Shard
	seen := make(map[ids.ShardID]bool, len(shardIDs))
	for _, id := range shardIDs {
		if seen[id] {
			continue
		}
		seen[id] = true
		sh, ok := s.byID[id]
		if !ok || sh.CatalogVersion() >= target {
			continue
		}
		targets = append(targets, sh)
	}
	if len(targets) == 0 {
		return nil
	}
	return s.syncShards(ctx, target, targets)
}

func (s *Syncer) syncShards(ctx context.Context, target logentry.LSN, shards []Shard) error {
	var needed []Shard
	for _, sh := range shards {
		if sh.CatalogVersion() < target {
			needed = append(needed, sh)
		}
	}
	if len(needed) == 0 {
		return nil
	}
	if len(needed) == 1 {
		return s.syncShard(ctx, needed[0], target)
	}
	errs := make([]error, len(needed))
	background.ForkJoin(len(needed), func(i int) {
		errs[i] = s.syncShard(ctx, needed[i], target)
	})
	return errors.Join(errs...)
}

func (s *Syncer) syncShard(ctx context.Context, sh Shard, target logentry.LSN) error {
	if sh.CatalogVersion() >= target {
		return nil
	}
	gate := s.gates[sh.ID]
	select {
	case gate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	releaseGate := sync.OnceFunc(func() { <-gate })
	var postCommits []func(context.Context)
	defer func() {
		releaseGate()
		for _, fn := range postCommits {
			fn(ctx)
		}
	}()

	if err := sh.WaitCatalogApplied(ctx); err != nil {
		return err
	}
	cur := sh.CatalogVersion()
	if cur >= target {
		return nil
	}

	deltas, ok := s.deltasFor(cur, target)
	if !ok {
		post, err := s.syncFromDiff(ctx, sh)
		if post != nil {
			postCommits = append(postCommits, post)
		}
		if err != nil {
			return err
		}
		s.prune()
		return nil
	}
	for _, d := range deltas {
		post, err := s.applyDelta(ctx, sh, d.version, d.leaderTime, d.mutations)
		if post != nil {
			postCommits = append(postCommits, post)
		}
		if err != nil {
			return err
		}
	}
	if sh.CatalogVersion() < target {
		post, err := s.syncFromDiff(ctx, sh)
		if post != nil {
			postCommits = append(postCommits, post)
		}
		if err != nil {
			return err
		}
	}
	s.prune()
	return nil
}

// ApplyDelta commits mutations as catalog version version on shardID.
func (s *Syncer) ApplyDelta(ctx context.Context, shardID ids.ShardID, version logentry.LSN, mutations []logentry.Mutation) error {
	sh, ok := s.byID[shardID]
	if !ok {
		return fmt.Errorf("apply catalog delta to unknown shard %q", shardID)
	}
	post, err := s.applyDelta(ctx, sh, version, opt.None[ids.Stamp](), mutations)
	if post != nil {
		post(ctx)
	}
	return err
}

// applyDelta commits the catalog mutations of Meta catalog version version on
// sh. Definition puts are excluded from the conflict write set so DML that
// used a definition rebuilds on the new definition instead of aborting.
func (s *Syncer) applyDelta(ctx context.Context, sh Shard, version logentry.LSN, minCommitTime opt.Val[ids.Stamp], mutations []logentry.Mutation) (func(context.Context), error) {
	return s.commitCatalog(ctx, sh, sh.CommittedLSN(), version, minCommitTime, mutations, nil, nil)
}

func (s *Syncer) applyDiff(ctx context.Context, sh Shard, snapshot, version logentry.LSN, minCommitTime opt.Val[ids.Stamp], mutations []logentry.Mutation) (func(context.Context), error) {
	var diffIdx []int
	var reads []commitrequest.Range
	for i, m := range mutations {
		put, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		if _, err := streamkey.DecodeStreamDiffPendingKey(put.Key); err == nil {
			diffIdx = append(diffIdx, i)
			reads = append(reads, commitrequest.Point(put.Key))
		}
	}
	if len(diffIdx) == 0 {
		return s.applyDelta(ctx, sh, version, minCommitTime, mutations)
	}
	return s.commitCatalog(ctx, sh, snapshot, version, minCommitTime, mutations, reads, diffIdx)
}

func (s *Syncer) commitCatalog(ctx context.Context, sh Shard, snapshot, version logentry.LSN, minCommitTime opt.Val[ids.Stamp], mutations []logentry.Mutation, reads []commitrequest.Range, diffIdx []int) (func(context.Context), error) {
	baseWrites := make([]commitrequest.Range, 0, len(mutations))
	hasDescDelete := false
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			def, err := isDefinition(m)
			if err != nil {
				return nil, err
			}
			if !def {
				baseWrites = append(baseWrites, commitrequest.Point(m.Key))
			}
		case logentry.TableDelete:
			baseWrites = append(baseWrites, commitrequest.Point(m.Key))
			if bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) {
				hasDescDelete = true
			}
		case logentry.TableDeleteRange:
			baseWrites = append(baseWrites, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
		case logentry.StreamDelete:
			baseWrites = append(baseWrites, commitrequest.Point(streamkey.StreamEndKey(m.Stream)))
		}
	}
	curCatalog := sh.CatalogVersion()
	if curCatalog >= version {
		return nil, nil
	}
	rewritten, err := rewrittenRows(sh, mutations)
	if err != nil {
		return nil, err
	}
	var liquidations []commitrequest.StreamOp
	if sh.IsGlobal {
		if liquidations, err = scheduleLiquidations(sh, mutations); err != nil {
			return nil, err
		}
	}
	baseReads := reads
	baseMutations := slices.Concat(mutations, rewritten)
	req := commitrequest.Request{
		Snapshot:           snapshot,
		Reads:              baseReads,
		Writes:             baseWrites,
		Mutations:          baseMutations,
		StreamOps:          liquidations,
		BaseCatalogVersion: ids.CatalogVersion(curCatalog),
		CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(version))}),
		MinCommitTime:      minCommitTime,
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	}
	var (
		droppedChecked bool
		dropped        []ids.ObjectID
		lastKilled     []queryprocessor.KilledJob
		dropCommitted  func(context.Context)
		postCommit     func(context.Context)
		alreadySynced  bool
		nextMinLSN     = snapshot
		aborts         int
		activeAlone    queryprocessor.Alone
	)
	endAlone := func() {
		if a := activeAlone; a != nil {
			activeAlone = nil
			a.End()
		}
	}
	defer endAlone()

	buildAt := func(ctx context.Context, minLSN logentry.LSN) (built commitrequest.Request, retErr error) {
		needView := len(diffIdx) > 0 || (s.onDroppedTables != nil && hasDescDelete && (!droppedChecked || len(dropped) > 0))
		if !needView {
			req.Snapshot = minLSN
			return req, nil
		}
		if minLSN > 0 && sh.WaitAppliedLSN != nil {
			if err := sh.WaitAppliedLSN(ctx, minLSN); err != nil {
				return commitrequest.Request{}, err
			}
		}
		v, err := sh.View()
		if err != nil {
			return commitrequest.Request{}, err
		}
		defer func() { retErr = errors.Join(retErr, v.Close()) }()
		if v.CatalogVersion() >= version {
			alreadySynced = true
			return commitrequest.Request{}, nil
		}
		for _, idx := range diffIdx {
			put, ok := baseMutations[idx].(logentry.TablePut)
			if !ok {
				return commitrequest.Request{}, fmt.Errorf("catalog diff entry %d is %T, want TablePut", idx, baseMutations[idx])
			}
			raw, found, gerr := v.Get(put.Key)
			if gerr != nil {
				return commitrequest.Request{}, gerr
			}
			var existing opt.Val[streamkey.DiffPending]
			if found {
				dp, derr := streamkey.DecodeDiffPending(raw)
				if derr != nil {
					return commitrequest.Request{}, derr
				}
				existing = opt.Some(dp)
			}
			baseMutations[idx] = logentry.TablePut{
				Key:   put.Key,
				Value: streamkey.EncodeDiffPending(streamkey.NextDiffPending(existing)),
			}
		}
		if s.onDroppedTables != nil && hasDescDelete && !droppedChecked {
			droppedIDs, derr := droppedTableIDs(v, mutations)
			if derr != nil {
				return commitrequest.Request{}, derr
			}
			dropped = droppedIDs
			droppedChecked = true
		}
		if len(dropped) > 0 && s.onDroppedTables != nil {
			plan, perr := s.onDroppedTables(v, sh.ID, dropped)
			if perr != nil {
				return commitrequest.Request{}, perr
			}
			req.Reads = slices.Concat(baseReads, plan.Reads)
			req.Writes = slices.Concat(baseWrites, plan.Writes)
			req.Mutations = slices.Concat(baseMutations, plan.Mutations)
			req.CommitFills = plan.CommitFills
			lastKilled = slices.Clone(plan.Killed)
			dropCommitted = plan.Committed
		} else {
			req.Reads = baseReads
			req.Writes = baseWrites
			req.Mutations = baseMutations
			req.CommitFills = nil
			lastKilled = nil
			dropCommitted = nil
		}
		req.Snapshot = v.LSN()
		req.BaseCatalogVersion = ids.CatalogVersion(v.CatalogVersion())
		return req, nil
	}

	committer := shardcommit.Committer{
		Leading: func() (shardcommit.Leader, error) {
			adj, lerr := sh.Leading()
			if lerr != nil {
				return nil, lerr
			}
			if activeAlone != nil {
				return aloneLeader{alone: activeAlone, release: adj.Release, end: endAlone}, nil
			}
			return adj, nil
		},
		Build: func(ctx context.Context) (commitrequest.Request, error) {
			endAlone()
			minLSN := nextMinLSN
			if len(dropped) > 0 && aborts >= dropAloneConflictThreshold && sh.Alone != nil {
				alone, aerr := sh.Alone(ctx)
				if aerr != nil {
					return commitrequest.Request{}, aerr
				}
				activeAlone = alone
				minLSN = alone.LSN()
			}
			built, berr := buildAt(ctx, minLSN)
			if berr != nil {
				alreadySynced = false
				return commitrequest.Request{}, berr
			}
			if alreadySynced {
				return commitrequest.Request{}, errAlreadySynced
			}
			return built, nil
		},
		Committed: func(ctx context.Context, ans commitrequest.Answer) error {
			killed := lastKilled
			onApplied := dropCommitted
			if werr := sh.WaitAppliedLSN(ctx, ans.LSN); werr != nil {
				if len(killed) > 0 {
					postCommit = func(pctx context.Context) {
						sh.EmitDropKillEvents(killed)
						sh.NoteDropKillsLeft(killed)
					}
				}
				return werr
			}
			// The change can add a Consumer or move where it starts, and the
			// transition pass backfills it; dropping a Consumer can trigger
			// scattered position retirement.
			s.wakeTransitions()
			if mayTriggerRetirement(mutations) {
				s.wakeRetirement()
			}
			if len(killed) > 0 || onApplied != nil {
				postCommit = func(pctx context.Context) {
					if len(killed) > 0 {
						sh.EmitDropKillEvents(killed)
					}
					if onApplied != nil {
						onApplied(pctx)
					}
				}
			}
			return nil
		},
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: nil,
	}
	ans, err := committer.CommitRetry(ctx, shardcommit.RetryLoop{
		OnAborted: func(ans commitrequest.Answer) (shardcommit.Outcome, error) {
			aborts++
			nextMinLSN = ans.LSN
			return shardcommit.Again, nil
		},
		OnBuildAgain: func(ctx context.Context, ans commitrequest.Answer) (shardcommit.Outcome, error) {
			waitTarget := max(sh.CommittedLSN(), ans.Catalog)
			if werr := sh.WaitAppliedLSN(ctx, waitTarget); werr != nil {
				return shardcommit.Stop, werr
			}
			cur := sh.CatalogVersion()
			req.BaseCatalogVersion = ids.CatalogVersion(cur)
			if cur >= version {
				return shardcommit.Stop, nil
			}
			nextMinLSN = waitTarget
			return shardcommit.Again, nil
		},
	})
	if ans.Kind == commitrequest.Unknown && len(lastKilled) > 0 && !ans.Ticket.IsZero() {
		killed := lastKilled
		stopped := sh.StoppedFor(ans.Ticket.Term())
		sh.AddPendingAudit(ans.Ticket.LSN(), stopped, func(applied bool) {
			if !applied {
				return
			}
			sh.EmitDropKillEvents(killed)
			sh.NoteDropKillsLeft(killed)
		})
	}
	if err != nil {
		if alreadySynced && errors.Is(err, errAlreadySynced) {
			return nil, nil
		}
		return postCommit, err
	}
	return postCommit, nil
}

func droppedTableIDs(v *statemachine.View, mutations []logentry.Mutation) ([]ids.ObjectID, error) {
	var out []ids.ObjectID
	for _, m := range mutations {
		del, ok := m.(logentry.TableDelete)
		if !ok || !bytes.HasPrefix(del.Key, keys.Descriptor.Tag()) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey(del.Key)
		if err != nil {
			return nil, err
		}
		raw, found, err := v.Get(del.Key)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		kind, err := catalog.PeekDescriptorKind(raw)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		if kind == catalog.KindTable {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

func mayTriggerRetirement(mutations []logentry.Mutation) bool {
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TableDelete:
			if bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) {
				return true
			}
		case logentry.TablePut:
			if _, err := streamkey.DecodeStreamDiffPendingKey(m.Key); err == nil {
				return true
			}
			if _, err := eventkey.DecodeEventDiffPendingKey(m.Key); err == nil {
				return true
			}
		}
	}
	return false
}

func scheduleLiquidations(sh Shard, mutations []logentry.Mutation) ([]commitrequest.StreamOp, error) {
	v, err := sh.View()
	if err != nil {
		return nil, err
	}
	ls, err := catalog.ScheduleLiquidations(v.Get, v.Scan, mutations)
	err = errors.Join(err, v.Close())
	if err != nil {
		return nil, err
	}
	ops := make([]commitrequest.StreamOp, len(ls))
	for i, l := range ls {
		ops[i] = commitrequest.ScheduleLiquidate{
			Schedule:        l.Schedule,
			OldCron:         l.OldCron,
			OldTimeZone:     l.OldTimeZone,
			OldAnchorMicros: l.OldAnchorMicros,
			UpToMicros:      l.UpToMicros,
		}
	}
	return ops, nil
}

// WakeUnpaused wakes outbox retry, unpaused Consumer/Queue workers, and the
// transition pass after a Data Shard applies a catalog-changing entry.
func (s *Syncer) WakeUnpaused(shardID ids.ShardID, lsn logentry.LSN, data []byte) error {
	e, err := logentry.DecodeEntry(lsn, data)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(e.Mutations, changesOutboxTargets) {
		s.wakeOutboxRetry()
	}
	consumers, schedules, err := unpausedDeliveries(e.Mutations)
	if err != nil {
		return err
	}
	control, hasControl, err := lastControlState(e.Mutations)
	if err != nil {
		return err
	}
	if hasControl && !control.BackgroundPaused {
		schedules = true
		if sh, ok := s.byID[shardID]; ok && sh.View != nil {
			resumed, err := unpausedFromShard(sh)
			if err != nil {
				return err
			}
			consumers = append(consumers, resumed...)
			slices.Sort(consumers)
			consumers = slices.Compact(consumers)
		}
	}
	if len(consumers) > 0 {
		s.consumersReady(shardID, consumers)
	}
	if schedules {
		s.wakeTransitions()
	}
	return nil
}

func lastControlState(mutations []logentry.Mutation) (catalog.ControlState, bool, error) {
	var (
		state catalog.ControlState
		found bool
	)
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if bytes.Equal(m.Key, keys.ControlState.Tag()) {
				s, err := catalog.DecodeControlState(m.Value)
				if err != nil {
					return catalog.ControlState{}, false, err
				}
				state, found = s, true
			}
		case logentry.TableDelete:
			if bytes.Equal(m.Key, keys.ControlState.Tag()) {
				state, found = catalog.ControlState{}, true
			}
		}
	}
	return state, found, nil
}

func unpausedFromShard(sh Shard) ([]ids.ObjectID, error) {
	v, err := sh.View()
	if err != nil {
		return nil, err
	}
	var out []ids.ObjectID
	consumers, err := catalog.ListObjects[*catalog.Consumer](v.Scan, v.Get)
	if err == nil {
		for _, c := range consumers {
			if !c.Def.PausedAt.IsSome() {
				out = append(out, c.Def.ID)
			}
		}
	}
	if err == nil {
		var queues []catalog.Named[*catalog.Queue]
		queues, err = catalog.ListObjects[*catalog.Queue](v.Scan, v.Get)
		if err == nil {
			for _, q := range queues {
				if !q.Def.PausedAt.IsSome() {
					out = append(out, q.Def.ID)
				}
			}
		}
	}
	if err == nil && sh.IsGlobal {
		var scheds []catalog.Named[*catalog.Schedule]
		scheds, err = catalog.ListObjects[*catalog.Schedule](v.Scan, v.Get)
		if err == nil {
			for _, sc := range scheds {
				if !sc.Def.PausedAt.IsSome() {
					out = append(out, sc.Def.ID)
				}
			}
		}
	}
	return out, errors.Join(err, v.Close())
}

func unpausedDeliveries(mutations []logentry.Mutation) (consumers []ids.ObjectID, schedules bool, err error) {
	for _, m := range mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey(put.Key)
		if err != nil {
			return nil, false, err
		}
		kind, err := catalog.PeekDescriptorKind(put.Value)
		if err != nil {
			return nil, false, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		switch kind {
		case catalog.KindConsumer, catalog.KindQueue, catalog.KindSchedule:
		case catalog.KindNamespace, catalog.KindType, catalog.KindTable, catalog.KindStream, catalog.KindEvent:
			continue
		default:
			return nil, false, fmt.Errorf("the descriptor of the object %d has a kind that this build does not know", id)
		}
		d, err := catalog.DecodeDescriptor(id, put.Value)
		if err != nil {
			return nil, false, err
		}
		if paused, ok := deliveryPaused(d); ok && !paused {
			consumers = append(consumers, id)
		}
		if kind == catalog.KindSchedule {
			schedules = true
		}
	}
	return consumers, schedules, nil
}

func changesOutboxTargets(m logentry.Mutation) bool {
	var key []byte
	switch m := m.(type) {
	case logentry.TablePut:
		key = m.Key
	case logentry.TableDelete:
		key = m.Key
	default:
		return false
	}
	return bytes.HasPrefix(key, keys.ControlState.Tag()) || bytes.HasPrefix(key, keys.Descriptor.Tag())
}

func deliveryPaused(d catalog.Descriptor) (paused, ok bool) {
	switch d := d.(type) {
	case *catalog.Consumer:
		return d.PausedAt.IsSome(), true
	case *catalog.Queue:
		return d.PausedAt.IsSome(), true
	case *catalog.Schedule:
		return false, true
	case *catalog.Namespace, *catalog.NominalType, *catalog.Table, *catalog.Stream, *catalog.Event:
		return false, false
	}
	return false, false
}

// isDefinition reports whether m puts a definition descriptor. It peeks only the
// outer kind because RecordDelta has already decoded and validated the full
// descriptor before Meta applied it, and applyDelta runs on every Data Shard.
func isDefinition(m logentry.TablePut) (bool, error) {
	if !bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) {
		return false, nil
	}
	id, err := catalog.DecodeDescriptorKey(m.Key)
	if err != nil {
		return false, err
	}
	kind, err := catalog.PeekDescriptorKind(m.Value)
	if err != nil {
		return false, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
	}
	switch kind {
	case catalog.KindTable, catalog.KindStream, catalog.KindQueue, catalog.KindConsumer, catalog.KindSchedule, catalog.KindType, catalog.KindEvent:
		return true, nil
	case catalog.KindNamespace:
		return false, nil
	}
	return false, fmt.Errorf("the descriptor of the object %d has a kind that this build does not know", id)
}

// SyncFromDiff brings shardID up to Meta's current catalog version via
// catalog.Diff.
func (s *Syncer) SyncFromDiff(ctx context.Context, shardID ids.ShardID) error {
	sh, ok := s.byID[shardID]
	if !ok {
		return fmt.Errorf("sync catalog diff for unknown shard %q", shardID)
	}
	post, err := s.syncFromDiff(ctx, sh)
	if post != nil {
		post(ctx)
	}
	return err
}

func (s *Syncer) syncFromDiff(ctx context.Context, sh Shard) (post func(context.Context), err error) {
	if err := s.meta.WaitApplied(ctx); err != nil {
		return nil, err
	}
	metaView, err := s.meta.View()
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, metaView.Close()) }()

	if err := sh.WaitCatalogApplied(ctx); err != nil {
		return nil, err
	}
	shView, err := sh.View()
	if err != nil {
		return nil, err
	}
	shLSN := shView.LSN()
	metaVer := metaView.CatalogVersion()
	metaTime := metaView.LeaderTime()
	shVer := shView.CatalogVersion()
	if metaVer == 0 || shVer >= metaVer {
		return nil, shView.Close()
	}

	changes, err := catalog.Diff(metaView.Scan, shView.Scan)
	if cerr := shView.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	if err != nil {
		return nil, err
	}
	skipDropped := defectOn(defectSyncFromDiffSkipsDroppedSpans)
	var mutations []logentry.Mutation
	for _, c := range changes {
		mutations = append(mutations, c.Change)
		if !skipDropped {
			mutations = append(mutations, c.Dropped...)
		}
	}
	return s.applyDiff(ctx, sh, shLSN, metaVer, metaTime, mutations)
}

// MetaAdjudicator enforces the schema lease around catalog-changing commits on
// Meta: before Meta commits catalog version V_{k+1}, every Data Shard must have
// applied at least V_k. Waiting on WaitCatalogApplied ensures an appended
// catalog entry whose caller disconnected still commits, applies to Meta, and
// syncs to every Data Shard before the next catalog change runs.
type MetaAdjudicator struct {
	queryprocessor.Adjudicator
	syncer  *Syncer
	meta    MetaShard
	ddlGate chan struct{}
}

// NewMetaAdjudicator wraps base with the schema-lease ddlGate backed by syncer.
func NewMetaAdjudicator(base queryprocessor.Adjudicator, syncer *Syncer, meta MetaShard) *MetaAdjudicator {
	return &MetaAdjudicator{
		Adjudicator: base,
		syncer:      syncer,
		meta:        meta,
		ddlGate:     make(chan struct{}, 1),
	}
}

func (m *MetaAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if !req.CatalogChange.IsSome() {
		return m.Adjudicator.Commit(ctx, req)
	}
	select {
	case m.ddlGate <- struct{}{}:
	case <-ctx.Done():
		return commitrequest.Answer{}, ctx.Err()
	}
	defer func() { <-m.ddlGate }()

	if err := m.syncPrevVersion(ctx); err != nil {
		return commitrequest.Answer{}, err
	}
	return m.Adjudicator.Commit(ctx, req)
}

func (m *MetaAdjudicator) Alone(ctx context.Context) (queryprocessor.Alone, error) {
	select {
	case m.ddlGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err := m.syncPrevVersion(ctx); err != nil {
		<-m.ddlGate
		return nil, err
	}
	alone, err := m.Adjudicator.Alone(ctx)
	if err != nil {
		<-m.ddlGate
		return nil, err
	}
	return &metaAlone{
		Alone:   alone,
		release: sync.OnceFunc(func() { <-m.ddlGate }),
	}, nil
}

func (m *MetaAdjudicator) syncPrevVersion(ctx context.Context) error {
	if err := m.meta.WaitCatalogApplied(ctx); err != nil {
		return err
	}
	v := m.meta.CatalogVersion()
	if v == 0 {
		return nil
	}
	return m.syncer.SyncAllTo(ctx, v)
}

type metaAlone struct {
	queryprocessor.Alone
	release func()
}

func (a *metaAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	ans, err := a.Alone.Commit(ctx, req)
	a.release()
	return ans, err
}

func (a *metaAlone) End() {
	a.Alone.End()
	a.release()
}
