// Package streamupkeep runs background Stream transitions (scheduled event
// promotion and max_age expiry), catalog drop sync, position retirement,
// segment erasure maintenance, and per-shard transition deadline tracking
// across a node's Data Shards.
//
// Invariants:
//   - Transition and retirement passes advance one operation per executor step
//     and use shardcommit.Committer.CommitOnce so Aborted and BuildAgain finish
//     the work item and yield instead of spinning inline.
//   - Each shard tracks wall-clock deadlines (nextTransition and noted),
//     age-deletion deadlines (nextDelete, gated by DeletableUpTo and WaitFor),
//     and monotonic ack_wait ends (nextMono and notedMono); the effective
//     wall-clock deadline is the earlier of the pass read and the noted value.
//   - waitPass publishes both wait deadlines before re-reading shard deadlines
//     so a concurrent NoteTransition never loses an earlier wake, and returns
//     background.Next{After: ...} so a step back of the wall clock does not
//     delay a running pass. Deadlines passed on W but not yet on D sit in
//     nextDelete and sleep via WaitFor instead of retrying every second.
//   - streamCatalog caches Stream and Queue definitions keyed by catalog version
//     and clears on ResetShard after snapshot install.
//   - diff_pending ({Cursor, NeedsPass}) drives bounded scattered retirement:
//     each step reads diff_pending at View.LSN() with an explicit OCC read/write
//     guard on diffPendingKey so concurrent TRUNCATE/PURGE/DROP CONSUMER
//     commits abort instead of dropping NeedsPass. A per-shard heldCache holds
//     a chunk bitset (<= 512 KiB covering up to 4,194,304 positions, sized to
//     the actual chunk width) and a sealed scanState phase, scanning at most
//     65,536 KV keys per step across separate Views without unbounded memory
//     or long-lived Views. Each chunk scan proceeds strictly in forward
//     state-transition order:
//   - Streams: (1) StreamShardMinPos, StreamShardStats.NextSeq, and
//     StreamSchedByID, (2) StreamBySeq, and (3) ConsumerHeldPos
//     (HeldByDLQ and HeldByOutOfStream scanned in lockstep per consumer
//     and tenant, walking immutable consumer ID and tenant order).
//   - Queues and Schedules: (1) StreamShardMinPos,
//     StreamShardStats.NextSeq, and StreamSchedByID, and (2) HeldByDLQ
//     and ConsumerUnsettled(BandInStream) scanned in lockstep per tenant
//     within the same View (Queues never hold HeldByOutOfStream).
//     Because place and AllocSeq allocate seq and pos strictly monotonically
//     together, that order prevents concurrent promotion (1 -> 2), max_age
//     expiry while in-flight (2 -> 3), dead-lettering (2 -> 3), bidirectional
//     DLQ/out-of-stream hold moves, and continuous Queue DLQ redrive
//     (HeldByDLQ <-> BandInStream) from hiding a live event or starving
//     progress.
//     Scan complexity across K chunks of N live, S scheduled, and H held
//     events over T tenants:
//   - StreamBySeq and BandInStream break early at pos >= chunkEnd. A
//     bounded per-tenant resume map (<= 64 KiB, holding
//     min(nextSeqAtStart, minSchedSeqPastChunkEnd, boundarySeq)) carries
//     resume sequences into the immediately following chunk for Streams
//     and for Queue tenants with HeldCount == 0 at chunk end, keeping
//     those scans O(N + K*T).
//   - When a Queue tenant has HeldCount > 0 at chunk end or when the
//     minSchedSeq map reaches its 64 KiB cap, the next chunk cannot
//     soundly skip past the boundary seq and re-scans from span.Start up
//     to pos >= chunkEnd (O(K*N) worst case).
//   - StreamSchedByID is ordered by event ID rather than pos or seq and
//     scans all S scheduled keys per chunk (O(K*S) worst case).
//   - ConsumerHeldPos is ordered by pos and stops at chunkEnd; a step
//     may re-read a bounded number of HeldByDLQ keys (at most one step
//     budget) when its lockstep partner (HeldByOutOfStream, or
//     BandInStream for Queues) hits its budget at an earlier position.
//     The cache is cleared on !HasLeader(), ResetShard, chunk completion
//     (unless carrying a non-empty bounded resume map into the next
//     contiguous chunk), pass completion, NeedsPass restart, and OCC abort or
//     BuildAgain.
//   - shardRetire calls SyncControlState before scanning each shard, and calls
//     SyncDrops unless the clock fault drop_sync_hold is on, so ControlState
//     changes and dropped Streams, Queues, Consumers, and Schedules propagate
//     with retry even without subsequent writes.
//   - The erase task ("stream rewrite") receives notifications through
//     Task.Wake (via both ScheduleErase and WakeErase) so stamps arriving
//     mid-step re-arm the task instead of being dropped; eraseDirty covers
//     stamps recorded on shards already visited in the current pass, and
//     NeedsCheckpoint triggers a checkpoint before retrying due rewrites.
//   - FirstKey clones bytes read from a View so callers never retain memory
//     owned by the View after it closes.
//   - While DiskFull reports true, streamTransition holds StreamPromote
//     (also finishing only the pass item on mid-flight DISK_FULL) while
//     StreamExpire continues under DiskFullAllowInternal; WakeTransitions
//     wakes the pass when disk space recovers.
package streamupkeep

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/outbox"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// sweepInterval is the longest interval between starts of two transition passes.
	sweepInterval = time.Minute
	// retryInterval is the delay before retrying a failed pass or unchanged work.
	retryInterval = time.Second
	// maxRetiredRanges is the maximum number of deleted position ranges per
	// StreamDelete entry.
	maxRetiredRanges = 1000
	// noTransition is the internal sentinel deadline for a shard with no pending transition.
	noTransition = math.MaxInt64
)

const (
	faultPromotionHold = "promotion_hold"
	faultDropSyncHold  = testport.DropSyncHold
)

func promotionHeld() bool {
	return testport.Enabled && testport.Fault(testport.Clock, faultPromotionHold)
}

func dropSyncHeld() bool {
	return testport.Enabled && testport.Fault(testport.Clock, faultDropSyncHold)
}

func backgroundPausedIgnored() bool {
	return testport.Enabled && testport.Defect(testport.BackgroundPausedIgnored)
}

var errEnough = errors.New("the scan read enough keys")

// Shard exposes the per-shard operations that Runner needs.
//
//exhaustruct:enforce
type Shard struct {
	ID           ids.ShardID
	IsGlobal     bool
	Machine      *statemachine.Machine
	CommittedLSN func() logentry.LSN
	Leading      func() (shardcommit.Leader, error)
	LeaderTime   func() (time.Time, error)
	HasLeader    func() bool
	WaitApplied  func(ctx context.Context) error
}

// Config configures a Runner. Every field is required.
//
//exhaustruct:enforce
type Config struct {
	Clock            clock.Clock
	DeletableUpTo    func() ids.EpochMicros
	WaitFor          func(ids.EpochMicros) time.Duration
	Executor         *background.Executor
	DataShards       []Shard
	StopOnFailure    func(error)
	DiskFull         func() bool
	WakeRoom         func(outbox.Room)
	WakeUpkeep       func()
	WakeEmit         func(ids.ShardID)
	SyncSchedules    func(ctx context.Context) error
	SyncControlState func(ctx context.Context, shardID ids.ShardID) error
	SyncDrops        func(ctx context.Context, shardID ids.ShardID) error
	Checkpoint       func() error
	RunConsumers     func(ctx context.Context, sh Shard, v *statemachine.View, now, deletable ids.EpochMicros, p *Pass) (bool, error)
	RunSchedules     func(ctx context.Context, sh Shard, v *statemachine.View, now ids.EpochMicros, p *Pass) (bool, error)
}

type shardState struct {
	shard          Shard
	nextTransition atomic.Int64
	noted          atomic.Int64
	nextDelete     atomic.Int64
	notedDelete    atomic.Int64
	monoMu         sync.Mutex
	nextMono       opt.Val[clock.Mono]
	notedMono      opt.Val[clock.Mono]
	resetGen       atomic.Uint64
	held           atomic.Pointer[heldCache]
}

func (s *shardState) transitionAt() int64 {
	return min(s.nextTransition.Load(), s.noted.Load())
}

func (s *shardState) deleteAt() ids.EpochMicros {
	return ids.EpochMicros(min(s.nextDelete.Load(), s.notedDelete.Load()))
}

func minOptMono(a, b opt.Val[clock.Mono]) opt.Val[clock.Mono] {
	va, okA := a.Get()
	vb, okB := b.Get()
	switch {
	case !okA:
		return b
	case !okB:
		return a
	case vb.Before(va):
		return b
	default:
		return a
	}
}

func (s *shardState) monoTransitionAt() opt.Val[clock.Mono] {
	s.monoMu.Lock()
	defer s.monoMu.Unlock()
	return minOptMono(s.nextMono, s.notedMono)
}

func (s *shardState) monoDue(now clock.Mono) bool {
	at, ok := s.monoTransitionAt().Get()
	return ok && !now.Before(at)
}

func (s *shardState) noteMono(at clock.Mono) {
	s.monoMu.Lock()
	s.notedMono = minOptMono(s.notedMono, opt.Some(at))
	s.monoMu.Unlock()
}

func (s *shardState) setNextMono(at opt.Val[clock.Mono]) {
	s.monoMu.Lock()
	s.nextMono = at
	s.monoMu.Unlock()
}

func (s *shardState) clearNotedMono() {
	s.monoMu.Lock()
	s.notedMono = opt.None[clock.Mono]()
	s.monoMu.Unlock()
}

func (s *shardState) clearMono() {
	s.monoMu.Lock()
	s.nextMono = opt.None[clock.Mono]()
	s.notedMono = opt.None[clock.Mono]()
	s.monoMu.Unlock()
}

// Runner owns the stream transition and position retirement passes, the cached
// stream/queue catalog list, and per-shard transition deadlines.
type Runner struct {
	clock            clock.Clock
	deletableUpTo    func() ids.EpochMicros
	waitFor          func(ids.EpochMicros) time.Duration
	executor         *background.Executor
	stopOnFailure    func(error)
	diskFull         func() bool
	wakeRoom         func(outbox.Room)
	wakeUpkeep       func()
	wakeEmit         func(ids.ShardID)
	syncSchedules    func(ctx context.Context) error
	syncControlState func(ctx context.Context, shardID ids.ShardID) error
	syncDrops        func(ctx context.Context, shardID ids.ShardID) error
	checkpoint       func() error
	runConsumers     func(ctx context.Context, sh Shard, v *statemachine.View, now, deletable ids.EpochMicros, p *Pass) (bool, error)
	runSchedules     func(ctx context.Context, sh Shard, v *statemachine.View, now ids.EpochMicros, p *Pass) (bool, error)

	shards      []*shardState
	byID        map[ids.ShardID]*shardState
	transitions Pass
	retirement  Pass
	streamDefs  streamCatalog

	erase             atomic.Pointer[background.Task]
	eraseDirty        atomic.Bool
	eraseShard        int
	eraseDue          opt.Val[time.Duration]
	eraseRoomBlocked  bool
	eraseCheckpointed bool
}

// New constructs a Runner without yet registering its background tasks.
func New(cfg Config) *Runner {
	shards := make([]*shardState, len(cfg.DataShards))
	byID := make(map[ids.ShardID]*shardState, len(cfg.DataShards))
	for i, sh := range cfg.DataShards {
		st := &shardState{shard: sh}
		st.nextTransition.Store(noTransition)
		st.noted.Store(noTransition)
		st.nextDelete.Store(noTransition)
		st.notedDelete.Store(noTransition)
		shards[i] = st
		byID[sh.ID] = st
	}
	return &Runner{
		clock:            cfg.Clock,
		deletableUpTo:    cfg.DeletableUpTo,
		waitFor:          cfg.WaitFor,
		executor:         cfg.Executor,
		stopOnFailure:    cfg.StopOnFailure,
		diskFull:         cfg.DiskFull,
		wakeRoom:         cfg.WakeRoom,
		wakeUpkeep:       cfg.WakeUpkeep,
		wakeEmit:         cfg.WakeEmit,
		syncSchedules:    cfg.SyncSchedules,
		syncControlState: cfg.SyncControlState,
		syncDrops:        cfg.SyncDrops,
		checkpoint:       cfg.Checkpoint,
		runConsumers:     cfg.RunConsumers,
		runSchedules:     cfg.RunSchedules,
		shards:           shards,
		byID:             byID,
		transitions:      Pass{name: "stream transitions"},
		retirement:       Pass{name: "position retirement"},
	}
}

// Start registers the transitions, retirement, and stream rewrite tasks and wakes them.
func (r *Runner) Start() {
	r.transitions.register(r.executor, background.Autonomous, r.transitionStep, r.stopOnFailure)
	r.retirement.register(r.executor, background.Maintenance, r.retireStep, r.stopOnFailure)
	t := r.executor.Register(eraseTaskName, background.Maintenance, r.eraseStep, r.stopOnFailure)
	r.erase.Store(t)
	t.Wake()
}

// Close stops all background tasks.
func (r *Runner) Close() error {
	return errors.Join(r.transitions.close(), r.retirement.close(), r.closeErase())
}

// WakeTransitions wakes the stream transitions pass without waiting.
func (r *Runner) WakeTransitions() { r.transitions.wake() }

// WakeRetirement wakes the position retirement pass without waiting.
func (r *Runner) WakeRetirement() { r.retirement.wake() }

// ResetShard clears cached deadlines and stream definitions after a snapshot
// install on shardID.
func (r *Runner) ResetShard(shardID ids.ShardID) {
	if st := r.byID[shardID]; st != nil {
		st.nextTransition.Store(noTransition)
		st.noted.Store(noTransition)
		st.nextDelete.Store(noTransition)
		st.notedDelete.Store(noTransition)
		st.clearMono()
		st.resetGen.Add(1)
		st.held.Store(nil)
	}
	r.streamDefs.reset()
	r.WakeErase()
}

// WakeIfDue wakes the transitions pass if shardID's effective deadline has come.
func (r *Runner) WakeIfDue(shardID ids.ShardID) {
	st := r.byID[shardID]
	if st == nil {
		return
	}
	if st.transitionAt() <= int64(r.clock.WallNow().EpochMicros()) || st.deleteAt() <= r.deletableUpTo() || st.monoDue(r.clock.MonoNow()) {
		r.transitions.wake()
	}
}

// NoteTransition records that a commit on shardID left deadlines due and wakes
// the transitions pass if it is waiting past either deadline.
func (r *Runner) NoteTransition(shardID ids.ShardID, due commitrequest.NextDue) {
	st := r.byID[shardID]
	if st == nil {
		return
	}
	if at, ok := due.Date.Get(); ok {
		for {
			cur := st.noted.Load()
			if int64(at) >= cur || st.noted.CompareAndSwap(cur, int64(at)) {
				break
			}
		}
		r.transitions.wakeBeforeDate(at)
	}
	if at, ok := due.DeleteDate.Get(); ok {
		for {
			cur := st.notedDelete.Load()
			if int64(at) >= cur || st.notedDelete.CompareAndSwap(cur, int64(at)) {
				break
			}
		}
		r.transitions.wakeBeforeDeleteDate(at)
	}
	if at, ok := due.Mono.Get(); ok {
		st.noteMono(at)
		r.transitions.wakeBeforeMono(at)
	}
}

// WakeForCommit wakes the transition pass, retirement pass, or outbox tasks
// when a committed request on shardID leaves background work.
func (r *Runner) WakeForCommit(shardID ids.ShardID, req commitrequest.Request, ans commitrequest.Answer, err error) {
	if err != nil || ans.Kind != commitrequest.Committed {
		return
	}
	if ans.TickLeft || ans.More {
		r.transitions.wake()
	}
	if req.CatalogChange.IsSome() || writesDiffPending(req.Mutations) {
		r.retirement.wake()
	}
	for _, op := range req.StreamOps {
		if room, ok := outbox.RoomOf(shardID, op); ok {
			r.wakeRoom(room)
		}
		switch op.(type) {
		case commitrequest.ConsumerSeek:
			r.transitions.wake()
		case commitrequest.StreamTruncate, commitrequest.StreamPurgeTenant, commitrequest.TenantPurge:
			r.retirement.wake()
			r.wakeUpkeep()
		case commitrequest.OutboxEmit:
			r.wakeEmit(shardID)
		}
	}
}

// FirstKey returns a cloned copy of the first key in span, or None when span
// is empty.
func FirstKey(v *statemachine.View, span keyspace.Span) (opt.Val[[]byte], error) {
	var key []byte
	found := false
	err := v.Scan(span.Start, span.End, func(k, _ []byte) error {
		key, found = bytes.Clone(k), true
		return errEnough
	})
	if err != nil && !errors.Is(err, errEnough) {
		return opt.None[[]byte](), err
	}
	if !found {
		return opt.None[[]byte](), nil
	}
	return opt.Some(key), nil
}

// ShardStats returns the event counts of stream id on the shard of v.
func ShardStats(v *statemachine.View, id ids.ObjectID) (streamkey.StreamShardStats, error) {
	raw, found, err := v.Get(streamkey.StreamShardStatsKey(id))
	if err != nil || !found {
		return streamkey.StreamShardStats{}, err
	}
	return streamkey.DecodeStreamShardStats(raw)
}

type eventObject struct {
	id        catalog.ObjectID
	isQueue   bool
	maxAge    opt.Val[ids.DurationMicros]
	consumers []ids.ObjectID
}

type streamCatalog struct {
	mu         sync.Mutex
	version    logentry.LSN
	read       bool
	defs       []eventObject
	retireDefs []eventObject
}

func (c *streamCatalog) of(v *statemachine.View) ([]eventObject, error) {
	defs, _, err := c.load(v)
	return defs, err
}

func (c *streamCatalog) retireObjects(v *statemachine.View) ([]eventObject, error) {
	_, rdefs, err := c.load(v)
	return rdefs, err
}

func (c *streamCatalog) load(v *statemachine.View) (defs, retireDefs []eventObject, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.read && c.version == v.CatalogVersion() {
		return c.defs, c.retireDefs, nil
	}
	streams, err := catalog.ListObjects[*catalog.Stream](v.Scan, v.Get)
	if err != nil {
		return nil, nil, err
	}
	queues, err := catalog.ListObjects[*catalog.Queue](v.Scan, v.Get)
	if err != nil {
		return nil, nil, err
	}
	schedules, err := catalog.ListObjects[*catalog.Schedule](v.Scan, v.Get)
	if err != nil {
		return nil, nil, err
	}
	defs = make([]eventObject, 0, len(streams)+len(queues))
	for _, d := range streams {
		cids := make([]ids.ObjectID, len(d.Def.Consumers))
		for i, c := range d.Def.Consumers {
			cids[i] = c.ID
		}
		defs = append(defs, eventObject{id: d.Def.ID, maxAge: d.Def.MaxAge, consumers: cids})
	}
	for _, q := range queues {
		defs = append(defs, eventObject{id: q.Def.ID, isQueue: true, consumers: []ids.ObjectID{q.Def.ID}})
	}
	retireDefs = make([]eventObject, len(defs), len(defs)+len(schedules))
	copy(retireDefs, defs)
	for _, s := range schedules {
		retireDefs = append(retireDefs, eventObject{id: s.Def.ID, isQueue: true, consumers: []ids.ObjectID{s.Def.ID}})
	}
	c.version, c.read, c.defs, c.retireDefs = v.CatalogVersion(), true, defs, retireDefs
	return defs, retireDefs, nil
}

func (c *streamCatalog) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.read, c.defs, c.retireDefs = false, nil, nil
}

func writesDiffPending(mutations []logentry.Mutation) bool {
	for _, m := range mutations {
		if put, ok := m.(logentry.TablePut); ok {
			if _, err := streamkey.DecodeStreamDiffPendingKey(put.Key); err == nil {
				return true
			}
		}
	}
	return false
}

type streamTimes struct {
	oldest opt.Val[ids.EpochMicros]
	next   opt.Val[ids.EpochMicros]
	minPos opt.Val[ids.StreamPos]
}

func readStreamTimes(v *statemachine.View, id ids.ObjectID) (streamTimes, error) {
	var st streamTimes
	first, err := FirstKey(v, streamkey.StreamShardAgeSpan(id))
	if err != nil {
		return streamTimes{}, err
	}
	if key, ok := first.Get(); ok {
		_, oldest, _, err := streamkey.DecodeStreamShardAgeKey(key)
		if err != nil {
			return streamTimes{}, err
		}
		st.oldest = opt.Some(oldest)
	}
	first, err = FirstKey(v, streamkey.StreamShardSchedSpan(id))
	if err != nil {
		return streamTimes{}, err
	}
	if key, ok := first.Get(); ok {
		_, next, _, err := streamkey.DecodeStreamShardSchedKey(key)
		if err != nil {
			return streamTimes{}, err
		}
		st.next = opt.Some(next)
	}
	first, err = FirstKey(v, streamkey.StreamShardMinPosSpan(id))
	if err != nil {
		return streamTimes{}, err
	}
	if key, ok := first.Get(); ok {
		_, minPos, _, err := streamkey.DecodeStreamShardMinPosKey(key)
		if err != nil {
			return streamTimes{}, err
		}
		st.minPos = opt.Some(minPos)
	}
	return st, nil
}

func (st streamTimes) nextExpiry(maxAge ids.DurationMicros) (at ids.EpochMicros, ok bool) {
	first, ok := st.oldest.Get()
	if next, hasNext := st.next.Get(); hasNext && (!ok || next < first) {
		first, ok = next, true
	}
	if !ok || first > ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
		return 0, false
	}
	return first.Add(maxAge), true
}

func deadRanges(root stream.StreamRoot, below uint64, limit int) []logentry.StreamPosRange {
	var out []logentry.StreamPosRange
	next := uint64(0)
	for start, end := range root.Deleted.Ranges() {
		if start >= below || len(out) == limit {
			break
		}
		if start > next {
			out = append(out, logentry.StreamPosRange{Start: logentry.StreamPos(next), End: logentry.StreamPos(start)})
		}
		next = end
	}
	if next < below && len(out) < limit {
		out = append(out, logentry.StreamPosRange{Start: logentry.StreamPos(next), End: logentry.StreamPos(below)})
	}
	return out
}

type passTarget struct {
	date       ids.EpochMicros
	deleteDate ids.EpochMicros
	mono       clock.Mono
}

func waitUntilDate(at, now ids.EpochMicros, limit time.Duration) time.Duration {
	if at <= now {
		return 0
	}
	diff := uint64(at) - uint64(now)
	if maxMicros := uint64(limit.Microseconds()); diff >= maxMicros {
		return limit
	}
	return time.Duration(diff) * time.Microsecond
}

func waitUntilMono(at, now clock.Mono, limit time.Duration) time.Duration {
	if !now.Before(at) {
		return 0
	}
	if d := at.Sub(now); d < limit {
		return d
	}
	return limit
}

func (r *Runner) transitionStep(ctx context.Context) (background.Next, error) {
	p := &r.transitions
	if !p.running() && !p.woken() {
		if target := r.nextPass(); target.date > r.clock.WallNow().EpochMicros() &&
			target.deleteDate > r.deletableUpTo() &&
			r.clock.MonoNow().Before(target.mono) {
			return r.waitPass(target), nil
		}
	}
	st := p.at(r.clock, r.shards)
	ran, err := r.shardTransition(ctx, st)
	if err != nil {
		return p.failed(ctx, retryInterval, fmt.Errorf("run the transitions of the streams of shard %q: %w", st.shard.ID, err))
	}
	if ran || p.advance(len(r.shards)) {
		return background.Next{More: true}, nil
	}
	return r.waitPass(r.nextPass()), nil
}

func (r *Runner) nextPass() passTarget {
	target := passTarget{
		date:       noTransition,
		deleteDate: noTransition,
		mono:       r.transitions.after(sweepInterval),
	}
	for _, st := range r.shards {
		target.date = min(target.date, ids.EpochMicros(st.transitionAt()))
		target.deleteDate = min(target.deleteDate, st.deleteAt())
		if at, ok := st.monoTransitionAt().Get(); ok && at.Before(target.mono) {
			target.mono = at
		}
	}
	return target
}

func (r *Runner) waitPass(target passTarget) background.Next {
	for {
		r.transitions.waitUntil(target.date, target.deleteDate, target.mono)
		next := r.nextPass()
		if next.date >= target.date && next.deleteDate >= target.deleteDate && !next.mono.Before(target.mono) {
			nowW := r.clock.WallNow().EpochMicros()
			nowM := r.clock.MonoNow()
			after := min(
				waitUntilDate(target.date, nowW, sweepInterval),
				waitUntilMono(target.mono, nowM, sweepInterval),
			)
			if target.deleteDate != noTransition {
				after = min(after, r.waitFor(target.deleteDate))
			}
			if after <= 0 {
				return background.Next{More: true}
			}
			return background.Next{After: after}
		}
		target = next
	}
}

func (r *Runner) shardTransition(ctx context.Context, st *shardState) (bool, error) {
	st.noted.Store(noTransition)
	st.notedDelete.Store(noTransition)
	st.clearNotedMono()
	sh := st.shard
	if !sh.HasLeader() {
		st.nextTransition.Store(noTransition)
		st.nextDelete.Store(noTransition)
		st.setNextMono(opt.None[clock.Mono]())
		return false, nil
	}
	if sh.IsGlobal {
		if err := r.syncSchedules(ctx); err != nil {
			return false, err
		}
	}
	if err := sh.WaitApplied(ctx); err != nil {
		return false, err
	}
	v, err := sh.Machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server runs no transition of the streams")
	}
	control, err := catalog.Get(v.Get).ControlState()
	if err != nil {
		return false, errors.Join(err, v.Close())
	}
	if control.BackgroundPaused && !backgroundPausedIgnored() {
		st.nextTransition.Store(noTransition)
		st.nextDelete.Store(noTransition)
		st.setNextMono(opt.None[clock.Mono]())
		return false, v.Close()
	}
	lt, err := sh.LeaderTime()
	if err != nil {
		return false, errors.Join(err, v.Close())
	}
	now := ids.EpochMicrosOf(lt)
	deletable := r.deletableUpTo()
	nowM := r.clock.MonoNow()
	defs, err := r.streamDefs.of(v)
	ran := false
	if err == nil {
		ran, err = r.streamTransition(ctx, sh, v, defs, now, deletable)
	}
	if err == nil && !ran {
		ran, err = r.runConsumers(ctx, sh, v, now, deletable, &r.transitions)
	}
	if err == nil && !ran {
		ran, err = r.runSchedules(ctx, sh, v, now, &r.transitions)
	}
	if err == nil && !ran {
		err = setNextTransition(st, v, defs, now, deletable, nowM, r.transitions.pending, r.transitions.pendingDelete, r.transitions.pendingMono, r.transitions.retryMono)
	}
	return ran, errors.Join(err, v.Close())
}

func (r *Runner) streamTransition(ctx context.Context, sh Shard, v *statemachine.View, defs []eventObject, now, deletable ids.EpochMicros) (bool, error) {
	p := &r.transitions
	for _, d := range defs {
		id := d.id
		st, err := readStreamTimes(v, id)
		if err != nil {
			return false, err
		}
		w := Work{Kind: PromoteWork, ID: id}
		if nextAt, ok := st.next.Get(); ok && nextAt <= now && !p.Finished(w) && !promotionHeld() && !r.isDiskFull() {
			return true, r.transition(ctx, sh, v.CatalogVersion(), commitrequest.StreamPromote{Stream: logentry.StreamID(id)}, w, commitrequest.DiskFullRejectClient)
		}
		if maxAge, ok := d.maxAge.Get(); ok {
			if at, ok := st.nextExpiry(maxAge); ok && at <= deletable {
				if w := (Work{Kind: ExpireWork, ID: id}); !p.Finished(w) {
					return true, r.transition(ctx, sh, v.CatalogVersion(), commitrequest.StreamExpire{Stream: logentry.StreamID(id), MaxAgeMicros: maxAge}, w, commitrequest.DiskFullAllowInternal)
				}
			}
		}
	}
	return false, nil
}

// transition commits one StreamPromote or StreamExpire operation on sh as a
// single-shot pass request with policy. On Aborted, BuildAgain, a no-op
// commit, or DISK_FULL on a DiskFullRejectClient request, w is marked finished
// without retrying inline.
func (r *Runner) transition(ctx context.Context, sh Shard, catalogVersion logentry.LSN, op commitrequest.StreamOp, w Work, policy commitrequest.DiskFullPolicy) error {
	finish := func(commitrequest.Answer) error {
		r.transitions.Finish(w)
		return nil
	}
	_, err := shardcommit.Committer{
		Leading: sh.Leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           sh.CommittedLSN(),
				StreamOps:          []commitrequest.StreamOp{op},
				BaseCatalogVersion: ids.CatalogVersion(catalogVersion),
				DiskFullPolicy:     policy,
			}, nil
		},
		Committed: func(_ context.Context, ans commitrequest.Answer) error {
			r.transitions.PendDue(ans.NextDue)
			if ans.LSN != 0 {
				if room, ok := outbox.RoomOf(sh.ID, op); ok {
					r.wakeRoom(room)
				}
				return nil
			}
			r.transitions.Finish(w)
			return nil
		},
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: nil,
	}.CommitOnce(ctx, shardcommit.SingleShot{
		OnAborted:    finish,
		OnBuildAgain: func(_ context.Context, ans commitrequest.Answer) error { return finish(ans) },
	})
	if policy == commitrequest.DiskFullRejectClient {
		if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.DiskFull {
			r.transitions.Finish(w)
			return nil
		}
	}
	return err
}

func (r *Runner) isDiskFull() bool {
	return r.diskFull != nil && r.diskFull()
}

func (r *Runner) retireStep(ctx context.Context) (background.Next, error) {
	p := &r.retirement
	st := p.at(r.clock, r.shards)
	ran, err := r.shardRetire(ctx, st)
	if err != nil {
		return p.failed(ctx, retryInterval, fmt.Errorf("retire the positions of the streams of shard %q: %w", st.shard.ID, err))
	}
	if ran || p.advance(len(r.shards)) {
		return background.Next{More: true}, nil
	}
	if p.retry {
		p.retry = false
		return background.Next{After: retryInterval}, nil
	}
	return background.Next{}, nil
}

func (r *Runner) shardRetire(ctx context.Context, st *shardState) (bool, error) {
	sh := st.shard
	if !sh.HasLeader() {
		st.held.Store(nil)
		return false, nil
	}
	if err := r.syncControlState(ctx, sh.ID); err != nil {
		return false, err
	}
	if !dropSyncHeld() {
		if err := r.syncDrops(ctx, sh.ID); err != nil {
			return false, err
		}
	}
	if err := sh.WaitApplied(ctx); err != nil {
		return false, err
	}
	v, err := sh.Machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server retires no position of the streams")
	}
	ran, err := r.retireFirst(ctx, st, v)
	return ran, errors.Join(err, v.Close())
}

func (r *Runner) retireFirst(ctx context.Context, st *shardState, v *statemachine.View) (bool, error) {
	sh := st.shard
	defs, err := r.streamDefs.retireObjects(v)
	if err != nil {
		return false, err
	}
	for _, d := range defs {
		id := d.id
		w := Work{Kind: RetireWork, ID: id}
		if r.retirement.Finished(w) {
			continue
		}
		dpKey := streamkey.StreamDiffPendingKey(id)
		raw, found, err := v.Get(dpKey)
		if err != nil {
			return false, err
		}
		if found {
			_, err := r.retireScattered(ctx, st, v, d, dpKey, raw, w, scatteredChunkPositions)
			return true, err
		}
		stTimes, err := readStreamTimes(v, id)
		if err != nil {
			return false, err
		}
		root, ok, err := v.StreamRoot(logentry.StreamID(id))
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		below := root.End
		if minPos, ok := stTimes.minPos.Get(); ok {
			below = logentry.StreamPos(minPos)
		}
		if ranges := deadRanges(root, uint64(below), maxRetiredRanges); len(ranges) > 0 {
			return true, r.retire(ctx, sh, v, logentry.StreamDelete{Stream: logentry.StreamID(id), Ranges: ranges, Erase: true}, w)
		}
	}
	st.held.Store(nil)
	return false, nil
}

// retire commits one StreamDelete entry on sh as a single-shot pass request.
// On Aborted or BuildAgain it marks retry for the next scheduled pass and
// finishes w without spinning inline.
func (r *Runner) retire(ctx context.Context, sh Shard, v *statemachine.View, d logentry.StreamDelete, w Work) error {
	retry := func(commitrequest.Answer) error {
		r.retirement.retry = true
		r.retirement.Finish(w)
		return nil
	}
	_, err := shardcommit.Committer{
		Leading: sh.Leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           v.LSN(),
				Writes:             []commitrequest.Range{commitrequest.Point(streamkey.StreamEndKey(d.Stream))},
				Mutations:          []logentry.Mutation{d},
				BaseCatalogVersion: ids.CatalogVersion(v.CatalogVersion()),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			}, nil
		},
		Committed: func(_ context.Context, _ commitrequest.Answer) error {
			if len(d.Ranges) == maxRetiredRanges {
				return nil
			}
			r.retirement.Finish(w)
			return nil
		},
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: nil,
	}.CommitOnce(ctx, shardcommit.SingleShot{
		OnAborted:    retry,
		OnBuildAgain: func(_ context.Context, ans commitrequest.Answer) error { return retry(ans) },
	})
	return err
}

func setNextTransition(st *shardState, v *statemachine.View, defs []eventObject, now, deletable ids.EpochMicros, nowM clock.Mono, pendingDate, pendingDelete ids.EpochMicros, pendingMono opt.Val[clock.Mono], retryMono bool) error {
	next := ids.EpochMicros(noTransition)
	nextDelete := ids.EpochMicros(noTransition)
	for _, d := range defs {
		times, err := readStreamTimes(v, d.id)
		if err != nil {
			return err
		}
		if nextAt, hasNext := times.next.Get(); hasNext {
			next = min(next, nextAt)
		}
		if maxAge, ok := d.maxAge.Get(); ok {
			if at, ok := times.nextExpiry(maxAge); ok {
				nextDelete = min(nextDelete, at)
			}
		}
	}
	if next <= now {
		next = now.Add(ids.DurationMicrosOf(retryInterval))
	}
	st.nextTransition.Store(int64(min(next, pendingDate)))
	mono := pendingMono
	if nextDelete <= deletable {
		nextDelete = noTransition
		retryMono = true
	}
	// Do not fold pendingDelete before the clamp: a deadline returned by
	// ConsumerExpire that passed during the pass stays due immediately on the
	// next pass, matching pendingDate and pendingMono.
	st.nextDelete.Store(int64(min(nextDelete, pendingDelete)))
	// Do not clamp pendingMono up to nowM + retryInterval: a monotonic
	// deadline that passed after ConsumerState read it must stay at its
	// original time so waitPass and WakeIfDue run the next pass immediately.
	if retryMono {
		mono = minOptMono(mono, opt.Some(nowM.Add(retryInterval)))
	}
	st.setNextMono(mono)
	return nil
}
