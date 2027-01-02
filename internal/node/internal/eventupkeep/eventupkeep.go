// Package eventupkeep runs background EVENT max_age expiry, EventVersion
// catalog catch-up on lagging shards, control-state and drop catalog sync,
// contiguous Stream Store prefix retirement, and bounded chunked-bitset
// scattered retirement across a node's Data Shards.
//
// Invariants:
//   - On every shard where events are appended directly without cross-shard
//     segment renumbering, 0-based Stream Store positions stay in exact
//     1-to-1 lockstep with 1-based sequence numbers (uint64(pos) == uint64(seq) - 1),
//     allowing scattered bitset collection for [windowStart, chunkEnd) to seek
//     EventBySeq directly to ids.StreamSeq(windowStart)+1.
//   - Transition and retirement passes advance one operation per executor step
//     and use shardcommit.Committer.CommitOnce so Aborted and BuildAgain finish
//     the work item and yield instead of spinning inline.
//   - shardTransition calls SyncEvents and SyncControlState before reading
//     catalog descriptors so ALTER EVENT ... SET max_age and pause/resume
//     changes reach idle shards without waiting for subsequent EMITs or reads.
//   - Expiration deadlines sit in nextDelete (gated by DeletableUpTo and
//     WaitFor) so deadlines passed on the wall clock W but not yet on the
//     deletion clock D sleep via WaitFor instead of spinning every second.
//   - All periodic sweep and retry delays use clock.Mono rather than wall time.
//   - EventDiffPending ({Cursor, NeedsPass}) drives bounded scattered
//     retirement with an explicit OCC read/write guard on EventDiffPendingKey
//     and a per-shard heldCache bitset (<= 512 KiB covering up to 4,194,304
//     positions, scanning at most 65,536 KV keys per step and retiring up to
//     65,536 positions per committed step).
//   - FirstKey clones bytes read from a View so callers never retain View-owned
//     memory after Close.
package eventupkeep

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
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// sweepInterval is the longest interval between starts of two transition passes.
	sweepInterval = time.Minute
	// retryInterval is the delay before retrying a failed pass or aborted commit.
	retryInterval = time.Second
	// maxRetiredRanges is the maximum number of deleted position ranges per
	// contiguous prefix retirement StreamDelete entry.
	maxRetiredRanges = 64
	// noTransition is the internal sentinel deadline for a shard with no pending expiry.
	noTransition = math.MaxInt64
)

func dropSyncHeld() bool {
	return testport.Enabled && testport.Fault(testport.Clock, testport.DropSyncHold)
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
	Machine      *statemachine.Machine
	CommittedLSN func() logentry.LSN
	Leading      func() (shardcommit.Leader, error)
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
	SyncEvents       func(ctx context.Context, shardID ids.ShardID) error
	SyncControlState func(ctx context.Context, shardID ids.ShardID) error
	SyncDrops        func(ctx context.Context, shardID ids.ShardID) error
}

type shardState struct {
	shard       Shard
	nextDelete  atomic.Int64
	notedDelete atomic.Int64
	retryMu     sync.Mutex
	nextRetry   opt.Val[clock.Mono]
	resetGen    atomic.Uint64
	held        atomic.Pointer[heldCache]
}

func (s *shardState) deleteAt() ids.EpochMicros {
	return ids.EpochMicros(min(s.nextDelete.Load(), s.notedDelete.Load()))
}

func (s *shardState) retryAt() opt.Val[clock.Mono] {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	return s.nextRetry
}

func (s *shardState) retryDue(now clock.Mono) bool {
	at, ok := s.retryAt().Get()
	return ok && !now.Before(at)
}

func (s *shardState) setNextRetry(at opt.Val[clock.Mono]) {
	s.retryMu.Lock()
	s.nextRetry = at
	s.retryMu.Unlock()
}

// Runner owns the EVENT max_age expiry and position retirement passes, the
// cached EVENT descriptor list, and per-shard expiration deadlines.
type Runner struct {
	clock            clock.Clock
	deletableUpTo    func() ids.EpochMicros
	waitFor          func(ids.EpochMicros) time.Duration
	executor         *background.Executor
	stopOnFailure    func(error)
	syncEvents       func(ctx context.Context, shardID ids.ShardID) error
	syncControlState func(ctx context.Context, shardID ids.ShardID) error
	syncDrops        func(ctx context.Context, shardID ids.ShardID) error

	shards      []*shardState
	byID        map[ids.ShardID]*shardState
	transitions pass
	retirement  pass
	eventDefs   eventCatalog
}

// New constructs a Runner without yet registering its background tasks.
func New(cfg Config) *Runner {
	shards := make([]*shardState, len(cfg.DataShards))
	byID := make(map[ids.ShardID]*shardState, len(cfg.DataShards))
	for i, sh := range cfg.DataShards {
		st := &shardState{shard: sh}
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
		syncEvents:       cfg.SyncEvents,
		syncControlState: cfg.SyncControlState,
		syncDrops:        cfg.SyncDrops,
		shards:           shards,
		byID:             byID,
		transitions:      pass{name: "event expiry"},
		retirement:       pass{name: "event position retirement"},
	}
}

// Start registers the expiry and position retirement tasks and wakes them.
func (r *Runner) Start() {
	r.transitions.register(r.executor, background.Autonomous, r.transitionStep, r.stopOnFailure)
	r.retirement.register(r.executor, background.Maintenance, r.retireStep, r.stopOnFailure)
}

// Close stops both background tasks.
func (r *Runner) Close() error {
	return errors.Join(r.transitions.close(), r.retirement.close())
}

// WakeTransitions wakes the event expiry pass without waiting.
func (r *Runner) WakeTransitions() { r.transitions.wake() }

// WakeRetirement wakes the event position retirement pass without waiting.
func (r *Runner) WakeRetirement() { r.retirement.wake() }

// ResetShard clears cached deadlines, bitsets, and event descriptors after a
// snapshot install on shardID.
func (r *Runner) ResetShard(shardID ids.ShardID) {
	if st := r.byID[shardID]; st != nil {
		st.nextDelete.Store(noTransition)
		st.notedDelete.Store(noTransition)
		st.setNextRetry(opt.None[clock.Mono]())
		st.resetGen.Add(1)
		st.held.Store(nil)
	}
	r.eventDefs.reset()
}

// WakeIfDue wakes the expiry pass if shardID's effective deadline has come.
func (r *Runner) WakeIfDue(shardID ids.ShardID) {
	st := r.byID[shardID]
	if st == nil {
		return
	}
	if st.deleteAt() <= r.deletableUpTo() || st.retryDue(r.clock.MonoNow()) {
		r.transitions.wake()
	}
}

// NoteTransition records an upcoming DeleteDate deadline on shardID and wakes
// the expiry pass if it is waiting past that deadline.
func (r *Runner) NoteTransition(shardID ids.ShardID, due commitrequest.NextDue) {
	st := r.byID[shardID]
	if st == nil {
		return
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
}

// WakeForCommit wakes expiry or retirement passes when a committed request on
// shardID leaves background EVENT work.
func (r *Runner) WakeForCommit(shardID ids.ShardID, req commitrequest.Request, ans commitrequest.Answer, err error) {
	if err != nil || ans.Kind != commitrequest.Committed {
		return
	}
	if req.CatalogChange.IsSome() || writesEventDiffPending(req.Mutations) {
		r.retirement.wake()
	}
	if len(req.DomainOps) == 0 {
		return
	}
	if ans.NextDue.DeleteDate.IsSome() {
		r.NoteTransition(shardID, ans.NextDue)
	}
	for _, op := range req.DomainOps {
		switch op.(type) {
		case commitrequest.EventTruncate, commitrequest.EventPurgeTenant:
			r.retirement.wake()
		case commitrequest.EventExpire:
			if ans.More {
				r.transitions.wake()
			}
		case commitrequest.EventEmit:
		}
	}
}

func writesEventDiffPending(mutations []logentry.Mutation) bool {
	for _, m := range mutations {
		if put, ok := m.(logentry.TablePut); ok {
			if _, err := eventkey.DecodeEventDiffPendingKey(put.Key); err == nil {
				return true
			}
		}
	}
	return false
}

type keyScanner interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
}

// FirstKey returns a cloned copy of the first key in span, or None when span
// is empty.
func FirstKey(s keyScanner, span keyspace.Span) (opt.Val[[]byte], error) {
	var key []byte
	found := false
	err := s.Scan(span.Start, span.End, func(k, _ []byte) error {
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

type eventObject struct {
	id     catalog.ObjectID
	maxAge opt.Val[ids.DurationMicros]
}

type eventCatalog struct {
	mu      sync.Mutex
	version logentry.LSN
	read    bool
	defs    []eventObject
}

func (c *eventCatalog) of(v *statemachine.View) ([]eventObject, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.read && c.version == v.CatalogVersion() {
		return c.defs, nil
	}
	var defs []eventObject
	err := v.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, value []byte) error {
		id, derr := catalog.DecodeDescriptorKey(key)
		if derr != nil {
			return derr
		}
		kind, derr := catalog.PeekDescriptorKind(value)
		if derr != nil {
			return derr
		}
		if kind != catalog.KindEvent {
			return nil
		}
		desc, derr := catalog.DecodeDescriptor(id, value)
		if derr != nil {
			return derr
		}
		ev, ok := desc.(*catalog.Event)
		if !ok {
			return fmt.Errorf("descriptor %d has kind event but decoded to %T", id, desc)
		}
		defs = append(defs, eventObject{id: ev.ID, maxAge: ev.MaxAge})
		return nil
	})
	if err != nil {
		return nil, err
	}
	c.version, c.read, c.defs = v.CatalogVersion(), true, defs
	return defs, nil
}

func (c *eventCatalog) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.read, c.defs = false, nil
}

func nextEventExpiry(v *statemachine.View, id ids.ObjectID, maxAge ids.DurationMicros) (at ids.EpochMicros, ok bool, err error) {
	first, err := FirstKey(v, eventkey.EventShardAgeSpan(id))
	if err != nil {
		return 0, false, err
	}
	key, found := first.Get()
	if !found {
		return 0, false, nil
	}
	_, oldest, _, err := eventkey.DecodeEventShardAgeKey(key)
	if err != nil {
		return 0, false, err
	}
	if oldest > ids.EpochMicros(math.MaxInt64).Sub(maxAge) {
		return 0, false, nil
	}
	return oldest.Add(maxAge), true, nil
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
	deleteDate ids.EpochMicros
	mono       clock.Mono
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

// pass coordinates one shard-by-shard background loop over a Runner's shards.
type pass struct {
	name          string
	task          atomic.Pointer[background.Task]
	wakes         atomic.Uint64
	seen          uint64
	shard         int
	done          map[ids.ObjectID]bool
	retry         bool
	started       clock.Mono
	pendingDelete ids.EpochMicros
	retryMono     bool
	again         bool

	waitMu         sync.Mutex
	waiting        bool
	waitDeleteDate ids.EpochMicros
	waitMono       clock.Mono
}

func (p *pass) register(ex *background.Executor, class background.Class, step background.Step, stop func(error)) {
	p.task.Store(ex.Register(p.name, class, step, stop))
	p.wake()
}

func (p *pass) wake() {
	t := p.task.Load()
	if t == nil {
		return
	}
	p.wakes.Add(1)
	t.Wake()
}

func (p *pass) at(clk clock.Clock, shards []*shardState) *shardState {
	if !p.running() {
		p.waitMu.Lock()
		p.waiting = false
		p.waitDeleteDate = noTransition
		p.waitMono = clock.Mono{}
		p.waitMu.Unlock()
		p.seen = p.wakes.Load()
		p.again = false
		p.begin()
		p.started = clk.MonoNow()
		p.pendingDelete = noTransition
		p.retryMono = false
	}
	return shards[p.shard]
}

func (p *pass) running() bool { return p.shard != 0 || p.done != nil }

func (p *pass) woken() bool { return p.again || p.wakes.Load() != p.seen }

func (p *pass) waitUntil(deleteDate ids.EpochMicros, mono clock.Mono) {
	p.waitMu.Lock()
	p.waiting = true
	p.waitDeleteDate = deleteDate
	p.waitMono = mono
	p.waitMu.Unlock()
}

func (p *pass) wakeBeforeDeleteDate(at ids.EpochMicros) {
	p.waitMu.Lock()
	wake := p.waiting && at < p.waitDeleteDate
	p.waitMu.Unlock()
	if wake {
		if t := p.task.Load(); t != nil {
			t.Wake()
		}
	}
}

func (p *pass) after(interval time.Duration) clock.Mono { return p.started.Add(interval) }

func (p *pass) begin()                        { p.done = map[ids.ObjectID]bool{} }
func (p *pass) finished(id ids.ObjectID) bool { return p.done[id] }
func (p *pass) finish(id ids.ObjectID)        { p.done[id] = true }

func (p *pass) pendDelete(at ids.EpochMicros) { p.pendingDelete = min(p.pendingDelete, at) }

func (p *pass) pendDue(due commitrequest.NextDue) {
	if at, ok := due.DeleteDate.Get(); ok {
		p.pendDelete(at)
	}
}

func (p *pass) advance(total int) bool {
	p.begin()
	p.pendingDelete = noTransition
	p.retryMono = false
	p.shard++
	if p.shard < total {
		return true
	}
	p.end()
	return p.wakes.Load() != p.seen
}

func (p *pass) end() { p.shard, p.done = 0, nil }

func (p *pass) failed(ctx context.Context, retry time.Duration, err error) (background.Next, error) {
	if ctx.Err() != nil {
		return background.Idle(), ctx.Err()
	}
	if _, ok := errors.AsType[*dberr.Error](err); !ok {
		return background.Idle(), err
	}
	p.end()
	p.again = true
	return background.After(retry), nil
}

func (p *pass) close() error {
	t := p.task.Load()
	if t == nil {
		return nil
	}
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", p.name, err)
	}
	return nil
}

func (r *Runner) transitionStep(ctx context.Context) (background.Next, error) {
	p := &r.transitions
	if !p.running() && !p.woken() {
		if target := r.nextPass(); target.deleteDate > r.deletableUpTo() && r.clock.MonoNow().Before(target.mono) {
			return r.waitPass(target), nil
		}
	}
	st := p.at(r.clock, r.shards)
	ran, err := r.shardTransition(ctx, st)
	if err != nil {
		return p.failed(ctx, retryInterval, fmt.Errorf("run the expiry of the events of shard %q: %w", st.shard.ID, err))
	}
	if ran || p.advance(len(r.shards)) {
		return background.Now(), nil
	}
	return r.waitPass(r.nextPass()), nil
}

func (r *Runner) nextPass() passTarget {
	target := passTarget{
		deleteDate: noTransition,
		mono:       r.transitions.after(sweepInterval),
	}
	for _, st := range r.shards {
		target.deleteDate = min(target.deleteDate, st.deleteAt())
		if at, ok := st.retryAt().Get(); ok && at.Before(target.mono) {
			target.mono = at
		}
	}
	return target
}

func (r *Runner) waitPass(target passTarget) background.Next {
	for {
		r.transitions.waitUntil(target.deleteDate, target.mono)
		next := r.nextPass()
		if next.deleteDate >= target.deleteDate && !next.mono.Before(target.mono) {
			after := waitUntilMono(target.mono, r.clock.MonoNow(), sweepInterval)
			if target.deleteDate != noTransition {
				after = min(after, r.waitFor(target.deleteDate))
			}
			if after <= 0 {
				return background.Now()
			}
			return background.After(after)
		}
		target = next
	}
}

func (r *Runner) shardTransition(ctx context.Context, st *shardState) (bool, error) {
	st.notedDelete.Store(noTransition)
	sh := st.shard
	if !sh.HasLeader() {
		st.nextDelete.Store(noTransition)
		st.setNextRetry(opt.None[clock.Mono]())
		return false, nil
	}
	if err := r.syncEvents(ctx, sh.ID); err != nil {
		return false, err
	}
	if err := r.syncControlState(ctx, sh.ID); err != nil {
		return false, err
	}
	if err := sh.WaitApplied(ctx); err != nil {
		return false, err
	}
	v, err := sh.Machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server runs no expiry of the events")
	}
	control, err := catalog.Get(v.Get).ControlState()
	if err != nil {
		return false, errors.Join(err, v.Close())
	}
	if control.BackgroundPaused && !backgroundPausedIgnored() {
		st.nextDelete.Store(noTransition)
		st.setNextRetry(opt.None[clock.Mono]())
		return false, v.Close()
	}
	deletable := r.deletableUpTo()
	nowM := r.clock.MonoNow()
	defs, err := r.eventDefs.of(v)
	ran := false
	if err == nil {
		ran, err = r.eventTransition(ctx, sh, v, defs, deletable)
	}
	if err == nil && !ran {
		err = setNextTransition(st, v, defs, deletable, nowM, r.transitions.pendingDelete, r.transitions.retryMono)
	}
	return ran, errors.Join(err, v.Close())
}

func (r *Runner) eventTransition(ctx context.Context, sh Shard, v *statemachine.View, defs []eventObject, deletable ids.EpochMicros) (bool, error) {
	p := &r.transitions
	for _, d := range defs {
		maxAge, ok := d.maxAge.Get()
		if !ok || p.finished(d.id) {
			continue
		}
		at, dueOK, err := nextEventExpiry(v, d.id, maxAge)
		if err != nil {
			return false, err
		}
		if dueOK && at <= deletable {
			return true, r.expire(ctx, sh, v.CatalogVersion(), d.id, maxAge)
		}
	}
	return false, nil
}

func (r *Runner) expire(ctx context.Context, sh Shard, catalogVersion logentry.LSN, id ids.ObjectID, maxAge ids.DurationMicros) error {
	retry := func(commitrequest.Answer) error {
		r.transitions.retryMono = true
		r.transitions.finish(id)
		return nil
	}
	_, err := shardcommit.Committer{
		Leading: sh.Leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           sh.CommittedLSN(),
				DomainOps:          []commitrequest.DomainOp{commitrequest.EventExpire{Event: id, MaxAgeMicros: maxAge}},
				BaseCatalogVersion: ids.CatalogVersion(catalogVersion),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			}, nil
		},
		Committed: func(_ context.Context, ans commitrequest.Answer) error {
			r.transitions.pendDue(ans.NextDue)
			if ans.LSN == 0 || !ans.More {
				r.transitions.finish(id)
			}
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

func setNextTransition(st *shardState, v *statemachine.View, defs []eventObject, deletable ids.EpochMicros, nowM clock.Mono, pendingDelete ids.EpochMicros, retryMono bool) error {
	nextDelete := ids.EpochMicros(noTransition)
	for _, d := range defs {
		maxAge, ok := d.maxAge.Get()
		if !ok {
			continue
		}
		at, dueOK, err := nextEventExpiry(v, d.id, maxAge)
		if err != nil {
			return err
		}
		if dueOK {
			nextDelete = min(nextDelete, at)
		}
	}
	if nextDelete <= deletable {
		nextDelete = noTransition
		retryMono = true
	}
	st.nextDelete.Store(int64(min(nextDelete, pendingDelete)))
	var retry opt.Val[clock.Mono]
	if retryMono {
		retry = opt.Some(nowM.Add(retryInterval))
	}
	st.setNextRetry(retry)
	return nil
}

func (r *Runner) retireStep(ctx context.Context) (background.Next, error) {
	p := &r.retirement
	st := p.at(r.clock, r.shards)
	ran, err := r.shardRetire(ctx, st)
	if err != nil {
		return p.failed(ctx, retryInterval, fmt.Errorf("retire the positions of the events of shard %q: %w", st.shard.ID, err))
	}
	if ran || p.advance(len(r.shards)) {
		return background.Now(), nil
	}
	if p.retry {
		p.retry = false
		return background.After(retryInterval), nil
	}
	return background.Idle(), nil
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
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server retires no position of the events")
	}
	ran, err := r.retireFirst(ctx, st, v)
	return ran, errors.Join(err, v.Close())
}

func (r *Runner) retireFirst(ctx context.Context, st *shardState, v *statemachine.View) (bool, error) {
	sh := st.shard
	defs, err := r.eventDefs.of(v)
	if err != nil {
		return false, err
	}
	for _, d := range defs {
		id := d.id
		if r.retirement.finished(id) {
			continue
		}
		dpKey := eventkey.EventDiffPendingKey(id)
		raw, found, err := v.Get(dpKey)
		if err != nil {
			return false, err
		}
		if found {
			_, err := r.retireScattered(ctx, st, v, id, dpKey, raw, scatteredChunkPositions)
			return true, err
		}
		root, ok, err := v.StreamRoot(logentry.StreamID(id))
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		below := root.End
		first, err := FirstKey(v, eventkey.EventShardMinPosSpan(id))
		if err != nil {
			return false, err
		}
		if key, has := first.Get(); has {
			_, minPos, _, err := eventkey.DecodeEventShardMinPosKey(key)
			if err != nil {
				return false, err
			}
			below = logentry.StreamPos(minPos)
		}
		if ranges := deadRanges(root, uint64(below), maxRetiredRanges); len(ranges) > 0 {
			return true, r.retire(ctx, sh, v, logentry.StreamDelete{Stream: logentry.StreamID(id), Ranges: ranges, Erase: true}, id)
		}
	}
	st.held.Store(nil)
	return false, nil
}

func (r *Runner) retire(ctx context.Context, sh Shard, v *statemachine.View, d logentry.StreamDelete, id ids.ObjectID) error {
	retry := func(commitrequest.Answer) error {
		r.retirement.retry = true
		r.retirement.finish(id)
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
			r.retirement.finish(id)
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
