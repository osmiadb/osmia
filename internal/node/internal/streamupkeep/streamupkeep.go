// Package streamupkeep runs background Stream transitions (scheduled event
// promotion and max_age expiry), position retirement, and per-shard transition
// deadline tracking across a node's Data Shards.
//
// Invariants:
//   - Transition and retirement passes advance one operation per executor step
//     and use shardcommit.Committer.CommitOnce so Aborted and BuildAgain finish
//     the work item and yield instead of spinning inline.
//   - Each shard tracks nextTransition (last pass read) and noted (earliest
//     NextDue reported since the pass last read the shard); the effective
//     deadline is min(nextTransition, noted).
//   - waitPass publishes the wait deadline before re-reading shard deadlines so
//     a concurrent NoteTransition never loses an earlier wake.
//   - streamCatalog caches Stream and Queue definitions keyed by catalog version
//     and clears on ResetShard after snapshot install.
//   - FirstKey and StateReader clone bytes read from a View so callers never
//     retain memory owned by the View after it closes.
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

// SweepInterval is the longest interval between starts of two transition passes.
const SweepInterval = time.Minute

// RetryInterval is the delay before retrying a failed pass or unchanged work.
const RetryInterval = time.Second

// MaxRetiredRanges is the maximum number of deleted position ranges per
// StreamDelete entry.
const MaxRetiredRanges = 1000

// NoTransition is the sentinel deadline for a shard with no pending transition.
const NoTransition = math.MaxInt64

const faultPromotionHold = "promotion_hold"

func promotionHeld() bool {
	return testport.Enabled && testport.Fault(testport.Clock, faultPromotionHold)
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
	Clock         clock.Clock
	Executor      *background.Executor
	DataShards    []Shard
	StopOnFailure func(error)
	WakeRoom      func(outbox.Room)
	WakeUpkeep    func()
	WakeEmit      func(ids.ShardID)
	SyncSchedules func(ctx context.Context) error
	RunConsumers  func(ctx context.Context, sh Shard, v *statemachine.View, now ids.EpochMicros, p *Pass) (bool, error)
	RunSchedules  func(ctx context.Context, sh Shard, v *statemachine.View, now ids.EpochMicros, p *Pass) (bool, error)
}

type shardState struct {
	shard          Shard
	nextTransition atomic.Int64
	noted          atomic.Int64
}

func (s *shardState) transitionAt() int64 {
	return min(s.nextTransition.Load(), s.noted.Load())
}

// Runner owns the stream transition and position retirement passes, the cached
// stream/queue catalog list, and per-shard transition deadlines.
type Runner struct {
	clock         clock.Clock
	executor      *background.Executor
	stopOnFailure func(error)
	wakeRoom      func(outbox.Room)
	wakeUpkeep    func()
	wakeEmit      func(ids.ShardID)
	syncSchedules func(ctx context.Context) error
	runConsumers  func(ctx context.Context, sh Shard, v *statemachine.View, now ids.EpochMicros, p *Pass) (bool, error)
	runSchedules  func(ctx context.Context, sh Shard, v *statemachine.View, now ids.EpochMicros, p *Pass) (bool, error)

	shards      []*shardState
	byID        map[ids.ShardID]*shardState
	transitions Pass
	retirement  Pass
	streamDefs  streamCatalog
}

// New constructs a Runner without yet registering its background tasks.
func New(cfg Config) *Runner {
	shards := make([]*shardState, len(cfg.DataShards))
	byID := make(map[ids.ShardID]*shardState, len(cfg.DataShards))
	for i, sh := range cfg.DataShards {
		st := &shardState{shard: sh}
		st.nextTransition.Store(NoTransition)
		st.noted.Store(NoTransition)
		shards[i] = st
		byID[sh.ID] = st
	}
	return &Runner{
		clock:         cfg.Clock,
		executor:      cfg.Executor,
		stopOnFailure: cfg.StopOnFailure,
		wakeRoom:      cfg.WakeRoom,
		wakeUpkeep:    cfg.WakeUpkeep,
		wakeEmit:      cfg.WakeEmit,
		syncSchedules: cfg.SyncSchedules,
		runConsumers:  cfg.RunConsumers,
		runSchedules:  cfg.RunSchedules,
		shards:        shards,
		byID:          byID,
		transitions:   Pass{name: "stream transitions"},
		retirement:    Pass{name: "position retirement"},
	}
}

// Start registers the transitions and retirement tasks and wakes both.
func (r *Runner) Start() {
	r.transitions.register(r.executor, background.Autonomous, r.transitionStep, r.stopOnFailure)
	r.retirement.register(r.executor, background.Maintenance, r.retireStep, r.stopOnFailure)
}

// Close stops both background tasks.
func (r *Runner) Close() error {
	return errors.Join(r.transitions.close(), r.retirement.close())
}

// TransitionsPass returns the stream transitions pass handle.
func (r *Runner) TransitionsPass() *Pass { return &r.transitions }

// RetirementPass returns the position retirement pass handle.
func (r *Runner) RetirementPass() *Pass { return &r.retirement }

// WakeTransitions wakes the stream transitions pass without waiting.
func (r *Runner) WakeTransitions() { r.transitions.Wake() }

// WakeRetirement wakes the position retirement pass without waiting.
func (r *Runner) WakeRetirement() { r.retirement.Wake() }

// ResetShard clears cached deadlines and stream definitions after a snapshot
// install on shardID.
func (r *Runner) ResetShard(shardID ids.ShardID) {
	if st := r.byID[shardID]; st != nil {
		st.nextTransition.Store(NoTransition)
		st.noted.Store(NoTransition)
	}
	r.streamDefs.reset()
}

// NextTransition returns the last computed transition deadline for shardID, or
// NoTransition if unknown.
func (r *Runner) NextTransition(shardID ids.ShardID) int64 {
	st := r.byID[shardID]
	if st == nil {
		return NoTransition
	}
	return st.nextTransition.Load()
}

// WakeIfDue wakes the transitions pass if shardID's effective deadline has come.
func (r *Runner) WakeIfDue(shardID ids.ShardID) {
	st := r.byID[shardID]
	if st == nil || st.transitionAt() > r.clock.Now().UnixMicro() {
		return
	}
	r.transitions.Wake()
}

// NoteTransition records that a commit on shardID left deadline at and wakes
// the transitions pass if it is waiting past at.
func (r *Runner) NoteTransition(shardID ids.ShardID, at ids.EpochMicros) {
	st := r.byID[shardID]
	if st == nil {
		return
	}
	for {
		cur := st.noted.Load()
		if int64(at) >= cur || st.noted.CompareAndSwap(cur, int64(at)) {
			break
		}
	}
	r.transitions.wakeBefore(at)
}

// WakeForCommit wakes the transition pass, retirement pass, or outbox tasks
// when a committed request on shardID leaves background work.
func (r *Runner) WakeForCommit(shardID ids.ShardID, req commitrequest.Request, ans commitrequest.Answer, err error) {
	if err != nil || ans.Kind != commitrequest.Committed {
		return
	}
	if ans.TickLeft || ans.More {
		r.transitions.Wake()
	}
	for _, op := range req.StreamOps {
		if room, ok := outbox.RoomOf(shardID, op); ok {
			r.wakeRoom(room)
		}
		switch op.(type) {
		case commitrequest.ConsumerSeek:
			r.transitions.Wake()
		case commitrequest.StreamTruncate, commitrequest.StreamPurgeTenant, commitrequest.TenantPurge:
			r.retirement.Wake()
			r.wakeUpkeep()
		case commitrequest.OutboxEmit:
			r.wakeEmit(shardID)
		}
	}
}

// StateReader returns a commitrequest.ReadState backed by views.
func StateReader(views *statemachine.Views) commitrequest.ReadState {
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
			return errEnough
		}
		return nil
	})
	if errors.Is(err, errEnough) {
		err = nil
	}
	return out, err
}

func (r viewRead) Close() error { return r.v.Close() }

// FirstKey returns a cloned copy of the first key and value in span, or
// found=false when span is empty.
func FirstKey(v *statemachine.View, span keyspace.Span) (key, value []byte, found bool, err error) {
	err = v.Scan(span.Start, span.End, func(k, val []byte) error {
		key, value = bytes.Clone(k), bytes.Clone(val)
		return errEnough
	})
	if err != nil && !errors.Is(err, errEnough) {
		return nil, nil, false, err
	}
	return key, value, key != nil, nil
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
	id     catalog.ObjectID
	maxAge opt.Val[ids.DurationMicros]
}

type streamCatalog struct {
	mu      sync.Mutex
	version logentry.LSN
	read    bool
	defs    []eventObject
}

func (c *streamCatalog) of(v *statemachine.View) ([]eventObject, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.read && c.version == v.CatalogVersion() {
		return c.defs, nil
	}
	streams, err := catalog.ListObjects[*catalog.Stream](v.Scan, v.Get)
	if err != nil {
		return nil, err
	}
	queues, err := catalog.ListObjects[*catalog.Queue](v.Scan, v.Get)
	if err != nil {
		return nil, err
	}
	defs := make([]eventObject, 0, len(streams)+len(queues))
	for _, d := range streams {
		defs = append(defs, eventObject{id: d.Def.ID, maxAge: d.Def.MaxAge})
	}
	for _, q := range queues {
		defs = append(defs, eventObject{id: q.Def.ID})
	}
	c.version, c.read, c.defs = v.CatalogVersion(), true, defs
	return defs, nil
}

func (c *streamCatalog) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.read, c.defs = false, nil
}

type streamTimes struct {
	oldest opt.Val[ids.EpochMicros]
	next   opt.Val[ids.EpochMicros]
	minPos opt.Val[ids.StreamPos]
}

func readStreamTimes(v *statemachine.View, id ids.ObjectID) (streamTimes, error) {
	var st streamTimes
	key, _, found, err := FirstKey(v, streamkey.StreamShardAgeSpan(id))
	if err == nil && found {
		var oldest ids.EpochMicros
		_, oldest, _, err = streamkey.DecodeStreamShardAgeKey(key)
		if err == nil {
			st.oldest = opt.Some(oldest)
		}
	}
	if err != nil {
		return streamTimes{}, err
	}
	key, _, found, err = FirstKey(v, streamkey.StreamShardSchedSpan(id))
	if err == nil && found {
		var next ids.EpochMicros
		_, next, _, err = streamkey.DecodeStreamShardSchedKey(key)
		if err == nil {
			st.next = opt.Some(next)
		}
	}
	if err != nil {
		return streamTimes{}, err
	}
	key, _, found, err = FirstKey(v, streamkey.StreamShardMinPosSpan(id))
	if err == nil && found {
		var minPos ids.StreamPos
		_, minPos, _, err = streamkey.DecodeStreamShardMinPosKey(key)
		if err == nil {
			st.minPos = opt.Some(minPos)
		}
	}
	if err != nil {
		return streamTimes{}, err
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

func (r *Runner) transitionStep(ctx context.Context) (background.Next, error) {
	p := &r.transitions
	if !p.running() && !p.woken() {
		if at := r.nextPass(); at.After(r.clock.Now()) {
			return r.waitPass(at), nil
		}
	}
	st := p.at(r.clock, r.shards)
	ran, err := r.shardTransition(ctx, st)
	if err != nil {
		return p.failed(ctx, RetryInterval, fmt.Errorf("run the transitions of the streams of shard %q: %w", st.shard.ID, err))
	}
	if ran || p.advance(len(r.shards)) {
		return background.Next{More: true}, nil
	}
	return r.waitPass(r.nextPass()), nil
}

func (r *Runner) nextPass() time.Time {
	next := r.transitions.after(SweepInterval)
	for _, st := range r.shards {
		if at := st.transitionAt(); at < next.UnixMicro() {
			next = time.UnixMicro(at)
		}
	}
	return next
}

func (r *Runner) waitPass(at time.Time) background.Next {
	for {
		r.transitions.waitUntil(ids.EpochMicrosOf(at))
		next := r.nextPass()
		if !next.Before(at) {
			return background.Next{At: at}
		}
		at = next
	}
}

func (r *Runner) shardTransition(ctx context.Context, st *shardState) (bool, error) {
	st.noted.Store(NoTransition)
	sh := st.shard
	if !sh.HasLeader() {
		st.nextTransition.Store(NoTransition)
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
	lt, err := sh.LeaderTime()
	if err != nil {
		return false, errors.Join(err, v.Close())
	}
	now := ids.EpochMicrosOf(lt)
	defs, err := r.streamDefs.of(v)
	ran := false
	if err == nil {
		ran, err = r.streamTransition(ctx, sh, v, defs, now)
	}
	if err == nil && !ran {
		ran, err = r.runConsumers(ctx, sh, v, now, &r.transitions)
	}
	if err == nil && !ran {
		ran, err = r.runSchedules(ctx, sh, v, now, &r.transitions)
	}
	if err == nil && !ran {
		err = setNextTransition(st, v, defs, now, r.transitions.pending)
	}
	return ran, errors.Join(err, v.Close())
}

func (r *Runner) streamTransition(ctx context.Context, sh Shard, v *statemachine.View, defs []eventObject, now ids.EpochMicros) (bool, error) {
	p := &r.transitions
	for _, d := range defs {
		id := d.id
		st, err := readStreamTimes(v, id)
		if err != nil {
			return false, err
		}
		w := Work{Kind: PromoteWork, ID: id}
		if nextAt, ok := st.next.Get(); ok && nextAt <= now && !p.Finished(w) && !promotionHeld() {
			return true, r.Transition(ctx, sh, sh.Leading, v.CatalogVersion(), commitrequest.StreamPromote{Stream: logentry.StreamID(id)}, w)
		}
		if maxAge, ok := d.maxAge.Get(); ok {
			if at, ok := st.nextExpiry(maxAge); ok && at <= now {
				if w := (Work{Kind: ExpireWork, ID: id}); !p.Finished(w) {
					return true, r.Transition(ctx, sh, sh.Leading, v.CatalogVersion(), commitrequest.StreamExpire{Stream: logentry.StreamID(id), MaxAgeMicros: maxAge}, w)
				}
			}
		}
	}
	return false, nil
}

// Transition commits one StreamPromote or StreamExpire operation on sh as a
// single-shot pass request. On Aborted, BuildAgain, or a no-op commit, w is
// marked finished without retrying inline.
func (r *Runner) Transition(ctx context.Context, sh Shard, leading func() (shardcommit.Leader, error), catalogVersion logentry.LSN, op commitrequest.StreamOp, w Work) error {
	finish := func(commitrequest.Answer) error {
		r.transitions.Finish(w)
		return nil
	}
	_, err := shardcommit.Committer{
		Leading: leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           sh.CommittedLSN(),
				StreamOps:          []commitrequest.StreamOp{op},
				BaseCatalogVersion: ids.CatalogVersion(catalogVersion),
			}, nil
		},
		Committed: func(_ context.Context, ans commitrequest.Answer) error {
			if due, ok := ans.NextDue.Get(); ok {
				r.transitions.Pend(due)
			}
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
	return err
}

func (r *Runner) retireStep(ctx context.Context) (background.Next, error) {
	p := &r.retirement
	st := p.at(r.clock, r.shards)
	ran, err := r.shardRetire(ctx, st.shard)
	if err != nil {
		return p.failed(ctx, RetryInterval, fmt.Errorf("retire the positions of the streams of shard %q: %w", st.shard.ID, err))
	}
	if ran || p.advance(len(r.shards)) {
		return background.Next{More: true}, nil
	}
	if p.retry {
		p.retry = false
		return background.Next{After: RetryInterval}, nil
	}
	return background.Next{}, nil
}

func (r *Runner) shardRetire(ctx context.Context, sh Shard) (bool, error) {
	if !sh.HasLeader() {
		return false, nil
	}
	if err := sh.WaitApplied(ctx); err != nil {
		return false, err
	}
	v, err := sh.Machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server retires no position of the streams")
	}
	ran, err := r.retireFirst(ctx, sh, v)
	return ran, errors.Join(err, v.Close())
}

func (r *Runner) retireFirst(ctx context.Context, sh Shard, v *statemachine.View) (bool, error) {
	defs, err := r.streamDefs.of(v)
	if err != nil {
		return false, err
	}
	for _, d := range defs {
		id := d.id
		w := Work{Kind: RetireWork, ID: id}
		if r.retirement.Finished(w) {
			continue
		}
		st, err := readStreamTimes(v, id)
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
		if minPos, ok := st.minPos.Get(); ok {
			below = logentry.StreamPos(minPos)
		}
		if ranges := deadRanges(root, uint64(below), MaxRetiredRanges); len(ranges) > 0 {
			return true, r.Retire(ctx, sh, sh.Leading, v, logentry.StreamDelete{Stream: logentry.StreamID(id), Ranges: ranges}, w)
		}
	}
	return false, nil
}

// Retire commits one StreamDelete entry on sh as a single-shot pass request.
// On Aborted or BuildAgain it marks retry for the next scheduled pass and
// finishes w without spinning inline.
func (r *Runner) Retire(ctx context.Context, sh Shard, leading func() (shardcommit.Leader, error), v *statemachine.View, d logentry.StreamDelete, w Work) error {
	retry := func(commitrequest.Answer) error {
		r.retirement.retry = true
		r.retirement.Finish(w)
		return nil
	}
	_, err := shardcommit.Committer{
		Leading: leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           v.LSN(),
				Writes:             []commitrequest.Range{commitrequest.Point(streamkey.StreamEndKey(d.Stream))},
				Mutations:          []logentry.Mutation{d},
				BaseCatalogVersion: ids.CatalogVersion(v.CatalogVersion()),
			}, nil
		},
		Committed: func(_ context.Context, _ commitrequest.Answer) error {
			if len(d.Ranges) == MaxRetiredRanges {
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

func setNextTransition(st *shardState, v *statemachine.View, defs []eventObject, now, pending ids.EpochMicros) error {
	next := ids.EpochMicros(NoTransition)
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
				next = min(next, at)
			}
		}
	}
	if next <= now {
		next = now.Add(ids.DurationMicrosOf(RetryInterval))
	}
	st.nextTransition.Store(int64(min(next, pending)))
	return nil
}
