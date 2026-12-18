package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// sweepInterval is the longest time on the clock of the node between the
// starts of two passes of the transitions. The deadlines that the commits
// and the reads of the pass give wake the pass at their times, so the pass
// that runs after sweepInterval only catches a deadline that none gave.
const sweepInterval = time.Minute

// retryInterval is the time on the clock of the node after which a pass
// that failed, or whose work did not change the state, runs it again.
const retryInterval = time.Second

// maxRetiredRanges is the most ranges of positions that one entry of the
// retirement deletes.
const maxRetiredRanges = 1000

// noTransition is the nextTransition of a shard with no event that can
// expire or become visible.
const noTransition = math.MaxInt64

// faultPromotionHold is the clock fault of the test-only build that holds
// the pass of the transitions back from the scheduled events: while it is
// on, the pass sends no StreamPromote. A scheduled event whose time came
// then stays scheduled until a request that references its Stream makes it
// visible, as the Adjudicator does before it decides such a request: a
// batch, or a StreamExpire of the Stream that the pass sends. So on a
// Stream without max_age, a batch that comes after the time of the event
// makes it visible, and not the pass, which runs at the start of the leader
// and at the time of the event.
const faultPromotionHold = "promotion_hold"

// promotionHeld reports whether faultPromotionHold is on.
func promotionHeld() bool {
	return testport.Enabled && testport.Fault(testport.Clock, faultPromotionHold)
}

// stateReader returns the reader of the state of views for the Adjudicator:
// it waits until views applied from, and takes a View, which the read reads
// its keys and ranges from.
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

// viewRead is a read of the state of a View, as stateReader opens it.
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

// errEnough stops a scan that read as many keys as it needs.
var errEnough = errors.New("the scan read enough keys")

// streamDef is a Stream of a catalog, with the name of its namespace and its
// name.
type streamDef struct {
	schema, name string
	def          *catalog.Stream
}

// eventObject is a Stream or a Queue, as the passes over the shards run its
// changes over time: its object ID, and its max_age when it has one.
type eventObject struct {
	id           catalog.ObjectID
	hasMaxAge    bool
	maxAgeMicros ids.DurationMicros
}

// streamCatalog keeps the Streams and the Queues of the last catalog version
// that it read, so that a pass over the shards decodes the catalog once for
// each version.
type streamCatalog struct {
	mu      sync.Mutex
	version logentry.LSN
	read    bool
	defs    []eventObject
}

// of returns the Streams and then the Queues of the catalog of the state v.
func (c *streamCatalog) of(v *statemachine.View) ([]eventObject, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.read && c.version == v.CatalogVersion() {
		return c.defs, nil
	}
	streams, err := listStreams(v)
	if err != nil {
		return nil, err
	}
	queues, err := listQueues(v)
	if err != nil {
		return nil, err
	}
	defs := make([]eventObject, 0, len(streams)+len(queues))
	for _, d := range streams {
		defs = append(defs, eventObject{id: d.def.ID, hasMaxAge: d.def.HasMaxAge, maxAgeMicros: ids.DurationMicros(d.def.MaxAgeMicros)})
	}
	for _, q := range queues {
		defs = append(defs, eventObject{id: q.def.ID})
	}
	c.version, c.read, c.defs = v.CatalogVersion(), true, defs
	return defs, nil
}

// reset drops the Streams that c keeps.
func (c *streamCatalog) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.read, c.defs = false, nil
}

// queueDef is a Queue of a catalog, with the name of its namespace and its
// name.
type queueDef struct {
	schema, name string
	def          *catalog.Queue
}

// listQueues returns the Queues of the catalog of v, by namespace and then
// by name.
func listQueues(v *statemachine.View) ([]queueDef, error) {
	names := catalog.Scan(v.Scan)
	get := catalog.Get(v.Get)
	var defs []queueDef
	err := names.Names(catalog.NoNamespace, func(schema string, ns catalog.NameTarget) error {
		if ns.Kind != catalog.KindNamespace {
			return nil
		}
		return names.Names(ns.ID, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindQueue {
				return nil
			}
			d, found, err := get.Descriptor(target.ID)
			if err != nil {
				return err
			}
			q, ok := d.(*catalog.Queue)
			if !found || !ok {
				return fmt.Errorf("the name of the queue %d names no definition of a queue", target.ID)
			}
			defs = append(defs, queueDef{schema: schema, name: name, def: q})
			return nil
		})
	})
	return defs, err
}

// listStreams returns the Streams of the catalog of v, by namespace and then
// by name.
func listStreams(v *statemachine.View) ([]streamDef, error) {
	names := catalog.Scan(v.Scan)
	get := catalog.Get(v.Get)
	var defs []streamDef
	err := names.Names(catalog.NoNamespace, func(schema string, ns catalog.NameTarget) error {
		if ns.Kind != catalog.KindNamespace {
			return nil
		}
		return names.Names(ns.ID, func(name string, target catalog.NameTarget) error {
			if target.Kind != catalog.KindStream {
				return nil
			}
			d, found, err := get.Descriptor(target.ID)
			if err != nil {
				return err
			}
			s, ok := d.(*catalog.Stream)
			if !found || !ok {
				return fmt.Errorf("the name of the stream %d names no definition of a stream", target.ID)
			}
			defs = append(defs, streamDef{schema: schema, name: name, def: s})
			return nil
		})
	})
	return defs, err
}

// firstKey returns the first key of span in the state v, and its value.
// found is false when span has no key.
func firstKey(v *statemachine.View, span keyspace.Span) (key, value []byte, found bool, err error) {
	err = v.Scan(span.Start, span.End, func(k, val []byte) error {
		key, value = bytes.Clone(k), bytes.Clone(val)
		return errEnough
	})
	if err != nil && !errors.Is(err, errEnough) {
		return nil, nil, false, err
	}
	return key, value, key != nil, nil
}

// streamTimes is what a pass of the transitions needs of a stream on a
// shard: the visible_at of its oldest visible event, the visible_at of its
// next scheduled event, and the lowest position of its live events, each
// when the Has field is true.
type streamTimes struct {
	hasOldest, hasNext, hasMinPos bool
	oldest, next                  ids.EpochMicros
	minPos                        uint64
}

// readStreamTimes reads the streamTimes of the stream id in the state v: the
// first key of each of its indexes of the tenants.
func readStreamTimes(v *statemachine.View, id ids.ObjectID) (streamTimes, error) {
	var st streamTimes
	key, _, found, err := firstKey(v, streamkey.StreamShardAgeSpan(id))
	if err == nil && found {
		_, st.oldest, _, err = streamkey.DecodeStreamShardAgeKey(key)
		st.hasOldest = err == nil
	}
	if err != nil {
		return streamTimes{}, err
	}
	key, _, found, err = firstKey(v, streamkey.StreamShardSchedSpan(id))
	if err == nil && found {
		_, st.next, _, err = streamkey.DecodeStreamShardSchedKey(key)
		st.hasNext = err == nil
	}
	if err != nil {
		return streamTimes{}, err
	}
	key, _, found, err = firstKey(v, streamkey.StreamShardMinPosSpan(id))
	if err == nil && found {
		_, st.minPos, _, err = streamkey.DecodeStreamShardMinPosKey(key)
		st.hasMinPos = err == nil
	}
	if err != nil {
		return streamTimes{}, err
	}
	return st, nil
}

// nextExpiry returns the time at which the next event of the stream d
// expires, or becomes visible and can expire, as st shows them. ok is false
// when no event can expire.
func (st streamTimes) nextExpiry(d eventObject) (at ids.EpochMicros, ok bool) {
	if !d.hasMaxAge {
		return 0, false
	}
	first, ok := st.oldest, st.hasOldest
	if st.hasNext && (!ok || st.next < first) {
		first, ok = st.next, true
	}
	if !ok || first > ids.EpochMicros(math.MaxInt64).Sub(d.maxAgeMicros) {
		return 0, false
	}
	return first.Add(d.maxAgeMicros), true
}

// deadRanges returns the ranges of the positions of a stream below below
// that root does not name as deleted, at most limit of them.
func deadRanges(root stream.StreamRoot, below uint64, limit int) []logentry.StreamPosRange {
	var out []logentry.StreamPosRange
	next := uint64(0)
	for start, end := range root.Deleted.Ranges() {
		if start >= below || len(out) == limit {
			break
		}
		if start > next {
			out = append(out, logentry.StreamPosRange{Start: next, End: start})
		}
		next = end
	}
	if next < below && len(out) < limit {
		out = append(out, logentry.StreamPosRange{Start: next, End: below})
	}
	return out
}

// transitionStep is the step of the pass of the transitions over time, as
// the package documentation says. It runs the next transition that is due
// on the Data Shard of the pass, in one request. When the shard has
// none, it sets the time of the next transition of the shard, and the pass
// goes on with the next shard. After the last shard, the task has work at
// the next time of the pass, as nextPass says. A step that a deadline of a
// commit woke before that time, with no wake since the start of the pass,
// starts no pass: the task has work at the new time.
func (n *Node) transitionStep(ctx context.Context) (background.Next, error) {
	p := &n.transitions
	if !p.running() && !p.woken() {
		if at := n.nextPass(); at.After(n.o.Clock.Now()) {
			return n.waitPass(at), nil
		}
	}
	sh := p.at(n)
	ran, err := n.shardTransition(ctx, sh)
	if err != nil {
		return p.failed(ctx, retryInterval, fmt.Errorf("run the transitions of the streams of shard %q: %w", sh.id, err))
	}
	if ran || p.advance(n) {
		return background.Next{More: true}, nil
	}
	return n.waitPass(n.nextPass()), nil
}

// nextPass returns the time on the clock of the node at which the next pass
// of the transitions is due: the earliest next transition of the Data
// Shards, and at most sweepInterval after the start of the last pass.
func (n *Node) nextPass() time.Time {
	next := n.transitions.after(sweepInterval)
	for _, sh := range n.dataShards {
		if at := sh.transitionAt(); at < next.UnixMicro() {
			next = time.UnixMicro(at)
		}
	}
	return next
}

// waitPass returns what a step of the pass of the transitions that waits
// until at returns. It publishes at first, so that a deadline that a
// commit gives after it wakes the task when it comes before at, and then
// reads the times of the shards again, so that the step sees a deadline
// that a commit gave before.
func (n *Node) waitPass(at time.Time) background.Next {
	for {
		n.transitions.waitUntil(ids.EpochMicrosOf(at))
		next := n.nextPass()
		if !next.Before(at) {
			return background.Next{At: at}
		}
		at = next
	}
}

// noteTransition records that a commit on sh left the deadline at, in
// microseconds since the Unix epoch, as the NextDue of its answer. The
// pass of the transitions runs at that time, and the task wakes when it
// waits for a later time. It does not wait.
func (n *Node) noteTransition(sh *shardUnit, at ids.EpochMicros) {
	for {
		cur := sh.noted.Load()
		if int64(at) >= cur || sh.noted.CompareAndSwap(cur, int64(at)) {
			break
		}
	}
	n.transitions.wakeBefore(at)
}

// shardTransition runs the next transition that is due on sh at the leader
// time and that the pass did not finish, and reports true. When sh has
// none, it sets the time of the next transition of sh, and reports false.
// It skips sh, and reports false, while the node does not lead sh: sh then
// has no next transition, so a time that it set while it led sh does not
// make the pass run again and again once that time passed.
func (n *Node) shardTransition(ctx context.Context, sh *shardUnit) (bool, error) {
	// The reads of the step find each deadline that a commit noted before:
	// its entry committed, and the step waits until the shard applied it.
	sh.noted.Store(noTransition)
	if sh.adj.Load() == nil {
		sh.nextTransition.Store(noTransition)
		return false, nil
	}
	if sh == n.global {
		if err := n.syncSchedules(ctx); err != nil {
			return false, err
		}
	}
	if err := waitShardApplied(ctx, sh); err != nil {
		return false, err
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server runs no transition of the streams")
	}
	adj, err := sh.leading()
	if err != nil {
		return false, errors.Join(err, v.Close())
	}
	now := ids.EpochMicrosOf(adj.LeaderTime())
	defs, err := n.streamDefs.of(v)
	ran := false
	if err == nil {
		ran, err = n.streamTransition(ctx, sh, v, defs, now)
	}
	if err == nil && !ran {
		ran, err = n.consumerTransition(ctx, sh, v, now)
	}
	if err == nil && !ran {
		ran, err = n.scheduleTransition(ctx, sh, v, now)
	}
	if err == nil && !ran {
		err = setNextTransition(sh, v, defs, now, n.transitions.pending)
	}
	return ran, errors.Join(err, v.Close())
}

// streamTransition runs the first transition of the streams of defs on sh
// that is due at the leader time now, as the state v shows it, and that the
// pass did not finish: it makes the due scheduled events of a stream
// visible, or deletes its expired events. It reports false when there is
// none.
func (n *Node) streamTransition(ctx context.Context, sh *shardUnit, v *statemachine.View, defs []eventObject, now ids.EpochMicros) (bool, error) {
	p := &n.transitions
	for _, d := range defs {
		id := d.id
		st, err := readStreamTimes(v, id)
		if err != nil {
			return false, err
		}
		if w := (passWork{promoteWork, id}); st.hasNext && st.next <= now && !p.finished(w) && !promotionHeld() {
			return true, n.transition(ctx, sh, v.CatalogVersion(), commitrequest.StreamPromote{Stream: logentry.StreamID(id)}, w)
		}
		if at, ok := st.nextExpiry(d); ok && at <= now {
			if w := (passWork{expireWork, id}); !p.finished(w) {
				return true, n.transition(ctx, sh, v.CatalogVersion(), commitrequest.StreamExpire{Stream: logentry.StreamID(id), MaxAgeMicros: d.maxAgeMicros}, w)
			}
		}
	}
	return false, nil
}

// transition commits one request of the operation op on sh, a StreamPromote
// or a StreamExpire. The deadline that the answer left, the visible_at of
// the next scheduled event or the next expiry, is pending for the pass: a
// read of the pass sees only the first of each, and another request can
// run the work that the read saw first, so that the request changes
// nothing. The pass finishes the work w when the request changes no event
// and writes no entry, or does not commit. An entry of an expiry wakes the
// delivery of the outboxes for the room that it leaves.
func (n *Node) transition(ctx context.Context, sh *shardUnit, catalogVersion logentry.LSN, op commitrequest.StreamOp, w passWork) error {
	adj, err := sh.leading()
	if err != nil {
		return err
	}
	ans, err := adj.Commit(ctx, commitrequest.Request{
		Snapshot:           sh.log.CommittedLSN(),
		StreamOps:          []commitrequest.StreamOp{op},
		BaseCatalogVersion: ids.CatalogVersion(catalogVersion),
	})
	if err != nil {
		return err
	}
	if due, ok := ans.NextDue.Get(); ans.Kind == commitrequest.Committed && ok {
		n.transitions.pend(due)
	}
	switch ans.Kind {
	case commitrequest.Committed:
		if ans.LSN != 0 {
			adj.Release(ans.Ticket)
			if room, ok := outboxRoomOf(sh, op); ok {
				n.outbox.wakeRoom(room)
			}
			return nil
		}
	case commitrequest.Unknown:
		return ans.Err
	case commitrequest.BuildAgain, commitrequest.Aborted:
		// The catalog changed, or the request lost to another: the next
		// pass reads the state again.
	}
	n.transitions.finish(w)
	return nil
}

// retireStep is the step of the pass of the retirement of the positions,
// as the package documentation says. It deletes the dead positions of one
// stream of the Data Shard of the pass, in one entry. When the shard has
// none that the pass did not finish, the pass goes on with the next shard.
// After the last shard, the task has work only when something wakes it, or
// retryInterval later when an entry of the pass did not commit.
func (n *Node) retireStep(ctx context.Context) (background.Next, error) {
	p := &n.retirement
	sh := p.at(n)
	ran, err := n.shardRetire(ctx, sh)
	if err != nil {
		return p.failed(ctx, retryInterval, fmt.Errorf("retire the positions of the streams of shard %q: %w", sh.id, err))
	}
	if ran || p.advance(n) {
		return background.Next{More: true}, nil
	}
	if p.retry {
		p.retry = false
		return background.Next{After: retryInterval}, nil
	}
	return background.Next{}, nil
}

// shardRetire deletes the dead positions of the first stream of sh that has
// dead positions, as the state shows them, and that the pass did not
// finish, and reports true. It reports false when there is none, and while
// the node does not lead sh.
func (n *Node) shardRetire(ctx context.Context, sh *shardUnit) (bool, error) {
	if sh.adj.Load() == nil {
		return false, nil
	}
	if err := waitShardApplied(ctx, sh); err != nil {
		return false, err
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server retires no position of the streams")
	}
	ran, err := n.retireFirst(ctx, sh, v)
	return ran, errors.Join(err, v.Close())
}

// retireFirst deletes the dead positions of the first stream of sh that has
// dead positions in the state v, and that the pass did not finish. The
// positions below the lowest position of the live events, visible or
// scheduled, are dead: TRUNCATE STREAM and PURGE TENANT left them.
func (n *Node) retireFirst(ctx context.Context, sh *shardUnit, v *statemachine.View) (bool, error) {
	defs, err := n.streamDefs.of(v)
	if err != nil {
		return false, err
	}
	for _, d := range defs {
		id := d.id
		w := passWork{retireWork, id}
		if n.retirement.finished(w) {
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
		if st.hasMinPos {
			below = st.minPos
		}
		if ranges := deadRanges(root, below, maxRetiredRanges); len(ranges) > 0 {
			return true, n.retire(ctx, sh, v, logentry.StreamDelete{Stream: logentry.StreamID(id), Ranges: ranges}, w)
		}
	}
	return false, nil
}

// AdvanceTransitions runs the changes of the state over time at once, after
// the clock moved to now: it wakes the passes of the transitions of the
// Streams, which make the scheduled events whose visible_at came visible,
// delete the events whose max_age passed, and retire the positions that no
// live event holds, the steps of the Columnar Store, whose waits are
// times on the clock, and the delivery and the upkeep of the outboxes, whose
// backoffs it ends. Then it waits until the executor of the node is quiet, so it
// returns after the entries of each task that had work were applied.
func (n *Node) AdvanceTransitions(_ context.Context, _ time.Time) error {
	if n.leader == nil {
		return nil
	}
	n.transitions.wake()
	n.retirement.wake()
	n.columnar.task.Wake()
	n.outbox.wakeRetry()
	n.o.Executor.RunUntilQuiet()
	return nil
}

// wakeTransitions wakes the pass of the transitions, when the time of the
// next transition of sh has come. It does not wait.
func (n *Node) wakeTransitions(sh *shardUnit) {
	if sh.transitionAt() > n.o.Clock.Now().UnixMicro() {
		return
	}
	n.transitions.wake()
}

// wakeForWork wakes a pass when req, which committed on sh with the answer
// ans and the error err, leaves work that only the pass does and that no
// time drives: a SEEK leaves the backfill of the events after the ones that
// its entry gives to the pass of the transitions, a tick that left the
// ticks of a Schedule that are not settled leaves room for the firing that
// waits, an answer with more work, such as a move to a DLQ that stopped at
// the most changes of an entry with a limit of the DLQ above, leaves the
// rest to the pass of the transitions, and TRUNCATE STREAM and PURGE TENANT
// leave positions to the pass of the retirement. An EMIT ASYNC INTO leaves
// events to the delivery of the outbox of sh, and an operation that
// outboxRoomOf names can leave room in a target that events of other
// outboxes wait for. It does not wait.
func (n *Node) wakeForWork(sh *shardUnit, req commitrequest.Request, ans commitrequest.Answer, err error) {
	if err != nil || ans.Kind != commitrequest.Committed {
		return
	}
	if ans.TickLeft || ans.More {
		n.transitions.wake()
	}
	for _, op := range req.StreamOps {
		if room, ok := outboxRoomOf(sh, op); ok {
			n.outbox.wakeRoom(room)
		}
		switch op.(type) {
		case commitrequest.ConsumerSeek:
			n.transitions.wake()
		case commitrequest.StreamTruncate, commitrequest.StreamPurgeTenant, commitrequest.TenantPurge:
			n.retirement.wake()
			n.outbox.wakeUpkeep()
		case commitrequest.OutboxEmit:
			n.outbox.wakeEmit(sh)
		}
	}
}

// outboxRoomOf returns the room that the operation op, which an entry of sh
// holds, can leave for the events of EMIT ASYNC INTO: a settlement of an
// event of a Queue and a TRUNCATE or a PURGE TENANT of a Stream or a Queue,
// in the target for the tenant of the operation, and an expiry of the
// events of a Stream, in the Stream for each receiver of sh. ok is false
// for any other operation, such as a settlement of an event of a Stream,
// whose events stay after their Consumers settle them.
func outboxRoomOf(sh *shardUnit, op commitrequest.StreamOp) (room outboxRoom, ok bool) {
	switch op := op.(type) {
	case commitrequest.ConsumerSettle:
		if op.Consumer != op.Stream {
			return outboxRoom{}, false
		}
		return outboxRoom{shard: sh.id, target: op.Stream, tenant: op.Tenant}, true
	case commitrequest.StreamTruncate:
		return outboxRoom{shard: sh.id, target: op.Stream, tenant: op.Tenant}, true
	case commitrequest.StreamPurgeTenant:
		return outboxRoom{shard: sh.id, target: op.Stream, tenant: keyspace.ForTenant(op.TenantTypeID, op.Tenant)}, true
	case commitrequest.StreamExpire:
		return outboxRoom{shard: sh.id, target: op.Stream, anyTenant: true}, true
	}
	return outboxRoom{}, false
}

// retire commits the StreamDelete d of the dead positions of a stream on sh,
// built from the state v. The pass finishes the work w when d deletes every
// dead position of the stream. When the entry does not commit, the pass
// tries again later.
func (n *Node) retire(ctx context.Context, sh *shardUnit, v *statemachine.View, d logentry.StreamDelete, w passWork) error {
	adj, err := sh.leading()
	if err != nil {
		return err
	}
	ans, err := adj.Commit(ctx, commitrequest.Request{
		Snapshot:           v.LSN(),
		Writes:             []commitrequest.Range{commitrequest.Point(streamkey.StreamEndKey(d.Stream))},
		Mutations:          []logentry.Mutation{d},
		BaseCatalogVersion: ids.CatalogVersion(v.CatalogVersion()),
	})
	if err != nil {
		return err
	}
	switch ans.Kind {
	case commitrequest.Committed:
		adj.Release(ans.Ticket)
		if len(d.Ranges) == maxRetiredRanges {
			return nil
		}
	case commitrequest.Unknown:
		return ans.Err
	case commitrequest.Aborted, commitrequest.BuildAgain:
		n.retirement.retry = true
	}
	n.retirement.finish(w)
	return nil
}

// setNextTransition sets the time of the next transition of sh, after the
// pass ran every transition of sh that was due. It is the earliest of
// pending, the earliest deadline of the Consumers that a read of the pass on
// sh found not due yet, and the times of the streams of defs in the state v
// that the step read: the time at which the next scheduled event becomes
// visible, or the next event expires. A time of a stream that is due at the
// leader time now is one that the pass ran, and that did not change the
// state, such as a request that lost to another: it runs again
// retryInterval after now. A pending deadline that passed since its
// read stays: the pass is due again at once, and runs it.
func setNextTransition(sh *shardUnit, v *statemachine.View, defs []eventObject, now, pending ids.EpochMicros) error {
	next := ids.EpochMicros(noTransition)
	for _, d := range defs {
		st, err := readStreamTimes(v, d.id)
		if err != nil {
			return err
		}
		if st.hasNext {
			next = min(next, st.next)
		}
		if at, ok := st.nextExpiry(d); ok {
			next = min(next, at)
		}
	}
	if next <= now {
		next = now.Add(ids.DurationMicrosOf(retryInterval))
	}
	sh.nextTransition.Store(int64(min(next, pending)))
	return nil
}

// expiringViews is the state of a Data Shard that its Query Processor
// reads. A snapshot that it takes after the time of the next transition of
// the shard wakes the pass of the transitions.
type expiringViews struct {
	stateViews
	n  *Node
	sh *shardUnit
}

func (e expiringViews) View() (queryprocessor.View, error) {
	e.n.wakeTransitions(e.sh)
	return e.stateViews.View()
}

// shardStats returns the counts of the events of the stream id on the shard
// of the state v.
func shardStats(v *statemachine.View, id ids.ObjectID) (streamkey.StreamShardStats, error) {
	raw, found, err := v.Get(streamkey.StreamShardStatsKey(id))
	if err != nil || !found {
		return streamkey.StreamShardStats{}, err
	}
	return streamkey.DecodeStreamShardStats(raw)
}

// streamDropMutations returns the mutations that delete the stream id from a
// Data Shard: the keys of its events and of its counts, and its positions in
// the Stream layer.
func streamDropMutations(id catalog.ObjectID) []logentry.Mutation {
	events, meta := streamkey.StreamEventGroupSpan(id), streamkey.StreamMetaGroupSpan(id)
	return []logentry.Mutation{
		logentry.TableDeleteRange{Lower: events.Start, Upper: events.End},
		logentry.TableDeleteRange{Lower: meta.Start, Upper: meta.End},
		logentry.StreamDelete{Stream: logentry.StreamID(id), Drop: true},
	}
}
