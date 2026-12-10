package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// transitionInterval is the time between two passes of the timer.
const transitionInterval = time.Second

// maxRetiredRanges is the most ranges of positions that one entry of the
// retirement deletes.
const maxRetiredRanges = 1000

// noTransition is the nextTransition of a shard with no event that can
// expire or become visible.
const noTransition = math.MaxInt64

// readRange returns the reader of ranges of the state of views for the
// Adjudicator: it waits until views applied from, takes a View, and reads
// the first keys of the range, at most limit, with the LSN of the View.
func readRange(views *statemachine.Views) commitrequest.ReadRange {
	return func(ctx context.Context, lower, upper []byte, limit int, from logentry.LSN) ([]commitrequest.KeyValue, logentry.LSN, error) {
		select {
		case <-views.Wait(from):
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		}
		v, err := views.View()
		if err != nil {
			return nil, 0, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server reads no state")
		}
		var out []commitrequest.KeyValue
		if limit > 0 {
			err = v.Scan(lower, upper, func(key, value []byte) error {
				out = append(out, commitrequest.KeyValue{Key: bytes.Clone(key), Value: bytes.Clone(value)})
				if len(out) == limit {
					return errEnough
				}
				return nil
			})
			if errors.Is(err, errEnough) {
				err = nil
			}
		}
		at := v.LSN()
		if cerr := v.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return nil, at, err
		}
		return out, at, nil
	}
}

// errEnough stops a scan that read as many keys as it needs.
var errEnough = errors.New("the scan read enough keys")

// streamDef is a Stream of a catalog, with the name of its namespace and its
// name.
type streamDef struct {
	schema, name string
	def          *catalog.Stream
}

// streamCatalog keeps the Streams of the last catalog version that it read,
// so that a pass over the shards decodes the catalog once for each version.
type streamCatalog struct {
	mu      sync.Mutex
	version logentry.LSN
	read    bool
	defs    []streamDef
}

// of returns the Streams of the catalog of the state v.
func (c *streamCatalog) of(v *statemachine.View) ([]streamDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.read && c.version == v.CatalogVersion() {
		return c.defs, nil
	}
	defs, err := listStreams(v)
	if err != nil {
		return nil, err
	}
	c.version, c.read, c.defs = v.CatalogVersion(), true, defs
	return defs, nil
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
	oldest, next                  int64
	minPos                        uint64
}

// readStreamTimes reads the streamTimes of the stream id in the state v: the
// first key of each of its indexes of the tenants.
func readStreamTimes(v *statemachine.View, id uint64) (streamTimes, error) {
	var st streamTimes
	key, _, found, err := firstKey(v, keyspace.StreamShardAgeSpan(id))
	if err == nil && found {
		_, st.oldest, _, err = keyspace.DecodeStreamShardAgeKey(key)
		st.hasOldest = err == nil
	}
	if err != nil {
		return streamTimes{}, err
	}
	key, _, found, err = firstKey(v, keyspace.StreamShardSchedSpan(id))
	if err == nil && found {
		_, st.next, _, err = keyspace.DecodeStreamShardSchedKey(key)
		st.hasNext = err == nil
	}
	if err != nil {
		return streamTimes{}, err
	}
	key, _, found, err = firstKey(v, keyspace.StreamShardMinPosSpan(id))
	if err == nil && found {
		_, st.minPos, _, err = keyspace.DecodeStreamShardMinPosKey(key)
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
func (st streamTimes) nextExpiry(d *catalog.Stream) (at int64, ok bool) {
	if !d.HasMaxAge {
		return 0, false
	}
	first, ok := st.oldest, st.hasOldest
	if st.hasNext && (!ok || st.next < first) {
		first, ok = st.next, true
	}
	if !ok || first > math.MaxInt64-d.MaxAgeMicros {
		return 0, false
	}
	return first + d.MaxAgeMicros, true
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

// startTransitions starts the goroutine of the passes of the timer.
func (n *Node) startTransitions() {
	ctx, stop := context.WithCancel(context.Background())
	n.stopTransitions, n.transitioned = stop, make(chan struct{})
	go func() {
		defer close(n.transitioned)
		for {
			t := clock.NewTimer(n.o.Clock, n.transitionWait())
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C():
			case <-n.transitionWake:
				t.Stop()
			}
			if err := n.transitions(ctx); err != nil && ctx.Err() == nil {
				if _, ok := errors.AsType[*dberr.Error](err); !ok {
					_ = n.o.Stop(context.WithoutCancel(ctx), err)
					return
				}
			}
		}
	}()
}

// transitionWait returns the time until the next pass of the timer: the
// time until the earliest next transition of the Data Shards, and at most
// transitionInterval.
func (n *Node) transitionWait() time.Duration {
	now := n.o.Clock.Now().UnixMicro()
	next := int64(noTransition)
	for _, sh := range n.dataShards {
		next = min(next, sh.nextTransition.Load())
	}
	if next >= now+transitionInterval.Microseconds() {
		return transitionInterval
	}
	return max(time.Millisecond, time.Duration(next-now)*time.Microsecond)
}

// AdvanceTransitions runs the changes of the state over time at once, after
// the clock moved to now: a pass of the transitions of the Streams, which
// makes the scheduled events whose visible_at came visible, deletes the
// events whose max_age passed, and retires the positions that no live event
// holds, and then a round of the TTL expiry of the Append-Only tables. It
// returns after the entries of both were applied.
func (n *Node) AdvanceTransitions(ctx context.Context, now time.Time) error {
	if n.leader == nil {
		return nil
	}
	err := n.transitions(ctx)
	if err == nil {
		err = n.expireRound(ctx)
	}
	if _, ok := errors.AsType[*dberr.Error](err); err != nil && !ok && ctx.Err() == nil {
		return n.o.Stop(context.WithoutCancel(ctx), err)
	}
	return err
}

// wakeTransitions makes the goroutine of the passes run a pass, when the
// time of the next transition of sh has come. It does not wait.
func (n *Node) wakeTransitions(sh *shardUnit) {
	if sh.nextTransition.Load() > n.o.Clock.Now().UnixMicro() {
		return
	}
	select {
	case n.transitionWake <- struct{}{}:
	default:
	}
}

// wakeForWork makes the goroutine of the passes run a pass when req, which
// committed with the answer ans and the error err, leaves work that only the
// pass does and that no time drives: a SEEK leaves the backfill of the
// events after the ones that its entry gives, and TRUNCATE STREAM and PURGE
// TENANT leave positions to retire. It does not wait.
func (n *Node) wakeForWork(req commitrequest.Request, ans commitrequest.Answer, err error) {
	if err != nil || ans.Kind != commitrequest.Committed {
		return
	}
	if slices.ContainsFunc(req.StreamOps, leavesWork) {
		signal(n.transitionWake)
	}
}

// leavesWork reports whether op leaves work for the pass of the
// transitions, as wakeForWork says.
func leavesWork(op commitrequest.StreamOp) bool {
	switch op.(type) {
	case commitrequest.ConsumerSeek, commitrequest.StreamTruncate, commitrequest.StreamPurgeTenant:
		return true
	}
	return false
}

// transitions runs one pass over the Data Shards, one pass at a time.
func (n *Node) transitions(ctx context.Context) error {
	n.transitionMu.Lock()
	defer n.transitionMu.Unlock()
	for _, sh := range n.dataShards {
		if err := n.shardTransitions(ctx, sh); err != nil {
			return fmt.Errorf("run the transitions of the streams of shard %q: %w", sh.id, err)
		}
	}
	return nil
}

// shardTransitions runs the pass on the shard sh, and then sets the time of
// the next transition of sh.
func (n *Node) shardTransitions(ctx context.Context, sh *shardUnit) error {
	if err := waitShardApplied(ctx, sh); err != nil {
		return err
	}
	v, err := sh.machine.Views().View()
	if err != nil {
		return dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server runs no transition of the streams")
	}
	defs, err := n.streamDefs.of(v)
	if err == nil {
		err = n.runTransitions(ctx, sh, v, defs)
	}
	consumerNext := int64(noTransition)
	if err == nil {
		consumerNext, err = n.consumerTransitions(ctx, sh, v)
	}
	err = errors.Join(err, v.Close())
	if err != nil {
		return err
	}
	// The next pass, a request after AdvanceTransitions, and the time of
	// the next transition read the state after the entries of the pass.
	if err := waitShardApplied(ctx, sh); err != nil {
		return err
	}
	return n.setNextTransition(sh, defs, consumerNext)
}

// runTransitions makes the due scheduled events visible, deletes the
// expired events, and retires the dead positions of each stream of defs on
// sh, as the state v shows them. The positions below the lowest position of
// the live events, visible or scheduled, are dead: TRUNCATE STREAM and PURGE
// TENANT left them.
func (n *Node) runTransitions(ctx context.Context, sh *shardUnit, v *statemachine.View, defs []streamDef) error {
	now := sh.adj.LeaderTime().UnixMicro()
	for _, d := range defs {
		id := uint64(d.def.ID)
		st, err := readStreamTimes(v, id)
		if err != nil {
			return err
		}
		if st.hasNext && st.next <= now {
			if err := n.transition(ctx, sh, v.CatalogVersion(), commitrequest.StreamPromote{Stream: logentry.StreamID(id)}); err != nil {
				return err
			}
		}
		if at, ok := st.nextExpiry(d.def); ok && at <= now {
			if err := n.transition(ctx, sh, v.CatalogVersion(), commitrequest.StreamExpire{Stream: logentry.StreamID(id), MaxAgeMicros: d.def.MaxAgeMicros}); err != nil {
				return err
			}
		}
		root, ok, err := v.StreamRoot(logentry.StreamID(id))
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		below := root.End
		if st.hasMinPos {
			below = st.minPos
		}
		if ranges := deadRanges(root, below, maxRetiredRanges); len(ranges) > 0 {
			if err := n.retire(ctx, sh, v, logentry.StreamDelete{Stream: logentry.StreamID(id), Ranges: ranges}); err != nil {
				return err
			}
		}
	}
	return nil
}

// transition commits requests of the operation op on sh until one changes
// no event and writes no entry. op is a StreamPromote or a StreamExpire.
func (n *Node) transition(ctx context.Context, sh *shardUnit, catalogVersion logentry.LSN, op commitrequest.StreamOp) error {
	for {
		ans, err := sh.adj.Commit(ctx, commitrequest.Request{
			Snapshot:  sh.log.CommittedLSN(),
			StreamOps: []commitrequest.StreamOp{op},
			Catalog:   catalogVersion,
		})
		if err != nil {
			return err
		}
		switch ans.Kind {
		case commitrequest.Committed:
			if ans.LSN == 0 {
				return nil
			}
			sh.adj.Release(ans.LSN)
		case commitrequest.BuildAgain:
			// The catalog changed: the next pass reads it again.
			return nil
		case commitrequest.Unknown:
			return ans.Err
		case commitrequest.Aborted:
			return nil
		}
	}
}

// retire commits the StreamDelete d of the dead positions of a stream on sh,
// built from the state v.
func (n *Node) retire(ctx context.Context, sh *shardUnit, v *statemachine.View, d logentry.StreamDelete) error {
	ans, err := sh.adj.Commit(ctx, commitrequest.Request{
		Snapshot:  v.LSN(),
		Writes:    []commitrequest.Range{commitrequest.Point(keyspace.StreamEndKey(uint64(d.Stream)))},
		Mutations: []logentry.Mutation{d},
		Catalog:   v.CatalogVersion(),
	})
	if err != nil {
		return err
	}
	switch ans.Kind {
	case commitrequest.Committed:
		sh.adj.Release(ans.LSN)
	case commitrequest.Unknown:
		return ans.Err
	case commitrequest.Aborted, commitrequest.BuildAgain:
	}
	return nil
}

// setNextTransition sets the time of the next transition of the streams of
// defs on sh, from the state after the pass: the time at which the next
// scheduled event becomes visible, or the next event expires, and the time
// consumerNext of the next change of the Consumers.
func (n *Node) setNextTransition(sh *shardUnit, defs []streamDef, consumerNext int64) error {
	v, err := sh.machine.Views().View()
	if err != nil {
		return dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server runs no transition of the streams")
	}
	next := consumerNext
	for _, d := range defs {
		st, err := readStreamTimes(v, uint64(d.def.ID))
		if err != nil {
			return errors.Join(err, v.Close())
		}
		if st.hasNext {
			next = min(next, st.next)
		}
		if at, ok := st.nextExpiry(d.def); ok {
			next = min(next, at)
		}
	}
	sh.nextTransition.Store(next)
	return v.Close()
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
func shardStats(v *statemachine.View, id uint64) (keyspace.StreamShardStats, error) {
	raw, found, err := v.Get(keyspace.StreamShardStatsKey(id))
	if err != nil || !found {
		return keyspace.StreamShardStats{}, err
	}
	return keyspace.DecodeStreamShardStats(raw)
}

// streamDropMutations returns the mutations that delete the stream id from a
// Data Shard: the keys of its events and of its counts, and its positions in
// the Stream layer.
func streamDropMutations(id catalog.ObjectID) []logentry.Mutation {
	events, meta := keyspace.StreamEventGroupSpan(uint64(id)), keyspace.StreamMetaGroupSpan(uint64(id))
	return []logentry.Mutation{
		logentry.TableDeleteRange{Lower: events.Start, Upper: events.End},
		logentry.TableDeleteRange{Lower: meta.Start, Upper: meta.End},
		logentry.StreamDelete{Stream: logentry.StreamID(id), Drop: true},
	}
}
