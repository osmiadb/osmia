package streamupkeep

import (
	"bytes"
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

const (
	// scatteredWindow is the maximum number of stream positions retired per
	// committed diff_pending step.
	scatteredWindow = uint64(1 << 16)
	// scatteredChunkPositions is the maximum width of one cached chunk bitset
	// (4,194,304 positions = 512 KiB).
	scatteredChunkPositions = uint64(1 << 22)
	// scatteredScanBudget is the maximum number of KV keys scanned per
	// Executor step while populating a chunk bitset.
	scatteredScanBudget = 1 << 16
)

type scanPhase uint8

const (
	phaseScheduled scanPhase = iota
	phaseLive
	phaseHeld
	phaseDone
)

// heldCache stores a fixed-cap bitset of held positions in
// [chunkStart, chunkEnd) and resumable scan cursors for one active scattered
// retirement chunk on a shard.
//
// Positions are scanned across separate Views strictly in forward
// state-transition order:
//  1. StreamSchedByID (scheduled events)
//  2. StreamBySeq (Streams) or ConsumerUnsettled(BandInStream) (Queues)
//  3. ConsumerHeldPos (HeldByDLQ and HeldByOutOfStream in lockstep per
//     consumer and tenant, iterating immutable consumer ID and tenant order)
//
// Concurrent promotion (1 -> 2), max_age expiry while in-flight (2 -> 3),
// dead-lettering (2 -> 3), and bidirectional DLQ/out-of-stream hold moves
// cannot hide a live position under this order. For Queues, queueRedriven
// snapshots ConsumerShardMeta.RedrivenCount at the start of phaseLive and
// restarts the chunk scan if it changes before phaseHeld finishes.
type heldCache struct {
	streamID      ids.ObjectID
	isQueue       bool
	resetGen      uint64
	cursor        uint64
	chunkStart    uint64
	chunkEnd      uint64
	bits          []uint64
	phase         scanPhase
	minPosChecked bool
	schedChecked  bool
	tenantNext    opt.Val[[]byte]
	activeTenant  opt.Val[keyspace.Tenant]
	innerResume   opt.Val[[]byte]
	doneConsumer  opt.Val[ids.ObjectID]
	heldResumePos opt.Val[uint64]
	heldSpanWidth uint64
	queueRedriven opt.Val[uint64]
	scannedLast   int
}

func newHeldCache(streamID ids.ObjectID, isQueue bool, resetGen, chunkStart, chunkEnd uint64) *heldCache {
	var bits []uint64
	if chunkEnd > chunkStart {
		chunkLen := chunkEnd - chunkStart
		words := int((chunkLen + 63) / 64)
		bits = make([]uint64, words)
	}
	return &heldCache{
		streamID:   streamID,
		isQueue:    isQueue,
		resetGen:   resetGen,
		cursor:     chunkStart,
		chunkStart: chunkStart,
		chunkEnd:   chunkEnd,
		bits:       bits,
		phase:      phaseScheduled,
	}
}

func (c *heldCache) mark(pos uint64) {
	if pos < c.chunkStart || pos >= c.chunkEnd {
		return
	}
	off := pos - c.chunkStart
	c.bits[off>>6] |= 1 << (off & 63)
}

func (c *heldCache) isHeld(pos uint64) bool {
	if c == nil || pos < c.chunkStart || pos >= c.chunkEnd {
		return false
	}
	off := pos - c.chunkStart
	return (c.bits[off>>6]>>(off&63))&1 != 0
}

func (c *heldCache) retainedBytes() int {
	if c == nil {
		return 0
	}
	return len(c.bits) * 8
}

func (c *heldCache) restartScan() {
	clear(c.bits)
	c.phase = phaseScheduled
	c.minPosChecked = false
	c.schedChecked = false
	c.tenantNext = opt.None[[]byte]()
	c.activeTenant = opt.None[keyspace.Tenant]()
	c.innerResume = opt.None[[]byte]()
	c.doneConsumer = opt.None[ids.ObjectID]()
	c.heldResumePos = opt.None[uint64]()
	c.heldSpanWidth = 0
	c.queueRedriven = opt.None[uint64]()
}

type viewReader struct {
	scan func(lower, upper []byte, fn func(key, value []byte) error) error
	get  func(key []byte) (value []byte, found bool, err error)
}

// retireScattered executes one bounded step of a stream's diff_pending
// scattered retirement pass starting at the persisted Cursor. When populating
// the chunk bitset hits scatteredScanBudget, it stores partial scan state on
// st.held and returns nil so the next Executor step resumes on a fresh View.
func (r *Runner) retireScattered(ctx context.Context, st *shardState, v *statemachine.View, d eventObject, diffPendingKey, raw []byte, w Work) error {
	sh := st.shard
	dp, err := streamkey.DecodeDiffPending(raw)
	if err != nil {
		return err
	}
	root, hasRoot, err := v.StreamRoot(logentry.StreamID(d.id))
	if err != nil {
		return err
	}
	var end uint64
	if hasRoot {
		end = uint64(root.End)
	}
	windowStart := min(uint64(dp.Cursor), end)
	curGen := st.resetGen.Load()
	cache := st.held.Load()
	reuse := cache != nil &&
		cache.streamID == d.id &&
		cache.isQueue == d.isQueue &&
		cache.resetGen == curGen &&
		cache.cursor == windowStart &&
		windowStart >= cache.chunkStart &&
		windowStart < cache.chunkEnd &&
		end >= cache.chunkEnd &&
		(cache.phase != phaseDone || windowStart > 0)
	if !reuse {
		st.held.Store(nil)
		cache = nil
	}

	windowEnd := end
	if windowStart < end {
		if cache == nil {
			chunkEnd := min(end, windowStart+scatteredChunkPositions)
			cache = newHeldCache(d.id, d.isQueue, curGen, windowStart, chunkEnd)
		}
		if cache.phase != phaseDone {
			vr := viewReader{scan: v.Scan, get: v.Get}
			if err := scanHeldStep(vr, cache, d.consumers, scatteredScanBudget); err != nil {
				return err
			}
			if cache.phase != phaseDone {
				r.storeHeldCache(st, cache)
				return nil
			}
		}
		windowEnd = min(end, cache.chunkEnd)
	}
	if windowEnd-windowStart > scatteredWindow {
		windowEnd = windowStart + scatteredWindow
	}

	var ranges []logentry.StreamPosRange
	nextCursor := windowEnd
	hitLimit := false
	if windowStart < windowEnd {
		ranges, nextCursor, hitLimit = unheldRanges(root, windowStart, windowEnd, cache, maxRetiredRanges)
	}

	muts := make([]logentry.Mutation, 0, 2)
	if len(ranges) > 0 {
		muts = append(muts, logentry.StreamDelete{Stream: logentry.StreamID(d.id), Ranges: ranges, Erase: true})
	}
	more := false
	restarted := false
	switch {
	case hitLimit || nextCursor < end:
		more = true
		muts = append(muts, logentry.TablePut{
			Key:   diffPendingKey,
			Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: ids.StreamPos(nextCursor), NeedsPass: dp.NeedsPass}),
		})
	case dp.NeedsPass:
		more = true
		restarted = true
		muts = append(muts, logentry.TablePut{
			Key:   diffPendingKey,
			Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 0, NeedsPass: false}),
		})
	default:
		muts = append(muts, logentry.TableDelete{Key: diffPendingKey})
	}

	retry := func(commitrequest.Answer) error {
		st.held.Store(nil)
		r.retirement.retry = true
		r.retirement.Finish(w)
		return nil
	}
	_, err = shardcommit.Committer{
		Leading: sh.Leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           v.LSN(),
				Reads:              []commitrequest.Range{commitrequest.Point(diffPendingKey)},
				Writes:             []commitrequest.Range{commitrequest.Point(diffPendingKey), commitrequest.Point(streamkey.StreamEndKey(d.id))},
				Mutations:          muts,
				BaseCatalogVersion: ids.CatalogVersion(v.CatalogVersion()),
			}, nil
		},
		Committed: func(_ context.Context, _ commitrequest.Answer) error {
			if more && !restarted && cache != nil && nextCursor > 0 && nextCursor < cache.chunkEnd {
				cache.cursor = nextCursor
				r.storeHeldCache(st, cache)
			} else {
				st.held.Store(nil)
			}
			if !more {
				r.retirement.Finish(w)
			}
			return nil
		},
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: scatteredBeforeCommit(sh.ID),
	}.CommitOnce(ctx, shardcommit.SingleShot{
		OnAborted:    retry,
		OnBuildAgain: func(_ context.Context, ans commitrequest.Answer) error { return retry(ans) },
	})
	return err
}

func (r *Runner) storeHeldCache(st *shardState, cache *heldCache) {
	if st.resetGen.Load() == cache.resetGen {
		st.held.Store(cache)
		return
	}
	st.held.Store(nil)
}

func afterKey(key []byte) []byte {
	return append(bytes.Clone(key), 0x00)
}

func lowerOrStart(resume opt.Val[[]byte], start []byte) []byte {
	if r, ok := resume.Get(); ok {
		return r
	}
	return start
}

func scanFirst(vr viewReader, lower, upper []byte) (key []byte, found bool, err error) {
	err = vr.scan(lower, upper, func(k, _ []byte) error {
		key = bytes.Clone(k)
		found = true
		return errEnough
	})
	if err != nil && !errors.Is(err, errEnough) {
		return nil, false, err
	}
	return key, found, nil
}

// scanHeldStep advances cache's forward-ordered chunk scan by at most budget
// KV keys read. When it finishes all three phases, cache.phase becomes
// phaseDone.
func scanHeldStep(vr viewReader, cache *heldCache, consumers []ids.ObjectID, budget int) error {
	startBudget := budget
	defer func() {
		cache.scannedLast = startBudget - budget
	}()
	for budget > 0 && cache.phase != phaseDone {
		switch cache.phase {
		case phaseScheduled:
			if !cache.minPosChecked {
				span := streamkey.StreamShardMinPosSpan(cache.streamID)
				k, found, err := scanFirst(vr, span.Start, span.End)
				if err != nil {
					return err
				}
				cache.minPosChecked = true
				if found {
					budget--
					_, pos, _, err := streamkey.DecodeStreamShardMinPosKey(k)
					if err != nil {
						return err
					}
					if uint64(pos) >= cache.chunkEnd {
						cache.phase = phaseDone
						return nil
					}
				} else {
					cache.phase = phaseDone
					return nil
				}
				continue
			}
			if !cache.schedChecked {
				span := streamkey.StreamShardSchedSpan(cache.streamID)
				_, found, err := scanFirst(vr, span.Start, span.End)
				if err != nil {
					return err
				}
				cache.schedChecked = true
				if found {
					budget--
				} else {
					cache.phase = phaseLive
				}
				continue
			}
			if err := scanStreamTenantPhase(vr, cache, &budget, true); err != nil {
				return err
			}

		case phaseLive:
			if cache.isQueue {
				if !cache.queueRedriven.IsSome() {
					redriven, err := readRedrivenCount(vr, cache.streamID)
					if err != nil {
						return err
					}
					budget--
					cache.queueRedriven = opt.Some(redriven)
					continue
				}
				if err := scanQueueLivePhase(vr, cache, &budget); err != nil {
					return err
				}
				continue
			}
			if err := scanStreamTenantPhase(vr, cache, &budget, false); err != nil {
				return err
			}

		case phaseHeld:
			hitCap, err := scanConsumerHeldPhase(vr, cache, consumers, &budget)
			if err != nil {
				return err
			}
			if hitCap {
				return nil
			}

		case phaseDone:
			return nil
		}
	}
	return nil
}

func readRedrivenCount(vr viewReader, consumerID ids.ObjectID) (uint64, error) {
	raw, found, err := vr.get(consumerkey.ConsumerShardMetaKey(consumerID))
	if err != nil || !found {
		return 0, err
	}
	meta, err := consumerkey.DecodeConsumerShardMeta(raw)
	if err != nil {
		return 0, err
	}
	return meta.RedrivenCount, nil
}

func scanStreamTenantPhase(vr viewReader, cache *heldCache, budget *int, scheduled bool) error {
	group := streamkey.StreamEventGroupSpan(cache.streamID)
	tn, ok := cache.activeTenant.Get()
	if !ok {
		k, found, err := scanFirst(vr, lowerOrStart(cache.tenantNext, group.Start), group.End)
		if err != nil {
			return err
		}
		if !found {
			cache.tenantNext = opt.None[[]byte]()
			cache.innerResume = opt.None[[]byte]()
			if scheduled {
				cache.phase = phaseLive
			} else {
				cache.phase = phaseHeld
			}
			return nil
		}
		*budget--
		_, tn, _, err = streamkey.DecodeStreamEventPrefix(k)
		if err != nil {
			return err
		}
		cache.activeTenant = opt.Some(tn)
		cache.innerResume = opt.None[[]byte]()
		if *budget <= 0 {
			return nil
		}
	}

	var span keyspace.Span
	var err error
	if scheduled {
		span, err = streamkey.StreamSchedByIDSpan(cache.streamID, tn)
	} else {
		span, err = streamkey.StreamBySeqSpan(cache.streamID, tn)
	}
	if err != nil {
		return err
	}
	var lastKey []byte
	hitCap := false
	err = vr.scan(lowerOrStart(cache.innerResume, span.Start), span.End, func(k, val []byte) error {
		if *budget <= 0 {
			hitCap = true
			return errEnough
		}
		if scheduled {
			sv, err := streamkey.DecodeStreamScheduled(val)
			if err != nil {
				return err
			}
			cache.mark(uint64(sv.Pos))
		} else {
			if _, _, _, err := streamkey.DecodeStreamBySeqKey(k); err != nil {
				return err
			}
			bv, err := streamkey.DecodeStreamBySeqValue(val)
			if err != nil {
				return err
			}
			cache.mark(uint64(bv.Pos))
		}
		*budget--
		lastKey = bytes.Clone(k)
		if *budget == 0 {
			hitCap = true
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return err
	}
	if hitCap {
		if lastKey != nil {
			cache.innerResume = opt.Some(afterKey(lastKey))
		}
		return nil
	}
	tenantSpan, err := streamkey.StreamEventSpan(cache.streamID, tn.Scope())
	if err != nil {
		return err
	}
	cache.activeTenant = opt.None[keyspace.Tenant]()
	cache.innerResume = opt.None[[]byte]()
	cache.tenantNext = opt.Some(tenantSpan.End)
	return nil
}

func nextConsumerTenant(vr viewReader, consumerID ids.ObjectID, resume opt.Val[[]byte], budget *int) (tn keyspace.Tenant, found bool, err error) {
	group := consumerkey.ConsumerStateGroupSpan(consumerID)
	k, ok, err := scanFirst(vr, lowerOrStart(resume, group.Start), group.End)
	if err != nil || !ok {
		return keyspace.Tenant{}, false, err
	}
	*budget--
	_, tn, rest, err := consumerkey.DecodeConsumerStatePrefix(k)
	if err != nil {
		return keyspace.Tenant{}, false, err
	}
	// ConsumerShardTailSpan sits at NoTenant after every tenant state span.
	if !tn.HasTenant() && len(rest) > 0 && rest[0] >= consumerkey.ConsumerTenantEndMark {
		return keyspace.Tenant{}, false, nil
	}
	return tn, true, nil
}

func scanQueueLivePhase(vr viewReader, cache *heldCache, budget *int) error {
	tn, ok := cache.activeTenant.Get()
	if !ok {
		var found bool
		var err error
		tn, found, err = nextConsumerTenant(vr, cache.streamID, cache.tenantNext, budget)
		if err != nil {
			return err
		}
		if !found {
			cache.tenantNext = opt.None[[]byte]()
			cache.innerResume = opt.None[[]byte]()
			cache.phase = phaseHeld
			return nil
		}
		cache.activeTenant = opt.Some(tn)
		cache.innerResume = opt.None[[]byte]()
		if *budget <= 0 {
			return nil
		}
	}

	span, err := consumerkey.ConsumerUnsettledSpan(cache.streamID, tn, consumerkey.BandInStream)
	if err != nil {
		return err
	}
	var lastKey []byte
	hitCap := false
	err = vr.scan(lowerOrStart(cache.innerResume, span.Start), span.End, func(k, val []byte) error {
		if *budget <= 0 {
			hitCap = true
			return errEnough
		}
		u, err := consumerkey.DecodeConsumerUnsettled(val)
		if err != nil {
			return err
		}
		cache.mark(uint64(u.Pos))
		*budget--
		lastKey = bytes.Clone(k)
		if *budget == 0 {
			hitCap = true
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return err
	}
	if hitCap {
		if lastKey != nil {
			cache.innerResume = opt.Some(afterKey(lastKey))
		}
		return nil
	}
	tenantSpan, err := consumerkey.ConsumerTenantStateSpan(cache.streamID, tn)
	if err != nil {
		return err
	}
	cache.activeTenant = opt.None[keyspace.Tenant]()
	cache.innerResume = opt.None[[]byte]()
	cache.tenantNext = opt.Some(tenantSpan.End)
	return nil
}

func scanConsumerHeldPhase(vr viewReader, cache *heldCache, consumers []ids.ObjectID, budget *int) (bool, error) {
	var cid ids.ObjectID
	hasConsumer := false
	done, hasDone := cache.doneConsumer.Get()
	for _, id := range consumers {
		if hasDone && id <= done {
			continue
		}
		cid = id
		hasConsumer = true
		break
	}
	if !hasConsumer {
		if cache.isQueue {
			if *budget <= 0 {
				return true, nil
			}
			redriven, err := readRedrivenCount(vr, cache.streamID)
			if err != nil {
				return false, err
			}
			*budget--
			if before, ok := cache.queueRedriven.Get(); ok && redriven != before {
				cache.restartScan()
				return true, nil
			}
		}
		cache.phase = phaseDone
		return false, nil
	}

	tn, ok := cache.activeTenant.Get()
	if !ok {
		var found bool
		var err error
		tn, found, err = nextConsumerTenant(vr, cid, cache.tenantNext, budget)
		if err != nil {
			return false, err
		}
		if !found {
			cache.doneConsumer = opt.Some(cid)
			cache.tenantNext = opt.None[[]byte]()
			cache.activeTenant = opt.None[keyspace.Tenant]()
			cache.heldResumePos = opt.None[uint64]()
			cache.heldSpanWidth = 0
			return false, nil
		}
		cache.activeTenant = opt.Some(tn)
		cache.heldResumePos = opt.None[uint64]()
		cache.heldSpanWidth = 0
		if *budget <= 0 {
			return true, nil
		}
		// Skip tenants whose stats show zero holds below chunkEnd.
		statsKey, err := consumerkey.ConsumerTenantStatsKey(cid, tn)
		if err != nil {
			return false, err
		}
		raw, statsFound, err := vr.get(statsKey)
		if err != nil {
			return false, err
		}
		*budget--
		if statsFound {
			stats, err := consumerkey.DecodeConsumerTenantStats(raw)
			if err != nil {
				return false, err
			}
			if stats.HeldCount == 0 || uint64(stats.MinHeldPos) >= cache.chunkEnd {
				tenantSpan, err := consumerkey.ConsumerTenantStateSpan(cid, tn)
				if err != nil {
					return false, err
				}
				cache.activeTenant = opt.None[keyspace.Tenant]()
				cache.tenantNext = opt.Some(tenantSpan.End)
				return false, nil
			}
		}
	}

	// Lockstep scanning needs room for at least one key from each holder.
	if *budget < 2 {
		return true, nil
	}
	return scanHeldPairStep(vr, cache, cid, tn, budget)
}

func scanHeldPairStep(vr viewReader, cache *heldCache, cid ids.ObjectID, tn keyspace.Tenant, budget *int) (bool, error) {
	pCur := cache.chunkStart
	if rp, ok := cache.heldResumePos.Get(); ok {
		pCur = rp
	}
	stepEnd := cache.chunkEnd
	if cache.heldSpanWidth > 0 {
		stepEnd = min(cache.chunkEnd, pCur+cache.heldSpanWidth)
	}
	dlqLimit := *budget / 2
	dCount, dEnd, dHit, err := scanOneHolder(vr, cache, cid, tn, consumerkey.HeldByDLQ, pCur, stepEnd, dlqLimit)
	if err != nil {
		return false, err
	}
	*budget -= dCount
	// Bound OutOfStream to dEnd so every position in [pCur, nextCur) is
	// inspected in both holders within this same View snapshot.
	outLimit := *budget
	oCount, oEnd, oHit, err := scanOneHolder(vr, cache, cid, tn, consumerkey.HeldByOutOfStream, pCur, dEnd, outLimit)
	if err != nil {
		return false, err
	}
	*budget -= oCount
	nextCur := oEnd

	if oHit && oEnd < dEnd {
		cache.heldSpanWidth = uint64(scatteredScanBudget / 2)
	} else if cache.heldSpanWidth > 0 && !oHit && !dHit && dCount+oCount < scatteredScanBudget/4 {
		if cache.heldSpanWidth >= cache.chunkEnd-nextCur {
			cache.heldSpanWidth = 0
		} else {
			cache.heldSpanWidth *= 2
		}
	}

	if nextCur >= cache.chunkEnd {
		tenantSpan, err := consumerkey.ConsumerTenantStateSpan(cid, tn)
		if err != nil {
			return false, err
		}
		cache.activeTenant = opt.None[keyspace.Tenant]()
		cache.heldResumePos = opt.None[uint64]()
		cache.heldSpanWidth = 0
		cache.tenantNext = opt.Some(tenantSpan.End)
		return false, nil
	}
	cache.heldResumePos = opt.Some(nextCur)
	return dHit || oHit, nil
}

func scanOneHolder(vr viewReader, cache *heldCache, cid ids.ObjectID, tn keyspace.Tenant, holder consumerkey.ConsumerHolder, pCur, upperPos uint64, limit int) (count int, coveredEnd uint64, hitCap bool, err error) {
	span, err := consumerkey.ConsumerHeldPosSpan(cid, tn, holder)
	if err != nil {
		return 0, 0, false, err
	}
	start, err := consumerkey.ConsumerHeldPosKey(cid, tn, holder, ids.StreamPos(pCur))
	if err != nil {
		return 0, 0, false, err
	}
	upper := span.End
	if upperPos < cache.chunkEnd {
		upper, err = consumerkey.ConsumerHeldPosKey(cid, tn, holder, ids.StreamPos(upperPos))
		if err != nil {
			return 0, 0, false, err
		}
	}
	var lastPos uint64
	err = vr.scan(start, upper, func(k, _ []byte) error {
		_, _, _, pos, err := consumerkey.DecodeConsumerHeldPosKey(k)
		if err != nil {
			return err
		}
		if uint64(pos) >= upperPos {
			return errEnough
		}
		cache.mark(uint64(pos))
		count++
		lastPos = uint64(pos)
		if count == limit {
			hitCap = true
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return 0, 0, false, err
	}
	if hitCap {
		return count, min(upperPos, lastPos+1), true, nil
	}
	return count, upperPos, false, nil
}

// unheldRanges returns up to limit contiguous ranges of positions in
// [cursor, windowEnd) that are neither in root.Deleted nor marked in held.
// When limit would be exceeded by another unheld position before windowEnd,
// hitLimit is true and nextCursor is that position.
func unheldRanges(root stream.StreamRoot, cursor, windowEnd uint64, held *heldCache, limit int) (ranges []logentry.StreamPosRange, nextCursor uint64, hitLimit bool) {
	if cursor >= windowEnd {
		return nil, windowEnd, false
	}
	emitGap := func(lo, hiPos uint64) bool {
		for p := lo; p < hiPos; p++ {
			if held.isHeld(p) {
				continue
			}
			if n := len(ranges); n > 0 && uint64(ranges[n-1].End) == p {
				ranges[n-1].End++
				continue
			}
			if len(ranges) == limit {
				nextCursor = p
				hitLimit = true
				return false
			}
			ranges = append(ranges, logentry.StreamPosRange{Start: logentry.StreamPos(p), End: logentry.StreamPos(p + 1)})
		}
		return true
	}
	cur := cursor
	for start, end := range root.Deleted.Ranges() {
		if end <= cur {
			continue
		}
		if start >= windowEnd {
			break
		}
		if start > cur {
			if !emitGap(cur, start) {
				return ranges, nextCursor, true
			}
		}
		cur = max(cur, min(end, windowEnd))
		if cur >= windowEnd {
			break
		}
	}
	if cur < windowEnd {
		if !emitGap(cur, windowEnd) {
			return ranges, nextCursor, true
		}
	}
	return ranges, windowEnd, false
}
