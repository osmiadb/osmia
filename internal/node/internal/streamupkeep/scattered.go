package streamupkeep

import (
	"bytes"
	"context"
	"errors"
	"math"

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
	// maxSeqResumeBytes bounds any per-tenant sequence resume or min-scheduled
	// tracking map retained across steps or consecutive chunks.
	maxSeqResumeBytes = 64 << 10
)

// chunkBits stores the bitset of held positions in [start, end).
type chunkBits struct {
	start uint64
	end   uint64
	words []uint64
}

func newChunkBits(start, end uint64) chunkBits {
	var words []uint64
	if end > start {
		words = make([]uint64, int((end-start+63)/64))
	}
	return chunkBits{start: start, end: end, words: words}
}

func (b *chunkBits) mark(pos uint64) {
	if pos < b.start || pos >= b.end {
		return
	}
	off := pos - b.start
	b.words[off>>6] |= 1 << (off & 63)
}

func (b *chunkBits) isHeld(pos uint64) bool {
	if b == nil || pos < b.start || pos >= b.end {
		return false
	}
	off := pos - b.start
	return (b.words[off>>6]>>(off&63))&1 != 0
}

// seqResumeMap stores bounded per-tenant stream sequence bounds keyed by
// canonical encoded tenant bytes. Once inserting a new tenant would exceed
// maxSeqResumeBytes, full becomes true and callers conservatively avoid
// skipping past unrecorded tenants.
type seqResumeMap struct {
	entries map[string]ids.StreamSeq
	bytes   int
	full    bool
}

func (m *seqResumeMap) get(tenantKey string) (ids.StreamSeq, bool) {
	if m == nil {
		return 0, false
	}
	seq, ok := m.entries[tenantKey]
	return seq, ok
}

func (m *seqResumeMap) recordMin(tenantKey string, seq ids.StreamSeq) {
	if seq == 0 {
		return
	}
	if cur, ok := m.entries[tenantKey]; ok {
		if seq < cur {
			m.entries[tenantKey] = seq
		}
		return
	}
	if m.full {
		return
	}
	cost := len(tenantKey) + 8
	if m.bytes+cost > maxSeqResumeBytes {
		m.full = true
		return
	}
	if m.entries == nil {
		m.entries = map[string]ids.StreamSeq{}
	}
	m.entries[tenantKey] = seq
	m.bytes += cost
}

func (m *seqResumeMap) set(tenantKey string, seq ids.StreamSeq) {
	if _, ok := m.entries[tenantKey]; ok {
		m.entries[tenantKey] = seq
		return
	}
	if m.full {
		return
	}
	cost := len(tenantKey) + 8
	if m.bytes+cost > maxSeqResumeBytes {
		m.full = true
		return
	}
	if m.entries == nil {
		m.entries = map[string]ids.StreamSeq{}
	}
	m.entries[tenantKey] = seq
	m.bytes += cost
}

func (m *seqResumeMap) empty() bool {
	return m == nil || len(m.entries) == 0
}

func recordNextResume(dst, minSched *seqResumeMap, tenantKey string, cand ids.StreamSeq) *seqResumeMap {
	if minSched != nil {
		if schedSeq, ok := minSched.get(tenantKey); ok {
			cand = min(cand, schedSeq)
		} else if minSched.full {
			return dst
		}
	}
	if cand <= 1 {
		return dst
	}
	if dst == nil {
		dst = &seqResumeMap{}
	}
	dst.set(tenantKey, cand)
	return dst
}

// scanState is the sealed set of chunk scan phases. Each concrete phase type
// carries only the cursors valid during that phase.
type scanState interface {
	step(v *statemachine.View, streamID ids.ObjectID, bits *chunkBits, consumers []ids.ObjectID, budget *int) (next scanState, yield bool, err error)
	done() (nextResume *seqResumeMap, ok bool)
}

type tenantKeyCursor struct {
	tenant keyspace.Tenant
	resume opt.Val[[]byte]
}

type heldTenantCursor struct {
	tenant    keyspace.Tenant
	resumePos opt.Val[uint64]
	spanWidth uint64
}

type queueTenantCursor struct {
	tenant    keyspace.Tenant
	resumePos uint64
	seqResume ids.StreamSeq
	spanWidth uint64
}

type minPosPhase struct {
	isQueue    bool
	prevResume *seqResumeMap
}

func (p minPosPhase) done() (*seqResumeMap, bool) { return nil, false }

func (p minPosPhase) step(v *statemachine.View, streamID ids.ObjectID, bits *chunkBits, _ []ids.ObjectID, budget *int) (scanState, bool, error) {
	span := streamkey.StreamShardMinPosSpan(streamID)
	k, found, err := scanFirst(v, span.Start, span.End)
	if err != nil {
		return p, false, err
	}
	if !found {
		return donePhase{}, false, nil
	}
	*budget--
	_, pos, _, err := streamkey.DecodeStreamShardMinPosKey(k)
	if err != nil {
		return p, false, err
	}
	if uint64(pos) >= bits.end {
		return donePhase{}, false, nil
	}
	return nextSeqPhase(p), false, nil
}

type nextSeqPhase struct {
	isQueue    bool
	prevResume *seqResumeMap
}

func (p nextSeqPhase) done() (*seqResumeMap, bool) { return nil, false }

func (p nextSeqPhase) step(v *statemachine.View, streamID ids.ObjectID, _ *chunkBits, _ []ids.ObjectID, budget *int) (scanState, bool, error) {
	raw, found, err := v.Get(streamkey.StreamShardStatsKey(streamID))
	if err != nil {
		return p, false, err
	}
	*budget--
	bound := ids.StreamSeq(1)
	if found {
		stats, err := streamkey.DecodeStreamShardStats(raw)
		if err != nil {
			return p, false, err
		}
		if stats.NextSeq > bound {
			bound = stats.NextSeq
		}
	}
	return schedCheckPhase{isQueue: p.isQueue, nextSeqBound: bound, prevResume: p.prevResume}, false, nil
}

type schedCheckPhase struct {
	isQueue      bool
	nextSeqBound ids.StreamSeq
	prevResume   *seqResumeMap
}

func (p schedCheckPhase) done() (*seqResumeMap, bool) { return nil, false }

func (p schedCheckPhase) step(v *statemachine.View, streamID ids.ObjectID, _ *chunkBits, _ []ids.ObjectID, budget *int) (scanState, bool, error) {
	span := streamkey.StreamShardSchedSpan(streamID)
	_, found, err := scanFirst(v, span.Start, span.End)
	if err != nil {
		return p, false, err
	}
	if !found {
		if p.isQueue {
			return queueLockstepPhase{nextSeqBound: p.nextSeqBound, prevResume: p.prevResume}, false, nil
		}
		return streamLivePhase{nextSeqBound: p.nextSeqBound, prevResume: p.prevResume}, false, nil
	}
	*budget--
	return schedScanPhase{
		isQueue:      p.isQueue,
		nextSeqBound: p.nextSeqBound,
		prevResume:   p.prevResume,
	}, false, nil
}

type schedScanPhase struct {
	isQueue      bool
	nextSeqBound ids.StreamSeq
	prevResume   *seqResumeMap
	minSchedSeq  *seqResumeMap
	tenantNext   opt.Val[[]byte]
	active       opt.Val[tenantKeyCursor]
}

func (p schedScanPhase) done() (*seqResumeMap, bool) { return nil, false }

func (p schedScanPhase) step(v *statemachine.View, streamID ids.ObjectID, bits *chunkBits, _ []ids.ObjectID, budget *int) (scanState, bool, error) {
	cur, ok := p.active.Get()
	if !ok {
		tn, found, err := nextStreamTenant(v, streamID, p.tenantNext, budget)
		if err != nil {
			return p, false, err
		}
		if !found {
			if p.isQueue {
				return queueLockstepPhase{
					nextSeqBound: p.nextSeqBound,
					prevResume:   p.prevResume,
					minSchedSeq:  p.minSchedSeq,
				}, false, nil
			}
			return streamLivePhase{
				nextSeqBound: p.nextSeqBound,
				prevResume:   p.prevResume,
				minSchedSeq:  p.minSchedSeq,
			}, false, nil
		}
		cur = tenantKeyCursor{tenant: tn}
		p.active = opt.Some(cur)
		if *budget <= 0 {
			return p, true, nil
		}
	}
	span, err := streamkey.StreamSchedByIDSpan(streamID, cur.tenant)
	if err != nil {
		return p, false, err
	}
	tpart, err := streamkey.EncodeStreamTenantPart(cur.tenant)
	if err != nil {
		return p, false, err
	}
	tnKey := string(tpart)
	var lastKey []byte
	hitCap := false
	err = v.Scan(lowerOrStart(cur.resume, span.Start), span.End, func(k, val []byte) error {
		sv, err := streamkey.DecodeStreamScheduled(val)
		if err != nil {
			return err
		}
		if uint64(sv.Pos) >= bits.end {
			if p.minSchedSeq == nil {
				p.minSchedSeq = &seqResumeMap{}
			}
			p.minSchedSeq.recordMin(tnKey, sv.Seq)
		} else {
			bits.mark(uint64(sv.Pos))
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
		return p, false, err
	}
	if hitCap {
		cur.resume = opt.Some(afterKey(lastKey))
		p.active = opt.Some(cur)
		return p, true, nil
	}
	tenantSpan, err := streamkey.StreamEventSpan(streamID, cur.tenant.Scope())
	if err != nil {
		return p, false, err
	}
	p.active = opt.None[tenantKeyCursor]()
	p.tenantNext = opt.Some(tenantSpan.End)
	return p, false, nil
}

type streamLivePhase struct {
	nextSeqBound ids.StreamSeq
	prevResume   *seqResumeMap
	minSchedSeq  *seqResumeMap
	nextResume   *seqResumeMap
	tenantNext   opt.Val[[]byte]
	active       opt.Val[tenantKeyCursor]
}

func (p streamLivePhase) done() (*seqResumeMap, bool) { return nil, false }

func (p streamLivePhase) step(v *statemachine.View, streamID ids.ObjectID, bits *chunkBits, _ []ids.ObjectID, budget *int) (scanState, bool, error) {
	cur, ok := p.active.Get()
	if !ok {
		tn, found, err := nextStreamTenant(v, streamID, p.tenantNext, budget)
		if err != nil {
			return p, false, err
		}
		if !found {
			return consumerHeldPhase{nextResume: p.nextResume}, false, nil
		}
		cur = tenantKeyCursor{tenant: tn}
		p.active = opt.Some(cur)
		if *budget <= 0 {
			return p, true, nil
		}
	}
	span, err := streamkey.StreamBySeqSpan(streamID, cur.tenant)
	if err != nil {
		return p, false, err
	}
	tpart, err := streamkey.EncodeStreamTenantPart(cur.tenant)
	if err != nil {
		return p, false, err
	}
	tnKey := string(tpart)
	startKey := span.Start
	if r, hasResume := cur.resume.Get(); hasResume {
		startKey = r
	} else if seq, hasPrev := p.prevResume.get(tnKey); hasPrev && seq > 0 {
		startKey, err = streamkey.StreamBySeqKey(streamID, cur.tenant, seq)
		if err != nil {
			return p, false, err
		}
	}
	var lastKey []byte
	hitCap := false
	sawPastEnd := false
	var pastEndSeq ids.StreamSeq
	err = v.Scan(startKey, span.End, func(k, val []byte) error {
		_, _, seq, err := streamkey.DecodeStreamBySeqKey(k)
		if err != nil {
			return err
		}
		bv, err := streamkey.DecodeStreamBySeqValue(val)
		if err != nil {
			return err
		}
		*budget--
		if uint64(bv.Pos) >= bits.end {
			sawPastEnd = true
			pastEndSeq = seq
			return errEnough
		}
		bits.mark(uint64(bv.Pos))
		lastKey = bytes.Clone(k)
		if *budget == 0 {
			hitCap = true
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return p, false, err
	}
	if hitCap && !sawPastEnd {
		cur.resume = opt.Some(afterKey(lastKey))
		p.active = opt.Some(cur)
		return p, true, nil
	}
	cand := p.nextSeqBound
	if sawPastEnd {
		cand = min(cand, pastEndSeq)
	}
	p.nextResume = recordNextResume(p.nextResume, p.minSchedSeq, tnKey, cand)
	tenantSpan, err := streamkey.StreamEventSpan(streamID, cur.tenant.Scope())
	if err != nil {
		return p, false, err
	}
	p.active = opt.None[tenantKeyCursor]()
	p.tenantNext = opt.Some(tenantSpan.End)
	return p, false, nil
}

type consumerHeldPhase struct {
	nextResume   *seqResumeMap
	doneConsumer opt.Val[ids.ObjectID]
	tenantNext   opt.Val[[]byte]
	active       opt.Val[heldTenantCursor]
}

func (p consumerHeldPhase) done() (*seqResumeMap, bool) { return nil, false }

func (p consumerHeldPhase) step(v *statemachine.View, _ ids.ObjectID, bits *chunkBits, consumers []ids.ObjectID, budget *int) (scanState, bool, error) {
	var cid ids.ObjectID
	hasConsumer := false
	doneID, hasDone := p.doneConsumer.Get()
	for _, id := range consumers {
		if hasDone && id <= doneID {
			continue
		}
		cid = id
		hasConsumer = true
		break
	}
	if !hasConsumer {
		return donePhase{nextResume: p.nextResume}, false, nil
	}

	cur, ok := p.active.Get()
	if !ok {
		tn, found, err := nextConsumerTenant(v, cid, p.tenantNext, budget)
		if err != nil {
			return p, false, err
		}
		if !found {
			p.doneConsumer = opt.Some(cid)
			p.tenantNext = opt.None[[]byte]()
			p.active = opt.None[heldTenantCursor]()
			return p, false, nil
		}
		cur = heldTenantCursor{tenant: tn}
		p.active = opt.Some(cur)
	}

	if !cur.resumePos.IsSome() {
		// Stats read + at least one key from each holder require budget >= 3.
		if *budget < 3 {
			return p, true, nil
		}
		statsKey, err := consumerkey.ConsumerTenantStatsKey(cid, cur.tenant)
		if err != nil {
			return p, false, err
		}
		raw, statsFound, err := v.Get(statsKey)
		if err != nil {
			return p, false, err
		}
		*budget--
		if statsFound {
			stats, err := consumerkey.DecodeConsumerTenantStats(raw)
			if err != nil {
				return p, false, err
			}
			if stats.HeldCount == 0 || uint64(stats.MinHeldPos) >= bits.end {
				tenantSpan, err := consumerkey.ConsumerTenantStateSpan(cid, cur.tenant)
				if err != nil {
					return p, false, err
				}
				p.active = opt.None[heldTenantCursor]()
				p.tenantNext = opt.Some(tenantSpan.End)
				return p, false, nil
			}
		}
	} else if *budget < 2 {
		return p, true, nil
	}

	nextCur, yield, finished, err := scanHeldPairStep(v, bits, cid, cur, budget)
	if err != nil {
		return p, false, err
	}
	if finished {
		tenantSpan, err := consumerkey.ConsumerTenantStateSpan(cid, cur.tenant)
		if err != nil {
			return p, false, err
		}
		p.active = opt.None[heldTenantCursor]()
		p.tenantNext = opt.Some(tenantSpan.End)
		return p, false, nil
	}
	p.active = opt.Some(nextCur)
	return p, yield, nil
}

type queueLockstepPhase struct {
	nextSeqBound ids.StreamSeq
	prevResume   *seqResumeMap
	minSchedSeq  *seqResumeMap
	nextResume   *seqResumeMap
	tenantNext   opt.Val[[]byte]
	active       opt.Val[queueTenantCursor]
}

func (p queueLockstepPhase) done() (*seqResumeMap, bool) { return nil, false }

func (p queueLockstepPhase) step(v *statemachine.View, streamID ids.ObjectID, bits *chunkBits, _ []ids.ObjectID, budget *int) (scanState, bool, error) {
	cur, ok := p.active.Get()
	if !ok {
		tn, found, err := nextConsumerTenant(v, streamID, p.tenantNext, budget)
		if err != nil {
			return p, false, err
		}
		if !found {
			return donePhase{nextResume: p.nextResume}, false, nil
		}
		tpart, err := streamkey.EncodeStreamTenantPart(tn)
		if err != nil {
			return p, false, err
		}
		var startSeq ids.StreamSeq
		if seq, hasPrev := p.prevResume.get(string(tpart)); hasPrev {
			startSeq = seq
		}
		cur = queueTenantCursor{
			tenant:    tn,
			resumePos: bits.start,
			seqResume: startSeq,
		}
		p.active = opt.Some(cur)
	}
	// Stats read + HeldByDLQ + BandInStream need room for at least 3 keys.
	if *budget < 3 {
		return p, true, nil
	}
	nextCur, yield, finished, heldCount, sawPast, pastSeq, err := scanQueueTenantStep(v, bits, streamID, cur, budget)
	if err != nil {
		return p, false, err
	}
	if finished {
		if heldCount == 0 {
			tpart, err := streamkey.EncodeStreamTenantPart(cur.tenant)
			if err != nil {
				return p, false, err
			}
			cand := p.nextSeqBound
			if sawPast {
				cand = min(cand, pastSeq)
			}
			p.nextResume = recordNextResume(p.nextResume, p.minSchedSeq, string(tpart), cand)
		}
		tenantSpan, err := consumerkey.ConsumerTenantStateSpan(streamID, cur.tenant)
		if err != nil {
			return p, false, err
		}
		p.active = opt.None[queueTenantCursor]()
		p.tenantNext = opt.Some(tenantSpan.End)
		return p, false, nil
	}
	p.active = opt.Some(nextCur)
	return p, yield, nil
}

type donePhase struct {
	nextResume *seqResumeMap
}

func (p donePhase) done() (*seqResumeMap, bool) { return p.nextResume, true }

func (p donePhase) step(*statemachine.View, ids.ObjectID, *chunkBits, []ids.ObjectID, *int) (scanState, bool, error) {
	return p, false, nil
}

// heldCache stores a fixed-cap bitset of held positions in [bits.start, bits.end)
// and the sealed resumable scanState for one active scattered retirement chunk
// on a shard.
type heldCache struct {
	streamID ids.ObjectID
	resetGen uint64
	cursor   uint64
	bits     chunkBits
	state    scanState
}

func newHeldCache(streamID ids.ObjectID, isQueue bool, resetGen, chunkStart, chunkEnd uint64, prevResume *seqResumeMap) *heldCache {
	return &heldCache{
		streamID: streamID,
		resetGen: resetGen,
		cursor:   chunkStart,
		bits:     newChunkBits(chunkStart, chunkEnd),
		state:    minPosPhase{isQueue: isQueue, prevResume: prevResume},
	}
}

func (c *heldCache) isDone() bool {
	if c == nil {
		return false
	}
	_, ok := c.state.done()
	return ok
}

func (c *heldCache) doneResume() *seqResumeMap {
	if c == nil {
		return nil
	}
	res, _ := c.state.done()
	if res.empty() {
		return nil
	}
	return res
}

func (c *heldCache) isHeld(pos uint64) bool {
	if c == nil {
		return false
	}
	return c.bits.isHeld(pos)
}

// retireScattered executes one bounded step of a stream's diff_pending
// scattered retirement pass starting at the persisted Cursor. When populating
// the chunk bitset hits scatteredScanBudget, it stores partial scan state on
// st.held and returns the number of KV keys scanned so the next Executor step
// resumes on a fresh View.
func (r *Runner) retireScattered(ctx context.Context, st *shardState, v *statemachine.View, d eventObject, diffPendingKey, raw []byte, w Work, chunkCap uint64) (int, error) {
	sh := st.shard
	dp, err := streamkey.DecodeDiffPending(raw)
	if err != nil {
		return 0, err
	}
	root, hasRoot, err := v.StreamRoot(logentry.StreamID(d.id))
	if err != nil {
		return 0, err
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
		cache.resetGen == curGen &&
		cache.cursor == windowStart &&
		windowStart >= cache.bits.start &&
		windowStart < cache.bits.end &&
		end >= cache.bits.end &&
		(!cache.isDone() || windowStart > 0)
	if !reuse {
		st.held.Store(nil)
		cache = nil
	}

	scanned := 0
	windowEnd := end
	if windowStart < end {
		if cache == nil {
			chunkEnd := min(end, windowStart+chunkCap)
			cache = newHeldCache(d.id, d.isQueue, curGen, windowStart, chunkEnd, nil)
		}
		if !cache.isDone() {
			scanned, err = scanHeldStep(v, cache, d.consumers, scatteredScanBudget)
			if err != nil {
				return scanned, err
			}
			if !cache.isDone() {
				r.storeHeldCache(st, cache)
				return scanned, nil
			}
		}
		windowEnd = min(end, cache.bits.end)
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
			switch {
			case more && !restarted && cache != nil && nextCursor > 0 && nextCursor < cache.bits.end:
				cache.cursor = nextCursor
				r.storeHeldCache(st, cache)
			case more && !restarted && cache != nil && nextCursor > 0 && nextCursor == cache.bits.end && nextCursor < end:
				if nr := cache.doneResume(); nr != nil {
					nextEnd := min(end, nextCursor+chunkCap)
					r.storeHeldCache(st, newHeldCache(d.id, d.isQueue, cache.resetGen, nextCursor, nextEnd, nr))
				} else {
					st.held.Store(nil)
				}
			default:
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
	return scanned, err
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

func nextSeqAfter(seq ids.StreamSeq) ids.StreamSeq {
	if seq == math.MaxUint64 {
		return math.MaxUint64
	}
	return seq + 1
}

func scanFirst(v *statemachine.View, lower, upper []byte) (key []byte, found bool, err error) {
	err = v.Scan(lower, upper, func(k, _ []byte) error {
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
// KV keys read and returns the number of keys read in this step.
func scanHeldStep(v *statemachine.View, cache *heldCache, consumers []ids.ObjectID, budget int) (int, error) {
	startBudget := budget
	for budget > 0 {
		if cache.isDone() {
			break
		}
		next, yield, err := cache.state.step(v, cache.streamID, &cache.bits, consumers, &budget)
		if err != nil {
			return startBudget - budget, err
		}
		cache.state = next
		if yield {
			break
		}
	}
	return startBudget - budget, nil
}

func nextStreamTenant(v *statemachine.View, streamID ids.ObjectID, resume opt.Val[[]byte], budget *int) (tn keyspace.Tenant, found bool, err error) {
	group := streamkey.StreamEventGroupSpan(streamID)
	k, ok, err := scanFirst(v, lowerOrStart(resume, group.Start), group.End)
	if err != nil || !ok {
		return keyspace.Tenant{}, false, err
	}
	*budget--
	_, tn, _, err = streamkey.DecodeStreamEventPrefix(k)
	if err != nil {
		return keyspace.Tenant{}, false, err
	}
	return tn, true, nil
}

func nextConsumerTenant(v *statemachine.View, consumerID ids.ObjectID, resume opt.Val[[]byte], budget *int) (tn keyspace.Tenant, found bool, err error) {
	group := consumerkey.ConsumerStateGroupSpan(consumerID)
	k, ok, err := scanFirst(v, lowerOrStart(resume, group.Start), group.End)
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

func scanHeldPairStep(v *statemachine.View, bits *chunkBits, cid ids.ObjectID, cur heldTenantCursor, budget *int) (next heldTenantCursor, yield, finished bool, err error) {
	pCur := bits.start
	if rp, ok := cur.resumePos.Get(); ok {
		pCur = rp
	}
	stepEnd := bits.end
	if cur.spanWidth > 0 {
		stepEnd = min(bits.end, pCur+cur.spanWidth)
	}
	dlqLimit := *budget / 2
	dScanned, dEnd, dHit, err := scanOneHolder(v, bits, cid, cur.tenant, consumerkey.HeldByDLQ, pCur, stepEnd, dlqLimit)
	if err != nil {
		return cur, false, false, err
	}
	*budget -= dScanned
	// Bound OutOfStream to dEnd so every position in [pCur, nextCur) is
	// inspected in both holders within this same View snapshot.
	outLimit := *budget
	oScanned, oEnd, oHit, err := scanOneHolder(v, bits, cid, cur.tenant, consumerkey.HeldByOutOfStream, pCur, dEnd, outLimit)
	if err != nil {
		return cur, false, false, err
	}
	*budget -= oScanned
	nextCur := oEnd

	if oHit && oEnd < dEnd {
		cur.spanWidth = uint64(scatteredScanBudget / 2)
	} else if cur.spanWidth > 0 && !oHit && !dHit && dScanned+oScanned < scatteredScanBudget/4 {
		if cur.spanWidth >= bits.end-nextCur {
			cur.spanWidth = 0
		} else {
			cur.spanWidth *= 2
		}
	}

	if nextCur >= bits.end {
		return cur, false, true, nil
	}
	cur.resumePos = opt.Some(nextCur)
	return cur, dHit || oHit, false, nil
}

func scanQueueTenantStep(v *statemachine.View, bits *chunkBits, queueID ids.ObjectID, cur queueTenantCursor, budget *int) (next queueTenantCursor, yield, finished bool, heldCount uint64, sawPast bool, pastSeq ids.StreamSeq, err error) {
	statsKey, err := consumerkey.ConsumerTenantStatsKey(queueID, cur.tenant)
	if err != nil {
		return cur, false, false, 0, false, 0, err
	}
	raw, statsFound, err := v.Get(statsKey)
	if err != nil {
		return cur, false, false, 0, false, 0, err
	}
	*budget--
	var minHeldPos ids.StreamPos
	if statsFound {
		stats, err := consumerkey.DecodeConsumerTenantStats(raw)
		if err != nil {
			return cur, false, false, 0, false, 0, err
		}
		heldCount = stats.HeldCount
		minHeldPos = stats.MinHeldPos
	}

	stepEnd := bits.end
	if cur.spanWidth > 0 {
		stepEnd = min(bits.end, cur.resumePos+cur.spanWidth)
	}
	dScanned := 0
	dEnd := stepEnd
	dHit := false
	if heldCount > 0 && uint64(minHeldPos) < stepEnd {
		dlqLimit := *budget / 2
		dScanned, dEnd, dHit, err = scanOneHolder(v, bits, queueID, cur.tenant, consumerkey.HeldByDLQ, cur.resumePos, stepEnd, dlqLimit)
		if err != nil {
			return cur, false, false, 0, false, 0, err
		}
		*budget -= dScanned
	}

	// Lockstep BandInStream against dEnd within this same View snapshot so
	// concurrent DLQ redrives cannot hide a live event or force a full restart.
	startKey, err := consumerkey.ConsumerUnsettledKey(queueID, cur.tenant, consumerkey.BandInStream, cur.seqResume)
	if err != nil {
		return cur, false, false, 0, false, 0, err
	}
	span, err := consumerkey.ConsumerUnsettledSpan(queueID, cur.tenant, consumerkey.BandInStream)
	if err != nil {
		return cur, false, false, 0, false, 0, err
	}
	bandLimit := *budget
	bScanned := 0
	bHit := false
	var lastSeq ids.StreamSeq
	var lastPos uint64
	hasLast := false
	err = v.Scan(startKey, span.End, func(k, val []byte) error {
		_, _, _, seq, err := consumerkey.DecodeConsumerUnsettledKey(k)
		if err != nil {
			return err
		}
		u, err := consumerkey.DecodeConsumerUnsettled(val)
		if err != nil {
			return err
		}
		*budget--
		bScanned++
		if uint64(u.Pos) >= dEnd {
			sawPast = true
			pastSeq = seq
			return errEnough
		}
		bits.mark(uint64(u.Pos))
		lastSeq, lastPos, hasLast = seq, uint64(u.Pos), true
		if bScanned == bandLimit {
			bHit = true
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return cur, false, false, 0, false, 0, err
	}

	var nextCur uint64
	var nextSeq ids.StreamSeq
	switch {
	case sawPast:
		nextCur = max(cur.resumePos, dEnd)
		nextSeq = pastSeq
		if cur.spanWidth == 1 {
			cur.spanWidth = 0
		} else if cur.spanWidth > 0 && !dHit && dScanned+bScanned < scatteredScanBudget/4 {
			if cur.spanWidth >= bits.end-nextCur {
				cur.spanWidth = 0
			} else {
				cur.spanWidth *= 2
			}
		}
	case bHit && lastPos < cur.resumePos:
		// Rushing past prior-chunk BandInStream keys when no resume seq was
		// available; cap HeldByDLQ to a 1-position window until caught up.
		nextCur = cur.resumePos
		nextSeq = nextSeqAfter(lastSeq)
		cur.spanWidth = 1
	case bHit:
		bEnd := min(dEnd, lastPos+1)
		nextCur = max(cur.resumePos, bEnd)
		nextSeq = nextSeqAfter(lastSeq)
		if lastSeq == math.MaxUint64 {
			nextCur = bits.end
		}
		switch {
		case bEnd < dEnd:
			cur.spanWidth = uint64(scatteredScanBudget / 2)
		case cur.spanWidth == 1:
			cur.spanWidth = 0
		}
	default:
		nextCur = max(cur.resumePos, dEnd)
		if hasLast {
			nextSeq = nextSeqAfter(lastSeq)
		} else {
			nextSeq = cur.seqResume
		}
		if cur.spanWidth == 1 {
			cur.spanWidth = 0
		} else if cur.spanWidth > 0 && !dHit && dScanned+bScanned < scatteredScanBudget/4 {
			if cur.spanWidth >= bits.end-nextCur {
				cur.spanWidth = 0
			} else {
				cur.spanWidth *= 2
			}
		}
	}

	if nextCur >= bits.end {
		return cur, false, true, heldCount, sawPast, pastSeq, nil
	}
	cur.resumePos = nextCur
	cur.seqResume = nextSeq
	return cur, bHit || dHit, false, heldCount, false, 0, nil
}

func scanOneHolder(v *statemachine.View, bits *chunkBits, cid ids.ObjectID, tn keyspace.Tenant, holder consumerkey.ConsumerHolder, pCur, upperPos uint64, limit int) (scanned int, coveredEnd uint64, hitCap bool, err error) {
	if limit <= 0 {
		return 0, pCur, true, nil
	}
	span, err := consumerkey.ConsumerHeldPosSpan(cid, tn, holder)
	if err != nil {
		return 0, 0, false, err
	}
	start, err := consumerkey.ConsumerHeldPosKey(cid, tn, holder, ids.StreamPos(pCur))
	if err != nil {
		return 0, 0, false, err
	}
	upper := span.End
	if upperPos < bits.end {
		upper, err = consumerkey.ConsumerHeldPosKey(cid, tn, holder, ids.StreamPos(upperPos))
		if err != nil {
			return 0, 0, false, err
		}
	}
	var lastPos uint64
	err = v.Scan(start, upper, func(k, _ []byte) error {
		_, _, _, pos, err := consumerkey.DecodeConsumerHeldPosKey(k)
		if err != nil {
			return err
		}
		scanned++
		if uint64(pos) >= upperPos {
			return errEnough
		}
		bits.mark(uint64(pos))
		lastPos = uint64(pos)
		if scanned == limit {
			hitCap = true
			return errEnough
		}
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return 0, 0, false, err
	}
	if hitCap {
		return scanned, min(upperPos, lastPos+1), true, nil
	}
	return scanned, upperPos, false, nil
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
