package eventupkeep

import (
	"bytes"
	"context"
	"errors"
	"math"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

const (
	// scatteredWindow is the maximum number of stream positions retired per
	// committed EventDiffPending step.
	scatteredWindow = uint64(1 << 16)
	// scatteredChunkPositions is the maximum width of one cached chunk bitset
	// (4,194,304 positions = 512 KiB).
	scatteredChunkPositions = uint64(1 << 22)
	// scatteredScanBudget is the maximum number of KV keys scanned per
	// Executor step while populating a chunk bitset.
	scatteredScanBudget = 1 << 16
	// maxScatteredRanges bounds StreamPosRange entries per scattered commit.
	maxScatteredRanges = 1000
)

// chunkBits stores the bitset of live positions in [start, end).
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

// scanState is the sealed set of chunk scan phases.
type scanState interface {
	step(v *statemachine.View, eventID ids.ObjectID, bits *chunkBits, budget *int) (next scanState, yield bool, err error)
	isDone() bool
}

type tenantCursor struct {
	tenant       keyspace.Tenant
	statsChecked bool
	resume       opt.Val[[]byte]
}

type minPosPhase struct{}

func (minPosPhase) isDone() bool { return false }

func (p minPosPhase) step(v *statemachine.View, eventID ids.ObjectID, bits *chunkBits, budget *int) (scanState, bool, error) {
	span := eventkey.EventShardMinPosSpan(eventID)
	k, found, err := scanFirst(v, span.Start, span.End)
	if err != nil {
		return p, false, err
	}
	if !found {
		return donePhase{}, false, nil
	}
	*budget--
	_, pos, _, err := eventkey.DecodeEventShardMinPosKey(k)
	if err != nil {
		return p, false, err
	}
	if uint64(pos) >= bits.end {
		return donePhase{}, false, nil
	}
	return liveScanPhase{}, false, nil
}

type liveScanPhase struct {
	tenantNext opt.Val[[]byte]
	active     opt.Val[tenantCursor]
}

func (liveScanPhase) isDone() bool { return false }

func (p liveScanPhase) step(v *statemachine.View, eventID ids.ObjectID, bits *chunkBits, budget *int) (scanState, bool, error) {
	cur, ok := p.active.Get()
	if !ok {
		tn, found, err := nextEventTenant(v, eventID, p.tenantNext, budget)
		if err != nil {
			return p, false, err
		}
		if !found {
			return donePhase{}, false, nil
		}
		cur = tenantCursor{tenant: tn}
		p.active = opt.Some(cur)
		if *budget <= 0 {
			return p, true, nil
		}
	}
	if !cur.statsChecked {
		statsKey, err := eventkey.EventTenantStatsKey(eventID, cur.tenant)
		if err != nil {
			return p, false, err
		}
		raw, found, err := v.Get(statsKey)
		if err != nil {
			return p, false, err
		}
		*budget--
		if found {
			stats, err := eventkey.DecodeEventTenantStats(raw)
			if err != nil {
				return p, false, err
			}
			if stats.Count == 0 || uint64(stats.MinLivePos) >= bits.end {
				tenantSpan, err := eventkey.EventEntrySpan(eventID, cur.tenant.Scope())
				if err != nil {
					return p, false, err
				}
				p.active = opt.None[tenantCursor]()
				p.tenantNext = opt.Some(tenantSpan.End)
				return p, false, nil
			}
		}
		cur.statsChecked = true
		p.active = opt.Some(cur)
		if *budget <= 0 {
			return p, true, nil
		}
	}
	span, err := eventkey.EventBySeqSpan(eventID, cur.tenant)
	if err != nil {
		return p, false, err
	}
	var startKey []byte
	if r, hasResume := cur.resume.Get(); hasResume {
		startKey = r
	} else {
		// Because single-shard appends keep uint64(pos) == uint64(seq) - 1,
		// seeking straight to StreamSeq(bits.start)+1 skips all positions
		// below the chunk without probing.
		startSeq := ids.StreamSeq(math.MaxUint64)
		if bits.start < math.MaxUint64 {
			startSeq = ids.StreamSeq(bits.start) + 1
		}
		startKey, err = eventkey.EventBySeqKey(eventID, cur.tenant, startSeq)
		if err != nil {
			return p, false, err
		}
	}
	var lastKey []byte
	hitCap := false
	err = v.Scan(startKey, span.End, func(k, val []byte) error {
		bv, err := eventkey.DecodeEventBySeqValue(val)
		if err != nil {
			return err
		}
		*budget--
		if uint64(bv.Pos) >= bits.end {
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
	if hitCap {
		cur.resume = opt.Some(afterKey(lastKey))
		p.active = opt.Some(cur)
		return p, true, nil
	}
	tenantSpan, err := eventkey.EventEntrySpan(eventID, cur.tenant.Scope())
	if err != nil {
		return p, false, err
	}
	p.active = opt.None[tenantCursor]()
	p.tenantNext = opt.Some(tenantSpan.End)
	return p, false, nil
}

type donePhase struct{}

func (donePhase) isDone() bool { return true }

func (p donePhase) step(*statemachine.View, ids.ObjectID, *chunkBits, *int) (scanState, bool, error) {
	return p, false, nil
}

// heldCache stores a fixed-cap bitset of live positions in [bits.start, bits.end)
// and the resumable scanState for one active scattered retirement chunk.
type heldCache struct {
	eventID  ids.ObjectID
	resetGen uint64
	cursor   uint64
	bits     chunkBits
	state    scanState
}

func newHeldCache(eventID ids.ObjectID, resetGen, chunkStart, chunkEnd uint64) *heldCache {
	return &heldCache{
		eventID:  eventID,
		resetGen: resetGen,
		cursor:   chunkStart,
		bits:     newChunkBits(chunkStart, chunkEnd),
		state:    minPosPhase{},
	}
}

func (c *heldCache) isDone() bool { return c != nil && c.state.isDone() }

func (c *heldCache) isHeld(pos uint64) bool {
	if c == nil {
		return false
	}
	return c.bits.isHeld(pos)
}

func (r *Runner) retireScattered(ctx context.Context, st *shardState, v *statemachine.View, eventID ids.ObjectID, diffPendingKey, raw []byte, chunkCap uint64) (int, error) {
	sh := st.shard
	dp, err := eventkey.DecodeEventDiffPending(raw)
	if err != nil {
		return 0, err
	}
	root, hasRoot, err := v.StreamRoot(logentry.StreamID(eventID))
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
		cache.eventID == eventID &&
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
			cache = newHeldCache(eventID, curGen, windowStart, chunkEnd)
		}
		if !cache.isDone() {
			scanned, err = scanHeldStep(v, cache, scatteredScanBudget)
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
		ranges, nextCursor, hitLimit = unheldRanges(root, windowStart, windowEnd, cache, maxScatteredRanges)
	}

	muts := make([]logentry.Mutation, 0, 2)
	if len(ranges) > 0 {
		muts = append(muts, logentry.StreamDelete{Stream: logentry.StreamID(eventID), Ranges: ranges, Erase: true})
	}
	more := false
	restarted := false
	switch {
	case hitLimit || nextCursor < end:
		more = true
		muts = append(muts, logentry.TablePut{
			Key:   diffPendingKey,
			Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{Cursor: ids.StreamPos(nextCursor), NeedsPass: dp.NeedsPass}),
		})
	case dp.NeedsPass:
		more = true
		restarted = true
		muts = append(muts, logentry.TablePut{
			Key:   diffPendingKey,
			Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{Cursor: 0, NeedsPass: false}),
		})
	default:
		muts = append(muts, logentry.TableDelete{Key: diffPendingKey})
	}

	retry := func(commitrequest.Answer) error {
		st.held.Store(nil)
		r.retirement.retry = true
		r.retirement.finish(eventID)
		return nil
	}
	_, err = shardcommit.Committer{
		Leading: sh.Leading,
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           v.LSN(),
				Reads:              []commitrequest.Range{commitrequest.Point(diffPendingKey)},
				Writes:             []commitrequest.Range{commitrequest.Point(diffPendingKey), commitrequest.Point(streamkey.StreamEndKey(eventID))},
				Mutations:          muts,
				BaseCatalogVersion: ids.CatalogVersion(v.CatalogVersion()),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			}, nil
		},
		Committed: func(_ context.Context, _ commitrequest.Answer) error {
			if more && !restarted && cache != nil && nextCursor > 0 && nextCursor < cache.bits.end {
				cache.cursor = nextCursor
				r.storeHeldCache(st, cache)
			} else {
				st.held.Store(nil)
			}
			if !more {
				r.retirement.finish(eventID)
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

func scanHeldStep(v *statemachine.View, cache *heldCache, budget int) (int, error) {
	startBudget := budget
	for budget > 0 {
		if cache.isDone() {
			break
		}
		next, yield, err := cache.state.step(v, cache.eventID, &cache.bits, &budget)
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

func nextEventTenant(v *statemachine.View, eventID ids.ObjectID, resume opt.Val[[]byte], budget *int) (tn keyspace.Tenant, found bool, err error) {
	group := eventkey.EventEntryGroupSpan(eventID)
	k, ok, err := scanFirst(v, lowerOrStart(resume, group.Start), group.End)
	if err != nil || !ok {
		return keyspace.Tenant{}, false, err
	}
	*budget--
	_, tn, _, err = eventkey.DecodeEventEntryPrefix(k)
	if err != nil {
		return keyspace.Tenant{}, false, err
	}
	return tn, true, nil
}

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
