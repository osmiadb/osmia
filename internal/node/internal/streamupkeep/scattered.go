package streamupkeep

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// scatteredWindow is the maximum number of stream positions scanned per
// bounded diff_pending retirement step.
const scatteredWindow = uint64(1 << 16)

// heldCache stores the sorted, deduplicated held positions in
// [builtAt, passEnd) for one active scattered retirement pass on a shard.
// Positions below passEnd only lose holders after a committed step past 0,
// because new events append at >= passEnd and subsequent range deletions set
// NeedsPass=true for a follow-up pass.
type heldCache struct {
	streamID  ids.ObjectID
	resetGen  uint64
	cursor    uint64
	passEnd   uint64
	positions []uint64
}

type scanFunc func(lower, upper []byte, fn func(key, value []byte) error) error

// retireScattered executes one bounded OCC-guarded step of a stream's
// diff_pending scattered retirement pass starting at the persisted Cursor.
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
	cache := st.held
	reuse := cache != nil && uint64(dp.Cursor) > 0 &&
		cache.streamID == d.id &&
		cache.resetGen == curGen &&
		cache.cursor == uint64(dp.Cursor) &&
		uint64(dp.Cursor) < cache.passEnd &&
		end >= cache.passEnd
	if !reuse {
		st.held = nil
		cache = nil
	}

	windowEnd := end
	if reuse {
		windowEnd = min(windowEnd, cache.passEnd)
	}
	if windowEnd-windowStart > scatteredWindow {
		windowEnd = windowStart + scatteredWindow
	}
	var ranges []logentry.StreamPosRange
	nextCursor := windowEnd
	hitLimit := false
	if windowStart < windowEnd {
		if cache == nil {
			positions, err := buildHeldPositions(v.Scan, d.id, d.isQueue, windowStart, end)
			if err != nil {
				return err
			}
			cache = &heldCache{
				streamID:  d.id,
				resetGen:  curGen,
				cursor:    windowStart,
				passEnd:   end,
				positions: positions,
			}
		}
		heldWindow := sliceWindow(cache.positions, windowStart, windowEnd)
		ranges, nextCursor, hitLimit = unheldRanges(root, windowStart, windowEnd, heldWindow, maxRetiredRanges)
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
			if more && !restarted && cache != nil && nextCursor > 0 && nextCursor < cache.passEnd {
				cache.cursor = nextCursor
				st.held = cache
			} else {
				st.held = nil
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

// collectHeldPositions returns sorted, deduplicated stream positions in
// [windowStart, windowEnd) held by a live Stream event, scheduled event, Queue
// unsettled event, or Consumer DLQ / out-of-stream hold.
func collectHeldPositions(v *statemachine.View, streamID ids.ObjectID, isQueue bool, windowStart, windowEnd uint64) ([]uint64, error) {
	return buildHeldPositions(v.Scan, streamID, isQueue, windowStart, windowEnd)
}

func buildHeldPositions(scan scanFunc, streamID ids.ObjectID, isQueue bool, passStart, passEnd uint64) ([]uint64, error) {
	span := streamkey.StreamShardMinPosSpan(streamID)
	var eventTenants []keyspace.Tenant
	consumers := map[ids.ObjectID][]keyspace.Tenant{}
	err := scan(span.Start, span.End, func(k, val []byte) error {
		_, pos, owner, err := streamkey.DecodeStreamShardMinPosKey(k)
		if err != nil {
			return err
		}
		if uint64(pos) >= passEnd {
			return errEnough
		}
		tn, err := streamkey.DecodeStreamTenantPart(val)
		if err != nil {
			return err
		}
		if cid, ok := owner.Consumer(); ok {
			consumers[cid] = append(consumers[cid], tn)
			return nil
		}
		eventTenants = append(eventTenants, tn)
		return nil
	})
	if err != nil && !errors.Is(err, errEnough) {
		return nil, err
	}
	if len(eventTenants) == 0 && len(consumers) == 0 {
		return nil, nil
	}

	var held []uint64
	record := func(pos ids.StreamPos) {
		if uint64(pos) >= passStart && uint64(pos) < passEnd {
			held = append(held, uint64(pos))
		}
	}

	for _, tn := range eventTenants {
		if isQueue {
			uspan, err := consumerkey.ConsumerUnsettledSpan(streamID, tn, consumerkey.BandInStream)
			if err != nil {
				return nil, err
			}
			if err := scan(uspan.Start, uspan.End, func(_, val []byte) error {
				u, err := consumerkey.DecodeConsumerUnsettled(val)
				if err != nil {
					return err
				}
				record(u.Pos)
				return nil
			}); err != nil {
				return nil, err
			}
		} else {
			bspan, err := streamkey.StreamBySeqSpan(streamID, tn)
			if err != nil {
				return nil, err
			}
			if err := scan(bspan.Start, bspan.End, func(k, val []byte) error {
				if _, _, _, err := streamkey.DecodeStreamBySeqKey(k); err != nil {
					return err
				}
				bv, err := streamkey.DecodeStreamBySeqValue(val)
				if err != nil {
					return err
				}
				record(bv.Pos)
				return nil
			}); err != nil {
				return nil, err
			}
		}
		sspan, err := streamkey.StreamSchedByIDSpan(streamID, tn)
		if err != nil {
			return nil, err
		}
		if err := scan(sspan.Start, sspan.End, func(_, val []byte) error {
			sv, err := streamkey.DecodeStreamScheduled(val)
			if err != nil {
				return err
			}
			record(sv.Pos)
			return nil
		}); err != nil {
			return nil, err
		}
	}

	for _, cid := range slices.Sorted(maps.Keys(consumers)) {
		for _, tn := range consumers[cid] {
			for _, holder := range []consumerkey.ConsumerHolder{consumerkey.HeldByDLQ, consumerkey.HeldByOutOfStream} {
				hspan, err := consumerkey.ConsumerHeldPosSpan(cid, tn, holder)
				if err != nil {
					return nil, err
				}
				start, err := consumerkey.ConsumerHeldPosKey(cid, tn, holder, ids.StreamPos(passStart))
				if err != nil {
					return nil, err
				}
				err = scan(start, hspan.End, func(k, _ []byte) error {
					_, _, _, pos, err := consumerkey.DecodeConsumerHeldPosKey(k)
					if err != nil {
						return err
					}
					if uint64(pos) >= passEnd {
						return errEnough
					}
					record(pos)
					return nil
				})
				if err != nil && !errors.Is(err, errEnough) {
					return nil, err
				}
			}
		}
	}
	slices.Sort(held)
	return slices.Compact(held), nil
}

func sliceWindow(sorted []uint64, lo, hi uint64) []uint64 {
	if len(sorted) == 0 || lo >= hi {
		return nil
	}
	start, _ := slices.BinarySearch(sorted, lo)
	end, _ := slices.BinarySearch(sorted[start:], hi)
	return sorted[start : start+end]
}

// unheldRanges returns up to limit contiguous ranges of positions in
// [cursor, windowEnd) that are neither in root.Deleted nor in the sorted slice
// held. When limit would be exceeded by another unheld position before
// windowEnd, hitLimit is true and nextCursor is that position.
func unheldRanges(root stream.StreamRoot, cursor, windowEnd uint64, held []uint64, limit int) (ranges []logentry.StreamPosRange, nextCursor uint64, hitLimit bool) {
	if cursor >= windowEnd {
		return nil, windowEnd, false
	}
	hi := 0
	emitGap := func(lo, hiPos uint64) bool {
		for hi < len(held) && held[hi] < lo {
			hi++
		}
		for p := lo; p < hiPos; p++ {
			if hi < len(held) && held[hi] == p {
				hi++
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
