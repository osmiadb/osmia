package streamupkeep

import (
	"errors"
	"math"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// heldSpan is the sealed position window bound for scanHeldPairStep:
// spanUnbounded covers through chunkEnd and spanBounded caps the window to
// width positions.
type heldSpan interface {
	stepEnd(resumePos, chunkEnd uint64) uint64
	relaxHeld(dHit bool, scanned int, nextCur, chunkEnd uint64) heldSpan
}

// queueSpan is the sealed position window bound for scanQueueTenantStep:
// spanUnbounded covers through chunkEnd, spanCatchUp caps HeldByDLQ to one
// position while BandInStream advances past prior-chunk keys, and
// spanBounded caps the window to width positions.
type queueSpan interface {
	stepEnd(resumePos, chunkEnd uint64) uint64
	relaxQueue(dHit bool, scanned int, nextCur, chunkEnd uint64) queueSpan
}

type spanUnbounded struct{}

func (spanUnbounded) stepEnd(_, chunkEnd uint64) uint64 { return chunkEnd }

func (s spanUnbounded) relaxHeld(bool, int, uint64, uint64) heldSpan { return s }

func (s spanUnbounded) relaxQueue(bool, int, uint64, uint64) queueSpan { return s }

type spanCatchUp struct{}

func (spanCatchUp) stepEnd(resumePos, chunkEnd uint64) uint64 {
	if resumePos >= chunkEnd {
		return chunkEnd
	}
	return resumePos + 1
}

func (spanCatchUp) relaxQueue(bool, int, uint64, uint64) queueSpan { return spanUnbounded{} }

type spanBounded struct {
	width uint64
}

func (s spanBounded) stepEnd(resumePos, chunkEnd uint64) uint64 {
	if resumePos >= chunkEnd || s.width >= chunkEnd-resumePos {
		return chunkEnd
	}
	return resumePos + s.width
}

func (s spanBounded) widen(dHit bool, scanned int, nextCur, chunkEnd uint64) (spanBounded, bool) {
	if dHit || scanned >= scatteredScanBudget/4 {
		return s, true
	}
	if nextCur >= chunkEnd || s.width >= chunkEnd-nextCur {
		return spanBounded{}, false
	}
	return spanBounded{width: s.width * 2}, true
}

func (s spanBounded) relaxHeld(dHit bool, scanned int, nextCur, chunkEnd uint64) heldSpan {
	if next, ok := s.widen(dHit, scanned, nextCur, chunkEnd); ok {
		return next
	}
	return spanUnbounded{}
}

func (s spanBounded) relaxQueue(dHit bool, scanned int, nextCur, chunkEnd uint64) queueSpan {
	if next, ok := s.widen(dHit, scanned, nextCur, chunkEnd); ok {
		return next
	}
	return spanUnbounded{}
}

// queueStepResult is the sealed result of one scanQueueTenantStep call.
// queueStepContinue carries only the in-chunk cursor so a lookahead pastSeq
// cannot enter in-chunk continuation. queueStepFinished carries nextChunkSeq
// only when HeldCount == 0 at chunk completion.
type queueStepResult interface {
	isQueueStepResult()
}

type queueStepContinue struct {
	cursor queueTenantCursor
	yield  bool
}

func (queueStepContinue) isQueueStepResult() {}

type queueStepFinished struct {
	nextChunkSeq opt.Val[ids.StreamSeq]
}

func (queueStepFinished) isQueueStepResult() {}

//exhaustruct:enforce
type heldTenantCursor struct {
	tenant    keyspace.Tenant
	resumePos opt.Val[uint64]
	span      heldSpan
}

//exhaustruct:enforce
type queueTenantCursor struct {
	tenant    keyspace.Tenant
	resumePos uint64
	seqResume ids.StreamSeq
	span      queueSpan
}

func nextSeqAfter(seq ids.StreamSeq) ids.StreamSeq {
	if seq == math.MaxUint64 {
		return math.MaxUint64
	}
	return seq + 1
}

func scanHeldPairStep(v *statemachine.View, bits *chunkBits, cid ids.ObjectID, cur heldTenantCursor, budget *int) (next heldTenantCursor, yield, finished bool, err error) {
	pCur := bits.start
	if rp, ok := cur.resumePos.Get(); ok {
		pCur = rp
	}
	stepEnd := cur.span.stepEnd(pCur, bits.end)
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

	if nextCur >= bits.end {
		return cur, false, true, nil
	}
	nextSpan := cur.span
	if oHit && oEnd < dEnd {
		nextSpan = spanBounded{width: uint64(scatteredScanBudget / 2)}
	} else if !oHit {
		nextSpan = cur.span.relaxHeld(dHit, dScanned+oScanned, nextCur, bits.end)
	}
	cur.resumePos = opt.Some(nextCur)
	cur.span = nextSpan
	return cur, dHit || oHit, false, nil
}

func scanQueueTenantStep(v *statemachine.View, bits *chunkBits, queueID ids.ObjectID, cur queueTenantCursor, budget *int) (queueStepResult, error) {
	statsKey, err := consumerkey.ConsumerTenantStatsKey(queueID, cur.tenant)
	if err != nil {
		return nil, err
	}
	raw, statsFound, err := v.Get(statsKey)
	if err != nil {
		return nil, err
	}
	*budget--
	var heldCount uint64
	var minHeldPos ids.StreamPos
	if statsFound {
		stats, err := consumerkey.DecodeConsumerTenantStats(raw)
		if err != nil {
			return nil, err
		}
		heldCount = stats.HeldCount
		minHeldPos = stats.MinHeldPos
	}

	stepEnd := cur.span.stepEnd(cur.resumePos, bits.end)
	dScanned := 0
	dEnd := stepEnd
	dHit := false
	if heldCount > 0 && uint64(minHeldPos) < stepEnd {
		dlqLimit := *budget / 2
		dScanned, dEnd, dHit, err = scanOneHolder(v, bits, queueID, cur.tenant, consumerkey.HeldByDLQ, cur.resumePos, stepEnd, dlqLimit)
		if err != nil {
			return nil, err
		}
		*budget -= dScanned
	}

	// Lockstep BandInStream against dEnd within this same View snapshot so
	// concurrent DLQ redrives cannot hide a live event or force a full restart.
	startKey, err := consumerkey.ConsumerUnsettledKey(queueID, cur.tenant, consumerkey.BandInStream, cur.seqResume)
	if err != nil {
		return nil, err
	}
	span, err := consumerkey.ConsumerUnsettledSpan(queueID, cur.tenant, consumerkey.BandInStream)
	if err != nil {
		return nil, err
	}
	bandLimit := *budget
	bScanned := 0
	bHit := false
	sawPast := false
	var pastSeq ids.StreamSeq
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
		return nil, err
	}

	nextResumeSeq := func() ids.StreamSeq {
		if hasLast {
			return nextSeqAfter(lastSeq)
		}
		return cur.seqResume
	}

	var nextCur uint64
	var nextSeq ids.StreamSeq
	nextSpan := cur.span
	var finishedSeq ids.StreamSeq
	switch {
	case sawPast:
		nextCur = max(cur.resumePos, dEnd)
		nextSeq = nextResumeSeq()
		nextSpan = cur.span.relaxQueue(dHit, dScanned+bScanned, nextCur, bits.end)
		finishedSeq = pastSeq
	case bHit && lastPos < cur.resumePos:
		// Rushing past prior-chunk BandInStream keys when no resume seq was
		// available; cap HeldByDLQ to a 1-position window until caught up.
		nextCur = cur.resumePos
		nextSeq = nextSeqAfter(lastSeq)
		nextSpan = spanCatchUp{}
		finishedSeq = nextSeq
	case bHit:
		bEnd := min(dEnd, lastPos+1)
		nextCur = max(cur.resumePos, bEnd)
		nextSeq = nextSeqAfter(lastSeq)
		finishedSeq = nextSeq
		if lastSeq == math.MaxUint64 {
			nextCur = bits.end
		}
		if bEnd < dEnd {
			nextSpan = spanBounded{width: uint64(scatteredScanBudget / 2)}
		} else if _, catching := cur.span.(spanCatchUp); catching {
			nextSpan = spanUnbounded{}
		}
	default:
		nextCur = max(cur.resumePos, dEnd)
		nextSeq = nextResumeSeq()
		nextSpan = cur.span.relaxQueue(dHit, dScanned+bScanned, nextCur, bits.end)
		finishedSeq = math.MaxUint64
	}

	if nextCur >= bits.end {
		var nextChunkSeq opt.Val[ids.StreamSeq]
		if heldCount == 0 {
			nextChunkSeq = opt.Some(finishedSeq)
		}
		return queueStepFinished{nextChunkSeq: nextChunkSeq}, nil
	}
	return queueStepContinue{
		cursor: queueTenantCursor{
			tenant:    cur.tenant,
			resumePos: nextCur,
			seqResume: nextSeq,
			span:      nextSpan,
		},
		yield: bHit || dHit,
	}, nil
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
