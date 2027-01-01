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

// inChunkSeq is the sealed BandInStream scan position within one chunk: every
// key of the tenant from the cursor start before it has been marked. Build it
// only with inChunkStart and afterMarked.
type inChunkSeq interface {
	nextStart() (inChunkFrom, bool)
}

type inChunkFrom struct {
	from ids.StreamSeq
}

func (s inChunkFrom) nextStart() (inChunkFrom, bool) { return s, true }

// inChunkExhausted means math.MaxUint64 has already been marked in this chunk,
// so no BandInStream key remains to scan.
type inChunkExhausted struct{}

func (inChunkExhausted) nextStart() (inChunkFrom, bool) { return inChunkFrom{}, false }

func inChunkStart(seq ids.StreamSeq) inChunkSeq { return inChunkFrom{from: seq} }

func afterMarked(seq ids.StreamSeq) inChunkSeq {
	if seq == math.MaxUint64 {
		return inChunkExhausted{}
	}
	return inChunkFrom{from: seq + 1}
}

// lookaheadSeq is the seq of the first key read at or past the step window. It
// is not marked, so it cannot continue the scan of this chunk. Its field name
// differs from the field of inChunkFrom so that neither type converts to the
// other.
type lookaheadSeq struct {
	past ids.StreamSeq
}

// queueChunkResume is the sealed choice of where the next chunk starts the
// BandInStream scan of a tenant.
type queueChunkResume interface {
	// cand returns the seq to resume at, never above nextSeqBound, or false
	// when the next chunk must not skip any key.
	cand(nextSeqBound ids.StreamSeq) (ids.StreamSeq, bool)
}

// resumeAtLookahead resumes at the first key past the chunk.
type resumeAtLookahead struct{ seq lookaheadSeq }

func (r resumeAtLookahead) cand(bound ids.StreamSeq) (ids.StreamSeq, bool) {
	return min(bound, r.seq.past), true
}

// resumeAfterMarked resumes after the last marked key.
type resumeAfterMarked struct{ seq inChunkFrom }

func (r resumeAfterMarked) cand(bound ids.StreamSeq) (ids.StreamSeq, bool) {
	return min(bound, r.seq.from), true
}

// resumeAtNextSeqBound is the case with no entry past the chunk.
type resumeAtNextSeqBound struct{}

func (resumeAtNextSeqBound) cand(bound ids.StreamSeq) (ids.StreamSeq, bool) { return bound, true }

// resumeDisallowed is the case of a tenant with held events, which the next
// chunk must scan from the start.
type resumeDisallowed struct{}

func (resumeDisallowed) cand(ids.StreamSeq) (ids.StreamSeq, bool) { return 0, false }

// queueStepResult is the sealed result of one scanQueueTenantStep call.
//
//sumtype:decl
type queueStepResult interface {
	isQueueStepResult()
}

type queueStepContinue struct {
	cursor queueTenantCursor
	yield  bool
}

func (queueStepContinue) isQueueStepResult() {}

type queueStepFinished struct {
	resume queueChunkResume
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
	seqResume inChunkSeq
	span      queueSpan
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
	resumeAt := cur.seqResume
	bandLimit := *budget
	bScanned := 0
	bHit := false
	var pastSeq opt.Val[lookaheadSeq]
	var lastPos uint64
	if startBand, scanBand := resumeAt.nextStart(); scanBand {
		startKey, err := consumerkey.ConsumerUnsettledKey(queueID, cur.tenant, consumerkey.BandInStream, startBand.from)
		if err != nil {
			return nil, err
		}
		span, err := consumerkey.ConsumerUnsettledSpan(queueID, cur.tenant, consumerkey.BandInStream)
		if err != nil {
			return nil, err
		}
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
				pastSeq = opt.Some(lookaheadSeq{past: seq})
				return errEnough
			}
			bits.mark(uint64(u.Pos))
			resumeAt = afterMarked(seq)
			lastPos = uint64(u.Pos)
			if bScanned == bandLimit {
				bHit = true
				return errEnough
			}
			return nil
		})
		if err != nil && !errors.Is(err, errEnough) {
			return nil, err
		}
	}

	finished := func(resume queueChunkResume) queueStepResult {
		if heldCount > 0 {
			return queueStepFinished{resume: resumeDisallowed{}}
		}
		return queueStepFinished{resume: resume}
	}
	continued := func(pos uint64, span queueSpan) queueStepResult {
		return queueStepContinue{
			cursor: queueTenantCursor{
				tenant:    cur.tenant,
				resumePos: pos,
				seqResume: resumeAt,
				span:      span,
			},
			yield: bHit || dHit,
		}
	}

	nextBand, hasMoreBand := resumeAt.nextStart()
	switch past, sawPast := pastSeq.Get(); {
	case sawPast:
		nextCur := max(cur.resumePos, dEnd)
		if nextCur >= bits.end {
			return finished(resumeAtLookahead{seq: past}), nil
		}
		return continued(nextCur, cur.span.relaxQueue(dHit, dScanned+bScanned, nextCur, bits.end)), nil
	case bHit && hasMoreBand && lastPos < cur.resumePos:
		// Rushing past prior-chunk BandInStream keys when no resume seq was
		// available; cap HeldByDLQ to a 1-position window until caught up.
		return continued(cur.resumePos, spanCatchUp{}), nil
	case bHit && hasMoreBand:
		bEnd := min(dEnd, lastPos+1)
		nextCur := max(cur.resumePos, bEnd)
		if nextCur >= bits.end {
			return finished(resumeAfterMarked{seq: nextBand}), nil
		}
		nextSpan := cur.span
		if bEnd < dEnd {
			nextSpan = spanBounded{width: uint64(scatteredScanBudget / 2)}
		} else if _, catching := cur.span.(spanCatchUp); catching {
			nextSpan = spanUnbounded{}
		}
		return continued(nextCur, nextSpan), nil
	default:
		nextCur := max(cur.resumePos, dEnd)
		if nextCur >= bits.end {
			return finished(resumeAtNextSeqBound{}), nil
		}
		return continued(nextCur, cur.span.relaxQueue(dHit, dScanned+bScanned, nextCur, bits.end)), nil
	}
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
