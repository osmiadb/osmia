package txn

import (
	"math"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// causedByWireBytes is the protobuf wire cost of one 16-byte UUID entry in
// repeated bytes caused_by (1-byte tag + 1-byte length + 16-byte UUID) in both
// stream.proto (field 12) and outbox.proto (field 8).
const causedByWireBytes = 18

// causedByTracker maintains O(1) incremental state for bounding the quadratic
// wire size of transaction-scoped caused_by provenance across settlements and
// event emissions. Savepoint restores all fields on rollback; collectCausedBy
// derives the actual ordered slice directly from eventTxBuffer.ops.
type causedByTracker struct {
	settledSeen     map[[16]byte]struct{}
	settledDistinct int
	causedEmits     int
}

// isCausalSettle reports whether a settlement action contributes its EventID
// to transaction-scoped _caused_by provenance.
func isCausalSettle(a commitrequest.SettleAction) bool {
	switch a {
	case commitrequest.SettleAck, commitrequest.SettleNak, commitrequest.SettleDefer, commitrequest.SettleTerm:
		return true
	case commitrequest.SettleExtend:
		return false
	default:
		return false
	}
}

// causedByDelta returns the wire bytes contributed by adding one entry paired
// against otherCount existing entries on the opposite side of the settlement ×
// emit product, saturating at math.MaxInt on overflow.
func causedByDelta(otherCount int) int {
	if otherCount <= 0 {
		return 0
	}
	if otherCount > math.MaxInt/causedByWireBytes {
		return math.MaxInt
	}
	return otherCount * causedByWireBytes
}

// chargeWithDelta returns base + delta, saturating at math.MaxInt on overflow.
func chargeWithDelta(base, delta int) int {
	if delta <= 0 {
		return base
	}
	if base > math.MaxInt-delta {
		return math.MaxInt
	}
	return base + delta
}

// recordCausedSettle charges baseSize plus the incremental caused_by wire bytes
// for s against already-recorded emits when s is the first causal settlement of
// s.EventID in t. When the write account rejects the charge, t.events.caused is
// left unchanged.
func recordCausedSettle(t *Tx, s commitrequest.ConsumerSettle, baseSize int) error {
	if !isCausalSettle(s.Action) {
		return t.writeStreamOp(baseSize)
	}
	if _, seen := t.events.caused.settledSeen[s.EventID]; seen {
		return t.writeStreamOp(baseSize)
	}
	total := chargeWithDelta(baseSize, causedByDelta(t.events.caused.causedEmits))
	if err := t.writeStreamOp(total); err != nil {
		return err
	}
	if t.events.caused.settledSeen == nil {
		t.events.caused.settledSeen = map[[16]byte]struct{}{}
	}
	t.events.caused.settledSeen[s.EventID] = struct{}{}
	t.sp.recordAddedSettled(s.EventID)
	t.events.caused.settledDistinct++
	return nil
}

// recordCausedEmit charges baseSize plus the incremental caused_by wire bytes
// against all distinct causal settlements already recorded on t, then increments
// the transaction's emit counters. Every emit path that attaches
// transaction-scoped _caused_by (EMIT INTO, EMIT ASYNC INTO, TRIGGER SCHEDULE,
// INSERT INTO dead_letters(), and delete-hook emits) charges through this
// helper so write accounting stays exact regardless of statement order.
func recordCausedEmit(t *Tx, baseSize int) error {
	total := chargeWithDelta(baseSize, causedByDelta(t.events.caused.settledDistinct))
	if err := t.writeStreamOp(total); err != nil {
		return err
	}
	t.events.emits++
	t.events.caused.causedEmits++
	return nil
}

// collectCausedBy walks ops in execution order and returns the deduplicated
// EventIDs of causal settlements in first-settlement order, or nil when none
// exist.
func collectCausedBy(ops []eventOp) [][16]byte {
	var seen map[[16]byte]struct{}
	var out [][16]byte
	cases := eventOpCases[struct{}]{
		emit:      func(*opEmit) struct{} { return struct{}{} },
		emitAsync: func(*opEmitAsync) struct{} { return struct{}{} },
		cancel:    func(opCancel) struct{} { return struct{}{} },
		settle: func(op opSettle) struct{} {
			if !isCausalSettle(op.settle.Action) {
				return struct{}{}
			}
			id := op.settle.EventID
			if _, ok := seen[id]; ok {
				return struct{}{}
			}
			if seen == nil {
				seen = map[[16]byte]struct{}{}
			}
			seen[id] = struct{}{}
			out = append(out, id)
			return struct{}{}
		},
		truncate:  func(opTruncate) struct{} { return struct{}{} },
		purge:     func(opPurge) struct{} { return struct{}{} },
		redrive:   func(*opRedrive) struct{} { return struct{}{} },
		deleteDLQ: func(*opDeleteDLQ) struct{} { return struct{}{} },
		insertDLQ: func(*opInsertDLQ) struct{} { return struct{}{} },
		seek:      func(opSeek) struct{} { return struct{}{} },
	}
	for _, op := range ops {
		matchEventOp(op, cases)
	}
	return out
}

// countCausedEmits returns the number of event operations in ops that carry
// transaction-scoped _caused_by.
func countCausedEmits(ops []eventOp) int {
	n := 0
	cases := eventOpCases[struct{}]{
		emit:      func(*opEmit) struct{} { n++; return struct{}{} },
		emitAsync: func(*opEmitAsync) struct{} { n++; return struct{}{} },
		cancel:    func(opCancel) struct{} { return struct{}{} },
		settle:    func(opSettle) struct{} { return struct{}{} },
		truncate:  func(opTruncate) struct{} { return struct{}{} },
		purge:     func(opPurge) struct{} { return struct{}{} },
		redrive:   func(*opRedrive) struct{} { return struct{}{} },
		deleteDLQ: func(*opDeleteDLQ) struct{} { return struct{}{} },
		insertDLQ: func(*opInsertDLQ) struct{} { n++; return struct{}{} },
		seek:      func(opSeek) struct{} { return struct{}{} },
	}
	for _, op := range ops {
		matchEventOp(op, cases)
	}
	return n
}

// withCausedBy returns a copy of e with CausedBy set to causedBy without
// mutating the caller's event struct stored in eventTxBuffer.ops.
func withCausedBy(e logentry.StreamEvent, causedBy [][16]byte) logentry.StreamEvent {
	if len(causedBy) > 0 {
		e.CausedBy = causedBy
	}
	return e
}

// withOutboxCausedBy returns a copy of emit with Payload.CausedBy set to
// causedBy.
func withOutboxCausedBy(emit commitrequest.OutboxEmit, causedBy [][16]byte) commitrequest.OutboxEmit {
	if len(causedBy) > 0 {
		emit.Payload.CausedBy = causedBy
	}
	return emit
}

// withDLQCausedBy returns a copy of op with Event.CausedBy set to causedBy.
func withDLQCausedBy(op commitrequest.ConsumerInsertDLQ, causedBy [][16]byte) commitrequest.ConsumerInsertDLQ {
	op.Event = withCausedBy(op.Event, causedBy)
	return op
}

// CausedBy returns the deduplicated EventIDs of causal settlements in t in
// first-settlement order, or nil when t settled no delivery.
func CausedBy(t *Tx) [][16]byte {
	return collectCausedBy(t.events.ops)
}
