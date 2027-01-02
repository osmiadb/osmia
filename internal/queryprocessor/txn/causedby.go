package txn

import (
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// causedByWireBytes is the protobuf wire cost of one 16-byte UUID entry in
// repeated bytes caused_by (1-byte tag + 1-byte length + 16-byte UUID) in both
// stream.proto (field 12) and outbox.proto (field 8).
const causedByWireBytes = 18

// causedByTracker maintains O(1) incremental state for bounding the quadratic
// wire size of transaction-scoped caused_by provenance across settlements and
// event emissions. Savepoint deletes addedSettled entries from settledSeen on
// rollback; derive produces the ordered slice from eventTxBuffer.ops.
type causedByTracker struct {
	settledSeen map[[16]byte]struct{}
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

// causedByCharge returns base + otherCount*causedByWireBytes, clamped to
// account.WritesMax+1 so large operands cannot overflow int64 inside
// account.Transaction.changeWrites.
func causedByCharge(base, otherCount int) int {
	const overLimit = account.WritesMax + 1
	if base >= overLimit {
		return overLimit
	}
	if otherCount <= 0 {
		return base
	}
	if otherCount > (overLimit-max(base, 0)-1)/causedByWireBytes {
		return overLimit
	}
	return base + otherCount*causedByWireBytes
}

// chargeSettle charges baseSize plus the incremental caused_by wire bytes for
// s against emits already recorded on the transaction when s is the first
// causal settlement of s.EventID. When acct rejects the charge, c and sp are
// left unchanged.
func (c *causedByTracker) chargeSettle(acct *account.Transaction, sp *Savepoint, s commitrequest.ConsumerSettle, baseSize, emits int) error {
	if !isCausalSettle(s.Action) {
		return acct.WriteOfSize(nil, baseSize)
	}
	if _, seen := c.settledSeen[s.EventID]; seen {
		return acct.WriteOfSize(nil, baseSize)
	}
	if err := acct.WriteOfSize(nil, causedByCharge(baseSize, emits)); err != nil {
		return err
	}
	if c.settledSeen == nil {
		c.settledSeen = map[[16]byte]struct{}{}
	}
	c.settledSeen[s.EventID] = struct{}{}
	sp.recordAddedSettled(s.EventID)
	return nil
}

// chargeEmit charges baseSize plus the incremental caused_by wire bytes
// against all distinct causal settlements already recorded in c.
func (c *causedByTracker) chargeEmit(acct *account.Transaction, baseSize int) error {
	return acct.WriteOfSize(nil, causedByCharge(baseSize, len(c.settledSeen)))
}

// derive returns the deduplicated EventIDs of causal settlements in ops in
// first-settlement order, or nil without allocating when c tracks no causal
// settlements.
func (c *causedByTracker) derive(ops []eventOp) [][16]byte {
	if len(c.settledSeen) == 0 {
		return nil
	}
	return collectCausedBy(ops, len(c.settledSeen))
}

// chargeEmit charges baseSize plus the incremental caused_by wire bytes for
// one emitted event, then records baseSize in e.bytes and increments e.emits.
// Keeping base bytes separate from caused_by bytes lets Tx.Recount recompute
// the quadratic charge independently from e.ops.
func (e *eventTxBuffer) chargeEmit(acct *account.Transaction, baseSize int) error {
	if err := e.caused.chargeEmit(acct, baseSize); err != nil {
		return err
	}
	e.bytes += int64(baseSize)
	e.emits++
	e.causedEmits++
	return nil
}

// collectCausedBy walks ops in execution order and returns the deduplicated
// EventIDs of causal settlements in first-settlement order, or nil when none
// exist. When capacity > 0, seen and out are pre-sized to capacity.
func collectCausedBy(ops []eventOp, capacity int) [][16]byte {
	var seen map[[16]byte]struct{}
	var out [][16]byte
	if capacity > 0 {
		seen = make(map[[16]byte]struct{}, capacity)
		out = make([][16]byte, 0, capacity)
	}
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
		truncate:      func(opTruncate) struct{} { return struct{}{} },
		purge:         func(opPurge) struct{} { return struct{}{} },
		redrive:       func(*opRedrive) struct{} { return struct{}{} },
		deleteDLQ:     func(*opDeleteDLQ) struct{} { return struct{}{} },
		insertDLQ:     func(*opInsertDLQ) struct{} { return struct{}{} },
		eventEmit:     func(*opEventEmit) struct{} { return struct{}{} },
		eventTruncate: func(opEventTruncate) struct{} { return struct{}{} },
	}
	for _, op := range ops {
		matchEventOp(op, cases)
	}
	if defectOn(defectCausedByDropsFirstSettlement) && len(out) > 0 {
		return out[1:]
	}
	return out
}

// countCausedEmits returns the number of event operations in ops that carry
// transaction-scoped _caused_by.
func countCausedEmits(ops []eventOp) int {
	n := 0
	cases := eventOpCases[struct{}]{
		emit:          func(*opEmit) struct{} { n++; return struct{}{} },
		emitAsync:     func(*opEmitAsync) struct{} { n++; return struct{}{} },
		cancel:        func(opCancel) struct{} { return struct{}{} },
		settle:        func(opSettle) struct{} { return struct{}{} },
		truncate:      func(opTruncate) struct{} { return struct{}{} },
		purge:         func(opPurge) struct{} { return struct{}{} },
		redrive:       func(*opRedrive) struct{} { return struct{}{} },
		deleteDLQ:     func(*opDeleteDLQ) struct{} { return struct{}{} },
		insertDLQ:     func(*opInsertDLQ) struct{} { n++; return struct{}{} },
		eventEmit:     func(*opEventEmit) struct{} { return struct{}{} },
		eventTruncate: func(opEventTruncate) struct{} { return struct{}{} },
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
