package checkcore

import (
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// BitmapDeltaEdit holds buffered 0x00 forward bitmap chunk bit edits.
//
//exhaustruct:enforce
type BitmapDeltaEdit struct {
	Set       []uint16
	Clear     []uint16
	Transient bool
}

// CounterRaise is a SET AUTO_INCREMENT statement that raises a counter.
//
//exhaustruct:enforce
type CounterRaise struct {
	At    int
	Floor uint64
}

// GenRow is a row of genTable that a committed entry writes.
//
//exhaustruct:enforce
type GenRow struct {
	I    int64
	U, T history.Value
}

// ForcedRunOf returns the end of ops[i], a Transaction of a kind of
// Request.Forced: a commit, or the reason of its error. ok is false when its
// outcome is unknown, when its client cut its connection, when no server
// answered its end (noAnswer), when its first read returned no row, and
// when its batch, the first batch of its worker while it ran, did not commit
// an update of one row: the batch that inserted the rows can have failed, or
// committed after the snapshot of the Transaction, which then conflicts.
func ForcedRunOf(ops []history.Op, i int) (end string, ok bool) {
	tx := ops[i]
	if tx.Request == nil || tx.Outcome == history.Unknown || tx.Ended < 0 || tx.Cut {
		return "", false
	}
	txBody, ok := tx.Request.Transaction()
	if !ok || !txBody.Forced.IsSome() {
		return "", false
	}
	if (tx.Outcome != history.OK && workload.NoAnswer(tx.Reason)) || tx.Response == nil || len(tx.Response.Results) == 0 || len(tx.Response.Results[0].Rows) == 0 {
		return "", false
	}
	for _, op := range ops {
		if op.Worker != tx.Worker || op.Invoked <= tx.Invoked || op.Invoked >= tx.Ended || op.Request == nil || op.Request.Method() != history.MethodExecuteTx {
			continue
		}
		if op.Outcome != history.OK || op.Response == nil || len(op.Response.Results) == 0 || op.Response.Results[0].MatchedCount != 1 {
			return "", false
		}
		if tx.Outcome == history.OK {
			return StraddleCommitted, true
		}
		return tx.Reason, true
	}
	return "", false
}
