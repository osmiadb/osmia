package txn

import (
	"encoding/binary"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// A transaction keeps the settlements of its ACKs, NAKs, and TERMs among its
// operations on the Streams, in the order of its statements (streams.go).
// The Adjudicator of the shard applies each when it decides the commit, as
// it applies the settlement of the Settle RPC: on the state after the last
// entry, at the leader time of the entry, where a delivery whose ack_wait
// passed is no longer in progress. The commit fails with RECEIPT_INVALID
// when a settlement names no delivery in progress then. The transaction
// reads no key for a settlement, so a commit after its snapshot that
// settles, expires, or deletes the delivery is no conflict: it makes the
// receipt invalid, and the transaction fails at its commit.
//
// The CANCELs and the settlements of a transaction name each receipt once:
// one set holds the receipts of both, by the key of the scheduled event or
// of the delivery with the parts of the receipt that tell its issues apart.
// The two keys have different kinds, so the receipt of a scheduled event
// never equals the receipt of a delivery.

// Settle settles at the commit of t the delivery that s names, as the
// Adjudicator settles it for the Settle RPC, for a Consumer of a 'WORKQUEUE'
// Stream when workQueue is true. A settlement counts in the writes of t the
// most that the entry of the commit writes for it, as
// commitrequest.ConsumerSettle.MaxWrites says. Settle fails with
// INVALID_REQUEST when t settled or canceled the receipt before, and with
// TX_TOO_LARGE when the writes of t would grow over their limit.
func (t *Tx) Settle(s commitrequest.ConsumerSettle, workQueue bool) error {
	key, err := keyspace.ConsumerInflightKey(s.Consumer, eventTenant(s.HasTenant, s.Tenant), s.EventID)
	if err != nil {
		return err
	}
	size, err := s.MaxWrites(workQueue)
	if err != nil {
		return err
	}
	receipt := string(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(key, s.SeekEpoch), s.Token))
	if err := t.useReceipt(receipt, size); err != nil {
		return err
	}
	t.streamOps = append(t.streamOps, streamOp{kind: opSettle, settle: s})
	return nil
}

// useReceipt adds receipt, the key of a receipt, to the receipts that t
// settles or cancels, and counts size in the writes of t. It fails with
// INVALID_REQUEST when t named the receipt before, and with TX_TOO_LARGE
// when the writes would grow over their limit. Either way it adds nothing.
func (t *Tx) useReceipt(receipt string, size int) error {
	if _, ok := t.receipts[receipt]; ok {
		return dberr.New(reasons.InvalidRequest, "the transaction settles or cancels the same receipt twice; a transaction names a receipt once")
	}
	if err := t.acct.WriteOfSize(nil, size); err != nil {
		return err
	}
	if t.receipts == nil {
		t.receipts = map[string]struct{}{}
	}
	t.receipts[receipt] = struct{}{}
	t.streamBytes += int64(size)
	return nil
}
