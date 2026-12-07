package exec

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Settlement is one settlement of a transaction, by a statement or by a
// structured Settlement of a batch: an ACK, a NAK, or a TERM of the receipt
// of a delivery, or a CANCEL of the receipt of a scheduled event.
type Settlement struct {
	// Action is statements.Ack, statements.Nak, statements.Term, or
	// statements.Cancel.
	Action  statements.Kind
	Receipt string
	// HasDelay and Delay are the DELAY of a NAK, and HasReason and Reason
	// the REASON of a NAK or a TERM.
	HasDelay  bool
	Delay     timeval.Interval
	HasReason bool
	Reason    string
}

// Settle gives tx the settlement s, which takes effect at the commit: a
// CANCEL as the statement CANCEL <receipt> cancels, and an ACK, a NAK, or a
// TERM as the statement settles.
func Settle(tx Txn, s Settlement) error {
	if s.Action == statements.Cancel {
		return cancelReceipt(tx, s.Receipt)
	}
	return settleReceipt(tx, s)
}

// settle runs the plan p of an ACK, a NAK, or a TERM, which settles as
// settleReceipt does. A NULL receipt fails with INVALID_VALUE. A NULL DELAY
// or REASON is no DELAY or REASON.
func (r *run) settle(p *plan.Settle, env *bind.Env) error {
	receipt, err := p.Receipt.Eval(nil, env)
	if err != nil {
		return err
	}
	if receipt.IsNull() {
		return dberr.New(reasons.InvalidValue, "the receipt is NULL; ACK, NAK, and TERM take the receipt of a delivery")
	}
	s := Settlement{Action: p.Action, Receipt: receipt.AsString()}
	if p.Delay != nil {
		v, err := p.Delay.Eval(nil, env)
		if err != nil {
			return err
		}
		if !v.IsNull() {
			s.HasDelay, s.Delay = true, v.AsInterval()
		}
	}
	if p.Reason != nil {
		v, err := p.Reason.Eval(nil, env)
		if err != nil {
			return err
		}
		if !v.IsNull() {
			s.HasReason, s.Reason = true, v.AsString()
		}
	}
	return settleReceipt(r.tx, s)
}

// settleReceipt gives tx the settlement s of the delivery that the receipt
// of s names: an ACK, a NAK, or a TERM. The settlement takes effect at the
// commit, where the Adjudicator checks that the delivery is still in
// progress, so it reads no key of the delivery.
//
// A DELAY outside the range from 0 to 24 hours, and a REASON longer than 1
// KiB, fail with INVALID_VALUE. A string that is not the receipt of a
// delivery of a Consumer that the catalog of tx has fails with
// RECEIPT_INVALID, and the receipt of an event of another tenant than the
// transaction with TENANT_MISMATCH, as receiptTenant says. The Stream of
// the settlement is the Stream of the Consumer, and neither the Stream of a
// Consumer nor the retention of a Stream changes, so the settlement counts
// in the writes of tx the most that it writes on that Stream.
func settleReceipt(tx Txn, s Settlement) error {
	switch {
	case s.HasDelay && (s.Delay.Micros() < 0 || s.Delay.Micros() > commitrequest.MaxNakDelayMicros):
		return dberr.New(reasons.InvalidValue, "the DELAY of the NAK is outside the range from 0 to 24 hours")
	case s.HasReason && len(s.Reason) > commitrequest.MaxReasonBytes:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the REASON has %d bytes, more than the limit of %d bytes", len(s.Reason), commitrequest.MaxReasonBytes))
	}
	rc, err := keyspace.DecodeReceipt(s.Receipt)
	switch {
	case err != nil:
		return dberr.New(reasons.ReceiptInvalid, "the receipt is not a receipt; ACK, NAK, and TERM take the receipt of a delivery")
	case rc.Kind != keyspace.ReceiptDelivery:
		return dberr.New(reasons.ReceiptInvalid, "the receipt is the receipt of a scheduled event, which CANCEL takes; ACK, NAK, and TERM take the receipt of a delivery")
	}
	if err := receiptTenant(tx, rc.Tenant); err != nil {
		return err
	}
	d, found, err := tx.Catalog().Descriptor(catalog.ObjectID(rc.ObjectID))
	if err != nil {
		return err
	}
	c, ok := d.(*catalog.Consumer)
	if !found || !ok {
		return receiptOfNoConsumer()
	}
	d, found, err = tx.Catalog().Descriptor(c.Stream)
	if err != nil {
		return err
	}
	stream, ok := d.(*catalog.Stream)
	if !found || !ok {
		return receiptOfNoConsumer()
	}
	tenant, has := rc.Tenant.ID()
	op := commitrequest.ConsumerSettle{
		Stream: logentry.StreamID(c.Stream), Consumer: rc.ObjectID, HasTenant: has, Tenant: tenant,
		EventID: rc.EventID, SeekEpoch: rc.SeekEpoch, Token: rc.Token,
		HasDelay: s.HasDelay, DelayMicros: s.Delay.Micros(), HasReason: s.HasReason, Reason: s.Reason,
	}
	switch s.Action {
	case statements.Ack:
		op.Action = commitrequest.SettleAck
	case statements.Nak:
		op.Action = commitrequest.SettleNak
	case statements.Term:
		op.Action = commitrequest.SettleTerm
	default:
		return fmt.Errorf("a settlement of a delivery has the action %s, which settles no delivery", s.Action)
	}
	return tx.Settle(op, stream.Retention == catalog.RetentionWorkQueue)
}

// receiptOfNoConsumer returns the RECEIPT_INVALID error of a receipt whose
// Consumer does not exist.
func receiptOfNoConsumer() error {
	return dberr.New(reasons.ReceiptInvalid, "the receipt names a delivery of a consumer that does not exist; the drop of a consumer makes the receipts of its deliveries invalid")
}
