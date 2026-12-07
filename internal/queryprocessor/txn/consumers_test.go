package txn

import (
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// The settlements of a transaction are among its operations on the Streams,
// in the order of its statements, with no definition of their Streams. Each
// counts in the writes of the transaction, with its reason. A receipt that
// the transaction settled or canceled before fails with INVALID_REQUEST,
// whatever the action, and the transaction keeps no operation of it. Another
// token or another seek epoch of the same delivery is another receipt.
func TestTheSettlementsOfATransaction(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	ack := commitrequest.ConsumerSettle{Stream: 3, Consumer: 9, HasTenant: true, Tenant: "acme", EventID: [16]byte{1}, SeekEpoch: 2, Token: 5, Action: commitrequest.SettleAck}
	cancel := keyspace.Receipt{Kind: keyspace.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{1}, Token: 5, Tenant: keyspace.ForTenant("acme")}
	if _, err := tx.Emit(3, "public.s", logentry.StreamEvent{Type: "e"}, commitrequest.Schedule{}, 10); err != nil {
		t.Fatal(err)
	}
	if err := tx.Settle(ack); err != nil {
		t.Fatal(err)
	}
	if err := tx.Cancel(cancel); err != nil {
		t.Fatalf("a CANCEL of a scheduled event with the parts of a settled delivery = %v", err)
	}
	nak := ack
	nak.Action, nak.HasDelay, nak.DelayMicros, nak.HasReason, nak.Reason = commitrequest.SettleNak, true, 0, true, "timeout"
	wantReason(t, "a NAK of a receipt that an ACK settled", tx.Settle(nak), reasons.InvalidRequest)
	wantReason(t, "a second CANCEL of a receipt", tx.Cancel(cancel), reasons.InvalidRequest)
	term := ack
	term.Token++
	term.Action, term.HasReason, term.Reason = commitrequest.SettleTerm, true, strings.Repeat("r", commitrequest.MaxReasonBytes)
	if err := tx.Settle(term); err != nil {
		t.Fatalf("a TERM of another token of the delivery = %v", err)
	}
	epoch := ack
	epoch.SeekEpoch++
	if err := tx.Settle(epoch); err != nil {
		t.Fatalf("an ACK of another seek epoch of the delivery = %v", err)
	}
	if err := tx.Recount(); err != nil {
		t.Error(err)
	}
	ops, err := tx.buildStreamOps(tx.snapshot, singleStream{catalog.NewStream(3)})
	if err != nil {
		t.Fatal(err)
	}
	want := []commitrequest.StreamOp{
		commitrequest.StreamEmit{Stream: 3, Event: logentry.StreamEvent{Type: "e"}},
		ack,
		commitrequest.StreamCancel{Stream: 3, HasTenant: true, Tenant: "acme", EventID: [16]byte{1}, Token: 5},
		term,
		epoch,
	}
	if !reflect.DeepEqual(ops, want) {
		t.Errorf("the operations are %+v, want %+v", ops, want)
	}
}

// A settlement that takes the writes over their limit fails with
// TX_TOO_LARGE, and the transaction keeps no operation of it. Its reason
// counts in its size.
func TestASettlementCountsInTheWritesOfItsTransaction(t *testing.T) {
	ack := commitrequest.ConsumerSettle{Stream: 3, Consumer: 9, EventID: [16]byte{1}, Token: 5, Action: commitrequest.SettleAck}
	key, err := keyspace.ConsumerInflightKey(9, keyspace.NoTenant(), [16]byte{1})
	if err != nil {
		t.Fatal(err)
	}
	size := len(key) + 16
	for _, c := range []struct {
		name   string
		reason string
		fits   bool
	}{
		{"a settlement that fills the writes", "", true},
		{"a settlement one byte over the writes", "r", false},
	} {
		tx := New(newSnapshot(7), &counter{}, request(t))
		if _, err := tx.Emit(3, "public.s", logentry.StreamEvent{Type: "e"}, commitrequest.Schedule{}, account.WritesMax-size); err != nil {
			t.Fatal(err)
		}
		s := ack
		s.HasReason, s.Reason = c.reason != "", c.reason
		err := tx.Settle(s)
		switch {
		case c.fits && (err != nil || len(tx.streamOps) != 2):
			t.Errorf("%s = %v with %d operations, want no error and 2", c.name, err, len(tx.streamOps))
		case !c.fits:
			wantReason(t, c.name, err, reasons.TxTooLarge)
			if len(tx.streamOps) != 1 || len(tx.receipts) != 0 {
				t.Errorf("%s kept %d operations and %d receipts, want the event alone", c.name, len(tx.streamOps), len(tx.receipts))
			}
		}
		if err := tx.Recount(); c.fits && err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

// singleStream is a catalog with the Stream s alone.
type singleStream struct{ s *catalog.Stream }

func (c singleStream) Name(catalog.ObjectID, string) (catalog.NameTarget, bool, error) {
	return catalog.NameTarget{}, false, nil
}

func (c singleStream) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == c.s.ID {
		return c.s, true, nil
	}
	return nil, false, nil
}
