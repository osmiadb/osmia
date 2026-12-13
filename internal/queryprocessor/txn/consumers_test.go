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
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// The settlements of a transaction are among its operations on the Streams,
// in the order of its statements, with no definition of their Streams. A
// receipt that
// the transaction settled or canceled before fails with INVALID_REQUEST,
// whatever the action, and the transaction keeps no operation of it. Another
// token or another seek epoch of the same delivery is another receipt.
func TestTheSettlementsOfATransaction(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	ack := commitrequest.ConsumerSettle{Stream: 3, Consumer: 9, HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "acme", EventID: [16]byte{1}, SeekEpoch: 2, Token: 5, Action: commitrequest.SettleAck}
	cancel := keyspace.Receipt{Kind: keyspace.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{1}, Token: 5, Tenant: keyspace.ForTenant(typestest.TenantTypeID, "acme")}
	if _, err := tx.Emit(3, "public.s", logentry.StreamEvent{Type: "e"}, commitrequest.Schedule{}, 10); err != nil {
		t.Fatal(err)
	}
	if err := tx.Settle(ack, false); err != nil {
		t.Fatal(err)
	}
	if err := tx.Cancel(cancel); err != nil {
		t.Fatalf("a CANCEL of a scheduled event with the parts of a settled delivery = %v", err)
	}
	nak := ack
	nak.Action, nak.HasDelay, nak.DelayMicros, nak.HasReason, nak.Reason = commitrequest.SettleNak, true, 0, true, "timeout"
	wantReason(t, "a NAK of a receipt that an ACK settled", tx.Settle(nak, false), reasons.InvalidRequest)
	wantReason(t, "a second CANCEL of a receipt", tx.Cancel(cancel), reasons.InvalidRequest)
	term := ack
	term.Token++
	term.Action, term.HasReason, term.Reason = commitrequest.SettleTerm, true, strings.Repeat("r", commitrequest.MaxReasonBytes)
	if err := tx.Settle(term, true); err != nil {
		t.Fatalf("a TERM of another token of the delivery = %v", err)
	}
	epoch := ack
	epoch.SeekEpoch++
	if err := tx.Settle(epoch, false); err != nil {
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
		commitrequest.StreamCancel{Stream: 3, HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "acme", EventID: [16]byte{1}, Token: 5},
		term,
		epoch,
	}
	if !reflect.DeepEqual(ops, want) {
		t.Errorf("the operations are %+v, want %+v", ops, want)
	}
}

// A settlement counts in the writes of its transaction the most that the
// entry of the commit writes for it, which depends on its action and on the
// retention of its Stream. A settlement that takes the writes over their
// limit fails with TX_TOO_LARGE, and the transaction keeps no operation of
// it.
func TestASettlementCountsInTheWritesOfItsTransaction(t *testing.T) {
	ack := commitrequest.ConsumerSettle{Stream: 3, Consumer: 9, HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "acme", EventID: [16]byte{1}, Token: 5, Action: commitrequest.SettleAck}
	term := ack
	term.Action = commitrequest.SettleTerm
	for _, c := range []struct {
		name      string
		s         commitrequest.ConsumerSettle
		workQueue bool
	}{
		{"an ACK", ack, false},
		{"an ACK on a 'WORKQUEUE' Stream", ack, true},
		{"a TERM", term, false},
	} {
		size, err := c.s.MaxWrites(c.workQueue)
		if err != nil {
			t.Fatal(err)
		}
		for _, room := range []int{size, size - 1} {
			tx := New(newSnapshot(7), &counter{}, request(t))
			if _, err := tx.Emit(3, "public.s", logentry.StreamEvent{Type: "e"}, commitrequest.Schedule{}, account.WritesMax-room); err != nil {
				t.Fatal(err)
			}
			err := tx.Settle(c.s, c.workQueue)
			switch {
			case room == size && (err != nil || len(tx.streamOps) != 2 || tx.acct.Writes() != account.WritesMax):
				t.Errorf("%s with %d bytes of room = %v with %d operations and %d bytes of writes, want no error, 2 operations, and %d bytes", c.name, room, err, len(tx.streamOps), tx.acct.Writes(), account.WritesMax)
			case room < size:
				wantReason(t, c.name+" over the writes", err, reasons.TxTooLarge)
				if len(tx.streamOps) != 1 || len(tx.receipts) != 0 {
					t.Errorf("%s over the writes kept %d operations and %d receipts, want the event alone", c.name, len(tx.streamOps), len(tx.receipts))
				}
			}
			if err := tx.Recount(); room == size && err != nil {
				t.Errorf("%s: %v", c.name, err)
			}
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

// A SEEK counts in the writes of its transaction what MaxWrites counts for
// it, and one that takes the writes over their limit fails with
// TX_TOO_LARGE and leaves no operation. The commit builds a SEEK of a
// Consumer that the catalog of the commit has, among the operations in the
// order of the statements, and fails with OBJECT_NOT_FOUND for a Consumer
// that it does not have.
func TestASeekCountsInTheWritesOfItsTransaction(t *testing.T) {
	seek := commitrequest.ConsumerSeek{Stream: 3, Consumer: 9, HasTenant: true, TenantTypeID: typestest.TenantTypeID, Tenant: "acme", To: commitrequest.SeekSeq, Seq: 7}
	size, err := seek.MaxWrites()
	if err != nil {
		t.Fatal(err)
	}
	for _, room := range []int{size, size - 1} {
		tx := New(newSnapshot(7), &counter{}, request(t))
		if _, err := tx.Emit(3, "public.s", logentry.StreamEvent{Type: "e"}, commitrequest.Schedule{}, account.WritesMax-room); err != nil {
			t.Fatal(err)
		}
		err := tx.Seek(seek, "public.c")
		if room < size {
			wantReason(t, "a SEEK over the writes", err, reasons.TxTooLarge)
			if len(tx.streamOps) != 1 {
				t.Errorf("a SEEK over the writes kept %d operations, want the event alone", len(tx.streamOps))
			}
			continue
		}
		if err != nil || tx.acct.Writes() != account.WritesMax {
			t.Fatalf("a SEEK with %d bytes of room = %v with %d bytes of writes, want no error and %d bytes", room, err, tx.acct.Writes(), account.WritesMax)
		}
		if err := tx.Recount(); err != nil {
			t.Error(err)
		}
		consumer := &catalog.Consumer{ID: 9, Stream: 3}
		ops, err := tx.buildStreamOps(tx.snapshot, withConsumer{singleStream{catalog.NewStream(3)}, consumer})
		if err != nil {
			t.Fatal(err)
		}
		if want := []commitrequest.StreamOp{commitrequest.StreamEmit{Stream: 3, Event: logentry.StreamEvent{Type: "e"}}, seek}; !reflect.DeepEqual(ops, want) {
			t.Errorf("the operations are %+v, want %+v", ops, want)
		}
		_, err = tx.buildStreamOps(tx.snapshot, singleStream{catalog.NewStream(3)})
		wantReason(t, "a SEEK of a dropped Consumer", err, reasons.ObjectNotFound)
	}
}

// withConsumer is the catalog c with the Consumer d too.
type withConsumer struct {
	singleStream
	d *catalog.Consumer
}

func (c withConsumer) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == c.d.ID {
		return c.d, true, nil
	}
	return c.singleStream.Descriptor(id)
}
