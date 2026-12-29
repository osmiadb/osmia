package txn

import (
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// A transaction names each receipt once, whatever its kind and whatever the
// statement: a second name of a receipt fails with INVALID_REQUEST and adds
// nothing. Another token, another seek epoch, or another kind with the same
// parts is another receipt.
func TestATransactionNamesEachReceiptOnce(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	delivery := streamkey.Receipt{Kind: streamkey.ReceiptDelivery, ObjectID: 9, EventID: [16]byte{1}, SeekEpoch: 2, Token: streamkey.NewReceiptToken(5), Tenant: keyspace.ForTenant(typestest.TenantTypeID, "acme")}
	scheduled := delivery
	scheduled.Kind, scheduled.SeekEpoch = streamkey.ReceiptScheduled, 0
	token, epoch := delivery, delivery
	token.Token = streamkey.NewReceiptToken(token.Token.Raw() + 1)
	epoch.SeekEpoch++
	for _, r := range []streamkey.Receipt{delivery, scheduled, token, epoch} {
		if err := tx.NameReceipt(r); err != nil {
			t.Fatalf("the first name of the receipt %+v = %v", r, err)
		}
	}
	for _, r := range []streamkey.Receipt{delivery, scheduled} {
		wantReason(t, "a second name of a receipt", tx.NameReceipt(r), reasons.InvalidRequest)
	}
	if len(tx.events.receipts) != 4 {
		t.Errorf("the transaction holds %d receipts, want 4", len(tx.events.receipts))
	}
}

// The settlements of a transaction are among its operations on the Streams,
// in the order of its statements, with no definition of their Streams.
func TestTheSettlementsOfATransaction(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	ack := commitrequest.ConsumerSettle{Stream: 3, Consumer: 9, Tenant: keyspace.ForTenant(ids.TenantTypeID(typestest.TenantTypeID), "acme"), EventID: [16]byte{1}, SeekEpoch: 2, Token: 5, Action: commitrequest.SettleAck}
	cancel := streamkey.Receipt{Kind: streamkey.ReceiptScheduled, ObjectID: 3, EventID: [16]byte{1}, Token: streamkey.NewReceiptToken(5), Tenant: keyspace.ForTenant(typestest.TenantTypeID, "acme")}
	if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, 10); err != nil {
		t.Fatal(err)
	}
	if err := tx.Settle(ack); err != nil {
		t.Fatal(err)
	}
	target, err := commitrequest.NewReceiptTarget(commitrequest.ReceiptObjectStream, qualifiedIdent("public.s"))
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Cancel(cancel, target); err != nil {
		t.Fatal(err)
	}
	term := ack
	term.Token++
	term.Action, term.Reason = commitrequest.SettleTerm, opt.Some(strings.Repeat("r", commitrequest.MaxReasonBytes))
	if err := tx.Settle(term); err != nil {
		t.Fatal(err)
	}
	epoch := ack
	epoch.SeekEpoch++
	if err := tx.Settle(epoch); err != nil {
		t.Fatal(err)
	}
	if err := tx.Recount(); err != nil {
		t.Error(err)
	}
	ops, _, err := tx.buildStreamOps(tx.snaps.PostStep(), singleStream{catalog.NewStream(3)}, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []commitrequest.StreamOp{
		commitrequest.StreamEmit{Stream: 3, Name: qualifiedIdent("public.s"), Event: logentry.StreamEvent{CausedBy: [][16]byte{{1}}}},
		ack,
		commitrequest.StreamCancel{Stream: 3, Tenant: keyspace.ForTenant(ids.TenantTypeID(typestest.TenantTypeID), "acme"), EventID: [16]byte{1}, Token: 5, Target: target},
		term,
		epoch,
	}
	if !reflect.DeepEqual(ops, want) {
		t.Errorf("the operations are %+v, want %+v", ops, want)
	}
}

// A settlement counts in the writes of its transaction the most that the
// entry of the commit writes for it, which depends on its action. A
// settlement that takes the writes over their
// limit fails with TX_TOO_LARGE, and the transaction keeps no operation of
// it.
func TestASettlementCountsInTheWritesOfItsTransaction(t *testing.T) {
	ack := commitrequest.ConsumerSettle{Stream: 3, Consumer: 9, Tenant: keyspace.ForTenant(ids.TenantTypeID(typestest.TenantTypeID), "acme"), EventID: [16]byte{1}, Token: 5, Action: commitrequest.SettleAck}
	term := ack
	term.Action = commitrequest.SettleTerm
	for _, c := range []struct {
		name string
		s    commitrequest.ConsumerSettle
	}{
		{"an ACK", ack},
		{"a TERM", term},
	} {
		size, err := c.s.MaxWrites()
		if err != nil {
			t.Fatal(err)
		}
		// One Emit precedes Settle, so the settlement also pays causedByWireBytes.
		need := size + causedByWireBytes
		for _, room := range []int{need, need - 1} {
			tx := New(newSnapshot(7), &counter{}, request(t))
			if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, account.WritesMax-room); err != nil {
				t.Fatal(err)
			}
			err := tx.Settle(c.s)
			switch {
			case room == need && (err != nil || len(tx.events.ops) != 2 || tx.acct.Writes() != account.WritesMax):
				t.Errorf("%s with %d bytes of room = %v with %d operations and %d bytes of writes, want no error, 2 operations, and %d bytes", c.name, room, err, len(tx.events.ops), tx.acct.Writes(), account.WritesMax)
			case room < need:
				wantReason(t, c.name+" over the writes", err, reasons.TxTooLarge)
				if len(tx.events.ops) != 1 || tx.events.bytes != int64(account.WritesMax-room) {
					t.Errorf("%s over the writes kept %d operations and %d bytes of streams, want the event alone", c.name, len(tx.events.ops), tx.events.bytes)
				}
			}
			if err := tx.Recount(); room == need && err != nil {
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
	seek := commitrequest.ConsumerSeek{Stream: 3, Consumer: 9, Tenant: keyspace.ForTenant(ids.TenantTypeID(typestest.TenantTypeID), "acme"), To: commitrequest.SeekSeq, Seq: 7}
	size, err := seek.MaxWrites()
	if err != nil {
		t.Fatal(err)
	}
	for _, room := range []int{size, size - 1} {
		tx := New(newSnapshot(7), &counter{}, request(t))
		if _, err := tx.Emit(3, catalog.KindStream, "public.s", qualifiedIdent("public.s"), logentry.StreamEvent{}, commitrequest.Schedule{}, account.WritesMax-room); err != nil {
			t.Fatal(err)
		}
		err := tx.Seek(seek, "public.c", qualifiedIdent("public.c"))
		if room < size {
			wantReason(t, "a SEEK over the writes", err, reasons.TxTooLarge)
			if len(tx.events.ops) != 1 {
				t.Errorf("a SEEK over the writes kept %d operations, want the event alone", len(tx.events.ops))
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
		ops, _, err := tx.buildStreamOps(tx.snaps.PostStep(), withConsumer{singleStream{catalog.NewStream(3)}, consumer}, 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		if want := []commitrequest.StreamOp{commitrequest.StreamEmit{Stream: 3, Name: qualifiedIdent("public.s"), Event: logentry.StreamEvent{}}, seek}; !reflect.DeepEqual(ops, want) {
			t.Errorf("the operations are %+v, want %+v", ops, want)
		}
		_, _, err = tx.buildStreamOps(tx.snaps.PostStep(), singleStream{catalog.NewStream(3)}, 0, nil)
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
