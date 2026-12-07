package txn

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

// The events of a transaction count in its writes: an event that takes the
// writes over their limit fails with TX_TOO_LARGE, the transaction fails,
// and it keeps no operation of the event. The account counts the events
// that it keeps.
func TestTheEventsOfATransactionCountInItsWrites(t *testing.T) {
	tx := New(newSnapshot(7), &counter{}, request(t))
	e := logentry.StreamEvent{Type: "e"}
	half := account.WritesMax / 2
	if i, err := tx.Emit(1, "public.s", e, half); err != nil || i != 0 {
		t.Fatalf("the first event = %d, %v, want the index 0", i, err)
	}
	if i, err := tx.Emit(1, "public.s", e, half); err != nil || i != 1 {
		t.Fatalf("the second event = %d, %v, want the index 1", i, err)
	}
	if err := tx.Recount(); err != nil {
		t.Errorf("after two events: %v", err)
	}
	_, err := tx.Emit(1, "public.s", e, 1)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.TxTooLarge {
		t.Fatalf("an event over the limit = %v, want TX_TOO_LARGE", err)
	}
	if tx.Emits() != 2 {
		t.Errorf("the transaction has %d events, want the 2 under the limit", tx.Emits())
	}
	if err := tx.Failed(); err == nil {
		t.Error("the transaction did not fail")
	}
}

// A read of the events of a Stream, of one tenant or of every tenant, has the
// kind stream_event and the ID of the Stream as its object, so that the
// reads of a request say which Streams they read.
func TestAReadOfTheEventsOfAStreamNamesTheStream(t *testing.T) {
	const stream = 0x1234
	bySeq, err := keyspace.StreamBySeqSpan(stream, keyspace.ForTenant("tenant-a"))
	if err != nil {
		t.Fatal(err)
	}
	name, err := keyspace.StreamSchedByNameKey(stream, keyspace.NoTenant(), "n")
	if err != nil {
		t.Fatal(err)
	}
	every := keyspace.StreamEventGroupSpan(stream)
	for _, r := range []Read{
		spanRead(0, 0, bySeq.Start, bySeq.End),
		spanRead(0, 0, every.Start, every.End),
		pointRead(0, 0, name),
	} {
		if r.Kind != keys.StreamEvent || r.Object != stream {
			t.Errorf("the read of %x has the kind %s and the object %d, want stream_event and %d", r.Lower, r.Kind.Name(), r.Object, stream)
		}
	}
	if r := spanRead(0, 0, keys.StreamEvent.Tag(), keys.StreamEvent.End()); r.Object != 0 {
		t.Errorf("the read of every Stream has the object %d, want 0", r.Object)
	}
}
