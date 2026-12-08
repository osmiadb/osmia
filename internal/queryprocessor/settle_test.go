package queryprocessor

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The Adjudicator of these tests has no Consumers, so it finds no delivery
// in progress for any receipt: a settlement that the transaction takes
// fails at the commit with RECEIPT_INVALID. The tests of the deliveries
// themselves run on a node, in the conformance tests.

// settleEnv starts a leader with the Stream s, its Consumer w, the shared
// table rows, and the table notes of the tenants, and returns the leader
// and the object ID of w.
func settleEnv(t *testing.T) (*Processor, uint64) {
	t.Helper()
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s"), step("CREATE CONSUMER w ON s"), step("CREATE TABLE rows (id INT64, PRIMARY KEY (id))"), step(createNotes))
	return l, uint64(nameIn(t, lastState(t, e), catalog.PublicID, "w"))
}

// deliveryReceipt returns a receipt of a delivery to the Consumer consumer
// of an event of the tenant tn, or of no tenant for "".
func deliveryReceipt(t *testing.T, consumer uint64, tn string) string {
	t.Helper()
	return receiptOfKind(t, keyspace.ReceiptDelivery, consumer, tn)
}

// receiptOfKind returns a receipt of the kind kind that names the object
// object and an event of the tenant tn, or of no tenant for "".
func receiptOfKind(t *testing.T, kind keyspace.ReceiptKind, object uint64, tn string) string {
	t.Helper()
	r := keyspace.Receipt{Kind: kind, ObjectID: object, EventID: [16]byte{1}, SeekEpoch: 1, Token: 7}
	if tn != "" {
		r.Tenant = keyspace.ForTenant(tn)
	}
	s, err := keyspace.EncodeReceipt(r)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// wantFailure fails the test when err is not an error with the reason want
// and the metadata meta.
func wantFailure(t *testing.T, what string, err error, want reasons.Error, meta map[string]string) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != want {
		t.Errorf("%s = %v, want %s", what, err, want.Reason())
		return
	}
	if got := metadataOf(t, e); !maps.Equal(got, meta) {
		t.Errorf("%s has the metadata %v, want %v", what, got, meta)
	}
}

// rowCount returns the number of the rows of the tables rows and notes.
func rowCount(t *testing.T, l *Processor) uint64 {
	t.Helper()
	return query(t, l, "SELECT * FROM rows").Count + query(t, l, "SELECT * FROM notes").Count
}

// The statement checks its receipt, its DELAY, and its REASON, and the
// tenant of the receipt against the tenant of the transaction; the batch
// fails at the statement, and commits nothing. A settlement that passes its
// checks takes effect at the commit, where the Adjudicator finds no delivery
// in progress: the whole transaction fails with RECEIPT_INVALID, with no
// index, and writes no row.
func TestASettlementChecksItsPartsAndItsReceiptAtTheCommit(t *testing.T) {
	l, w := settleEnv(t)
	acme, err := tenant.Of(types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	scheduled := receiptIn(t, l, "EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' RETURNING receipt").AsString()
	none, ofAcme, ofOther, ofNoConsumer := deliveryReceipt(t, w, ""), deliveryReceipt(t, w, "acme"), deliveryReceipt(t, w, "other"), deliveryReceipt(t, w+1000, "")
	str, iv := types.StringValue, func(micros int64) types.Value {
		v, ok := timeval.IntervalFromMicros(micros)
		if !ok {
			t.Fatalf("no INTERVAL of %d microseconds", micros)
		}
		return types.IntervalValue(v)
	}
	const day = 24 * 60 * 60 * 1_000_000
	for _, c := range []struct {
		name string
		tn   tenant.ID
		st   Step
		// want is the reason of the failure, at the statement when
		// atStep, and at the commit otherwise.
		want   reasons.Error
		atStep bool
	}{
		{"an ACK of NULL", tenant.ID{}, step("ACK NULL"), reasons.InvalidValue, true},
		{"a NAK of a NULL parameter", tenant.ID{}, step("NAK ?", types.Null()), reasons.InvalidValue, true},
		{"an ACK of a string that is no receipt", tenant.ID{}, step("ACK 'r'"), reasons.ReceiptInvalid, true},
		{"an ACK of an empty string", tenant.ID{}, step("ACK ''"), reasons.ReceiptInvalid, true},
		{"an ACK of the receipt of a scheduled event", tenant.ID{}, step("ACK ?", str(scheduled)), reasons.ReceiptInvalid, true},
		{"an ACK of a receipt of a scheduled event that names the Consumer", tenant.ID{}, step("ACK ?", str(receiptOfKind(t, keyspace.ReceiptScheduled, w, ""))), reasons.ReceiptInvalid, true},
		{"a CANCEL of the receipt of a delivery", tenant.ID{}, step("CANCEL ?", str(none)), reasons.ReceiptInvalid, true},
		{"an ACK of a delivery of a Consumer that does not exist", tenant.ID{}, step("ACK ?", str(ofNoConsumer)), reasons.ReceiptInvalid, true},
		{"an ACK of an event of a tenant with no tenant ID", tenant.ID{}, step("ACK ?", str(ofAcme)), reasons.TenantMismatch, true},
		{"an ACK of an event with no tenant with a tenant ID", acme, step("ACK ?", str(none)), reasons.TenantMismatch, true},
		{"an ACK of an event of another tenant", acme, step("ACK ?", str(ofOther)), reasons.TenantMismatch, true},
		{"a NAK with a DELAY of -1 microsecond", tenant.ID{}, step("NAK ? DELAY ?", str(none), iv(-1)), reasons.InvalidValue, true},
		{"a NAK with a DELAY of 24 hours and 1 microsecond", tenant.ID{}, step("NAK ? DELAY ?", str(none), iv(day+1)), reasons.InvalidValue, true},
		{"a TERM with a REASON of 1025 bytes", tenant.ID{}, step("TERM ? REASON ?", str(none), str(strings.Repeat("r", 1025))), reasons.InvalidValue, true},
		{"a NAK with a REASON of 1025 bytes", tenant.ID{}, step("NAK ? REASON ?", str(none), str(strings.Repeat("r", 1025))), reasons.InvalidValue, true},
		{"an ACK", tenant.ID{}, step("ACK ?", str(none)), reasons.ReceiptInvalid, false},
		{"an ACK with the tenant of the receipt", acme, step("ACK ?", str(ofAcme)), reasons.ReceiptInvalid, false},
		{"a NAK with a DELAY of 0", tenant.ID{}, step("NAK ? DELAY ?", str(none), iv(0)), reasons.ReceiptInvalid, false},
		{"a NAK with a DELAY of 24 hours", tenant.ID{}, step("NAK ? DELAY ?", str(none), iv(day)), reasons.ReceiptInvalid, false},
		{"a NAK with a NULL DELAY and REASON", tenant.ID{}, step("NAK ? DELAY NULL REASON NULL", str(none)), reasons.ReceiptInvalid, false},
		{"a TERM with a REASON of 1024 bytes", tenant.ID{}, step("TERM ? REASON ?", str(none), str(strings.Repeat("r", 1024))), reasons.ReceiptInvalid, false},
		{"an ACK of a subquery", tenant.ID{}, step("ACK (SELECT CAST(? AS STRING))", str(none)), reasons.ReceiptInvalid, false},
	} {
		write := step("INSERT INTO rows (id) VALUES (1)")
		if _, ok := c.tn.Get(); ok {
			write = step("INSERT INTO notes (body) VALUES ('x')")
		}
		_, err := l.ExecuteTx(t.Context(), c.tn, []Step{write, c.st}, nil, nil)
		meta := map[string]string{}
		if c.atStep {
			meta["stepIndex"] = "1"
		}
		wantFailure(t, c.name, err, c.want, meta)
		if n := rowCount(t, l); n != 0 {
			t.Fatalf("after %s, the table has %d rows, want none", c.name, n)
		}
	}
}

// EXPLAIN of ACK, NAK, and TERM shows no read: the statement reads no key of
// the delivery. EXPLAIN does not run the statement, so it checks no value.
func TestExplainOfASettlement(t *testing.T) {
	l, _ := settleEnv(t)
	for _, st := range []Step{
		step("EXPLAIN ACK 'not a receipt'"),
		step("EXPLAIN NAK NULL DELAY INTERVAL '25 hours' REASON 'r'"),
		step("EXPLAIN TERM ? REASON NULL", types.StringValue("r")),
	} {
		if res := batch(t, l, st); res[0].Count != 0 {
			t.Errorf("%s = %v, want no row", st.SQL, res[0].Rows)
		}
	}
}

// One transaction names a receipt once, across its statements and its
// structured Settlements, whatever the actions: the second fails with
// INVALID_REQUEST at once, with the index of its part.
func TestATransactionNamesAReceiptOnce(t *testing.T) {
	l, w := settleEnv(t)
	r := deliveryReceipt(t, w, "")
	scheduled := receiptIn(t, l, "EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' RETURNING receipt").AsString()
	ack := exec.Settlement{Action: statements.Ack, Receipt: r}
	term := exec.Settlement{Action: statements.Term, Receipt: r, HasReason: true, Reason: "x"}
	cancel := exec.Settlement{Action: statements.Cancel, Receipt: scheduled}
	for _, c := range []struct {
		name string
		b    Batch
		meta map[string]string
	}{
		{"an ACK and a NAK", Batch{Steps: []Step{step("ACK ?", types.StringValue(r)), step("NAK ?", types.StringValue(r))}}, map[string]string{"stepIndex": "1"}},
		{"an ACK and a structured TERM", Batch{Steps: []Step{step("ACK ?", types.StringValue(r))}, Settlements: []exec.Settlement{term}}, map[string]string{"settlementIndex": "0"}},
		{"two structured settlements", Batch{Settlements: []exec.Settlement{ack, term}}, map[string]string{"settlementIndex": "1"}},
		{"a CANCEL and a structured Cancel", Batch{Steps: []Step{step("CANCEL ?", types.StringValue(scheduled))}, Settlements: []exec.Settlement{ack, cancel}}, map[string]string{"settlementIndex": "1"}},
	} {
		_, _, err := l.ExecuteBatch(t.Context(), c.b)
		wantFailure(t, c.name, err, reasons.InvalidRequest, c.meta)
	}
}

// The structured Settlements of a batch run after its statements, its
// structured AppendBatches, and its structured Emits, and an error of one
// has its index. A structured Cancel cancels a scheduled event as CANCEL
// does: a batch of a Cancel alone commits. A batch with DDL takes no
// structured Settlement.
func TestTheStructuredSettlementsOfABatch(t *testing.T) {
	l, w := settleEnv(t)
	emitNamed := "EMIT INTO s TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' RETURNING receipt"
	scheduled := receiptIn(t, l, emitNamed).AsString()
	named := Emit{Stream: "s", Type: "e", Name: "n", Visibility: exec.Visibility{Kind: bind.VisibleAfter, After: hour(t)}}
	cancel := exec.Settlement{Action: statements.Cancel, Receipt: scheduled}
	_, _, err := l.ExecuteBatch(t.Context(), Batch{Emits: []Emit{named}, Settlements: []exec.Settlement{cancel}})
	wantFailure(t, "a structured Emit of a name, and a structured Cancel of the event with the name", err, reasons.NamedEventExists, map[string]string{"emitIndex": "0"})
	for _, c := range []struct {
		name string
		b    Batch
		want reasons.Error
		meta map[string]string
	}{
		{"an ACK of the receipt of a scheduled event", Batch{Settlements: []exec.Settlement{{Action: statements.Ack, Receipt: scheduled}}}, reasons.ReceiptInvalid, map[string]string{"settlementIndex": "0"}},
		{"a Cancel of the receipt of a delivery", Batch{Settlements: []exec.Settlement{cancel, {Action: statements.Cancel, Receipt: deliveryReceipt(t, w, "")}}}, reasons.ReceiptInvalid, map[string]string{"settlementIndex": "1"}},
		{"a Cancel of an empty receipt", Batch{Settlements: []exec.Settlement{{Action: statements.Cancel}}}, reasons.ReceiptInvalid, map[string]string{"settlementIndex": "0"}},
		{"a settlement with DDL", Batch{Steps: []Step{step("CREATE TABLE t (id INT64, PRIMARY KEY (id))")}, Settlements: []exec.Settlement{cancel}}, reasons.InvalidRequest, map[string]string{"settlementIndex": "0"}},
	} {
		_, _, err := l.ExecuteBatch(t.Context(), c.b)
		wantFailure(t, c.name, err, c.want, c.meta)
	}
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{Settlements: []exec.Settlement{cancel}}); err != nil {
		t.Fatalf("a batch of a structured Cancel alone = %v", err)
	}
	if n := query(t, l, "SELECT * FROM scheduled_events(s)").Count; n != 0 {
		t.Errorf("after the Cancel, the Stream has %d scheduled events, want none", n)
	}
	if res := batch(t, l, step(emitNamed)); len(res[0].Rows) != 1 {
		t.Errorf("an EMIT of the name of the canceled event returned %v, want its receipt", res[0].Rows)
	}
}

// hour returns the INTERVAL of one hour.
func hour(t *testing.T) timeval.Interval {
	t.Helper()
	v, ok := timeval.IntervalFromMicros(60 * 60 * 1_000_000)
	if !ok {
		t.Fatal("no INTERVAL of one hour")
	}
	return v
}
