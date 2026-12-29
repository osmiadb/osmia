package queryprocessor

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The Adjudicator of these tests has no Consumers, so it finds no delivery
// in progress for any receipt: a settlement that the transaction takes
// fails at the commit with RECEIPT_INVALID. The tests of the deliveries
// themselves run on a node, in the conformance tests.

// settleEnv starts a leader with the Stream s without TENANT KEY, its
// Consumer w, the Stream ts with TENANT KEY, its Consumer tw, the shared
// table rows, and the table notes of the tenants, and returns the leader and
// the object IDs of w and tw.
func settleEnv(t *testing.T) (*Processor, uint64, uint64) {
	t.Helper()
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE CONSUMER w ON s"), step("CREATE TABLE rows (id INT64, PRIMARY KEY (id))"), step(createTenantType), step(createNotes),
		step("CREATE STREAM ts (tn tk_string, type Nullable(STRING)) TENANT KEY (tn)"), step("CREATE CONSUMER tw ON ts"))
	st := lastState(t, e)
	return l, uint64(nameIn(t, st, catalog.PublicID, "w")), uint64(nameIn(t, st, catalog.PublicID, "tw"))
}

// deliveryReceipt returns a receipt of a delivery to the Consumer consumer
// of an event of the tenant tn, or of no tenant for the zero Key.
func deliveryReceipt(t *testing.T, consumer uint64, tn tenant.Key) string {
	t.Helper()
	return receiptOfKind(t, streamkey.ReceiptDelivery, consumer, tn)
}

// receiptOfKind returns a receipt of the kind kind that names the object
// object and an event of the tenant tn, or of no tenant for the zero Key.
func receiptOfKind(t *testing.T, kind streamkey.ReceiptKind, object uint64, tn tenant.Key) string {
	t.Helper()
	r := streamkey.Receipt{Kind: kind, ObjectID: ids.ObjectID(object), EventID: [16]byte{1}, SeekEpoch: 1, Token: streamkey.NewReceiptToken(7)}
	if id, ok := tn.Get(); ok {
		r.Tenant = keyspace.ForTenant(tn.TypeID(), id)
	}
	s, err := streamkey.EncodeReceipt(r)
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
	return uint64(len(query(t, l, "SELECT * FROM rows").Rows) + len(query(t, l, "CROSS TENANT SELECT * FROM notes").Rows))
}

// The statement checks its receipt, its DELAY, and its REASON, and the
// tenant of the receipt against the tenant of the transaction; the batch
// fails at the statement, and commits nothing. A settlement that passes its
// checks takes effect at the commit, where the Adjudicator finds no delivery
// in progress: the whole transaction fails with RECEIPT_INVALID, with no
// index, and writes no row.
func TestASettlementChecksItsPartsAndItsReceiptAtTheCommit(t *testing.T) {
	l, w, tw := settleEnv(t)
	acme, err := tkString(l, "acme")
	if err != nil {
		t.Fatal(err)
	}
	scheduled := receiptIn(t, l, "EMIT INTO s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt").AsString()
	other, err := tkString(l, "other")
	if err != nil {
		t.Fatal(err)
	}
	acmeOfOtherType, err := tenant.Parse(acme.TypeID()+1, "acme", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	none, ofAcme, ofOther, ofNoConsumer := deliveryReceipt(t, w, tenant.Key{}), deliveryReceipt(t, w, acme), deliveryReceipt(t, tw, other), deliveryReceipt(t, w+1000, tenant.Key{})
	twNone, twAcme := deliveryReceipt(t, tw, tenant.Key{}), deliveryReceipt(t, tw, acme)
	ofAcmeOfOtherType := deliveryReceipt(t, tw, acmeOfOtherType)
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
		tn   tenant.Key
		st   Step
		// want is the reason of the failure, with metadata meta.
		want reasons.Error
		meta map[string]string
	}{
		{"an ACK of NULL", tenant.Key{}, step("ACK ON w NULL"), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"a NAK of a NULL parameter", tenant.Key{}, step("NAK ON w $p1", types.Null()), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"an ACK of a string that is no receipt", tenant.Key{}, step("ACK ON w 'r'"), reasons.ReceiptInvalid, map[string]string{"stepIndex": "1", "objectType": "CONSUMER", "objectName": "public.w"}},
		{"an ACK of an empty string", tenant.Key{}, step("ACK ON w ''"), reasons.ReceiptInvalid, map[string]string{"stepIndex": "1", "objectType": "CONSUMER", "objectName": "public.w"}},
		{"an ACK of the receipt of a scheduled event", tenant.Key{}, step("ACK ON w $p1", str(scheduled)), reasons.ReceiptInvalid, map[string]string{"stepIndex": "1", "objectType": "CONSUMER", "objectName": "public.w"}},
		{"an ACK of a receipt of a scheduled event that names the Consumer", tenant.Key{}, step("ACK ON w $p1", str(receiptOfKind(t, streamkey.ReceiptScheduled, w, tenant.Key{}))), reasons.ReceiptInvalid, map[string]string{"stepIndex": "1", "objectType": "CONSUMER", "objectName": "public.w"}},
		{"a CANCEL of the receipt of a delivery", tenant.Key{}, step("CANCEL ON s RECEIPT $p1", str(none)), reasons.ReceiptInvalid, map[string]string{"stepIndex": "1", "objectType": "STREAM", "objectName": "public.s"}},
		{"an ACK of a delivery of another Consumer", tenant.Key{}, step("ACK ON w $p1", str(ofNoConsumer)), reasons.ReceiptInvalid, map[string]string{"stepIndex": "1", "objectType": "CONSUMER", "objectName": "public.w"}},
		{"a DEFER with a NULL DELAY", tenant.Key{}, step("DEFER ON w $p1 DELAY NULL", str(none)), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"a DEFER with a DELAY of 24 hours and 1 microsecond", tenant.Key{}, step("DEFER ON w $p1 DELAY $p2", str(none), iv(day+1)), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"a DEFER with a REASON of 1025 bytes", tenant.Key{}, step("DEFER ON w $p1 DELAY $p2 REASON $p3", str(none), iv(0), str(strings.Repeat("r", 1025))), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"a NAK with a bad DELAY of a string that is no receipt", tenant.Key{}, step("NAK ON w 'r' DELAY $p1", iv(-1)), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"a DEFER with a NULL DELAY of a NULL receipt", tenant.Key{}, step("DEFER ON w NULL DELAY NULL"), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"an ACK of an event of a tenant with no tenant ID", tenant.Key{}, step("ACK ON w $p1", str(ofAcme)), reasons.TenantMismatch, map[string]string{"stepIndex": "1"}},
		{"an ACK of an event with no tenant with a tenant ID", acme, step("ACK ON tw $p1", str(twNone)), reasons.TenantMismatch, map[string]string{"stepIndex": "1"}},
		{"an ACK of an event of another tenant", acme, step("ACK ON tw $p1", str(ofOther)), reasons.TenantMismatch, map[string]string{"stepIndex": "1"}},
		{"an ACK of an event of the same tenant ID of another tenant type", acme, step("ACK ON tw $p1", str(ofAcmeOfOtherType)), reasons.TenantMismatch, map[string]string{"stepIndex": "1"}},
		{"a CANCEL of a scheduled event of the same tenant ID of another tenant type", acme, step("CANCEL ON ts RECEIPT $p1", str(receiptOfKind(t, streamkey.ReceiptScheduled, 1, acmeOfOtherType))), reasons.TenantMismatch, map[string]string{"stepIndex": "1"}},
		{"an ACK on a target with no tenant with a tenant ID", acme, step("ACK ON w $p1", str(none)), reasons.InvalidRequest, map[string]string{"stepIndex": "1"}},
		{"an ACK on a target with TENANT KEY with no tenant ID", tenant.Key{}, step("ACK ON tw $p1", str(twNone)), reasons.InvalidRequest, map[string]string{"stepIndex": "1"}},
		{"a NAK with a DELAY of -1 microsecond", tenant.Key{}, step("NAK ON w $p1 DELAY $p2", str(none), iv(-1)), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"a NAK with a DELAY of 24 hours and 1 microsecond", tenant.Key{}, step("NAK ON w $p1 DELAY $p2", str(none), iv(day+1)), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"a TERM with a REASON of 1025 bytes", tenant.Key{}, step("TERM ON w $p1 REASON $p2", str(none), str(strings.Repeat("r", 1025))), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"a NAK with a REASON of 1025 bytes", tenant.Key{}, step("NAK ON w $p1 REASON $p2", str(none), str(strings.Repeat("r", 1025))), reasons.InvalidValue, map[string]string{"stepIndex": "1"}},
		{"an ACK", tenant.Key{}, step("ACK ON w $p1", str(none)), reasons.ReceiptInvalid, map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}},
		{"an ACK with the tenant of the receipt", acme, step("ACK ON tw $p1", str(twAcme)), reasons.ReceiptInvalid, map[string]string{"objectType": "CONSUMER", "objectName": "public.tw"}},
		{"a NAK with a DELAY of 0", tenant.Key{}, step("NAK ON w $p1 DELAY $p2", str(none), iv(0)), reasons.ReceiptInvalid, map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}},
		{"a NAK with a DELAY of 24 hours", tenant.Key{}, step("NAK ON w $p1 DELAY $p2", str(none), iv(day)), reasons.ReceiptInvalid, map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}},
		{"a NAK with a NULL DELAY and REASON", tenant.Key{}, step("NAK ON w $p1 DELAY NULL REASON NULL", str(none)), reasons.ReceiptInvalid, map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}},
		{"a DEFER with a DELAY of 24 hours", tenant.Key{}, step("DEFER ON w $p1 DELAY $p2 REASON NULL", str(none), iv(day)), reasons.ReceiptInvalid, map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}},
		{"a TERM with a REASON of 1024 bytes", tenant.Key{}, step("TERM ON w $p1 REASON $p2", str(none), str(strings.Repeat("r", 1024))), reasons.ReceiptInvalid, map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}},
		{"an ACK of a subquery", tenant.Key{}, step("ACK ON w (SELECT CAST($p1 AS STRING))", str(none)), reasons.ReceiptInvalid, map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}},
	} {
		write := step("INSERT INTO rows (id) VALUES (1)")
		if _, ok := c.tn.Get(); ok {
			write = step("INSERT INTO notes (body) VALUES ('x')")
		}
		_, err := executeTx(l, t.Context(), c.tn, []Step{write, c.st}, nil, nil)
		wantFailure(t, c.name, err, c.want, c.meta)
		if n := rowCount(t, l); n != 0 {
			t.Fatalf("after %s, the table has %d rows, want none", c.name, n)
		}
	}
}

// EXPLAIN of ACK, NAK, DEFER, and TERM shows no read: the statement reads no key of
// the delivery. EXPLAIN does not run the statement, so it checks no value.
func TestExplainOfASettlement(t *testing.T) {
	l, _, _ := settleEnv(t)
	for _, st := range []Step{
		step("EXPLAIN ACK ON w 'not a receipt'"),
		step("EXPLAIN NAK ON w NULL DELAY INTERVAL '25 hours' REASON 'r'"),
		step("EXPLAIN TERM ON w $p1 REASON NULL", types.StringValue("r")),
		step("EXPLAIN DEFER ON w 'r' DELAY NULL"),
	} {
		if res := batch(t, l, st); res[0].MatchedCount != opt.Some[uint64](0) {
			t.Errorf("%s = %v, want no row", st.SQL, res[0].Rows)
		}
	}
}

// One transaction names a receipt once across its statements, whatever the
// actions: the second fails with INVALID_REQUEST at once, with the index of
// its statement.
func TestATransactionNamesAReceiptOnce(t *testing.T) {
	l, w, _ := settleEnv(t)
	r := deliveryReceipt(t, w, tenant.Key{})
	scheduled := receiptIn(t, l, "EMIT INTO s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt").AsString()
	for _, c := range []struct {
		name string
		b    Batch
		meta map[string]string
	}{
		{"an ACK and a NAK", Batch{Steps: []Step{step("ACK ON w $p1", types.StringValue(r)), step("NAK ON w $p1", types.StringValue(r))}}, map[string]string{"stepIndex": "1"}},
		{"an ACK and a TERM", Batch{Steps: []Step{step("ACK ON w $p1", types.StringValue(r)), step("TERM ON w $p1 REASON 'x'", types.StringValue(r))}}, map[string]string{"stepIndex": "1"}},
		{"two CANCELs", Batch{Steps: []Step{step("CANCEL ON s RECEIPT $p1", types.StringValue(scheduled)), step("ACK ON w $p1", types.StringValue(r)), step("CANCEL ON s RECEIPT $p1", types.StringValue(scheduled))}}, map[string]string{"stepIndex": "2"}},
	} {
		c.b.Auth = DataBatch(internalcap.MintLoopbackDataTx())
		_, _, err := l.ExecuteBatch(t.Context(), c.b)
		wantFailure(t, c.name, err, reasons.InvalidRequest, c.meta)
	}
}
