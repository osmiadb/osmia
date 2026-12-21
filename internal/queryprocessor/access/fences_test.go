package access

import (
	"bytes"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// putFences fences each tenant of idList of the tenant type typeID in tx,
// with a fence ID whose last byte is the position of the tenant in idList
// plus 1.
func putFences(t *testing.T, tx interface{ Put(key, value []byte) error }, typeID uint64, idList ...string) {
	t.Helper()
	for i, id := range idList {
		key, err := keyspace.TenantFenceKey(keyspace.ForTenant(ids.TenantTypeID(typeID), id))
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(key, keyspace.EncodeTenantFence(keyspace.TenantFence{FenceID: [16]byte{15: byte(i + 1)}})); err != nil {
			t.Fatal(err)
		}
	}
}

// fencedOf returns the fenced tenants of the tenant type of the tests in tx.
func fencedOf(t *testing.T, tx Reader) FencedSet {
	t.Helper()
	set, err := ReadFencedTenants(source.TransactionalScan(tx, tx), pageStatement(t), typestest.TenantTypeID, nil)
	if err != nil {
		t.Fatal(err)
	}
	return set
}

// ReadFencedTenants reads the fences of the tenants of one tenant type, in
// the order of their keys, with their fence IDs: every fence of the type,
// or the fences of a list of tenants. A tenant of another type, and a
// tenant ID that no key can hold, is not fenced. The read adds nothing to
// the reads of the transaction.
func TestReadFencedTenantsReadsTheFencesOfATenantType(t *testing.T) {
	tx := newPageMemTxn()
	putFences(t, tx, typestest.TenantTypeID, "b", "a", "c")
	putFences(t, tx, typestest.TenantTypeID+1, "a")
	all := fencedOf(t, tx)
	var keys [][]byte
	for _, f := range all.Tenants() {
		key, err := keyspace.TenantFenceKey(f.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
	}
	if all.Len() != 3 || !slices.IsSortedFunc(keys, bytes.Compare) {
		t.Fatalf("the fences of the type are %+v, want a, b, and c in the order of their keys", all.Tenants())
	}
	for id, last := range map[string]byte{"b": 1, "a": 2, "c": 3} {
		f, ok := all.Fence(id)
		if !ok || f.FenceID[15] != last || !all.Fenced(keyspace.ForTenant(typestest.TenantTypeID, id)) {
			t.Errorf("the fence of %s is %+v, %v, want the fence ID that ends in %d", id, f, ok, last)
		}
	}
	if all.Fenced(keyspace.ForTenant(typestest.TenantTypeID+1, "a")) || all.Fenced(keyspace.ForTenant(typestest.TenantTypeID, "d")) || all.Fenced(keyspace.NoTenant()) {
		t.Error("a tenant of another type, a tenant without a fence, or no tenant is fenced")
	}
	listed, err := ReadFencedTenants(source.TransactionalScan(tx, tx), pageStatement(t), typestest.TenantTypeID, []string{"c", "d", "c", "x\x00"})
	if err != nil {
		t.Fatal(err)
	}
	if listed.Len() != 1 || !listed.Fenced(keyspace.ForTenant(typestest.TenantTypeID, "c")) {
		t.Errorf("the fences of c, d, and an ID that no key holds are %+v, want the fence of c", listed.Tenants())
	}
	if len(tx.recordedRanges)+len(tx.recordedKeys) != 0 {
		t.Errorf("the reads of the fences recorded %x and %x, want nothing", tx.recordedRanges, tx.recordedKeys)
	}
}

// everyTenantStream returns the Stream of the tests with one visible event
// of each tenant of kts.
func everyTenantStream(t *testing.T, kts ...keyspace.Tenant) (*streamMemTxn, catalog.StreamRef) {
	t.Helper()
	tx := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	for i, kt := range kts {
		pos := uint64(i + 1)
		e := logentry.StreamEvent{Seq: 1, EmittedAt: 100, VisibleAt: 100, Payload: logentry.NewEventBytes(testPayload(t, kt, 20))}
		data, err := logentry.EncodeStreamEvent(e)
		if err != nil {
			t.Fatal(err)
		}
		tx.events[pos] = data
		bySeq, err := streamkey.StreamBySeqKey(pageStreamID, kt, 1)
		if err != nil {
			t.Fatal(err)
		}
		tx.keys[string(bySeq)] = streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: streamkey.StreamEventRef{Pos: ids.StreamPos(pos), Size: uint32(e.Size())}, EmittedAt: 100, VisibleAt: 100})
	}
	return tx, testRef()
}

// tenantOf returns the tenant ID of the values of an event whose columns
// of the event start at base.
func tenantOf(values []types.Value, base int) string {
	if v := values[testTenantColumn(base)]; !v.IsNull() {
		return v.AsString()
	}
	return "none"
}

// A read of every tenant leaves out the tenants of its FencedSet: the
// visible events, which it reads in the ranges between the fenced tenants,
// the scheduled events, the unsettled events by sequence number, by state,
// and by ordering key, and the DLQ. A read of one
// tenant has no FencedSet.
func TestAReadOfEveryTenantLeavesTheFencedTenantsOut(t *testing.T) {
	kt := func(id string) keyspace.Tenant { return keyspace.ForTenant(typestest.TenantTypeID, id) }
	idList := []string{"a", "b", "c", "d", "e"}
	var kts []keyspace.Tenant
	for _, id := range idList {
		kts = append(kts, kt(id))
	}
	tx, s := everyTenantStream(t, kts...)
	putFences(t, tx, typestest.TenantTypeID, "b", "d")
	var got []string
	if err := ScanStream(source.TransactionalEventScan(schedMemTxn{tx}, schedMemTxn{tx}), nil, pageStatement(t), s, StreamRange{Every: true, Fenced: fencedOf(t, tx)}, func(values []types.Value) error {
		got = append(got, tenantOf(values, len(catalog.EventSystemColumns())))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if !slices.Equal(got, []string{"a", "c", "e"}) {
		t.Errorf("the visible events of every tenant are of %v, want a, c, and e", got)
	}
	for _, id := range []string{"b", "d"} {
		span, err := streamkey.StreamEventSpan(pageStreamID, kt(id).Scope())
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range tx.recordedRanges {
			if bytes.Compare(r[0], span.End) < 0 && bytes.Compare(span.Start, r[1]) < 0 {
				t.Errorf("the read of every tenant read the range [%x, %x), which holds the events of the fenced tenant %s", r[0], r[1], id)
			}
		}
	}
	if len(tx.recordedRanges) != 3 {
		t.Errorf("the read of every tenant read %d ranges, want the 3 ranges around the 2 fenced tenants", len(tx.recordedRanges))
	}

	sched, ss := newScheduledTxn(t, 10, kt("a"), keyspace.NoTenant(), kt("b"))
	putFences(t, sched, typestest.TenantTypeID, "a")
	tenants := map[string]bool{}
	if err := ScanScheduled(source.TransactionalEventScan(sched, sched), nil, pageStatement(t), ss, StreamRange{Every: true, Fenced: fencedOf(t, sched)}, func(values []types.Value) error {
		tenants[tenantOf(values, catalog.ReceiptColumn+1)] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(tenants) != 1 || !tenants["b"] {
		t.Errorf("the scheduled events of every tenant are of %v, want b", tenants)
	}

	es := []modelEvent{{seq: 1, key: "k"}, {seq: 2, state: consumerkey.StateDelivering, due: 5, key: "k"}}
	un := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	putUnsettled(t, un, kt("acme"), 0, 1000, es)
	putUnsettled(t, un, kt("beta"), 1, 2000, es)
	putUnsettled(t, un, kt("cork"), 2, 3000, es)
	putFences(t, un, typestest.TenantTypeID, "beta")
	o := UnsettledOwner{ID: unsettledConsumerID, Stream: pageStreamID, Events: testEvents}
	fenced := fencedOf(t, un)
	for _, rng := range []UnsettledRange{
		{AllStates: true, Fenced: fenced},
		{Index: UnsettledByState, States: []consumerkey.ConsumerDeliveryState{consumerkey.StateDelivering}, Fenced: fenced},
		{Index: UnsettledByOrderingKey, OrderingKeys: []string{"k"}, AllStates: true, Fenced: fenced},
	} {
		events := map[string]int{}
		if _, err := ScanUnsettled(source.TransactionalEventScan(noReadTxn{streamMemTxn: un, t: t}, noReadTxn{streamMemTxn: un, t: t}), pageStatement(t), o, true, keyspace.Tenant{}, rng, UnsettledPageOptions{}, func(v []types.Value, _ int) (PageAction, error) {
			events[tenantOf(v, len(catalog.UnsettledSystemColumns()))]++
			return PageContinue, nil
		}); err != nil {
			t.Fatal(err)
		}
		want := 2
		if rng.Index == UnsettledByState {
			want = 1
		}
		if len(events) != 2 || events["acme"] != want || events["cork"] != want {
			t.Errorf("the unsettled events of every tenant by the index %d are of %v, want %d of acme and of cork", rng.Index, events, want)
		}
	}

	dlq, d := newDLQTxn(t, 10, kt("a"), kt("b"))
	putFences(t, dlq, typestest.TenantTypeID, "a")
	clear(tenants)
	if err := ScanDeadLetters(source.TransactionalEventScan(dlq, dlq), nil, pageStatement(t), d, true, keyspace.Tenant{}, DeadLetterRange{Fenced: fencedOf(t, dlq)}, func(values []types.Value) error {
		tenants[tenantOf(values, len(catalog.DeadLetterSystemColumns()))] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(tenants) != 1 || !tenants["b"] {
		t.Errorf("the DLQ of every tenant has the events of %v, want b", tenants)
	}
}
