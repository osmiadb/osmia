package access

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func putCompletedRecord(t *testing.T, tx *streamMemTxn, objID ids.ObjectID, kt keyspace.Tenant, eventID [16]byte, rec consumerkey.CompletedRecord) uint64 {
	t.Helper()
	recKey, err := consumerkey.CompletedRecordKey(objID, kt, eventID)
	if err != nil {
		t.Fatal(err)
	}
	recVal, err := consumerkey.EncodeCompletedRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	timeKey, err := consumerkey.CompletedByTimeKey(objID, kt, rec.CompletedAt, eventID)
	if err != nil {
		t.Fatal(err)
	}
	recBytes, err := consumerkey.CompletedRecordBytes(recKey, recVal)
	if err != nil {
		t.Fatal(err)
	}
	tx.keys[string(recKey)] = recVal
	tx.keys[string(timeKey)] = nil
	return recBytes
}

func newCompletedTestEvents(tenanted bool) *catalog.EventSchema {
	e := &catalog.EventSchema{}
	if tenanted {
		e.MaxColumnID = 1
		e.Columns = []catalog.Column{{ID: 1, Name: "ws", Type: typestest.Tenant(types.Of(types.String))}}
		e.TenantColumn = 1
		e.TenantType = typestest.TenantTypeID
	}
	return e
}

func TestScanCompletedOrderBoundsBytesAndZeroOCCReads(t *testing.T) {
	base := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	tx := noReadTxn{streamMemTxn: base, t: t}
	src := source.TransactionalEventScan(tx, tx)
	owner := CompletedOwner{ID: 77, Events: newCompletedTestEvents(false)}
	kt := keyspace.NoTenant()

	ev1 := [16]byte{15: 1}
	ev2 := [16]byte{15: 2}
	ev3 := [16]byte{15: 3}
	b1 := putCompletedRecord(t, base, owner.ID, kt, ev1, consumerkey.CompletedRecord{
		Seq: 10, CompletedAt: 1000, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1, LastError: opt.Some("prev"),
	})
	b2 := putCompletedRecord(t, base, owner.ID, kt, ev2, consumerkey.CompletedRecord{
		Seq: 20, CompletedAt: 2000, Outcome: consumerkey.CompletedOutcomeTerm, DeliverCount: 2, DeferCount: 1, RedriveCount: 1,
	})
	b3 := putCompletedRecord(t, base, owner.ID, kt, ev3, consumerkey.CompletedRecord{
		Seq: 30, CompletedAt: 2000, Outcome: consumerkey.CompletedOutcomeMaxDeliver, DeliverCount: 5,
	})
	// Shard-local keys must never leak into ScanCompleted.
	base.keys[string(consumerkey.CompletedShardCountsKey(owner.ID))] = mustEncodeCounts(t, 3, b1+b2+b3, 1000)

	// Full forward scan.
	acct := pageStatement(t)
	var gotSeqs []uint64
	var gotOutcomes []string
	var gotErrors []opt.Val[string]
	res, err := ScanCompleted(src, acct, owner, false, kt, FencedSet{}, CompletedTimeRange{}, CompletedPageOptions{}, func(values []types.Value, _ int) (PageAction, error) {
		if len(values) != 8 {
			t.Fatalf("got %d columns, want 8", len(values))
		}
		gotSeqs = append(gotSeqs, values[catalog.SeqColumn].AsUint64())
		gotOutcomes = append(gotOutcomes, values[catalog.CompletedOutcomeColumn].AsString())
		if values[catalog.CompletedLastErrorColumn].IsNull() {
			gotErrors = append(gotErrors, opt.None[string]())
		} else {
			gotErrors = append(gotErrors, opt.Some(values[catalog.CompletedLastErrorColumn].AsString()))
		}
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(gotSeqs, []uint64{10, 20, 30}) {
		t.Fatalf("forward seqs = %v, want [10 20 30]", gotSeqs)
	}
	if !slices.Equal(gotOutcomes, []string{"ACK", "TERM", "MAX_DELIVER"}) {
		t.Fatalf("forward outcomes = %v", gotOutcomes)
	}
	if !slices.Equal(gotErrors, []opt.Val[string]{opt.Some("prev"), opt.None[string](), opt.None[string]()}) {
		t.Fatalf("forward last_errors = %v", gotErrors)
	}
	wantBytes := int64(b1 + b2 + b3)
	if res.ScannedBytes != wantBytes || acct.ScannedBytes() != uint64(wantBytes) {
		t.Fatalf("scanned bytes = (res=%d, acct=%d), want %d", res.ScannedBytes, acct.ScannedBytes(), wantBytes)
	}

	// Reverse scan with time bound and exclusive boundary.
	revAcct := pageStatement(t)
	var revSeqs []uint64
	_, err = ScanCompleted(src, revAcct, owner, false, kt, FencedSet{}, CompletedTimeRange{
		TimeLower: opt.Some[ids.EpochMicros](1000),
		TimeUpper: opt.Some[ids.EpochMicros](2001),
		Reverse:   true,
		Boundary:  opt.Some(CompletedBoundary{At: 2000, ID: ev3, Inclusive: false}),
	}, CompletedPageOptions{}, func(values []types.Value, _ int) (PageAction, error) {
		revSeqs = append(revSeqs, values[catalog.SeqColumn].AsUint64())
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(revSeqs, []uint64{20, 10}) {
		t.Fatalf("reverse bounded seqs = %v, want [20 10]", revSeqs)
	}
	if revAcct.ScannedBytes() != b1+b2 {
		t.Fatalf("reverse scanned bytes = %d, want %d", revAcct.ScannedBytes(), b1+b2)
	}

	// Point lookup by _event_id, matching and missing.
	idAcct := pageStatement(t)
	var idSeqs []uint64
	_, err = ScanCompleted(src, idAcct, owner, false, kt, FencedSet{}, CompletedPointRange{
		EventID: ev2,
	}, CompletedPageOptions{}, func(values []types.Value, _ int) (PageAction, error) {
		idSeqs = append(idSeqs, values[catalog.SeqColumn].AsUint64())
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(idSeqs, []uint64{20}) || idAcct.ScannedBytes() != b2 {
		t.Fatalf("by event_id got seqs=%v bytes=%d, want [20] and %d", idSeqs, idAcct.ScannedBytes(), b2)
	}
	missAcct := pageStatement(t)
	var missCount int
	_, err = ScanCompleted(src, missAcct, owner, false, kt, FencedSet{}, CompletedPointRange{
		EventID: [16]byte{15: 99},
	}, CompletedPageOptions{}, func([]types.Value, int) (PageAction, error) {
		missCount++
		return PageContinue, nil
	})
	if err != nil || missCount != 0 || missAcct.ScannedBytes() != 0 {
		t.Fatalf("missing event_id got count=%d bytes=%d err=%v", missCount, missAcct.ScannedBytes(), err)
	}

	// Mid-scan error preserves ScannedBytes charged before failure.
	errAcct := pageStatement(t)
	errRes, err := ScanCompleted(src, errAcct, owner, false, kt, FencedSet{}, CompletedTimeRange{}, CompletedPageOptions{}, func(values []types.Value, _ int) (PageAction, error) {
		if values[catalog.SeqColumn].AsUint64() == 20 {
			return PageStop, errors.New("boom")
		}
		return PageContinue, nil
	})
	if err == nil {
		t.Fatal("expected callback error")
	}
	if errRes.ScannedBytes != int64(b1+b2) || errAcct.ScannedBytes() != b1+b2 {
		t.Fatalf("error scan bytes = (res=%d, acct=%d), want %d", errRes.ScannedBytes, errAcct.ScannedBytes(), b1+b2)
	}

	// ScanLimit cuts off before second record.
	limAcct := pageStatement(t)
	limRes, err := ScanCompleted(src, limAcct, owner, false, kt, FencedSet{}, CompletedTimeRange{}, CompletedPageOptions{
		Paged:     true,
		ScanLimit: mustBytesLimit(t, int64(b1)),
	}, func([]types.Value, int) (PageAction, error) {
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !limRes.HasMore || !limRes.CutOff || limRes.ScannedBytes != int64(b1) || limAcct.ScannedBytes() != b1 {
		t.Fatalf("limit scan result = (%+v, acct=%d), want HasMore/CutOff at %d bytes", limRes, limAcct.ScannedBytes(), b1)
	}
}

func TestScanCompletedCrossTenantAndFenced(t *testing.T) {
	base := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	owner := CompletedOwner{ID: 88, Events: newCompletedTestEvents(true)}
	acme := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	beta := keyspace.ForTenant(typestest.TenantTypeID, "beta")
	putCompletedRecord(t, base, owner.ID, acme, [16]byte{15: 1}, consumerkey.CompletedRecord{
		Seq: 1, CompletedAt: 100, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1,
	})
	putCompletedRecord(t, base, owner.ID, beta, [16]byte{15: 2}, consumerkey.CompletedRecord{
		Seq: 2, CompletedAt: 200, Outcome: consumerkey.CompletedOutcomeMaxDefer, DeliverCount: 1, DeferCount: 3,
	})
	base.keys[string(consumerkey.CompletedShardCountsKey(owner.ID))] = mustEncodeCounts(t, 2, 100, 100)
	fk, err := keyspace.TenantFenceKey(beta)
	if err != nil {
		t.Fatal(err)
	}
	base.keys[string(fk)] = keyspace.EncodeTenantFence(keyspace.TenantFence{})
	tx := noReadTxn{streamMemTxn: base, t: t}
	fenced := fencedOf(t, tx)
	src := source.TransactionalEventScan(tx, tx)
	acct := pageStatement(t)
	var got []string
	_, err = ScanCompleted(src, acct, owner, true, keyspace.Tenant{}, fenced, CompletedTimeRange{}, CompletedPageOptions{}, func(values []types.Value, _ int) (PageAction, error) {
		if len(values) != 9 {
			t.Fatalf("got %d columns, want 9 (8 system + tenant)", len(values))
		}
		got = append(got, values[8].AsString()+":"+values[catalog.CompletedOutcomeColumn].AsString())
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"acme:ACK"}) {
		t.Fatalf("cross-tenant fenced rows = %v, want [acme:ACK]", got)
	}
}

func TestScanCompletedRejectsCorruptOrMissingPrimaryRecord(t *testing.T) {
	base := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	owner := CompletedOwner{ID: 99, Events: newCompletedTestEvents(false)}
	kt := keyspace.NoTenant()
	tk, err := consumerkey.CompletedByTimeKey(owner.ID, kt, 500, [16]byte{15: 7})
	if err != nil {
		t.Fatal(err)
	}
	base.keys[string(tk)] = nil
	tx := noReadTxn{streamMemTxn: base, t: t}
	acct := pageStatement(t)
	if _, err := ScanCompleted(source.TransactionalEventScan(tx, tx), acct, owner, false, kt, FencedSet{}, CompletedTimeRange{}, CompletedPageOptions{}, func([]types.Value, int) (PageAction, error) {
		return PageContinue, nil
	}); err == nil {
		t.Fatal("expected error when 0x03 index entry lacks 0x02 primary record")
	}
}

func mustEncodeCounts(t *testing.T, count, size uint64, oldest ids.EpochMicros) []byte {
	t.Helper()
	b, err := consumerkey.EncodeCompletedCounts(consumerkey.CompletedCounts{
		Count: count, SizeBytes: size, OldestCompletedAt: opt.Some(oldest),
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}
