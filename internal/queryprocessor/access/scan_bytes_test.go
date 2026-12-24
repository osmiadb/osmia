package access

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestScannedBytesTablesAndLookaheadExclusion(t *testing.T) {
	tx := newPageMemTxn()
	setupAcct := pageStatement(t)
	tbl := pageTestTable(t)
	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10), types.StringValue("alpha-01")},
		{types.Int64Value(2), types.Int64Value(20), types.StringValue("bravo-02")},
		{types.Int64Value(3), types.Int64Value(30), types.StringValue("charlie-03")},
	} {
		row, err := codec.Encode(tbl, r)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, setupAcct, &tbl, "VALUES", rowwrite.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}

	var rawPKBytes uint64
	pkAcct := pageStatement(t)
	if err := Scan(source.TransactionalScan(tx, tx), pkAcct, tbl, Range{Key: catalog.PKKey()}, nil, nil, func(_ codec.Row, size int) (bool, error) {
		rawPKBytes += uint64(size)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if rawPKBytes == 0 || pkAcct.ScannedBytes() != rawPKBytes {
		t.Fatalf("Scan(PK) ScannedBytes=%d, want %d", pkAcct.ScannedBytes(), rawPKBytes)
	}

	revAcct := pageStatement(t)
	if err := ScanReverse(source.TransactionalScan(tx, tx), revAcct, tbl, Range{Key: catalog.PKKey()}, nil, nil, func(codec.Row, int) (bool, error) {
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if revAcct.ScannedBytes() != rawPKBytes {
		t.Errorf("ScanReverse(PK) ScannedBytes=%d, want %d", revAcct.ScannedBytes(), rawPKBytes)
	}

	pageAcct := pageStatement(t)
	pageRes, err := ScanPage(source.TransactionalScan(tx, tx), pageAcct, tbl, Range{Key: catalog.PKKey()}, nil, PageScanOptions{ScanLimit: UnlimitedPageScan()}, func(codec.Row, int) (PageAction, error) {
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if pageAcct.ScannedBytes() != uint64(pageRes.ScannedBytes) || pageAcct.ScannedBytes() != rawPKBytes {
		t.Errorf("ScanPage(PK) acct=%d res=%d want=%d", pageAcct.ScannedBytes(), pageRes.ScannedBytes, rawPKBytes)
	}

	// Lookahead after row 1 must not add row 2 bytes.
	lookAcct := pageStatement(t)
	lookRes, err := ScanPage(source.TransactionalScan(tx, tx), lookAcct, tbl, Range{Key: catalog.PKKey()}, nil, PageScanOptions{ScanLimit: UnlimitedPageScan()}, func(codec.Row, int) (PageAction, error) {
		return PageLookahead, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	stopAcct := pageStatement(t)
	stopRes, err := ScanPage(source.TransactionalScan(tx, tx), stopAcct, tbl, Range{Key: catalog.PKKey()}, nil, PageScanOptions{ScanLimit: UnlimitedPageScan()}, func(codec.Row, int) (PageAction, error) {
		return PageStop, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !lookRes.HasMore || lookAcct.ScannedBytes() != stopAcct.ScannedBytes() || lookAcct.ScannedBytes() != uint64(stopRes.ScannedBytes) {
		t.Errorf("ScanPage lookahead=%d (hasMore=%v) vs stop=%d (res=%d)", lookAcct.ScannedBytes(), lookRes.HasMore, stopAcct.ScannedBytes(), stopRes.ScannedBytes)
	}

	// Unique constraint: non-covering Scan matches ScanPage; covering Scan counts entry keys only.
	uqKey := catalog.UniqueKey(tbl.Def.Uniques[0].ID)
	uqScanAcct := pageStatement(t)
	if err := Scan(source.TransactionalScan(tx, tx), uqScanAcct, tbl, Range{Key: uqKey}, nil, nil, func(codec.Row, int) (bool, error) {
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	uqPageAcct := pageStatement(t)
	uqPageRes, err := ScanPage(source.TransactionalScan(tx, tx), uqPageAcct, tbl, Range{Key: uqKey}, nil, PageScanOptions{ScanLimit: UnlimitedPageScan()}, func(codec.Row, int) (PageAction, error) {
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if uqScanAcct.ScannedBytes() == 0 || uqScanAcct.ScannedBytes() != uqPageAcct.ScannedBytes() || uqPageAcct.ScannedBytes() != uint64(uqPageRes.ScannedBytes) {
		t.Errorf("Unique Scan=%d vs ScanPage=%d (res=%d)", uqScanAcct.ScannedBytes(), uqPageAcct.ScannedBytes(), uqPageRes.ScannedBytes)
	}
	var coverKeyBytes uint64
	coverAcct := pageStatement(t)
	if err := Scan(source.TransactionalScan(tx, tx), coverAcct, tbl, Range{Key: uqKey}, []int{1}, nil, func(_ codec.Row, size int) (bool, error) {
		coverKeyBytes += uint64(size)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if coverKeyBytes == 0 || coverAcct.ScannedBytes() != coverKeyBytes || coverAcct.ScannedBytes() >= uqScanAcct.ScannedBytes() {
		t.Errorf("covering unique Scan=%d want=%d (< %d)", coverAcct.ScannedBytes(), coverKeyBytes, uqScanAcct.ScannedBytes())
	}
}

func TestScannedBytesStreamsScheduledDLQUnsettledAndStatsViews(t *testing.T) {
	// Stream (visible): seq & emitted_at unpaginated match paginated, and lookahead excludes next event.
	stx, s := pageStream(t, keyspace.NoTenant(), 5, 10)
	seqAcct := pageStatement(t)
	if err := ScanStream(source.TransactionalEventScan(stx, stx), nil, seqAcct, s, StreamRange{}, func([]types.Value) error { return nil }); err != nil {
		t.Fatal(err)
	}
	timeAcct := pageStatement(t)
	if err := ScanStream(source.TransactionalEventScan(stx, stx), nil, timeAcct, s, StreamRange{Index: catalog.IndexEmittedAt}, func([]types.Value) error { return nil }); err != nil {
		t.Fatal(err)
	}
	spAcct := pageStatement(t)
	spRes, err := ScanStreamPage(source.TransactionalEventScan(stx, stx), nil, spAcct, s, StreamRange{}, StreamRange{Index: catalog.IndexEmittedAt}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if spAcct.ScannedBytes() == 0 || spAcct.ScannedBytes() != uint64(spRes.ScannedBytes) || seqAcct.ScannedBytes() != spAcct.ScannedBytes() || timeAcct.ScannedBytes() != spAcct.ScannedBytes() {
		t.Errorf("Stream scan bytes: seq=%d emitted=%d page=%d res=%d", seqAcct.ScannedBytes(), timeAcct.ScannedBytes(), spAcct.ScannedBytes(), spRes.ScannedBytes)
	}
	stLookAcct := pageStatement(t)
	stLookRes, err := ScanStreamPage(source.TransactionalEventScan(stx, stx), nil, stLookAcct, s, StreamRange{}, StreamRange{Index: catalog.IndexEmittedAt}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageLookahead, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	stStopAcct := pageStatement(t)
	if _, err := ScanStreamPage(source.TransactionalEventScan(stx, stx), nil, stStopAcct, s, StreamRange{}, StreamRange{Index: catalog.IndexEmittedAt}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageStop, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !stLookRes.HasMore || stLookAcct.ScannedBytes() != uint64(stLookRes.ScannedBytes) || stLookAcct.ScannedBytes() != stStopAcct.ScannedBytes() {
		t.Errorf("Stream lookahead acct=%d res=%+v stop=%d", stLookAcct.ScannedBytes(), stLookRes, stStopAcct.ScannedBytes())
	}

	// Scheduled events.
	schBase := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	scheduledStream(t, schBase, keyspace.NoTenant(), 100, 10)
	schTx := schedMemTxn{schBase}
	schAcct := pageStatement(t)
	if err := ScanScheduled(source.TransactionalEventScan(schTx, schTx), nil, schAcct, s, StreamRange{Index: catalog.IndexVisibleAt}, func([]types.Value) error { return nil }); err != nil {
		t.Fatal(err)
	}
	schPageAcct := pageStatement(t)
	schPageRes, err := ScanScheduledPage(source.TransactionalEventScan(schTx, schTx), nil, schPageAcct, s, StreamRange{}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if schAcct.ScannedBytes() == 0 || schAcct.ScannedBytes() != schPageAcct.ScannedBytes() || schPageAcct.ScannedBytes() != uint64(schPageRes.ScannedBytes) {
		t.Errorf("Scheduled scan bytes: unpag=%d page=%d res=%d", schAcct.ScannedBytes(), schPageAcct.ScannedBytes(), schPageRes.ScannedBytes)
	}
	schLookAcct := pageStatement(t)
	schLookRes, err := ScanScheduledPage(source.TransactionalEventScan(schTx, schTx), nil, schLookAcct, s, StreamRange{}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageLookahead, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	schStopAcct := pageStatement(t)
	if _, err := ScanScheduledPage(source.TransactionalEventScan(schTx, schTx), nil, schStopAcct, s, StreamRange{}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageStop, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !schLookRes.HasMore || schLookAcct.ScannedBytes() != uint64(schLookRes.ScannedBytes) || schLookAcct.ScannedBytes() != schStopAcct.ScannedBytes() {
		t.Errorf("Scheduled lookahead acct=%d res=%+v stop=%d", schLookAcct.ScannedBytes(), schLookRes, schStopAcct.ScannedBytes())
	}

	// DLQ (ScanDeadLetters, MatchDeadLetters, ScanDeadLetterPage + lookahead).
	dtx, d := newDLQTxn(t, 10, keyspace.NoTenant())
	dlqAcct := pageStatement(t)
	if err := ScanDeadLetters(source.TransactionalEventScan(dtx, dtx), nil, dlqAcct, d, false, keyspace.NoTenant(), DeadLetterRange{}, func([]types.Value) error { return nil }); err != nil {
		t.Fatal(err)
	}
	dlqMatchAcct := pageStatement(t)
	if err := MatchDeadLetters(source.TransactionalEventScan(dtx, dtx), nil, dlqMatchAcct, d, keyspace.NoTenant(), DeadLetterRange{}, func(commitrequest.DeadLetter, func() ([]types.Value, error)) (bool, error) {
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	dlqPageAcct := pageStatement(t)
	dlqPageRes, err := ScanDeadLetterPage(source.TransactionalEventScan(dtx, dtx), nil, dlqPageAcct, d, keyspace.NoTenant(), DeadLetterPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if dlqAcct.ScannedBytes() == 0 || dlqAcct.ScannedBytes() != dlqMatchAcct.ScannedBytes() || dlqAcct.ScannedBytes() != dlqPageAcct.ScannedBytes() || dlqPageAcct.ScannedBytes() != uint64(dlqPageRes.ScannedBytes) {
		t.Errorf("DLQ scan bytes: scan=%d match=%d page=%d res=%d", dlqAcct.ScannedBytes(), dlqMatchAcct.ScannedBytes(), dlqPageAcct.ScannedBytes(), dlqPageRes.ScannedBytes)
	}
	dlqLookAcct := pageStatement(t)
	dlqLookRes, err := ScanDeadLetterPage(source.TransactionalEventScan(dtx, dtx), nil, dlqLookAcct, d, keyspace.NoTenant(), DeadLetterPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageLookahead, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	dlqStopAcct := pageStatement(t)
	if _, err := ScanDeadLetterPage(source.TransactionalEventScan(dtx, dtx), nil, dlqStopAcct, d, keyspace.NoTenant(), DeadLetterPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageStop, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !dlqLookRes.HasMore || dlqLookAcct.ScannedBytes() != uint64(dlqLookRes.ScannedBytes) || dlqLookAcct.ScannedBytes() != dlqStopAcct.ScannedBytes() {
		t.Errorf("DLQ lookahead acct=%d res=%+v stop=%d", dlqLookAcct.ScannedBytes(), dlqLookRes, dlqStopAcct.ScannedBytes())
	}

	// Unsettled (unpaginated vs paginated + lookahead).
	es := unsettledModel(5)
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	utx, owner := newUnsettledTxn(t, es, kt)
	uAcct := pageStatement(t)
	uRes, err := ScanUnsettled(source.TransactionalEventScan(utx, utx), uAcct, owner, false, kt, UnsettledRange{AllStates: true}, UnsettledPageOptions{}, func([]types.Value, int) (PageAction, error) {
		return PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if uAcct.ScannedBytes() == 0 || uAcct.ScannedBytes() != uint64(uRes.ScannedBytes) {
		t.Errorf("Unsettled unpaginated acct=%d res=%d", uAcct.ScannedBytes(), uRes.ScannedBytes)
	}
	uLookAcct := pageStatement(t)
	uLookRes, err := ScanUnsettled(source.TransactionalEventScan(utx, utx), uLookAcct, owner, false, kt, UnsettledRange{AllStates: true}, UnsettledPageOptions{Paged: true, ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageLookahead, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	uStopAcct := pageStatement(t)
	if _, err := ScanUnsettled(source.TransactionalEventScan(utx, utx), uStopAcct, owner, false, kt, UnsettledRange{AllStates: true}, UnsettledPageOptions{Paged: true, ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageStop, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !uLookRes.HasMore || uLookAcct.ScannedBytes() != uint64(uLookRes.ScannedBytes) || uLookAcct.ScannedBytes() != uStopAcct.ScannedBytes() {
		t.Errorf("Unsettled lookahead acct=%d res=%+v stop=%d", uLookAcct.ScannedBytes(), uLookRes, uStopAcct.ScannedBytes())
	}

	// System-view stats helpers must report 0 scanned bytes.
	statsAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := ReadStreamTotals(stx.LookupRange, statsAcct, pageStreamID); err != nil {
		t.Fatal(err)
	}
	if err := ReadTenantStreamStats(stx.LookupRange, statsAcct, pageStreamID, tenant.Key{}, func(TenantStreamStats) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadConsumerTotals(dtx.LookupRange, statsAcct, dlqConsumerID); err != nil {
		t.Fatal(err)
	}
	if err := ReadConsumerTenants(dtx.LookupRange, statsAcct, dlqConsumerID, pageStreamID, tenant.Key{}, func(ConsumerTenant) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := ReadQueueTenants(dtx.LookupRange, statsAcct, dlqConsumerID, tenant.Key{}, func(QueueTenant) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := statsAcct.ScannedBytes(); got != 0 {
		t.Errorf("system-view stats helpers recorded ScannedBytes=%d, want 0", got)
	}
}
