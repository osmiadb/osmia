package access

import (
	"bytes"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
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
	if err := Scan(source.TransactionalScan(tx, tx), pkAcct, tbl, Range{Key: catalog.PKKey()}, nil, codec.Every(), nil, func(_ codec.Row, size int) (bool, error) {
		rawPKBytes += uint64(size)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if rawPKBytes == 0 || pkAcct.ScannedBytes() != rawPKBytes {
		t.Fatalf("Scan(PK) ScannedBytes=%d, want %d", pkAcct.ScannedBytes(), rawPKBytes)
	}

	revAcct := pageStatement(t)
	if err := ScanReverse(source.TransactionalScan(tx, tx), revAcct, tbl, Range{Key: catalog.PKKey()}, nil, codec.Every(), nil, func(codec.Row, int) (bool, error) {
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if revAcct.ScannedBytes() != rawPKBytes {
		t.Errorf("ScanReverse(PK) ScannedBytes=%d, want %d", revAcct.ScannedBytes(), rawPKBytes)
	}

	pageAcct := pageStatement(t)
	pageRes, err := ScanPage(source.TransactionalScan(tx, tx), pageAcct, tbl, Range{Key: catalog.PKKey()}, nil, PageScanOptions{Need: codec.Every(), ScanLimit: UnlimitedPageScan()}, func(codec.Row, int) (PageAction, error) {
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
	lookRes, err := ScanPage(source.TransactionalScan(tx, tx), lookAcct, tbl, Range{Key: catalog.PKKey()}, nil, PageScanOptions{Need: codec.Every(), ScanLimit: UnlimitedPageScan()}, func(codec.Row, int) (PageAction, error) {
		return PageLookahead, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	stopAcct := pageStatement(t)
	stopRes, err := ScanPage(source.TransactionalScan(tx, tx), stopAcct, tbl, Range{Key: catalog.PKKey()}, nil, PageScanOptions{Need: codec.Every(), ScanLimit: UnlimitedPageScan()}, func(codec.Row, int) (PageAction, error) {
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
	if err := Scan(source.TransactionalScan(tx, tx), uqScanAcct, tbl, Range{Key: uqKey}, nil, codec.Every(), nil, func(codec.Row, int) (bool, error) {
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	uqPageAcct := pageStatement(t)
	uqPageRes, err := ScanPage(source.TransactionalScan(tx, tx), uqPageAcct, tbl, Range{Key: uqKey}, nil, PageScanOptions{Need: codec.Every(), ScanLimit: UnlimitedPageScan()}, func(codec.Row, int) (PageAction, error) {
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
	if err := Scan(source.TransactionalScan(tx, tx), coverAcct, tbl, Range{Key: uqKey}, []int{1}, codec.Every(), nil, func(_ codec.Row, size int) (bool, error) {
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

func TestScannedBytesBitmapCrossLinkNoBitmapAndLazyLinks(t *testing.T) {
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)

	// 1. ScanCrossLinkPage and scanNoBitmapCrossLink (0-bitmap source with PK-prefix link).
	t.Run("CrossLinkPageAndNoBitmapCrossLink", func(t *testing.T) {
		projectsDef := catalog.NewTable(611)
		for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "name", Type: str}} {
			if _, err := projectsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := projectsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		nameIdx, err := projectsDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}
		msDef := catalog.NewTable(612)
		for _, c := range []catalog.Column{
			{Name: "project_id", Type: i64},
			{Name: "milestone_no", Type: i64},
			{Name: "payload", Type: str},
		} {
			if _, err := msDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := msDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		projects := codec.Table{TableRef: catalog.TableRef{Def: projectsDef}}
		ms := codec.Table{TableRef: catalog.TableRef{Def: msDef}}
		tx := newBitmapMemTxn()
		setupAcct := statement(t)
		if err := rowwrite.Apply(tx, setupAcct, &projects, "VALUES", rowwrite.Change{New: encoded(t, projects, []types.Value{types.Int64Value(1), types.StringValue("Alpha")})}); err != nil {
			t.Fatal(err)
		}
		for _, no := range []int64{1, 2} {
			if err := rowwrite.Apply(tx, setupAcct, &ms, "VALUES", rowwrite.Change{New: encoded(t, ms, []types.Value{types.Int64Value(1), types.Int64Value(no), types.StringValue("payload-data")})}); err != nil {
				t.Fatal(err)
			}
		}

		// ScanCrossLinkPage: acct.ScannedBytes() must equal exact res.ScannedBytes (> 0).
		pageAcct := statement(t)
		pageRes, err := ScanCrossLinkPage(source.TransactionalScan(tx, tx), pageAcct, ms, CrossLinkPageOptions{
			Need: codec.Every(),
			Hop: scanplan.LinkHop[codec.Table, catalog.ReadSource]{
				Link:     catalog.Link{Columns: []catalog.ColumnID{1}},
				Origin:   ms,
				Target:   projects,
				PKPrefix: true,
				Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 0, Access: scanplan.LinkColPKPrefix[catalog.ReadSource]{}}},
			},
			OrderIndexID: nameIdx,
			Desc:         false,
			NullsFirst:   false,
			PKDesc:       false,
			Reverse:      false,
			Boundary:     nil,
			OrderLower:   nil,
			OrderUpper:   nil,
			NullOrder:    NullOrderAll,
			Where:        nil,
			LazyLinks:    nil,
			OrderSource:  nil,
			RowSource:    nil,
			ScanLimit:    UnlimitedPageScan(),
			Want:         opt.None[uint64](),
			Residual:     false,
			Columnar:     nil,
		}, func(codec.Row, types.Value, int) (PageAction, error) {
			return PageContinue, nil
		})
		if err != nil {
			t.Fatalf("ScanCrossLinkPage: %v", err)
		}
		if pageRes.ScannedBytes <= 0 || pageAcct.ScannedBytes() != uint64(pageRes.ScannedBytes) {
			t.Errorf("ScanCrossLinkPage acct=%d res=%d, want equal and > 0", pageAcct.ScannedBytes(), pageRes.ScannedBytes)
		}

		// scanNoBitmapCrossLink (pullable small target): exact target bitmap + row_id_map + origin table_row bytes.
		noBM := statement(t)
		var originBytes uint64
		targetPred := EqPred{IndexID: nameIdx, Value: types.StringValue("Alpha")}
		evalRes, err := EvalBitmap(source.TransactionalScan(tx, tx), statement(t), projects, targetPred)
		if err != nil {
			t.Fatal(err)
		}
		defer evalRes.Release()
		var mapBytes uint64
		evalRes.Rows.ForEach(func(raw uint64) bool {
			mk, mkErr := tablekey.RowIdMapKey(projects.Def.ID, keyspace.NoTenant(), ids.RowID(raw))
			if mkErr != nil {
				t.Fatal(mkErr)
			}
			mapBytes += uint64(len(mk) + len(tx.keys[string(mk)]))
			return true
		})
		if err := ScanBitmap(source.TransactionalScan(tx, tx), noBM, ms, BitmapScanOptions{
			Need: codec.Every(),
			LazyLinks: []AdaptiveLinkPred{{
				Link: BitmapLinkExpr{
					Hops: []scanplan.LinkHop[codec.Table, catalog.ReadSource]{{
						Origin:   ms,
						Target:   projects,
						PKPrefix: true,
						Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 0, Access: scanplan.LinkColPKPrefix[catalog.ReadSource]{}}},
					}},
					Target: BitmapTargetPred{Expr: targetPred},
				},
			}},
		}, func(_ codec.Row, size int) (bool, error) {
			originBytes += uint64(size)
			return true, nil
		}); err != nil {
			t.Fatalf("ScanBitmap no-bitmap cross-link: %v", err)
		}
		wantNoBM := uint64(evalRes.ScannedBytes) + mapBytes + originBytes
		if originBytes == 0 || noBM.ScannedBytes() != wantNoBM {
			t.Errorf("scanNoBitmapCrossLink ScannedBytes=%d, want %d (target=%d map=%d origin=%d)", noBM.ScannedBytes(), wantNoBM, evalRes.ScannedBytes, mapBytes, originBytes)
		}
	})

	// 2. ScanBitmapPage and all ScanBitmap lazy-link sub-paths.
	t.Run("BitmapPageAndLazyLinkSubPaths", func(t *testing.T) {
		targetsDef := catalog.NewTable(613)
		for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "flag", Type: i64}} {
			if _, err := targetsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		flagIdx, err := targetsDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}

		itemsDef := catalog.NewTable(614)
		for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "target_id", Type: i64}, {Name: "grp", Type: i64}} {
			if _, err := itemsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := itemsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		tidIdx, err := itemsDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}
		grpIdx, err := itemsDef.AddIndex(3)
		if err != nil {
			t.Fatal(err)
		}

		pkItemsDef := catalog.NewTable(615)
		for _, c := range []catalog.Column{{Name: "target_id", Type: i64}, {Name: "seq", Type: i64}, {Name: "grp", Type: i64}} {
			if _, err := pkItemsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := pkItemsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		if _, err := pkItemsDef.AddIndex(3); err != nil {
			t.Fatal(err)
		}

		targets := codec.Table{TableRef: catalog.TableRef{Def: targetsDef}}
		items := codec.Table{TableRef: catalog.TableRef{Def: itemsDef}}
		pkItems := codec.Table{TableRef: catalog.TableRef{Def: pkItemsDef}}
		tx := newBitmapMemTxn()
		setupAcct := statement(t)

		// Seed 1030 matching targets (flag=1) so lazy probes trigger (|B_target| > 1024),
		// plus 1 non-matching target (2000, flag=0).
		for i := int64(1); i <= 1030; i++ {
			if err := rowwrite.Apply(tx, setupAcct, &targets, "VALUES", rowwrite.Change{New: encoded(t, targets, []types.Value{types.Int64Value(i), types.Int64Value(1)})}); err != nil {
				t.Fatal(err)
			}
		}
		if err := rowwrite.Apply(tx, setupAcct, &targets, "VALUES", rowwrite.Change{New: encoded(t, targets, []types.Value{types.Int64Value(2000), types.Int64Value(0)})}); err != nil {
			t.Fatal(err)
		}
		for _, r := range [][]types.Value{
			{types.Int64Value(1), types.Int64Value(2000), types.Int64Value(1)},
			{types.Int64Value(2), types.Int64Value(1), types.Int64Value(1)},
			{types.Int64Value(3), types.Int64Value(2), types.Int64Value(1)},
		} {
			if err := rowwrite.Apply(tx, setupAcct, &items, "VALUES", rowwrite.Change{New: encoded(t, items, r)}); err != nil {
				t.Fatal(err)
			}
			if err := rowwrite.Apply(tx, setupAcct, &pkItems, "VALUES", rowwrite.Change{New: encoded(t, pkItems, []types.Value{r[1], r[0], r[2]})}); err != nil {
				t.Fatal(err)
			}
		}

		// ScanBitmapPage: acct.ScannedBytes() equals res.ScannedBytes.
		bmPageAcct := statement(t)
		bmPageRes, err := ScanBitmapPage(source.TransactionalScan(tx, tx), bmPageAcct, items, BitmapPageOptions{
			Need:           codec.Every(),
			OrderIndexID:   grpIdx,
			Desc:           false,
			NullsFirst:     false,
			PKDesc:         false,
			Reverse:        false,
			Boundary:       nil,
			OrderLower:     nil,
			OrderUpper:     nil,
			NullOrder:      NullOrderAll,
			Where:          nil,
			LazyLinks:      nil,
			OrderSource:    nil,
			RowSource:      nil,
			ScanLimit:      UnlimitedPageScan(),
			Want:           opt.None[uint64](),
			Residual:       false,
			Columnar:       nil,
			ThenBy:         nil,
			ExtraNullWhere: nil,
			Columns:        nil,
		}, func(codec.Row, int) (PageAction, error) {
			return PageContinue, nil
		})
		if err != nil {
			t.Fatalf("ScanBitmapPage: %v", err)
		}
		if bmPageRes.ScannedBytes <= 0 || bmPageAcct.ScannedBytes() != uint64(bmPageRes.ScannedBytes) {
			t.Errorf("ScanBitmapPage acct=%d res=%d, want equal and > 0", bmPageAcct.ScannedBytes(), bmPageRes.ScannedBytes)
		}

		lazyItemPred := AdaptiveLinkPred{
			Link: BitmapLinkExpr{
				Hops: []scanplan.LinkHop[codec.Table, catalog.ReadSource]{{
					Origin: items,
					Target: targets,
					Cols:   []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 1, Access: scanplan.LinkColIndex[catalog.ReadSource]{IndexID: tidIdx}}},
				}},
				Target: BitmapTargetPred{Expr: EqPred{IndexID: flagIdx, Value: types.Int64Value(1)}},
			},
		}
		lazyPKPred := AdaptiveLinkPred{
			Link: BitmapLinkExpr{
				Hops: []scanplan.LinkHop[codec.Table, catalog.ReadSource]{{
					Origin:   pkItems,
					Target:   targets,
					PKPrefix: true,
					Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 0, Access: scanplan.LinkColPKPrefix[catalog.ReadSource]{}}},
				}},
				Target: BitmapTargetPred{Expr: EqPred{IndexID: flagIdx, Value: types.Int64Value(1)}},
			},
		}

		// Measure target flag=1 bitmap evaluation bytes once.
		targetEval, err := EvalBitmap(source.TransactionalScan(tx, tx), statement(t), targets, EqPred{IndexID: flagIdx, Value: types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		defer targetEval.Release()
		flagBMBytes := uint64(targetEval.ScannedBytes)

		// Helper for reverse/forward bitmap + target point bytes.
		revBytes := func(tbl codec.Table, idx catalog.IndexID, rowID uint64) uint64 {
			rk, err := tablekey.BitmapReverseKey(tbl.Def.ID, idx, keyspace.NoTenant(), ids.RowID(rowID))
			if err != nil {
				t.Fatal(err)
			}
			v, ok := tx.keys[string(rk)]
			if !ok {
				t.Fatalf("missing reverse key %x", rk)
			}
			return uint64(len(rk) + len(v))
		}
		mapAndRowBytes := func(tbl codec.Table, rowID uint64) uint64 {
			mk, err := tablekey.RowIdMapKey(tbl.Def.ID, keyspace.NoTenant(), ids.RowID(rowID))
			if err != nil {
				t.Fatal(err)
			}
			pk := tx.keys[string(mk)]
			rp, err := tablekey.TableRowPrefix(tbl.Def.ID, keyspace.NoTenant())
			if err != nil {
				t.Fatal(err)
			}
			rk := append(rp, pk...)
			return uint64(len(mk) + len(pk) + len(rk) + len(tx.keys[string(rk)]))
		}
		targetRowBytes := func(targetID, flag int64) uint64 {
			pk := encoded(t, targets, []types.Value{types.Int64Value(targetID), types.Int64Value(flag)}).Key()
			return uint64(len(pk) + len(tx.keys[string(pk)]))
		}
		fwdBytes := func(tbl codec.Table, idx catalog.IndexID) uint64 {
			sp, err := tablekey.BitmapForwardRangeSpan(tbl.Def.ID, idx, keyspace.NoTenant(), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			var sum uint64
			if err := tx.LookupRange(sp.Start, sp.End, func(k, v []byte) error {
				sum += uint64(len(k) + len(v))
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			return sum
		}

		// (a) local bitmap filter paired with a lazy cross-link probe.
		localEval, err := EvalBitmap(source.TransactionalScan(tx, tx), statement(t), items, EqPred{IndexID: grpIdx, Value: types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		defer localEval.Release()
		localAcct := statement(t)
		var localEmit int
		if err := ScanBitmap(source.TransactionalScan(tx, tx), localAcct, items, BitmapScanOptions{
			Need:      codec.Every(),
			Where:     EqPred{IndexID: grpIdx, Value: types.Int64Value(1)},
			LazyLinks: []AdaptiveLinkPred{lazyItemPred},
		}, func(codec.Row, int) (bool, error) {
			localEmit++
			return true, nil
		}); err != nil {
			t.Fatalf("ScanBitmap local+lazy: %v", err)
		}
		wantLocal := uint64(localEval.ScannedBytes) + flagBMBytes +
			revBytes(items, tidIdx, 1) + revBytes(items, tidIdx, 2) + revBytes(items, tidIdx, 3) +
			targetRowBytes(2000, 0) + targetRowBytes(1, 1) + targetRowBytes(2, 1) +
			mapAndRowBytes(items, 2) + mapAndRowBytes(items, 3)
		if localEmit != 2 || localAcct.ScannedBytes() != wantLocal {
			t.Errorf("local+lazy emit=%d acct=%d, want 2 and exact %d", localEmit, localAcct.ScannedBytes(), wantLocal)
		}

		// (b) no local bitmap filter with a PK-prefix lazy cross-link probe.
		pkLazyAcct := statement(t)
		var pkRowsBytes uint64
		var pkEmit int
		if err := ScanBitmap(source.TransactionalScan(tx, tx), pkLazyAcct, pkItems, BitmapScanOptions{
			Need:      codec.Every(),
			LazyLinks: []AdaptiveLinkPred{lazyPKPred},
		}, func(_ codec.Row, size int) (bool, error) {
			pkEmit++
			pkRowsBytes += uint64(size)
			return true, nil
		}); err != nil {
			t.Fatalf("ScanBitmap PKPrefix lazy: %v", err)
		}
		var allPKRowBytes uint64
		pkSp, err := tablekey.TableRowSpan(pkItems.Def.ID, keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.LookupRange(pkSp.Start, pkSp.End, func(k, v []byte) error {
			allPKRowBytes += uint64(len(k) + len(v))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		wantPK := flagBMBytes + allPKRowBytes +
			targetRowBytes(1, 1) + targetRowBytes(2, 1) + targetRowBytes(2000, 0)
		if pkEmit != 2 || pkRowsBytes == 0 || pkLazyAcct.ScannedBytes() != wantPK {
			t.Errorf("PKPrefix lazy emit=%d acct=%d, want 2 and exact %d", pkEmit, pkLazyAcct.ScannedBytes(), wantPK)
		}

		// (c) no local bitmap filter with a forward-index lazy probe and a second lazy probe.
		fwdLazyAcct := statement(t)
		var fwdEmit int
		if err := ScanBitmap(source.TransactionalScan(tx, tx), fwdLazyAcct, items, BitmapScanOptions{
			Need:      codec.Every(),
			LazyLinks: []AdaptiveLinkPred{lazyItemPred, lazyItemPred},
		}, func(codec.Row, int) (bool, error) {
			fwdEmit++
			return true, nil
		}); err != nil {
			t.Fatalf("ScanBitmap fwd lazy: %v", err)
		}
		fwdIdxBytes := fwdBytes(items, tidIdx)
		wantFwd := 2*flagBMBytes + fwdIdxBytes +
			targetRowBytes(1, 1) + targetRowBytes(2, 1) + targetRowBytes(2000, 0) +
			revBytes(items, tidIdx, 2) + revBytes(items, tidIdx, 3) +
			targetRowBytes(1, 1) + targetRowBytes(2, 1) +
			mapAndRowBytes(items, 2) + mapAndRowBytes(items, 3)
		if fwdEmit != 2 || fwdLazyAcct.ScannedBytes() != wantFwd {
			t.Errorf("fwd lazy emit=%d acct=%d, want 2 and exact %d", fwdEmit, fwdLazyAcct.ScannedBytes(), wantFwd)
		}

		// (d) a read of the target of a lazy link fails after the read of the
		// bitmap of WHERE: each scan counts the bytes of that bitmap.
		flagSpan, err := tablekey.BitmapForwardRangeSpan(targets.Def.ID, flagIdx, keyspace.NoTenant(), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		failing := failingSpanTxn{bitmapMemTxn: tx, span: flagSpan, err: errors.New("boom")}
		where := EqPred{IndexID: grpIdx, Value: types.Int64Value(1)}
		links := []AdaptiveLinkPred{lazyItemPred}
		whereBytes := uint64(localEval.ScannedBytes)
		noRow := func(codec.Row, int) (PageAction, error) { return PageContinue, nil }
		for _, c := range []struct {
			name string
			// scan returns the bytes of its result, when it has one.
			scan func(acct *account.Statement) (opt.Val[int64], error)
		}{
			{"ScanPage", func(acct *account.Statement) (opt.Val[int64], error) {
				res, err := ScanPage(source.TransactionalScan(failing, failing), acct, items, Range{Key: catalog.PKKey()}, nil, PageScanOptions{Need: codec.Every(), Where: where, LazyLinks: links, ScanLimit: UnlimitedPageScan()}, noRow)
				return opt.Some(res.ScannedBytes), err
			}},
			{"ScanBitmapPage", func(acct *account.Statement) (opt.Val[int64], error) {
				res, err := ScanBitmapPage(source.TransactionalScan(failing, failing), acct, items, BitmapPageOptions{
					OrderPageOptions: OrderPageOptions{
						Need:         codec.Every(),
						OrderIndexID: grpIdx,
						Desc:         false,
						NullsFirst:   false,
						PKDesc:       false,
						Reverse:      false,
						Boundary:     nil,
						OrderLower:   nil,
						OrderUpper:   nil,
						NullOrder:    NullOrderAll,
						Where:        where,
						LazyLinks:    links,
						OrderSource:  nil,
						RowSource:    nil,
						ScanLimit:    UnlimitedPageScan(),
						Want:         opt.None[uint64](),
						Residual:     false,
						Columnar:     nil,
					},
					ThenBy:         nil,
					ExtraNullWhere: nil,
					Columns:        nil,
				}, noRow)
				return opt.Some(res.ScannedBytes), err
			}},
			{"ScanCrossLinkPage", func(acct *account.Statement) (opt.Val[int64], error) {
				res, err := ScanCrossLinkPage(source.TransactionalScan(failing, failing), acct, items, CrossLinkPageOptions{
					OrderPageOptions: OrderPageOptions{
						Need:         codec.Every(),
						OrderIndexID: flagIdx,
						Desc:         false,
						NullsFirst:   false,
						PKDesc:       false,
						Reverse:      false,
						Boundary:     nil,
						OrderLower:   nil,
						OrderUpper:   nil,
						NullOrder:    NullOrderAll,
						Where:        where,
						LazyLinks:    links,
						OrderSource:  nil,
						RowSource:    nil,
						ScanLimit:    UnlimitedPageScan(),
						Want:         opt.None[uint64](),
						Residual:     false,
						Columnar:     nil,
					},
					Hop: lazyItemPred.Link.Hops[0],
				}, func(codec.Row, types.Value, int) (PageAction, error) { return PageContinue, nil })
				return opt.Some(res.ScannedBytes), err
			}},
			{"ScanBitmap", func(acct *account.Statement) (opt.Val[int64], error) {
				return opt.None[int64](), ScanBitmap(source.TransactionalScan(failing, failing), acct, items, BitmapScanOptions{Need: codec.Every(), Where: where, LazyLinks: links}, func(codec.Row, int) (bool, error) { return true, nil })
			}},
		} {
			acct := statement(t)
			res, err := c.scan(acct)
			if !errors.Is(err, failing.err) {
				t.Fatalf("%s err=%v, want %v", c.name, err, failing.err)
			}
			if whereBytes == 0 || acct.ScannedBytes() != whereBytes {
				t.Errorf("%s ScannedBytes() = %d, want the %d bytes of WHERE (> 0)", c.name, acct.ScannedBytes(), whereBytes)
			}
			if got, ok := res.Get(); ok && uint64(got) != whereBytes {
				t.Errorf("%s result ScannedBytes = %d, want %d", c.name, got, whereBytes)
			}
		}
	})
}

func TestPageScansReturnScannedBytesOnCallbackError(t *testing.T) {
	boom := errors.New("boom")

	// Stream page scan error returns scanned bytes accumulated before the error.
	stx, s := pageStream(t, keyspace.NoTenant(), 5, 10)
	spAcct := pageStatement(t)
	spRes, err := ScanStreamPage(source.TransactionalEventScan(stx, stx), nil, spAcct, s, StreamRange{}, StreamRange{Index: catalog.IndexEmittedAt}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageStop, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("ScanStreamPage err=%v, want %v", err, boom)
	}
	if spRes.ScannedBytes <= 0 || uint64(spRes.ScannedBytes) != spAcct.ScannedBytes() {
		t.Errorf("ScanStreamPage error res=%d acct=%d, want equal and > 0", spRes.ScannedBytes, spAcct.ScannedBytes())
	}

	// Scheduled event page scan shares scanEventPage and preserves bytes on error.
	schBase := &streamMemTxn{pageMemTxn: newPageMemTxn(), events: map[uint64][]byte{}}
	scheduledStream(t, schBase, keyspace.NoTenant(), 100, 10)
	schTx := schedMemTxn{schBase}
	schAcct := pageStatement(t)
	schRes, err := ScanScheduledPage(source.TransactionalEventScan(schTx, schTx), nil, schAcct, s, StreamRange{}, StreamPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageStop, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("ScanScheduledPage err=%v, want %v", err, boom)
	}
	if schRes.ScannedBytes <= 0 || uint64(schRes.ScannedBytes) != schAcct.ScannedBytes() {
		t.Errorf("ScanScheduledPage error res=%d acct=%d, want equal and > 0", schRes.ScannedBytes, schAcct.ScannedBytes())
	}

	// DLQ page scan shares scanEventPage and preserves bytes on error.
	dtx, d := newDLQTxn(t, 10, keyspace.NoTenant())
	dlqAcct := pageStatement(t)
	dlqRes, err := ScanDeadLetterPage(source.TransactionalEventScan(dtx, dtx), nil, dlqAcct, d, keyspace.NoTenant(), DeadLetterPageOptions{ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageStop, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("ScanDeadLetterPage err=%v, want %v", err, boom)
	}
	if dlqRes.ScannedBytes <= 0 || uint64(dlqRes.ScannedBytes) != dlqAcct.ScannedBytes() {
		t.Errorf("ScanDeadLetterPage error res=%d acct=%d, want equal and > 0", dlqRes.ScannedBytes, dlqAcct.ScannedBytes())
	}

	// Unsettled page scan preserves bytes on error.
	es := unsettledModel(5)
	kt := keyspace.ForTenant(typestest.TenantTypeID, "acme")
	utx, owner := newUnsettledTxn(t, es, kt)
	uAcct := pageStatement(t)
	uRes, err := ScanUnsettled(source.TransactionalEventScan(utx, utx), uAcct, owner, false, kt, UnsettledRange{AllStates: true}, UnsettledPageOptions{Paged: true, ScanLimit: UnlimitedPageScan()}, func([]types.Value, int) (PageAction, error) {
		return PageStop, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("ScanUnsettled err=%v, want %v", err, boom)
	}
	if uRes.ScannedBytes <= 0 || uint64(uRes.ScannedBytes) != uAcct.ScannedBytes() {
		t.Errorf("ScanUnsettled error res=%d acct=%d, want equal and > 0", uRes.ScannedBytes, uAcct.ScannedBytes())
	}
}

// failingSpanTxn is a bitmapMemTxn whose reads of the keys of span fail
// with err.
type failingSpanTxn struct {
	*bitmapMemTxn
	span keyspace.Span
	err  error
}

func (m failingSpanTxn) fails(key []byte) bool {
	return bytes.Compare(key, m.span.Start) >= 0 && bytes.Compare(key, m.span.End) < 0
}

func (m failingSpanTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if m.fails(key) {
		return nil, false, m.err
	}
	return m.bitmapMemTxn.Get(src, key)
}

func (m failingSpanTxn) Lookup(key []byte) ([]byte, bool, error) {
	if m.fails(key) {
		return nil, false, m.err
	}
	return m.bitmapMemTxn.Lookup(key)
}

func (m failingSpanTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if m.fails(lower) {
		return m.err
	}
	return m.bitmapMemTxn.Scan(src, lower, upper, fn)
}

func (m failingSpanTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	if m.fails(lower) {
		return m.err
	}
	return m.bitmapMemTxn.LookupRange(lower, upper, fn)
}
