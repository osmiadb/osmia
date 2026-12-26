//go:build osmiatest

package exec

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func runColWithScan(t *testing.T, tx Txn, sql string, ordered bool) (colRun, uint64) {
	t.Helper()
	var m *pageTestTxn
	switch tx := tx.(type) {
	case *pageTestTxn:
		m = tx
	case *colTestTxn:
		m = tx.pageTestTxn
	}
	parsed := planSQL(t, m, sql, nil, false)
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	res, err := Execute(tx, acct, parsed, bind.Values(), &pageTestLeader{})
	out := colRun{peak: acct.PeakMemory()}
	if err != nil {
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			t.Fatalf("%s: %v", sql, err)
		}
		out.reason = fmt.Sprint(e.Reason())
		return out, acct.ScannedBytes()
	}
	for _, row := range res.Rows {
		out.rows = append(out.rows, fmt.Sprint(row))
	}
	if !ordered {
		slices.Sort(out.rows)
	}
	return out, acct.ScannedBytes()
}

func bigColWorld(t *testing.T, n, payloadBytes int, split bool) (*pageTestTxn, *colTestTxn) {
	t.Helper()
	if split {
		restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
		defer restore()
	}
	tbl := catalog.NewTable(44)
	var colIDs []catalog.ColumnID
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "v", Type: types.Of(types.Int64)},
		{Name: "b", Type: typestest.Nullable(types.Of(types.Bytes))},
		{Name: "j", Type: typestest.Nullable(types.Of(types.JSON))},
		{Name: "s", Type: typestest.Nullable(types.Of(types.String))},
	} {
		id, err := tbl.AddColumn(c.Name, c.Type)
		if err != nil {
			t.Fatal(err)
		}
		colIDs = append(colIDs, id)
	}
	if err := tbl.SetPrimaryKey("t_pkey", colIDs[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(colIDs[1]); err != nil {
		t.Fatal(err)
	}
	kv := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	bVal := bytes.Repeat([]byte("b"), payloadBytes)
	jVal := `"` + strings.Repeat("j", payloadBytes) + `"`
	sVal := strings.Repeat("s", 1024)
	for id := range int64(n) {
		row, err := codec.EncodeOmit(at, []types.Value{
			types.Int64Value(id),
			types.Int64Value(id % 17),
			types.BytesValue(string(bVal)),
			typestest.JSON(jVal),
			types.StringValue(sVal),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, 16, colState{kv}); err != nil {
		t.Fatal(err)
	}
	return kv, &colTestTxn{pageTestTxn: kv, proj: proj}
}

func TestColScanSplitCellsParityWith1MiBColumns(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	// 1 MiB BYTES + 1 MiB JSON per row: 20 rows (~40 MiB) fits below 64 MiB;
	// 40 rows (~80 MiB) exceeds 64 MiB with SIZE_LIMIT_EXCEEDED.
	for _, tc := range []struct {
		name      string
		rows      int
		wantLimit bool
	}{
		{"below_64MiB", 20, false},
		{"above_64MiB", 40, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Build split KV + projection and inline KV reference.
			kvSplit, colSplit := bigColWorld(t, tc.rows, 1<<20, true)
			restoreInline := codec.SetCellSplitForTest(0)
			kvInline, colInline := bigColWorld(t, tc.rows, 1<<20, false)
			restoreInline()

			for _, q := range []struct {
				sql       string
				wantBatch bool
			}{
				{"SELECT id, b, j FROM t ORDER BY v % 7, id", true},
				{"SELECT id FROM t ORDER BY v % 7, id", true},
				{"SELECT id, b FROM t WHERE v >= 0 ORDER BY v DESC, id LIMIT 3", false},
				{"SELECT id FROM t WHERE v >= 0 ORDER BY v DESC, id LIMIT 3", false},
			} {
				wantKV, wantKVScan := runColWithScan(t, kvInline, q.sql, true)
				wantCol, wantColScan := runColWithScan(t, colInline, q.sql, true)
				batches := colSplit.proj.Batches
				gotKV, gotKVScan := runColWithScan(t, kvSplit, q.sql, true)
				gotCol, gotColScan := runColWithScan(t, colSplit, q.sql, true)
				if q.wantBatch && colSplit.proj.Batches == batches {
					t.Errorf("%s did not read .cpart batches", q.sql)
				}
				if gotKV.reason != wantKV.reason || gotCol.reason != wantKV.reason {
					t.Errorf("%s reason: inline=%q splitKV=%q splitCol=%q", q.sql, wantKV.reason, gotKV.reason, gotCol.reason)
				}
				if gotKV.peak != wantKV.peak || gotCol.peak != wantKV.peak {
					t.Errorf("%s peak: inline=%d splitKV=%d splitCol=%d", q.sql, wantKV.peak, gotKV.peak, gotCol.peak)
				}
				if gotKVScan != wantKVScan {
					t.Errorf("%s KV scannedBytes: inline=%d splitKV=%d", q.sql, wantKVScan, gotKVScan)
				}
				if gotColScan != wantColScan || gotCol.peak != wantCol.peak {
					t.Errorf("%s col parity: split=(scan:%d peak:%d) inline=(scan:%d peak:%d)", q.sql, gotColScan, gotCol.peak, wantColScan, wantCol.peak)
				}
				if !slices.Equal(gotKV.rows, wantKV.rows) || !slices.Equal(gotCol.rows, wantKV.rows) {
					t.Errorf("%s row mismatch: inline=%d splitKV=%d splitCol=%d", q.sql, len(wantKV.rows), len(gotKV.rows), len(gotCol.rows))
				}
			}
			if tc.wantLimit {
				res, _ := runColWithScan(t, colSplit, "SELECT id FROM t ORDER BY v % 7, id", true)
				if res.reason != fmt.Sprint(reasons.SizeLimitExceeded) {
					t.Fatalf("expected SIZE_LIMIT_EXCEEDED for %d 2MiB rows, got %q", tc.rows, res.reason)
				}
			}
		})
	}

	// 1 MiB Array parity (read and unread) crossing 64 MiB.
	const arrElems = 1 << 17
	kvArrSplit, colArrSplit := arrWorld(t, 36, arrElems)
	restoreInline := codec.SetCellSplitForTest(0)
	kvArrInline, colArrInline := arrWorld(t, 36, arrElems)
	restoreInline()
	for _, sql := range []string{
		"SELECT id, arr FROM t WHERE v >= 0 ORDER BY v DESC, id",
		"SELECT id FROM t WHERE v >= 0 ORDER BY v DESC, id",
	} {
		wantKV, wantKVScan := runColWithScan(t, kvArrInline, sql, true)
		wantCol, wantColScan := runColWithScan(t, colArrInline, sql, true)
		gotKV, gotKVScan := runColWithScan(t, kvArrSplit, sql, true)
		gotCol, gotColScan := runColWithScan(t, colArrSplit, sql, true)
		if wantKV.reason != fmt.Sprint(reasons.SizeLimitExceeded) || gotKV.reason != wantKV.reason || gotCol.reason != wantKV.reason || gotKV.peak != wantKV.peak || gotCol.peak != wantKV.peak {
			t.Errorf("%s: splitKV=(%q peak=%d), splitCol=(%q peak=%d), inlineKV=(%q peak=%d)", sql, gotKV.reason, gotKV.peak, gotCol.reason, gotCol.peak, wantKV.reason, wantKV.peak)
		}
		if gotKVScan != wantKVScan {
			t.Errorf("%s KV scannedBytes: split=%d inline=%d", sql, gotKVScan, wantKVScan)
		}
		if gotColScan != wantColScan || gotCol.peak != wantCol.peak {
			t.Errorf("%s col parity: split=(%d %d) inline=(%d %d)", sql, gotColScan, gotCol.peak, wantColScan, wantCol.peak)
		}
	}
}

func TestDMLChunkReadBoundWithExternalCells(t *testing.T) {
	restore := codec.SetCellSplitForTest(int(codec.CellMinimum))
	defer restore()

	_, tx := orderTable(t, 6, 1<<20)
	pl := planSQL(t, tx, "UPDATE t SET n = n + 1", nil, false)
	frozen := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	res, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  2 << 20,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk: %v", err)
	}
	if res.ReachedEnd || res.ProcessedRows == 0 || res.ProcessedRows > 2 {
		t.Fatalf("DML chunk with 1 MiB split rows and 2 MiB MaxReadBytes = %+v, want 1..2 rows and ReachedEnd=false", res)
	}
}
