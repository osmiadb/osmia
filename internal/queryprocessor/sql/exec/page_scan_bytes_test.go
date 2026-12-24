package exec

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func pageScanBytesWorld(t *testing.T) (*pageTestTxn, codec.Table) {
	t.Helper()
	spDef := catalog.NewTable(801)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "pad", Type: types.Of(types.String)},
	} {
		if _, err := spDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := spDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	siDef := catalog.NewTable(802)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "y", Type: types.Of(types.Int64)},
	} {
		if _, err := siDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := siDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := siDef.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	soDef := catalog.NewTable(803)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "z", Type: types.Of(types.String)},
	} {
		if _, err := soDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := soDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(newMultiCatalog(namedTable{"sp", spDef}, namedTable{"si", siDef}, namedTable{"so", soDef}))
	sp := codec.Prepare(catalog.TableRef{Def: spDef, Name: "public.sp"})
	si := codec.Prepare(catalog.TableRef{Def: siDef, Name: "public.si"})
	so := codec.Prepare(catalog.TableRef{Def: soDef, Name: "public.so"})
	acct := newMemAcct(t, nil)
	for id := range int64(40) {
		row, err := codec.Encode(sp, []types.Value{types.Int64Value(id), types.StringValue(strings.Repeat("p", 200))})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &sp, "VALUES", rowwrite.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}
	for id := range int64(30) {
		row, err := codec.Encode(si, []types.Value{types.Int64Value(id), types.Int64Value(id)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &si, "VALUES", rowwrite.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}
	for id := range int64(20) {
		row, err := codec.Encode(so, []types.Value{types.Int64Value(id), types.StringValue(strings.Repeat("o", 100))})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &so, "VALUES", rowwrite.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}
	setUsed(t, tx, spDef, tx.nextNum)
	setUsed(t, tx, siDef, tx.nextNum)
	setUsed(t, tx, soDef, tx.nextNum)
	return tx, sp
}

func TestPageScannedBytesSeparatedFromTotalScannedBytes(t *testing.T) {
	tx, sp := pageScanBytesWorld(t)

	// 1. Key-ordered StreamPage with ScanLimit=2048, semi-join, and scalar subquery.
	sql := "SELECT (SELECT count(*) FROM so) AS c, sp.id, sp.pad FROM sp WHERE sp.id IN (SELECT si.y FROM si) ORDER BY sp.id"
	p, fp := compilePaginatedIn(t, tx.cat, sql)
	if p.(*plan.Select).Page.KeyOrder == plan.NoKeyOrder {
		t.Fatalf("expected key-ordered page plan for %s", sql)
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	sink := &pageStreamSink{}
	if _, err := StreamPage(Transactional(tx), acct, p, bind.Values(), &pageTestLeader{}, PageRequest{
		Size:        2,
		Fingerprint: fp,
		ScanLimit:   pageScanLimit(t, 2048),
	}, sink); err != nil {
		t.Fatalf("StreamPage key-ordered: %v", err)
	}
	if len(sink.rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(sink.rows))
	}
	// Exact key-ordered page bytes from ScanPage (2 rows with lookahead).
	directAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	seen := 0
	directRes, err := access.ScanPage(source.TransactionalScan(tx, tx), directAcct, sp, access.Range{Key: catalog.PKKey()}, nil, access.PageScanOptions{
		ScanLimit: pageScanLimit(t, 2048),
	}, func(codec.Row, int) (access.PageAction, error) {
		seen++
		if seen == 2 {
			return access.PageLookahead, nil
		}
		return access.PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := acct.PageScannedBytes(); got == 0 || got > 2048 || got != uint64(directRes.ScannedBytes) {
		t.Errorf("key-ordered PageScannedBytes() = %d, want %d (<= 2048)", got, directRes.ScannedBytes)
	}
	if acct.ScannedBytes() <= acct.PageScannedBytes() {
		t.Errorf("key-ordered ScannedBytes() = %d, want > PageScannedBytes() = %d (includes semi-join and subquery)", acct.ScannedBytes(), acct.PageScannedBytes())
	}

	// 2. Non-key-ordered paginated StreamPage: PageScannedBytes equals full ScannedBytes.
	heapSQL := "SELECT sp.id, sp.pad FROM sp ORDER BY sp.pad, sp.id"
	hp, hfp := compilePaginatedIn(t, tx.cat, heapSQL)
	if hp.(*plan.Select).Page.KeyOrder != plan.NoKeyOrder {
		t.Fatalf("expected non-key-ordered page plan for %s", heapSQL)
	}
	heapAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := StreamPage(Transactional(tx), heapAcct, hp, bind.Values(), &pageTestLeader{}, PageRequest{
		Size:        2,
		Fingerprint: hfp,
	}, &pageStreamSink{}); err != nil {
		t.Fatalf("StreamPage heap: %v", err)
	}
	if heapAcct.PageScannedBytes() == 0 || heapAcct.PageScannedBytes() != heapAcct.ScannedBytes() {
		t.Errorf("heap PageScannedBytes()=%d ScannedBytes()=%d, want equal and > 0", heapAcct.PageScannedBytes(), heapAcct.ScannedBytes())
	}

	// 3. Unpaginated StreamPage (Size == 0): PageScannedBytes stays 0 while ScannedBytes > 0.
	unp := planSQL(t, tx, "SELECT sp.id, sp.pad FROM sp ORDER BY sp.id", nil, false)
	unpAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := StreamPage(Transactional(tx), unpAcct, unp, bind.Values(), &pageTestLeader{}, PageRequest{}, &pageStreamSink{}); err != nil {
		t.Fatalf("StreamPage unpaginated: %v", err)
	}
	if unpAcct.ScannedBytes() == 0 || unpAcct.PageScannedBytes() != 0 {
		t.Errorf("unpaginated ScannedBytes()=%d PageScannedBytes()=%d, want > 0 and 0", unpAcct.ScannedBytes(), unpAcct.PageScannedBytes())
	}
}
