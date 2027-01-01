package exec

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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
		if err := rowwrite.Apply(tx, acct, &sp, "VALUES", rowwrite.Change{New: checkedRow(t, sp, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	for id := range int64(30) {
		row, err := codec.Encode(si, []types.Value{types.Int64Value(id), types.Int64Value(id)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &si, "VALUES", rowwrite.Change{New: checkedRow(t, si, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	for id := range int64(20) {
		row, err := codec.Encode(so, []types.Value{types.Int64Value(id), types.StringValue(strings.Repeat("o", 100))})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &so, "VALUES", rowwrite.Change{New: checkedRow(t, so, row.Values)}); err != nil {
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
	directRes, err := access.ScanPage(source.TransactionalScan(tx, tx), directAcct, sp, access.Range{Key: catalog.PKKey()}, codec.Every(), nil, access.PageScanOptions{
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

	// 2. Non-key-ordered paginated StreamPage: PageScannedBytes tracks only the
	// base table scan, matching the plain query even with subqueries and semi-joins.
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
	plainPage := heapAcct.PageScannedBytes()
	if plainPage == 0 || plainPage != heapAcct.ScannedBytes() {
		t.Fatalf("plain heap PageScannedBytes()=%d ScannedBytes()=%d, want equal and > 0", plainPage, heapAcct.ScannedBytes())
	}
	rowBytes := plainPage / 40
	if plainPage != 40*rowBytes {
		t.Fatalf("expected uniform row size for 40 sp rows, got plainPage=%d", plainPage)
	}
	for _, tc := range []struct {
		name     string
		sql      string
		wantPage uint64
	}{
		{"scalar subquery", "SELECT (SELECT count(*) FROM so) AS c, sp.id, sp.pad FROM sp ORDER BY sp.pad, sp.id", plainPage},
		{"unindexed semi-join", "SELECT sp.id, sp.pad FROM sp WHERE sp.pad IN (SELECT so.z FROM so) ORDER BY sp.pad, sp.id", plainPage},
		{"where subquery", "SELECT sp.id, sp.pad FROM sp WHERE (SELECT count(*) FROM so) > 0 ORDER BY sp.pad, sp.id", plainPage},
		{"pk-narrowing semi-join", "SELECT sp.id, sp.pad FROM sp WHERE sp.id IN (SELECT si.y FROM si) ORDER BY sp.pad, sp.id", 30 * rowBytes},
		{"pk-narrowing semi-join and where subquery", "SELECT sp.id, sp.pad FROM sp WHERE sp.id IN (SELECT si.y FROM si) AND (SELECT count(*) FROM so) > 0 ORDER BY sp.pad, sp.id", 30 * rowBytes},
	} {
		t.Run("heap/"+tc.name, func(t *testing.T) {
			qp, qfp := compilePaginatedIn(t, tx.cat, tc.sql)
			if qp.(*plan.Select).Page.KeyOrder != plan.NoKeyOrder {
				t.Fatalf("expected non-key-ordered page plan for %s", tc.sql)
			}
			qAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			if _, err := StreamPage(Transactional(tx), qAcct, qp, bind.Values(), &pageTestLeader{}, PageRequest{
				Size:        2,
				Fingerprint: qfp,
			}, &pageStreamSink{}); err != nil {
				t.Fatalf("StreamPage %s: %v", tc.name, err)
			}
			if got := qAcct.PageScannedBytes(); got != tc.wantPage {
				t.Errorf("%s PageScannedBytes() = %d, want base scan %d", tc.name, got, tc.wantPage)
			}
			if got := qAcct.ScannedBytes(); got <= plainPage {
				t.Errorf("%s ScannedBytes() = %d, want > plain base scan %d", tc.name, got, plainPage)
			}
		})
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

func TestPageScannedBytesBitmapIndexAndCrossLinkPages(t *testing.T) {
	cat, _, projectsDef, tasksDef, _ := buildCrossLinkTestSchema(t)
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO owners (id, name) VALUES (1, 'O1')")
	execSQL(t, tx, cat, "INSERT INTO projects (id, owner_id, name) VALUES (1, 1, 'Beta'), (2, 1, 'Alpha'), (3, 1, NULL), (4, 1, 'Beta')")
	execSQL(t, tx, cat, "INSERT INTO tasks (id, project_id, tag) VALUES (1, 1, 20), (2, NULL, 10), (3, 3, 20), (4, 4, 10), (5, 2, 10), (6, 1, 30)")
	setUsed(t, tx, projectsDef, tx.nextNum)
	setUsed(t, tx, tasksDef, tx.nextNum)

	tasks := codec.Prepare(catalog.TableRef{Def: tasksDef, Name: "public.tasks"})
	projects := codec.Prepare(catalog.TableRef{Def: projectsDef, Name: "public.projects"})
	tagIdx, ok := tasksDef.IndexOf(3)
	if !ok {
		t.Fatal("missing tasks.tag index")
	}
	projNameIdx, ok := projectsDef.IndexOf(3)
	if !ok {
		t.Fatal("missing projects.name index")
	}
	projFKIdx, ok := tasksDef.IndexOf(2)
	if !ok {
		t.Fatal("missing tasks.project_id index")
	}
	orderOpts := func(idxID catalog.IndexID, want uint64) access.OrderPageOptions {
		return access.OrderPageOptions{
			OrderIndexID: idxID,
			Desc:         false,
			NullsFirst:   false,
			PKDesc:       false,
			Reverse:      false,
			Boundary:     nil,
			Keys:         opt.None[scanplan.KeySet](),
			Where:        nil,
			LazyLinks:    nil,
			OrderSource:  nil,
			RowSource:    nil,
			ScanLimit:    access.DefaultPageScanLimit(),
			Want:         opt.Some(want),
			Residual:     false,
			Columnar:     nil,
		}
	}
	crossOpts := access.CrossLinkPageOptions{
		OrderPageOptions: orderOpts(projNameIdx.ID, 3),
		Hop: scanplan.LinkHop[codec.Table, catalog.ReadSource]{
			Origin:   tasks,
			Target:   projects,
			Link:     tasksDef.Links[0],
			Nullable: true,
			Cols: []scanplan.LinkCol[catalog.ReadSource]{{
				ColPos: 1,
				Access: scanplan.LinkColIndex[catalog.ReadSource]{IndexID: projFKIdx.ID},
			}},
		},
	}

	// 1. Index-ordered page exact PageScannedBytes.
	idxSQL := "SELECT t.id, t.tag FROM tasks AS t ORDER BY t.tag ASC, t.id ASC"
	idxPlan, idxFP := compilePaginatedIn(t, cat, idxSQL)
	if kindOfPage(idxPlan.(*plan.Select).Page) != tableIndexOrderPage {
		t.Fatalf("expected tableIndexOrderPage for %s, got %d", idxSQL, kindOfPage(idxPlan.(*plan.Select).Page))
	}
	idxAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := ExecutePage(tx, idxAcct, idxPlan, bind.Values(), &pageTestLeader{}, PageRequest{
		Size:        2,
		Fingerprint: idxFP,
	}); err != nil {
		t.Fatalf("ExecutePage index-order: %v", err)
	}
	directIdxAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	seen := 0
	directIdxRes, err := access.ScanBitmapPage(source.TransactionalScan(tx, tx), directIdxAcct, tasks, codec.Every(), access.BitmapPageOptions{
		OrderPageOptions: orderOpts(tagIdx.ID, 3),
		ThenBy:           nil,
		ExtraNullWhere:   nil,
		Columns:          nil,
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
	if got := idxAcct.PageScannedBytes(); got == 0 || got != uint64(directIdxRes.ScannedBytes) {
		t.Errorf("index-ordered PageScannedBytes() = %d, want exact %d (> 0)", got, directIdxRes.ScannedBytes)
	}

	// 2. Cross-link page exact PageScannedBytes.
	crossSQL := "SELECT t.id, t.project.name FROM tasks AS t ORDER BY t.project.name ASC NULLS LAST"
	crossPlan, crossFP := compilePaginatedIn(t, cat, crossSQL)
	if kindOfPage(crossPlan.(*plan.Select).Page) != tableCrossLinkPage {
		t.Fatalf("expected tableCrossLinkPage for %s, got %d", crossSQL, kindOfPage(crossPlan.(*plan.Select).Page))
	}
	crossAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := ExecutePage(tx, crossAcct, crossPlan, bind.Values(), &pageTestLeader{}, PageRequest{
		Size:        2,
		Fingerprint: crossFP,
	}); err != nil {
		t.Fatalf("ExecutePage cross-link: %v", err)
	}
	directCrossAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	seen = 0
	directCrossRes, err := access.ScanCrossLinkPage(source.TransactionalScan(tx, tx), directCrossAcct, tasks, codec.Every(), crossOpts, func(codec.Row, types.Value, int) (access.PageAction, error) {
		seen++
		if seen == 2 {
			return access.PageLookahead, nil
		}
		return access.PageContinue, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := crossAcct.PageScannedBytes(); got == 0 || got != uint64(directCrossRes.ScannedBytes) {
		t.Errorf("cross-link PageScannedBytes() = %d, want exact %d (> 0)", got, directCrossRes.ScannedBytes)
	}

	// 3. Mid-scan errors preserve PageScannedBytes across key-ordered table,
	// bitmap index-ordered, cross-link, and unsettled event page scans.
	spTx, sp := pageScanBytesWorld(t)
	tblErrSQL := "SELECT 100 / (sp.id - 1) AS q, sp.id FROM sp ORDER BY sp.id"
	tblErrPlan, tblErrFP := compilePaginatedIn(t, spTx.cat, tblErrSQL)
	tblErrAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := StreamPage(Transactional(spTx), tblErrAcct, tblErrPlan, bind.Values(), &pageTestLeader{}, PageRequest{
		Size:        2,
		Fingerprint: tblErrFP,
	}, &pageStreamSink{}); err == nil {
		t.Fatalf("expected error for %s", tblErrSQL)
	}
	wantTblErrAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	seen = 0
	wantTblErrRes, err := access.ScanPage(source.TransactionalScan(spTx, spTx), wantTblErrAcct, sp, access.Range{Key: catalog.PKKey()}, codec.Every(), nil, access.PageScanOptions{
		ScanLimit: access.DefaultPageScanLimit(),
	}, func(codec.Row, int) (access.PageAction, error) {
		seen++
		if seen == 2 {
			return access.PageStop, errors.New("boom")
		}
		return access.PageContinue, nil
	})
	if err == nil {
		t.Fatal("expected ScanPage callback error")
	}
	if got := tblErrAcct.PageScannedBytes(); got == 0 || got != uint64(wantTblErrRes.ScannedBytes) || got != tblErrAcct.ScannedBytes() {
		t.Errorf("table key-order error PageScannedBytes()=%d ScannedBytes()=%d, want exact %d (> 0)", got, tblErrAcct.ScannedBytes(), wantTblErrRes.ScannedBytes)
	}

	idxErrSQL := "SELECT 100 / (t.id - 4) AS q, t.id FROM tasks AS t ORDER BY t.tag ASC, t.id ASC"
	idxErrPlan, idxErrFP := compilePaginatedIn(t, cat, idxErrSQL)
	idxErrAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := StreamPage(Transactional(tx), idxErrAcct, idxErrPlan, bind.Values(), &pageTestLeader{}, PageRequest{
		Size:        3,
		Fingerprint: idxErrFP,
	}, &pageStreamSink{}); err == nil {
		t.Fatalf("expected error for %s", idxErrSQL)
	}
	wantIdxErrAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	seen = 0
	wantIdxErrRes, err := access.ScanBitmapPage(source.TransactionalScan(tx, tx), wantIdxErrAcct, tasks, codec.Every(), access.BitmapPageOptions{
		OrderPageOptions: orderOpts(tagIdx.ID, 4),
		ThenBy:           nil,
		ExtraNullWhere:   nil,
		Columns:          nil,
	}, func(codec.Row, int) (access.PageAction, error) {
		seen++
		if seen == 2 {
			return access.PageStop, errors.New("boom")
		}
		return access.PageContinue, nil
	})
	if err == nil {
		t.Fatal("expected ScanBitmapPage callback error")
	}
	if got := idxErrAcct.PageScannedBytes(); got == 0 || got != uint64(wantIdxErrRes.ScannedBytes) || got != idxErrAcct.ScannedBytes() {
		t.Errorf("bitmap index-order error PageScannedBytes()=%d ScannedBytes()=%d, want exact %d (> 0)", got, idxErrAcct.ScannedBytes(), wantIdxErrRes.ScannedBytes)
	}

	// Omitting t.project.name from the projection avoids emitPageBatch so the
	// division error fires inside ScanCrossLinkPage's callback mid-scan.
	crossErrSQL := "SELECT 100 / (t.id - 5) AS q, t.id FROM tasks AS t ORDER BY t.project.name ASC NULLS LAST"
	crossErrPlan, crossErrFP := compilePaginatedIn(t, cat, crossErrSQL)
	if kindOfPage(crossErrPlan.(*plan.Select).Page) != tableCrossLinkPage {
		t.Fatalf("expected tableCrossLinkPage for %s", crossErrSQL)
	}
	crossErrAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := StreamPage(Transactional(tx), crossErrAcct, crossErrPlan, bind.Values(), &pageTestLeader{}, PageRequest{
		Size:        2,
		Fingerprint: crossErrFP,
	}, &pageStreamSink{}); err == nil {
		t.Fatalf("expected error for %s", crossErrSQL)
	}
	wantCrossErrAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	wantCrossErrRes, err := access.ScanCrossLinkPage(source.TransactionalScan(tx, tx), wantCrossErrAcct, tasks, codec.Every(), crossOpts, func(codec.Row, types.Value, int) (access.PageAction, error) {
		return access.PageStop, errors.New("boom")
	})
	if err == nil {
		t.Fatal("expected ScanCrossLinkPage callback error")
	}
	// heldPageOrderKey resolves t.project.name on the failing row, so
	// ScannedBytes() exceeds ScanCrossLinkPage's own scanned bytes.
	if got := crossErrAcct.PageScannedBytes(); got == 0 || got != uint64(wantCrossErrRes.ScannedBytes) || crossErrAcct.ScannedBytes() <= got {
		t.Errorf("cross-link error PageScannedBytes()=%d ScannedBytes()=%d, want PageScannedBytes()==%d (> 0) and ScannedBytes()>PageScannedBytes()", got, crossErrAcct.ScannedBytes(), wantCrossErrRes.ScannedBytes)
	}

	evCat := newEventsCatalog(t, catalog.KindStream)
	evTx := newUnsettledPageTxn(t, evCat, keyspace.NoTenant(), 5, func(uint64) consumerkey.ConsumerDeliveryState { return 0 }, func(uint64) int64 { return 0 })
	evErrSQL := "SELECT 100 / (k - 2) AS q, _seq FROM unsettled_events(public.w) ORDER BY _seq"
	evErrPlan, evErrFP := compileUnsettledPage(t, evCat, tenant.Key{}, evErrSQL)
	evErrAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if _, err := StreamPage(Transactional(evTx), evErrAcct, evErrPlan, bind.Values(), &pageTestLeader{}, PageRequest{
		Size:        3,
		Fingerprint: evErrFP,
	}, &pageStreamSink{}); err == nil {
		t.Fatalf("expected error for %s", evErrSQL)
	}
	if got := evErrAcct.PageScannedBytes(); got == 0 || got != evErrAcct.ScannedBytes() {
		t.Errorf("unsettled event error PageScannedBytes()=%d ScannedBytes()=%d, want equal and > 0", got, evErrAcct.ScannedBytes())
	}
}

// streamPageTxn is an unsettledPageTxn that also reads the events of its
// Stream by their position.
type streamPageTxn struct{ *unsettledPageTxn }

func (m streamPageTxn) StreamEvent(_ []byte, pos uint64) ([]byte, error) { return m.events[pos], nil }

// A page in an order that no key gives reads through a heap, and counts the
// bytes of the read of its rows or events as the bytes of the page.
func TestPageScannedBytesHeapPagesOfBitmapAndEventReads(t *testing.T) {
	newAcct := func() *account.Statement {
		return account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	}

	t.Run("bitmap", func(t *testing.T) {
		tx, _ := pageScanBytesWorld(t)
		var plain uint64
		for _, c := range []struct {
			sql      string
			subquery bool
		}{
			{"SELECT si.id, si.y FROM si WHERE si.y >= 0 ORDER BY si.id + si.y", false},
			{"SELECT (SELECT count(*) FROM so) AS c, si.id, si.y FROM si WHERE si.y >= 0 ORDER BY si.id + si.y", true},
		} {
			p, fp := compilePaginatedIn(t, tx.cat, c.sql)
			pp := p.(*plan.Select).Page
			if kindOfPage(pp) != tableHeapPage || pp.Scan.Bitmap == nil {
				t.Fatalf("expected a heap page of a bitmap scan for %s", c.sql)
			}
			acct := newAcct()
			if _, err := StreamPage(Transactional(tx), acct, p, bind.Values(), &pageTestLeader{}, PageRequest{Size: 2, Fingerprint: fp}, &pageStreamSink{}); err != nil {
				t.Fatalf("StreamPage %s: %v", c.sql, err)
			}
			if !c.subquery {
				plain = acct.ScannedBytes()
			}
			if got := acct.PageScannedBytes(); got == 0 || got != plain {
				t.Errorf("%s PageScannedBytes() = %d, want %d (> 0)", c.sql, got, plain)
			}
			if c.subquery && acct.ScannedBytes() <= plain {
				t.Errorf("%s ScannedBytes() = %d, want > %d", c.sql, acct.ScannedBytes(), plain)
			}
		}
	})

	cat := newEventsCatalog(t, catalog.KindStream)
	kt := keyspace.NoTenant()
	tx := streamPageTxn{newUnsettledPageTxn(t, cat, kt, 5, func(uint64) consumerkey.ConsumerDeliveryState { return 0 }, func(uint64) int64 { return 0 })}
	for seq := uint64(1); seq <= 5; seq++ {
		ref := streamkey.StreamEventRef{Pos: ids.StreamPos(seq), Size: uint32(len(tx.events[seq]))}
		key, err := streamkey.StreamBySeqKey(cat.events.(*catalog.Stream).ID, kt, ids.StreamSeq(seq))
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(key, streamkey.EncodeStreamBySeqValue(streamkey.StreamBySeqValue{StreamEventRef: ref, EmittedAt: 1, VisibleAt: 1})); err != nil {
			t.Fatal(err)
		}
		key, err = consumerkey.ConsumerDLQKey(cat.consumer.ID, kt, ids.EpochMicros(seq), [16]byte{15: byte(seq)})
		if err != nil {
			t.Fatal(err)
		}
		dead := consumerkey.ConsumerDeadLetter{
			Event:  consumerkey.ConsumerEvent{StreamEventRef: ref, Seq: ids.StreamSeq(seq), EmittedAt: 1, VisibleAt: 1},
			Reason: consumerkey.DeadLetterTerm,
		}
		if err := tx.Put(key, consumerkey.EncodeConsumerDeadLetter(dead)); err != nil {
			t.Fatal(err)
		}
	}

	for _, c := range []struct {
		name string
		sql  string
		kind pageKind
		// read reads the events of the range of the page on acct.
		read func(t *testing.T, pp *plan.PagePlan, acct *account.Statement) error
	}{
		{"stream", "SELECT k FROM public.ev ORDER BY k", streamHeapPage, func(_ *testing.T, pp *plan.PagePlan, acct *account.Statement) error {
			return scanEvents(Transactional(tx), acct, pp.Stream.Scan, access.StreamRange{Tenant: kt}, func([]types.Value) error { return nil })
		}},
		{"dead letters", "SELECT k FROM dead_letters(public.w) ORDER BY k", deadLetterHeapPage, func(_ *testing.T, pp *plan.PagePlan, acct *account.Statement) error {
			return access.ScanDeadLetters(Transactional(tx).eventSource(), pp.DeadLetters.Scan, acct, pp.DeadLetters.Scan.Source.DeadLetters, false, kt, access.DeadLetterRange{}, func([]types.Value) error { return nil })
		}},
		{"unsettled events", "SELECT k FROM unsettled_events(public.w) ORDER BY k", unsettledHeapPage, func(t *testing.T, pp *plan.PagePlan, acct *account.Statement) error {
			up := pp.Unsettled
			rng, ok := unsettledRange(up.Scan.Keys, false, nil, &bind.Env{})
			if !ok {
				t.Fatal("the range of the unsettled events is empty")
			}
			_, err := access.ScanUnsettled(Transactional(tx).eventSource(), acct, unsettledOwner(up.Scan), false, kt, rng, access.UnsettledPageOptions{}, func([]types.Value, int) (access.PageAction, error) {
				return access.PageContinue, nil
			})
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			parsed, perr := syntax.ParseCanonical(c.sql)
			if perr != nil {
				t.Fatalf("parse %q: %v", c.sql, perr)
			}
			bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Scope: bind.ScopeOf(tenant.Key{}), Query: true, Paginated: true, ReadOnly: true})
			if err != nil {
				t.Fatalf("bind %q: %v", c.sql, err)
			}
			p := plan.Build(bound.Statement)
			pp := p.(*plan.Select).Page
			if got := kindOfPage(pp); got != c.kind {
				t.Fatalf("%s reads pages of the kind %d, want %d", c.sql, got, c.kind)
			}
			direct := newAcct()
			if err := c.read(t, pp, direct); err != nil {
				t.Fatal(err)
			}
			acct := newAcct()
			if _, err := StreamPage(Transactional(tx), acct, p, bind.Values(), &pageTestLeader{}, PageRequest{Size: 2, Fingerprint: QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{})}, &pageStreamSink{}); err != nil {
				t.Fatalf("StreamPage %s: %v", c.sql, err)
			}
			if got := acct.PageScannedBytes(); got == 0 || got != direct.ScannedBytes() {
				t.Errorf("%s PageScannedBytes() = %d, want %d (> 0)", c.sql, got, direct.ScannedBytes())
			}
		})
	}
}
