package exec

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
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
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type pksNamedTable struct {
	name string
	def  *catalog.Table
}

type pksCatalog struct {
	tables map[string]*catalog.Table
	byID   map[catalog.ObjectID]*catalog.Table
	names  map[catalog.ObjectID]string
}

func newPKSCatalog(ts ...pksNamedTable) pksCatalog {
	c := pksCatalog{
		tables: map[string]*catalog.Table{},
		byID:   map[catalog.ObjectID]*catalog.Table{},
		names:  map[catalog.ObjectID]string{},
	}
	for _, t := range ts {
		c.tables[t.name] = t.def
		c.byID[t.def.ID] = t.def
		c.names[t.def.ID] = t.name
	}
	return c
}

func (c pksCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns == catalog.PublicID {
		if t, ok := c.tables[name]; ok {
			return t.Object(), true, nil
		}
	}
	return catalog.NameTarget{}, false, nil
}

func (c pksCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if t, ok := c.byID[id]; ok {
		return t, true, nil
	}
	return nil, false, nil
}

func buildPKSPlan(t *testing.T, cat pksCatalog, sql string, req bind.Request) plan.Plan {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("Parse(%q): %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, req)
	if err != nil {
		t.Fatalf("Bind(%q): %v", sql, err)
	}
	return plan.Build(bound.Statement)
}

func assertKeySetSpace(t *testing.T, name string, ks scanplan.KeySet, tbl *catalog.Table, kt keyspace.Tenant) {
	t.Helper()
	want, err := tablekey.TableRowSpan(tbl.ID, kt.Scope())
	if err != nil {
		t.Fatalf("%s: TableRowSpan: %v", name, err)
	}
	got := ks.Space()
	if !bytes.Equal(got.Start, want.Start) || !bytes.Equal(got.End, want.End) {
		t.Fatalf("%s: KeySet.Space() = [%x, %x), want [%x, %x)", name, got.Start, got.End, want.Start, want.End)
	}
}

func seedTableRows(t *testing.T, tx *pageTestTxn, name string, def *catalog.Table, tn tenant.Key, rows [][]types.Value) {
	t.Helper()
	ct := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "public." + name}, Tenant: tn}
	ct = codec.Prepare(ct.TableRef)
	ct.Tenant = tn
	acct := account.NewRequest(t.Context(), tn, account.User).Transaction(func() error { return nil }).Statement()
	for _, r := range rows {
		data, err := codec.Encode(ct, r)
		if err != nil {
			t.Fatalf("codec.Encode(%s): %v", name, err)
		}
		if err := rowwrite.Apply(tx, acct, &ct, "VALUES", rowwrite.Change{New: checkedRow(t, ct, data.Values)}); err != nil {
			t.Fatalf("Apply(%s): %v", name, err)
		}
	}
}

func scanIDsInKeySet(t *testing.T, tx *pageTestTxn, name string, def *catalog.Table, tn tenant.Key, ks scanplan.KeySet) []int64 {
	t.Helper()
	ct := codec.Prepare(catalog.TableRef{Def: def, Name: "public." + name})
	ct.Tenant = tn
	acct := account.NewRequest(t.Context(), tn, account.User).Transaction(func() error { return nil }).Statement()
	var ids []int64
	src := source.TransactionalScan(tx, tx)
	_, err := access.ScanPage(src, acct, ct, access.SpanRange{Key: catalog.PKKey(), Keys: ks}, codec.Every(), nil, access.PageScanOptions{ScanLimit: access.UnlimitedPageScan()}, func(row codec.Row, _ int) (access.PageAction, error) {
		idx := 0
		if def.HasTenant() {
			idx = 1
		}
		ids = append(ids, row.Values[idx].AsInt64())
		return access.PageContinue, nil
	})
	if err != nil {
		t.Fatalf("ScanPage(SpanRange): %v", err)
	}
	return ids
}

func makePKSTables(t *testing.T) (main, inner, inner2, comp, plain *catalog.Table) {
	t.Helper()
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}

	main = catalog.NewTable(801)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "u", Type: i64}, {Name: "x", Type: i64}, {Name: "flag", Type: i64}, {Name: "n", Type: ni64}} {
		if _, err := main.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := main.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := main.AddUnique("uq_u", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := main.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := main.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	if _, err := main.AddIndex(5); err != nil {
		t.Fatal(err)
	}

	inner = catalog.NewTable(802)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "k", Type: i64}, {Name: "tag", Type: i64}} {
		if _, err := inner.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := inner.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := inner.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := inner.AddIndex(3); err != nil {
		t.Fatal(err)
	}

	inner2 = catalog.NewTable(803)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "k", Type: i64}, {Name: "tag", Type: i64}} {
		if _, err := inner2.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := inner2.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := inner2.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := inner2.AddIndex(3); err != nil {
		t.Fatal(err)
	}

	comp = catalog.NewTable(804)
	for _, c := range []catalog.Column{{Name: "a", Type: i64}, {Name: "b", Type: i64}, {Name: "v", Type: i64}} {
		if _, err := comp.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := comp.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := comp.AddIndex(3); err != nil {
		t.Fatal(err)
	}

	plain = catalog.NewTable(805)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "u", Type: i64}} {
		if _, err := plain.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := plain.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := plain.AddUnique("uq_u", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	return main, inner, inner2, comp, plain
}

func runPrimaryKeySet(t *testing.T, tx *pageTestTxn, rtx ReadContext, cat pksCatalog, sql string, params *bind.ParamValues, tn tenant.Key) (opt.Val[scanplan.KeySet], *plan.Scan, error) {
	t.Helper()
	req := bind.Request{Scope: bind.ScopeOf(tn)}
	if len(sql) >= 12 && sql[:12] == "CROSS TENANT" {
		req.Query, req.ReadOnly = true, true
	}
	p := buildPKSPlan(t, cat, sql, req)
	sc := plan.Scans(p)[0]
	acct := account.NewRequest(t.Context(), tn, account.User).Transaction(func() error { return nil }).Statement()
	r, env := newRun(rtx, tx, acct, p, params, &pageTestLeader{})
	defer func() { _ = r.cursors.close() }()
	ks, err := r.scanner.primaryKeySet(sc, env)
	return ks, sc, err
}

func hasReadForTable(reads []recordedRead, def *catalog.Table, tn tenant.Key) bool {
	kt, err := codec.KeyTenant(def, tn)
	if err != nil {
		return false
	}
	overlapsSpan := func(r recordedRead, sp keyspace.Span) bool {
		if len(r.upper) == 0 {
			return bytes.Compare(r.lower, sp.Start) >= 0 && bytes.Compare(r.lower, sp.End) < 0
		}
		return bytes.Compare(r.lower, sp.End) < 0 && bytes.Compare(sp.Start, r.upper) < 0
	}
	rowSp, err := tablekey.TableRowSpan(def.ID, kt.Scope())
	if err != nil {
		return false
	}
	mapSp, err := tablekey.RowIdMapSpan(def.ID, kt.Scope())
	if err != nil {
		return false
	}
	for _, r := range reads {
		if overlapsSpan(r, rowSp) || overlapsSpan(r, mapSp) {
			return true
		}
		for _, ix := range def.Indexes {
			if isp, ierr := tablekey.IndexEntrySpan(def.ID, ix.ID, kt.Scope()); ierr == nil && overlapsSpan(r, isp) {
				return true
			}
		}
		for _, uq := range def.Uniques {
			if usp, uerr := tablekey.UniqueEntrySpan(def.ID, uq.ID, kt.Scope()); uerr == nil && overlapsSpan(r, usp) {
				return true
			}
		}
	}
	return false
}

func TestPrimaryKeySetRangeAndBitmapAndNonPK(t *testing.T) {
	main, inner, inner2, comp, plain := makePKSTables(t)
	cat := newPKSCatalog(
		pksNamedTable{"m", main},
		pksNamedTable{"i", inner},
		pksNamedTable{"j", inner2},
		pksNamedTable{"c", comp},
		pksNamedTable{"p", plain},
	)
	tx := newPageTestTxn(cat)
	seedTableRows(t, tx, "m", main, tenant.Key{}, [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10), types.Int64Value(100), types.Int64Value(1), types.Null()},
		{types.Int64Value(2), types.Int64Value(20), types.Int64Value(200), types.Int64Value(1), types.Int64Value(5)},
		{types.Int64Value(3), types.Int64Value(30), types.Int64Value(300), types.Int64Value(0), types.Int64Value(6)},
	})
	seedTableRows(t, tx, "c", comp, tenant.Key{}, [][]types.Value{
		{types.Int64Value(1), types.Int64Value(1), types.Int64Value(1)},
		{types.Int64Value(1), types.Int64Value(2), types.Int64Value(1)},
		{types.Int64Value(2), types.Int64Value(1), types.Int64Value(1)},
	})
	seedTableRows(t, tx, "p", plain, tenant.Key{}, [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10)},
		{types.Int64Value(2), types.Int64Value(20)},
	})

	cases := []struct {
		name     string
		sql      string
		tblName  string
		tbl      *catalog.Table
		wantNone bool
		wantIDs  []int64
	}{
		{"range_pk_in", "SELECT id FROM p WHERE id IN (1, 2)", "p", plain, false, []int64{1, 2}},
		{"range_unique_none", "SELECT id FROM p WHERE u = 10", "p", plain, true, nil},
		{"range_null_in", "SELECT id FROM p WHERE id IN (NULL)", "p", plain, false, nil},
		{"range_has_empty_array", "SELECT id FROM p WHERE has(ARRAY[], id)", "p", plain, false, nil},
		{"range_not_none", "SELECT id FROM p WHERE NOT (id = 1)", "p", plain, true, nil},
		{"range_split_between", "SELECT id FROM p WHERE id BETWEEN 1 AND 2", "p", plain, false, []int64{1, 2}},
		{"range_not_distinct_null_empty", "SELECT id FROM p WHERE id IS NOT DISTINCT FROM NULL", "p", plain, false, nil},
		{"range_failed_lower_keeps_upper", "SELECT id FROM p WHERE id >= 1 / 0 AND id <= 2", "p", plain, false, []int64{1, 2}},
		{"range_failed_upper_keeps_lower", "SELECT id FROM p WHERE id >= 2 AND id <= 1 / 0", "p", plain, false, []int64{2}},
		{"range_failed_both_none", "SELECT id FROM p WHERE id >= 1 / 0 AND id <= 1 / 0", "p", plain, true, nil},
		{"range_failed_leading_eq_stops_suffix", "SELECT a FROM c WHERE a = 1 / 0 AND b = 2", "c", comp, true, nil},
		{"bitmap_secondary_only_none", "SELECT id FROM m WHERE x = 100", "m", main, true, nil},
		{"bitmap_pk_and_secondary", "SELECT id FROM m WHERE id IN (1, 3) AND x = 100", "m", main, false, []int64{1, 3}},
		{"bitmap_unique_none", "SELECT id FROM m WHERE u = 10 AND x = 100", "m", main, true, nil},
		{"bitmap_failed_lower_keeps_upper", "SELECT id FROM m WHERE id >= 1 / 0 AND id <= 2 AND flag = 1", "m", main, false, []int64{1, 2}},
		{"bitmap_failed_both_none", "SELECT id FROM m WHERE id >= 1 / 0 AND id <= 1 / 0 AND flag = 1", "m", main, true, nil},
		{"bitmap_not_none", "SELECT id FROM m WHERE NOT (id = 1) AND flag = 1", "m", main, true, nil},
		{"bitmap_has_empty_array", "SELECT id FROM m WHERE has(ARRAY[], id) AND flag = 1", "m", main, false, nil},
		{"bitmap_null_member_in", "SELECT id FROM m WHERE id IN (1, NULL) AND flag = 1", "m", main, false, []int64{1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rtx := &recordingTxn{pageTestTxn: tx}
			ksOpt, _, err := runPrimaryKeySet(t, tx, Transactional(rtx), cat, tc.sql, nil, tenant.Key{})
			if err != nil {
				t.Fatalf("primaryKeySet: %v", err)
			}
			// Must record zero outer table reads.
			if hasReadForTable(rtx.reads, tc.tbl, tenant.Key{}) {
				t.Fatalf("primaryKeySet recorded outer read on %s: %+v", tc.tblName, rtx.reads)
			}
			ks, ok := ksOpt.Get()
			if tc.wantNone {
				if ok {
					t.Fatalf("got Some(%v), want None", ks)
				}
				return
			}
			if !ok {
				t.Fatalf("got None, want Some")
			}
			assertKeySetSpace(t, tc.name, ks, tc.tbl, keyspace.NoTenant())
			got := scanIDsInKeySet(t, tx, tc.tblName, tc.tbl, tenant.Key{}, ks)
			if !slices.Equal(got, tc.wantIDs) {
				t.Fatalf("got IDs %v, want %v", got, tc.wantIDs)
			}
			if len(tc.wantIDs) >= 2 {
				rk, rerr := codec.BuildRowKey(tc.tbl, keyspace.NoTenant(), []types.Value{types.Int64Value(tc.wantIDs[1])})
				if rerr != nil {
					t.Fatal(rerr)
				}
				resumed := ks.ResumeAfter(rk)
				assertKeySetSpace(t, tc.name+"_resumed", resumed, tc.tbl, keyspace.NoTenant())
				gotRes := scanIDsInKeySet(t, tx, tc.tblName, tc.tbl, tenant.Key{}, resumed)
				if !slices.Equal(gotRes, tc.wantIDs[1:]) {
					t.Fatalf("ResumeAfter got %v, want %v", gotRes, tc.wantIDs[1:])
				}
			}
		})
	}
}

func TestPrimaryKeySetSemiJoinThresholdsTwoSemisAndOCC(t *testing.T) {
	main, inner, inner2, comp, plain := makePKSTables(t)
	cat := newPKSCatalog(
		pksNamedTable{"m", main},
		pksNamedTable{"i", inner},
		pksNamedTable{"j", inner2},
		pksNamedTable{"c", comp},
		pksNamedTable{"p", plain},
	)
	tx := newPageTestTxn(cat)
	var mRows [][]types.Value
	for id := int64(1); id <= 1025; id++ {
		flag := int64(2)
		if id <= 1024 {
			flag = 1
		}
		mRows = append(mRows, []types.Value{types.Int64Value(id), types.Int64Value(id), types.Int64Value(id), types.Int64Value(flag), types.Int64Value(id)})
	}
	seedTableRows(t, tx, "m", main, tenant.Key{}, mRows)
	var iRows [][]types.Value
	for k := int64(1); k <= 1025; k++ {
		tag := int64(2)
		if k <= 1024 {
			tag = 1
		}
		iRows = append(iRows, []types.Value{types.Int64Value(k), types.Int64Value(k), types.Int64Value(tag)})
	}
	seedTableRows(t, tx, "i", inner, tenant.Key{}, iRows)
	seedTableRows(t, tx, "j", inner2, tenant.Key{}, [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10), types.Int64Value(1)},
		{types.Int64Value(2), types.Int64Value(20), types.Int64Value(1)},
		{types.Int64Value(3), types.Int64Value(30), types.Int64Value(1)},
	})

	// Test empty IN (Values: empty non-nil slice) on Range and Bitmap plans directly.
	emptyInScan := &plan.Scan{
		Table: bind.Table{TableRef: catalog.TableRef{Def: plain, Name: "public.p"}},
		Range: plan.Range{Key: catalog.PKKey(), Columns: []plan.Column{{Equal: []plan.EqConstraint{{Values: []bind.EvalExpr{}}}}}},
	}
	rEmpty := &recordingTxn{pageTestTxn: tx}
	acctEmpty := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	runEmpty, envEmpty := newRun(Transactional(rEmpty), tx, acctEmpty, &plan.Select{}, nil, &pageTestLeader{})
	ksEmpty, err := runEmpty.scanner.primaryKeySet(emptyInScan, envEmpty)
	_ = runEmpty.cursors.close()
	if err != nil {
		t.Fatal(err)
	}
	if ks, ok := ksEmpty.Get(); !ok || !ks.IsEmpty() {
		t.Fatalf("empty IN Range plan: got (%v, %t), want Some(empty)", ks, ok)
	} else {
		assertKeySetSpace(t, "empty_in_range", ks, plain, keyspace.NoTenant())
	}

	// 0 outer candidates -> stays lazy -> returns None, no pullback read recorded.
	r0 := &recordingTxn{pageTestTxn: tx}
	ks0, _, err := runPrimaryKeySet(t, tx, Transactional(r0), cat, "SELECT id FROM m WHERE flag = 999 AND id IN (SELECT k FROM i WHERE tag = 1)", nil, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	if ks0.IsSome() {
		t.Fatalf("0 candidates: got Some, want None (lazy semi-join on secondary index)")
	}
	if hasReadForTable(r0.reads, main, tenant.Key{}) || hasReadForTable(r0.reads, inner, tenant.Key{}) {
		t.Fatalf("0 candidates recorded read: %+v", r0.reads)
	}

	// 1,024 outer candidates with 1,025 inner keys -> stays lazy -> returns None, no inner read recorded.
	r1024 := &recordingTxn{pageTestTxn: tx}
	ks1024, _, err := runPrimaryKeySet(t, tx, Transactional(r1024), cat, "SELECT id FROM m WHERE flag = 1 AND id IN (SELECT k FROM i WHERE tag >= 1)", nil, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	if ks1024.IsSome() {
		t.Fatalf("1024 outer / 1025 inner: got Some, want None (lazy semi-join)")
	}
	if hasReadForTable(r1024.reads, main, tenant.Key{}) || hasReadForTable(r1024.reads, inner, tenant.Key{}) {
		t.Fatalf("1024 outer / 1025 inner recorded read: %+v", r1024.reads)
	}

	// 1,025 outer candidates with 1,024 inner keys -> pulls back inner -> Some({1..1024}), records inner read, NO outer read.
	r1025 := &recordingTxn{pageTestTxn: tx}
	ks1025, _, err := runPrimaryKeySet(t, tx, Transactional(r1025), cat, "SELECT id FROM m WHERE flag >= 1 AND id IN (SELECT k FROM i WHERE tag = 1)", nil, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	ks, ok := ks1025.Get()
	if !ok {
		t.Fatalf("1025 candidates: got None, want Some({1..1024})")
	}
	assertKeySetSpace(t, "1025_candidates", ks, main, keyspace.NoTenant())
	if got := scanIDsInKeySet(t, tx, "m", main, tenant.Key{}, ks); len(got) != 1024 || got[0] != 1 || got[1023] != 1024 {
		t.Fatalf("1025 candidates IDs len=%d first=%d last=%d, want 1024 [1..1024]", len(got), got[0], got[len(got)-1])
	}
	if hasReadForTable(r1025.reads, main, tenant.Key{}) {
		t.Fatalf("1025 candidates recorded speculative outer read: %+v", r1025.reads)
	}
	if len(r1025.reads) == 0 {
		t.Fatalf("1025 candidates dropped real inner query read")
	}

	// Two semi-joins: first pulls back 2 keys ({1, 2}), leaving 2 outer rows; second has 3 inner keys (> 2) so it stays lazy.
	rTwo := &recordingTxn{pageTestTxn: tx}
	ksTwo, _, err := runPrimaryKeySet(t, tx, Transactional(rTwo), cat, "SELECT id FROM m WHERE flag >= 1 AND id IN (SELECT k FROM i WHERE k IN (1, 2)) AND id IN (SELECT k FROM j WHERE tag = 1)", nil, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	kt, ok := ksTwo.Get()
	if !ok {
		t.Fatalf("two semi-joins: got None, want Some({1, 2})")
	}
	if got := scanIDsInKeySet(t, tx, "m", main, tenant.Key{}, kt); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("two semi-joins IDs = %v, want [1 2]", got)
	}
	if hasReadForTable(rTwo.reads, main, tenant.Key{}) {
		t.Fatalf("two semi-joins recorded outer read: %+v", rTwo.reads)
	}
	if hasReadForTable(rTwo.reads, inner2, tenant.Key{}) {
		t.Fatalf("second semi-join should have stayed lazy after first narrowed outer rows, reads=%+v", rTwo.reads)
	}

	// Self-reference: inner reads the same table m and MUST keep its real OCC read.
	rSelf := &recordingTxn{pageTestTxn: tx}
	ksSelf, _, err := runPrimaryKeySet(t, tx, Transactional(rSelf), cat, "SELECT id FROM m WHERE flag >= 1 AND id IN (SELECT id FROM m WHERE x = 10)", nil, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	kss, ok := ksSelf.Get()
	if !ok {
		t.Fatalf("self-reference: got None, want Some({10})")
	}
	if got := scanIDsInKeySet(t, tx, "m", main, tenant.Key{}, kss); !slices.Equal(got, []int64{10}) {
		t.Fatalf("self-reference IDs = %v, want [10]", got)
	}
	if len(rSelf.reads) == 0 {
		t.Fatalf("self-reference dropped inner OCC read")
	}

	// Verify an inner write on tag=1 overlaps r1025's recorded reads (must conflict).
	tagIdx, ok := inner.IndexOf(3)
	if !ok {
		t.Fatal("missing inner.tag index")
	}
	tag1Span, err := tablekey.BitmapForwardValueSpan(inner.ID, tagIdx.ID, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)))
	if err != nil {
		t.Fatal(err)
	}
	innerOverlap := false
	for _, rr := range r1025.reads {
		if len(rr.upper) > 0 {
			if bytes.Compare(rr.lower, tag1Span.End) < 0 && bytes.Compare(tag1Span.Start, rr.upper) < 0 {
				innerOverlap = true
				break
			}
		} else if bytes.Compare(rr.lower, tag1Span.Start) >= 0 && bytes.Compare(rr.lower, tag1Span.End) < 0 {
			innerOverlap = true
			break
		}
	}
	if !innerOverlap {
		t.Fatalf("r1025 recorded reads %+v do not overlap inner tag=1 write [%x, %x)", r1025.reads, tag1Span.Start, tag1Span.End)
	}
}

func TestPrimaryKeySetTenantIsolation(t *testing.T) {
	def := catalog.NewTable(806)
	if _, err := def.AddColumn("ws", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	def.TenantType = typestest.TenantTypeID
	def.TenantColumn = 1
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	cat := newPKSCatalog(pksNamedTable{"td", def})
	tx := newPageTestTxn(cat)
	tnA, err := tenant.Parse(typestest.TenantTypeID, "acme", "test")
	if err != nil {
		t.Fatal(err)
	}
	tnB, err := tenant.Parse(typestest.TenantTypeID, "beta", "test")
	if err != nil {
		t.Fatal(err)
	}
	seedTableRows(t, tx, "td", def, tnA, [][]types.Value{{types.StringValue("acme"), types.Int64Value(1)}, {types.StringValue("acme"), types.Int64Value(2)}})
	seedTableRows(t, tx, "td", def, tnB, [][]types.Value{{types.StringValue("beta"), types.Int64Value(1)}})

	// CROSS TENANT returns None.
	ksCross, _, err := runPrimaryKeySet(t, tx, Transactional(tx), cat, "CROSS TENANT SELECT id FROM td WHERE id = 1", nil, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	if ksCross.IsSome() {
		t.Fatalf("CROSS TENANT: got Some, want None")
	}

	// Single tenant with tenant column condition returns KeySet scoped strictly to acme.
	tx.tenant = tnA
	ksA, _, err := runPrimaryKeySet(t, tx, Transactional(tx), cat, "SELECT id FROM td WHERE ws = 'acme' AND id = 1", nil, tnA)
	if err != nil {
		t.Fatal(err)
	}
	ks, ok := ksA.Get()
	if !ok {
		t.Fatalf("single tenant acme: got None, want Some")
	}
	assertKeySetSpace(t, "acme", ks, def, keyspace.ForTenant(typestest.TenantTypeID, "acme"))
	if got := scanIDsInKeySet(t, tx, "td", def, tnA, ks); !slices.Equal(got, []int64{1}) {
		t.Fatalf("acme IDs = %v, want [1]", got)
	}

	// Missing leading tenant column on PK(ws, id) yields None.
	ksNoLead, _, err := runPrimaryKeySet(t, tx, Transactional(tx), cat, "SELECT id FROM td WHERE id = 1", nil, tnA)
	if err != nil {
		t.Fatal(err)
	}
	if ksNoLead.IsSome() {
		t.Fatalf("single tenant without ws predicate: got Some, want None")
	}

	// Folded-row FALSE and UNKNOWN yield Some(empty).
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"folded_false", "SELECT id FROM td WHERE ws = 'beta' AND id = 1"},
		{"folded_unknown", "SELECT id FROM td WHERE ws = NULL AND id = 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ksOpt, _, err := runPrimaryKeySet(t, tx, Transactional(tx), cat, tc.sql, nil, tnA)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			ks, ok := ksOpt.Get()
			if !ok || !ks.IsEmpty() {
				t.Fatalf("%s: got (%v, %t), want Some(empty)", tc.name, ks, ok)
			}
			assertKeySetSpace(t, tc.name, ks, def, keyspace.ForTenant(typestest.TenantTypeID, "acme"))
		})
	}

	// Folded-path OCC read preservation: subquery inside a folded tenant-column
	// predicate records its real OCC read on the referenced table.
	ref := catalog.NewTable(807)
	ref.Shared = true
	if _, err := ref.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := ref.AddColumn("name", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := ref.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	seedTableRows(t, tx, "tref", ref, tenant.Key{}, [][]types.Value{{types.Int64Value(1), types.StringValue("acme")}})
	catRef := newPKSCatalog(pksNamedTable{"td", def}, pksNamedTable{"tref", ref})
	rFold := &recordingTxn{pageTestTxn: tx}
	ksFold, scFold, err := runPrimaryKeySet(t, tx, Transactional(rFold), catRef, "SELECT id FROM td WHERE ws = (SELECT name FROM tref WHERE id = 1) AND id = 1", nil, tnA)
	if err != nil {
		t.Fatalf("folded OCC test: %v", err)
	}
	if scFold.Fold == nil {
		t.Fatalf("expected non-nil Fold on tenant-subquery predicate")
	}
	if ks, ok := ksFold.Get(); !ok || !slices.Equal(scanIDsInKeySet(t, tx, "td", def, tnA, ks), []int64{1}) {
		t.Fatalf("folded OCC test KeySet = (%v, %t), want Some({1})", ks, ok)
	}
	if !hasReadForTable(rFold.reads, ref, tenant.Key{}) {
		t.Fatalf("folded path dropped OCC read on tref: %+v", rFold.reads)
	}
	if hasReadForTable(rFold.reads, def, tnA) {
		t.Fatalf("folded path recorded speculative outer read on td: %+v", rFold.reads)
	}
}
