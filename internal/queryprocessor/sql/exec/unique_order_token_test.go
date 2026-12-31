package exec

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// walkPages reads each page of name through run, from the first page by the
// next tokens and then back from the last page by the prev tokens, and
// checks that the pages give the rows want in their order both ways, and
// that each page succeeds.
func walkPages(t *testing.T, name string, run func(token string) pathRun, want []int64) {
	t.Helper()
	var (
		got   []int64
		page  pathRun
		token string
	)
	for i := 0; ; i++ {
		if i > 4*len(want)+400 {
			t.Fatalf("%s gives no last page after %d pages", name, i)
		}
		if page = run(token); page.reason != "" {
			t.Fatalf("%s fails with %s in the page %d after %q", name, page.reason, i, token)
		}
		got = append(got, page.rows...)
		if page.next == "" {
			break
		}
		token = page.next
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s gives %d rows in pages, want %d: %s", name, len(got), len(want), diffIDs(got, want))
	}
	var back []int64
	for i, prev := 0, page.prev; prev != ""; i++ {
		if i > 4*len(want)+400 {
			t.Fatalf("%s gives no first page back after %d pages", name, i)
		}
		p := run(prev)
		if p.reason != "" {
			t.Fatalf("%s fails with %s in the page %d back, after %q", name, p.reason, i, prev)
		}
		back = append(slices.Clone(p.rows), back...)
		prev = p.prev
	}
	if !slices.Equal(back, want[:len(back)]) || len(want)-len(back) > len(page.rows) {
		t.Fatalf("%s gives %v back from its last page, want %v", name, back, want[:len(want)-len(page.rows)])
	}
}

// A page in the order of a UNIQUE constraint whose ORDER BY has items after
// the columns of the constraint can stop past ScanLimit right after an entry
// whose row the scan passes over: a row out of the bitmaps of WHERE, or an
// entry that holds NULL. Its tokens hold the place of that row in each
// item, so each page after them reads, forward and back, and the pages give
// the rows of the oracle in its order.
func TestUniqueOrderTokensPastAPassedRowHoldEachItem(t *testing.T) {
	const n = 200
	tbl, kv, proj, rows := pathsTable(t, n, nil)
	byW := func(a, b pathRow) int { return cmp.Compare(a.w, b.w) }
	byU := func(a, b pathRow) int { return cmp.Compare(*a.u, *b.u) }
	p1 := func(r pathRow) bool { return r.p == 1 }
	p1U := func(r pathRow) bool { return r.p == 1 && r.u != nil }
	for _, q := range []struct {
		sql   string
		keep  func(r pathRow) bool
		order func(a, b pathRow) int
	}{
		{"SELECT id FROM t WHERE p = 1 ORDER BY w, id", p1, byW},
		{"SELECT id FROM t WHERE p = 1 ORDER BY w DESC, id DESC", p1, func(a, b pathRow) int { return -byW(a, b) }},
		{"SELECT id FROM t WHERE p = 1 AND u IS NOT NULL ORDER BY u DESC, id", p1U, func(a, b pathRow) int { return -byU(a, b) }},
		{"SELECT id FROM t WHERE p = 1 AND u IS NOT NULL ORDER BY u, id DESC", p1U, byU},
		{"SELECT id FROM t WHERE u IS NOT NULL ORDER BY u DESC, id", func(r pathRow) bool { return r.u != nil }, func(a, b pathRow) int { return -byU(a, b) }},
		{"SELECT id FROM t WHERE u IS NOT NULL ORDER BY u, id", func(r pathRow) bool { return r.u != nil }, byU},
	} {
		var kept []pathRow
		for _, r := range rows {
			if q.keep(r) {
				kept = append(kept, r)
			}
		}
		var want []int64
		for _, r := range slices.SortedFunc(slices.Values(kept), q.order) {
			want = append(want, r.id)
		}
		if top := topExplainRow(explainPath(t, tbl, kv, proj, q.sql, nil)); top == nil || top[3].AsString() != catalog.KeyTypeUnique || !top[10].AsBool() {
			t.Fatalf("EXPLAIN %s shows the top read %v, want the order of a UNIQUE constraint", q.sql, top)
		}
		for _, limit := range []int64{1, 200, 700} {
			walkPages(t, fmt.Sprintf("%s limit=%d", q.sql, limit), func(token string) pathRun {
				return runPath(t, kv, proj, q.sql, nil, PageRequest{Size: 3, Token: token, ScanLimit: pageScanLimit(t, limit)}, 0)
			}, want)
		}
	}
}

// exprRow is a row of exprOrderTable.
type exprRow struct {
	id, p, w, r int64
	u           *int64
}

// exprOrderTable returns the table t (id INT64, p INT64, w INT64, r INT64,
// u Nullable(INT64)), PRIMARY KEY (id), INDEX (p), UNIQUE uq_u (u), and
// UNIQUE uq_w (w), with 40 rows, and the rows. w orders the rows in the
// reverse of id. p is 1 for the rows of odd id, whose r is id + 1. r is 0
// or the largest INT64 in the other rows, and u is NULL in them for an id
// that is a multiple of four.
func exprOrderTable(t *testing.T) (*catalog.Table, *pageTestTxn, []exprRow) {
	t.Helper()
	tbl := catalog.NewTable(46)
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "p", Type: types.Of(types.Int64)},
		{Name: "w", Type: types.Of(types.Int64)},
		{Name: "r", Type: types.Of(types.Int64)},
		{Name: "u", Type: nullInt},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	for _, u := range []struct {
		name string
		col  catalog.ColumnID
	}{{"uq_u", 5}, {"uq_w", 3}} {
		if _, err := tbl.AddUnique(u.name, []catalog.ColumnID{u.col}); err != nil {
			t.Fatal(err)
		}
	}
	kv := newPageTestTxn(oneTable{t: tbl})
	var (
		rows   []exprRow
		values []string
	)
	for id := range int64(40) {
		r := exprRow{id: id, p: 1, w: 100 - id, r: id + 1}
		u := "NULL"
		if id%2 == 0 {
			r.p, r.r = 2, 0
			if id%4 == 2 {
				r.r = math.MaxInt64
			}
		}
		if id%4 != 0 {
			v := id * 2
			r.u, u = &v, fmt.Sprint(v)
		}
		rows = append(rows, r)
		values = append(values, fmt.Sprintf("(%d, %d, %d, %d, %s)", r.id, r.p, r.w, r.r, u))
	}
	parsed, perr := syntax.Parse("INSERT INTO t (id, p, w, r, u) VALUES " + strings.Join(values, ", "))
	if perr != nil {
		t.Fatal(perr)
	}
	cat := oneTable{t: tbl}
	s, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Execute(kv, newMemAcct(t, nil), plan.Build(s.Statement), bind.Values(), &pageTestLeader{}); err != nil {
		t.Fatal(err)
	}
	return tbl, kv, rows
}

// An ORDER BY whose items after the columns of a UNIQUE constraint are not
// all columns reads in another order than the order of the constraint. A
// page in that order can end past ScanLimit right after a row that WHERE
// excludes, and its tokens would hold the values of the items on that row.
// So no page evaluates those items on a row that WHERE excludes, and each
// page succeeds with the rows of the oracle in its order, even where the
// items fail on the excluded rows: NOT_NULL_VIOLATION, DIVISION_BY_ZERO,
// and VALUE_OUT_OF_RANGE.
func TestUniqueOrderWithExpressionsAfterItEvaluatesThemOnRowsOfWhereOnly(t *testing.T) {
	tbl, kv, rows := exprOrderTable(t)
	proj := accesstest.New()
	byW := func(a, b exprRow) int { return cmp.Compare(a.w, b.w) }
	for _, q := range []struct {
		sql   string
		keep  func(r exprRow) bool
		order func(a, b exprRow) int
	}{
		{"SELECT id FROM t WHERE u IS NOT NULL ORDER BY u DESC, non_null(u)", func(r exprRow) bool { return r.u != nil }, func(a, b exprRow) int { return -cmp.Compare(*a.u, *b.u) }},
		{"SELECT id FROM t WHERE p = 1 ORDER BY w, 1 / r", func(r exprRow) bool { return r.p == 1 }, byW},
		{"SELECT id FROM t WHERE r > 0 ORDER BY w, 1 / r", func(r exprRow) bool { return r.r > 0 }, byW},
		{"SELECT id FROM t WHERE p = 1 ORDER BY w, r + 1", func(r exprRow) bool { return r.p == 1 }, byW},
	} {
		var want []int64
		for _, r := range slices.SortedFunc(slices.Values(slices.DeleteFunc(slices.Clone(rows), func(r exprRow) bool { return !q.keep(r) })), q.order) {
			want = append(want, r.id)
		}
		if top := topExplainRow(explainPath(t, tbl, kv, proj, q.sql, nil)); top != nil && top[3].AsString() == catalog.KeyTypeUnique && top[10].AsBool() {
			t.Fatalf("EXPLAIN %s shows the top read %v in the order of a UNIQUE constraint", q.sql, top)
		}
		for _, limit := range []int64{1, 2, 0} {
			walkPages(t, fmt.Sprintf("%s limit=%d", q.sql, limit), func(token string) pathRun {
				return runPath(t, kv, proj, q.sql, nil, PageRequest{Size: 3, Token: token, ScanLimit: pageScanLimit(t, limit)}, 0)
			}, want)
		}
	}
}

// tenantRow is a row of tenantUniqueTable.
type tenantRow struct {
	org         string
	id, p, w, v int64
}

// tenantUniqueTable returns the table t (org, a tenant column over STRING,
// id INT64, p INT64, w INT64, v INT64), PRIMARY KEY (id), INDEX (p), and
// UNIQUE uq_w over the columns of uniqueCols, with 60 rows in each of the
// tenants x and y, and the rows. The two tenants share the values of w.
func tenantUniqueTable(t *testing.T, uniqueCols []catalog.ColumnID) (*catalog.Table, *pageTestTxn, []tenantRow) {
	t.Helper()
	tbl := catalog.NewTable(45)
	for _, c := range []catalog.Column{
		{Name: "org", Type: typestest.Tenant(types.Of(types.String))},
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "p", Type: types.Of(types.Int64)},
		{Name: "w", Type: types.Of(types.Int64)},
		{Name: "v", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("uq_w", uniqueCols); err != nil {
		t.Fatal(err)
	}
	kv := newPageTestTxn(oneTable{t: tbl})
	var rows []tenantRow
	for i, org := range []string{"x", "y"} {
		kv.tenant = tenantKey(t, org)
		var values []string
		for j := range int64(60) {
			r := tenantRow{org: org, id: int64(i)*100 + j, p: 1 + j%3/2, w: j * 37 % 101, v: 60 - j}
			rows = append(rows, r)
			values = append(values, fmt.Sprintf("('%s', %d, %d, %d, %d)", r.org, r.id, r.p, r.w, r.v))
		}
		parsed, perr := syntax.Parse("INSERT INTO t (org, id, p, w, v) VALUES " + strings.Join(values, ", "))
		if perr != nil {
			t.Fatal(perr)
		}
		cat := oneTable{t: tbl}
		s, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Scope: bind.ScopeOf(kv.tenant)})
		if err != nil {
			t.Fatal(err)
		}
		acct := account.NewRequest(t.Context(), kv.tenant, account.User).Transaction(func() error { return nil }).Statement()
		if _, err := Execute(kv, acct, plan.Build(s.Statement), bind.Values(), &pageTestLeader{}); err != nil {
			t.Fatal(err)
		}
	}
	return tbl, kv, rows
}

// runTenantPage runs the page of req of the paginated SELECT sql over kv in
// the tenant ten, and returns the plan of sql with the page.
func runTenantPage(t *testing.T, kv *pageTestTxn, ten tenant.Key, sql string, req PageRequest) (plan.Plan, pathRun) {
	t.Helper()
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	kv.tenant = ten
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: kv.cat, Reads: kv.cat}, bind.Request{Scope: bind.ScopeOf(ten), Query: true, ReadOnly: true, Paginated: true})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	p := plan.Build(bound.Statement)
	req.Fingerprint = QueryFingerprint(testDatabaseHistory(), parsed, nil, ten)
	sink := &pageStreamSink{}
	acct := account.NewRequest(t.Context(), ten, account.User).Transaction(func() error { return nil }).Statement()
	tokens, err := StreamPage(Transactional(kv), acct, p, bind.Values(), &pageTestLeader{}, req, sink)
	if err != nil {
		var e *dberr.Error
		if !errors.As(err, &e) {
			t.Fatalf("%s: %v", sql, err)
		}
		return p, pathRun{reason: fmt.Sprint(e.Reason())}
	}
	return p, pathRun{rows: idList(sink.rows), next: tokens.Next, prev: tokens.Prev}
}

// A paginated query of one tenant in the order of a UNIQUE constraint over
// the tenant column and another column, whose ORDER BY leaves out the tenant
// column and whose primary key does not hold it, reads each page, forward
// and back, with and without a cutoff past ScanLimit, whichever place the
// tenant column has in the constraint.
func TestUniqueOrderPagesOfOneTenantLeaveTheTenantColumnOut(t *testing.T) {
	byW := func(a, b tenantRow) int { return cmp.Or(cmp.Compare(a.w, b.w), cmp.Compare(a.id, b.id)) }
	for _, c := range []struct {
		name string
		cols []catalog.ColumnID
	}{
		{"UNIQUE (org, w)", []catalog.ColumnID{1, 4}},
		{"UNIQUE (w, org)", []catalog.ColumnID{4, 1}},
	} {
		_, kv, rows := tenantUniqueTable(t, c.cols)
		x := tenantKey(t, "x")
		for _, q := range []struct {
			sql   string
			ten   tenant.Key
			keep  func(r tenantRow) bool
			order func(a, b tenantRow) int
		}{
			{"SELECT id FROM t WHERE p = 1 ORDER BY w", x, func(r tenantRow) bool { return r.org == "x" && r.p == 1 }, byW},
			{"SELECT id FROM t WHERE p = 1 ORDER BY w DESC, id", x, func(r tenantRow) bool { return r.org == "x" && r.p == 1 }, func(a, b tenantRow) int { return -byW(a, b) }},
			{"SELECT id FROM t ORDER BY w", x, func(r tenantRow) bool { return r.org == "x" }, byW},
		} {
			var want []int64
			for _, r := range slices.SortedFunc(slices.Values(rows), q.order) {
				if q.keep(r) {
					want = append(want, r.id)
				}
			}
			p, _ := runTenantPage(t, kv, q.ten, q.sql, PageRequest{Size: 4})
			if s := plan.Scans(p)[0]; s.Bitmap == nil || !s.Bitmap.OrderByKey || s.Bitmap.OrderKey.Kind() != catalog.UniqueKeyKind {
				t.Fatalf("%s %s reads in another order than the order of uq_w", c.name, q.sql)
			}
			for _, limit := range []int64{0, 1, 150} {
				walkPages(t, fmt.Sprintf("%s %s limit=%d", c.name, q.sql, limit), func(token string) pathRun {
					_, run := runTenantPage(t, kv, q.ten, q.sql, PageRequest{Size: 4, Token: token, ScanLimit: pageScanLimit(t, limit)})
					return run
				}, want)
			}
		}
	}
}
