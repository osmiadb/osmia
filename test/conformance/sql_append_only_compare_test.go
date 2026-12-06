package conformance

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/test/querygen"
)

// The tests in this file compare two sets of Append-Only tables that a
// generator makes: the tables of one set declare INDEX (<column>) on some
// columns, and the tables of the other declare none. The same rows go into
// both. An index skips row groups for '=' and IN, and changes neither the
// rows of a read nor its conflicts. The server runs the test-only build with
// the small thresholds, so that the rows reach many parts, which merges join,
// with many row groups each.

// The sizes of TestAppendOnlyIndexesGiveTheRowsOfTablesWithoutThem: the
// rounds, and in each round, the transactions that append rows and the
// queries.
const (
	appendRounds  = 4
	appendWrites  = 30
	appendQueries = 40
)

// An index of an Append-Only table does not change the rows of a read. A
// generator makes a table with a TENANT KEY and a shared table in two sets:
// the tables of one set have INDEX (<column>) on a random choice of their
// comparable columns that are not BOOL, and the tables of the other have no
// index. Transactions append the same rows to both sets with INSERT ...
// VALUES, INSERT ... SELECT, and structured AppendBatch, which give the same
// counts. Generated queries with '=' and IN on indexed and other columns,
// range bounds of at and of other columns, AND, OR, NOT, GROUP BY of
// date_trunc, time_bucket, and date_part with percentile and other
// aggregates, and ORDER BY at with and without LIMIT give the same rows on
// both sets. EXPLAIN shows a read by the TIME INDEX, with at in
// range_columns when a conjunct bounds it, and in filter_indexes each
// indexed column that a conjunct compares with '=' or IN, in byte order.
// The test fails when the Columnar Store did not flush and merge parts.
func TestAppendOnlyIndexesGiveTheRowsOfTablesWithoutThem(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("it appends its rows in batches, and runs its queries with Query, whose rows do not depend on the send mode"),
		run: func(t *testing.T, c combination) {
			s, _ := startSmallIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := querygen.NewAppendOnlyGen(newGenerator(t).r)
			var create []*osmiav1.SqlStep
			for _, tw := range g.Create() {
				create = append(create, twinSteps(tw)...)
			}
			cl.execDDL(t, create...)
			filtered := 0
			for range appendRounds {
				for range appendWrites {
					appendTwins(t, cl, g.Write())
				}
				for range appendQueries {
					q := g.Query()
					checkAppendQuery(t, cl, q)
					if checkAppendExplain(t, cl, q) {
						filtered++
					}
				}
			}
			if filtered == 0 {
				t.Errorf("no query read an index to skip row groups")
			}
			steps := endpointsScrape(t, s)["osmia_columnar_step_bytes_total"]
			done := map[string]bool{}
			for _, m := range steps.GetMetric() {
				done[endpointsLabels(m)["kind"]] = m.GetCounter().GetValue() > 0
			}
			if !done["flush"] || !done["merge"] {
				t.Errorf("the steps of the Columnar Store wrote bytes in %v, want flushes and merges", done)
			}
		},
	})
}

// appendTwins runs w as one transaction, and checks that the two forms of
// each statement and of each AppendBatch give the same count.
func appendTwins(t *testing.T, cl *client, w querygen.AppendWrite) {
	t.Helper()
	req := &osmiav1.ExecuteTxRequest{Tenant: w.Tenant}
	for _, st := range w.Statements {
		req.Statements = append(req.Statements, twinSteps(st)...)
	}
	for _, a := range w.Appends {
		var rows []*osmiav1.Row
		for _, r := range a.Rows {
			vs := make([]*osmiav1.Value, len(r))
			for i, v := range r {
				vs[i] = appendValue(t, v)
			}
			rows = append(rows, values(vs...))
		}
		req.Appends = append(req.Appends, appendBatch(a.Indexed, a.Columns, rows...), appendBatch(a.Plain, a.Columns, rows...))
	}
	got, res := cl.executeTxResponse(t, req)
	if got.code != 0 {
		t.Fatalf("the appends %v with the tenant %q = %v, want them to commit", req, w.Tenant, got)
	}
	for i := 0; i+1 < len(res.GetResults()); i += 2 {
		if a, b := res.GetResults()[i].GetCount(), res.GetResults()[i+1].GetCount(); a != b {
			t.Errorf("%s and %s have the counts %d and %d, want them equal", req.Statements[i].GetSql(), req.Statements[i+1].GetSql(), a, b)
		}
	}
	for i := 0; i+1 < len(res.GetAppends()); i += 2 {
		if a, b := res.GetAppends()[i].GetCount(), res.GetAppends()[i+1].GetCount(); a != b || a != uint64(len(req.Appends[i].GetRows())) {
			t.Errorf("the AppendBatches of %d rows to %s and %s have the counts %d and %d", len(req.Appends[i].GetRows()), req.Appends[i].GetTable(), req.Appends[i+1].GetTable(), a, b)
		}
	}
}

// appendValue returns the value v of a row of querygen.AppendTwin.
func appendValue(t *testing.T, v any) *osmiav1.Value {
	t.Helper()
	switch v := v.(type) {
	case nil:
		return nullValue()
	case int64:
		return int64Value(v)
	case float64:
		return float64Value(v)
	case string:
		return stringValue(v)
	case bool:
		return boolValue(v)
	case time.Time:
		return timestampValue(v.Unix(), int32(v.Nanosecond()))
	}
	t.Fatalf("the generator made the value %v of the type %T", v, v)
	return nil
}

// checkAppendQuery runs the two forms of q with Query, and checks that they
// give the same rows.
func checkAppendQuery(t *testing.T, cl *client, q querygen.AppendQuery) {
	t.Helper()
	what := func() string {
		return fmt.Sprintf("the query %s and the query %s with the tenant %q", q.Indexed, q.Plain, q.Tenant)
	}
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: q.Indexed, Tenant: q.Tenant})
	want, wantRes := cl.query(t, &osmiav1.QueryRequest{Sql: q.Plain, Tenant: q.Tenant})
	if got.code != 0 || want.code != 0 {
		t.Errorf("%s: %v and %v, want their rows", what(), got, want)
		return
	}
	if q.Kind != querygen.AppendTimeOrdered {
		checkTwinRows(t, what, false, res.GetRows(), wantRes.GetRows())
		return
	}
	ref := wantRes.GetRows()
	if q.Limit > 0 {
		unlimited := strings.TrimSuffix(q.Plain, " LIMIT "+strconv.Itoa(q.Limit))
		out, refRes := cl.query(t, &osmiav1.QueryRequest{Sql: unlimited, Tenant: q.Tenant})
		if out.code != 0 {
			t.Errorf("the query %s with the tenant %q = %v, want its rows", unlimited, q.Tenant, out)
			return
		}
		ref = refRes.GetRows()
	}
	desc := strings.Contains(q.Plain, " DESC")
	checkTimeOrder(t, what, desc, q.Limit, res.GetRows(), ref)
	checkTimeOrder(t, what, desc, q.Limit, wantRes.GetRows(), ref)
}

// checkTimeOrder checks that got, the rows of a query with ORDER BY at and
// the limit limit, or 0 for none, are rows of ref, the rows of the query
// with no limit, in the order. The first column of a row is at, and the
// order of the rows with one value of at is not given: got has the values
// of at of the first rows of ref, and the rows of each value of at of ref,
// except the last value when a limit cuts its rows, which are some of them.
func checkTimeOrder(t *testing.T, what func() string, desc bool, limit int, got, ref []*osmiav1.Row) {
	t.Helper()
	n := len(ref)
	if limit > 0 {
		n = min(n, limit)
	}
	at := func(r *osmiav1.Row) time.Time { return r.GetValues()[0].GetTimestampValue().AsTime() }
	ordered := func(rows []*osmiav1.Row) bool {
		return slices.IsSortedFunc(rows, func(a, b *osmiav1.Row) int {
			if desc {
				return at(b).Compare(at(a))
			}
			return at(a).Compare(at(b))
		})
	}
	if len(got) != n || !ordered(got) || !ordered(ref) {
		t.Errorf("%s: %d rows in the order of at %v, want %d rows in it, of the reference in the order of at %v", what(), len(got), ordered(got), n, ordered(ref))
		return
	}
	// groups returns the keys of the rows of each value of at, sorted.
	groups := func(rows []*osmiav1.Row) ([]time.Time, [][]string) {
		var ats []time.Time
		var keys [][]string
		for i, k := range rowKeys(t, rows) {
			if len(ats) == 0 || !ats[len(ats)-1].Equal(at(rows[i])) {
				ats = append(ats, at(rows[i]))
				keys = append(keys, nil)
			}
			keys[len(keys)-1] = append(keys[len(keys)-1], k)
		}
		for _, ks := range keys {
			slices.Sort(ks)
		}
		return ats, keys
	}
	gotAts, gotKeys := groups(got)
	refAts, refKeys := groups(ref)
	for i := range gotAts {
		last := i == len(gotAts)-1 && len(got) < len(ref)
		switch {
		case !gotAts[i].Equal(refAts[i]):
			t.Errorf("%s: the rows have the time %v at the place of %v", what(), gotAts[i], refAts[i])
			return
		case !last && !slices.Equal(gotKeys[i], refKeys[i]):
			t.Errorf("%s: the rows of the time %v are\n%s\nwant\n%s", what(), gotAts[i], strings.Join(gotKeys[i], "\n"), strings.Join(refKeys[i], "\n"))
		case last && !subset(gotKeys[i], refKeys[i]):
			t.Errorf("%s: the rows of the time %v are\n%s\nwant some of\n%s", what(), gotAts[i], strings.Join(gotKeys[i], "\n"), strings.Join(refKeys[i], "\n"))
		}
	}
}

// subset reports whether the sorted multiset a is in the sorted multiset b.
func subset(a, b []string) bool {
	j := 0
	for _, x := range a {
		for j < len(b) && b[j] < x {
			j++
		}
		if j == len(b) || b[j] != x {
			return false
		}
		j++
	}
	return true
}

// checkAppendExplain checks EXPLAIN of the two forms of q, and reports
// whether the form for the tables with indexes reads an index.
func checkAppendExplain(t *testing.T, cl *client, q querygen.AppendQuery) bool {
	t.Helper()
	filtered := false
	for i, sql := range []string{q.Indexed, q.Plain} {
		got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + sql, Tenant: q.Tenant})
		if got.code != 0 || len(res.GetRows()) != 1 {
			t.Errorf("EXPLAIN %s = %v with %d rows, want one row", sql, got, len(res.GetRows()))
			continue
		}
		vs := res.GetRows()[0].GetValues()
		strs := func(v *osmiav1.Value) []string {
			var out []string
			for _, e := range v.GetArrayValue().GetValues() {
				out = append(out, e.GetStringValue())
			}
			return out
		}
		keyType, ranges, filters := vs[3].GetStringValue(), strs(vs[5]), strs(vs[6])
		indexes, want := q.Indexes, q.Filters
		if i == 1 {
			indexes, want = nil, nil
		}
		ok := keyType == "TIME INDEX" && slices.IsSorted(filters) && len(slices.Compact(slices.Clone(filters))) == len(filters)
		for _, f := range filters {
			ok = ok && slices.Contains(indexes, f)
		}
		for _, f := range want {
			ok = ok && slices.Contains(filters, f)
		}
		if q.Narrows && !slices.Equal(ranges, []string{"at"}) || !q.Narrows && len(ranges) > 1 {
			ok = false
		}
		if !ok {
			t.Errorf("EXPLAIN %s has the key_type %q, the range_columns %v, and the filter_indexes %v; want TIME INDEX, [at] when a conjunct bounds at (%v), and filter_indexes in byte order of the indexes %v with %v", sql, keyType, ranges, filters, q.Narrows, indexes, want)
		}
		filtered = filtered || i == 0 && len(filters) > 0
	}
	return filtered
}

// The number of the reads of TestAnIndexDoesNotChangeTheConflictsOfAnAppendOnlyTable,
// and the transactions that append rows before them.
const (
	appendConflicts      = 40
	appendConflictWrites = 20
)

// An index of an Append-Only table does not change the conflicts of a read
// in a transaction. A generator makes the two sets of tables of
// TestAppendOnlyIndexesGiveTheRowsOfTablesWithoutThem with the same rows.
// For each generated read, a transaction reads the rows of a table of each
// set and appends a row out of the days of the rows, and another transaction
// commits an append to the same table at a random time first. The commits
// of both sets conflict or neither does. When the read bounds at with
// conjuncts alone, the commit conflicts exactly when the time of the other
// append is in the bounds, and a read with no bound of at conflicts with
// every append.
func TestAnIndexDoesNotChangeTheConflictsOfAnAppendOnlyTable(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s, _ := startSmallIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		g := querygen.NewAppendOnlyGen(newGenerator(t).r)
		var create []*osmiav1.SqlStep
		for _, tw := range g.Create() {
			create = append(create, twinSteps(tw)...)
		}
		cl.execDDL(t, create...)
		for range appendConflictWrites {
			appendTwins(t, cl, g.Write())
		}
		counts := map[bool]int{}
		for range appendConflicts {
			cf := g.Conflict()
			var outcomes [2]bool
			for i, side := range [][3]string{
				{cf.Read.Indexed, cf.Own.Indexed, cf.Append.Indexed},
				{cf.Read.Plain, cf.Own.Plain, cf.Append.Plain},
			} {
				a := cl.begin(t, &osmiav1.BeginTx{Tenant: cf.Tenant})
				a.run(t, sqlStep(side[0]))
				a.run(t, sqlStep(side[1]))
				cl.batchIn(t, cf.Tenant, sqlStep(side[2]))
				got := a.commit(t)
				switch {
				case got.code == 0:
				case got.code == connect.CodeAborted && got.reason == "TX_CONFLICT":
					outcomes[i] = true
				default:
					t.Fatalf("the commit after %s, %s, and %s with the tenant %q = %v, want a commit or TX_CONFLICT", side[0], side[1], side[2], cf.Tenant, got)
				}
			}
			counts[outcomes[0]]++
			if outcomes[0] != outcomes[1] {
				t.Errorf("after the read %s and the append %s with the tenant %q, the transaction with indexes conflicts: %v, and the one without them: %v", cf.Read.Indexed, cf.Append.Indexed, cf.Tenant, outcomes[0], outcomes[1])
			}
			if cf.Known && outcomes[1] != cf.Conflicts {
				t.Errorf("after the read %s and the append %s with the tenant %q, the transaction conflicts: %v, want %v", cf.Read.Plain, cf.Append.Plain, cf.Tenant, outcomes[1], cf.Conflicts)
			}
		}
		if counts[true] == 0 || counts[false] == 0 {
			t.Errorf("the transactions conflicted %d times and committed %d times, want both", counts[true], counts[false])
		}
	}))
}

// The number of the paginated queries of
// TestThePagesOfAnAppendOnlyTableGiveTheRowsOfOneQuery in each round.
const appendPaginatedQueries = 15

// The pages of a query of an Append-Only table by ORDER BY at, ASC or DESC,
// give the rows of the query with no pages. A generator makes the two sets of
// tables of TestAppendOnlyIndexesGiveTheRowsOfTablesWithoutThem with the same
// rows. For each generated query, a walk over its pages with next_page_token,
// and a walk back from its last page with prev_page_token, each give the rows
// of the query in the order of at, on both sets: the walks over the pages of
// one form give the same rows in the same order, because _seq orders the rows
// of one value of at. No page has more rows than its page size. Many rows
// share a value of at, and the test fails unless a walk puts the border of
// two pages between two rows of one value of at.
func TestThePagesOfAnAppendOnlyTableGiveTheRowsOfOneQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("it appends its rows in batches, and pages through its queries with Query"),
		run: func(t *testing.T, c combination) {
			s, _ := startSmallIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := querygen.NewAppendOnlyGen(newGenerator(t).r)
			var create []*osmiav1.SqlStep
			for _, tw := range g.Create() {
				create = append(create, twinSteps(tw)...)
			}
			cl.execDDL(t, create...)
			inside := 0
			for range 2 {
				for range appendWrites {
					appendTwins(t, cl, g.Write())
				}
				for i := range appendPaginatedQueries {
					q := g.PaginatedAppendQuery()
					out, ref := cl.query(t, &osmiav1.QueryRequest{Sql: q.Plain, Tenant: q.Tenant})
					if out.code != 0 {
						t.Errorf("the query %s with the tenant %q = %v, want its rows", q.Plain, q.Tenant, out)
						continue
					}
					desc := strings.Contains(q.Plain, " DESC")
					pageSize := uint32(1 + i%7)
					for _, sql := range []string{q.Indexed, q.Plain} {
						what := func() string {
							return fmt.Sprintf("the pages of %d rows of %s with the tenant %q", pageSize, sql, q.Tenant)
						}
						fwd, bwd, borders, ok := walkPages(t, cl, sql, q.Tenant, pageSize, len(ref.GetRows()))
						if !ok {
							continue
						}
						for _, j := range borders {
							if j > 0 && j < len(fwd) && fwd[j-1].GetValues()[0].GetTimestampValue().AsTime().Equal(fwd[j].GetValues()[0].GetTimestampValue().AsTime()) {
								inside++
							}
						}
						checkTimeOrder(t, what, desc, 0, fwd, ref.GetRows())
						checkTwinRows(t, func() string { return "the walk back over " + what() }, true, bwd, fwd)
					}
				}
			}
			if inside == 0 {
				t.Errorf("no walk put the border of two pages between two rows of one value of at")
			}
		},
	})
}

// walkPages walks over the pages of sql of pageSize rows with
// next_page_token, and back from its last page with prev_page_token. It
// returns the rows of the pages of each walk in the order of the query, the
// place in fwd of the first row of each page of the walk forward, and false
// after it failed the test. n is the number of the rows of the query.
func walkPages(t *testing.T, cl *client, sql, tenant string, pageSize uint32, n int) (fwd, bwd []*osmiav1.Row, borders []int, ok bool) {
	t.Helper()
	page := func(tok string) (*osmiav1.QueryResponse, bool) {
		t.Helper()
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, Tenant: tenant, PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Errorf("a page of %d rows of %s with the tenant %q = %v, want its rows", pageSize, sql, tenant, out)
			return nil, false
		}
		if len(res.GetRows()) > int(pageSize) {
			t.Errorf("a page of %d rows of %s with the tenant %q has %d rows", pageSize, sql, tenant, len(res.GetRows()))
			return nil, false
		}
		return res, true
	}
	var last *osmiav1.QueryResponse
	for tok, pages := "", 0; ; pages++ {
		if pages > n+1 {
			t.Errorf("the pages of %d rows of %s with the tenant %q go on past %d pages", pageSize, sql, tenant, pages)
			return nil, nil, nil, false
		}
		res, ok := page(tok)
		if !ok {
			return nil, nil, nil, false
		}
		borders = append(borders, len(fwd))
		fwd = append(fwd, res.GetRows()...)
		last = res
		if tok = res.GetNextPageToken(); tok == "" {
			break
		}
	}
	pages := [][]*osmiav1.Row{last.GetRows()}
	for tok := last.GetPrevPageToken(); tok != ""; {
		if len(pages) > n+1 {
			t.Errorf("the pages back of %d rows of %s with the tenant %q go on past %d pages", pageSize, sql, tenant, len(pages))
			return nil, nil, nil, false
		}
		res, ok := page(tok)
		if !ok {
			return nil, nil, nil, false
		}
		pages = append(pages, res.GetRows())
		tok = res.GetPrevPageToken()
	}
	for i := len(pages) - 1; i >= 0; i-- {
		bwd = append(bwd, pages[i]...)
	}
	return fwd, bwd, borders, true
}
