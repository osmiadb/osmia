package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file page the rows of Append-Only tables, read them in
// the order of their TIME INDEX with LIMIT, and group them.

// createEvents creates the Append-Only table of the tests of this file: a
// shared table, which a transaction and a Query read without a tenant ID.
const createEvents = "CREATE APPEND ONLY TABLE ev (at TIMESTAMP, n INT64, tag STRING, v Nullable(INT64), TIME INDEX (at), INDEX (tag))"

// evRow is a row of the table ev: its time in seconds after the Unix epoch,
// and its values. v is NULL when hasV is false.
type evRow struct {
	sec, n int64
	tag    string
	v      int64
	hasV   bool
}

// insertEvents returns the INSERT of the rows rows into ev, in their order.
func insertEvents(rows ...evRow) *osmiav1.SqlStep {
	var vals []string
	for _, r := range rows {
		v := "NULL"
		if r.hasV {
			v = fmt.Sprint(r.v)
		}
		vals = append(vals, fmt.Sprintf("(TIMESTAMP '1970-01-01T00:00:00Z' + INTERVAL '%d seconds', %d, '%s', %s)", r.sec, r.n, r.tag, v))
	}
	return sqlStep("INSERT INTO ev (at, n, tag, v) VALUES " + strings.Join(vals, ", "))
}

// walkQuery pages req with Query from the start to the end, and then back
// from the prev_page_token of the last page to the start. It returns the
// values of the column col of the rows of the walk forward, and of the walk
// back, in the order of the statement. It checks the tokens of each page:
// no prev_page_token on the first page, and a next_page_token on each page
// of the walk back.
func walkQuery(t *testing.T, cl *client, req *osmiav1.QueryRequest, col int) (forward, backward []int64) {
	t.Helper()
	var last []int64
	var prev string
	for page := 0; ; page++ {
		r := &osmiav1.QueryRequest{Sql: req.GetSql(), Params: req.GetParams(), Tenant: req.GetTenant(), PageSize: req.GetPageSize(), PageToken: req.GetPageToken()}
		out, res := queryPage(t, cl, r)
		if out.code != 0 {
			t.Fatalf("%s: page %d = %+v", req.GetSql(), page, out)
		}
		if page == 0 && res.GetPrevPageToken() != "" {
			t.Errorf("%s: the first page has a prev_page_token", req.GetSql())
		}
		if page > 0 && res.GetPrevPageToken() == "" {
			t.Errorf("%s: the page %d has no prev_page_token", req.GetSql(), page)
		}
		last = rowInt64s(res.GetRows(), col)
		forward = append(forward, last...)
		prev = res.GetPrevPageToken()
		if res.GetNextPageToken() == "" {
			break
		}
		req = &osmiav1.QueryRequest{Sql: req.GetSql(), Params: req.GetParams(), Tenant: req.GetTenant(), PageSize: req.GetPageSize(), PageToken: res.GetNextPageToken()}
		if page > 100 {
			t.Fatalf("%s: the walk does not end", req.GetSql())
		}
	}
	pages := [][]int64{last}
	for tok := prev; tok != ""; {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: req.GetSql(), Params: req.GetParams(), Tenant: req.GetTenant(), PageSize: req.GetPageSize(), PageToken: tok})
		if out.code != 0 {
			t.Fatalf("%s: a page back = %+v", req.GetSql(), out)
		}
		if res.GetNextPageToken() == "" {
			t.Errorf("%s: a page back has no next_page_token", req.GetSql())
		}
		pages = append(pages, rowInt64s(res.GetRows(), col))
		tok = res.GetPrevPageToken()
		if len(pages) > 100 {
			t.Fatalf("%s: the walk back does not end", req.GetSql())
		}
	}
	for i := len(pages) - 1; i >= 0; i-- {
		backward = append(backward, pages[i]...)
	}
	return forward, backward
}

// walkSteps pages sql with the statements of transactions, as the send mode
// of cl sends them, from the start to the end, and returns the values of the
// column col of the rows. It checks that the count of each page is the
// number of its rows.
func walkSteps(t *testing.T, cl *client, sql string, size uint32, col int) []int64 {
	t.Helper()
	var out []int64
	tok := ""
	for page := 0; ; page++ {
		r := cl.batch(t, pageStep(sql, size, tok))[0]
		if r.GetCount() != uint64(len(r.GetRows().GetRows())) {
			t.Errorf("%s: the page %d has the count %d and %d rows", sql, page, r.GetCount(), len(r.GetRows().GetRows()))
		}
		out = append(out, rowInt64s(r.GetRows().GetRows(), col)...)
		if tok = r.GetNextPageToken(); tok == "" {
			return out
		}
		if page > 100 {
			t.Fatalf("%s: the walk does not end", sql)
		}
	}
}

// eventsOrder returns the n of the rows rows, appended in their order, in
// the order of the keys that key gives, and then of their appends, the
// order of their sequence numbers. desc reverses the order.
func eventsOrder(rows []evRow, key func(evRow) string, desc bool) []int64 {
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	slices.SortStableFunc(idx, func(a, b int) int { return strings.Compare(key(rows[a]), key(rows[b])) })
	if desc {
		slices.Reverse(idx)
	}
	out := make([]int64, len(idx))
	for i, j := range idx {
		out[i] = rows[j].n
	}
	return out
}

// bySec is the key of the order of the TIME INDEX of ev.
func bySec(e evRow) string { return fmt.Sprintf("%012d", e.sec) }

// The rows of the tests of the order: rows with the same time, appended by
// two transactions.
var (
	pagedFirst = []evRow{
		{sec: 30, n: 1, tag: "c"}, {sec: 10, n: 2, tag: "a"}, {sec: 20, n: 3, tag: "b"}, {sec: 10, n: 4, tag: "c"},
		{sec: 30, n: 5, tag: "a"}, {sec: 10, n: 6, tag: "b"}, {sec: 20, n: 7, tag: "a"},
	}
	pagedSecond = []evRow{{sec: 40, n: 8, tag: "b"}, {sec: 10, n: 9, tag: "a"}, {sec: 20, n: 10, tag: "c"}, {sec: 30, n: 11, tag: "b"}}
)

// A paginated SELECT of an Append-Only table completes its ORDER BY with the
// sequence number of the rows, which no column shows: the rows with the same
// time come in the order of their appends. Pages walk forward and back to
// the same rows, with Query and with the statements of transactions, in the
// order of the TIME INDEX, in its reverse, in the order of another column,
// and with a WHERE that the pages evaluate.
func TestAPaginatedSelectOfAnAppendOnlyTableOrdersTheRowsOfOneTimeByTheirAppends(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createEvents))
			cl.batch(t, insertEvents(pagedFirst...))
			cl.batch(t, insertEvents(pagedSecond...))
			all := slices.Concat(pagedFirst, pagedSecond)
			var odd []evRow
			for _, e := range all {
				if e.n%2 == 1 {
					odd = append(odd, e)
				}
			}
			for _, tc := range []struct {
				sql  string
				want []int64
			}{
				{"SELECT n FROM ev ORDER BY at", eventsOrder(all, bySec, false)},
				{"SELECT n FROM ev ORDER BY at DESC", eventsOrder(all, bySec, true)},
				{"SELECT n, at FROM ev WHERE n % 2 = 1 ORDER BY at", eventsOrder(odd, bySec, false)},
				{"SELECT n FROM ev ORDER BY tag", eventsOrder(all, func(e evRow) string { return e.tag }, false)},
				{"SELECT n FROM ev ORDER BY tag DESC", eventsOrder(all, func(e evRow) string { return e.tag }, true)},
				{"SELECT n FROM ev WHERE at > TIMESTAMP '1970-01-01T00:00:10Z' ORDER BY at DESC", eventsOrder(slices.DeleteFunc(slices.Clone(all), func(e evRow) bool { return e.sec <= 10 }), bySec, true)},
			} {
				for _, size := range []uint32{1, 2, 4} {
					fwd, bwd := walkQuery(t, cl, &osmiav1.QueryRequest{Sql: tc.sql, PageSize: size}, 0)
					if !slices.Equal(fwd, tc.want) || !slices.Equal(bwd, tc.want) {
						t.Errorf("%s with pages of %d: forward %v, backward %v, want %v", tc.sql, size, fwd, bwd, tc.want)
					}
				}
				if got := walkSteps(t, cl, tc.sql, 3, 0); !slices.Equal(got, tc.want) {
					t.Errorf("%s in transactions: %v, want %v", tc.sql, got, tc.want)
				}
			}
		},
	})
}

// Each page of a Query reads the latest snapshot: a row that another
// transaction appends between two pages comes in a later page when it is
// after the boundary in the order of the statement, also at the time of the
// boundary, where its sequence number puts it after the rows of the page,
// and in no page when it is before the boundary. No row comes twice.
func TestAPaginatedQueryOfAnAppendOnlyTableSeesTheAppendsAfterItsBoundary(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createEvents))
			cl.batch(t, insertEvents(pagedFirst...))
			const sql = "SELECT n FROM ev ORDER BY at"
			out, p1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 4})
			if out.code != 0 || !slices.Equal(rowInt64s(p1.GetRows(), 0), []int64{2, 4, 6, 3}) {
				t.Fatalf("the first page = %v, %v, want [2 4 6 3]", out, rowInt64s(p1.GetRows(), 0))
			}
			cl.batch(t, insertEvents(evRow{sec: 5, n: 20, tag: "a"}, evRow{sec: 20, n: 21, tag: "a"}, evRow{sec: 25, n: 22, tag: "a"}))
			var rest []int64
			for tok := p1.GetNextPageToken(); tok != ""; {
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 4, PageToken: tok})
				if out.code != 0 {
					t.Fatalf("a later page = %+v", out)
				}
				rest = append(rest, rowInt64s(res.GetRows(), 0)...)
				tok = res.GetNextPageToken()
			}
			if want := []int64{7, 21, 22, 1, 5}; !slices.Equal(rest, want) {
				t.Errorf("the pages after the appends = %v, want %v", rest, want)
			}
		},
	})
}

// The pages of an interactive transaction read its snapshot: an append of
// another transaction between two pages is in no page, and fails the commit
// of the transaction, which read its range. The rows that the transaction
// appended come in the pages after the rows of the snapshot with the same
// time, in the order of their appends, forward and back.
func TestThePagesOfATransactionReadItsSnapshotAndItsOwnAppends(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createEvents))
		cl.batch(t, insertEvents(pagedFirst...))
		const sql = "SELECT n FROM ev ORDER BY at"

		tx := cl.begin(t, &osmiav1.BeginTx{})
		p1 := tx.run(t, pageStep(sql, 3, ""))
		cl.batch(t, insertEvents(evRow{sec: 25, n: 30, tag: "a"}))
		got := rowInt64s(p1.GetRows().GetRows(), 0)
		for tok := p1.GetNextPageToken(); tok != ""; {
			r := tx.run(t, pageStep(sql, 3, tok))
			got = append(got, rowInt64s(r.GetRows().GetRows(), 0)...)
			tok = r.GetNextPageToken()
		}
		if want := eventsOrder(pagedFirst, bySec, false); !slices.Equal(got, want) {
			t.Errorf("the pages of the transaction = %v, want its snapshot %v", got, want)
		}
		tx.run(t, insertEvents(evRow{sec: 20, n: 40, tag: "a"}, evRow{sec: 10, n: 41, tag: "a"}, evRow{sec: 20, n: 42, tag: "a"}))
		want := eventsOrder(append(slices.Clone(pagedFirst), evRow{sec: 20, n: 40}, evRow{sec: 10, n: 41}, evRow{sec: 20, n: 42}), bySec, false)
		for _, size := range []uint32{1, 2, 3} {
			var fwd []int64
			var last []int64
			prev := ""
			for tok, page := "", 0; page == 0 || tok != ""; page++ {
				r := tx.run(t, pageStep(sql, size, tok))
				last = rowInt64s(r.GetRows().GetRows(), 0)
				fwd = append(fwd, last...)
				tok, prev = r.GetNextPageToken(), r.GetPrevPageToken()
			}
			pages := [][]int64{last}
			for tok := prev; tok != ""; {
				r := tx.run(t, pageStep(sql, size, tok))
				pages = append(pages, rowInt64s(r.GetRows().GetRows(), 0))
				tok = r.GetPrevPageToken()
			}
			var bwd []int64
			for i := len(pages) - 1; i >= 0; i-- {
				bwd = append(bwd, pages[i]...)
			}
			if !slices.Equal(fwd, want) || !slices.Equal(bwd, want) {
				t.Errorf("pages of %d with the appends of the transaction: forward %v, backward %v, want %v", size, fwd, bwd, want)
			}
		}
		wantError(t, "the commit after the append in the range of the pages", tx.commit(t), connect.CodeAborted, "TX_CONFLICT", readMetadata("public.ev", "TIME INDEX", "", "", "ev"))
	}))
}

// A page of an interactive transaction in the order of the TIME INDEX reads
// the range of the times from its boundary up to the row after the page: a
// later append of another transaction outside that range does not conflict
// with it, and one inside it does, with the read of EXPLAIN in the metadata.
// A page in another order reads every row.
func TestAPageOfAnAppendOnlyTableConflictsOnlyWithAppendsInItsRange(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createEvents), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		var rows []evRow
		for i := int64(1); i <= 10; i++ {
			rows = append(rows, evRow{sec: 10 * i, n: i, tag: "a"})
		}
		cl.batch(t, insertEvents(rows...))
		read := readMetadata("public.ev", "TIME INDEX", "", "", "ev")
		for i, tc := range []struct {
			name, sql string
			sec       int64
			want      map[string]string
		}{
			{"an append after the page", "SELECT n FROM ev ORDER BY at", 90, nil},
			{"an append at the row after the page", "SELECT n FROM ev ORDER BY at", 30, read},
			{"an append in the page", "SELECT n FROM ev ORDER BY at", 15, read},
			{"an append before the page in reverse", "SELECT n FROM ev ORDER BY at DESC", 15, nil},
			{"an append in the page in reverse", "SELECT n FROM ev ORDER BY at DESC", 95, read},
			{"an append outside the page of another order", "SELECT n FROM ev ORDER BY tag", 95, read},
		} {
			tx := cl.begin(t, &osmiav1.BeginTx{})
			p := tx.run(t, pageStep(tc.sql, 2, ""))
			if len(p.GetRows().GetRows()) != 2 || p.GetNextPageToken() == "" {
				t.Fatalf("%s: the page has %d rows and the next_page_token %q", tc.name, len(p.GetRows().GetRows()), p.GetNextPageToken())
			}
			tx.run(t, sqlStep("INSERT INTO log (id) VALUES (?)", int64Value(int64(i+1))))
			cl.batch(t, insertEvents(evRow{sec: tc.sec, n: 100 + int64(i), tag: "z"}))
			got := tx.commit(t)
			if tc.want == nil {
				if got.code != 0 {
					t.Errorf("%s: the commit = %+v, want it to commit", tc.name, got)
				}
				continue
			}
			wantError(t, tc.name, got, connect.CodeAborted, "TX_CONFLICT", tc.want)
		}
	}))
}

// ORDER BY of the TIME INDEX with LIMIT gives the first rows in the order of
// the times, and the last rows with DESC.
func TestALimitInTheOrderOfTheTimeIndexGivesTheFirstOrTheLastRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createEvents))
			var rows []evRow
			for i := int64(1); i <= 20; i++ {
				rows = append(rows, evRow{sec: (i * 7919) % 20 * daySeconds / 3, n: i, tag: "a"})
			}
			cl.batch(t, insertEvents(rows[:10]...))
			cl.batch(t, insertEvents(rows[10:]...))
			all := eventsOrder(rows, bySec, false)
			desc := eventsOrder(rows, bySec, true)
			for _, tc := range []struct {
				sql  string
				want []int64
			}{
				{"SELECT n FROM ev ORDER BY at DESC LIMIT 3", desc[:3]},
				{"SELECT n FROM ev ORDER BY at LIMIT 3", all[:3]},
				{"SELECT n FROM ev WHERE n % 2 = 0 ORDER BY at DESC LIMIT 2", eventsOrder(slices.DeleteFunc(slices.Clone(rows), func(e evRow) bool { return e.n%2 != 0 }), bySec, true)[:2]},
				{"SELECT n FROM ev WHERE tag = 'a' ORDER BY at DESC LIMIT 25", desc},
			} {
				r := cl.batch(t, sqlStep(tc.sql))[0]
				if got := rowInt64s(r.GetRows().GetRows(), 0); !slices.Equal(got, tc.want) {
					t.Errorf("%s = %v, want %v", tc.sql, got, tc.want)
				}
				out, res := cl.query(t, &osmiav1.QueryRequest{Sql: tc.sql})
				if got := rowInt64s(res.GetRows(), 0); out.code != 0 || !slices.Equal(got, tc.want) {
					t.Errorf("Query of %s = %v, %v, want %v", tc.sql, out, got, tc.want)
				}
			}
		},
	})
}

// A page in the order of the TIME INDEX stops its scan before it reads 64
// MiB of the columns that the statement reads, after its first row, and
// returns the rows that it found, maybe none, with a next_page_token from
// which the walk goes on. A column that the statement does not read counts
// nothing.
func TestAPageOfAnAppendOnlyTableStopsAt64MiBOfTheColumnsItReads(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    []entryPoint{entryGRPC},
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("pages the rows of an Append-Only table with 70 MiB of values"),
		large:          true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE APPEND ONLY TABLE big (at TIMESTAMP, n INT64, pad STRING, TIME INDEX (at))"))
			pad := strings.Repeat("p", 1_000_000)
			const rows = 70
			for at := int64(1); at <= rows; at += 7 {
				var steps []*osmiav1.SqlStep
				for n := at; n < at+7; n++ {
					steps = append(steps, sqlStep("INSERT INTO big (at, n, pad) VALUES (TIMESTAMP '1970-01-01T00:00:00Z' + INTERVAL '1 second' * ?, ?, ?)", int64Value(n), int64Value(n), stringValue(pad)))
				}
				cl.batch(t, steps...)
			}
			var want []int64
			for n := int64(1); n <= rows; n++ {
				want = append(want, n)
			}
			out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT n FROM big ORDER BY at", PageSize: 100})
			if got := rowInt64s(res.GetRows(), 0); out.code != 0 || !slices.Equal(got, want) || res.GetNextPageToken() != "" {
				t.Errorf("the page that reads no pad = %v, %d rows, next %q, want the %d rows and no next_page_token", out, len(got), res.GetNextPageToken(), rows)
			}
			const reads = "SELECT n FROM big WHERE pad <> '' ORDER BY at"
			out, res = queryPage(t, cl, &osmiav1.QueryRequest{Sql: reads, PageSize: 100})
			first := rowInt64s(res.GetRows(), 0)
			if out.code != 0 || len(first) == 0 || len(first) >= rows || res.GetNextPageToken() == "" {
				t.Fatalf("the first page that reads the pad = %v, %d rows, next %q, want fewer than %d rows and a next_page_token", out, len(first), res.GetNextPageToken(), rows)
			}
			fwd, bwd := walkQuery(t, cl, &osmiav1.QueryRequest{Sql: reads, PageSize: 100}, 0)
			if !slices.Equal(fwd, want) || !slices.Equal(bwd, want) {
				t.Errorf("the walk across the limit of a page: forward %d rows, backward %d rows, want %d", len(fwd), len(bwd), rows)
			}
			if got := walkSteps(t, cl, reads, 100, 0); !slices.Equal(got, want) {
				t.Errorf("the walk across the limit of a page in transactions: %d rows, want %d", len(got), rows)
			}
			const last = "SELECT n FROM big WHERE pad <> '' AND n = 70 ORDER BY at"
			out, res = queryPage(t, cl, &osmiav1.QueryRequest{Sql: last, PageSize: 10})
			if out.code != 0 || len(res.GetRows()) != 0 || res.GetNextPageToken() == "" {
				t.Fatalf("the first page of the last row = %v, %d rows, next %q, want no row and a next_page_token", out, len(res.GetRows()), res.GetNextPageToken())
			}
			if fwd, _ := walkQuery(t, cl, &osmiav1.QueryRequest{Sql: last, PageSize: 10}, 0); !slices.Equal(fwd, []int64{70}) {
				t.Errorf("the walk to the last row = %v, want [70]", fwd)
			}
		},
	})
}

// A paginated SELECT of an Append-Only table with a tenant column that reads
// every tenant fails with INVALID_REQUEST. A page_token that is not valid,
// or that another statement gave, fails with INVALID_VALUE.
func TestAPaginatedSelectOfAnAppendOnlyTableRefusesWhatItCannotPage(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createOrderFacts), sqlStep(createEvents))
			cl.batch(t, insertEvents(pagedFirst...))
			cl.batchIn(t, "t1", sqlStep("INSERT INTO order_facts (occurred_at, order_id, amount) VALUES (?, 1, 10), (?, 2, 20)", epochAt(1), epochAt(2)))
			out, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT order_id FROM order_facts ORDER BY occurred_at", PageSize: 1})
			if out.reason != "INVALID_REQUEST" {
				t.Errorf("a paginated Query of every tenant = %+v, want INVALID_REQUEST", out)
			}
			out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT order_id FROM order_facts ORDER BY occurred_at", Tenant: "t1", PageSize: 1})
			if got := rowInt64s(res.GetRows(), 0); out.code != 0 || !slices.Equal(got, []int64{1}) || res.GetNextPageToken() == "" {
				t.Errorf("a paginated Query of one tenant = %v, %v, want [1] and a next_page_token", out, got)
			}
			_, p1 := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT n FROM ev ORDER BY at", PageSize: 2})
			for name, req := range map[string]*osmiav1.QueryRequest{
				"a token that is not valid":         {Sql: "SELECT n FROM ev ORDER BY at", PageSize: 2, PageToken: "not a token"},
				"a token of another statement":      {Sql: "SELECT n FROM ev ORDER BY at DESC", PageSize: 2, PageToken: p1.GetNextPageToken()},
				"a token of the order of the table": {Sql: "SELECT order_id FROM order_facts ORDER BY occurred_at", Tenant: "t1", PageSize: 2, PageToken: p1.GetNextPageToken()},
			} {
				if out, _ := queryPage(t, cl, req); out.reason != "INVALID_VALUE" {
					t.Errorf("%s = %+v, want INVALID_VALUE", name, out)
				}
			}
		},
	})
}

// A grouped query that reads an Append-Only table alone gives the same rows
// as the same query over a WITH query of the table, which groups the rows
// in the general way: with keys of date_trunc, time_bucket, date_part, and
// a column, the aggregates count, sum, avg, min, max, and percentile, and a
// WHERE of comparisons, IN, BETWEEN, IS NULL, and their negations.
func TestAGroupedQueryOfAnAppendOnlyTableGivesTheRowsOfTheGeneralWay(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createEvents))
			var rows []evRow
			for i := int64(1); i <= 300; i++ {
				rows = append(rows, evRow{sec: (i * 7919) % 50_000, n: i % 37, tag: []string{"a", "b", "c"}[i%3], v: i % 11, hasV: i%5 != 0})
			}
			for at := 0; at < len(rows); at += 100 {
				cl.batch(t, insertEvents(rows[at:at+100]...))
			}
			for _, q := range []string{
				"SELECT date_trunc('hour', at) AS h, count(*) AS c, sum(n) AS s, avg(n) AS a, min(v) AS lo, max(v) AS hi, percentile(n, 0.5) AS p FROM %s WHERE n > 3 GROUP BY date_trunc('hour', at) ORDER BY h",
				"SELECT time_bucket(INTERVAL '15 minutes', at) AS b, count(v) AS c, sum(v) AS s FROM %s WHERE v IS NOT NULL AND tag IN ('a', 'b') GROUP BY time_bucket(INTERVAL '15 minutes', at) ORDER BY b",
				"SELECT date_part('hour', at) AS h, tag, count(DISTINCT n) AS c, max(at) AS last FROM %s WHERE n BETWEEN 5 AND 30 OR v IS NULL GROUP BY date_part('hour', at), tag ORDER BY h, tag",
				"SELECT tag, count(*) AS c, min(at) AS first FROM %s WHERE NOT (n < 10) AND tag NOT IN ('c') AND v NOT BETWEEN 3 AND 4 GROUP BY tag ORDER BY tag",
				"SELECT count(*) AS c, sum(n) AS s FROM %s WHERE at >= TIMESTAMP '1970-01-01T03:00:00Z' AND at < TIMESTAMP '1970-01-01T09:00:00Z'",
				"SELECT count(*) AS c FROM %s WHERE n > 1000",
			} {
				direct := fmt.Sprintf(q, "ev")
				general := "WITH x AS (SELECT * FROM ev) " + fmt.Sprintf(q, "x")
				d := cl.batch(t, sqlStep(direct))[0]
				g := cl.batch(t, sqlStep(general))[0]
				if len(d.GetRows().GetRows()) == 0 {
					t.Errorf("%s gives no row", direct)
				}
				checkResult(t, direct, d, g.GetRows().GetColumns(), g.GetRows().GetRows(), true)
				out, res := cl.query(t, &osmiav1.QueryRequest{Sql: direct})
				if out.code != 0 {
					t.Fatalf("Query of %s = %+v", direct, out)
				}
				checkRowSet(t, "Query of "+direct, res.GetColumns(), res.GetRows(), g.GetRows().GetColumns(), g.GetRows().GetRows(), true)
			}
		},
	})
}
