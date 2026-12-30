package conformance

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file read the events of a Stream with page_size. They
// select the columns of the events that do not differ from run to run, as
// the tests of the Streams do.

// pageWalk is the rows of a walk of the pages of a paginated SELECT: the
// values of its first column, forward from the first page to the last, and
// backward from the last page to the first.
type pageWalk struct {
	forward, backward []string
}

// walkQuery walks the pages of the paginated SELECT sql with Query and the
// tenant ID tenant, with page_size size, forward with next_page_token and
// back with prev_page_token from the last page. It fails the test on an
// error.
func walkQuery(t *testing.T, cl *client, tenant, sql string, size uint32, params ...*osmiav1.Value) pageWalk {
	t.Helper()
	page := func(tok string) *osmiav1.QueryResponse {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(params...), Tenant: tenantKey(tenant), PageSize: size, PageToken: tok})
		if out.code != 0 {
			t.Fatalf("Query of %s with the tenant %q and the page_token %q = %v", sql, tenant, tok, out)
		}
		return res
	}
	return walk(t, sql, func(tok string) ([]*osmiav1.Row, string, string) {
		res := page(tok)
		return res.GetRows(), res.GetNextPageToken(), res.GetPrevPageToken()
	})
}

// walkTx walks the pages of sql as walkQuery does, in a transaction with the
// tenant ID tenant for each page, in the send mode of c.
func walkTx(t *testing.T, cl *client, tenant, sql string, size uint32, params ...*osmiav1.Value) pageWalk {
	t.Helper()
	return walk(t, sql, func(tok string) ([]*osmiav1.Row, string, string) {
		r := cl.batchIn(t, tenant, pageStep(sql, size, tok, params...))[0]
		if r.GetMatchedCount() != uint64(len(r.GetRows().GetRows())) {
			t.Errorf("the page of %s has matched_count %d and %d rows", sql, r.GetMatchedCount(), len(r.GetRows().GetRows()))
		}
		return r.GetRows().GetRows(), r.GetNextPageToken(), r.GetPrevPageToken()
	})
}

// walk walks the pages of sql that page returns for each page token.
func walk(t *testing.T, sql string, page func(tok string) (rows []*osmiav1.Row, next, prev string)) pageWalk {
	t.Helper()
	var w pageWalk
	var last []string
	var prev string
	for i, tok := 0, ""; ; i++ {
		rows, next, p := page(tok)
		if i == 0 && p != "" {
			t.Errorf("the first page of %s has a prev_page_token", sql)
		}
		last = rowStrings(rows, 0)
		w.forward = append(w.forward, last...)
		prev = p
		if next == "" {
			break
		}
		tok = next
	}
	pages := [][]string{last}
	for tok := prev; tok != ""; {
		rows, next, p := page(tok)
		if next == "" {
			t.Errorf("a page of %s back from the last has no next_page_token", sql)
		}
		pages = append(pages, rowStrings(rows, 0))
		tok = p
	}
	for i := len(pages) - 1; i >= 0; i-- {
		w.backward = append(w.backward, pages[i]...)
	}
	return w
}

// check fails the test when the walk did not give the rows want both ways.
func (w pageWalk) check(t *testing.T, what string, want []string) {
	t.Helper()
	if !slices.Equal(w.forward, want) || !slices.Equal(w.backward, want) {
		t.Errorf("the pages of %s = %v forward and %v backward, want %v", what, w.forward, w.backward, want)
	}
}

// A paginated SELECT reads the events of the tenant of its request from a
// Stream with TENANT KEY, or the events of a Stream without it when the
// request has no tenant. The pages give the events in the order of ORDER BY
// with _seq after it, in the direction of its last item, forward and
// backward. ORDER BY _seq reads the events in the order of their keys, and
// another ORDER BY reads them all for each page: the pages are the same.
// ORDER BY SWITCH pages in the order of the branch that it takes. A
// paginated CROSS TENANT query fails with INVALID_REQUEST. A page_token
// that is not one, or that another query, other parameters, or another
// tenant gave, fails with INVALID_VALUE.
func TestStreamPaginationReadsTheEventsOfOneTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			var none []*osmiav1.SqlStep
			for i, typ := range []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7"} {
				key := "odd"
				if i%2 == 1 {
					key = "even"
				}
				none = append(none, sqlStep("EMIT INTO ev (type, payload) VALUES ('"+typ+"', X'') ORDERING KEY '"+key+"'"))
			}
			cl.emitIn(t, "", none...)
			cl.emitIn(t, "acme",
				sqlStep("EMIT INTO tev (type, payload) VALUES ('a1', X'')"), sqlStep("EMIT INTO tev (type, payload) VALUES ('a2', X'')"), sqlStep("EMIT INTO tev (type, payload) VALUES ('a3', X'')"),
				sqlStep("EMIT INTO tev (type, payload) VALUES ('a4', X'')"), sqlStep("EMIT INTO tev (type, payload) VALUES ('a5', X'')"))
			cl.emitIn(t, "beta", sqlStep("EMIT INTO tev (type, payload) VALUES ('b1', X'')"), sqlStep("EMIT INTO tev (type, payload) VALUES ('b2', X'')"))
			acme := []string{"a1", "a2", "a3", "a4", "a5"}
			noTenant := []string{"n1", "n2", "n3", "n4", "n5", "n6", "n7"}
			reversed := slices.Clone(noTenant)
			slices.Reverse(reversed)
			byKey := []string{"n2", "n4", "n6", "n1", "n3", "n5", "n7"}

			for _, q := range []struct {
				tenant, sql string
				params      []*osmiav1.Value
				want        []string
			}{
				{"acme", "SELECT type FROM tev ORDER BY _seq", nil, acme},
				{"acme", "SELECT type FROM tev WHERE _seq > 0 AND _emitted_at <= NOW() ORDER BY _seq DESC", nil, []string{"a5", "a4", "a3", "a2", "a1"}},
				{"acme", "SELECT type FROM tev WHERE type <> 'a3' ORDER BY ws", nil, []string{"a1", "a2", "a4", "a5"}},
				{"", "SELECT type FROM ev ORDER BY _seq", nil, noTenant},
				{"acme", "SELECT type FROM tev WHERE ws = $p1 ORDER BY _seq", []*osmiav1.Value{stringValue("beta")}, nil},
				{"beta", "SELECT type FROM tev WHERE _emitted_at <= NOW() ORDER BY _seq", nil, []string{"b1", "b2"}},
				{"", "SELECT type FROM ev ORDER BY _seq DESC", nil, reversed},
				{"", "SELECT type FROM ev ORDER BY lower(type) DESC, _seq", nil, reversed},
				{"", "SELECT type FROM ev ORDER BY _ordering_key", nil, byKey},
				{"", "SELECT type FROM ev ORDER BY _ordering_key DESC", nil, []string{"n7", "n5", "n3", "n1", "n6", "n4", "n2"}},
				{"acme", "SELECT type FROM tev ORDER BY SWITCH $p1 WHEN 'up' THEN _seq WHEN 'down' THEN _seq DESC END", []*osmiav1.Value{stringValue("down")}, []string{"a5", "a4", "a3", "a2", "a1"}},
				{"", "SELECT type FROM ev ORDER BY SWITCH $p1 WHEN 'seq' THEN _seq WHEN 'key' THEN _ordering_key END", []*osmiav1.Value{stringValue("key")}, byKey},
			} {
				walkQuery(t, cl, q.tenant, q.sql, 2, q.params...).check(t, "Query of "+q.sql, q.want)
			}
			for _, q := range []struct {
				tenant, sql string
				want        []string
			}{
				{"", "SELECT type FROM ev ORDER BY _seq", noTenant},
				{"", "SELECT type FROM ev ORDER BY _seq DESC", reversed},
				{"", "SELECT type FROM ev WHERE _seq >= 0 ORDER BY _ordering_key", byKey},
				{"acme", "SELECT type FROM tev WHERE _emitted_at <= NOW() ORDER BY _seq", acme},
				{"acme", "SELECT type FROM tev ORDER BY type DESC", []string{"a5", "a4", "a3", "a2", "a1"}},
			} {
				walkTx(t, cl, q.tenant, q.sql, 3).check(t, "a transaction of "+q.sql, q.want)
			}

			for _, sql := range []string{
				"CROSS TENANT SELECT type FROM tev ORDER BY _seq",
				"EXPLAIN CROSS TENANT SELECT type FROM tev ORDER BY _seq",
			} {
				out, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 2})
				if out.reason != "INVALID_REQUEST" {
					t.Errorf("Query of %s with page_size = %v, want INVALID_REQUEST", sql, out)
				}
			}
			explain := "EXPLAIN SELECT type FROM ev ORDER BY _seq"
			out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: explain, PageSize: 1})
			if out.code != 0 || !slices.EqualFunc(res.GetRows(), []*osmiav1.Row{paged(streamRead("ev", "ev"), true)}, rowsEqual) || res.GetNextPageToken() != "" || res.GetPrevPageToken() != "" {
				t.Errorf("Query of %s with page_size = %v, want its read and no page_token", explain, out)
			}

			sql := "SELECT type FROM tev WHERE type <> $p1 ORDER BY _seq"
			_, first := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(stringValue("x")), Tenant: tenantKey("acme"), PageSize: 2})
			for _, bad := range []struct {
				what string
				req  *osmiav1.QueryRequest
			}{
				{"a page_token that is not one", &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(stringValue("x")), Tenant: tenantKey("acme"), PageSize: 2, PageToken: "not-a-token"}},
				{"the page_token of other parameters", &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(stringValue("y")), Tenant: tenantKey("acme"), PageSize: 2, PageToken: first.GetNextPageToken()}},
				{"the page_token of another query", &osmiav1.QueryRequest{Sql: "SELECT type FROM tev WHERE type <> $p1 ORDER BY _seq DESC", Params: paramsOf(stringValue("x")), Tenant: tenantKey("acme"), PageSize: 2, PageToken: first.GetNextPageToken()}},
				{"the page_token of another tenant", &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(stringValue("x")), Tenant: tenantKey("beta"), PageSize: 2, PageToken: first.GetNextPageToken()}},
			} {
				if out, _ := queryPage(t, cl, bad.req); out.reason != "INVALID_VALUE" {
					t.Errorf("Query with %s = %v, want INVALID_VALUE", bad.what, out)
				}
			}
		},
	})
}

// rowsEqual reports whether the rows a and b are equal.
func rowsEqual(a, b *osmiav1.Row) bool { return rowString(a) == rowString(b) }

// rowString returns the text of the row r.
func rowString(r *osmiav1.Row) string {
	var b strings.Builder
	for _, v := range r.GetValues() {
		b.WriteString(v.String())
		b.WriteByte(0)
	}
	return b.String()
}

// A page of events in the order of _seq ends when the bytes of the columns
// and the headers of the events that it read reach 64 MiB: before the event
// that would take them past 64 MiB. The page then has the events that it
// found up to there, also none, and a page_token that goes on after the
// last event that it read. Each event here has a little less than 1 MiB of
// columns and headers, so a page reads 64 events.
func TestStreamPaginationEndsAPageAt64MiBOfEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM big (type Nullable(STRING), payload Nullable(BYTES))"))
			const headerBytes = 16 << 10
			hdrExpr := "(" + sqlRepeatQuery('v', headerBytes-1) + ")"
			payExpr := "CAST((" + sqlRepeatQuery('p', 1<<20-headerBytes-64) + ") AS BYTES)"
			for i := 1; i <= 66; i += 11 {
				var steps []*osmiav1.SqlStep
				for j := i; j < i+11 && j <= 66; j++ {
					typ := "skip"
					if j == 64 || j == 65 {
						typ = "k" + strings.Repeat("x", j-63)
					}
					steps = append(steps, sqlStep("EMIT INTO big (type, payload) VALUES ('"+typ+"', "+payExpr+") HEADERS MAP['h' => "+hdrExpr+"]"))
				}
				cl.emitIn(t, "", steps...)
			}
			for _, q := range []struct {
				what string
				page func(sql, tok string) ([]string, string, string)
				sql  string
			}{
				{"a transaction", func(sql, tok string) ([]string, string, string) {
					r := cl.batchIn(t, "", pageStep(sql, 10, tok))[0]
					return rowStrings(r.GetRows().GetRows(), 0), r.GetNextPageToken(), r.GetPrevPageToken()
				}, "SELECT type FROM big WHERE type <> 'skip' ORDER BY _seq"},
				{"Query", func(sql, tok string) ([]string, string, string) {
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("Query of %s = %v", sql, out)
					}
					return rowStrings(res.GetRows(), 0), res.GetNextPageToken(), res.GetPrevPageToken()
				}, "SELECT type FROM big WHERE type <> 'skip' ORDER BY _seq"},
			} {
				rows, next, _ := q.page(q.sql, "")
				if !slices.Equal(rows, []string{"kx"}) || next == "" {
					t.Fatalf("the first page of %s = %v with the next_page_token %q, want [kx] and a token", q.what, rows, next)
				}
				rows, last, prev := q.page(q.sql, next)
				if !slices.Equal(rows, []string{"kxx"}) || last != "" || prev == "" {
					t.Errorf("the second page of %s = %v with the tokens %q and %q, want [kxx], no next_page_token, and a prev_page_token", q.what, rows, last, prev)
				}
				rows, _, first := q.page(q.sql, prev)
				if !slices.Equal(rows, []string{"kx"}) || first != "" {
					t.Errorf("the page of %s back from the second = %v with the prev_page_token %q, want [kx] and no token", q.what, rows, first)
				}
				rows, next, _ = q.page(strings.Replace(q.sql, "type <> 'skip'", "type = 'kxx'", 1), "")
				if len(rows) != 0 || next == "" {
					t.Errorf("the first page of %s for the 65th event = %v with the next_page_token %q, want no row and a token", q.what, rows, next)
				}
			}
		},
	})
}

// A page_token goes on after its boundary event also when that event is
// gone: DROP_OLDEST removed it to make room for new events.
func TestStreamPaginationGoesOnAfterItsBoundaryEventIsGone(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			payload := bytesValue(make([]byte, 400<<10)...)
			for i, order := range []string{"_seq", "_emitted_at"} {
				ring := "ring" + strconv.Itoa(i)
				cl.execDDL(t, sqlStep("CREATE STREAM "+ring+" "+globalEvents+" SET max_bytes = 1MiB, on_full = 'DROP_OLDEST'"))
				emit := func(typ string) {
					cl.emitIn(t, "", sqlStep("EMIT INTO "+ring+" (type, payload) VALUES ('"+typ+"', $p1)", payload))
				}
				emit("e1")
				emit("e2")
				sql := "SELECT type FROM " + ring + " ORDER BY " + order
				// A page_token of ORDER BY _emitted_at holds a time of the
				// commit, which differs from run to run, so the pages are not
				// recorded.
				page := func(tok string) *osmiav1.StepResult {
					return cl.sendNotRecorded(t, inTenant("", pageStep(sql, 1, tok))).GetResults()[0]
				}
				r := page("")
				if got := rowStrings(r.GetRows().GetRows(), 0); !slices.Equal(got, []string{"e1"}) || r.GetNextPageToken() == "" {
					t.Fatalf("the first page of %s = %v, want [e1] and a next_page_token", sql, got)
				}
				emit("e3")
				var rest []string
				for tok := r.GetNextPageToken(); tok != ""; {
					r := page(tok)
					rest = append(rest, rowStrings(r.GetRows().GetRows(), 0)...)
					tok = r.GetNextPageToken()
				}
				if !slices.Equal(rest, []string{"e2", "e3"}) {
					t.Errorf("the pages of %s after e1 is gone = %v, want [e2 e3]", sql, rest)
				}
			}
		},
	})
}

// A paginated SELECT in a transaction reads the keys of its page and of the
// next event alone. An EMIT after that range commits apart from it, and a
// TRUNCATE STREAM in it conflicts, as EXPLAIN names the read. The read of
// the last page goes to the end of the events, so an EMIT conflicts with it.
func TestStreamPaginationConflictsOnlyInItsPage(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		for range 5 {
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'')"))
		}
		sql := "SELECT type FROM ev ORDER BY _seq"
		conflict := map[string]string{"objectType": "STREAM", "objectName": "public.ev", "keyType": "EVENT_SEQ", "rangeColumns": "", "path": "ev"}
		for i, tc := range []struct {
			name  string
			pages int
			write string
			// want is the metadata of the conflict, or nil for a commit.
			want map[string]string
		}{
			{"an EMIT after the first page", 1, "EMIT INTO ev (type, payload) VALUES ('e', X'')", nil},
			{"a TRUNCATE STREAM", 1, "TRUNCATE STREAM ev", conflict},
			{"an EMIT after the last page", 3, "EMIT INTO ev (type, payload) VALUES ('e', X'')", conflict},
		} {
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'')"), sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'')"))
			a := cl.begin(t, &osmiav1.BeginTx{})
			tok := ""
			for range tc.pages {
				r := a.run(t, pageStep(sql, 2, tok))
				tok = r.GetNextPageToken()
			}
			if tc.pages > 1 {
				for tok != "" {
					tok = a.run(t, pageStep(sql, 2, tok)).GetNextPageToken()
				}
			}
			a.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
			cl.emitIn(t, "", sqlStep(tc.write))
			got := a.commit(t)
			if tc.want == nil {
				if got.code != 0 {
					t.Errorf("the commit after %s = %v, want committed", tc.name, got)
				}
				continue
			}
			wantError(t, "the commit after "+tc.name, got, connect.CodeAborted, "TX_CONFLICT", tc.want)
		}
	}))
}

// osmia sql --page-size reads the pages of a SELECT of the events of one
// tenant until the last page.
func TestStreamPaginationWithTheSQLCommand(t *testing.T) {
	parallel(t)
	s := startServer(t)
	sqlCLI(t, s, "", "-c", createTKString+"; CREATE STREAM ev "+globalEvents+"; CREATE STREAM tev "+tenantEvents).wantExit(t, 0)
	sqlCLI(t, s, "", "-c", "EMIT INTO ev (type, payload) VALUES ('n1', X''); EMIT INTO ev (type, payload) VALUES ('n2', X''); EMIT INTO ev (type, payload) VALUES ('n3', X'')").wantExit(t, 0)
	sqlCLI(t, s, "", "--tenant", "tk_string:acme", "-c", "EMIT INTO tev (type, payload) VALUES ('a1', X'')").wantExit(t, 0)
	for _, args := range [][]string{
		{"-c", "SELECT type FROM ev ORDER BY _seq"},
		{"-c", "BEGIN; SELECT type FROM ev ORDER BY _seq; COMMIT;"},
	} {
		r := sqlCLI(t, s, "", append([]string{"--page-size", "2", "--format", "json"}, args...)...)
		r.wantExit(t, 0)
		var types []any
		for _, rec := range r.jsonRecords(t) {
			if v, ok := rec["type"]; ok {
				types = append(types, v)
			}
		}
		if want := []any{"n1", "n2", "n3"}; !slices.Equal(types, want) {
			t.Errorf("osmia sql %v gave %v, want %v", args, types, want)
		}
	}
	r := sqlCLI(t, s, "", "--page-size", "2", "-c", "CROSS TENANT SELECT type FROM tev ORDER BY _seq")
	r.wantExit(t, 1)
}

// A write transaction that reads a reverse stream page (ORDER BY _seq DESC
// with next_page_token, or ORDER BY _seq with prev_page_token) using a token
// from a newer snapshot conflicts with TX_CONFLICT when late async events
// exceeding the tenant's prior emit delay arrive below the upper _emitted_at
// bound and inside the page's range.
func TestStreamPaginationNewerTokenConflictsOnLateEvents(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		for _, tc := range []struct {
			name    string
			orderBy string
			ascPrev bool
		}{
			{"desc_next_page_token", " ORDER BY _seq DESC", false},
			{"asc_prev_page_token", " ORDER BY _seq", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := startIn(t, c.configuration)
				cl := newClient(t, s, c.entryPoint)
				cl.execDDL(t, sqlStep("CREATE STREAM ev (typ STRING)"), sqlStep("CREATE TABLE summary (id INT64, n INT64, PRIMARY KEY (id))"))
				cl.emitIn(t, "", sqlStep("EMIT INTO ev (typ) VALUES ('a')"), sqlStep("EMIT INTO ev (typ) VALUES ('b')"))
				controlled(t, cl, "PAUSE OUTBOX", true)
				cl.emitIn(t, "", sqlStep("EMIT ASYNC INTO ev (typ) VALUES ('late1')"), sqlStep("EMIT ASYNC INTO ev (typ) VALUES ('late2')"))
				// Wait for the server clock to tick past late1 and late2
				// so 'after' gets a strictly later _emitted_at.
				serverNow := func() time.Time {
					return cl.queryNotRecorded(t, "", "SELECT NOW()")[0].GetValues()[0].GetTimestampValue().AsTime()
				}
				emitDone := serverNow()
				eventually(t, "server clock to advance past late async emits", func() bool {
					return serverNow().After(emitDone)
				})
				after := cl.emitIn(t, "", sqlStep("EMIT INTO ev (typ) VALUES ('after') RETURNING _emitted_at"))
				hi := after[0].GetRows().GetRows()[0].GetValues()[0].GetTimestampValue().AsTime()
				sql := "SELECT _seq, typ FROM ev WHERE _emitted_at < TIMESTAMP '" + hi.UTC().Format(time.RFC3339Nano) + "'" + tc.orderBy
				count := func() int64 {
					return cl.queryNotRecorded(t, "", "SELECT count(*) FROM ev")[0].GetValues()[0].GetInt64Value()
				}
				pageRows := func(rows []*osmiav1.Row) []string {
					out := make([]string, len(rows))
					for i, r := range rows {
						out[i] = fmt.Sprintf("%d:%s", r.GetValues()[0].GetUint64Value(), r.GetValues()[1].GetStringValue())
					}
					return out
				}
				query := func(size uint32, tok string) ([]string, string, string) {
					res := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: size, PageToken: tok})
					return pageRows(res.GetRows()), res.GetNextPageToken(), res.GetPrevPageToken()
				}

				have := count()
				tx := cl.begin(t, &osmiav1.BeginTx{})
				controlled(t, cl, "RESUME OUTBOX", true)
				eventually(t, "both late async events to arrive", func() bool { return count() >= have+2 })

				// Another client reads the same query and passes a token newer than tx's snapshot.
				var tok string
				if tc.ascPrev {
					all, _, _ := query(100, "")
					if len(all) < 2 {
						t.Fatalf("expected at least 2 rows after delivery, got %v", all)
					}
					_, next, _ := query(uint32(len(all)-1), "")
					_, _, tok = query(10, next)
				} else {
					_, tok, _ = query(1, "")
				}
				if tok == "" {
					t.Fatal("expected non-empty page token from newer snapshot")
				}

				in := pageRows(tx.run(t, pageStep(sql, 10, tok)).GetRows().GetRows())
				tx.run(t, sqlStep("INSERT INTO summary (id, n) VALUES (1, $p1)", int64Value(int64(len(in)))))
				got := tx.commit(t)
				serial, _, _ := query(10, tok)
				if slices.Equal(in, serial) {
					t.Fatalf("test setup did not place late event inside page range: in_tx=%v serial=%v", in, serial)
				}
				wantError(t, "commit after reading newer reverse page token", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{
					"objectType":   "STREAM",
					"objectName":   "public.ev",
					"keyType":      "EVENT_SEQ",
					"rangeColumns": "_emitted_at",
					"path":         "ev",
				})
			})
		}
	}))
}
