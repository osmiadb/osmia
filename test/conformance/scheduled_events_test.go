package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file read the scheduled events of a Stream with
// scheduled_events(<stream>). An event ID, a receipt, and a time of a commit
// differ from run to run, so the tests select the other columns, and do not
// record the calls that return them. The tests that page stop the clock at
// clockStart, so an event that becomes visible at a fixed time after it
// keeps its _visible_at in each run, and the page tokens of ORDER BY
// _visible_at are the same in each run.

// scheduledColumns are the columns of scheduled_events() of a Stream of
// globalEvents.
var scheduledColumns = slices.Concat(streamColumns[:8], []*osmiav1.Column{{Name: "_receipt", Type: "STRING"}}, streamColumns[8:])

// visibleAtFar returns the clause VISIBLE AT of the second s of a fixed time
// less than 365 days after clockStart.
func visibleAtFar(s int) string {
	return " VISIBLE AT TIMESTAMP '2100-06-01T00:00:00Z' + " + strconv.Itoa(s) + "s"
}

// scheduledFacts are the columns of a scheduled event that the commit does
// not give, and the period from its commit to its _visible_at.
const scheduledFacts = "_seq, type, _ordering_key, _name, _headers, payload, _visible_at - _emitted_at AS delay"

// scheduledFactsOf are the columns of a query of scheduledFacts.
var scheduledFactsOf = []*osmiav1.Column{streamColumns[1], streamColumns[8], streamColumns[4], streamColumns[5], streamColumns[6], streamColumns[9], {Name: "delay", Type: "INTERVAL"}}

// scheduledFact returns a row of scheduledFacts. orderingKey and name are
// empty for NULL.
func scheduledFact(seq uint64, typ, orderingKey, name string, headers *osmiav1.Value, delay time.Duration, payload ...byte) *osmiav1.Row {
	opt := func(s string) *osmiav1.Value {
		if s == "" {
			return nullValue()
		}
		return stringValue(s)
	}
	return values(uint64Value(seq), stringValue(typ), opt(orderingKey), opt(name), headers, bytesValue(payload...), intervalValue(int64(delay/time.Second), 0))
}

// scheduled_events() gives the events that are committed and not visible
// yet, with the columns of the events and the receipt of each. The receipt
// is the receipt that the EMIT returned, and a CANCEL takes it. An event
// leaves scheduled_events() when it becomes visible, and is then in FROM
// <stream>. An event that is visible at its commit is never in it.
func TestScheduledEventsReadsTheEventsThatAreNotVisibleYet(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			advance := stopClock(t, c.configuration, cl, control)
			res := cl.sendNotRecorded(t, inTenant("",
				sqlStep("EMIT INTO ev (type, payload) VALUES ('later', X'01') ORDERING KEY 'k' HEADERS MAP['h' => 'v'] VISIBLE AFTER 2h NAMED 'n' RETURNING _receipt"),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('soon', X'02') VISIBLE AFTER 1h RETURNING _receipt"),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('plain', X'03')"),
			))
			emitted := []*osmiav1.Value{receiptOf(t, res.GetResults()[0]), receiptOf(t, res.GetResults()[1])}
			cl.emitIn(t, "acme", sqlStep("EMIT INTO tev (type, payload) VALUES ('acme', X'04') VISIBLE AFTER 1h"))

			none := "SELECT * FROM scheduled_events(ev) WHERE _seq = 0"
			cl.checkTx(t, "", none, scheduledColumns, nil, true)
			cl.checkQueryIn(t, "", none, scheduledColumns, nil, true)
			sql := "SELECT " + scheduledFacts + " FROM scheduled_events(ev) ORDER BY _visible_at"
			want := []*osmiav1.Row{
				scheduledFact(2, "soon", "", "", headers(), time.Hour, 2),
				scheduledFact(1, "later", "k", "n", headers("h", "v"), 2*time.Hour, 1),
			}
			cl.checkTx(t, "", sql, scheduledFactsOf, want, true)
			cl.checkQueryIn(t, "", sql, scheduledFactsOf, want, true)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT type FROM scheduled_events(tev) ORDER BY type", typeColumn, typeRows("acme"), true)

			read := cl.queryNotRecorded(t, "", "SELECT _receipt FROM scheduled_events(ev) ORDER BY _seq")
			if len(read) != 2 || read[0].GetValues()[0].GetStringValue() != emitted[0].GetStringValue() || read[1].GetValues()[0].GetStringValue() != emitted[1].GetStringValue() {
				t.Fatalf("scheduled_events() gives the receipts %v, want the receipts %v of the EMITs", read, emitted)
			}
			cl.emitIn(t, "", sqlStep("CANCEL ON ev RECEIPT $p1", read[0].GetValues()[0]))
			cl.checkTx(t, "", "SELECT type FROM scheduled_events(ev)", typeColumn, typeRows("soon"), true)

			// TODO(#2429): revert to time.Hour once wall-clock date is separated from stamp.
			advance(time.Hour + time.Millisecond)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY type", typeColumn, typeRows("plain", "soon"))
			checkVisible(t, c, cl, "CROSS TENANT SELECT type FROM tev ORDER BY type", typeColumn, typeRows("acme"))
			cl.checkQueryIn(t, "", "SELECT type FROM scheduled_events(ev)", typeColumn, nil, true)
			cl.checkTx(t, "", "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("soon", "plain"), true)
		},
	})
}

// A request with a tenant ID reads the scheduled events of its tenant of a
// Stream with TENANT KEY, and a request without one the scheduled events of
// a Stream without it. A CROSS TENANT query reads the scheduled events of
// every tenant, or of one tenant when WHERE has <tenant key> = <value>.
// Conditions on _seq and _emitted_at give the same rows as on any column. A
// paginated CROSS TENANT query fails with INVALID_REQUEST.
func TestScheduledEventsReadsTheTenantsOfItsRequest(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			stopClock(t, c.configuration, cl, control)
			cl.emitIn(t, "",
				sqlStep("EMIT INTO ev (type, payload) VALUES ('n1', X'')"+visibleAtFar(0)),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('n2', X'')"+visibleAtFar(0)),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('v', X'')"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO tev (type, payload) VALUES ('a1', X'')"+visibleAtFar(0)), sqlStep("EMIT INTO tev (type, payload) VALUES ('a2', X'')"+visibleAtFar(0)))
			cl.emitIn(t, "beta", sqlStep("EMIT INTO tev (type, payload) VALUES ('b1', X'')"+visibleAtFar(0)))

			for _, q := range []struct {
				tenant, sql string
				want        []string
			}{
				{"", "SELECT type FROM scheduled_events(ev) ORDER BY type", []string{"n1", "n2"}},
				{"", "CROSS TENANT SELECT type FROM scheduled_events(tev) ORDER BY type", []string{"a1", "a2", "b1"}},
				{"", "CROSS TENANT SELECT type FROM scheduled_events(tev) WHERE ws = 'acme' ORDER BY type", []string{"a1", "a2"}},
				{"", "CROSS TENANT SELECT type FROM scheduled_events(tev) WHERE ws = 'nobody'", nil},
				{"acme", "SELECT type FROM scheduled_events(tev) ORDER BY type", []string{"a1", "a2"}},
				{"beta", "SELECT type FROM scheduled_events(tev) WHERE _emitted_at <= NOW()", []string{"b1"}},
			} {
				cl.checkQueryIn(t, q.tenant, q.sql, typeColumn, typeRows(q.want...), true)
			}
			for _, q := range []struct {
				tenant, sql string
				want        []string
			}{
				{"", "SELECT type FROM scheduled_events(ev) ORDER BY type", []string{"n1", "n2"}},
				{"", "SELECT type FROM scheduled_events(ev) WHERE _seq >= 2", []string{"n2"}},
				{"", "SELECT type FROM scheduled_events(ev) WHERE _seq > 1 AND _seq < 3", []string{"n2"}},
				{"", "SELECT type FROM scheduled_events(ev) WHERE _emitted_at > NOW()", nil},
				{"acme", "SELECT type FROM scheduled_events(tev) WHERE _emitted_at <= NOW() ORDER BY type", []string{"a1", "a2"}},
				{"beta", "SELECT s.type FROM scheduled_events(tev) AS s", []string{"b1"}},
			} {
				cl.checkTx(t, q.tenant, q.sql, typeColumn, typeRows(q.want...), true)
			}

			for _, sql := range []string{
				"CROSS TENANT SELECT type FROM scheduled_events(tev) ORDER BY _visible_at",
				"EXPLAIN CROSS TENANT SELECT type FROM scheduled_events(tev) ORDER BY _visible_at",
			} {
				if out, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 2}); out.reason != "INVALID_REQUEST" {
					t.Errorf("Query of %s with page_size = %v, want INVALID_REQUEST", sql, out)
				}
			}
			explain := "EXPLAIN SELECT type FROM scheduled_events(ev) ORDER BY _visible_at"
			out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: explain, PageSize: 1})
			if out.code != 0 || !slices.EqualFunc(res.GetRows(), []*osmiav1.Row{paged(scheduledRead("ev", "ev"), true)}, rowsEqual) || res.GetNextPageToken() != "" || res.GetPrevPageToken() != "" {
				t.Errorf("Query of %s with page_size = %v, want its read and no page_token", explain, out)
			}
		},
	})
}

// scheduledRead returns the row of EXPLAIN of a read of the scheduled events
// of the Stream public.name by the path path, whose range the columns cols
// narrow.
func scheduledRead(path, name string, cols ...string) *osmiav1.Row {
	r := streamRead(path, name, cols...)
	r.Values[3] = stringValue("VISIBLE_AT")
	return r
}

// EXPLAIN shows a row for a read of scheduled_events(), also in a
// subquery: a read of the Stream with the key VISIBLE_AT, apart from the
// read of the visible events of the Stream, whose key is EVENT_SEQ.
func TestExplainShowsTheReadOfScheduledEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			for _, q := range []struct {
				tenant, sql string
				want        []*osmiav1.Row
			}{
				{"", "EXPLAIN SELECT * FROM scheduled_events(ev) WHERE _seq > 1 AND type IS NULL", []*osmiav1.Row{scheduledRead("ev", "ev", "_seq")}},
				{"", "EXPLAIN SELECT type FROM ev WHERE _seq IN (SELECT _seq FROM scheduled_events(ev) AS s)", []*osmiav1.Row{streamRead("ev", "ev"), scheduledRead("s", "ev")}},
				{"acme", "EXPLAIN SELECT * FROM scheduled_events(tev) WHERE _seq > 1", []*osmiav1.Row{scheduledRead("tev", "tev", "_seq")}},
			} {
				cl.checkTx(t, q.tenant, q.sql, explainColumns, q.want, true)
				cl.checkQueryIn(t, q.tenant, q.sql, explainColumns, q.want, true)
			}
		},
	})
}

// An interactive transaction reads the scheduled events of its snapshot.
// The EMITs and the CANCELs of the transaction itself are not in them, and
// neither are the commits after the snapshot: an EMIT, a CANCEL, and the
// move of an event to the visible events, which the clock makes.
func TestScheduledEventsReadsTheSnapshotOfItsTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
		advance := stopClock(t, c.configuration, cl, control)
		res := cl.sendNotRecorded(t, inTenant("",
			sqlStep("EMIT INTO ev (type, payload) VALUES ('soon', X'') VISIBLE AFTER 1m"),
			sqlStep("EMIT INTO ev (type, payload) VALUES ('kept', X'') VISIBLE AFTER 1h RETURNING _receipt"),
			sqlStep("EMIT INTO ev (type, payload) VALUES ('canceled', X'') VISIBLE AFTER 1h RETURNING _receipt"),
		))
		kept, canceled := receiptOf(t, res.GetResults()[1]), receiptOf(t, res.GetResults()[2])
		read := sqlStep("SELECT type FROM scheduled_events(ev) ORDER BY _seq")
		want := typeRows("soon", "kept", "canceled")

		tx := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "the first read", tx.run(t, read), typeColumn, want, true)
		tx.run(t, sqlStep("EMIT INTO ev (type, payload) VALUES ('own', X'') VISIBLE AFTER 1h"))
		tx.run(t, sqlStep("CANCEL ON ev RECEIPT $p1", kept))
		checkResult(t, "the read after the EMIT and the CANCEL of the transaction", tx.run(t, read), typeColumn, want, true)
		cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('other', X'') VISIBLE AFTER 1h"), sqlStep("CANCEL ON ev RECEIPT $p1", canceled))
		// TODO(#2429): revert to time.Minute once wall-clock date is separated from stamp.
		advance(time.Minute + time.Millisecond)
		checkVisible(t, c, cl, "SELECT type FROM ev", typeColumn, typeRows("soon"))
		checkResult(t, "the read after the commits of others", tx.run(t, read), typeColumn, want, true)
		checkResult(t, "the read of the visible events", tx.run(t, sqlStep("SELECT type FROM ev")), typeColumn, nil, true)
		if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.code != 0 || got.response != endOfStream {
			t.Errorf("RollbackTx = %v, want the end of the stream", got)
		}
		cl.checkTx(t, "", read.GetSql(), typeColumn, typeRows("kept", "other"), true)
	}))
}

// A paginated SELECT of scheduled_events() reads the events of one tenant
// in the order of ORDER BY with _seq after it, in the direction of its last
// item, forward and backward. ORDER BY _visible_at reads the events in the
// order of their keys, which orders the events of one _visible_at by _seq,
// and another ORDER BY reads them all for each page: the pages are the
// same. ORDER BY SWITCH pages in the order of the branch that it takes.
func TestScheduledEventsPagination(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			stopClock(t, c.configuration, cl, control)
			// The events e2 and e6 become visible at the second 1, e1, e3,
			// and e5 at the second 2, and e4 at the second 3.
			var steps []*osmiav1.SqlStep
			for i, at := range []int{2, 1, 2, 3, 2, 1} {
				steps = append(steps, sqlStep("EMIT INTO ev (type, payload) VALUES ('e"+strconv.Itoa(i+1)+"', X'')"+visibleAtFar(at)))
			}
			cl.emitIn(t, "", append(steps, sqlStep("EMIT INTO ev (type, payload) VALUES ('visible', X'')"))...)
			cl.emitIn(t, "acme",
				sqlStep("EMIT INTO tev (type, payload) VALUES ('a1', X'')"+visibleAtFar(2)),
				sqlStep("EMIT INTO tev (type, payload) VALUES ('a2', X'')"+visibleAtFar(1)),
				sqlStep("EMIT INTO tev (type, payload) VALUES ('a3', X'')"+visibleAtFar(1)))
			byTime := []string{"e2", "e6", "e1", "e3", "e5", "e4"}
			reversed := slices.Clone(byTime)
			slices.Reverse(reversed)

			for _, q := range []struct {
				tenant, sql string
				want        []string
			}{
				{"", "SELECT type FROM scheduled_events(ev) ORDER BY _visible_at", byTime},
				{"", "SELECT type FROM scheduled_events(ev) ORDER BY _visible_at DESC", reversed},
				{"acme", "SELECT type FROM scheduled_events(tev) ORDER BY _visible_at", []string{"a2", "a3", "a1"}},
				{"acme", "SELECT type FROM scheduled_events(tev) ORDER BY _visible_at DESC", []string{"a1", "a3", "a2"}},
				{"", "SELECT type FROM scheduled_events(ev) ORDER BY _visible_at, _seq DESC", []string{"e6", "e2", "e5", "e3", "e1", "e4"}},
				{"", "SELECT type FROM scheduled_events(ev) WHERE type <> 'e3' ORDER BY type DESC", []string{"e6", "e5", "e4", "e2", "e1"}},
				{"", "SELECT type FROM scheduled_events(ev) ORDER BY SWITCH $s DEFAULT 'time' WHEN 'time' THEN _visible_at WHEN 'type' THEN type DESC END", byTime},
				{"acme", "SELECT type FROM scheduled_events(tev) ORDER BY SWITCH $s DEFAULT 'type' WHEN 'time' THEN _visible_at WHEN 'type' THEN type DESC END", []string{"a3", "a2", "a1"}},
			} {
				walkQuery(t, cl, q.tenant, q.sql, 2).check(t, "Query of "+q.sql, q.want)
			}
			for _, q := range []struct {
				tenant, sql string
				want        []string
			}{
				{"", "SELECT type FROM scheduled_events(ev) ORDER BY _visible_at", byTime},
				{"", "SELECT type FROM scheduled_events(ev) WHERE type <> 'e1' ORDER BY _visible_at DESC", []string{"e4", "e5", "e3", "e6", "e2"}},
				{"", "SELECT type FROM scheduled_events(ev) ORDER BY _seq DESC", []string{"e6", "e5", "e4", "e3", "e2", "e1"}},
				{"acme", "SELECT type FROM scheduled_events(tev) ORDER BY ws, _visible_at", []string{"a2", "a3", "a1"}},
			} {
				walkTx(t, cl, q.tenant, q.sql, 4).check(t, "a transaction of "+q.sql, q.want)
			}
		},
	})
}

// A page of scheduled events in the order of _visible_at ends when the
// bytes of the columns and the headers of the events that it read reach 64
// MiB: before the event that would take them past 64 MiB. The page then has
// the events that it found up to there, also none, and a page_token that
// goes on after the last event that it read. Each event here has a little
// less than 1 MiB of columns and headers, and all become visible at one
// time, so a page reads 64 events in the order of _seq.
func TestScheduledEventsPaginationEndsAPageAt64MiBOfEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM big "+globalEvents))
			stopClock(t, c.configuration, cl, control)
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
					steps = append(steps, sqlStep("EMIT INTO big (type, payload) VALUES ('"+typ+"', "+payExpr+") HEADERS MAP['h' => "+hdrExpr+"]"+visibleAtFar(0)))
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
				}, "SELECT type FROM scheduled_events(big) WHERE type <> 'skip' ORDER BY _visible_at"},
				{"Query", func(sql, tok string) ([]string, string, string) {
					out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10, PageToken: tok})
					if out.code != 0 {
						t.Fatalf("Query of %s = %v", sql, out)
					}
					return rowStrings(res.GetRows(), 0), res.GetNextPageToken(), res.GetPrevPageToken()
				}, "SELECT type FROM scheduled_events(big) WHERE type <> 'skip' ORDER BY _visible_at"},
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

// A paginated SELECT of scheduled_events() in a transaction reads the keys
// of its page and of the next event alone. A scheduled event that a commit
// adds or cancels after that range commits apart from it, and one in it
// conflicts. The read of the last page goes to the end of the events, so a
// later scheduled event conflicts with it, and an event that is visible at
// its commit does not. EXPLAIN shows no row for the read, so the conflict
// names no read. The drop of a Stream that the transaction used conflicts,
// and names the Stream.
func TestScheduledEventsPaginationConflictsOnlyInItsPage(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		stopClock(t, c.configuration, cl, control)
		for i, tc := range []struct {
			name string
			// pages is the number of the pages that the transaction reads, or
			// 0 for every page.
			pages int
			// write is the statement that commits after the read. Its
			// parameter is the receipt of the event that cancel names.
			write  string
			cancel int
			// want is the metadata of the conflict, or nil for a commit.
			want map[string]string
		}{
			{"an EMIT after the first page", 1, "EMIT INTO %s (type, payload) VALUES ('e', X'')" + visibleAtFar(9), 0, nil},
			{"a CANCEL after the first page", 1, "CANCEL ON %s RECEIPT $p1", 5, nil},
			{"an EMIT in the first page", 1, "EMIT INTO %s (type, payload) VALUES ('e', X'')" + visibleAtFar(0), 0, scheduledConflict()},
			{"a CANCEL in the first page", 1, "CANCEL ON %s RECEIPT $p1", 2, scheduledConflict()},
			{"an EMIT after the last page", 0, "EMIT INTO %s (type, payload) VALUES ('e', X'')" + visibleAtFar(9), 0, scheduledConflict()},
			{"an EMIT of a visible event after the last page", 0, "EMIT INTO %s (type, payload) VALUES ('e', X'')", 0, nil},
			{"a DROP STREAM", 1, "DROP STREAM %s", 0, map[string]string{"objectType": "STREAM"}},
		} {
			stream := "ev" + strconv.Itoa(i)
			cl.execDDL(t, sqlStep("CREATE STREAM "+stream+" "+globalEvents))
			var steps []*osmiav1.SqlStep
			for at := 1; at <= 5; at++ {
				steps = append(steps, sqlStep("EMIT INTO "+stream+" (type, payload) VALUES ('e', X'')"+visibleAtFar(at)+" RETURNING _receipt"))
			}
			res := cl.sendNotRecorded(t, inTenant("", steps...))
			var write *osmiav1.SqlStep
			if tc.cancel > 0 {
				write = sqlStep(strings.Replace(tc.write, "%s", stream, 1), receiptOf(t, res.GetResults()[tc.cancel-1]))
			} else {
				write = sqlStep(strings.Replace(tc.write, "%s", stream, 1))
			}
			sql := "SELECT _seq FROM scheduled_events(" + stream + ") ORDER BY _visible_at"
			a := cl.begin(t, &osmiav1.BeginTx{})
			drop := strings.HasPrefix(tc.write, "DROP")
			if drop {
				// The read uses the Stream, and reads no event: the drop
				// conflicts with the use alone.
				a.run(t, sqlStep("SELECT _seq FROM scheduled_events("+stream+") WHERE _seq < 0"))
			} else {
				for tok, n := "", 0; ; n++ {
					tok = a.run(t, pageStep(sql, 2, tok)).GetNextPageToken()
					if tok == "" || n+1 == tc.pages {
						break
					}
				}
			}
			a.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
			if tc.want != nil {
				tc.want["objectName"] = "public." + stream
				if tc.want["keyType"] != "" {
					tc.want["path"] = stream
				}
			}
			if drop {
				cl.execDDL(t, write)
			} else {
				cl.emitIn(t, "", write)
			}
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

// A paginated SELECT of scheduled_events() in the order of _visible_at with
// bounds of _visible_at in WHERE gives the events in those bounds, page
// after page, in both directions, and reads only those bounds: a scheduled
// event that a commit adds before or after them commits apart from the
// read, and one in them conflicts.
func TestScheduledEventsPaginationReadsOnlyItsBoundsOfVisibleAt(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		stopClock(t, c.configuration, cl, control)
		const bounds = " WHERE _visible_at >= TIMESTAMP '2100-06-01T00:00:02Z' AND _visible_at < TIMESTAMP '2100-06-01T00:00:05Z'"
		for i, tc := range []struct {
			name string
			// at is the second after the far time at which the scheduled
			// event of the write is visible.
			at       int
			conflict bool
		}{
			{"an EMIT before the lower bound", 1, false},
			{"an EMIT at the upper bound", 5, false},
			{"an EMIT in the bounds", 3, true},
		} {
			stream := "vb" + strconv.Itoa(i)
			cl.execDDL(t, sqlStep("CREATE STREAM "+stream+" "+globalEvents))
			var steps []*osmiav1.SqlStep
			for at := 1; at <= 6; at++ {
				steps = append(steps, sqlStep("EMIT INTO "+stream+" (type, payload) VALUES ('e', X'')"+visibleAtFar(at)))
			}
			cl.sendNotRecorded(t, inTenant("", steps...))
			a := cl.begin(t, &osmiav1.BeginTx{})
			for _, order := range []struct {
				sql  string
				want [][]uint64
			}{
				{"SELECT _seq FROM scheduled_events(" + stream + ")" + bounds + " ORDER BY _visible_at", [][]uint64{{2, 3}, {4}}},
				{"SELECT _seq FROM scheduled_events(" + stream + ")" + bounds + " ORDER BY _visible_at DESC", [][]uint64{{4, 3}, {2}}},
			} {
				tok := ""
				for n, want := range order.want {
					res := a.run(t, pageStep(order.sql, 2, tok))
					var got []uint64
					for _, r := range res.GetRows().GetRows() {
						got = append(got, r.GetValues()[0].GetUint64Value())
					}
					if !slices.Equal(got, want) {
						t.Fatalf("the page %d of %s = %v, want %v", n+1, order.sql, got, want)
					}
					tok = res.GetNextPageToken()
				}
				if tok != "" {
					t.Fatalf("the last page of %s has the next_page_token %q, want none", order.sql, tok)
				}
			}
			a.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
			cl.emitIn(t, "", sqlStep("EMIT INTO "+stream+" (type, payload) VALUES ('w', X'')"+visibleAtFar(tc.at)))
			got := a.commit(t)
			if !tc.conflict {
				if got.code != 0 {
					t.Errorf("the commit after %s = %v, want committed", tc.name, got)
				}
				continue
			}
			wantError(t, "the commit after "+tc.name, got, connect.CodeAborted, "TX_CONFLICT", map[string]string{"objectType": "STREAM", "objectName": "public." + stream, "keyType": "VISIBLE_AT", "rangeColumns": "_visible_at", "path": stream})
		}
	}))
}

// scheduledConflict returns the metadata of TX_CONFLICT of a read of the
// scheduled events of a Stream in the order of _visible_at, without the name
// of the Stream and the path, which is the name of the Stream: the read of
// its row of EXPLAIN.
func scheduledConflict() map[string]string {
	return map[string]string{"objectType": "STREAM", "keyType": "VISIBLE_AT", "rangeColumns": ""}
}

// A long batch whose read of scheduled_events() conflicts in each of its
// runs gets TX_CONFLICT. The metadata names the read as its row of EXPLAIN
// does, with the index of the statement of the read.
func TestScheduledEventsConflictOfABatchNamesTheRead(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the server runs a batch again after a conflict, and an interactive transaction gets TX_CONFLICT"),
		run: func(t *testing.T, c combination) {
			r := startRetryServer(t, c)
			r.cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			r.control(`{"op":"fault","kind":"clock","name":"` + faultShortBatchLimit + `","on":true}`)
			a := sqlBatch("SELECT _seq FROM scheduled_events(ev)", "UPDATE w SET n = n + 1 WHERE id = 1")
			got, _ := r.conflictEachRun(t, a, sqlBatch("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER 1h"))
			wantError(t, "the long batch that keeps conflicting", got, connect.CodeAborted, "TX_CONFLICT", map[string]string{"stepIndex": "0", "objectType": "STREAM", "objectName": "public.ev", "keyType": "VISIBLE_AT", "rangeColumns": "", "path": "ev"})
			r.wantN(t, 0)
		},
	})
}
