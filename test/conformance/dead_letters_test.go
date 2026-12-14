package conformance

import (
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The tests in this file move events to the DLQ of a Consumer with Consume
// and TERM on the gRPC entry point, and read the DLQ with
// dead_letters(<consumer>) on each entry point. Each test stops the clock
// of the server, and moves it between the moves to the DLQ, so that the
// times of the moves, and the order of the events by dead_lettered_at, are
// the same in each run. An event ID differs from run to run, so the tests do
// not select it, and do not record the calls that return it, such as the
// page tokens, whose boundary holds the _event_id.

// wsColumn is the column of TENANT KEY of the events of tenantEvents.
var wsColumn = &osmiav1.Column{Name: "ws", Type: "public.tk_string"}

// deadLetterColumns are the columns of dead_letters() of a Consumer of a
// Stream of tenantEvents: the eight system columns of an event, the six of
// the DLQ, and the columns of the events.
var deadLetterColumns = slices.Concat(streamColumns[:8], []*osmiav1.Column{
	{Name: "_dead_lettered_at", Type: "TIMESTAMP"},
	{Name: "_dead_letter_reason", Type: "STRING"},
	{Name: "_deliver_count", Type: "UINT64"},
	{Name: "_defer_count", Type: "UINT64"},
	{Name: "_redrive_count", Type: "UINT64"},
	{Name: "_last_error", Type: "Nullable(STRING)"},
	wsColumn,
}, streamColumns[8:])

// dlqFacts are the columns of an event in a DLQ of a Consumer of a Stream
// of tenantEvents that do not differ from run to run, with the time from
// its commit to its move to the DLQ.
const dlqFacts = "type, ws, payload, _dead_letter_reason, _last_error, _deliver_count, _redrive_count, _dead_lettered_at - _emitted_at AS waited"

// dlqFactsOf are the columns of a query of dlqFacts.
var dlqFactsOf = []*osmiav1.Column{
	streamColumns[8], wsColumn, streamColumns[9],
	deadLetterColumns[9], deadLetterColumns[13], deadLetterColumns[10], deadLetterColumns[12],
	{Name: "waited", Type: "INTERVAL"},
}

// dlqFact returns a row of dlqFacts. lastError is empty for NULL.
func dlqFact(typ, tenant string, payload byte, reason, lastError string, deliverCount uint64, waited time.Duration) *osmiav1.Row {
	last := nullValue()
	if lastError != "" {
		last = stringValue(lastError)
	}
	return values(stringValue(typ), stringValue(tenant), bytesValue(payload), stringValue(reason), last, uint64Value(deliverCount), uint64Value(0), intervalValue(int64(waited/time.Second), 0))
}

// dlqScenario is the scenario of a test of dead_letters(): each entry point
// and each configuration with a disk and in memory.
func dlqScenario(send SendAxis, run func(t *testing.T, c combination)) scenario {
	return scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   send,
		run:    run,
	}
}

// dlqServer starts the test-only server for c, stops its clock, and returns
// a client on the entry point of c, a client on the gRPC entry point that
// consumes and settles, and the function that moves the clock.
func dlqServer(t *testing.T, c combination) (cl, g *client, advance func(time.Duration)) {
	t.Helper()
	s, control := startControlledIn(t, c.configuration)
	cl = newClient(t, s, c.entryPoint)
	g = newClient(t, s, entryGRPC)
	return cl, g, stopClock(t, c.configuration, cl, control)
}

// terminate takes n deliveries from cs, and settles each with TERM and the
// reason reason in the order of the deliveries, one second of the clock
// after the one before.
func terminate(t *testing.T, g *client, cs *consumeStream, advance func(time.Duration), n int, reason string) {
	t.Helper()
	cs.credit(t, uint32(n))
	for _, m := range cs.take(t, n) {
		advance(time.Second)
		g.settleOK(t, termAction(m.GetReceipt(), reason))
	}
}

// dead_letters(<consumer>) gives each event in the DLQ of the Consumer: the
// columns of the event, the time of its move, the reason of its move, the
// last reason of a NAK or a TERM, the number of its deliveries, and the
// number of its redrives. A TERM moves an event with the reason TERM, and a
// NAK of the last delivery that max_deliver allows with the reason
// MAX_DELIVER. A request reads the DLQ of its tenant, and a CROSS TENANT
// query the DLQ of every tenant, or of one tenant with <tenant key> =
// <value> in WHERE, also with ORDER BY SWITCH. A subquery reads it with a
// table.
func TestDeadLettersReadsTheDLQOfAConsumer(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t,
			sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents),
			sqlStep("CREATE CONSUMER w ON jobs WITH (max_deliver = 2)"),
			sqlStep("CREATE TABLE notes (k STRING, PRIMARY KEY (k)) SHARED"),
		)
		cl.batch(t, sqlStep("INSERT INTO notes (k) VALUES ('o1')"))
		cl.emitIn(t, "beta", sqlStep("EMIT INTO jobs (type, payload) VALUES ('t1', X'01') ORDERING KEY 'o1'"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('n1', X'02')"))
		cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type, payload) VALUES ('a1', X'03')"))
		cs := g.consume(t, "w")
		cs.credit(t, 3)
		got := map[string]*osmiav1.DeliveredMessage{}
		for _, m := range cs.take(t, 3) {
			got[typeOf(m)] = m
		}
		advance(time.Second)
		g.settleOK(t, termAction(got["t1"].GetReceipt(), "bad"))
		advance(time.Second)
		g.settleOK(t, nakAction(got["n1"].GetReceipt(), durationpb.New(0), "timeout"))
		cs.credit(t, 1)
		again := cs.next(t)
		advance(time.Second)
		g.settleOK(t, nakAction(again.GetReceipt(), durationpb.New(0), ""))
		advance(time.Second)
		g.settleOK(t, termAction(got["a1"].GetReceipt(), ""))

		t1 := dlqFact("t1", "beta", 1, "TERM", "bad", 1, time.Second)
		n1 := dlqFact("n1", "beta", 2, "MAX_DELIVER", "timeout", 2, 3*time.Second)
		a1 := dlqFact("a1", "acme", 3, "TERM", "", 1, 4*time.Second)
		byTime := " ORDER BY _dead_lettered_at"
		cl.checkQueryIn(t, "beta", "SELECT * FROM dead_letters(w) WHERE _seq = 0", deadLetterColumns, nil, true)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT "+dlqFacts+" FROM dead_letters(w)"+byTime, dlqFactsOf, []*osmiav1.Row{t1, n1, a1}, true)
		cl.checkQueryIn(t, "beta", "SELECT "+dlqFacts+" FROM dead_letters(w)"+byTime, dlqFactsOf, []*osmiav1.Row{t1, n1}, true)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT "+dlqFacts+" FROM dead_letters(public.w) WHERE ws = 'acme'", dlqFactsOf, []*osmiav1.Row{a1}, true)
		cl.checkQueryIn(t, "acme", "SELECT "+dlqFacts+" FROM dead_letters(w)", dlqFactsOf, []*osmiav1.Row{a1}, true)
		bySwitch := " ORDER BY SWITCH $s DEFAULT 'at' WHEN 'at' THEN _dead_lettered_at WHEN 'type' THEN type DESC END"
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT "+dlqFacts+" FROM dead_letters(w)"+bySwitch, dlqFactsOf, []*osmiav1.Row{t1, n1, a1}, true)
		cl.checkQueryIn(t, "beta", "SELECT "+dlqFacts+" FROM dead_letters(w)"+bySwitch, dlqFactsOf, []*osmiav1.Row{t1, n1}, true)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT "+dlqFacts+" FROM dead_letters(w) WHERE ws = 'acme'"+bySwitch, dlqFactsOf, []*osmiav1.Row{a1}, true)
		cl.checkTx(t, "beta", "SELECT "+dlqFacts+" FROM dead_letters(w)"+byTime, dlqFactsOf, []*osmiav1.Row{t1, n1}, true)
		cl.checkTx(t, "acme", "SELECT "+dlqFacts+" FROM dead_letters(w) AS d WHERE d.ws = 'acme'", dlqFactsOf, []*osmiav1.Row{a1}, true)
		cl.checkTx(t, "beta", "SELECT type FROM dead_letters(w) WHERE _ordering_key IN (SELECT k FROM notes)", typeColumn, typeRows("t1"), true)
		cl.checkTx(t, "beta", "SELECT k AS type FROM notes WHERE k IN (SELECT _ordering_key FROM dead_letters(w) WHERE _dead_letter_reason = 'TERM')", []*osmiav1.Column{{Name: "type", Type: "STRING"}}, typeRows("o1"), true)

		consumerMissing := failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.nope"}}
		cl.failsIn(t, "beta", consumerMissing, sqlStep("SELECT * FROM dead_letters(nope)"))
		cl.fails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.jobs"}}, sqlStep("SELECT * FROM dead_letters(jobs)"))
		cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "27"}}, sqlStep("SELECT * FROM dead_letters('w')"))
	}))
}

// The DLQ keeps the bytes of its events after the Stream deletes them when
// its max_age passes. The limits of the DLQ delete the oldest events:
// dead_letter_max_age when it passes, and dead_letter_max_size when the
// DLQ holds more. system.consumer_stats counts the events that they deleted.
func TestTheDLQKeepsItsEventsUntilItsLimits(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the test checks the reads of the DLQ, which do not depend on the send mode"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t,
			sqlStep("CREATE STREAM lim (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_age = '1 minute')"),
			sqlStep("CREATE CONSUMER l ON lim WITH (dead_letter_max_age = '10 minutes')"),
			sqlStep("CREATE STREAM small (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER s ON small WITH (dead_letter_max_size = '1 MiB')"),
		)
		cl.emitIn(t, "", sqlStep("EMIT INTO lim (type, payload) VALUES ('l1', X'02')"))
		terminate(t, g, g.consume(t, "l"), advance, 1, "")
		advance(2 * time.Minute)
		cl.emitIn(t, "", sqlStep("EMIT INTO lim (type, payload) VALUES ('l2', X'03')"))
		checkAfterAdvance(t, c.configuration, cl, "", "SELECT type FROM lim", typeRows("l2"))
		cl.checkQueryIn(t, "", "SELECT type, payload FROM dead_letters(l)", []*osmiav1.Column{typeColumn[0], streamColumns[9]}, []*osmiav1.Row{values(stringValue("l1"), bytesValue(2))}, true)
		advance(10 * time.Minute)
		checkAfterAdvance(t, c.configuration, cl, "", "SELECT type FROM dead_letters(l)", nil)
		cl.checkQueryIn(t, "", "SELECT dead_letter_count, dead_letter_dropped_count FROM system.consumer_stats WHERE consumer_name = 'l'",
			[]*osmiav1.Column{{Name: "dead_letter_count", Type: "UINT64"}, {Name: "dead_letter_dropped_count", Type: "UINT64"}},
			[]*osmiav1.Row{values(uint64Value(0), uint64Value(1))}, true)

		half := bytesValue(make([]byte, 600<<10)...)
		cl.emitIn(t, "", sqlStep("EMIT INTO small (type, payload) VALUES ('s1', $p1)", half), sqlStep("EMIT INTO small (type, payload) VALUES ('s2', $p1)", half))
		terminate(t, g, g.consume(t, "s"), advance, 2, "")
		// A pass deletes the oldest event of the DLQ after the TERM that
		// passed dead_letter_max_size, and no move of the clock comes after
		// that TERM, so the test waits for the pass.
		awaitRows(t, cl, "", "SELECT type FROM dead_letters(s)", typeRows("s2"))
	}))
}

// dlqWalk walks the pages of the paginated SELECT sql with Query and the
// tenant ID tenant, with size rows in each page, forward to the last page,
// and then back to the first. It does not record the calls: the page
// tokens hold an event_id.
func dlqWalk(t *testing.T, cl *client, tenant, sql string, size uint32) pageWalk {
	t.Helper()
	return walk(t, sql, func(tok string) ([]*osmiav1.Row, string, string) {
		res := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: sql, Tenant: tenantKey(tenant), PageSize: size, PageToken: tok})
		return res.GetRows(), res.GetNextPageToken(), res.GetPrevPageToken()
	})
}

// queryPageNotRecorded sends the paginated QueryRequest req, and returns the
// merged response. It fails the test when the query fails. It does not
// record the call.
func queryPageNotRecorded(t *testing.T, cl *client, req *osmiav1.QueryRequest) *osmiav1.QueryResponse {
	t.Helper()
	all := &osmiav1.QueryResponse{}
	stream, err := cl.db.Query(t.Context(), req)
	if err != nil {
		t.Fatalf("Query of %s with the page_token %q: %v", req.GetSql(), req.GetPageToken(), err)
	}
	for {
		part, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Query of %s with the page_token %q: %v", req.GetSql(), req.GetPageToken(), err)
		}
		all.Rows = append(all.Rows, part.GetRows()...)
		if part.GetNextPageToken() != "" {
			all.NextPageToken = part.GetNextPageToken()
		}
		if part.GetPrevPageToken() != "" {
			all.PrevPageToken = part.GetPrevPageToken()
		}
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close the stream of Query: %v", err)
	}
	return all
}

// dlqWalkTx walks the pages of sql as dlqWalk does, in a batch with the
// tenant ID tenant for each page. It does not record the calls.
func dlqWalkTx(t *testing.T, cl *client, tenant, sql string, size uint32) pageWalk {
	t.Helper()
	return walk(t, sql, func(tok string) ([]*osmiav1.Row, string, string) {
		res, err := cl.rawTx(t.Context(), inTenant(tenant, pageStep(sql, size, tok)))
		if err != nil {
			t.Fatalf("ExecuteTx of %s with the page_token %q: %v", sql, tok, err)
		}
		r := res.GetResults()[0]
		return r.GetRows().GetRows(), r.GetNextPageToken(), r.GetPrevPageToken()
	})
}

// A paginated SELECT of dead_letters() reads the events of one tenant in
// the order of ORDER BY with _event_id after it, in the direction of its
// last item, forward and backward. ORDER BY _dead_lettered_at reads the
// events in the order of the keys of the DLQ, and another ORDER BY reads
// them all for each page: the pages are the same. ORDER BY SWITCH pages in
// the order of the branch that it takes. A paginated CROSS TENANT query
// fails with INVALID_REQUEST.
func TestDeadLettersPagination(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the pages of a batch and of a Query read the same events; the send mode does not change them"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents), sqlStep("CREATE CONSUMER w ON jobs"))
		// The events e1 to e5 of beta move to the DLQ in the order e3, e1,
		// e5, e2, e4, one second apart.
		var steps []*osmiav1.SqlStep
		for i := 1; i <= 5; i++ {
			steps = append(steps, sqlStep("EMIT INTO jobs (type, payload) VALUES ('e"+strconv.Itoa(i)+"', X'')"))
		}
		cl.emitIn(t, "beta", steps...)
		cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type, payload) VALUES ('a1', X'')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('a2', X'')"))
		cs := g.consume(t, "w")
		cs.credit(t, 7)
		got := map[string]*osmiav1.DeliveredMessage{}
		for _, m := range cs.take(t, 7) {
			got[typeOf(m)] = m
		}
		for _, typ := range []string{"a2", "e3", "e1", "e5", "e2", "a1", "e4"} {
			advance(time.Second)
			g.settleOK(t, termAction(got[typ].GetReceipt(), ""))
		}
		byTime := []string{"e3", "e1", "e5", "e2", "e4"}
		reversed := slices.Clone(byTime)
		slices.Reverse(reversed)

		for _, q := range []struct {
			tenant, sql string
			want        []string
		}{
			{"beta", "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at", byTime},
			{"beta", "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at DESC", reversed},
			{"acme", "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at", []string{"a2", "a1"}},
			{"beta", "SELECT type FROM dead_letters(w) WHERE ws = 'acme' ORDER BY _dead_lettered_at", nil},
			{"acme", "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at DESC, _event_id DESC", []string{"a1", "a2"}},
			{"beta", "SELECT type FROM dead_letters(w) ORDER BY _seq", []string{"e1", "e2", "e3", "e4", "e5"}},
			{"beta", "SELECT type FROM dead_letters(w) WHERE type <> 'e3' ORDER BY type DESC", []string{"e5", "e4", "e2", "e1"}},
			{"beta", "SELECT type FROM dead_letters(w) ORDER BY SWITCH $s DEFAULT 'at' WHEN 'at' THEN _dead_lettered_at DESC WHEN 'type' THEN type END", reversed},
			{"acme", "SELECT type FROM dead_letters(w) ORDER BY SWITCH $s DEFAULT 'type' WHEN 'at' THEN _dead_lettered_at WHEN 'type' THEN type DESC END", []string{"a2", "a1"}},
		} {
			dlqWalk(t, cl, q.tenant, q.sql, 2).check(t, "Query of "+q.sql, q.want)
		}
		for _, q := range []struct {
			tenant, sql string
			want        []string
		}{
			{"beta", "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at", byTime},
			{"beta", "SELECT type FROM dead_letters(w) WHERE type <> 'e1' ORDER BY _dead_lettered_at DESC", []string{"e4", "e2", "e5", "e3"}},
			{"acme", "SELECT type FROM dead_letters(w) ORDER BY ws, _dead_lettered_at", []string{"a2", "a1"}},
		} {
			dlqWalkTx(t, cl, q.tenant, q.sql, 3).check(t, "a transaction of "+q.sql, q.want)
		}
		for _, sql := range []string{
			"CROSS TENANT SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at",
			"EXPLAIN CROSS TENANT SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at",
		} {
			if out, _ := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 2}); out.reason != "INVALID_REQUEST" {
				t.Errorf("Query of %s with page_size = %v, want INVALID_REQUEST", sql, out)
			}
		}
	}))
}

// A page of dead_letters() in the order of _dead_lettered_at goes on after
// its boundary event left the DLQ: the next page starts after the
// boundary, at the first event that is still there.
func TestDeadLettersPaginationGoesOnAfterItsBoundaryEventIsGone(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the test reads the pages with Query"), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (dead_letter_max_age = '1 minute')"))
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type, payload) VALUES ('e1', X'')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('e2', X'')"))
		cs := g.consume(t, "w")
		terminate(t, g, cs, advance, 2, "")
		advance(30 * time.Second)
		cl.emitIn(t, "", sqlStep("EMIT INTO jobs (type, payload) VALUES ('e3', X'')"), sqlStep("EMIT INTO jobs (type, payload) VALUES ('e4', X'')"))
		terminate(t, g, cs, advance, 2, "")
		sql := "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at"
		first := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 2})
		if got := rowStrings(first.GetRows(), 0); !slices.Equal(got, []string{"e1", "e2"}) || first.GetNextPageToken() == "" {
			t.Fatalf("the first page of %s = %v, want e1 and e2 and a next_page_token", sql, got)
		}
		advance(40 * time.Second)
		checkAfterAdvance(t, c.configuration, cl, "", "SELECT type FROM dead_letters(w) ORDER BY type", typeRows("e3", "e4"))
		next := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 2, PageToken: first.GetNextPageToken()})
		if got := rowStrings(next.GetRows(), 0); !slices.Equal(got, []string{"e3", "e4"}) {
			t.Errorf("the page after the boundary that left the DLQ = %v, want e3 and e4", got)
		}
	}))
}

// runNotRecorded runs the statement st in the transaction s, and returns
// its result. It fails the test when the statement fails. It does not
// record the call: the page token of a page of dead_letters() holds an
// event_id.
func runNotRecorded(t *testing.T, s *txStream, st *osmiav1.SqlStep) *osmiav1.StepResult {
	t.Helper()
	if err := s.stream.Send(executeMessage(st)); err != nil {
		t.Fatalf("send the statement %q: %v", st.GetSql(), err)
	}
	res, err := s.stream.Receive()
	if err != nil || res.GetStep() == nil {
		t.Fatalf("the statement %q = %v, %v, want its result", st.GetSql(), res, err)
	}
	return res.GetStep()
}

// A page of dead_letters() in the order of _dead_lettered_at ends when the
// bytes of the columns and the headers of the events that it read reach 64
// MiB: before the event that would take them past 64 MiB. The page then has
// the events that it found up to there, also none, and a page_token that
// goes on after the last event that it read. Each event here has a little
// less than 1 MiB of columns and headers, so a page reads 64 events.
func TestDeadLettersPaginationEndsAPageAt64MiBOfEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			cl, g, advance := dlqServer(t, c)
			cl.execDDL(t, sqlStep("CREATE STREAM big (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON big WITH (max_inflight = 100, ack_wait = '1 hour')"))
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
			cs := g.consume(t, "w")
			cs.credit(t, 66)
			ms := cs.take(t, 66)
			slices.SortFunc(ms, func(a, b *osmiav1.DeliveredMessage) int { return int(a.GetSeq()) - int(b.GetSeq()) })
			for _, m := range ms {
				advance(time.Second)
				g.settleOK(t, termAction(m.GetReceipt(), ""))
			}
			for _, q := range []struct {
				what string
				page func(sql, tok string) ([]string, string, string)
				sql  string
			}{
				{"a transaction", func(sql, tok string) ([]string, string, string) {
					res, err := cl.send(t.Context(), inTenant("", pageStep(sql, 10, tok)))
					if err != nil {
						t.Fatalf("transaction of %s: %v", sql, err)
					}
					r := res.GetResults()[0]
					return rowStrings(r.GetRows().GetRows(), 0), r.GetNextPageToken(), r.GetPrevPageToken()
				}, "SELECT type FROM dead_letters(w) WHERE type <> 'skip' ORDER BY _dead_lettered_at"},
				{"Query", func(sql, tok string) ([]string, string, string) {
					res := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: sql, PageSize: 10, PageToken: tok})
					return rowStrings(res.GetRows(), 0), res.GetNextPageToken(), res.GetPrevPageToken()
				}, "SELECT type FROM dead_letters(w) WHERE type <> 'skip' ORDER BY _dead_lettered_at"},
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
			}
		},
	})
}

// dlqRead returns the row of EXPLAIN of a read of the DLQ of the Consumer
// public.name by the path path, whose range the columns cols narrow.
func dlqRead(path, name string, cols ...string) *osmiav1.Row {
	names := make([]*osmiav1.Value, len(cols))
	for i, c := range cols {
		names[i] = stringValue(c)
	}
	return explainRow(stringValue("CONSUMER"), stringValue("public"), stringValue(name), stringValue("DEAD_LETTERED_AT"), nullValue(), arrayValue(names...), stringValue(path))
}

// dlqMatch returns the row of EXPLAIN of the read of the DLQ of the Consumer
// public.name by a REDRIVE or a DELETE FROM dead_letters(), which has no
// path, whose range the columns cols narrow.
func dlqMatch(name string, cols ...string) *osmiav1.Row {
	r := dlqRead("", name, cols...)
	r.Values[6] = nullValue()
	return r
}

// EXPLAIN shows a row for a read of dead_letters(), also in a subquery: a
// read of the Consumer with the key DEAD_LETTERED_AT.
func TestExplainShowsTheReadOfDeadLetters(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE CONSUMER w ON ev"),
			sqlStep("CREATE STREAM tev "+tenantEvents), sqlStep("CREATE CONSUMER tw ON tev"))
		for _, q := range []struct {
			tenant, sql string
			want        []*osmiav1.Row
		}{
			{"", "EXPLAIN SELECT * FROM dead_letters(w) WHERE type IS NULL", []*osmiav1.Row{dlqRead("dead_letters", "w")}},
			{"", "EXPLAIN SELECT type FROM ev WHERE _seq IN (SELECT _seq FROM dead_letters(w) AS d)", []*osmiav1.Row{streamRead("ev", "ev"), dlqRead("d", "w")}},
			{"acme", "EXPLAIN SELECT * FROM dead_letters(tw) WHERE type IS NULL", []*osmiav1.Row{dlqRead("dead_letters", "tw")}},
		} {
			cl.checkTx(t, q.tenant, q.sql, explainColumns, q.want, true)
			cl.checkQueryIn(t, q.tenant, q.sql, explainColumns, q.want, true)
		}
	}))
}

// A transaction that reads dead_letters() conflicts with a commit that
// changes the DLQ in the range that it read: the keys of its page and of
// the next event for a page in the order of _dead_lettered_at, and the whole
// DLQ of the tenant for its last page or for another read. A change outside
// the range, such as a move of an event of another tenant, or of an event
// after the page, commits apart from it. The conflict names the read as its
// row of EXPLAIN does. An interactive transaction reads each page
// at its snapshot: an event that moved to the DLQ after the snapshot is not
// in its pages.
func TestDeadLettersConflictsOnlyInTheRangeThatItRead(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		cl, g, advance := dlqServer(t, c)
		cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE TABLE log (ws tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (ws)"))
		for i, tc := range []struct {
			name string
			// pages is the number of the pages that the transaction reads,
			// 0 for every page, or -1 for a read with no page.
			pages int
			// tenant is the tenant of the event that moves to the DLQ
			// after the read, and evict is true when the limit of the DLQ
			// deletes its first event instead.
			tenant string
			evict  bool
			// conflict is true when the commit conflicts.
			conflict bool
		}{
			{"a move after the first page", 1, "beta", false, false},
			{"a move after the last page", 0, "beta", false, true},
			{"a move after a read with no page", -1, "beta", false, true},
			{"a move of another tenant after the last page", 0, "acme", false, false},
			{"a deletion in the first page", 1, "beta", true, true},
		} {
			stream, consumer := "ev"+strconv.Itoa(i), "w"+strconv.Itoa(i)
			cl.execDDL(t, sqlStep("CREATE STREAM "+stream+" "+tenantEvents), sqlStep("CREATE CONSUMER "+consumer+" ON "+stream+" WITH (dead_letter_max_age = '1 minute')"))
			var steps []*osmiav1.SqlStep
			for range 4 {
				steps = append(steps, sqlStep("EMIT INTO "+stream+" (type, payload) VALUES ('e', X'')"))
			}
			cl.emitIn(t, "beta", steps...)
			cl.emitIn(t, tc.tenant, sqlStep("EMIT INTO "+stream+" (type, payload) VALUES ('last', X'')"))
			cs := g.consume(t, consumer)
			cs.credit(t, 5)
			var last *osmiav1.DeliveredMessage
			for _, m := range cs.take(t, 5) {
				if typeOf(m) == "last" {
					last = m
					continue
				}
				advance(time.Second)
				g.settleOK(t, termAction(m.GetReceipt(), ""))
			}

			sql := "SELECT _seq FROM dead_letters(" + consumer + ") ORDER BY _dead_lettered_at"
			a := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("beta")})
			if tc.pages < 0 {
				runNotRecorded(t, a, sqlStep("SELECT _seq FROM dead_letters("+consumer+") WHERE type = 'none'"))
			} else {
				for tok, n := "", 0; ; n++ {
					tok = runNotRecorded(t, a, pageStep(sql, 2, tok)).GetNextPageToken()
					if tok == "" || n+1 == tc.pages {
						break
					}
				}
			}
			a.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
			if tc.evict {
				advance(time.Minute - 3*time.Second)
				checkAfterAdvance(t, c.configuration, cl, "beta", "SELECT _seq FROM dead_letters("+consumer+") ORDER BY _seq", []*osmiav1.Row{values(uint64Value(2)), values(uint64Value(3)), values(uint64Value(4))})
			} else {
				advance(time.Second)
				g.settleOK(t, termAction(last.GetReceipt(), ""))
			}
			got := a.commit(t)
			if !tc.conflict {
				if got.code != 0 {
					t.Errorf("the commit after %s = %v, want committed", tc.name, got)
				}
				continue
			}
			wantError(t, "the commit after "+tc.name, got, connect.CodeAborted, "TX_CONFLICT", map[string]string{"objectType": "CONSUMER", "objectName": "public." + consumer, "keyType": "DEAD_LETTERED_AT", "rangeColumns": "", "path": "dead_letters"})
		}

		cl.execDDL(t, sqlStep("CREATE STREAM snap (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER s ON snap"))
		cl.emitIn(t, "", sqlStep("EMIT INTO snap (type, payload) VALUES ('e1', X'')"), sqlStep("EMIT INTO snap (type, payload) VALUES ('e2', X'')"), sqlStep("EMIT INTO snap (type, payload) VALUES ('e3', X'')"))
		cs := g.consume(t, "s")
		terminate(t, g, cs, advance, 2, "")
		a := cl.begin(t, &osmiav1.BeginTx{})
		sql := "SELECT type FROM dead_letters(s) ORDER BY _dead_lettered_at"
		first := runNotRecorded(t, a, pageStep(sql, 1, ""))
		terminate(t, g, cs, advance, 1, "")
		var types []string
		for r, tok := first, ""; ; {
			types = append(types, rowStrings(r.GetRows().GetRows(), 0)...)
			if tok = r.GetNextPageToken(); tok == "" {
				break
			}
			r = runNotRecorded(t, a, pageStep(sql, 1, tok))
		}
		if !slices.Equal(types, []string{"e1", "e2"}) {
			t.Errorf("the pages of a transaction = %v, want the events of its snapshot e1 and e2", types)
		}
		if got, _ := a.call(t, "RollbackTx", rollbackMessage); got.code != 0 {
			t.Errorf("RollbackTx = %v, want the end of the stream", got)
		}
	}))
}
