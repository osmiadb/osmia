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
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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
		dlqWalk(t, cl, "", "SELECT type FROM dead_letters(w) ORDER BY lower(type) DESC, _dead_lettered_at", 1).check(t, "Query in the order of an expression", []string{"e4", "e3"})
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
// read of the Consumer with the key DEAD_LETTERED_AT, and the columns that
// narrow the read.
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
			{"", "EXPLAIN SELECT * FROM dead_letters(w) WHERE type IS NULL", []*osmiav1.Row{dlqRead("w", "w")}},
			{"", "EXPLAIN SELECT type FROM ev WHERE _seq IN (SELECT _seq FROM dead_letters(w) AS d)", []*osmiav1.Row{streamRead("ev", "ev"), dlqRead("d", "w")}},
			{"acme", "EXPLAIN SELECT * FROM dead_letters(tw) WHERE type IS NULL", []*osmiav1.Row{dlqRead("tw", "tw")}},
			{"acme", "EXPLAIN SELECT * FROM dead_letters(tw) AS d WHERE d._ordering_key = 'k' AND d._dead_lettered_at < NOW()", []*osmiav1.Row{dlqRead("d", "tw", "_ordering_key", "_dead_lettered_at")}},
		} {
			cl.checkTx(t, q.tenant, q.sql, explainColumns, q.want, true)
			cl.checkQueryIn(t, q.tenant, q.sql, explainColumns, q.want, true)
		}
		cl.checkQueryIn(t, "", "EXPLAIN CROSS TENANT SELECT * FROM dead_letters(tw) WHERE ws = 'acme' AND _ordering_key = 'k'", explainColumns, []*osmiav1.Row{dlqRead("tw", "tw", "ws", "_ordering_key")}, true)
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
			wantError(t, "the commit after "+tc.name, got, connect.CodeAborted, "TX_CONFLICT", map[string]string{"objectType": "CONSUMER", "objectName": "public." + consumer, "keyType": "DEAD_LETTERED_AT", "rangeColumns": "", "path": consumer})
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

// failsWithMeta fails the test unless got failed with the code and the reason
// of want, and with each metadata field of want among its metadata.
func failsWithMeta(t *testing.T, what string, got outcome, want failure) {
	t.Helper()
	ok := got.code == want.code && got.reason == want.reason
	for k, v := range want.metadata {
		ok = ok && got.metadata[k] == v
	}
	if !ok {
		t.Errorf("%s = %v, want the code %s, the reason %s, and the metadata %v", what, got, want.code, want.reason, want.metadata)
	}
}

// insertedFacts are the columns of an event that INSERT INTO dead_letters()
// wrote that do not differ from run to run.
const insertedFacts = "type, payload, _ordering_key, _name, _headers, _dead_letter_reason, _last_error, _deliver_count, _redrive_count, _defer_count, _dead_lettered_at = _emitted_at AND _visible_at = _emitted_at AS at_commit"

// insertedFactsOf are the columns of a query of insertedFacts.
var insertedFactsOf = []*osmiav1.Column{
	streamColumns[8], streamColumns[9], streamColumns[4], streamColumns[5], streamColumns[6],
	deadLetterColumns[9], deadLetterColumns[13], deadLetterColumns[10], deadLetterColumns[12], deadLetterColumns[11],
	{Name: "at_commit", Type: "BOOL"},
}

// insertedFact returns a row of insertedFacts. An empty string is NULL.
func insertedFact(typ string, payload byte, orderingKey, name string, headers *osmiav1.Value, reason, lastError string, deliver, redrive, deferred uint64) *osmiav1.Row {
	orNull := func(s string) *osmiav1.Value {
		if s == "" {
			return nullValue()
		}
		return stringValue(s)
	}
	return values(stringValue(typ), bytesValue(payload), orNull(orderingKey), orNull(name), headers, stringValue(reason), orNull(lastError),
		uint64Value(deliver), uint64Value(redrive), uint64Value(deferred), boolValue(true))
}

// INSERT INTO dead_letters() puts its events in the DLQ of its Consumer or
// Queue alone, with VALUES and with SELECT ... FROM unnest($p) AS u(...),
// whose columns take the types of the columns that the statement writes.
// The events get the system columns that the statement writes, and the
// defaults for the others; the column of TENANT KEY gets the tenant of the
// transaction. No Consumer delivers them, the other Consumer of the Stream
// does not have them in its DLQ, and the Stream does not hold them (EV-3).
// A REDRIVE gives an event to its Consumer, as an event of the DLQ.
func TestInsertIntoDeadLettersPutsTheEventsInTheDLQOfItsTargetAlone(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(EachSendMode(), func(t *testing.T, c combination) {
		cl, g, _ := dlqServer(t, c)
		cl.execDDL(t,
			sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents),
			sqlStep("CREATE CONSUMER a ON jobs"), sqlStep("CREATE CONSUMER b ON jobs"),
			sqlStep("CREATE QUEUE q "+tenantEvents),
		)
		rows := arrayValue(
			structValue(stringValue("u1"), bytesValue(3), stringValue("n1"), uint64Value(2), uint64Value(4), stringValue("MAX_DEFER")),
			structValue(stringValue("u2"), bytesValue(4), nullValue(), uint64Value(0), uint64Value(0), stringValue("TERM")),
		)
		counted(t, "the insertions", cl.emitIn(t, "acme",
			sqlStep("INSERT INTO dead_letters(a) (type, payload, _dead_letter_reason, _last_error, _deliver_count, _ordering_key, _headers) VALUES ('v1', X'01', 'MAX_DELIVER', 'gateway 502', 20, 'k1', MAP['h' => 'v']), ('v2', X'02', 'TERM', NULL, 1, NULL, MAP[])"),
			sqlStep("INSERT INTO dead_letters(a) (type, payload, _name, _redrive_count, _defer_count, _dead_letter_reason) SELECT u.t, u.p, u.n, u.r, u.d, u.reason FROM unnest($p1) AS u(t, p, n, r, d, reason)", rows),
			sqlStep("INSERT INTO dead_letters(public.a) (type, payload) VALUES ('d1', X'05')"),
			sqlStep("INSERT INTO dead_letters(q) (payload, type) VALUES (X'06', 'q1')"),
		), 2, 2, 1, 1)
		noHeaders := mapValue()
		cl.checkQueryIn(t, "acme", "SELECT "+insertedFacts+" FROM dead_letters(a) ORDER BY _seq", insertedFactsOf, []*osmiav1.Row{
			insertedFact("v1", 1, "k1", "", mapValue(stringValue("h"), stringValue("v")), "MAX_DELIVER", "gateway 502", 20, 0, 0),
			insertedFact("v2", 2, "", "", noHeaders, "TERM", "", 1, 0, 0),
			insertedFact("u1", 3, "", "n1", noHeaders, "MAX_DEFER", "", 1, 2, 4),
			insertedFact("u2", 4, "", "", noHeaders, "TERM", "", 1, 0, 0),
			insertedFact("d1", 5, "", "", noHeaders, "TERM", "", 1, 0, 0),
		}, true)
		cl.checkQueryIn(t, "acme", "SELECT type, ws FROM dead_letters(q)", []*osmiav1.Column{typeColumn[0], wsColumn}, []*osmiav1.Row{values(stringValue("q1"), stringValue("acme"))}, true)
		cl.checkQueryIn(t, "acme", "SELECT type FROM dead_letters(b)", typeColumn, nil, true)
		cl.checkQueryIn(t, "acme", "SELECT type FROM dead_letters(a) WHERE _ordering_key = 'k1'", typeColumn, typeRows("v1"), true)
		cl.checkQueryIn(t, "", "CROSS TENANT SELECT type FROM dead_letters(a) WHERE ws = 'acme' AND _ordering_key = 'k1'", typeColumn, typeRows("v1"), true)
		// The event ID differs from run to run, so the calls that hold it
		// are not recorded.
		ids := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: "SELECT _event_id FROM dead_letters(a) WHERE type = 'u1'", Tenant: tenantKey("acme")})
		if len(ids.GetRows()) != 1 {
			t.Fatalf("the read of the event ID of u1 gave %v, want one row", ids.GetRows())
		}
		u1 := ids.GetRows()[0].GetValues()[0]
		res := queryPageNotRecorded(t, cl, &osmiav1.QueryRequest{Sql: "SELECT type FROM dead_letters(a) WHERE _event_id = $id", Params: map[string]*osmiav1.Value{"id": u1}, Tenant: tenantKey("acme")})
		if len(res.GetRows()) != 1 || res.GetRows()[0].GetValues()[0].GetStringValue() != "u1" {
			t.Errorf("the read of u1 by its event ID = %v, want u1", res.GetRows())
		}
		cl.checkQueryIn(t, "acme", "SELECT type FROM jobs", typeColumn, nil, true)

		cl.emitIn(t, "acme", sqlStep("EMIT INTO jobs (type, payload) VALUES ('e1', X'07')"), sqlStep("EMIT INTO q (type, payload) VALUES ('e2', X'08')"))
		for _, target := range []string{"a", "b", "q"} {
			cs := g.consume(t, target)
			cs.credit(t, 10)
			if m := cs.next(t); typeOf(m) != "e1" && typeOf(m) != "e2" {
				t.Errorf("the first delivery of %s is %s, want the emitted event", target, typeOf(m))
			}
			cs.close(t)
		}
		counted(t, "the REDRIVE of v1", cl.emitIn(t, "acme", sqlStep("REDRIVE FROM dead_letters(a) WHERE type = 'v1'")), 1)
		cs := g.consume(t, "a")
		cs.credit(t, 10)
		if m := cs.next(t); typeOf(m) != "v1" || m.GetRedriveCount() != 1 || m.GetDeliverCount() != 1 || m.GetOrderingKey() != "k1" {
			t.Errorf("the delivery after the REDRIVE is %v, want v1 with its ordering key, its first delivery, and one redrive", m)
		}
	}))
}

// INSERT INTO dead_letters() checks its target, its columns, and the values
// of the system columns that it writes: the name of an object that is no
// Consumer and no Queue fails with OBJECT_NOT_FOUND, a request out of the
// partition of the events, a system column that the DB gives, a generated
// column, a column named twice, and ON CONFLICT with INVALID_REQUEST, an
// unknown column with OBJECT_NOT_FOUND, and a statement without the list of
// its columns with SQL_SYNTAX. A value of a system column out of its rules
// fails with INVALID_VALUE, and the columns of the events follow the rules
// of an EMIT. An error of one row of a VALUES of two rows, or of one element
// of an unnest, names the row by rowIndex. A failed statement leaves the DLQ
// as it was.
func TestInsertIntoDeadLettersChecksItsColumns(t *testing.T) {
	parallel(t)
	runScenario(t, dlqScenario(BatchOnly("the test checks the statements of one batch each, which does not depend on the send mode"), func(t *testing.T, c combination) {
		cl, _, _ := dlqServer(t, c)
		cl.execDDL(t,
			sqlStep(createTKString),
			sqlStep("CREATE STREAM jobs (ws tk_string, type STRING, n INT64, twice INT64 AS (n * 2) STORED, payload Nullable(BYTES), CHECK (n >= 0)) TENANT KEY (ws)"),
			sqlStep("CREATE CONSUMER w ON jobs"),
		)
		invalidRequest := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
		invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{}}
		for _, tc := range []struct {
			tenant, sql string
			params      []*osmiav1.Value
			want        failure
		}{
			{"acme", "INSERT INTO dead_letters(jobs) (type, n) VALUES ('x', 1)", nil, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.jobs"}}},
			{"", "INSERT INTO dead_letters(w) (type, n) VALUES ('x', 1)", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(public.w) VALUES ('x', 1)", nil, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX"}},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _seq) VALUES ('x', 1, 1)", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _event_id) VALUES ('x', 1, uuidv7())", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _emitted_at) VALUES ('x', 1, NOW())", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _visible_at) VALUES ('x', 1, NOW())", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _dead_lettered_at) VALUES ('x', 1, NOW())", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _caused_by) VALUES ('x', 1, ARRAY[])", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n, twice) VALUES ('x', 1, 2)", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n, n) VALUES ('x', 1, 2)", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n) VALUES ('x', 1) ON CONFLICT DO NOTHING", nil, invalidRequest},
			{"acme", "INSERT INTO dead_letters(w) (type, n, other) VALUES ('x', 1, 2)", nil, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND"}},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _headers) VALUES ('x', 1, NULL)", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _dead_letter_reason) VALUES ('x', 1, 'OTHER')", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _dead_letter_reason) VALUES ('x', 1, NULL)", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _last_error) VALUES ('x', 1, $p1)", []*osmiav1.Value{stringValue(strings.Repeat("e", 1025))}, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _deliver_count) VALUES ('x', 1, 0)", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _deliver_count) VALUES ('x', 1, NULL)", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _redrive_count) VALUES ('x', 1, NULL)", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _defer_count) VALUES ('x', 1, NULL)", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _dead_letter_reason) VALUES ('x', 1, 'MAX_DEFER')", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _dead_letter_reason, _defer_count) VALUES ('x', 1, 'TERM', 1), ('y', 2, 'MAX_DEFER', 0)", nil, atRow(invalidValue, 1)},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _deliver_count) SELECT u.t, u.n, u.d FROM unnest($p1) AS u(t, n, d)", []*osmiav1.Value{arrayValue(
				structValue(stringValue("x"), int64Value(1), uint64Value(1)), structValue(stringValue("y"), int64Value(2), uint64Value(0)),
			)}, atRow(invalidValue, 1)},
			{"acme", "INSERT INTO dead_letters(w) (type) VALUES ('x')", nil, failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.w", "column": "n"}}},
			{"acme", "INSERT INTO dead_letters(w) (type, n) VALUES ('x', -1)", nil, failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"objectType": "CONSUMER", "objectName": "public.w"}}},
			{"acme", "INSERT INTO dead_letters(w) (ws, type, n) VALUES ('beta', 'x', 1)", nil, failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}},
			{"acme", "INSERT INTO dead_letters(w) (type, n, payload) VALUES ('x', 1, $p1)", []*osmiav1.Value{bytesValue(make([]byte, 1<<20)...)}, failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "event"}}},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _ordering_key) VALUES ('x', 1, '')", nil, invalidValue},
			{"acme", "INSERT INTO dead_letters(w) (type, n, _name) VALUES ('x', 1, '')", nil, invalidValue},
		} {
			failsWithMeta(t, tc.sql, cl.executeTx(t, inTenant(tc.tenant, sqlStep(tc.sql, tc.params...))), tc.want)
		}
		cl.checkQueryIn(t, "acme", "SELECT type FROM dead_letters(w)", []*osmiav1.Column{{Name: "type", Type: "STRING"}}, nil, true)

		// Two events of the DLQ take one _name, and a generated column gets
		// the value of its expression.
		counted(t, "the insertions with one _name", cl.batchIn(t, "acme",
			sqlStep("INSERT INTO dead_letters(w) (type, n, _name) VALUES ('x', 1, 'same')"),
			sqlStep("INSERT INTO dead_letters(w) (type, n, _name) VALUES ('y', 2, 'same')"),
		), 1, 1)
		cl.checkQueryIn(t, "acme", "SELECT type, twice, _name FROM dead_letters(w) ORDER BY _seq",
			[]*osmiav1.Column{{Name: "type", Type: "STRING"}, {Name: "twice", Type: "INT64"}, streamColumns[5]},
			[]*osmiav1.Row{values(stringValue("x"), int64Value(2), stringValue("same")), values(stringValue("y"), int64Value(4), stringValue("same"))}, true)
	}))
}

// INSERT INTO dead_letters() keeps the DLQ within its dead_letter_max_size:
// an insertion over the limit deletes the oldest events of the DLQ.
func TestInsertIntoDeadLettersKeepsTheDLQWithinItsLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the events are near the limit of a request, which the JSON of the HTTP entry point makes larger"),
		config: AllConfigs(),
		send:   BatchOnly("the test sends one insertion in each batch, which does not depend on the send mode"),
		large:  true,
		run: func(t *testing.T, c combination) {
			cl, _, advance := dlqServer(t, c)
			cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs WITH (dead_letter_max_size = '1 MiB')"))
			for _, typ := range []string{"i1", "i2", "i3"} {
				advance(time.Second)
				counted(t, "the insertion of "+typ, cl.batch(t, sqlStep("INSERT INTO dead_letters(w) (type, payload) VALUES ($p1, $p2)", stringValue(typ), bytesValue(make([]byte, 400<<10)...))), 1)
			}
			cl.checkQueryIn(t, "", "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at", typeColumn, typeRows("i2", "i3"), true)
		},
	})
}

// RETURNING of INSERT INTO dead_letters() reads the columns of
// dead_letters(): in a batch and in the steps of CommitTx also the columns
// whose values the commit gives, _seq, _emitted_at, _visible_at,
// _dead_lettered_at, and _caused_by, as the DLQ then has them. A statement
// of an interactive transaction before CommitTx cannot read those, and
// fails with INVALID_REQUEST, while it reads the others.
func TestTheReturningOfInsertIntoDeadLettersReadsTheEvent(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		cl, _, _ := dlqServer(t, c)
		cl.execDDL(t, sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER w ON jobs"))
		const ret = " RETURNING type, _deliver_count, _seq, _dead_lettered_at = _emitted_at AS same, _caused_by"
		retCols := []*osmiav1.Column{typeColumn[0], deadLetterColumns[10], streamColumns[1], {Name: "same", Type: "BOOL"}, streamColumns[7]}

		res, err := rawTx(cl.db, t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO dead_letters(w) (type, _deliver_count) VALUES ('b1', 3), ('b2', 4)" + ret)}})
		if got := outcomeOf(t, "ExecuteTx", res, err); got.code != 0 {
			t.Fatalf("a batch of INSERT INTO dead_letters() ... RETURNING = %v, want its results", got)
		}
		checkResult(t, "the RETURNING of a batch", res.GetResults()[0], retCols, []*osmiav1.Row{
			values(stringValue("b1"), uint64Value(3), uint64Value(1), boolValue(true), arrayValue()),
			values(stringValue("b2"), uint64Value(4), uint64Value(2), boolValue(true), arrayValue()),
		}, true)

		tx := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "the RETURNING of a statement before CommitTx", tx.run(t, sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('i1') RETURNING type, _deliver_count")),
			retCols[:2], []*osmiav1.Row{values(stringValue("i1"), uint64Value(1))}, true)
		for _, col := range []string{"_seq", "_emitted_at", "_visible_at", "_dead_lettered_at", "_caused_by", "*"} {
			got, _ := tx.execute(t, sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('x') RETURNING "+col))
			wantError(t, "RETURNING "+col+" before CommitTx", got, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)
		}
		tx = cl.begin(t, &osmiav1.BeginTx{})
		tx.run(t, sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('i2')"))
		got, committed := tx.commitWithSteps(t, sqlStep("INSERT INTO dead_letters(w) (type) VALUES ('i3')"+ret))
		if got.code != 0 || len(committed.GetResults()) != 1 {
			t.Fatalf("CommitTx with INSERT INTO dead_letters() ... RETURNING = %v, want committed", got)
		}
		checkResult(t, "the RETURNING of a step of CommitTx", committed.GetResults()[0], retCols, []*osmiav1.Row{values(stringValue("i3"), uint64Value(1), uint64Value(4), boolValue(true), arrayValue())}, true)
		cl.checkQueryIn(t, "", "SELECT type, _seq FROM dead_letters(w) ORDER BY _seq", []*osmiav1.Column{typeColumn[0], streamColumns[1]},
			[]*osmiav1.Row{values(stringValue("b1"), uint64Value(1)), values(stringValue("b2"), uint64Value(2)), values(stringValue("i2"), uint64Value(3)), values(stringValue("i3"), uint64Value(4))}, true)
	}))
}

// dead_letter_max_size_per_tenant keeps the DLQ of each tenant within it on
// its own: an insertion over the limit deletes the oldest events of its
// tenant, and not the older event of another tenant. The events that a
// REDRIVE moved back count in the limit until they are settled, so an
// insertion that passes the limit with them deletes the oldest event of the
// DLQ of its tenant, and dead_letter_held_bytes of system.consumer_tenants
// and of system.consumer_stats shows the bytes that the limits count, while
// dead_letter_size_bytes shows the DLQ alone. An ALTER that sets a limit
// under the DLQ of a tenant deletes its oldest events after it.
func TestTheDLQOfEachTenantKeepsItsOwnLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the events are near the limit of a request, which the JSON of the HTTP entry point makes larger"),
		config: AllConfigs(),
		send:   BatchOnly("the test sends one insertion in each batch, which does not depend on the send mode"),
		large:  true,
		run: func(t *testing.T, c combination) {
			cl, _, advance := dlqServer(t, c)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM jobs "+tenantEvents),
				sqlStep("CREATE CONSUMER w ON jobs WITH (dead_letter_max_size_per_tenant = '1 MiB')"), sqlStep("CREATE CONSUMER later ON jobs"))
			insertInto := func(consumer, tenant, typ string) {
				t.Helper()
				advance(time.Second)
				counted(t, "the insertion of "+typ, cl.batchIn(t, tenant, sqlStep("INSERT INTO dead_letters("+consumer+") (type, payload) VALUES ($p1, $p2)", stringValue(typ), bytesValue(make([]byte, 400<<10)...))), 1)
			}
			insert := func(tenant, typ string) {
				t.Helper()
				insertInto("w", tenant, typ)
			}
			insert("beta", "b1")
			for _, typ := range []string{"a1", "a2", "a3"} {
				insert("acme", typ)
			}
			dlq := "SELECT type FROM dead_letters(w) ORDER BY _dead_lettered_at"
			cl.checkQueryIn(t, "acme", dlq, typeColumn, typeRows("a2", "a3"), true)
			cl.checkQueryIn(t, "beta", dlq, typeColumn, typeRows("b1"), true)

			counts := []*osmiav1.Column{{Name: "dead_letter_count", Type: "UINT64"}, {Type: "BOOL"}, {Type: "BOOL"}}
			tenant := "SELECT dead_letter_count, dead_letter_size_bytes > CAST(819200 AS UINT64), dead_letter_held_bytes = dead_letter_size_bytes FROM system.consumer_tenants WHERE consumer_name = 'w'"
			cl.checkQueryIn(t, "acme", tenant, counts, []*osmiav1.Row{values(uint64Value(2), boolValue(true), boolValue(true))}, true)
			counted(t, "the REDRIVE", cl.batchIn(t, "acme", sqlStep("REDRIVE FROM dead_letters(w)")), 2)
			held := "SELECT dead_letter_count, dead_letter_size_bytes = CAST(0 AS UINT64), dead_letter_held_bytes > CAST(819200 AS UINT64) AND dead_letter_held_bytes <= CAST(1048576 AS UINT64) FROM system.consumer_tenants WHERE consumer_name = 'w'"
			cl.checkQueryIn(t, "acme", held, counts, []*osmiav1.Row{values(uint64Value(0), boolValue(true), boolValue(true))}, true)

			insert("acme", "a4")
			cl.checkQueryIn(t, "acme", dlq, typeColumn, nil, true)
			cl.checkQueryIn(t, "acme", held, counts, []*osmiav1.Row{values(uint64Value(0), boolValue(true), boolValue(true))}, true)
			cl.checkQueryIn(t, "", "SELECT dead_letter_count, dead_letter_dropped_count, dead_letter_held_bytes > CAST(1228800 AS UINT64) FROM system.consumer_stats WHERE consumer_name = 'w'",
				[]*osmiav1.Column{{Name: "dead_letter_count", Type: "UINT64"}, {Name: "dead_letter_dropped_count", Type: "UINT64"}, {Type: "BOOL"}},
				[]*osmiav1.Row{values(uint64Value(1), uint64Value(2), boolValue(true))}, true)

			for _, typ := range []string{"l1", "l2", "l3"} {
				insertInto("later", "acme", typ)
			}
			cl.execDDL(t, sqlStep("ALTER CONSUMER later SET (dead_letter_max_size_per_tenant = '1 MiB')"))
			awaitRows(t, cl, "acme", "SELECT type FROM dead_letters(later) ORDER BY _dead_lettered_at", typeRows("l2", "l3"))
		},
	})
}
