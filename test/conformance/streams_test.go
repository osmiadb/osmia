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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
)

// The tests in this file create Streams, emit events with EMIT and with the
// structured emits of ExecuteTx, and read the events with FROM <stream> and
// the system views of the Streams. The values that the commit gives an
// event, its event_id, emitted_at, and visible_at, differ from run to run,
// so the calls that return them are not recorded, and the tests compare
// them within one run.

// streamColumns are the columns of the events of a Stream.
var streamColumns = []*osmiav1.Column{
	{Name: "event_id", Type: "UUID"},
	{Name: "seq", Type: "UINT64"},
	{Name: "emitted_at", Type: "TIMESTAMP"},
	{Name: "visible_at", Type: "TIMESTAMP"},
	{Name: "type", Type: "STRING"},
	{Name: "tenant", Type: "Nullable(STRING)"},
	{Name: "ordering_key", Type: "Nullable(STRING)"},
	{Name: "name", Type: "Nullable(STRING)"},
	{Name: "headers", Type: "JSON"},
	{Name: "payload", Type: "BYTES"},
}

// eventColumns are the columns of the events that do not differ from run to
// run, which the tests select.
const eventColumns = "seq, type, tenant, ordering_key, name, headers, payload"

// eventColumnsOf are the columns of a query of eventColumns.
var eventColumnsOf = []*osmiav1.Column{streamColumns[1], streamColumns[4], streamColumns[5], streamColumns[6], streamColumns[7], streamColumns[8], streamColumns[9]}

// event returns a row of eventColumns. tenant and orderingKey are empty for
// NULL.
func event(seq uint64, typ, tenant, orderingKey, headers string, payload ...byte) *osmiav1.Row {
	opt := func(s string) *osmiav1.Value {
		if s == "" {
			return nullValue()
		}
		return stringValue(s)
	}
	return values(uint64Value(seq), stringValue(typ), opt(tenant), opt(orderingKey), nullValue(), jsonValue(headers), bytesValue(payload...))
}

// sendNotRecorded sends req in the send mode of c, and returns the
// response. It fails the test when the transaction fails. It does not record
// the call: the response holds values that differ from run to run.
func (c *client) sendNotRecorded(t *testing.T, req *osmiav1.ExecuteTxRequest) *osmiav1.ExecuteTxResponse {
	t.Helper()
	res, err := c.send(t.Context(), req)
	if err != nil {
		t.Fatalf("ExecuteTx of %v: %v", req, err)
	}
	return res
}

// emitTx sends req in the send mode of c, and returns the response. It
// fails the test when the transaction fails. It records the outcome without
// the emits of the response: their values differ from run to run, and an
// interactive transaction gets the events of its EMITs in the answer to its
// commit, while a batch gets only those of its structured emits.
func (c *client) emitTx(t *testing.T, req *osmiav1.ExecuteTxRequest) *osmiav1.ExecuteTxResponse {
	t.Helper()
	res, err := c.send(t.Context(), req)
	var recorded proto.Message
	if err == nil {
		cp := proto.CloneOf(res)
		cp.Emits = nil
		recorded = cp
	}
	if got := record(t, "ExecuteTx", recorded, err); got.code != 0 {
		t.Fatalf("ExecuteTx of %v = %v, want its results", req, got)
	}
	return res
}

// emitIn runs the statements steps in one transaction with the tenant ID
// tenant, as emitTx does, and returns their results.
func (c *client) emitIn(t *testing.T, tenant string, steps ...*osmiav1.SqlStep) []*osmiav1.StepResult {
	t.Helper()
	return c.emitTx(t, inTenant(tenant, steps...)).GetResults()
}

// checkTx runs the query sql in one transaction with the tenant ID tenant,
// in the send mode of c, and fails the test when it does not return the
// columns columns and the rows want. A Query without a tenant ID reads the
// events of every tenant, and a transaction without one the events with no
// tenant, so the tests of the events check the two apart.
func (c *client) checkTx(t *testing.T, tenant, sql string, columns []*osmiav1.Column, want []*osmiav1.Row, ordered bool) {
	t.Helper()
	what := sql + " with the tenant " + strconv.Quote(tenant)
	checkResult(t, "ExecuteTx of "+what, c.batchIn(t, tenant, sqlStep(sql))[0], columns, want, ordered)
}

// queryNotRecorded runs the query sql with Query and the tenant ID tenant,
// and returns its rows. It fails the test when the query fails. It does not
// record the call.
func (c *client) queryNotRecorded(t *testing.T, tenant, sql string, params ...*osmiav1.Value) []*osmiav1.Row {
	t.Helper()
	stream, err := c.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: sql, Params: params, Tenant: tenant})
	if err != nil {
		t.Fatalf("Query of %s: %v", sql, err)
	}
	var rows []*osmiav1.Row
	for {
		part, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Query of %s: %v", sql, err)
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close the stream of Query: %v", err)
	}
	return rows
}

// streamsColumns are the columns of system.streams.
var streamsColumns = viewColumns(systemviews.Streams)

// streamRow returns a row of system.streams of the Stream public.name with
// no cron. A nil value is NULL.
func streamRow(name, retention string, maxAge, maxSize, maxSizePerTenant *osmiav1.Value, onFull string, events, size uint64, utilization *osmiav1.Value, unmatched uint64) *osmiav1.Row {
	orNull := func(v *osmiav1.Value) *osmiav1.Value {
		if v == nil {
			return nullValue()
		}
		return v
	}
	return values(stringValue("public"), stringValue(name), stringValue(retention), orNull(maxAge), orNull(maxSize), orNull(maxSizePerTenant), stringValue(onFull),
		nullValue(), stringValue("UTC"), nullValue(), nullValue(), nullValue(), uint64Value(0),
		uint64Value(events), uint64Value(size), orNull(utilization), uint64Value(unmatched))
}

// streamsQuery selects every column of system.streams but
// oldest_unmatched_age, which depends on the time of the statement.
const streamsQuery = "SELECT schema_name, stream_name, retention, max_age, max_size_bytes, max_size_per_tenant_bytes, on_full, cron, cron_time_zone, cron_next_at, cron_blocked_reason, cron_last_scheduled_at, cron_skipped_count, event_count, size_bytes, utilization_pct, unmatched_count FROM system.streams"

// CREATE STREAM creates a Stream with the default settings, or with the
// settings that it writes, and system.streams shows them. ALTER STREAM
// changes every setting but retention. A setting that a Stream does not
// have, a setting written twice, and NULL for on_full fail with
// INVALID_REQUEST, a literal of the wrong kind with TYPE_MISMATCH, and a
// value out of its range with INVALID_VALUE. A Stream shares the names of a
// namespace with the tables: CREATE of a used name fails with
// OBJECT_ALREADY_EXISTS, and a statement on a Stream that names a table, or
// on a table that names a Stream, fails with OBJECT_NOT_FOUND with the type
// of the object that it wanted. DROP SCHEMA fails with DEPENDENTS_EXIST
// while a Stream remains in the namespace, and CASCADE drops the Stream.
func TestCreateAlterAndDropStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM a"),
				sqlStep("CREATE STREAM b (retention = 'WORKQUEUE', max_age = '7 days', max_size = '10 GiB', max_size_per_tenant = '100 MiB', on_full = 'DROP_OLDEST')"),
				sqlStep("CREATE STREAM IF NOT EXISTS a (max_size = '1 KiB')"),
			)
			week := intervalValue(7*24*3600, 0)
			cl.checkBoth(t, streamsQuery+" ORDER BY stream_name", nil, streamsColumns[:17], []*osmiav1.Row{
				streamRow("a", "LIMITS", nil, nil, nil, "REJECT", 0, 0, nil, 0),
				streamRow("b", "WORKQUEUE", week, uint64Value(10<<30), uint64Value(100<<20), "DROP_OLDEST", 0, 0, float64Value(0), 0),
			}, true)
			cl.execDDL(t, sqlStep("ALTER STREAM b SET (max_age = NULL, max_size = '1 MiB', max_size_per_tenant = NULL, on_full = 'REJECT')"))
			cl.checkBoth(t, streamsQuery+" WHERE stream_name = 'b'", nil, streamsColumns[:17], []*osmiav1.Row{
				streamRow("b", "WORKQUEUE", nil, uint64Value(1<<20), nil, "REJECT", 0, 0, float64Value(0), 0),
			}, true)
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"ALTER STREAM b SET (retention = 'LIMITS')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (cron = '* * * * *')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (max_size = '2 MiB', max_size = '3 MiB')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (on_full = NULL)", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (max_size = '1023 KiB')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"CREATE STREAM c (max_age = '999 milliseconds')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"CREATE STREAM c (on_full = 'DROP_NEWEST')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"CREATE STREAM c (max_age = 5)", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf("CREATE STREAM c (max_age = 5)", "5")}}},
				{"CREATE STREAM a", failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "stream", "objectName": "public.a"}}},
				{"CREATE TABLE a (id INT64, PRIMARY KEY (id))", failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "table", "objectName": "public.a"}}},
				{"CREATE STREAM \"Bad\"", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"DROP TABLE a", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "table", "objectName": "public.a"}}},
				{"ALTER STREAM nope SET (max_size = NULL)", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "stream", "objectName": "public.nope"}}},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "stream", "objectName": "public.t"}}, sqlStep("CREATE STREAM t"))
			cl.execDDLFails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "stream", "objectName": "public.t"}}, sqlStep("DROP STREAM t"))
			notTable := failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "table", "objectName": "public.a"}}
			notStream := failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "stream", "objectName": "public.t"}}
			cl.fails(t, notTable, sqlStep("INSERT INTO a (id) VALUES (1)"))
			cl.fails(t, notTable, sqlStep("TRUNCATE TABLE a"))
			cl.fails(t, notStream, sqlStep("EMIT INTO t TYPE 'e' PAYLOAD X''"))
			cl.fails(t, notStream, sqlStep("TRUNCATE STREAM t"))
			cl.execDDL(t,
				sqlStep("DROP STREAM IF EXISTS nope"),
				sqlStep("DROP STREAM IF EXISTS t"),
				sqlStep("DROP STREAM a CASCADE"),
				sqlStep("CREATE SCHEMA s"),
				sqlStep("CREATE STREAM s.x"),
			)
			cl.execDDLFails(t, failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": "schema", "objectName": "s"}}, sqlStep("DROP SCHEMA s"))
			cl.emitIn(t, "", sqlStep("EMIT INTO s.x TYPE 'e' PAYLOAD X'00'"))
			cl.execDDL(t, sqlStep("DROP SCHEMA s CASCADE"), sqlStep("CREATE SCHEMA s"), sqlStep("CREATE STREAM s.x"))
			cl.checkBoth(t, "SELECT "+eventColumns+" FROM s.x", nil, eventColumnsOf, nil, false)
			cl.checkBoth(t, streamsQuery+" ORDER BY schema_name, stream_name", nil, streamsColumns[:17], []*osmiav1.Row{
				streamRow("b", "WORKQUEUE", nil, uint64Value(1<<20), nil, "REJECT", 0, 0, float64Value(0), 0),
				values(stringValue("s"), stringValue("x"), stringValue("LIMITS"), nullValue(), nullValue(), nullValue(), stringValue("REJECT"),
					nullValue(), stringValue("UTC"), nullValue(), nullValue(), nullValue(), uint64Value(0), uint64Value(0), uint64Value(0), nullValue(), uint64Value(0)),
			}, true)
		},
	})
}

// A structured emit and an EMIT with the same parts make the same event:
// the same type, tenant, ordering key, headers, and payload, and the same
// size in the counts of the Stream. The events of one Stream and one
// tenant get the sequence numbers in the order of the commits.
func TestAStructuredEmitAndAnEmitMakeTheSameEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("a structured emit is a field of a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM domain_events"))
			sql := "EMIT INTO domain_events TYPE 'invoice.paid' ORDERING KEY 'order:7' HEADERS ('traceparent' = ?, 'source' = 'billing') PAYLOAD ?"
			headers := map[string]string{"traceparent": "00-1", "source": "billing"}
			for _, tenant := range []string{"", "acme"} {
				cl.emitIn(t, tenant, sqlStep(sql, stringValue("00-1"), bytesValue('{', '}')))
				cl.emitTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenant, Emits: []*osmiav1.EmitMutation{{
					Stream: "domain_events", Type: "invoice.paid", OrderingKey: "order:7", Headers: headers, Payload: []byte("{}"),
				}}})
				cl.emitTx(t, &osmiav1.ExecuteTxRequest{Tenant: tenant, Emits: []*osmiav1.EmitMutation{{
					Stream: "public.domain_events", Type: "invoice.paid", Tenant: tenant, OrderingKey: "order:7", Headers: headers, Payload: []byte("{}"),
				}}})
				h := `{"source":"billing","traceparent":"00-1"}`
				cl.checkQueryIn(t, tenant, "SELECT "+eventColumns+" FROM domain_events ORDER BY seq", eventColumnsOf, []*osmiav1.Row{
					event(1, "invoice.paid", tenant, "order:7", h, '{', '}'),
					event(2, "invoice.paid", tenant, "order:7", h, '{', '}'),
					event(3, "invoice.paid", tenant, "order:7", h, '{', '}'),
				}, true)
			}
			// Each event counts its payload and the names and the values of
			// its headers: 2 + 11 + 4 + 6 + 7 bytes.
			cl.checkQueryIn(t, "", "SELECT tenant, event_count, size_bytes FROM system.stream_tenants", []*osmiav1.Column{
				{Name: "tenant", Type: "Nullable(STRING)"}, {Name: "event_count", Type: "UINT64"}, {Name: "size_bytes", Type: "UINT64"},
			}, []*osmiav1.Row{
				values(nullValue(), uint64Value(3), uint64Value(90)),
				values(stringValue("acme"), uint64Value(3), uint64Value(90)),
			}, false)
		},
	})
}

// The RETURNING of an EMIT in a batch, and the result of a structured emit,
// give the values that the commit gave the event: the same event_id, seq,
// emitted_at, and visible_at as a later read of the event. emitted_at and
// visible_at are the commit time. EMIT ... FROM emits one event for each
// row, in the order of ORDER BY, and returns them in that order.
func TestABatchReturnsTheValuesThatTheCommitGaveItsEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("an interactive transaction does not return seq, emitted_at, and visible_at before its commit"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE TABLE invoices (id INT64, due INT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO invoices (id, due) VALUES (1, 30), (2, 10), (3, 20)"))
			res := cl.sendNotRecorded(t, &osmiav1.ExecuteTxRequest{
				Statements: []*osmiav1.SqlStep{
					sqlStep("EMIT INTO ev TYPE 'one' PAYLOAD X'01' RETURNING *"),
					sqlStep("EMIT INTO ev TYPE 'invoice.due' PAYLOAD CAST(CAST(id AS STRING) AS BYTES) FROM invoices WHERE due > 5 ORDER BY due RETURNING seq, emitted_at = visible_at, seq * 10, payload"),
				},
				Emits: []*osmiav1.EmitMutation{{Stream: "ev", Type: "structured", Payload: []byte{2}}},
			})
			ret := res.GetResults()[0].GetRows()
			wantColumns := append(append([]*osmiav1.Column{}, streamColumns...), &osmiav1.Column{Name: "receipt", Type: "Nullable(STRING)"})
			checkRowSet(t, "the RETURNING of EMIT", ret.GetColumns(), nil, wantColumns, nil, true)
			read := cl.queryNotRecorded(t, "", "SELECT * FROM ev WHERE seq = 1")
			if len(ret.GetRows()) != 1 || len(read) != 1 || !proto.Equal(&osmiav1.Row{Values: ret.GetRows()[0].GetValues()[:10]}, read[0]) || !isNull(ret.GetRows()[0].GetValues()[10]) {
				t.Errorf("the RETURNING of EMIT gave %v, and a read of the event gives %v, want the same event and a NULL receipt", ret.GetRows(), read)
			}
			checkRowSet(t, "the RETURNING of EMIT ... FROM", nil, res.GetResults()[1].GetRows().GetRows(), nil, []*osmiav1.Row{
				values(uint64Value(2), boolValue(true), uint64Value(20), bytesValue('2')),
				values(uint64Value(3), boolValue(true), uint64Value(30), bytesValue('3')),
				values(uint64Value(4), boolValue(true), uint64Value(40), bytesValue('1')),
			}, true)
			emitted := res.GetEmits()
			read = cl.queryNotRecorded(t, "", "SELECT event_id, seq, emitted_at, visible_at FROM ev WHERE seq = 5")
			if len(emitted) != 1 || len(read) != 1 || emitted[0].GetEventId() != read[0].GetValues()[0].GetUuidValue() || emitted[0].GetSeq() != 5 ||
				!emitted[0].GetEmittedAt().AsTime().Equal(read[0].GetValues()[2].GetTimestampValue().AsTime()) ||
				!emitted[0].GetVisibleAt().AsTime().Equal(read[0].GetValues()[3].GetTimestampValue().AsTime()) {
				t.Errorf("the structured emit gave %v, and a read of the event gives %v, want the same event", emitted, read)
			}
			cl.checkBoth(t, "SELECT seq, type FROM ev WHERE emitted_at = visible_at ORDER BY seq", nil, []*osmiav1.Column{streamColumns[1], streamColumns[4]}, []*osmiav1.Row{
				values(uint64Value(1), stringValue("one")),
				values(uint64Value(2), stringValue("invoice.due")),
				values(uint64Value(3), stringValue("invoice.due")),
				values(uint64Value(4), stringValue("invoice.due")),
				values(uint64Value(5), stringValue("structured")),
			}, true)
		},
	})
}

// An interactive transaction returns the result of an EMIT before its
// commit, so its RETURNING cannot read seq, emitted_at, or visible_at: the
// statement fails with INVALID_REQUEST. It can read event_id. The answer to
// CommitTx gives each event of the transaction with the values that the
// commit gave it, in the order of the events.
func TestAnInteractiveTransactionGetsItsEventsInTheAnswerToCommit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev"))
		a := cl.begin(t, &osmiav1.BeginTx{})
		got, _ := a.execute(t, sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'00' RETURNING event_id, seq"))
		wantError(t, "RETURNING seq in an interactive transaction", got, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)
		stream, err := cl.db.Transaction(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := stream.Close(); err != nil {
				t.Error(err)
			}
		}()
		if answer, err := exchange(stream, beginMessage(&osmiav1.BeginTx{})); err != nil || answer.GetBegun() == nil {
			t.Fatalf("BeginTx = %v, %v", answer, err)
		}
		var ids []string
		for _, typ := range []string{"first", "second"} {
			answer, err := exchange(stream, executeMessage(sqlStep("EMIT INTO ev TYPE '"+typ+"' PAYLOAD X'00' RETURNING event_id")))
			if err != nil {
				t.Fatalf("EMIT RETURNING event_id: %v", err)
			}
			ids = append(ids, answer.GetStep().GetRows().GetRows()[0].GetValues()[0].GetUuidValue())
		}
		answer, err := exchange(stream, commitMessage)
		if err != nil {
			t.Fatalf("CommitTx: %v", err)
		}
		emits := answer.GetCommitted().GetEmits()
		read := cl.queryNotRecorded(t, "", "SELECT event_id, seq, emitted_at, visible_at FROM ev ORDER BY seq")
		if len(emits) != 2 || len(read) != 2 {
			t.Fatalf("the commit gave %v, and the stream has %v, want two events", emits, read)
		}
		for i, e := range emits {
			r := read[i].GetValues()
			if e.GetEventId() != ids[i] || e.GetEventId() != r[0].GetUuidValue() || e.GetSeq() != r[1].GetUint64Value() ||
				!e.GetEmittedAt().AsTime().Equal(r[2].GetTimestampValue().AsTime()) || !e.GetVisibleAt().AsTime().Equal(r[3].GetTimestampValue().AsTime()) {
				t.Errorf("the commit gave the event %v, the statement returned the ID %s, and the stream has %v, want the same event", e, ids[i], r)
			}
		}
	}))
}

// The events of a transaction show in no read of the transaction: they
// commit with the transaction, which gives them their seq. TRUNCATE STREAM
// and PURGE TENANT take effect at the commit too.
func TestTheOperationsOnAStreamShowInNoReadOfTheirTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			countOf := []*osmiav1.Column{{Type: "INT64"}}
			results := cl.emitIn(t, "",
				sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'00'"),
				sqlStep("SELECT count(*) FROM ev"),
			)
			checkResult(t, "a read after an EMIT of its transaction", results[1], countOf, []*osmiav1.Row{values(int64Value(0))}, true)
			cl.checkBoth(t, "SELECT count(*) FROM ev", nil, countOf, []*osmiav1.Row{values(int64Value(1))}, true)
			results = cl.batch(t,
				sqlStep("TRUNCATE STREAM ev"),
				sqlStep("SELECT count(*) FROM ev"),
			)
			checkResult(t, "a read after a TRUNCATE STREAM of its transaction", results[1], countOf, []*osmiav1.Row{values(int64Value(1))}, true)
			cl.checkBoth(t, "SELECT count(*) FROM ev", nil, countOf, []*osmiav1.Row{values(int64Value(0))}, true)
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'00'"))
			results = cl.batchIn(t, "acme",
				sqlStep("PURGE TENANT 'acme'"),
				sqlStep("SELECT count(*) FROM ev"),
			)
			checkResult(t, "a read after a PURGE TENANT of its transaction", results[1], countOf, []*osmiav1.Row{values(int64Value(1))}, true)
			cl.checkIn(t, "acme", "SELECT count(*) FROM ev", countOf, []*osmiav1.Row{values(int64Value(0))}, true)
		},
	})
}

// A request with an idempotency key whose record is valid gets the first
// response with replayed: the results of its EMITs and of its structured
// emits, with the values that the first commit gave the events, and the
// events are in the Stream once. An interactive transaction with the key
// gets the events of its first commit.
func TestAnIdempotencyKeyReplaysTheEventsOfTheFirstCommit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the batch has structured emits, and the test sends its interactive transactions itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			req := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "emit-1",
				Statements:     []*osmiav1.SqlStep{sqlStep("EMIT INTO ev TYPE 'sql' PAYLOAD X'01' RETURNING event_id, seq, emitted_at")},
				Emits:          []*osmiav1.EmitMutation{{Stream: "ev", Type: "structured", Payload: []byte{2}}},
			}
			first := cl.sendNotRecorded(t, req)
			second := cl.sendNotRecorded(t, req)
			if !second.GetReplayed() {
				t.Errorf("the second request = %v, want replayed", second)
			}
			second.Replayed = false
			if !proto.Equal(first, second) {
				t.Errorf("the second request = %v, want the first response %v", second, first)
			}
			cl.checkBoth(t, "SELECT seq, type FROM ev ORDER BY seq", nil, []*osmiav1.Column{streamColumns[1], streamColumns[4]}, []*osmiav1.Row{
				values(uint64Value(1), stringValue("sql")),
				values(uint64Value(2), stringValue("structured")),
			}, true)
			if c.entryPoint != entryGRPC {
				return
			}
			var answers []*osmiav1.CommitTxResult
			for range 2 {
				stream, err := cl.db.Transaction(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				answer, err := exchange(stream, beginMessage(&osmiav1.BeginTx{IdempotencyKey: "emit-2"}))
				if err != nil {
					t.Fatal(err)
				}
				if answer.GetBegun() != nil {
					if _, err := exchange(stream, executeMessage(sqlStep("EMIT INTO ev TYPE 'interactive' PAYLOAD X'03'"))); err != nil {
						t.Fatal(err)
					}
					if answer, err = exchange(stream, commitMessage); err != nil {
						t.Fatal(err)
					}
				}
				answers = append(answers, answer.GetCommitted())
				if err := stream.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if len(answers[0].GetEmits()) != 1 || answers[0].GetEmits()[0].GetSeq() != 3 || !answers[1].GetReplayed() || !proto.Equal(answers[0].GetEmits()[0], answers[1].GetEmits()[0]) {
				t.Errorf("the commits of the interactive transactions gave %v, want the event 3, and then the same event with replayed", answers)
			}
		},
	})
}

// The parts of an event follow their rules. TYPE has 1 to 255 bytes of at
// most 16 segments of the lower case letters, the digits, '_', and '-', and
// does not begin with '_'. A header has a name of 1 to 64 bytes of the same
// characters that does not begin with '_', and a STRING value, at most 64
// headers have at most 16 KiB, and two headers of one name fail with
// INVALID_REQUEST. An ordering key has 1 to 255 bytes and no control
// character, and NULL stands for none. PAYLOAD is not NULL, and the payload
// and the headers have at most 1 MiB. A transaction with a tenant ID emits
// the events of its tenant, and one without a tenant ID the events with no
// tenant.
func TestAnEmitChecksThePartsOfItsEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			invalidRequest := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			emit := func(clauses string) string { return "EMIT INTO ev " + clauses }
			manyHeaders := make([]string, 65)
			for i := range manyHeaders {
				manyHeaders[i] = "'h" + string(rune('a'+i/26)) + string(rune('a'+i%26)) + "' = 'v'"
			}
			for _, f := range []struct {
				sql    string
				params []*osmiav1.Value
				want   failure
			}{
				{emit("TYPE NULL PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE '' PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE '_db' PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'a..b' PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'Upper' PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE ? PAYLOAD X''"), []*osmiav1.Value{stringValue(strings.Repeat("a", 256))}, invalidValue},
				{emit("TYPE ? PAYLOAD X''"), []*osmiav1.Value{stringValue(strings.Repeat("a.", 16) + "a")}, invalidValue},
				{emit("TYPE 'e' PAYLOAD NULL"), nil, invalidValue},
				{emit("TYPE 'e' ORDERING KEY '' PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'e' ORDERING KEY ? PAYLOAD X''"), []*osmiav1.Value{stringValue("a\nb")}, invalidValue},
				{emit("TYPE 'e' ORDERING KEY ? PAYLOAD X''"), []*osmiav1.Value{stringValue(strings.Repeat("k", 256))}, invalidValue},
				{emit("TYPE 'e' HEADERS ('_db' = 'v') PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'e' HEADERS ('Upper' = 'v') PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'e' HEADERS ('' = 'v') PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'e' HEADERS ('h' = NULL) PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'e' HEADERS (? = 'v') PAYLOAD X''"), nil, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": sqlOffsetOf(emit("TYPE 'e' HEADERS (? = 'v') PAYLOAD X''"), "?")}}},
				{emit("TYPE 'e' HEADERS ('h' = 'a', 'h' = 'b') PAYLOAD X''"), nil, invalidRequest},
				{emit("TYPE 'e' HEADERS (" + strings.Join(manyHeaders, ", ") + ") PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'e' HEADERS ('h' = ?) PAYLOAD X''"), []*osmiav1.Value{stringValue(strings.Repeat("v", 16<<10))}, invalidValue},
				{emit("TYPE 'e' HEADERS ('" + strings.Repeat("h", 65) + "' = 'v') PAYLOAD X''"), nil, invalidValue},
				{emit("TYPE 'e' HEADERS ('h' = 5) PAYLOAD X''"), nil, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(emit("TYPE 'e' HEADERS ('h' = 5) PAYLOAD X''"), "5")}}},
				{emit("TYPE 'e' PAYLOAD JSON '{}'"), nil, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(emit("TYPE 'e' PAYLOAD JSON '{}'"), "JSON")}}},
				{emit("TYPE 'e' TENANT 'acme' PAYLOAD X''"), nil, invalidRequest},
			} {
				cl.fails(t, f.want, sqlStep(f.sql, f.params...))
			}
			mismatch := failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}
			cl.failsIn(t, "acme", mismatch, sqlStep("EMIT INTO ev TYPE 'e' TENANT 'other' PAYLOAD X''"))
			cl.emitIn(t, "acme",
				sqlStep("EMIT INTO ev TYPE 'e' TENANT 'acme' PAYLOAD X'01'"),
				sqlStep("EMIT INTO ev TYPE 'e' TENANT NULL ORDERING KEY NULL PAYLOAD X'02'"),
			)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'a.b-c_d.e9' TENANT NULL ORDERING KEY 'k:1' HEADERS ('trace-id_2' = '') PAYLOAD X'03'"))
			cl.checkQueryIn(t, "", "SELECT "+eventColumns+" FROM ev ORDER BY tenant NULLS FIRST, seq", eventColumnsOf, []*osmiav1.Row{
				event(1, "a.b-c_d.e9", "", "k:1", `{"trace-id_2":""}`, 3),
				event(1, "e", "acme", "", "{}", 1),
				event(2, "e", "acme", "", "{}", 2),
			}, true)
		},
	})
}

// The payload and the headers of an event have at most 1 MiB: an event of
// 1 MiB commits, and one of 1 byte more fails with SIZE_LIMIT_EXCEEDED.
func TestAnEventHasAtMostOneMebibyte(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			payload := make([]byte, 1<<20-2)
			sql := "EMIT INTO ev TYPE 'e' HEADERS ('h' = 'v') PAYLOAD ?"
			cl.emitIn(t, "", sqlStep(sql, bytesValue(payload...)))
			cl.fails(t, failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "event"}}, sqlStep(sql, bytesValue(append(payload, 0)...)))
		},
	})
}

// A structured emit follows the rules of an EMIT, and its error has the
// index of the emit in emitIndex. A batch can have emits and no statement.
// A batch that sends DDL cannot have a structured emit. A name of a Stream
// that names no Stream fails with OBJECT_NOT_FOUND.
func TestAStructuredEmitChecksItsEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("a structured emit is a field of a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			ok := &osmiav1.EmitMutation{Stream: "ev", Type: "e"}
			for _, f := range []struct {
				name   string
				tenant string
				emit   *osmiav1.EmitMutation
				want   failure
			}{
				{"an empty type", "", &osmiav1.EmitMutation{Stream: "ev"}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"a header of the DB", "", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Headers: map[string]string{"_x": "v"}}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"a tenant without a tenant ID", "", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Tenant: "acme"}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"another tenant", "acme", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Tenant: "other"}, failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}},
				{"a tenant ID that breaks its rule", "acme", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Tenant: "a b"}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"a name without a visibility", "", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Name: "n"}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"a table", "", &osmiav1.EmitMutation{Stream: "t", Type: "e"}, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "stream", "objectName": "public.t"}}},
				{"a namespace that does not exist", "", &osmiav1.EmitMutation{Stream: "nope.ev", Type: "e"}, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "schema", "objectName": "nope"}}},
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: f.tenant, Emits: []*osmiav1.EmitMutation{ok, f.emit}})
				f.want.metadata = withField(f.want.metadata, "emitIndex", "1")
				checkFailure(t, "a structured emit with "+f.name, got, f.want)
			}
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))")}, Emits: []*osmiav1.EmitMutation{ok}})
			checkFailure(t, "a structured emit with DDL", got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{"emitIndex": "0"}})
			cl.emitTx(t, &osmiav1.ExecuteTxRequest{Emits: []*osmiav1.EmitMutation{ok, ok}})
			cl.checkBoth(t, "SELECT count(*) FROM ev", nil, []*osmiav1.Column{{Type: "INT64"}}, []*osmiav1.Row{values(int64Value(2))}, true)
		},
	})
}

// sqlOffsetOf returns the offset of the first part of sql in sql, as the
// metadata sqlOffset has it.
func sqlOffsetOf(sql, part string) string { return strconv.Itoa(strings.Index(sql, part)) }

// withField returns m with the field name set to value.
func withField(m map[string]string, name, value string) map[string]string {
	out := map[string]string{name: value}
	for k, v := range m {
		out[k] = v
	}
	return out
}

// The features of the events that a later version builds fail with
// UNIMPLEMENTED and no reason: VISIBLE AT, VISIBLE AFTER, the visibility of
// a structured emit, CANCEL, and scheduled_events().
func TestTheEventsThatAreNotVisibleYetAreNotBuilt(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("a structured emit is a field of a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			for _, sql := range []string{
				"EMIT INTO ev TYPE 'e' PAYLOAD X'' VISIBLE AT NOW()",
				"EMIT INTO ev TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 minute' NAMED 'n'",
				"CANCEL 'r'",
				"SELECT * FROM scheduled_events(ev)",
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Statements: []*osmiav1.SqlStep{sqlStep(sql)}})
				if got.code != connect.CodeUnimplemented || got.reason != "" {
					t.Errorf("ExecuteTx of %s = %v, want UNIMPLEMENTED with no reason", sql, got)
				}
			}
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Emits: []*osmiav1.EmitMutation{{Stream: "ev", Type: "e", Visibility: &osmiav1.EmitMutation_VisibleAfter{VisibleAfter: durationpb.New(time.Minute)}}}})
			if got.code != connect.CodeUnimplemented || got.reason != "" {
				t.Errorf("a structured emit with a visibility = %v, want UNIMPLEMENTED with no reason", got)
			}
		},
	})
}

// The size limits of a Stream bound the bytes of its events. With on_full
// 'REJECT', the commit of an EMIT whose event does not fit in max_size fails
// with STREAM_FULL, and one whose event does not fit in max_size_per_tenant
// with TENANT_QUOTA_EXCEEDED: only the tenant at its limit is refused. With
// 'DROP_OLDEST', the oldest events make room for the new one. The events
// with no tenant have no limit of a tenant.
func TestTheSizeLimitsOfAStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM full (max_size = '1 MiB')"),
				sqlStep("CREATE STREAM dropping (max_size = '1 MiB', on_full = 'DROP_OLDEST')"),
				sqlStep("CREATE STREAM quota (max_size_per_tenant = '1 MiB')"),
				sqlStep("CREATE STREAM quota_dropping (max_size_per_tenant = '1 MiB', on_full = 'DROP_OLDEST')"),
			)
			payload := bytesValue(make([]byte, 600<<10)...)
			emit := func(stream, typ string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO "+stream+" TYPE '"+typ+"' PAYLOAD ?", payload)
			}
			cl.emitIn(t, "", emit("full", "first"))
			// The commit decides the limits, so the error has no stepIndex.
			checkFailure(t, "an EMIT over max_size", cl.executeTx(t, inTenant("", emit("full", "second"))), failure{code: connect.CodeResourceExhausted, reason: "STREAM_FULL"})
			for _, typ := range []string{"first", "second", "third"} {
				cl.emitIn(t, "", emit("dropping", typ))
			}
			for _, tenant := range []string{"", "acme"} {
				cl.emitIn(t, tenant, emit("quota", "first"))
				cl.emitIn(t, tenant, emit("quota_dropping", "first"))
				cl.emitIn(t, tenant, emit("quota_dropping", "second"))
			}
			checkFailure(t, "an EMIT over max_size_per_tenant", cl.executeTx(t, inTenant("acme", emit("quota", "second"))), failure{code: connect.CodeResourceExhausted, reason: "TENANT_QUOTA_EXCEEDED"})
			cl.emitIn(t, "", emit("quota", "second"))
			cl.emitIn(t, "beta", emit("quota", "first"))
			typed := []*osmiav1.Column{{Name: "tenant", Type: "Nullable(STRING)"}, {Name: "type", Type: "STRING"}}
			for _, w := range []struct {
				stream string
				want   []*osmiav1.Row
			}{
				{"full", []*osmiav1.Row{values(nullValue(), stringValue("first"))}},
				{"dropping", []*osmiav1.Row{values(nullValue(), stringValue("third"))}},
				{"quota", []*osmiav1.Row{
					values(nullValue(), stringValue("first")), values(nullValue(), stringValue("second")),
					values(stringValue("acme"), stringValue("first")), values(stringValue("beta"), stringValue("first")),
				}},
				{"quota_dropping", []*osmiav1.Row{
					values(nullValue(), stringValue("first")), values(nullValue(), stringValue("second")),
					values(stringValue("acme"), stringValue("second")),
				}},
			} {
				cl.checkQueryIn(t, "", "SELECT tenant, type FROM "+w.stream+" ORDER BY tenant NULLS FIRST, type", typed, w.want, true)
			}
			cl.checkQueryIn(t, "", "SELECT stream_name, event_count, size_bytes, utilization_pct FROM system.streams WHERE stream_name IN ('full', 'dropping') ORDER BY stream_name", []*osmiav1.Column{
				{Name: "stream_name", Type: "STRING"}, {Name: "event_count", Type: "UINT64"}, {Name: "size_bytes", Type: "UINT64"}, {Name: "utilization_pct", Type: "Nullable(FLOAT64)"},
			}, []*osmiav1.Row{
				values(stringValue("dropping"), uint64Value(1), uint64Value(600<<10), float64Value(600.0/1024*100)),
				values(stringValue("full"), uint64Value(1), uint64Value(600<<10), float64Value(600.0/1024*100)),
			}, true)
			cl.checkQueryIn(t, "", "SELECT tenant, event_count, utilization_pct FROM system.stream_tenants WHERE stream_name = 'quota' ORDER BY tenant NULLS FIRST", []*osmiav1.Column{
				{Name: "tenant", Type: "Nullable(STRING)"}, {Name: "event_count", Type: "UINT64"}, {Name: "utilization_pct", Type: "Nullable(FLOAT64)"},
			}, []*osmiav1.Row{
				values(nullValue(), uint64Value(2), nullValue()),
				values(stringValue("acme"), uint64Value(1), float64Value(600.0/1024*100)),
				values(stringValue("beta"), uint64Value(1), float64Value(600.0/1024*100)),
			}, true)
		},
	})
}

// A Stream keeps an event for max_age after it became visible. The next
// pass of the expiry deletes it then, and so does the next EMIT to the
// Stream. The tests move the virtual clock of a server in memory, and the
// clock of the operating system of a server on a disk.
func TestMaxAgeDeletesTheEventsThatAreTooOld(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the test moves the clock between its transactions, and reads the events with Query"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (max_age = '10 seconds')"), sqlStep("CREATE STREAM kept"))
			advance := stopClock(t, c.configuration, cl, control)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'old' PAYLOAD X''"), sqlStep("EMIT INTO kept TYPE 'old' PAYLOAD X''"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev TYPE 'old' PAYLOAD X''"))
			typed := []*osmiav1.Column{{Name: "tenant", Type: "Nullable(STRING)"}, {Name: "type", Type: "STRING"}}
			advance(9 * time.Second)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'new' PAYLOAD X''"))
			cl.checkQueryIn(t, "", "SELECT tenant, type FROM ev ORDER BY tenant NULLS FIRST, type", typed, []*osmiav1.Row{
				values(nullValue(), stringValue("new")), values(nullValue(), stringValue("old")), values(stringValue("acme"), stringValue("old")),
			}, true)
			advance(time.Second)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'newer' PAYLOAD X''"))
			want := []*osmiav1.Row{values(nullValue(), stringValue("new")), values(nullValue(), stringValue("newer"))}
			if c.configuration == configInMemory {
				cl.checkQueryIn(t, "", "SELECT tenant, type FROM ev ORDER BY tenant NULLS FIRST, type", typed, want, true)
			} else {
				awaitRows(t, cl, "SELECT tenant, type FROM ev ORDER BY tenant NULLS FIRST, type", want)
			}
			cl.checkQueryIn(t, "", "SELECT tenant, type FROM kept", typed, []*osmiav1.Row{values(nullValue(), stringValue("old"))}, true)
		},
	})
}

// streamPatience is how long a test waits for a pass of the expiry of the
// events, which runs on a timer of the server.
const streamPatience = 30 * time.Second

// awaitRows waits until the query sql gives the rows want, and fails the
// test when it does not give them within streamPatience. It does not record
// the calls.
func awaitRows(t *testing.T, cl *client, sql string, want []*osmiav1.Row) {
	t.Helper()
	deadline := osClock.Now().Add(streamPatience)
	for {
		got := cl.queryNotRecorded(t, "", sql)
		if slices.EqualFunc(got, want, func(a, b *osmiav1.Row) bool { return proto.Equal(a, b) }) {
			return
		}
		if osClock.Now().After(deadline) {
			t.Fatalf("%s gives %v after %s, want %v", sql, got, streamPatience, want)
		}
		pause(t, 50*time.Millisecond)
	}
}

// The events that a statement reads depend on the tenant ID of its
// transaction: a transaction with a tenant ID reads the events of its
// tenant, a transaction without one the events with no tenant, and a Query
// without one the events of every tenant, or of one tenant when WHERE has
// tenant IS NULL or tenant = <value>. Conditions on seq and emitted_at give
// the same rows as on any column. A statement reads a Stream with tables:
// in subqueries, with EXISTS, and with the functions of JSON on its
// payload and headers. A 'WORKQUEUE' Stream shows its events, which no
// Consumer consumed.
func TestReadTheEventsOfAStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM ev"),
				sqlStep("CREATE STREAM jobs (retention = 'WORKQUEUE')"),
				sqlStep("CREATE TABLE invoices (id INT64, status STRING, PRIMARY KEY (id))"),
			)
			cl.batch(t, sqlStep("INSERT INTO invoices (id, status) VALUES (1, 'PAID'), (2, 'UNPAID'), (3, 'VOID')"))
			cl.emitIn(t, "",
				sqlStep(`EMIT INTO ev TYPE 'invoice.paid' HEADERS ('source' = 'billing') PAYLOAD CAST('{"invoice_id":1}' AS BYTES)`),
				sqlStep(`EMIT INTO ev TYPE 'invoice.created' PAYLOAD CAST('{"invoice_id":2}' AS BYTES)`),
				sqlStep("EMIT INTO jobs TYPE 'job' PAYLOAD X'00'"),
			)
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev TYPE 'a.one' PAYLOAD X'01'"), sqlStep("EMIT INTO ev TYPE 'a.two' PAYLOAD X'02'"))
			cl.emitIn(t, "beta", sqlStep("EMIT INTO ev TYPE 'b.one' PAYLOAD X'03'"))
			seqType := []*osmiav1.Column{streamColumns[1], streamColumns[4]}
			cl.checkTx(t, "", "SELECT seq, type FROM ev ORDER BY seq", seqType, []*osmiav1.Row{
				values(uint64Value(1), stringValue("invoice.paid")), values(uint64Value(2), stringValue("invoice.created")),
			}, true)
			cl.checkIn(t, "acme", "SELECT seq, type FROM ev ORDER BY seq", seqType, []*osmiav1.Row{
				values(uint64Value(1), stringValue("a.one")), values(uint64Value(2), stringValue("a.two")),
			}, true)
			tenantType := []*osmiav1.Column{streamColumns[5], streamColumns[4]}
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
				want   []*osmiav1.Row
			}{
				{"SELECT tenant, type FROM ev", nil, []*osmiav1.Row{
					values(nullValue(), stringValue("invoice.created")), values(nullValue(), stringValue("invoice.paid")),
					values(stringValue("acme"), stringValue("a.one")), values(stringValue("acme"), stringValue("a.two")), values(stringValue("beta"), stringValue("b.one")),
				}},
				{"SELECT tenant, type FROM ev WHERE tenant IS NULL", nil, []*osmiav1.Row{
					values(nullValue(), stringValue("invoice.created")), values(nullValue(), stringValue("invoice.paid")),
				}},
				{"SELECT tenant, type FROM ev WHERE tenant = 'acme' AND seq > 1", nil, []*osmiav1.Row{values(stringValue("acme"), stringValue("a.two"))}},
				{"SELECT tenant, type FROM ev WHERE tenant = ?", []*osmiav1.Value{stringValue("beta")}, []*osmiav1.Row{values(stringValue("beta"), stringValue("b.one"))}},
				{"SELECT tenant, type FROM ev WHERE tenant = ?", []*osmiav1.Value{stringValue("a b")}, nil},
				{"SELECT tenant, type FROM ev WHERE seq >= 2", nil, []*osmiav1.Row{values(nullValue(), stringValue("invoice.created")), values(stringValue("acme"), stringValue("a.two"))}},
			} {
				cl.checkQueryParamsIn(t, "", q.sql+" ORDER BY tenant NULLS FIRST, type", q.params, tenantType, q.want, true)
			}
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"SELECT seq, type FROM ev WHERE seq >= 2 ORDER BY seq", []*osmiav1.Row{values(uint64Value(2), stringValue("invoice.created"))}},
				{"SELECT seq, type FROM ev WHERE seq > 1 AND seq <= 1 ORDER BY seq", nil},
				{"SELECT seq, type FROM ev WHERE seq BETWEEN 1 AND 1 ORDER BY seq", []*osmiav1.Row{values(uint64Value(1), stringValue("invoice.paid"))}},
				{"SELECT seq, type FROM ev WHERE seq < 0 OR type = 'invoice.paid' ORDER BY seq", []*osmiav1.Row{values(uint64Value(1), stringValue("invoice.paid"))}},
				{"SELECT seq, type FROM ev WHERE emitted_at <= NOW() AND emitted_at = visible_at ORDER BY seq", []*osmiav1.Row{
					values(uint64Value(1), stringValue("invoice.paid")), values(uint64Value(2), stringValue("invoice.created")),
				}},
				{"SELECT seq, type FROM ev WHERE emitted_at > NOW() ORDER BY seq", nil},
				{"SELECT seq, type FROM ev WHERE tenant = 'acme' ORDER BY seq", nil},
			} {
				cl.checkTx(t, "", q.sql, seqType, q.want, true)
			}
			cl.checkIn(t, "acme", "SELECT seq, type FROM ev WHERE seq >= 2 AND emitted_at <= NOW()", seqType, []*osmiav1.Row{values(uint64Value(2), stringValue("a.two"))}, true)
			// The read of every tenant in a Query evaluates the term on tenant
			// first, so the payloads of the tenants, which are no JSON, are
			// not cast.
			joined := `SELECT e.seq, e.type, (SELECT i.status FROM invoices AS i WHERE i.id = CAST(json_value(CAST(e.payload AS JSON), '$.invoice_id') AS INT64)) AS status
				FROM ev AS e
				WHERE e.tenant IS NULL AND EXISTS (SELECT 1 FROM invoices AS i WHERE i.id = CAST(json_value(CAST(e.payload AS JSON), '$.invoice_id') AS INT64))
				ORDER BY e.seq`
			joinedColumns := []*osmiav1.Column{streamColumns[1], streamColumns[4], {Name: "status", Type: "Nullable(STRING)"}}
			joinedRows := []*osmiav1.Row{
				values(uint64Value(1), stringValue("invoice.paid"), stringValue("PAID")),
				values(uint64Value(2), stringValue("invoice.created"), stringValue("UNPAID")),
			}
			cl.checkTx(t, "", joined, joinedColumns, joinedRows, true)
			cl.checkQueryIn(t, "", joined, joinedColumns, joinedRows, true)
			cl.checkTx(t, "", "SELECT id, (SELECT count(*) FROM ev WHERE headers->>'source' = 'billing') AS n FROM invoices WHERE id = 1",
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "n", Type: "Nullable(INT64)"}}, []*osmiav1.Row{values(int64Value(1), int64Value(1))}, true)
			cl.checkTx(t, "", "SELECT type FROM jobs", []*osmiav1.Column{streamColumns[4]}, []*osmiav1.Row{values(stringValue("job"))}, true)
		},
	})
}

// streamRead returns the row of EXPLAIN of a read of the Stream public.name
// by the path path, whose range the columns cols narrow.
func streamRead(path, name string, cols ...string) *osmiav1.Row {
	names := make([]*osmiav1.Value, len(cols))
	for i, c := range cols {
		names[i] = stringValue(c)
	}
	return values(stringValue("STREAM"), stringValue("public"), stringValue(name), nullValue(), nullValue(), arrayValue(names...), arrayValue(), stringValue(path))
}

// EXPLAIN shows a row for each read of a Stream, with no key: the columns
// of seq, emitted_at, and tenant that narrow its range. A condition on seq
// narrows a read of one tenant, and one on emitted_at narrows it when none
// on seq does. A Query without a tenant ID reads the events of every
// tenant, which a condition narrows only with a condition on tenant. The
// tenant ID of a transaction narrows no column. An EMIT ... FROM shows the
// reads of its query.
func TestExplainShowsTheReadsOfAStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE TABLE invoices (id INT64, PRIMARY KEY (id))"))
			for _, tenant := range []string{"", "acme"} {
				for _, q := range []struct {
					sql  string
					want []*osmiav1.Row
				}{
					{"EXPLAIN SELECT * FROM ev WHERE seq >= 2", []*osmiav1.Row{streamRead("ev", "ev", "seq")}},
					{"EXPLAIN SELECT * FROM ev AS e WHERE e.emitted_at < NOW()", []*osmiav1.Row{streamRead("e", "ev", "emitted_at")}},
					{"EXPLAIN SELECT * FROM ev WHERE emitted_at < NOW() AND seq BETWEEN 1 AND 3", []*osmiav1.Row{streamRead("ev", "ev", "seq")}},
					{"EXPLAIN SELECT * FROM ev WHERE type = 'x' OR seq = 1", []*osmiav1.Row{streamRead("ev", "ev")}},
					{"EXPLAIN SELECT * FROM ev WHERE tenant = 'acme'", []*osmiav1.Row{streamRead("ev", "ev")}},
					{"EXPLAIN SELECT * FROM ev AS a WHERE EXISTS (SELECT 1 FROM ev AS b WHERE b.seq = a.seq + 1)", []*osmiav1.Row{streamRead("a", "ev"), streamRead("b", "ev", "seq")}},
					{"EXPLAIN EMIT INTO ev TYPE 'e' PAYLOAD X''", nil},
					{"EXPLAIN TRUNCATE STREAM ev", nil},
				} {
					cl.checkTx(t, tenant, q.sql, explainColumns, q.want, true)
					if tenant != "" {
						cl.checkQueryIn(t, tenant, q.sql, explainColumns, q.want, true)
					}
				}
			}
			cl.checkTx(t, "", "EXPLAIN SELECT id FROM invoices WHERE EXISTS (SELECT 1 FROM ev WHERE seq = CAST(invoices.id AS UINT64))", explainColumns, []*osmiav1.Row{readOf("invoices"), streamRead("ev", "ev", "seq")}, true)
			cl.checkTx(t, "", "EXPLAIN EMIT INTO ev TYPE 'e' PAYLOAD X'' FROM invoices WHERE id = 1", explainColumns, []*osmiav1.Row{readOf("invoices", "id")}, true)
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"EXPLAIN SELECT * FROM ev WHERE seq >= 2", []*osmiav1.Row{streamRead("ev", "ev")}},
				{"EXPLAIN SELECT * FROM ev WHERE tenant IS NULL", []*osmiav1.Row{streamRead("ev", "ev", "tenant")}},
				{"EXPLAIN SELECT * FROM ev WHERE tenant = 'acme' AND seq >= 2", []*osmiav1.Row{streamRead("ev", "ev", "seq", "tenant")}},
				{"EXPLAIN SELECT * FROM ev WHERE emitted_at < NOW() AND tenant = 'acme'", []*osmiav1.Row{streamRead("ev", "ev", "emitted_at", "tenant")}},
			} {
				cl.checkQueryIn(t, "", q.sql, explainColumns, q.want, true)
			}
		},
	})
}

// The commit of a transaction that read events of a Stream fails with
// TX_CONFLICT when a transaction that committed after its snapshot added an
// event in the range that it read. The metadata names the read as EXPLAIN
// does: the Stream, the columns that narrowed the range, an empty
// rangeColumns when nothing narrowed it, and the path. An event outside the
// range is no conflict. The drop of a Stream that the transaction read
// conflicts too, and names the Stream alone.
func TestTxConflictNamesTheReadOfAStream(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE STREAM gone"), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X''"))
		streamMetadata := func(object, rangeColumns, path string) map[string]string {
			return map[string]string{"objectType": "stream", "objectName": object, "rangeColumns": rangeColumns, "path": path}
		}
		for i, tc := range []struct {
			name, read, write string
			// want is the metadata of the conflict, or nil for a commit.
			want map[string]string
		}{
			{"a read by seq", "SELECT * FROM ev AS e WHERE seq >= 2", "EMIT INTO ev TYPE 'e' PAYLOAD X''", streamMetadata("public.ev", "seq", "e")},
			{"a read below the new event", "SELECT * FROM ev WHERE seq < 3", "EMIT INTO ev TYPE 'e' PAYLOAD X''", nil},
			{"a read of every event", "SELECT * FROM ev WHERE type = 'none'", "EMIT INTO ev TYPE 'e' PAYLOAD X''", streamMetadata("public.ev", "", "ev")},
			{"a read by time", "SELECT * FROM ev WHERE emitted_at >= NOW()", "EMIT INTO ev TYPE 'e' PAYLOAD X''", streamMetadata("public.ev", "emitted_at", "ev")},
			{"a truncate", "SELECT * FROM ev WHERE seq = 1", "TRUNCATE STREAM ev", streamMetadata("public.ev", "seq", "ev")},
			{"a dropped stream", "SELECT * FROM gone WHERE seq = 1", "DROP STREAM gone", map[string]string{"objectType": "stream", "objectName": "public.gone"}},
		} {
			a := cl.begin(t, &osmiav1.BeginTx{})
			a.run(t, sqlStep(tc.read))
			a.run(t, sqlStep("INSERT INTO log (id) VALUES (?)", int64Value(int64(i+1))))
			if strings.HasPrefix(tc.write, "DROP") {
				cl.execDDL(t, sqlStep(tc.write))
			} else {
				cl.emitIn(t, "", sqlStep(tc.write))
			}
			got := a.commit(t)
			if tc.want == nil {
				if got.code != 0 {
					t.Errorf("the commit after %s = %v, want committed", tc.name, got)
				}
				continue
			}
			wantError(t, "the commit after "+tc.name+" conflicted", got, connect.CodeAborted, "TX_CONFLICT", tc.want)
		}
	}))
}

// TRUNCATE STREAM deletes the events of the tenant of its transaction, or
// the events with no tenant in a transaction without a tenant ID. FOR
// TENANT names the tenant of the transaction, and FOR NO TENANT the events
// with no tenant: another tenant, and FOR NO TENANT in a transaction with a
// tenant ID, fail with TENANT_MISMATCH, and FOR TENANT in a transaction
// without one fails with INVALID_REQUEST. The next event gets a higher seq
// than the deleted ones.
func TestTruncateStreamDeletesTheEventsOfOneTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			for _, tenant := range []string{"", "acme", "beta"} {
				cl.emitIn(t, tenant, sqlStep("EMIT INTO ev TYPE 'old' PAYLOAD X''"), sqlStep("EMIT INTO ev TYPE 'old' PAYLOAD X''"))
			}
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep("TRUNCATE STREAM ev FOR TENANT 'acme'"))
			cl.failsIn(t, "acme", failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}, sqlStep("TRUNCATE STREAM ev FOR NO TENANT"))
			cl.failsIn(t, "acme", failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}, sqlStep("TRUNCATE STREAM ev FOR TENANT 'beta'"))
			cl.failsIn(t, "acme", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("TRUNCATE STREAM ev FOR TENANT NULL"))
			cl.batch(t, sqlStep("TRUNCATE STREAM ev FOR NO TENANT"))
			cl.batchIn(t, "acme", sqlStep("TRUNCATE STREAM ev FOR TENANT 'acme'"))
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'new' PAYLOAD X''"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev TYPE 'new' PAYLOAD X''"))
			cl.batchIn(t, "beta", sqlStep("TRUNCATE STREAM ev"))
			cl.checkTx(t, "", "SELECT seq, type FROM ev", []*osmiav1.Column{streamColumns[1], streamColumns[4]}, []*osmiav1.Row{values(uint64Value(3), stringValue("new"))}, true)
			cl.checkQueryIn(t, "", "SELECT tenant, type FROM ev ORDER BY tenant NULLS FIRST", []*osmiav1.Column{streamColumns[5], streamColumns[4]}, []*osmiav1.Row{
				values(nullValue(), stringValue("new")), values(stringValue("acme"), stringValue("new")),
			}, true)
		},
	})
}

// PURGE TENANT deletes the events of its tenant in each Stream, with the
// counts of the tenant, and keeps the events of the other tenants and the
// events with no tenant.
func TestPurgeTenantDeletesTheEventsOfTheTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE STREAM other"), sqlStep("CREATE TABLE items (tn STRING, id INT64, TENANT KEY (tn), PRIMARY KEY (id))"))
			for _, tenant := range []string{"", "acme", "beta"} {
				cl.emitIn(t, tenant, sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'01'"), sqlStep("EMIT INTO other TYPE 'e' PAYLOAD X'02'"))
			}
			cl.batchIn(t, "acme", sqlStep("INSERT INTO items (id) VALUES (1)"))
			cl.batchIn(t, "acme", sqlStep("PURGE TENANT 'acme'"))
			for _, stream := range []string{"ev", "other"} {
				cl.checkQueryIn(t, "", "SELECT tenant FROM "+stream+" ORDER BY tenant NULLS FIRST", []*osmiav1.Column{streamColumns[5]}, []*osmiav1.Row{
					values(nullValue()), values(stringValue("beta")),
				}, true)
			}
			cl.checkQueryIn(t, "", "SELECT stream_name, tenant, event_count, size_bytes FROM system.stream_tenants ORDER BY stream_name, tenant NULLS FIRST", []*osmiav1.Column{
				{Name: "stream_name", Type: "STRING"}, {Name: "tenant", Type: "Nullable(STRING)"}, {Name: "event_count", Type: "UINT64"}, {Name: "size_bytes", Type: "UINT64"},
			}, []*osmiav1.Row{
				values(stringValue("ev"), nullValue(), uint64Value(1), uint64Value(1)),
				values(stringValue("ev"), stringValue("beta"), uint64Value(1), uint64Value(1)),
				values(stringValue("other"), nullValue(), uint64Value(1), uint64Value(1)),
				values(stringValue("other"), stringValue("beta"), uint64Value(1), uint64Value(1)),
			}, true)
			cl.checkIn(t, "acme", "SELECT count(*) FROM items", []*osmiav1.Column{{Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, true)
		},
	})
}

// system.stream_tenants has a row for each tenant with events in each
// Stream, and one for the events with no tenant. A transaction with a
// tenant ID sees the rows of its tenant, and a transaction without one
// cannot read the view: it reads it with Query.
func TestSystemStreamTenantsShowsTheTenantsOfTheTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (retention = 'WORKQUEUE', max_size_per_tenant = '1 MiB')"))
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'0102'"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev TYPE 'e' HEADERS ('k' = 'vv') PAYLOAD X'01'"), sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'01'"))
			cl.emitIn(t, "beta", sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X''"))
			const sql = "SELECT schema_name, stream_name, tenant, event_count, size_bytes, utilization_pct, unmatched_count, oldest_unmatched_age IS NOT NULL FROM system.stream_tenants"
			cols := append(viewColumns(systemviews.StreamTenants)[:7], &osmiav1.Column{Type: "BOOL"})
			row := func(tenant *osmiav1.Value, n, size uint64, utilization *osmiav1.Value) *osmiav1.Row {
				return values(stringValue("public"), stringValue("ev"), tenant, uint64Value(n), uint64Value(size), utilization, uint64Value(n), boolValue(true))
			}
			acme := row(stringValue("acme"), 2, 5, float64Value(5.0/(1<<20)*100))
			cl.checkIn(t, "acme", sql, cols, []*osmiav1.Row{acme}, true)
			cl.checkQueryIn(t, "", sql+" ORDER BY tenant NULLS FIRST", cols, []*osmiav1.Row{
				row(nullValue(), 1, 2, nullValue()), acme, row(stringValue("beta"), 1, 0, float64Value(0)),
			}, true)
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep(sql))
		},
	})
}

// /metrics gives the events that each Stream holds, their size, its
// max_size, and the events that the commits emitted.
func TestMetricsOfStreams(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (max_size = '2 MiB')"))
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'0102'"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'03'"))
			families := endpointsScrape(t, s)
			for name, want := range map[string]float64{
				"osmia_stream_events":               2,
				"osmia_stream_size_bytes":           3,
				"osmia_stream_max_size_bytes":       2 << 20,
				"osmia_stream_emitted_events_total": 2,
				"osmia_stream_unmatched_events":     0,
			} {
				var got []float64
				for _, m := range families[name].GetMetric() {
					if l := endpointsLabels(m); l["schema_name"] == "public" && l["stream_name"] == "ev" {
						if g := m.GetGauge(); g != nil {
							got = append(got, g.GetValue())
						} else {
							got = append(got, m.GetCounter().GetValue())
						}
					}
				}
				if len(got) != 1 || got[0] != want {
					t.Errorf("%s of public.ev = %v, want %v", name, got, want)
				}
			}
		},
	})
}
