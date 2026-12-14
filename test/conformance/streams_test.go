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
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
)

// The tests in this file create Streams, emit events with EMIT and with the
// structured emits of ExecuteTx, and read the events with FROM <stream> and
// the system views of the Streams. The values that the commit gives an
// event, its event_id, emitted_at, and visible_at, differ from run to run,
// so the calls that return them are not recorded, and the tests compare
// them within one run.

// globalEvents are the columns of the events of a Stream without TENANT
// KEY of the tests, and tenantEvents the ones of a Stream with TENANT KEY
// (ws) of the tenant type tk_string.
const (
	globalEvents = "(type Nullable(STRING), payload Nullable(BYTES))"
	tenantEvents = "(ws tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (ws)"
)

// streamColumns are the columns of a read of the events of a Stream of
// globalEvents: the eight system columns, and then type and payload.
var streamColumns = []*osmiav1.Column{
	{Name: "_event_id", Type: "UUID"},
	{Name: "_seq", Type: "UINT64"},
	{Name: "_emitted_at", Type: "TIMESTAMP"},
	{Name: "_visible_at", Type: "TIMESTAMP"},
	{Name: "_ordering_key", Type: "Nullable(STRING)"},
	{Name: "_name", Type: "Nullable(STRING)"},
	{Name: "_headers", Type: "Map(STRING, STRING)"},
	{Name: "_caused_by", Type: "Array(UUID)"},
	{Name: "type", Type: "Nullable(STRING)"},
	{Name: "payload", Type: "Nullable(BYTES)"},
}

// eventColumns are the columns of the events that do not differ from run to
// run, which the tests select.
const eventColumns = "_seq, type, _ordering_key, _name, _headers, payload"

// eventColumnsOf are the columns of a query of eventColumns.
var eventColumnsOf = []*osmiav1.Column{streamColumns[1], streamColumns[8], streamColumns[4], streamColumns[5], streamColumns[6], streamColumns[9]}

// headers returns the value of the column headers with the pairs of kv: the
// name of a header, and then its value.
func headers(kv ...string) *osmiav1.Value {
	vs := make([]*osmiav1.Value, len(kv))
	for i, s := range kv {
		vs[i] = stringValue(s)
	}
	return mapValue(vs...)
}

// event returns a row of eventColumns. orderingKey is empty for NULL, and
// payload nil for NULL.
func event(seq uint64, typ, orderingKey string, headers, payload *osmiav1.Value) *osmiav1.Row {
	ok := nullValue()
	if orderingKey != "" {
		ok = stringValue(orderingKey)
	}
	if payload == nil {
		payload = nullValue()
	}
	return values(uint64Value(seq), stringValue(typ), ok, nullValue(), headers, payload)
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
// fails the test when the transaction fails.
func (c *client) emitTx(t *testing.T, req *osmiav1.ExecuteTxRequest) *osmiav1.ExecuteTxResponse {
	t.Helper()
	res, err := c.send(t.Context(), req)
	var recorded proto.Message
	if err == nil {
		recorded = res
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
// columns columns and the rows want.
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
	stream, err := c.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(params...), Tenant: tenantKey(tenant)})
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
// no cron, whose TENANT KEY column is tenantKey of the tenant type
// public.tk_string, or which has no TENANT KEY when tenantKey is empty. A
// nil value is NULL.
func streamRow(name, tenantKey string, maxAge, maxSize, maxSizePerTenant *osmiav1.Value, onFull string) *osmiav1.Row {
	orNull := func(v *osmiav1.Value) *osmiav1.Value {
		if v == nil {
			return nullValue()
		}
		return v
	}
	scope, tenantType, column := stringValue("GLOBAL"), nullValue(), nullValue()
	if tenantKey != "" {
		scope, tenantType, column = stringValue("TENANT"), stringValue("public.tk_string"), stringValue(tenantKey)
	}
	return values(stringValue("public"), stringValue(name), scope, tenantType, column, orNull(maxAge), orNull(maxSize), orNull(maxSizePerTenant), stringValue(onFull),
		nullValue(), stringValue("UTC"), nullValue(), nullValue(), nullValue(), uint64Value(0))
}

// streamsQuery selects every column of system.streams.
const streamsQuery = "SELECT * FROM system.streams"

// CREATE STREAM creates a Stream with the default settings, or with the
// settings that it writes, and system.streams shows them. ALTER STREAM
// changes every setting. A setting that a Stream does not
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE STREAM a (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE STREAM b "+tenantEvents+" WITH (max_age = '7 days', max_size = '10 GiB', max_size_per_tenant = '100 MiB', on_full = 'DROP_OLDEST')"),
				sqlStep("CREATE STREAM IF NOT EXISTS a (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_size = '1 KiB')"),
			)
			week := intervalValue(7*24*3600, 0)
			cl.checkView(t, streamsQuery+" ORDER BY stream_name", nil, streamsColumns, []*osmiav1.Row{
				streamRow("a", "", nil, nil, nil, "REJECT"),
				streamRow("b", "ws", week, uint64Value(10<<30), uint64Value(100<<20), "DROP_OLDEST"),
			}, true)
			cl.execDDL(t, sqlStep("ALTER STREAM b SET (max_age = NULL, max_size = '1 MiB', max_size_per_tenant = NULL, on_full = 'REJECT')"))
			cl.checkView(t, streamsQuery+" WHERE stream_name = 'b'", nil, streamsColumns, []*osmiav1.Row{
				streamRow("b", "ws", nil, uint64Value(1<<20), nil, "REJECT"),
			}, true)
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"ALTER STREAM b SET (retention = 'LIMITS')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (type Nullable(STRING)) WITH (retention = 'WORKQUEUE')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (type Nullable(STRING)) WITH (cron = '* * * * *')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_size = '2 MiB', max_size = '3 MiB')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (type Nullable(STRING), payload Nullable(BYTES)) WITH (on_full = NULL)", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"CREATE STREAM c (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_size = '1023 KiB')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"CREATE STREAM c (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_age = '999 milliseconds')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"CREATE STREAM c (type Nullable(STRING), payload Nullable(BYTES)) WITH (on_full = 'DROP_NEWEST')", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"CREATE STREAM c (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_age = 5)", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf("CREATE STREAM c (type Nullable(STRING), payload Nullable(BYTES)) WITH (max_age = 5)", "5")}}},
				{"CREATE STREAM a (type Nullable(STRING), payload Nullable(BYTES))", failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.a"}}},
				{"CREATE TABLE a (id INT64, PRIMARY KEY (id))", failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.a"}}},
				{"CREATE STREAM \"Bad\"", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"DROP TABLE a", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.a"}}},
				{"ALTER STREAM nope SET (max_size = NULL)", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.nope"}}},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.t"}}, sqlStep("CREATE STREAM t (type Nullable(STRING), payload Nullable(BYTES))"))
			cl.execDDLFails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.t"}}, sqlStep("DROP STREAM t"))
			notTable := failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.a"}}
			notStream := failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.t"}}
			cl.fails(t, notTable, sqlStep("INSERT INTO a (id) VALUES (1)"))
			cl.fails(t, notTable, sqlStep("TRUNCATE TABLE a"))
			cl.fails(t, notStream, sqlStep("EMIT INTO t (type, payload) VALUES ('e', X'')"))
			cl.fails(t, notStream, sqlStep("TRUNCATE STREAM t"))
			cl.execDDL(t,
				sqlStep("DROP STREAM IF EXISTS nope"),
				sqlStep("DROP STREAM IF EXISTS t"),
				sqlStep("DROP STREAM a CASCADE"),
				sqlStep("CREATE SCHEMA s"),
				sqlStep("CREATE STREAM s.x (type Nullable(STRING), payload Nullable(BYTES))"),
			)
			cl.execDDLFails(t, failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": "SCHEMA", "objectName": "s"}}, sqlStep("DROP SCHEMA s"))
			cl.emitIn(t, "", sqlStep("EMIT INTO s.x (type, payload) VALUES ('e', X'00')"))
			cl.execDDL(t, sqlStep("DROP SCHEMA s CASCADE"), sqlStep("CREATE SCHEMA s"), sqlStep("CREATE STREAM s.x (type Nullable(STRING), payload Nullable(BYTES))"))
			cl.checkBoth(t, "SELECT "+eventColumns+" FROM s.x", nil, eventColumnsOf, nil, false)
			cl.checkView(t, streamsQuery+" ORDER BY schema_name, stream_name", nil, streamsColumns, []*osmiav1.Row{
				streamRow("b", "ws", nil, uint64Value(1<<20), nil, "REJECT"),
				values(stringValue("s"), stringValue("x"), stringValue("GLOBAL"), nullValue(), nullValue(), nullValue(), nullValue(), nullValue(), stringValue("REJECT"),
					nullValue(), stringValue("UTC"), nullValue(), nullValue(), nullValue(), uint64Value(0)),
			}, true)
		},
	})
}

// EMITs of the same parts, as literals or as parameters, and with or
// without the namespace of the Stream, make the same event: the same
// columns, ordering key, and headers, and the same size in the counts of
// the Stream. The events of one Stream and one tenant get the sequence
// numbers in the order of the commits.
func TestEmitsOfOneEventMakeTheSameEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM domain_events "+globalEvents), sqlStep("CREATE STREAM tenant_events "+tenantEvents))
			for _, w := range []struct{ tenant, stream string }{{"", "domain_events"}, {"acme", "tenant_events"}} {
				cl.emitIn(t, w.tenant, sqlStep("EMIT INTO "+w.stream+" (type, payload) VALUES ('invoice.paid', $p2) ORDERING KEY 'order:7' HEADERS MAP['traceparent' => $p1, 'source' => 'billing']", stringValue("00-1"), bytesValue('{', '}')))
				cl.emitIn(t, w.tenant, sqlStep("EMIT INTO "+w.stream+" (type, payload) VALUES ($p1, $p4) ORDERING KEY $p2 HEADERS $p3",
					stringValue("invoice.paid"), stringValue("order:7"), headers("traceparent", "00-1", "source", "billing"), bytesValue('{', '}')))
				cl.emitIn(t, w.tenant, sqlStep("EMIT INTO public."+w.stream+" (type, payload) VALUES ('invoice.paid', X'7B7D') ORDERING KEY 'order:7' HEADERS MAP['source' => 'billing', 'traceparent' => '00-1']"))
				h := headers("source", "billing", "traceparent", "00-1")
				cl.checkQueryIn(t, w.tenant, "SELECT "+eventColumns+" FROM "+w.stream+" ORDER BY _seq", eventColumnsOf, []*osmiav1.Row{
					event(1, "invoice.paid", "order:7", h, bytesValue('{', '}')),
					event(2, "invoice.paid", "order:7", h, bytesValue('{', '}')),
					event(3, "invoice.paid", "order:7", h, bytesValue('{', '}')),
				}, true)
			}
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT tenant, event_count, size_bytes % 3 FROM system.stream_tenants", []*osmiav1.Column{
				{Name: "tenant", Type: "STRING"}, {Name: "event_count", Type: "UINT64"}, {Type: "UINT64"},
			}, []*osmiav1.Row{
				values(stringValue("acme"), uint64Value(3), uint64Value(0)),
			}, false)
		},
	})
}

// The RETURNING of an EMIT in a batch gives the values that the commit gave
// the event: the same _event_id, _seq, _emitted_at, and _visible_at as a
// later read of the event. _emitted_at and _visible_at are the commit time. EMIT ... FROM emits one event for each
// row, in the order of ORDER BY, and returns them in that order.
func TestABatchReturnsTheValuesThatTheCommitGaveItsEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("an interactive transaction does not return _seq, _emitted_at, and _visible_at before its commit"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE TABLE invoices (id INT64, due INT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO invoices (id, due) VALUES (1, 30), (2, 10), (3, 20)"))
			res := cl.sendNotRecorded(t, &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{
					sqlStep("EMIT INTO ev (type, payload) VALUES ('one', X'01') RETURNING *"),
					sqlStep("EMIT INTO ev (type, payload) VALUES ('invoice.due', CAST(CAST(id AS STRING) AS BYTES)) FROM invoices WHERE due > 5 ORDER BY due RETURNING _seq, _emitted_at = _visible_at, _seq * 10, payload"),
				},
			})
			ret := res.GetResults()[0].GetRows()
			wantColumns := slices.Concat(streamColumns[:8], []*osmiav1.Column{{Name: "_receipt", Type: "Nullable(STRING)"}}, streamColumns[8:])
			checkRowSet(t, "the RETURNING of EMIT", ret.GetColumns(), nil, wantColumns, nil, true)
			read := cl.queryNotRecorded(t, "", "SELECT * FROM ev WHERE _seq = 1")
			if len(ret.GetRows()) != 1 || len(read) != 1 || !proto.Equal(&osmiav1.Row{Values: slices.Concat(ret.GetRows()[0].GetValues()[:8], ret.GetRows()[0].GetValues()[9:])}, read[0]) || !isNull(ret.GetRows()[0].GetValues()[8]) {
				t.Errorf("the RETURNING of EMIT gave %v, and a read of the event gives %v, want the same event and a NULL _receipt", ret.GetRows(), read)
			}
			checkRowSet(t, "the RETURNING of EMIT ... FROM", nil, res.GetResults()[1].GetRows().GetRows(), nil, []*osmiav1.Row{
				values(uint64Value(2), boolValue(true), uint64Value(20), bytesValue('2')),
				values(uint64Value(3), boolValue(true), uint64Value(30), bytesValue('3')),
				values(uint64Value(4), boolValue(true), uint64Value(40), bytesValue('1')),
			}, true)
			cl.checkBoth(t, "SELECT _seq, type FROM ev WHERE _emitted_at = _visible_at ORDER BY _seq", nil, []*osmiav1.Column{streamColumns[1], streamColumns[8]}, []*osmiav1.Row{
				values(uint64Value(1), stringValue("one")),
				values(uint64Value(2), stringValue("invoice.due")),
				values(uint64Value(3), stringValue("invoice.due")),
				values(uint64Value(4), stringValue("invoice.due")),
			}, true)
		},
	})
}

// An interactive transaction returns the result of an EMIT before its
// commit, so its RETURNING cannot read _seq, _emitted_at, _visible_at, or
// _caused_by: the statement fails with INVALID_REQUEST. It can read
// _event_id, which the commit gives the event.
func TestAnInteractiveEmitReturnsTheIDOfItsEvent(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
		for _, column := range []string{"_seq", "_emitted_at", "_visible_at", "_caused_by"} {
			a := cl.begin(t, &osmiav1.BeginTx{})
			got, _ := a.execute(t, sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'00') RETURNING _event_id, "+column))
			wantError(t, "RETURNING "+column+" in an interactive transaction", got, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)
		}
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
			answer, err := exchange(stream, executeMessage(sqlStep("EMIT INTO ev (type, payload) VALUES ('"+typ+"', X'00') RETURNING _event_id")))
			if err != nil {
				t.Fatalf("EMIT RETURNING _event_id: %v", err)
			}
			ids = append(ids, answer.GetStep().GetRows().GetRows()[0].GetValues()[0].GetUuidValue())
		}
		if answer, err := exchange(stream, commitMessage); err != nil || answer.GetCommitted() == nil {
			t.Fatalf("CommitTx = %v, %v", answer, err)
		}
		read := cl.queryNotRecorded(t, "", "SELECT _event_id FROM ev ORDER BY _seq")
		if len(read) != 2 {
			t.Fatalf("the stream has %v, want two events", read)
		}
		for i, id := range ids {
			if got := read[i].GetValues()[0].GetUuidValue(); got != id {
				t.Errorf("the event %d of the stream has the ID %s, and the statement returned %s, want the same", i, got, id)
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			countOf := []*osmiav1.Column{{Type: "INT64"}}
			results := cl.emitIn(t, "",
				sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'00')"),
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
			cl.emitIn(t, "acme", sqlStep("EMIT INTO tev (type, payload) VALUES ('e', X'00')"))
			results = cl.batchIn(t, "acme",
				sqlStep("PURGE TENANT"),
				sqlStep("SELECT count(*) FROM tev"),
			)
			checkResult(t, "a read after a PURGE TENANT of its transaction", results[1], countOf, []*osmiav1.Row{values(int64Value(1))}, true)
			cl.checkIn(t, "acme", "SELECT count(*) FROM tev", countOf, []*osmiav1.Row{values(int64Value(0))}, true)
		},
	})
}

// A request with an idempotency key whose record is valid gets the first
// response with replayed: the results of its EMITs, with the values that the
// first commit gave the events, and the events are in the Stream once. An
// interactive transaction with the key gets its first commit with
// replayed, and its event is in the Stream once.
func TestAnIdempotencyKeyReplaysTheEventsOfTheFirstCommit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING _seq of a batch, and the test sends its interactive transactions itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			req := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "emit-1",
				Steps: []*osmiav1.SqlStep{
					sqlStep("EMIT INTO ev (type, payload) VALUES ('sql', X'01') RETURNING _event_id, _seq, _emitted_at"),
					sqlStep("EMIT INTO ev (type, payload) VALUES ('second', X'02') RETURNING _event_id, _seq, _emitted_at"),
				},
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
			cl.checkBoth(t, "SELECT _seq, type FROM ev ORDER BY _seq", nil, []*osmiav1.Column{streamColumns[1], streamColumns[8]}, []*osmiav1.Row{
				values(uint64Value(1), stringValue("sql")),
				values(uint64Value(2), stringValue("second")),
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
					if _, err := exchange(stream, executeMessage(sqlStep("EMIT INTO ev (type, payload) VALUES ('interactive', X'03')"))); err != nil {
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
			if answers[0].GetReplayed() || !answers[1].GetReplayed() {
				t.Errorf("the commits of the interactive transactions gave %v, want a commit, and then the same with replayed", answers)
			}
			if rows := cl.queryNotRecorded(t, "", "SELECT type FROM ev WHERE _seq > 2"); len(rows) != 1 || rows[0].GetValues()[0].GetStringValue() != "interactive" {
				t.Errorf("the stream has the events %v after the seq 2, want the event of the interactive transaction once", rows)
			}
		},
	})
}

// The parts of an event follow their rules. A header has a name of 1 to 64
// bytes of the lower case letters, the digits, '_', and '-', and a STRING
// value, and at most 64 headers have at most 16 KiB. The DB keeps no name
// of a header for itself, so a name may begin with '_'. HEADERS takes a
// Map(STRING, STRING), which a parameter gives as well as a literal, and is
// not NULL; an empty Map gives no header. An ordering key has 1 to 255
// bytes and no control character, and NULL stands for none. A column that
// the EMIT omits takes its default, NULL here.
func TestAnEmitChecksThePartsOfItsEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev "+globalEvents))
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			emit := func(clauses string) string { return "EMIT INTO ev (type, payload) VALUES ('e', X'') " + clauses }
			var manyHeaders []string
			for i := range 65 {
				manyHeaders = append(manyHeaders, "h"+string(rune('a'+i/26))+string(rune('a'+i%26)), "v")
			}
			jsonPayload := "EMIT INTO ev (type, payload) VALUES ('e', JSON '{}')"
			for _, f := range []struct {
				sql    string
				params []*osmiav1.Value
				want   failure
			}{
				{emit("ORDERING KEY ''"), nil, invalidValue},
				{emit("ORDERING KEY $p1"), []*osmiav1.Value{stringValue("a\nb")}, invalidValue},
				{emit("ORDERING KEY $p1"), []*osmiav1.Value{stringValue(strings.Repeat("k", 256))}, invalidValue},
				{emit("HEADERS MAP['Upper' => 'v']"), nil, invalidValue},
				{emit("HEADERS MAP['' => 'v']"), nil, invalidValue},
				{emit("HEADERS MAP['h' => NULL]"), nil, invalidValue},
				{emit("HEADERS NULL"), nil, invalidValue},
				{emit("HEADERS $p1"), []*osmiav1.Value{nullValue()}, invalidValue},
				{emit("HEADERS MAP['h' => 'a', 'h' => 'b']"), nil, invalidValue},
				{emit("HEADERS $p1"), []*osmiav1.Value{headers(manyHeaders...)}, invalidValue},
				{emit("HEADERS MAP['h' => $p1]"), []*osmiav1.Value{stringValue(strings.Repeat("v", 16<<10))}, invalidValue},
				{emit("HEADERS MAP['" + strings.Repeat("h", 65) + "' => 'v']"), nil, invalidValue},
				{emit("HEADERS MAP['h' => 5]"), nil, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(emit("HEADERS MAP['h' => 5]"), "MAP")}}},
				{emit("HEADERS 'h'"), nil, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(emit("HEADERS 'h'"), "'h'")}}},
				{jsonPayload, nil, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(jsonPayload, "JSON")}}},
			} {
				cl.fails(t, f.want, sqlStep(f.sql, f.params...))
			}
			cl.emitIn(t, "",
				sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'01')"),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'02') ORDERING KEY NULL HEADERS MAP[]"),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'04') HEADERS $p1", headers("b", "2", "a", "1")),
				sqlStep("EMIT INTO ev (type) VALUES ('e') HEADERS MAP['_h' => 'v']"),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('a.b-c_d.e9', X'03') ORDERING KEY 'k:1' HEADERS MAP['trace-id_2' => '']"),
			)
			cl.checkQueryIn(t, "", "SELECT "+eventColumns+" FROM ev ORDER BY _seq", eventColumnsOf, []*osmiav1.Row{
				event(1, "e", "", headers(), bytesValue(1)),
				event(2, "e", "", headers(), bytesValue(2)),
				event(3, "e", "", headers("a", "1", "b", "2"), bytesValue(4)),
				event(4, "e", "", headers("_h", "v"), nil),
				event(5, "a.b-c_d.e9", "k:1", headers("trace-id_2", ""), bytesValue(3)),
			}, true)
		},
	})
}

// The columns and the headers of an event have at most 1 MiB: an event a
// little under 1 MiB commits, and one whose payload alone has 1 MiB fails
// with SIZE_LIMIT_EXCEEDED.
func TestAnEventHasAtMostOneMebibyte(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			sql := "EMIT INTO ev (type, payload) VALUES ('e', $p1) HEADERS MAP['h' => 'v']"
			cl.emitIn(t, "", sqlStep(sql, bytesValue(make([]byte, 1<<20-64)...)))
			cl.fails(t, failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "event"}}, sqlStep(sql, bytesValue(make([]byte, 1<<20)...)))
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

// The size limits of a Stream bound the bytes of its events. With on_full
// 'REJECT', the commit of an EMIT whose event does not fit in max_size fails
// with BUFFER_FULL, and one whose event does not fit in max_size_per_tenant
// with TENANT_QUOTA_EXCEEDED: only the tenant at its limit is refused. Both
// errors name the Stream. With 'DROP_OLDEST', the oldest events make room
// for the new one.
func TestTheSizeLimitsOfAStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString), sqlStep("CREATE STREAM full "+globalEvents+" WITH (max_size = '1 MiB')"),
				sqlStep("CREATE STREAM dropping "+globalEvents+" WITH (max_size = '1 MiB', on_full = 'DROP_OLDEST')"),
				sqlStep("CREATE STREAM quota "+tenantEvents+" WITH (max_size_per_tenant = '1 MiB')"),
				sqlStep("CREATE STREAM quota_dropping "+tenantEvents+" WITH (max_size_per_tenant = '1 MiB', on_full = 'DROP_OLDEST')"),
			)
			payload := bytesValue(make([]byte, 600<<10)...)
			emit := func(stream, typ string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO "+stream+" (type, payload) VALUES ('"+typ+"', $p1)", payload)
			}
			cl.emitIn(t, "", emit("full", "first"))
			// The commit decides the limits, so the error has no stepIndex.
			checkFailure(t, "an EMIT over max_size", cl.executeTx(t, inTenant("", emit("full", "second"))), failure{code: connect.CodeResourceExhausted, reason: "BUFFER_FULL", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.full"}})
			for _, typ := range []string{"first", "second", "third"} {
				cl.emitIn(t, "", emit("dropping", typ))
			}
			cl.emitIn(t, "acme", emit("quota", "first"))
			cl.emitIn(t, "acme", emit("quota_dropping", "first"))
			cl.emitIn(t, "acme", emit("quota_dropping", "second"))
			checkFailure(t, "an EMIT over max_size_per_tenant", cl.executeTx(t, inTenant("acme", emit("quota", "second"))), failure{code: connect.CodeResourceExhausted, reason: "TENANT_QUOTA_EXCEEDED", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.quota"}})
			cl.emitIn(t, "beta", emit("quota", "first"))
			typed := []*osmiav1.Column{{Name: "type", Type: "Nullable(STRING)"}}
			for _, w := range []struct {
				tenant, stream string
				want           []*osmiav1.Row
			}{
				{"", "full", []*osmiav1.Row{values(stringValue("first"))}},
				{"", "dropping", []*osmiav1.Row{values(stringValue("third"))}},
				{"acme", "quota", []*osmiav1.Row{values(stringValue("first"))}},
				{"beta", "quota", []*osmiav1.Row{values(stringValue("first"))}},
				{"acme", "quota_dropping", []*osmiav1.Row{values(stringValue("second"))}},
			} {
				cl.checkQueryIn(t, w.tenant, "SELECT type FROM "+w.stream+" ORDER BY type", typed, w.want, true)
			}
			// An event counts at least the bytes of its payload.
			cl.checkQueryIn(t, "", "SELECT stream_name, event_count, size_bytes >= 614400, utilization_pct >= 58.59375 FROM system.stream_stats WHERE stream_name IN ('full', 'dropping') ORDER BY stream_name", []*osmiav1.Column{
				{Name: "stream_name", Type: "STRING"}, {Name: "event_count", Type: "UINT64"}, {Type: "BOOL"}, {Type: "Nullable(BOOL)"},
			}, []*osmiav1.Row{
				values(stringValue("dropping"), uint64Value(1), boolValue(true), boolValue(true)),
				values(stringValue("full"), uint64Value(1), boolValue(true), boolValue(true)),
			}, true)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT tenant, event_count, utilization_pct >= 58.59375 FROM system.stream_tenants WHERE stream_name = 'quota' ORDER BY tenant", []*osmiav1.Column{
				{Name: "tenant", Type: "STRING"}, {Name: "event_count", Type: "UINT64"}, {Type: "Nullable(BOOL)"},
			}, []*osmiav1.Row{
				values(stringValue("acme"), uint64Value(1), boolValue(true)),
				values(stringValue("beta"), uint64Value(1), boolValue(true)),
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test moves the clock between its transactions, and reads the events with Query"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents+" WITH (max_age = '10 seconds')"),
				sqlStep("CREATE STREAM tev "+tenantEvents+" WITH (max_age = '10 seconds')"), sqlStep("CREATE STREAM kept "+globalEvents))
			advance := stopClock(t, c.configuration, cl, control)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('old', X'')"), sqlStep("EMIT INTO kept (type, payload) VALUES ('old', X'')"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO tev (type, payload) VALUES ('old', X'')"))
			typed := []*osmiav1.Column{{Name: "type", Type: "Nullable(STRING)"}}
			advance(9 * time.Second)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('new', X'')"))
			cl.checkQueryIn(t, "", "SELECT type FROM ev ORDER BY type", typed, []*osmiav1.Row{values(stringValue("new")), values(stringValue("old"))}, true)
			cl.checkQueryIn(t, "acme", "SELECT type FROM tev", typed, []*osmiav1.Row{values(stringValue("old"))}, true)
			advance(time.Second)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('newer', X'')"))
			want := []*osmiav1.Row{values(stringValue("new")), values(stringValue("newer"))}
			if c.configuration == configInMemory {
				cl.checkQueryIn(t, "", "SELECT type FROM ev ORDER BY type", typed, want, true)
				cl.checkQueryIn(t, "acme", "SELECT type FROM tev", typed, nil, true)
			} else {
				awaitRows(t, cl, "", "SELECT type FROM ev ORDER BY type", want)
				awaitRows(t, cl, "acme", "SELECT type FROM tev", nil)
			}
			cl.checkQueryIn(t, "", "SELECT type FROM kept", typed, []*osmiav1.Row{values(stringValue("old"))}, true)
		},
	})
}

// streamPatience is how long a test waits for a pass of the changes over
// time, such as the expiry of the events, which runs on a timer of the
// server.
const streamPatience = 30 * time.Second

// awaitRows waits until the Query sql, with the tenant ID tenant, gives the
// rows want, which a pass of the changes over time makes, and fails the test
// when it does not give them within streamPatience. It does not record the
// calls.
func awaitRows(t *testing.T, cl *client, tenant, sql string, want []*osmiav1.Row) {
	t.Helper()
	deadline := osClock.Now().Add(streamPatience)
	for {
		got := cl.queryNotRecorded(t, tenant, sql)
		if slices.EqualFunc(got, want, rowsEqual) {
			return
		}
		if osClock.Now().After(deadline) {
			t.Fatalf("Query of %s gave %v for %s, want %v", sql, got, streamPatience, want)
		}
		pause(t, 10*time.Millisecond)
	}
}

// checkAfterAdvance checks that the Query sql, with the tenant ID tenant,
// gives the rows want, which the changes over time make after the test moved
// the clock of the server of the configuration cf. It does not record the
// calls. The AdvanceClock of a server in memory returns after those changes,
// so the Query gives the rows at once. A server on a data directory makes
// them on its timers after its clock moved, and no request waits for them,
// so checkAfterAdvance waits for them with awaitRows.
func checkAfterAdvance(t *testing.T, cf configuration, cl *client, tenant, sql string, want []*osmiav1.Row) {
	t.Helper()
	if cf != configInMemory {
		awaitRows(t, cl, tenant, sql, want)
		return
	}
	if got := cl.queryNotRecorded(t, tenant, sql); !slices.EqualFunc(got, want, rowsEqual) {
		t.Fatalf("Query of %s gave %v after AdvanceClock, want %v", sql, got, want)
	}
}

// The events that a statement reads depend on the tenant ID of its
// request: a request with a tenant ID reads the events of its tenant from a
// Stream with TENANT KEY, a request without one the events of a Stream
// without it, and a CROSS TENANT query the events of every tenant, or of one
// tenant when WHERE has <tenant key> = <value>. Conditions on _seq and
// _emitted_at give the same rows as on any column. A statement reads a
// Stream with tables: in subqueries, with EXISTS, and with the functions of
// JSON on its columns and headers.
func TestReadTheEventsOfAStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents),
				sqlStep("CREATE TABLE invoices (id INT64, status STRING, PRIMARY KEY (id))"),
			)
			cl.batch(t, sqlStep("INSERT INTO invoices (id, status) VALUES (1, 'PAID'), (2, 'UNPAID'), (3, 'VOID')"))
			cl.emitIn(t, "",
				sqlStep(`EMIT INTO ev (type, payload) VALUES ('invoice.paid', CAST('{"invoice_id":1}' AS BYTES)) HEADERS MAP['source' => 'billing']`),
				sqlStep(`EMIT INTO ev (type, payload) VALUES ('invoice.created', CAST('{"invoice_id":2}' AS BYTES))`),
			)
			cl.emitIn(t, "acme", sqlStep("EMIT INTO tev (type, payload) VALUES ('a.one', X'01')"), sqlStep("EMIT INTO tev (type, payload) VALUES ('a.two', X'02')"))
			cl.emitIn(t, "beta", sqlStep("EMIT INTO tev (type, payload) VALUES ('b.one', X'03')"))
			seqType := []*osmiav1.Column{streamColumns[1], streamColumns[8]}
			cl.checkTx(t, "", "SELECT _seq, type FROM ev ORDER BY _seq", seqType, []*osmiav1.Row{
				values(uint64Value(1), stringValue("invoice.paid")), values(uint64Value(2), stringValue("invoice.created")),
			}, true)
			cl.checkIn(t, "acme", "SELECT _seq, type FROM tev ORDER BY _seq", seqType, []*osmiav1.Row{
				values(uint64Value(1), stringValue("a.one")), values(uint64Value(2), stringValue("a.two")),
			}, true)
			tenantType := []*osmiav1.Column{{Name: "ws", Type: "public.tk_string"}, streamColumns[8]}
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
				want   []*osmiav1.Row
			}{
				{"SELECT ws, type FROM tev", nil, []*osmiav1.Row{
					values(stringValue("acme"), stringValue("a.one")), values(stringValue("acme"), stringValue("a.two")), values(stringValue("beta"), stringValue("b.one")),
				}},
				{"SELECT ws, type FROM tev WHERE ws = 'acme' AND _seq > 1", nil, []*osmiav1.Row{values(stringValue("acme"), stringValue("a.two"))}},
				{"SELECT ws, type FROM tev WHERE ws = $p1", []*osmiav1.Value{stringValue("beta")}, []*osmiav1.Row{values(stringValue("beta"), stringValue("b.one"))}},
				{"SELECT ws, type FROM tev WHERE _seq >= 2", nil, []*osmiav1.Row{values(stringValue("acme"), stringValue("a.two"))}},
			} {
				sql := "CROSS TENANT " + q.sql + " ORDER BY ws, type"
				got, res := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(q.params...)})
				if got.code != 0 {
					t.Fatalf("Query of %s = %v, want the rows", sql, got)
				}
				checkRowSet(t, "Query of "+sql, res.GetColumns(), res.GetRows(), tenantType, q.want, true)
			}
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"SELECT _seq, type FROM ev WHERE _seq >= 2 ORDER BY _seq", []*osmiav1.Row{values(uint64Value(2), stringValue("invoice.created"))}},
				{"SELECT _seq, type FROM ev WHERE _seq > 1 AND _seq <= 1 ORDER BY _seq", nil},
				{"SELECT _seq, type FROM ev WHERE _seq BETWEEN 1 AND 1 ORDER BY _seq", []*osmiav1.Row{values(uint64Value(1), stringValue("invoice.paid"))}},
				{"SELECT _seq, type FROM ev WHERE _seq < 0 OR type = 'invoice.paid' ORDER BY _seq", []*osmiav1.Row{values(uint64Value(1), stringValue("invoice.paid"))}},
				{"SELECT _seq, type FROM ev WHERE _emitted_at <= NOW() AND _emitted_at = _visible_at ORDER BY _seq", []*osmiav1.Row{
					values(uint64Value(1), stringValue("invoice.paid")), values(uint64Value(2), stringValue("invoice.created")),
				}},
				{"SELECT _seq, type FROM ev WHERE _emitted_at > NOW() ORDER BY _seq", nil},
			} {
				cl.checkTx(t, "", q.sql, seqType, q.want, true)
			}
			cl.checkIn(t, "acme", "SELECT _seq, type FROM tev WHERE _seq >= 2 AND _emitted_at <= NOW()", seqType, []*osmiav1.Row{values(uint64Value(2), stringValue("a.two"))}, true)
			joined := `SELECT e._seq, e.type, (SELECT i.status FROM invoices AS i WHERE i.id = CAST(json_value(CAST(e.payload AS JSON), '$.invoice_id') AS INT64)) AS status
				FROM ev AS e
				WHERE EXISTS (SELECT 1 FROM invoices AS i WHERE i.id = CAST(json_value(CAST(e.payload AS JSON), '$.invoice_id') AS INT64))
				ORDER BY e._seq`
			joinedColumns := []*osmiav1.Column{streamColumns[1], streamColumns[8], {Name: "status", Type: "Nullable(STRING)"}}
			joinedRows := []*osmiav1.Row{
				values(uint64Value(1), stringValue("invoice.paid"), stringValue("PAID")),
				values(uint64Value(2), stringValue("invoice.created"), stringValue("UNPAID")),
			}
			cl.checkTx(t, "", joined, joinedColumns, joinedRows, true)
			cl.checkQueryIn(t, "", joined, joinedColumns, joinedRows, true)
			cl.checkTx(t, "", "SELECT id, (SELECT count(*) FROM ev WHERE _headers['source'] = 'billing') AS n FROM invoices WHERE id = 1",
				[]*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "n", Type: "Nullable(INT64)"}}, []*osmiav1.Row{values(int64Value(1), int64Value(1))}, true)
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
	return explainRow(stringValue("STREAM"), stringValue("public"), stringValue(name), stringValue("EVENT_SEQ"), nullValue(), arrayValue(names...), stringValue(path))
}

// EXPLAIN shows a row for each read of a Stream, with no key: the columns
// of _seq and _emitted_at that narrow its range. A condition on _seq
// narrows a read of one partition, and one on _emitted_at narrows it when
// none on _seq does. A CROSS TENANT query reads the events of every tenant,
// which no condition narrows, unless WHERE has <tenant key> = <value>: then
// it reads the events of that tenant, which the other conditions narrow.
// The tenant ID of a request narrows no column. An EMIT ... FROM shows the
// reads of its query.
func TestExplainShowsTheReadsOfAStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents), sqlStep("CREATE TABLE invoices (id INT64, PRIMARY KEY (id))"))
			for _, w := range []struct{ tenant, ev string }{{"", "ev"}, {"acme", "tev"}} {
				for _, q := range []struct {
					sql  string
					want []*osmiav1.Row
				}{
					{"EXPLAIN SELECT * FROM " + w.ev + " WHERE _seq >= 2", []*osmiav1.Row{streamRead(w.ev, w.ev, "_seq")}},
					{"EXPLAIN SELECT * FROM " + w.ev + " AS e WHERE e._emitted_at < NOW()", []*osmiav1.Row{streamRead("e", w.ev, "_emitted_at")}},
					{"EXPLAIN SELECT * FROM " + w.ev + " WHERE _emitted_at < NOW() AND _seq BETWEEN 1 AND 3", []*osmiav1.Row{streamRead(w.ev, w.ev, "_seq")}},
					{"EXPLAIN SELECT * FROM " + w.ev + " WHERE type = 'x' OR _seq = 1", []*osmiav1.Row{streamRead(w.ev, w.ev)}},
					{"EXPLAIN SELECT * FROM " + w.ev + " AS a WHERE EXISTS (SELECT 1 FROM " + w.ev + " AS b WHERE b._seq = a._seq + 1)", []*osmiav1.Row{streamRead("a", w.ev), streamRead("b", w.ev, "_seq")}},
					{"EXPLAIN EMIT INTO " + w.ev + " (type, payload) VALUES ('e', X'')", nil},
					{"EXPLAIN TRUNCATE STREAM " + w.ev, nil},
				} {
					cl.checkTx(t, w.tenant, q.sql, explainColumns, q.want, true)
					cl.checkQueryIn(t, w.tenant, q.sql, explainColumns, q.want, true)
				}
			}
			cl.checkTx(t, "", "EXPLAIN SELECT id FROM invoices WHERE EXISTS (SELECT 1 FROM ev WHERE _seq = CAST(invoices.id AS UINT64))", explainColumns, []*osmiav1.Row{readOf("invoices"), streamRead("ev", "ev", "_seq")}, true)
			cl.checkTx(t, "", "EXPLAIN EMIT INTO ev (type, payload) VALUES ('e', X'') FROM invoices WHERE id = 1", explainColumns, []*osmiav1.Row{readOf("invoices", "id")}, true)
			for _, q := range []struct {
				sql  string
				want []*osmiav1.Row
			}{
				{"EXPLAIN CROSS TENANT SELECT * FROM tev WHERE _seq >= 2", []*osmiav1.Row{streamRead("tev", "tev")}},
				{"EXPLAIN CROSS TENANT SELECT * FROM tev WHERE ws = 'acme' AND _seq >= 2", []*osmiav1.Row{streamRead("tev", "tev", "ws", "_seq")}},
				{"EXPLAIN CROSS TENANT SELECT * FROM tev WHERE _emitted_at < NOW() AND ws = 'acme'", []*osmiav1.Row{streamRead("tev", "tev", "ws", "_emitted_at")}},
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
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE STREAM gone (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"))
		cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'')"))
		streamMetadata := func(object, rangeColumns, path string) map[string]string {
			return map[string]string{"objectType": "STREAM", "objectName": object, "keyType": "EVENT_SEQ", "rangeColumns": rangeColumns, "path": path}
		}
		for i, tc := range []struct {
			name, read, write string
			// want is the metadata of the conflict, or nil for a commit.
			want map[string]string
		}{
			{"a read by _seq", "SELECT * FROM ev AS e WHERE _seq >= 2", "EMIT INTO ev (type, payload) VALUES ('e', X'')", streamMetadata("public.ev", "_seq", "e")},
			{"a read below the new event", "SELECT * FROM ev WHERE _seq < 3", "EMIT INTO ev (type, payload) VALUES ('e', X'')", nil},
			{"a read of every event", "SELECT * FROM ev WHERE type = 'none'", "EMIT INTO ev (type, payload) VALUES ('e', X'')", streamMetadata("public.ev", "", "ev")},
			{"a read by time", "SELECT * FROM ev WHERE _emitted_at >= NOW()", "EMIT INTO ev (type, payload) VALUES ('e', X'')", streamMetadata("public.ev", "_emitted_at", "ev")},
			{"a truncate", "SELECT * FROM ev WHERE _seq = 1", "TRUNCATE STREAM ev", streamMetadata("public.ev", "_seq", "ev")},
			{"a dropped stream", "SELECT * FROM gone WHERE _seq = 1", "DROP STREAM gone", map[string]string{"objectType": "STREAM", "objectName": "public.gone"}},
		} {
			a := cl.begin(t, &osmiav1.BeginTx{})
			a.run(t, sqlStep(tc.read))
			a.run(t, sqlStep("INSERT INTO log (id) VALUES ($p1)", int64Value(int64(i+1))))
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

// TRUNCATE STREAM deletes the events of the tenant of its transaction from
// a Stream with TENANT KEY, or the events of a Stream without it in a
// transaction without a tenant ID. The next event gets a higher _seq than
// the deleted ones.
func TestTruncateStreamDeletesTheEventsOfOneTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('old', X'')"), sqlStep("EMIT INTO ev (type, payload) VALUES ('old', X'')"))
			for _, tenant := range []string{"acme", "beta"} {
				cl.emitIn(t, tenant, sqlStep("EMIT INTO tev (type, payload) VALUES ('old', X'')"), sqlStep("EMIT INTO tev (type, payload) VALUES ('old', X'')"))
			}
			cl.batch(t, sqlStep("TRUNCATE STREAM ev"))
			cl.batchIn(t, "acme", sqlStep("TRUNCATE STREAM tev"))
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('new', X'')"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO tev (type, payload) VALUES ('new', X'')"))
			cl.batchIn(t, "beta", sqlStep("TRUNCATE STREAM tev"))
			seqType := []*osmiav1.Column{streamColumns[1], streamColumns[8]}
			cl.checkTx(t, "", "SELECT _seq, type FROM ev", seqType, []*osmiav1.Row{values(uint64Value(3), stringValue("new"))}, true)
			cl.checkTx(t, "acme", "SELECT _seq, type FROM tev", seqType, []*osmiav1.Row{values(uint64Value(3), stringValue("new"))}, true)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT ws, type FROM tev ORDER BY ws", []*osmiav1.Column{{Name: "ws", Type: "public.tk_string"}, streamColumns[8]}, []*osmiav1.Row{
				values(stringValue("acme"), stringValue("new")),
			}, true)
		},
	})
}

// PURGE TENANT deletes the events of its tenant in each Stream with TENANT
// KEY of its tenant type, with the counts of the tenant, and keeps the
// events of the other tenants and the events of a Stream without TENANT
// KEY.
func TestPurgeTenantDeletesTheEventsOfTheTenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+tenantEvents), sqlStep("CREATE STREAM other "+tenantEvents), sqlStep("CREATE STREAM global "+globalEvents),
				sqlStep("CREATE TABLE items (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"))
			cl.emitIn(t, "", sqlStep("EMIT INTO global (type, payload) VALUES ('e', X'03')"))
			for _, tenant := range []string{"acme", "beta"} {
				cl.emitIn(t, tenant, sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'01')"), sqlStep("EMIT INTO other (type, payload) VALUES ('e', X'02')"))
			}
			cl.batchIn(t, "acme", sqlStep("INSERT INTO items (id) VALUES (1)"))
			cl.batchIn(t, "acme", sqlStep("PURGE TENANT"))
			for _, stream := range []string{"ev", "other"} {
				cl.checkQueryIn(t, "", "CROSS TENANT SELECT ws FROM "+stream+" ORDER BY ws", []*osmiav1.Column{{Name: "ws", Type: "public.tk_string"}}, []*osmiav1.Row{
					values(stringValue("beta")),
				}, true)
			}
			cl.checkQueryIn(t, "", "SELECT count(*) FROM global", []*osmiav1.Column{{Type: "INT64"}}, []*osmiav1.Row{values(int64Value(1))}, true)
			cl.checkQueryIn(t, "", "CROSS TENANT SELECT stream_name, tenant, event_count FROM system.stream_tenants ORDER BY stream_name, tenant", []*osmiav1.Column{
				{Name: "stream_name", Type: "STRING"}, {Name: "tenant", Type: "STRING"}, {Name: "event_count", Type: "UINT64"},
			}, []*osmiav1.Row{
				values(stringValue("ev"), stringValue("beta"), uint64Value(1)),
				values(stringValue("other"), stringValue("beta"), uint64Value(1)),
			}, true)
			cl.checkIn(t, "acme", "SELECT count(*) FROM items", []*osmiav1.Column{{Type: "INT64"}}, []*osmiav1.Row{values(int64Value(0))}, true)
		},
	})
}

// system.stream_tenants has a row for each tenant with events in each
// Stream with TENANT KEY, with its tenant type. A Query with a tenant ID
// sees the row of its tenant, and a CROSS TENANT query the rows of every
// tenant. A Query without a tenant and without CROSS TENANT, and a
// transaction, cannot read the view.
func TestSystemStreamTenantsShowsTheTenantsOfTheTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+tenantEvents+" WITH (max_size_per_tenant = '1 MiB')"), sqlStep("CREATE STREAM global "+globalEvents))
			cl.emitIn(t, "", sqlStep("EMIT INTO global (type, payload) VALUES ('e', X'0102')"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'01') HEADERS MAP['k' => 'vv']"), sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'01')"))
			cl.emitIn(t, "beta", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'')"))
			const sql = "SELECT schema_name, stream_name, tenant_type, tenant, event_count, size_bytes > 0, utilization_pct > 0 FROM system.stream_tenants"
			cols := append(viewColumns(systemviews.StreamTenants)[:5], &osmiav1.Column{Type: "BOOL"}, &osmiav1.Column{Type: "Nullable(BOOL)"})
			row := func(tenant string, n uint64) *osmiav1.Row {
				return values(stringValue("public"), stringValue("ev"), stringValue("public.tk_string"), stringValue(tenant), uint64Value(n), boolValue(true), boolValue(true))
			}
			cl.checkQueryIn(t, "acme", sql, cols, []*osmiav1.Row{row("acme", 2)}, true)
			cl.checkQueryIn(t, "", "CROSS TENANT "+sql+" ORDER BY tenant", cols, []*osmiav1.Row{row("acme", 2), row("beta", 1)}, true)
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
			checkFailure(t, "Query of "+sql+" without a tenant and without CROSS TENANT", got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"})
			cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, sqlStep(sql))
		},
	})
}

// /metrics gives the events that each Stream holds, their size, its
// max_size, and the events that the commits emitted, with the object_type
// STREAM.
func TestMetricsOfStreams(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+tenantEvents+" WITH (max_size = '2 MiB')"))
			cl.emitIn(t, "acme", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'0102')"))
			cl.emitIn(t, "beta", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'03')"))
			families := endpointsScrape(t, s)
			for name, want := range map[string]float64{
				"osmia_buffer_events":         2,
				"osmia_buffer_max_size_bytes": 2 << 20,
				"osmia_emitted_events_total":  2,
			} {
				if got := streamMetric(families, name); len(got) != 1 || got[0] != want {
					t.Errorf("%s of public.ev = %v, want %v", name, got, want)
				}
			}
			// An event counts at least the bytes of its payload.
			if got := streamMetric(families, "osmia_buffer_size_bytes"); len(got) != 1 || got[0] < 3 {
				t.Errorf("osmia_buffer_size_bytes of public.ev = %v, want 3 or more", got)
			}
		},
	})
}

// streamMetric returns the values of the metric name of the Stream
// public.ev in families.
func streamMetric(families map[string]*dto.MetricFamily, name string) []float64 {
	var got []float64
	for _, m := range families[name].GetMetric() {
		if l := endpointsLabels(m); l["object_type"] == "STREAM" && l["schema_name"] == "public" && l["object_name"] == "ev" {
			if g := m.GetGauge(); g != nil {
				got = append(got, g.GetValue())
			} else {
				got = append(got, m.GetCounter().GetValue())
			}
		}
	}
	return got
}
