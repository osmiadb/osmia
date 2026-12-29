package conformance

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/proto"
)

// The tests in this file emit scheduled events with VISIBLE AT and VISIBLE
// AFTER, give them names with NAMED, and cancel them with CANCEL. A receipt
// differs from run to run, so the calls that return one are not recorded.

// typeColumn is the column type of the events, as RETURNING type and SELECT
// type give it.
var typeColumn = []*osmiav1.Column{{Name: "type", Type: "Nullable(STRING)"}}

// typeRows returns a row of typeColumn for each type of types.
func typeRows(types ...string) []*osmiav1.Row {
	out := make([]*osmiav1.Row, len(types))
	for i, typ := range types {
		out[i] = values(stringValue(typ))
	}
	return out
}

// checkVisible fails the test when the query sql does not give the rows
// want. A server in memory makes the events visible before AdvanceClock
// returns. A server on a disk makes them visible at the next pass of its
// timer, so the check waits for the rows there.
func checkVisible(t *testing.T, c combination, cl *client, sql string, columns []*osmiav1.Column, want []*osmiav1.Row) {
	t.Helper()
	if c.configuration == configInMemory {
		cl.checkQueryIn(t, "", sql, columns, want, true)
		return
	}
	awaitRows(t, cl, "", sql, want)
}

// checkCount fails the test when the result r of a statement that returns no
// row does not have the count want.
func checkCount(t *testing.T, what string, r *osmiav1.StepResult, want uint64) {
	t.Helper()
	if r.GetChangedCount() != want || len(r.GetRows().GetRows()) != 0 {
		t.Errorf("%s gave %v, want changed_count %d and no row", what, r, want)
	}
}

// receiptOf returns the receipt that the one row of the result r has in its
// first column, as a value of a parameter. It fails the test when r has no
// such receipt.
func receiptOf(t *testing.T, r *osmiav1.StepResult) *osmiav1.Value {
	t.Helper()
	rows := r.GetRows().GetRows()
	if len(rows) != 1 || len(rows[0].GetValues()) == 0 || rows[0].GetValues()[0].GetStringValue() == "" {
		t.Fatalf("the result %v has no receipt in one row", r)
	}
	return stringValue(rows[0].GetValues()[0].GetStringValue())
}

// An event with VISIBLE AT or VISIBLE AFTER is not visible before its time,
// and becomes visible after it. Its seq comes from the commit. VISIBLE AFTER
// counts from the commit time. VISIBLE AT a time that is not after the
// commit, and VISIBLE AFTER a period that is not more than 0, make the event
// visible at the commit, with the commit time as its _visible_at. An EMIT
// with a visibility returns a receipt, and one without returns NULL.
func TestAScheduledEventBecomesVisibleAtItsTime(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			advance := stopClock(t, c.configuration, cl, control)
			scheduled := "RETURNING _receipt IS NOT NULL AS scheduled"
			results := cl.emitIn(t, "",
				sqlStep("EMIT INTO ev (type, payload) VALUES ('at', X'01') VISIBLE AT NOW() + INTERVAL '1 hour' "+scheduled),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('after', X'02') VISIBLE AFTER $p1 "+scheduled, intervalValue(2*3600, 0)),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('now', X'03') VISIBLE AT NOW() "+scheduled),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('past', X'04') VISIBLE AT $p1 "+scheduled, timestampValue(946684800, 0)),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('zero', X'05') VISIBLE AFTER INTERVAL '0 seconds' "+scheduled),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('negative', X'06') VISIBLE AFTER INTERVAL '-1 hour' "+scheduled),
				sqlStep("EMIT INTO ev (type, payload) VALUES ('plain', X'07') RETURNING _receipt"),
			)
			for i, r := range results[:6] {
				checkResult(t, "the RETURNING of the EMIT "+strconv.Itoa(i), r, []*osmiav1.Column{{Name: "scheduled", Type: "BOOL"}}, []*osmiav1.Row{values(boolValue(true))}, true)
			}
			checkResult(t, "the RETURNING of an EMIT with no visibility", results[6], []*osmiav1.Column{{Name: "_receipt", Type: "Nullable(STRING)"}}, []*osmiav1.Row{values(nullValue())}, true)
			sql := "SELECT type FROM ev ORDER BY _seq"
			visibleNow := typeRows("now", "past", "zero", "negative", "plain")
			cl.checkQueryIn(t, "", sql, typeColumn, visibleNow, true)
			cl.checkQueryIn(t, "", "SELECT type FROM ev WHERE _visible_at = _emitted_at ORDER BY _seq", typeColumn, visibleNow, true)
			advance(59 * time.Minute)
			cl.checkQueryIn(t, "", sql, typeColumn, visibleNow, true)
			advance(time.Minute)
			checkVisible(t, c, cl, sql, typeColumn, typeRows("at", "now", "past", "zero", "negative", "plain"))
			advance(time.Hour)
			checkVisible(t, c, cl, sql, typeColumn, typeRows("at", "after", "now", "past", "zero", "negative", "plain"))
			cl.checkQueryIn(t, "", "SELECT _seq, type, _visible_at - _emitted_at = INTERVAL '2 hours' AS exact FROM ev WHERE type = 'after'", []*osmiav1.Column{
				{Name: "_seq", Type: "UINT64"}, {Name: "type", Type: "Nullable(STRING)"}, {Name: "exact", Type: "BOOL"},
			}, []*osmiav1.Row{values(uint64Value(2), stringValue("after"), boolValue(true))}, true)
			cl.checkQueryIn(t, "", "SELECT _seq, _visible_at - _emitted_at > INTERVAL '59 minutes' AND _visible_at - _emitted_at <= INTERVAL '1 hour' AS near FROM ev WHERE type = 'at'", []*osmiav1.Column{
				{Name: "_seq", Type: "UINT64"}, {Name: "near", Type: "BOOL"},
			}, []*osmiav1.Row{values(uint64Value(1), boolValue(true))}, true)
		},
	})
}

// VISIBLE AT, VISIBLE AFTER, and NAMED take a TIMESTAMP, an INTERVAL, and a
// STRING. VISIBLE AT and VISIBLE AFTER fail with INVALID_VALUE for NULL, and
// NAMED NULL gives no name. A name has 1 to 255 bytes of UTF-8 and no
// control character. VISIBLE AFTER takes at most 365 days, and VISIBLE AT at
// most NOW() + 365 days: more fails with INVALID_VALUE, with the index of
// the row of an EMIT of two or more rows.
func TestTheValuesOfAScheduledEmit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			invalidValue := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			emit := func(clauses string) string { return "EMIT INTO ev (type, payload) VALUES ('e', X'')" + clauses }
			mismatch := func(sql, part string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(sql, part)}}
			}
			name := func(v string) []*osmiav1.Value { return []*osmiav1.Value{stringValue(v)} }
			for _, f := range []struct {
				sql    string
				params []*osmiav1.Value
				want   failure
			}{
				{emit("VISIBLE AT NULL"), nil, invalidValue},
				{emit("VISIBLE AT $p1"), []*osmiav1.Value{nullValue()}, invalidValue},
				{emit("VISIBLE AFTER NULL"), nil, invalidValue},
				{emit("VISIBLE AFTER INTERVAL '366 days'"), nil, invalidValue},
				{emit("VISIBLE AFTER INTERVAL '315576000000 seconds'"), nil, invalidValue},
				{emit("VISIBLE AT NOW() + INTERVAL '366 days'"), nil, invalidValue},
				{emit("VISIBLE AT TIMESTAMP '9999-12-31T23:59:59.999999Z'"), nil, invalidValue},
				{"EMIT INTO ev (type) VALUES ('a'), ('b') VISIBLE AFTER INTERVAL '366 days'", nil, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{"rowIndex": "0"}}},
				{"EMIT INTO ev (type) VALUES (u.t) VISIBLE AFTER u.d FROM unnest($p1) AS u(t STRING, d INTERVAL)", []*osmiav1.Value{arrayValue(
					structValue(stringValue("a"), intervalValue(3600, 0)), structValue(stringValue("b"), intervalValue(366*24*3600, 0)),
				)}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{"rowIndex": "1"}}},
				{emit("VISIBLE AFTER INTERVAL '1 hour' NAMED ''"), nil, invalidValue},
				{emit("VISIBLE AFTER INTERVAL '1 hour' NAMED $p1"), name(markerEventName + strings.Repeat("n", 256-len(markerEventName))), invalidValue},
				{emit("VISIBLE AFTER INTERVAL '1 hour' NAMED $p1"), name(markerEventName + "\n"), invalidValue},
				{emit("VISIBLE AT NOW() NAMED $p1"), name("a\u0085" + markerEventName), invalidValue},
				{emit("VISIBLE AT 5"), nil, mismatch(emit("VISIBLE AT 5"), "5")},
				{emit("VISIBLE AFTER NOW()"), nil, mismatch(emit("VISIBLE AFTER NOW()"), "NOW()")},
				{emit("VISIBLE AT NOW() NAMED 7"), nil, mismatch(emit("VISIBLE AT NOW() NAMED 7"), "7")},
			} {
				cl.fails(t, f.want, sqlStep(f.sql, f.params...))
			}
			results := cl.emitIn(t, "",
				sqlStep(emit("VISIBLE AFTER INTERVAL '1 hour' NAMED $p1"), stringValue(strings.Repeat("n", 255))),
				sqlStep(emit("VISIBLE AFTER INTERVAL '1 hour' NAMED $p1"), stringValue(strings.Repeat("é", 127)+"n")),
				sqlStep(emit("VISIBLE AT NOW() + INTERVAL '365 days'")),
				sqlStep(emit("VISIBLE AFTER INTERVAL '365 days'")),
				sqlStep(emit("VISIBLE AFTER INTERVAL '1 hour' NAMED NULL")),
				sqlStep(emit("VISIBLE AFTER INTERVAL '1 hour' NAMED NULL ON CONFLICT REJECT")),
			)
			for i, r := range results {
				if r.GetChangedCount() != 1 {
					t.Errorf("the scheduled EMIT %d has changed_count %d, want 1", i, r.GetChangedCount())
				}
			}
			cl.checkQueryIn(t, "", "SELECT count(*) FROM scheduled_events(ev) WHERE _name IS NULL", []*osmiav1.Column{{Type: "INT64"}}, []*osmiav1.Row{values(int64Value(4))}, true)
		},
	})
}

// A name is unique among the scheduled events of one Stream and one tenant.
// An EMIT of a name that a scheduled event has fails with
// NAMED_EVENT_EXISTS, with ON CONFLICT REJECT or without ON CONFLICT. With
// ON CONFLICT IGNORE, it emits no event: its count is 0, and RETURNING
// returns no row. The check counts the EMITs and the CANCELs of the
// transaction, and the events of one EMIT ... FROM. A visible event holds no
// name, and neither does an event of the transaction that is visible at the
// commit: with VISIBLE AT a past time or NOW(), or VISIBLE AFTER a period of
// 0 or less.
func TestANamedEventIsUniqueAmongTheScheduledEvents(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM other "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents),
				sqlStep("CREATE TABLE keys (id INT64, name STRING, PRIMARY KEY (id))"))
			advance := stopClock(t, c.configuration, cl, control)
			named := func(stream, name, conflict string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO "+stream+" (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED $p1 "+conflict+" RETURNING type", stringValue(name))
			}
			exists := failure{code: connect.CodeAlreadyExists, reason: "NAMED_EVENT_EXISTS", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.ev"}}
			one, none := typeRows("e"), []*osmiav1.Row(nil)
			check := func(what string, r *osmiav1.StepResult, want []*osmiav1.Row) {
				t.Helper()
				checkResult(t, what, r, typeColumn, want, true)
			}
			check("the first EMIT of a name", cl.emitIn(t, "", named("ev", markerEventName, ""))[0], one)
			cl.failsIn(t, "", exists, named("ev", markerEventName, ""))
			cl.failsIn(t, "", exists, named("ev", markerEventName, "ON CONFLICT REJECT"))
			check("an EMIT that ignores the conflict", cl.emitIn(t, "", named("ev", markerEventName, "ON CONFLICT IGNORE"))[0], none)
			check("the name in a tenant", cl.emitIn(t, "acme", named("tev", markerEventName, ""))[0], one)
			check("the name in another tenant", cl.emitIn(t, "beta", named("tev", markerEventName, ""))[0], one)
			check("the name in another stream", cl.emitIn(t, "", named("other", markerEventName, ""))[0], one)

			results := cl.emitIn(t, "", named("ev", "pair", ""), named("ev", "pair", "ON CONFLICT IGNORE"))
			check("the first EMIT of a name in a transaction", results[0], one)
			check("the second EMIT of the name in the transaction", results[1], none)
			cl.failsIn(t, "", exists, named("ev", "twice", ""), named("ev", "twice", ""))
			check("the name of a transaction that failed", cl.emitIn(t, "", named("ev", "twice", ""))[0], one)

			cl.emitIn(t, "", sqlStep("INSERT INTO keys (id, name) VALUES (1, 'k'), (2, 'k'), (3, 'j')"))
			from := cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('from', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED name ON CONFLICT IGNORE FROM keys ORDER BY id RETURNING type"))[0]
			check("an EMIT ... FROM whose rows have one name twice", from, typeRows("from", "from"))

			var steps []*osmiav1.SqlStep
			for i, visibility := range []string{"VISIBLE AT TIMESTAMP '2000-01-01T00:00:00Z'", "VISIBLE AT NOW()", "VISIBLE AFTER INTERVAL '0 seconds'", "VISIBLE AFTER INTERVAL '-1 hour'"} {
				name := "visible-" + strconv.Itoa(i)
				steps = append(steps, sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'')"+visibility+" NAMED $p1 RETURNING type", stringValue(name)), named("ev", name, ""))
			}
			for i, r := range cl.emitIn(t, "", steps...) {
				check("the EMIT "+strconv.Itoa(i)+" of a transaction with events visible at the commit", r, one)
			}
			for i := range 4 {
				cl.failsIn(t, "", exists, named("ev", "visible-"+strconv.Itoa(i), ""))
			}

			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('past', X'') VISIBLE AT TIMESTAMP '2000-01-01T00:00:00Z' NAMED 'gone'"))
			check("the name of a visible event", cl.emitIn(t, "", named("ev", "gone", ""))[0], one)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('soon', X'') VISIBLE AFTER INTERVAL '1 minute' NAMED 'soon'"))
			advance(time.Minute)
			checkVisible(t, c, cl, "SELECT type FROM ev WHERE type = 'soon'", typeColumn, typeRows("soon"))
			check("the name of an event that became visible", cl.emitIn(t, "", named("ev", "soon", ""))[0], one)

			res := cl.sendNotRecorded(t, inTenant("", sqlStep("EMIT INTO ev (type, payload) VALUES ('held', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED 'held' RETURNING _receipt")))
			receipt := receiptOf(t, res.GetResults()[0])
			results = cl.emitIn(t, "", sqlStep("CANCEL ON ev RECEIPT $p1", receipt), named("ev", "held", ""))
			check("the name of an event that the transaction canceled", results[1], one)
			cl.failsIn(t, "", exists, named("ev", "held", ""))
		},
	})
}

// A NULL name, from NAMED NULL, a parameter, or a row of EMIT ... FROM,
// gives an event without a name, and ON CONFLICT does not act on it: an
// EMIT with ON CONFLICT IGNORE emits the event as a scheduled event without
// a name, in a Stream and in a Queue, and RETURNING returns it with a NULL
// _name. In one EMIT ... FROM, a row with a name that a scheduled event has
// emits no event, and the rows with a NULL name emit their events. An empty
// name fails with INVALID_VALUE, also with ON CONFLICT IGNORE.
func TestANullNameEmitsAnEventWithoutANameWithOnConflict(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM sev (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE QUEUE qev (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE TABLE keys (id INT64, type STRING, name Nullable(STRING), PRIMARY KEY (id))"))
			cl.emitIn(t, "", sqlStep("INSERT INTO keys (id, type, name) VALUES (1, 'from-null-1', NULL), (2, 'from-taken', 'taken'), (3, 'from-null-3', NULL)"))
			nameColumns := []*osmiav1.Column{{Name: "type", Type: "Nullable(STRING)"}, {Name: "_name", Type: "Nullable(STRING)"}}
			unnamed := func(types ...string) []*osmiav1.Row {
				out := make([]*osmiav1.Row, len(types))
				for i, typ := range types {
					out[i] = values(stringValue(typ), nullValue())
				}
				return out
			}
			for _, target := range []string{"sev", "qev"} {
				emit := func(typ, clauses string) string {
					return "EMIT INTO " + target + " (type, payload) VALUES ('" + typ + "', X'') " + clauses
				}
				cl.emitIn(t, "", sqlStep(emit("taken", "VISIBLE AFTER INTERVAL '1 hour' NAMED 'taken'")))
				results := cl.emitIn(t, "",
					sqlStep(emit("literal", "VISIBLE AFTER INTERVAL '1 hour' NAMED NULL ON CONFLICT IGNORE")),
					sqlStep(emit("param", "VISIBLE AFTER $p1 NAMED $p2 ON CONFLICT IGNORE"), intervalValue(3600, 0), nullValue()),
					sqlStep(emit("at", "VISIBLE AT NOW() + INTERVAL '1 hour' NAMED NULL ON CONFLICT IGNORE")),
					sqlStep(emit("reject", "VISIBLE AFTER INTERVAL '1 hour' NAMED NULL ON CONFLICT REJECT")),
					sqlStep("EMIT INTO "+target+" (type, payload) VALUES ('rows', X''), ('rows', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED NULL ON CONFLICT IGNORE"),
				)
				for i, want := range []uint64{1, 1, 1, 1, 2} {
					checkCount(t, target+": the EMIT "+strconv.Itoa(i)+" with a NULL name", results[i], want)
				}
				returned := cl.emitIn(t, "", sqlStep(emit("returned", "VISIBLE AFTER INTERVAL '1 hour' NAMED NULL ON CONFLICT IGNORE RETURNING type, _name")))
				checkResult(t, target+": RETURNING of an EMIT with a NULL name", returned[0], nameColumns, unnamed("returned"), true)
				from := cl.emitIn(t, "", sqlStep("EMIT INTO "+target+" (type, payload) VALUES (type, X'') VISIBLE AFTER INTERVAL '1 hour' NAMED name ON CONFLICT IGNORE FROM keys ORDER BY id RETURNING type, _name"))
				checkResult(t, target+": an EMIT ... FROM with a NULL name and a name that is taken", from[0], nameColumns, unnamed("from-null-1", "from-null-3"), true)
				unnest := cl.emitIn(t, "", sqlStep("EMIT INTO "+target+" (type, payload) VALUES (u.t, X'') VISIBLE AFTER INTERVAL '1 hour' NAMED u.n ON CONFLICT IGNORE FROM unnest($p1) AS u(t STRING, n Nullable(STRING)) RETURNING type, _name",
					arrayValue(structValue(stringValue("unnest-taken"), stringValue("taken")), structValue(stringValue("unnest-null"), nullValue()))))
				checkResult(t, target+": an EMIT ... FROM unnest() with a name that is taken and a NULL name", unnest[0], nameColumns, unnamed("unnest-null"), true)
				for _, step := range []*osmiav1.SqlStep{
					sqlStep(emit("empty", "VISIBLE AFTER INTERVAL '1 hour' NAMED '' ON CONFLICT IGNORE")),
					sqlStep(emit("empty", "VISIBLE AFTER INTERVAL '1 hour' NAMED $p1 ON CONFLICT IGNORE"), stringValue("")),
				} {
					cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, step)
				}
				cl.checkQueryIn(t, "", "SELECT type, _name FROM scheduled_events("+target+") WHERE _name IS NULL ORDER BY type", nameColumns,
					unnamed("at", "from-null-1", "from-null-3", "literal", "param", "reject", "returned", "rows", "rows", "unnest-null"), true)
				cl.checkQueryIn(t, "", "SELECT type, _name FROM scheduled_events("+target+") WHERE _name IS NOT NULL", nameColumns,
					[]*osmiav1.Row{values(stringValue("taken"), stringValue("taken"))}, true)
			}
		},
	})
}

// CANCEL ON <stream> RECEIPT deletes a scheduled event at the commit: the
// event never becomes visible. Its count is 1. A receipt is valid while its event is scheduled. A CANCEL of an
// event that became visible, also at its commit, that was canceled, or that
// TRUNCATE STREAM, PURGE TENANT, or DROP STREAM deleted, of an event of
// another target, and of a string that is no receipt, fails with
// RECEIPT_INVALID, and a CANCEL ON a dropped Stream with OBJECT_NOT_FOUND.
// The target is a Stream or a Queue whose partition is the partition of
// the transaction: another target fails with OBJECT_NOT_FOUND, and another
// partition with INVALID_REQUEST. A receipt twice in one
// transaction fails with INVALID_REQUEST, and a NULL receipt with
// INVALID_VALUE. A transaction with a tenant ID cancels the events of its
// tenant, and one without a tenant ID the events with no tenant: a receipt
// of another tenant fails with TENANT_MISMATCH. A CANCEL of a transaction
// that aborts cancels nothing.
func TestCancelDeletesAScheduledEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents), sqlStep("CREATE STREAM dropped "+globalEvents))
			advance := stopClock(t, c.configuration, cl, control)
			emitInto := func(stream, typ, visibility string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO " + stream + " (type, payload) VALUES ('" + typ + "', X'') " + visibility + " RETURNING _receipt")
			}
			emit := func(typ, visibility string) *osmiav1.SqlStep { return emitInto("ev", typ, visibility) }
			res := cl.sendNotRecorded(t, inTenant("",
				emit("canceled", "VISIBLE AFTER INTERVAL '1 hour'"),
				emit("kept", "VISIBLE AFTER INTERVAL '1 hour'"),
				emit("soon", "VISIBLE AFTER INTERVAL '1 minute'"),
				emit("now", "VISIBLE AT NOW()"),
				emit("truncated", "VISIBLE AFTER INTERVAL '1 hour'"),
				sqlStep("EMIT INTO dropped (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt"),
			))
			receipts := map[string]*osmiav1.Value{}
			for i, typ := range []string{"canceled", "kept", "soon", "now", "truncated", "dropped"} {
				receipts[typ] = receiptOf(t, res.GetResults()[i])
			}
			res = cl.sendNotRecorded(t, inTenant("acme", emitInto("tev", "acme", "VISIBLE AFTER INTERVAL '1 hour'")))
			receipts["acme"] = receiptOf(t, res.GetResults()[0])
			res = cl.sendNotRecorded(t, inTenant("acme", emitInto("tev", "purged", "VISIBLE AFTER INTERVAL '1 hour'")))
			receipts["purged"] = receiptOf(t, res.GetResults()[0])

			invalid := failure{code: connect.CodeFailedPrecondition, reason: "RECEIPT_INVALID", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.ev"}}
			invalidTev := failure{code: connect.CodeFailedPrecondition, reason: "RECEIPT_INVALID", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.tev"}}
			invalidGQ := failure{code: connect.CodeFailedPrecondition, reason: "RECEIPT_INVALID", metadata: map[string]string{"objectType": "QUEUE", "objectName": "public.gq"}}
			invalidTQ := failure{code: connect.CodeFailedPrecondition, reason: "RECEIPT_INVALID", metadata: map[string]string{"objectType": "QUEUE", "objectName": "public.tq"}}
			cancel := func(typ string) *osmiav1.SqlStep { return sqlStep("CANCEL ON ev RECEIPT $p1", receipts[typ]) }
			tenantCancel := func(typ string) *osmiav1.SqlStep { return sqlStep("CANCEL ON tev RECEIPT $p1", receipts[typ]) }
			checkCount(t, "a CANCEL", cl.emitIn(t, "", cancel("canceled"))[0], 1)
			// The commit checks the receipt, so the error has no stepIndex.
			checkFailure(t, "a CANCEL of a canceled event", cl.executeTx(t, inTenant("", cancel("canceled"))), invalid)
			checkFailure(t, "a CANCEL of an event that was visible at its commit", cl.executeTx(t, inTenant("", cancel("now"))), invalid)
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, cancel("kept"), cancel("kept"))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CANCEL ON ev RECEIPT NULL"))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CANCEL ON ev RECEIPT $p1", nullValue()))
			cl.failsIn(t, "", invalid, sqlStep("CANCEL ON ev RECEIPT $p1", stringValue(markerReceipt)))
			changed := []byte(receipts["kept"].GetStringValue())
			changed[len(changed)/2] ^= 'A' ^ 'B'
			cl.failsIn(t, "", invalid, sqlStep("CANCEL ON ev RECEIPT $p1", stringValue(string(changed))))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "21"}}, sqlStep("CANCEL ON ev RECEIPT 5"))
			mismatch := failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}
			cl.failsIn(t, "", mismatch, cancel("acme"))
			cl.failsIn(t, "acme", mismatch, tenantCancel("kept"))
			cl.failsIn(t, "beta", mismatch, tenantCancel("acme"))
			cl.failsIn(t, "", failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}, cancel("kept"), sqlStep("SELECT 1 / 0"))
			checkCount(t, "a CANCEL after a transaction that aborted with a CANCEL", cl.emitIn(t, "", cancel("kept"))[0], 1)

			cl.emitIn(t, "", sqlStep("TRUNCATE STREAM ev"))
			checkFailure(t, "a CANCEL after TRUNCATE STREAM", cl.executeTx(t, inTenant("", cancel("truncated"))), invalid)
			cl.emitIn(t, "acme", sqlStep("PURGE TENANT FORCE"))
			checkFailure(t, "a CANCEL after PURGE TENANT", cl.executeTx(t, inTenant("acme", tenantCancel("purged"))), invalidTev)
			cl.failsIn(t, "", invalid, cancel("dropped"))
			cl.execDDL(t, sqlStep("DROP STREAM dropped"))
			cl.failsIn(t, "", failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.dropped"}},
				sqlStep("CANCEL ON dropped RECEIPT $p1", receipts["dropped"]))

			// CANCEL names a Stream or a Queue, and checks its partition
			// before the receipt.
			cl.execDDL(t, sqlStep("CREATE QUEUE tq (ws tk_string, a INT64) TENANT KEY (ws)"), sqlStep("CREATE QUEUE gq (a INT64)"), sqlStep("CREATE CONSUMER w ON ev"))
			wrongPartition := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			cl.failsIn(t, "", wrongPartition, sqlStep("CANCEL ON tq RECEIPT $p1", receipts["kept"]))
			cl.failsIn(t, "acme", wrongPartition, sqlStep("CANCEL ON gq NAMED 'n'"))
			cl.failsIn(t, "", invalidGQ, sqlStep("CANCEL ON gq RECEIPT $p1", receipts["kept"]))
			cl.failsIn(t, "acme", invalidTQ, sqlStep("CANCEL ON tq RECEIPT $p1", receipts["acme"]))
			checkCount(t, "a CANCEL by a name that no event of the queue has", cl.emitIn(t, "acme", sqlStep("CANCEL ON tq NAMED 'n'"))[0], 0)
			for _, target := range []string{"w", "missing"} {
				got := cl.executeTx(t, inTenant("", sqlStep("CANCEL ON "+target+" RECEIPT $p1", receipts["kept"])))
				if got.code != connect.CodeNotFound || got.reason != "OBJECT_NOT_FOUND" {
					t.Errorf("CANCEL ON %s = %v, want OBJECT_NOT_FOUND", target, got)
				}
			}

			res = cl.sendNotRecorded(t, inTenant("",
				emit("kept", "VISIBLE AFTER INTERVAL '1 hour'"),
				emit("soon", "VISIBLE AFTER INTERVAL '1 minute'"),
				emit("canceled", "VISIBLE AFTER INTERVAL '1 hour'"),
			))
			receipts["kept"], receipts["soon"], receipts["canceled"] = receiptOf(t, res.GetResults()[0]), receiptOf(t, res.GetResults()[1]), receiptOf(t, res.GetResults()[2])
			cl.emitIn(t, "", cancel("canceled"))
			advance(time.Minute)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("soon"))
			checkFailure(t, "a CANCEL of an event that became visible", cl.executeTx(t, inTenant("", cancel("soon"))), invalid)
			advance(time.Hour)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("kept", "soon"))
		},
	})
}

// CANCEL ON <stream> NAMED <name> deletes at the commit the scheduled
// event with the name of the Stream and of the tenant of the transaction,
// or of a Stream without TENANT KEY in a transaction without a tenant ID. Its count is 1.
// When no scheduled event has the name, it cancels nothing, and its count is
// 0: also after the event became visible, after a CANCEL of the event in the
// same transaction, and after a transaction that canceled it. It finds an
// event that an earlier EMIT of its transaction gave the name. A
// transaction that aborts cancels nothing. A NULL name fails with
// INVALID_VALUE, and a name that is not STRING with TYPE_MISMATCH.
func TestCancelByNameDeletesTheScheduledEventWithTheName(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM other "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			advance := stopClock(t, c.configuration, cl, control)
			emit := func(stream, typ, name, after string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO "+stream+" (type) VALUES ('"+typ+"') VISIBLE AFTER INTERVAL '"+after+"' NAMED $p1", stringValue(name))
			}
			cancel := func(name string) *osmiav1.SqlStep { return sqlStep("CANCEL ON ev NAMED $p1", stringValue(name)) }
			scheduled := func(tenant string, want ...string) {
				t.Helper()
				stream := "ev"
				if tenant != "" {
					stream = "tev"
				}
				cl.checkTx(t, tenant, "SELECT type FROM scheduled_events("+stream+") ORDER BY _seq", typeColumn, typeRows(want...), true)
			}
			cl.emitIn(t, "", emit("ev", "x", "x", "1 hour"), emit("ev", "kept", "kept", "1 hour"), emit("other", "x", "x", "1 hour"), emit("ev", "soon", "soon", "1 minute"))
			cl.emitIn(t, "acme", emit("tev", "x", "x", "1 hour"))

			checkCount(t, "a CANCEL by name", cl.emitIn(t, "", cancel("x"))[0], 1)
			scheduled("", "kept", "soon")
			scheduled("acme", "x")
			cl.checkQueryIn(t, "", "SELECT type FROM scheduled_events(other)", typeColumn, typeRows("x"), true)
			checkCount(t, "a CANCEL of a name that a CANCEL canceled", cl.emitIn(t, "", cancel("x"))[0], 0)
			checkCount(t, "a CANCEL of a name that no event has", cl.emitIn(t, "", cancel("none"))[0], 0)
			checkCount(t, "a CANCEL by name in a tenant", cl.emitIn(t, "acme", sqlStep("CANCEL ON public.tev NAMED 'x'"))[0], 1)
			scheduled("acme")

			results := cl.emitIn(t, "", emit("ev", "own", "own", "1 hour"), cancel("own"), cancel("own"), cancel("kept"), cancel("kept"))
			for i, want := range []uint64{1, 1, 0, 1, 0} {
				checkCount(t, "the statement "+strconv.Itoa(i)+" of a transaction that emits and cancels by name", results[i], want)
			}
			scheduled("", "soon")

			cl.emitIn(t, "", emit("ev", "kept", "kept", "1 hour"))
			cl.failsIn(t, "", failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}, cancel("kept"), sqlStep("SELECT 1 / 0"))
			scheduled("", "soon", "kept")
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CANCEL ON ev NAMED NULL"))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CANCEL ON ev NAMED $p1", nullValue()))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "19"}}, sqlStep("CANCEL ON ev NAMED 5"))

			advance(time.Minute)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("soon"))
			checkCount(t, "a CANCEL of the name of an event that became visible", cl.emitIn(t, "", cancel("soon"))[0], 0)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("soon"))
		},
	})
}

// A CANCEL by name decides its event when it runs. When the event becomes
// visible after the snapshot of an interactive transaction with the CANCEL,
// the commit fails with TX_CONFLICT, which names the read of the event
// name, and cancels nothing: the event stays
// visible. The CANCEL in a new transaction finds no event, and its count is
// 0.
func TestACancelByNameConflictsWithTheEventBecomingVisible(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
		advance := stopClock(t, c.configuration, cl, control)
		cl.batch(t, sqlStep("EMIT INTO ev (type) VALUES ('soon') VISIBLE AFTER INTERVAL '1 minute' NAMED 'n'"))

		a := cl.begin(t, &osmiav1.BeginTx{})
		checkCount(t, "a CANCEL by name before the event becomes visible", a.run(t, sqlStep("CANCEL ON ev NAMED 'n'")), 1)
		advance(time.Minute)
		checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("soon"))
		wantError(t, "CommitTx after the event became visible", a.commit(t), connect.CodeAborted, "TX_CONFLICT",
			map[string]string{"objectType": "STREAM", "objectName": "public.ev", "keyType": "EVENT_NAME"})
		checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("soon"))

		b := cl.begin(t, &osmiav1.BeginTx{})
		checkCount(t, "a CANCEL by name after the event became visible", b.run(t, sqlStep("CANCEL ON ev NAMED 'n'")), 0)
		if got := b.commit(t); got.code != 0 {
			t.Errorf("CommitTx of a CANCEL that found no event = %v, want committed", got)
		}
	}))
}

// An EMIT with VISIBLE AT or VISIBLE AFTER whose values are parameters is a
// scheduled event, and one with a name is unique. RETURNING gives the
// receipt of the event, and the times that the commit gives it. One whose
// name conflicts with ON CONFLICT IGNORE emits no event, and returns no row.
// A batch with an idempotency key replays these results. A parameter of a
// name or of a visibility that breaks its rule fails as the clause does.
func TestAnEmitTakesItsVisibilityAndNameFromParameters(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING of an interactive EMIT cannot read the times that the commit gives"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			hour := intervalValue(3600, 0)
			past := timestampValue(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).Unix(), 0)
			const returning = " RETURNING _receipt, _event_id, _seq, _emitted_at, _visible_at"
			req := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "scheduled",
				Steps: []*osmiav1.SqlStep{
					sqlStep("EMIT INTO ev (type, payload) VALUES ('sql', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON CONFLICT IGNORE RETURNING _receipt"),
					sqlStep("EMIT INTO ev (type, payload) VALUES ('named', X'') VISIBLE AFTER $p1 NAMED $p2"+returning, hour, stringValue(markerEventName)),
					sqlStep("EMIT INTO ev (type, payload) VALUES ('past', X'') VISIBLE AT $p1"+returning, past),
					sqlStep("EMIT INTO ev (type, payload) VALUES ('ignored', X'') VISIBLE AFTER $p1 NAMED $p2 ON CONFLICT IGNORE"+returning, hour, stringValue(markerEventName)),
					sqlStep("EMIT INTO ev (type, payload) VALUES ('n', X'') VISIBLE AFTER $p1 NAMED 'n' ON CONFLICT IGNORE"+returning, hour),
					sqlStep("EMIT INTO ev (type, payload) VALUES ('plain', X'')" + returning),
				},
			}
			first := cl.sendNotRecorded(t, req)
			res := first.GetResults()
			if len(res) != 6 {
				t.Fatalf("the batch gave %v, want six results", res)
			}
			row := func(i int) []*osmiav1.Value {
				t.Helper()
				rows := res[i].GetRows().GetRows()
				if len(rows) != 1 {
					t.Fatalf("the EMIT %d returned %v, want one row", i, rows)
				}
				return rows[0].GetValues()
			}
			for _, i := range []int{1, 2} {
				if v := row(i); v[0].GetStringValue() == "" || v[1].GetUuidValue() == "" || v[2].GetUint64Value() == 0 {
					t.Errorf("the EMIT %d returned %v, want an event with a receipt", i, v)
				}
			}
			named, inPast := row(1), row(2)
			if !named[4].GetTimestampValue().AsTime().Equal(named[3].GetTimestampValue().AsTime().Add(time.Hour)) || !inPast[4].GetTimestampValue().AsTime().Equal(inPast[3].GetTimestampValue().AsTime()) {
				t.Errorf("the scheduled event returned %v, and the event of the past %v, want _visible_at an hour after _emitted_at, and at it", named, inPast)
			}
			for _, i := range []int{3, 4} {
				if res[i].GetChangedCount() != 0 || len(res[i].GetRows().GetRows()) != 0 {
					t.Errorf("the EMIT %d whose name conflicts returned %v, want changed_count 0 and no row", i, res[i])
				}
			}
			if plain := row(5); !isNull(plain[0]) || plain[2].GetUint64Value() == 0 {
				t.Errorf("the EMIT with no visibility returned %v, want an event with no receipt", plain)
			}
			second := cl.sendNotRecorded(t, req)
			second.Replayed = false
			if !proto.Equal(first, second) {
				t.Errorf("the second request = %v, want the first response %v", second, first)
			}
			cl.checkQueryIn(t, "", "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("past", "plain"), true)
			cl.emitIn(t, "", sqlStep("CANCEL ON ev RECEIPT $p1", named[0]))
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('again', X'') VISIBLE AFTER $p1 NAMED $p2", hour, stringValue(markerEventName)))

			for _, f := range []struct {
				name string
				step *osmiav1.SqlStep
				want failure
			}{
				{"a name that a scheduled event has", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER $p1 NAMED $p2", hour, stringValue(markerEventName)), failure{code: connect.CodeAlreadyExists, reason: "NAMED_EVENT_EXISTS", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.ev"}}},
				{"a name with ON CONFLICT REJECT", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER $p1 NAMED $p2 ON CONFLICT REJECT", hour, stringValue(markerEventName)), failure{code: connect.CodeAlreadyExists, reason: "NAMED_EVENT_EXISTS", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.ev"}}},
				{"a name of 256 bytes", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER $p1 NAMED $p2", hour, stringValue(markerEventName+strings.Repeat("n", 256-len(markerEventName)))), failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"a name with a control character", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER $p1 NAMED $p2", hour, stringValue(markerEventName+"\t")), failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"a VISIBLE AFTER with a part of a microsecond", sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER $p1", intervalValue(0, 1)), failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO ev (type, payload) VALUES ('ok', X'')"), f.step}})
				f.want.metadata = withField(f.want.metadata, "stepIndex", "1")
				checkFailure(t, "an EMIT with "+f.name, got, f.want)
			}
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO ev (type, payload) VALUES ('e', X'') VISIBLE AFTER $p1", intervalValue(315576000000, 0))}})
			checkFailure(t, "an EMIT with a VISIBLE AFTER of more than 365 days", got, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE", metadata: map[string]string{"stepIndex": "0"}})
			cl.checkQueryIn(t, "", "SELECT type FROM ev ORDER BY _seq", typeColumn, typeRows("past", "plain"), true)
		},
	})
}

// An interactive transaction returns the receipt of a scheduled event before
// its commit, and the commit gives the event that receipt. A CANCEL of
// that receipt in the transaction releases the name of the event, so a later
// EMIT of the transaction can give the name again. An idempotency key
// replays the commit.
func TestAnInteractiveTransactionCancelsItsOwnScheduledEvent(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
		named := "EMIT INTO ev (type, payload) VALUES ($p1, X'') VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' "
		var answers []*osmiav1.CommitTxResult
		var returned [][]string
		for range 2 {
			stream, err := cl.db.Transaction(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			answer, err := exchange(stream, beginMessage(&osmiav1.BeginTx{IdempotencyKey: "own"}))
			if err != nil {
				t.Fatal(err)
			}
			if answer.GetBegun() != nil {
				var ids []string
				step := func(st *osmiav1.SqlStep) *osmiav1.StepResult {
					t.Helper()
					answer, err := exchange(stream, executeMessage(st))
					if err != nil {
						t.Fatalf("%s: %v", st.GetSql(), err)
					}
					return answer.GetStep()
				}
				first := step(sqlStep(named+"RETURNING _event_id, _receipt", stringValue("first")))
				row := first.GetRows().GetRows()
				if first.GetChangedCount() != 1 || len(row) != 1 || row[0].GetValues()[1].GetStringValue() == "" {
					t.Fatalf("the first EMIT gave %v, want one event with a receipt", first)
				}
				ids = append(ids, row[0].GetValues()[0].GetUuidValue(), row[0].GetValues()[1].GetStringValue())
				if ignored := step(sqlStep(named+"ON CONFLICT IGNORE RETURNING _event_id", stringValue("ignored"))); ignored.GetChangedCount() != 0 || len(ignored.GetRows().GetRows()) != 0 {
					t.Errorf("the EMIT of the name of the first event gave %v, want no event", ignored)
				}
				step(sqlStep("CANCEL ON ev RECEIPT $p1", stringValue(ids[1])))
				again := step(sqlStep(named+"RETURNING _event_id, _receipt", stringValue("again")))
				row = again.GetRows().GetRows()
				if again.GetChangedCount() != 1 || len(row) != 1 {
					t.Fatalf("the EMIT after the CANCEL gave %v, want one event", again)
				}
				ids = append(ids, row[0].GetValues()[0].GetUuidValue(), row[0].GetValues()[1].GetStringValue())
				returned = append(returned, ids)
				if answer, err = exchange(stream, commitMessage); err != nil {
					t.Fatal(err)
				}
			}
			answers = append(answers, answer.GetCommitted())
			if err := stream.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if len(returned) != 1 || answers[0].GetReplayed() || !answers[1].GetReplayed() {
			t.Fatalf("the commits gave %v, want a commit, and then the same with replayed", answers)
		}
		scheduled := cl.queryNotRecorded(t, "", "SELECT _event_id, _receipt FROM scheduled_events(ev)")
		if len(scheduled) != 1 || scheduled[0].GetValues()[0].GetUuidValue() != returned[0][2] || scheduled[0].GetValues()[1].GetStringValue() != returned[0][3] {
			t.Errorf("the Stream has the scheduled events %v, and the statements returned %v, want the event of the EMIT after the CANCEL alone, with its ID and receipt", scheduled, returned[0])
		}
		got := cl.executeTx(t, inTenant("", sqlStep("CANCEL ON ev RECEIPT $p1", stringValue(returned[0][1]))))
		checkFailure(t, "a CANCEL of the canceled event", got, failure{code: connect.CodeFailedPrecondition, reason: "RECEIPT_INVALID", metadata: map[string]string{"objectType": "STREAM", "objectName": "public.ev"}})
		cl.emitIn(t, "", sqlStep("CANCEL ON ev RECEIPT $p1", stringValue(returned[0][3])))
	}))
}
