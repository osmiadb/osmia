package conformance

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The tests in this file emit scheduled events with VISIBLE AT and VISIBLE
// AFTER, give them names with NAMED, and cancel them with CANCEL. A receipt
// differs from run to run, so the calls that return one are not recorded.

// typeColumn is the column type of the events, as RETURNING type and SELECT
// type give it.
var typeColumn = []*osmiav1.Column{{Name: "type", Type: "STRING"}}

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
	awaitRows(t, cl, sql, want)
}

// checkCount fails the test when the result r of a statement that returns no
// row does not have the count want.
func checkCount(t *testing.T, what string, r *osmiav1.StepResult, want uint64) {
	t.Helper()
	if r.GetCount() != want || len(r.GetRows().GetRows()) != 0 {
		t.Errorf("%s gave %v, want the count %d and no row", what, r, want)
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
// visible at the commit, with the commit time as its visible_at. An EMIT
// with a visibility returns a receipt, and one without returns NULL.
func TestAScheduledEventBecomesVisibleAtItsTime(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			advance := stopClock(t, c.configuration, cl, control)
			scheduled := "RETURNING receipt IS NOT NULL AS scheduled"
			results := cl.emitIn(t, "",
				sqlStep("EMIT INTO ev TYPE 'at' PAYLOAD X'01' VISIBLE AT NOW() + INTERVAL '1 hour' "+scheduled),
				sqlStep("EMIT INTO ev TYPE 'after' PAYLOAD X'02' VISIBLE AFTER ? "+scheduled, intervalValue(2*3600, 0)),
				sqlStep("EMIT INTO ev TYPE 'now' PAYLOAD X'03' VISIBLE AT NOW() "+scheduled),
				sqlStep("EMIT INTO ev TYPE 'past' PAYLOAD X'04' VISIBLE AT ? "+scheduled, timestampValue(946684800, 0)),
				sqlStep("EMIT INTO ev TYPE 'zero' PAYLOAD X'05' VISIBLE AFTER INTERVAL '0 seconds' "+scheduled),
				sqlStep("EMIT INTO ev TYPE 'negative' PAYLOAD X'06' VISIBLE AFTER INTERVAL '-1 hour' "+scheduled),
				sqlStep("EMIT INTO ev TYPE 'plain' PAYLOAD X'07' RETURNING receipt"),
			)
			for i, r := range results[:6] {
				checkResult(t, "the RETURNING of the EMIT "+strconv.Itoa(i), r, []*osmiav1.Column{{Name: "scheduled", Type: "BOOL"}}, []*osmiav1.Row{values(boolValue(true))}, true)
			}
			checkResult(t, "the RETURNING of an EMIT with no visibility", results[6], []*osmiav1.Column{{Name: "receipt", Type: "Nullable(STRING)"}}, []*osmiav1.Row{values(nullValue())}, true)
			sql := "SELECT type FROM ev ORDER BY seq"
			visibleNow := typeRows("now", "past", "zero", "negative", "plain")
			cl.checkQueryIn(t, "", sql, typeColumn, visibleNow, true)
			cl.checkQueryIn(t, "", "SELECT type FROM ev WHERE visible_at = emitted_at ORDER BY seq", typeColumn, visibleNow, true)
			advance(59 * time.Minute)
			cl.checkQueryIn(t, "", sql, typeColumn, visibleNow, true)
			advance(time.Minute)
			checkVisible(t, c, cl, sql, typeColumn, typeRows("at", "now", "past", "zero", "negative", "plain"))
			advance(time.Hour)
			checkVisible(t, c, cl, sql, typeColumn, typeRows("at", "after", "now", "past", "zero", "negative", "plain"))
			cl.checkQueryIn(t, "", "SELECT seq, type, visible_at - emitted_at = INTERVAL '2 hours' AS exact FROM ev WHERE type = 'after'", []*osmiav1.Column{
				{Name: "seq", Type: "UINT64"}, {Name: "type", Type: "STRING"}, {Name: "exact", Type: "BOOL"},
			}, []*osmiav1.Row{values(uint64Value(2), stringValue("after"), boolValue(true))}, true)
			cl.checkQueryIn(t, "", "SELECT seq, visible_at - emitted_at > INTERVAL '59 minutes' AND visible_at - emitted_at <= INTERVAL '1 hour' AS near FROM ev WHERE type = 'at'", []*osmiav1.Column{
				{Name: "seq", Type: "UINT64"}, {Name: "near", Type: "BOOL"},
			}, []*osmiav1.Row{values(uint64Value(1), boolValue(true))}, true)
		},
	})
}

// VISIBLE AT, VISIBLE AFTER, and NAMED take a TIMESTAMP, an INTERVAL, and a
// STRING, and fail with INVALID_VALUE for NULL. A name has 1 to 255 bytes of
// UTF-8 and no control character. A commit whose commit time plus the
// period of VISIBLE AFTER is after the end of the range of TIMESTAMP fails
// with VALUE_OUT_OF_RANGE.
func TestTheValuesOfAScheduledEmit(t *testing.T) {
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
			emit := func(clauses string) string { return "EMIT INTO ev TYPE 'e' PAYLOAD X'' " + clauses }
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
				{emit("VISIBLE AT ?"), []*osmiav1.Value{nullValue()}, invalidValue},
				{emit("VISIBLE AFTER NULL"), nil, invalidValue},
				{emit("VISIBLE AFTER INTERVAL '1 hour' NAMED NULL"), nil, invalidValue},
				{emit("VISIBLE AFTER INTERVAL '1 hour' NAMED ''"), nil, invalidValue},
				{emit("VISIBLE AFTER INTERVAL '1 hour' NAMED ?"), name(markerEventName + strings.Repeat("n", 256-len(markerEventName))), invalidValue},
				{emit("VISIBLE AFTER INTERVAL '1 hour' NAMED ?"), name(markerEventName + "\n"), invalidValue},
				{emit("VISIBLE AT NOW() NAMED ?"), name("a\u0085" + markerEventName), invalidValue},
				{emit("VISIBLE AT 5"), nil, mismatch(emit("VISIBLE AT 5"), "5")},
				{emit("VISIBLE AFTER NOW()"), nil, mismatch(emit("VISIBLE AFTER NOW()"), "NOW()")},
				{emit("VISIBLE AT NOW() NAMED 7"), nil, mismatch(emit("VISIBLE AT NOW() NAMED 7"), "7")},
			} {
				cl.fails(t, f.want, sqlStep(f.sql, f.params...))
			}
			results := cl.emitIn(t, "",
				sqlStep(emit("VISIBLE AFTER INTERVAL '1 hour' NAMED ?"), stringValue(strings.Repeat("n", 255))),
				sqlStep(emit("VISIBLE AFTER INTERVAL '1 hour' NAMED ?"), stringValue(strings.Repeat("é", 127)+"n")),
				sqlStep(emit("VISIBLE AT TIMESTAMP '9999-12-31T23:59:59.999999Z'")),
				sqlStep(emit("VISIBLE AFTER INTERVAL '3650 days'")),
			)
			for i, r := range results {
				if r.GetCount() != 1 {
					t.Errorf("the scheduled EMIT %d has the count %d, want 1", i, r.GetCount())
				}
			}
			got := cl.executeTx(t, inTenant("", sqlStep(emit("VISIBLE AFTER INTERVAL '315576000000 seconds'"))))
			checkFailure(t, "an EMIT whose visible_at is after the end of TIMESTAMP", got, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"})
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
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE STREAM other"), sqlStep("CREATE TABLE keys (id INT64, name STRING, PRIMARY KEY (id))"))
			advance := stopClock(t, c.configuration, cl, control)
			named := func(stream, name, conflict string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO "+stream+" TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED ? "+conflict+" RETURNING type", stringValue(name))
			}
			exists := failure{code: connect.CodeAlreadyExists, reason: "NAMED_EVENT_EXISTS"}
			one, none := typeRows("e"), []*osmiav1.Row(nil)
			check := func(what string, r *osmiav1.StepResult, want []*osmiav1.Row) {
				t.Helper()
				checkResult(t, what, r, typeColumn, want, true)
			}
			check("the first EMIT of a name", cl.emitIn(t, "", named("ev", markerEventName, ""))[0], one)
			cl.failsIn(t, "", exists, named("ev", markerEventName, ""))
			cl.failsIn(t, "", exists, named("ev", markerEventName, "ON CONFLICT REJECT"))
			check("an EMIT that ignores the conflict", cl.emitIn(t, "", named("ev", markerEventName, "ON CONFLICT IGNORE"))[0], none)
			check("the name in another tenant", cl.emitIn(t, "acme", named("ev", markerEventName, ""))[0], one)
			check("the name in another stream", cl.emitIn(t, "", named("other", markerEventName, ""))[0], one)

			results := cl.emitIn(t, "", named("ev", "pair", ""), named("ev", "pair", "ON CONFLICT IGNORE"))
			check("the first EMIT of a name in a transaction", results[0], one)
			check("the second EMIT of the name in the transaction", results[1], none)
			cl.failsIn(t, "", exists, named("ev", "twice", ""), named("ev", "twice", ""))
			check("the name of a transaction that failed", cl.emitIn(t, "", named("ev", "twice", ""))[0], one)

			cl.emitIn(t, "", sqlStep("INSERT INTO keys (id, name) VALUES (1, 'k'), (2, 'k'), (3, 'j')"))
			from := cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'from' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED name ON CONFLICT IGNORE FROM keys ORDER BY id RETURNING type"))[0]
			check("an EMIT ... FROM whose rows have one name twice", from, typeRows("from", "from"))

			var steps []*osmiav1.SqlStep
			for i, visibility := range []string{"VISIBLE AT TIMESTAMP '2000-01-01T00:00:00Z'", "VISIBLE AT NOW()", "VISIBLE AFTER INTERVAL '0 seconds'", "VISIBLE AFTER INTERVAL '-1 hour'"} {
				name := "visible-" + strconv.Itoa(i)
				steps = append(steps, sqlStep("EMIT INTO ev TYPE 'e' PAYLOAD X'' "+visibility+" NAMED ? RETURNING type", stringValue(name)), named("ev", name, ""))
			}
			for i, r := range cl.emitIn(t, "", steps...) {
				check("the EMIT "+strconv.Itoa(i)+" of a transaction with events visible at the commit", r, one)
			}
			for i := range 4 {
				cl.failsIn(t, "", exists, named("ev", "visible-"+strconv.Itoa(i), ""))
			}

			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'past' PAYLOAD X'' VISIBLE AT TIMESTAMP '2000-01-01T00:00:00Z' NAMED 'gone'"))
			check("the name of a visible event", cl.emitIn(t, "", named("ev", "gone", ""))[0], one)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev TYPE 'soon' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 minute' NAMED 'soon'"))
			advance(time.Minute)
			checkVisible(t, c, cl, "SELECT type FROM ev WHERE type = 'soon'", typeColumn, typeRows("soon"))
			check("the name of an event that became visible", cl.emitIn(t, "", named("ev", "soon", ""))[0], one)

			res := cl.sendNotRecorded(t, inTenant("", sqlStep("EMIT INTO ev TYPE 'held' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'held' RETURNING receipt")))
			receipt := receiptOf(t, res.GetResults()[0])
			results = cl.emitIn(t, "", sqlStep("CANCEL ?", receipt), named("ev", "held", ""))
			check("the name of an event that the transaction canceled", results[1], one)
			cl.failsIn(t, "", exists, named("ev", "held", ""))
		},
	})
}

// CANCEL deletes a scheduled event at the commit: the event never becomes
// visible. Its count is 1. A receipt is valid while its event is scheduled. A CANCEL of an
// event that became visible, also at its commit, that was canceled, or that
// TRUNCATE STREAM, PURGE TENANT, or DROP STREAM deleted, and of a string that
// is no receipt, fails with RECEIPT_INVALID. A receipt twice in one
// transaction fails with INVALID_REQUEST, and a NULL receipt with
// INVALID_VALUE. A transaction with a tenant ID cancels the events of its
// tenant, and one without a tenant ID the events with no tenant: another
// receipt fails with TENANT_MISMATCH. A CANCEL of a transaction that aborts
// cancels nothing.
func TestCancelDeletesAScheduledEvent(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE STREAM dropped"))
			advance := stopClock(t, c.configuration, cl, control)
			emit := func(typ, visibility string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO ev TYPE '" + typ + "' PAYLOAD X'' " + visibility + " RETURNING receipt")
			}
			res := cl.sendNotRecorded(t, inTenant("",
				emit("canceled", "VISIBLE AFTER INTERVAL '1 hour'"),
				emit("kept", "VISIBLE AFTER INTERVAL '1 hour'"),
				emit("soon", "VISIBLE AFTER INTERVAL '1 minute'"),
				emit("now", "VISIBLE AT NOW()"),
				emit("truncated", "VISIBLE AFTER INTERVAL '1 hour'"),
				sqlStep("EMIT INTO dropped TYPE 'e' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' RETURNING receipt"),
			))
			receipts := map[string]*osmiav1.Value{}
			for i, typ := range []string{"canceled", "kept", "soon", "now", "truncated", "dropped"} {
				receipts[typ] = receiptOf(t, res.GetResults()[i])
			}
			res = cl.sendNotRecorded(t, inTenant("acme", emit("acme", "VISIBLE AFTER INTERVAL '1 hour'")))
			receipts["acme"] = receiptOf(t, res.GetResults()[0])
			res = cl.sendNotRecorded(t, inTenant("acme", emit("purged", "VISIBLE AFTER INTERVAL '1 hour'")))
			receipts["purged"] = receiptOf(t, res.GetResults()[0])

			invalid := failure{code: connect.CodeFailedPrecondition, reason: "RECEIPT_INVALID"}
			cancel := func(typ string) *osmiav1.SqlStep { return sqlStep("CANCEL ?", receipts[typ]) }
			checkCount(t, "a CANCEL", cl.emitIn(t, "", cancel("canceled"))[0], 1)
			// The commit checks the receipt, so the error has no stepIndex.
			checkFailure(t, "a CANCEL of a canceled event", cl.executeTx(t, inTenant("", cancel("canceled"))), invalid)
			checkFailure(t, "a CANCEL of an event that was visible at its commit", cl.executeTx(t, inTenant("", cancel("now"))), invalid)
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}, cancel("kept"), cancel("kept"))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CANCEL NULL"))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CANCEL ?", nullValue()))
			cl.failsIn(t, "", invalid, sqlStep("CANCEL ?", stringValue(markerReceipt)))
			changed := []byte(receipts["kept"].GetStringValue())
			changed[len(changed)/2] ^= 'A' ^ 'B'
			cl.failsIn(t, "", invalid, sqlStep("CANCEL ?", stringValue(string(changed))))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "7"}}, sqlStep("CANCEL 5"))
			mismatch := failure{code: connect.CodeInvalidArgument, reason: "TENANT_MISMATCH"}
			cl.failsIn(t, "", mismatch, cancel("acme"))
			cl.failsIn(t, "acme", mismatch, cancel("kept"))
			cl.failsIn(t, "beta", mismatch, cancel("acme"))
			cl.failsIn(t, "", failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}, cancel("kept"), sqlStep("SELECT 1 / 0"))
			checkCount(t, "a CANCEL after a transaction that aborted with a CANCEL", cl.emitIn(t, "", cancel("kept"))[0], 1)

			cl.emitIn(t, "", sqlStep("TRUNCATE STREAM ev"))
			checkFailure(t, "a CANCEL after TRUNCATE STREAM", cl.executeTx(t, inTenant("", cancel("truncated"))), invalid)
			cl.emitIn(t, "acme", sqlStep("PURGE TENANT 'acme'"))
			checkFailure(t, "a CANCEL after PURGE TENANT", cl.executeTx(t, inTenant("acme", cancel("purged"))), invalid)
			cl.execDDL(t, sqlStep("DROP STREAM dropped"))
			cl.failsIn(t, "", invalid, cancel("dropped"))

			res = cl.sendNotRecorded(t, inTenant("",
				emit("kept", "VISIBLE AFTER INTERVAL '1 hour'"),
				emit("soon", "VISIBLE AFTER INTERVAL '1 minute'"),
				emit("canceled", "VISIBLE AFTER INTERVAL '1 hour'"),
			))
			receipts["kept"], receipts["soon"], receipts["canceled"] = receiptOf(t, res.GetResults()[0]), receiptOf(t, res.GetResults()[1]), receiptOf(t, res.GetResults()[2])
			cl.emitIn(t, "", cancel("canceled"))
			advance(time.Minute)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY seq", typeColumn, typeRows("soon"))
			checkFailure(t, "a CANCEL of an event that became visible", cl.executeTx(t, inTenant("", cancel("soon"))), invalid)
			advance(time.Hour)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY seq", typeColumn, typeRows("kept", "soon"))
		},
	})
}

// CANCEL FROM <stream> NAMED <name> deletes at the commit the scheduled
// event with the name of the Stream and of the tenant of the transaction,
// or with no tenant in a transaction without a tenant ID. Its count is 1.
// When no scheduled event has the name, it cancels nothing, and its count is
// 0: also after the event became visible, after a CANCEL of the event in the
// same transaction, and after a transaction that canceled it. It finds an
// event that an earlier EMIT of its transaction gave the name. A
// transaction that aborts cancels nothing. A NULL name fails with
// INVALID_VALUE, and a name that is not STRING with TYPE_MISMATCH.
func TestCancelByNameDeletesTheScheduledEventWithTheName(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE STREAM other"))
			advance := stopClock(t, c.configuration, cl, control)
			emit := func(stream, typ, name, after string) *osmiav1.SqlStep {
				return sqlStep("EMIT INTO "+stream+" TYPE '"+typ+"' VISIBLE AFTER INTERVAL '"+after+"' NAMED ?", stringValue(name))
			}
			cancel := func(name string) *osmiav1.SqlStep { return sqlStep("CANCEL FROM ev NAMED ?", stringValue(name)) }
			scheduled := func(tenant string, want ...string) {
				t.Helper()
				cl.checkTx(t, tenant, "SELECT type FROM scheduled_events(ev) ORDER BY seq", typeColumn, typeRows(want...), true)
			}
			cl.emitIn(t, "", emit("ev", "x", "x", "1 hour"), emit("ev", "kept", "kept", "1 hour"), emit("other", "x", "x", "1 hour"), emit("ev", "soon", "soon", "1 minute"))
			cl.emitIn(t, "acme", emit("ev", "x", "x", "1 hour"))

			checkCount(t, "a CANCEL by name", cl.emitIn(t, "", cancel("x"))[0], 1)
			scheduled("", "kept", "soon")
			scheduled("acme", "x")
			cl.checkQueryIn(t, "", "SELECT type FROM scheduled_events(other)", typeColumn, typeRows("x"), true)
			checkCount(t, "a CANCEL of a name that a CANCEL canceled", cl.emitIn(t, "", cancel("x"))[0], 0)
			checkCount(t, "a CANCEL of a name that no event has", cl.emitIn(t, "", cancel("none"))[0], 0)
			checkCount(t, "a CANCEL by name in a tenant", cl.emitIn(t, "acme", sqlStep("CANCEL FROM public.ev NAMED 'x'"))[0], 1)
			scheduled("acme")

			results := cl.emitIn(t, "", emit("ev", "own", "own", "1 hour"), cancel("own"), cancel("own"), cancel("kept"), cancel("kept"))
			for i, want := range []uint64{1, 1, 0, 1, 0} {
				checkCount(t, "the statement "+strconv.Itoa(i)+" of a transaction that emits and cancels by name", results[i], want)
			}
			scheduled("", "soon")

			cl.emitIn(t, "", emit("ev", "kept", "kept", "1 hour"))
			cl.failsIn(t, "", failure{code: connect.CodeOutOfRange, reason: "DIVISION_BY_ZERO"}, cancel("kept"), sqlStep("SELECT 1 / 0"))
			scheduled("", "soon", "kept")
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CANCEL FROM ev NAMED NULL"))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep("CANCEL FROM ev NAMED ?", nullValue()))
			cl.failsIn(t, "", failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": "21"}}, sqlStep("CANCEL FROM ev NAMED 5"))

			advance(time.Minute)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY seq", typeColumn, typeRows("soon"))
			checkCount(t, "a CANCEL of the name of an event that became visible", cl.emitIn(t, "", cancel("soon"))[0], 0)
			checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY seq", typeColumn, typeRows("soon"))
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
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev"))
		advance := stopClock(t, c.configuration, cl, control)
		cl.batch(t, sqlStep("EMIT INTO ev TYPE 'soon' VISIBLE AFTER INTERVAL '1 minute' NAMED 'n'"))

		a := cl.begin(t, &osmiav1.BeginTx{})
		checkCount(t, "a CANCEL by name before the event becomes visible", a.run(t, sqlStep("CANCEL FROM ev NAMED 'n'")), 1)
		advance(time.Minute)
		checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY seq", typeColumn, typeRows("soon"))
		wantError(t, "CommitTx after the event became visible", a.commit(t), connect.CodeAborted, "TX_CONFLICT",
			map[string]string{"objectType": "stream", "objectName": "public.ev", "keyType": "EVENT_NAME"})
		checkVisible(t, c, cl, "SELECT type FROM ev ORDER BY seq", typeColumn, typeRows("soon"))

		b := cl.begin(t, &osmiav1.BeginTx{})
		checkCount(t, "a CANCEL by name after the event became visible", b.run(t, sqlStep("CANCEL FROM ev NAMED 'n'")), 0)
		if got := b.commit(t); got.code != 0 {
			t.Errorf("CommitTx of a CANCEL that found no event = %v, want committed", got)
		}
	}))
}

// A structured emit with visible_at or visible_after is a scheduled event,
// and one with a name is unique as an EMIT with NAMED is. Its result has
// the receipt of the event. One whose name conflicts with ON_CONFLICT_IGNORE
// emits no event: its result has ignored, and no other field. A batch with
// an idempotency key replays these results. A name without a visibility
// fails with INVALID_REQUEST.
func TestAStructuredEmitHasAVisibilityAndAName(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("a structured emit is a field of a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			after := &osmiav1.EmitMutation_VisibleAfter{VisibleAfter: durationpb.New(time.Hour)}
			past := &osmiav1.EmitMutation_VisibleAt{VisibleAt: timestamppb.New(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))}
			req := &osmiav1.ExecuteTxRequest{
				IdempotencyKey: "scheduled",
				Statements:     []*osmiav1.SqlStep{sqlStep("EMIT INTO ev TYPE 'sql' PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON CONFLICT IGNORE RETURNING receipt")},
				Emits: []*osmiav1.EmitMutation{
					{Stream: "ev", Type: "named", Visibility: after, Name: markerEventName},
					{Stream: "ev", Type: "past", Visibility: past},
					{Stream: "ev", Type: "ignored", Visibility: after, Name: markerEventName, OnConflict: osmiav1.EmitMutation_ON_CONFLICT_IGNORE},
					{Stream: "ev", Type: "n", Visibility: after, Name: "n", OnConflict: osmiav1.EmitMutation_ON_CONFLICT_IGNORE},
					{Stream: "ev", Type: "plain"},
				},
			}
			first := cl.sendNotRecorded(t, req)
			emits := first.GetEmits()
			if len(emits) != 5 {
				t.Fatalf("the batch gave %v, want five results", emits)
			}
			for i, e := range []*osmiav1.EmitResult{emits[0], emits[1]} {
				if e.GetIgnored() || e.GetReceipt() == "" || e.GetEventId() == "" || e.GetSeq() == 0 {
					t.Errorf("the result of the emit %d is %v, want an event with a receipt", i, e)
				}
			}
			if !emits[0].GetVisibleAt().AsTime().Equal(emits[0].GetEmittedAt().AsTime().Add(time.Hour)) || !emits[1].GetVisibleAt().AsTime().Equal(emits[1].GetEmittedAt().AsTime()) {
				t.Errorf("the scheduled event has %v, and the event of the past %v, want visible_at an hour after emitted_at, and at it", emits[0], emits[1])
			}
			if !proto.Equal(emits[2], &osmiav1.EmitResult{Ignored: true}) || !proto.Equal(emits[3], &osmiav1.EmitResult{Ignored: true}) {
				t.Errorf("the results of the emits whose names conflict are %v and %v, want ignored alone", emits[2], emits[3])
			}
			if emits[4].GetReceipt() != "" || emits[4].GetIgnored() || emits[4].GetSeq() == 0 {
				t.Errorf("the result of the emit with no visibility is %v, want an event with no receipt", emits[4])
			}
			second := cl.sendNotRecorded(t, req)
			second.Replayed = false
			if !proto.Equal(first, second) {
				t.Errorf("the second request = %v, want the first response %v", second, first)
			}
			cl.checkQueryIn(t, "", "SELECT type FROM ev ORDER BY seq", typeColumn, typeRows("past", "plain"), true)
			cl.emitIn(t, "", sqlStep("CANCEL ?", stringValue(emits[0].GetReceipt())))
			cl.emitTx(t, &osmiav1.ExecuteTxRequest{Emits: []*osmiav1.EmitMutation{{Stream: "ev", Type: "again", Visibility: after, Name: markerEventName}}})

			for _, f := range []struct {
				name string
				emit *osmiav1.EmitMutation
				want failure
			}{
				{"a name that a scheduled event has", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Visibility: after, Name: markerEventName}, failure{code: connect.CodeAlreadyExists, reason: "NAMED_EVENT_EXISTS"}},
				{"a name with ON_CONFLICT_REJECT", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Visibility: after, Name: markerEventName, OnConflict: osmiav1.EmitMutation_ON_CONFLICT_REJECT}, failure{code: connect.CodeAlreadyExists, reason: "NAMED_EVENT_EXISTS"}},
				{"a name without a visibility", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Name: markerEventName}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}},
				{"a name of 256 bytes", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Visibility: after, Name: markerEventName + strings.Repeat("n", 256-len(markerEventName))}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"a name with a control character", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Visibility: after, Name: markerEventName + "\t"}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
				{"a visible_after with a part of a microsecond", &osmiav1.EmitMutation{Stream: "ev", Type: "e", Visibility: &osmiav1.EmitMutation_VisibleAfter{VisibleAfter: &durationpb.Duration{Nanos: 1}}}, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}},
			} {
				got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Emits: []*osmiav1.EmitMutation{{Stream: "ev", Type: "ok"}, f.emit}})
				f.want.metadata = withField(f.want.metadata, "emitIndex", "1")
				checkFailure(t, "a structured emit with "+f.name, got, f.want)
			}
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Emits: []*osmiav1.EmitMutation{{Stream: "ev", Type: "e", Visibility: &osmiav1.EmitMutation_VisibleAfter{VisibleAfter: &durationpb.Duration{Seconds: 315576000000}}}}})
			checkFailure(t, "a structured emit whose visible_at is after the end of TIMESTAMP", got, failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"})
			cl.checkQueryIn(t, "", "SELECT type FROM ev ORDER BY seq", typeColumn, typeRows("past", "plain"), true)
		},
	})
}

// An interactive transaction returns the receipt of a scheduled event before
// its commit, and the answer to CommitTx has the same receipt. A CANCEL of
// that receipt in the transaction releases the name of the event, so a later
// EMIT of the transaction can give the name again. An idempotency key
// replays the receipts.
func TestAnInteractiveTransactionCancelsItsOwnScheduledEvent(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev"))
		named := "EMIT INTO ev TYPE ? PAYLOAD X'' VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' "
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
				first := step(sqlStep(named+"RETURNING event_id, receipt", stringValue("first")))
				row := first.GetRows().GetRows()
				if first.GetCount() != 1 || len(row) != 1 || row[0].GetValues()[1].GetStringValue() == "" {
					t.Fatalf("the first EMIT gave %v, want one event with a receipt", first)
				}
				ids = append(ids, row[0].GetValues()[0].GetUuidValue(), row[0].GetValues()[1].GetStringValue())
				if ignored := step(sqlStep(named+"ON CONFLICT IGNORE RETURNING event_id", stringValue("ignored"))); ignored.GetCount() != 0 || len(ignored.GetRows().GetRows()) != 0 {
					t.Errorf("the EMIT of the name of the first event gave %v, want no event", ignored)
				}
				step(sqlStep("CANCEL ?", stringValue(ids[1])))
				again := step(sqlStep(named+"RETURNING event_id, receipt", stringValue("again")))
				row = again.GetRows().GetRows()
				if again.GetCount() != 1 || len(row) != 1 {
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
		emits := answers[0].GetEmits()
		if len(returned) != 1 || len(emits) != 2 || !answers[1].GetReplayed() {
			t.Fatalf("the commits gave %v, want two events, and then the same with replayed", answers)
		}
		for i, e := range emits {
			if e.GetEventId() != returned[0][2*i] || e.GetReceipt() != returned[0][2*i+1] || !proto.Equal(e, answers[1].GetEmits()[i]) {
				t.Errorf("the commit gave the event %v, and the statement returned %v, want the same ID and receipt, and the same in the replay", e, returned[0][2*i:2*i+2])
			}
		}
		got := cl.executeTx(t, inTenant("", sqlStep("CANCEL ?", stringValue(returned[0][1]))))
		checkFailure(t, "a CANCEL of the canceled event", got, failure{code: connect.CodeFailedPrecondition, reason: "RECEIPT_INVALID"})
		cl.emitIn(t, "", sqlStep("CANCEL ?", stringValue(returned[0][3])))
	}))
}
