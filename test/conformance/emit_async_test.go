package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file send EMIT ASYNC INTO from transactions of each
// partition to the Streams and the Queues of each partition, and check what
// the statement checks and returns. The delivery of the events to their
// receivers is not what they check.

// asyncTargets are the statements that create the targets of the tests:
// shop_events and jobs have TENANT KEY of two tenant types, and
// global_events and gq have none.
var asyncTargets = []*osmiav1.SqlStep{
	sqlStep(createTKString), sqlStep(createTKInt64),
	sqlStep("CREATE STREAM shop_events (ws tk_string, n INT64, note Nullable(STRING) DEFAULT 'none', CONSTRAINT n_ok CHECK (n >= 0)) TENANT KEY (ws)"),
	sqlStep("CREATE QUEUE jobs (k tk_int64, n INT64) TENANT KEY (k)"),
	sqlStep("CREATE STREAM global_events (n INT64)"),
	sqlStep("CREATE QUEUE gq (n INT64)"),
}

// An EMIT ASYNC INTO goes from a transaction of a tenant, or of no tenant, to
// a Stream or a Queue of any partition: of the same tenant, of another
// tenant of the same tenant type or of another tenant type, or without
// TENANT KEY. The column of TENANT KEY names the receiver, and a value of
// another tenant is no TENANT_MISMATCH. RETURNING gives _event_id, the
// columns, _ordering_key, _headers, _name, which is NULL, and _emitted_at
// and _caused_by, which the commit gives.
func TestEmitAsyncGoesFromAnyPartitionToAnyPartition(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("RETURNING of the values that the commit gives is in ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, asyncTargets...)
			seven := ofType("tk_int64", "7")
			for _, from := range []string{"acme", seven, ""} {
				res := cl.emitIn(t, from,
					sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES ('acme', 1), ('beta', 2) ORDERING KEY 'o' HEADERS MAP['h' => 'v'] RETURNING _event_id IS NOT NULL AS id, ws, n, note, _ordering_key, _headers, _name, _emitted_at IS NOT NULL AS at, _caused_by"),
					sqlStep("EMIT ASYNC INTO jobs (k, n) VALUES (7, 3), (8, 4)"),
					sqlStep("EMIT ASYNC INTO global_events (n) VALUES (5)"),
					sqlStep("EMIT ASYNC INTO gq (n) VALUES (6) RETURNING n"),
				)
				checkResult(t, "the RETURNING of an EMIT ASYNC INTO", res[0], []*osmiav1.Column{
					{Name: "id", Type: "BOOL"}, {Name: "ws", Type: "public.tk_string"}, {Name: "n", Type: "INT64"}, {Name: "note", Type: "Nullable(STRING)"},
					{Name: "_ordering_key", Type: "Nullable(STRING)"}, {Name: "_headers", Type: "Map(STRING, STRING)"}, {Name: "_name", Type: "Nullable(STRING)"},
					{Name: "at", Type: "BOOL"}, {Name: "_caused_by", Type: "Array(UUID)"},
				}, []*osmiav1.Row{
					values(boolValue(true), stringValue("acme"), int64Value(1), stringValue("none"), stringValue("o"), mapValue(stringValue("h"), stringValue("v")), nullValue(), boolValue(true), arrayValue()),
					values(boolValue(true), stringValue("beta"), int64Value(2), stringValue("none"), stringValue("o"), mapValue(stringValue("h"), stringValue("v")), nullValue(), boolValue(true), arrayValue()),
				}, true)
				checkCount(t, "the EMIT ASYNC INTO jobs", res[1], 2)
				checkCount(t, "the EMIT ASYNC INTO global_events", res[2], 1)
				checkResult(t, "the EMIT ASYNC INTO gq", res[3], []*osmiav1.Column{{Name: "n", Type: "INT64"}}, []*osmiav1.Row{values(int64Value(6))}, true)
			}
		},
	})
}

// An EMIT ASYNC INTO a target with TENANT KEY writes the column of TENANT
// KEY, also from a transaction of the tenant type of the target, or fails
// with INVALID_REQUEST. A NULL in it fails with NOT_NULL_VIOLATION, and a
// value that is no tenant ID with INVALID_VALUE. VISIBLE AT, VISIBLE AFTER,
// NAMED, ON CONFLICT, and RETURNING of _seq, _visible_at, _receipt, or *
// fail with INVALID_REQUEST. A target that is no Stream or Queue fails with
// OBJECT_NOT_FOUND, a Schedule with INVALID_REQUEST, and the values of an
// event follow NOT NULL and CHECK as in an EMIT.
func TestEmitAsyncChecksItsTargetAndItsClauses(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, append(slices.Clone(asyncTargets), sqlStep("CREATE TABLE tab (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE SCHEDULE sch WITH (cron = '0 * * * *')"))...)
			invalid := map[string]string{}
			withStream := func(kv ...string) map[string]string {
				m := map[string]string{"objectType": "STREAM", "objectName": "public.shop_events"}
				for i := 0; i < len(kv); i += 2 {
					m[kv[i]] = kv[i+1]
				}
				return m
			}
			for _, f := range []struct {
				tenant string
				sql    string
				code   connect.Code
				reason string
				meta   map[string]string
			}{
				{"acme", "EMIT ASYNC INTO shop_events (n) VALUES (1)", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"", "EMIT ASYNC INTO shop_events (n) VALUES (1)", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO shop_events (ws, n) VALUES (NULL, 1)", connect.CodeFailedPrecondition, "NOT_NULL_VIOLATION", withStream("column", "ws")},
				{"acme", "EMIT ASYNC INTO shop_events (ws, n) VALUES ('', 1)", connect.CodeInvalidArgument, "INVALID_VALUE", invalid},
				{"acme", "EMIT ASYNC INTO shop_events (ws, n) VALUES ('beta', NULL)", connect.CodeFailedPrecondition, "NOT_NULL_VIOLATION", withStream("column", "n")},
				{"acme", "EMIT ASYNC INTO shop_events (ws, n) VALUES ('beta', -1)", connect.CodeFailedPrecondition, "CHECK_VIOLATION", withStream("constraint", "n_ok")},
				{"acme", "EMIT ASYNC INTO global_events (n) VALUES (1) VISIBLE AFTER INTERVAL '1 hour'", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO global_events (n) VALUES (1) VISIBLE AT TIMESTAMP '2099-01-01 00:00:00'", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO global_events (n) VALUES (1) VISIBLE AFTER INTERVAL '1 hour' NAMED 'x' ON CONFLICT IGNORE", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO global_events (n) VALUES (1) RETURNING _seq", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO global_events (n) VALUES (1) RETURNING _visible_at", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO global_events (n) VALUES (1) RETURNING _receipt", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO global_events (n) VALUES (1) RETURNING *", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
				{"acme", "EMIT ASYNC INTO tab (id) VALUES (1)", connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "STREAM", "objectName": "public.tab"}},
				{"acme", "EMIT ASYNC INTO nothing (id) VALUES (1)", connect.CodeNotFound, "OBJECT_NOT_FOUND", map[string]string{"objectType": "STREAM", "objectName": "public.nothing"}},
				{"acme", "EMIT ASYNC INTO sch", connect.CodeInvalidArgument, "INVALID_REQUEST", invalid},
			} {
				cl.failsWithin(t, f.tenant, sqlStep(f.sql), f.code, f.reason, f.meta)
			}
		},
	})
}

// An EMIT ASYNC INTO with FROM emits one event for each row of its query, in
// the order of ORDER BY: the query follows a LINK to a SHARED table, and
// reads a SHARED table in a scalar subquery, in EXISTS, and in IN. With FROM
// unnest(<parameter>) and ON ROW ERROR SKIP, a row whose event fails is
// skipped and named in the RowErrors, and the rows of RETURNING have the
// positions of their input rows. The replay of the idempotency key of the
// transaction returns the same result.
func TestEmitAsyncTakesTheRowsOfAQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the replay of an idempotency key is in ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, append(slices.Clone(asyncTargets),
				sqlStep("CREATE TABLE plans (id INT64, name STRING, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE holders (ws tk_string, id INT64, shop tk_string, plan INT64, LINK pl (plan) TO plans, PRIMARY KEY (ws, id)) TENANT KEY (ws)"),
			)...)
			cl.batch(t, sqlStep("INSERT INTO plans (id, name) VALUES (1, 'basic'), (2, 'pro')"))
			cl.batchIn(t, "acme", sqlStep("INSERT INTO holders (id, shop, plan) VALUES (1, 'shop-b', 1), (2, 'shop-a', 1), (3, 'shop-c', 2), (4, 'shop-d', 9)"))
			res := cl.emitIn(t, "acme", sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES (h.shop, h.id) FROM holders AS h "+
				"WHERE h.pl.name = 'basic' AND EXISTS (SELECT 1 FROM plans AS p WHERE p.id = h.plan) AND h.plan IN (SELECT id FROM plans) AND (SELECT count(*) FROM plans) = 2 "+
				"ORDER BY h.shop RETURNING ws, n"))
			checkResult(t, "the EMIT ASYNC INTO with FROM", res[0], []*osmiav1.Column{{Name: "ws", Type: "public.tk_string"}, {Name: "n", Type: "INT64"}},
				[]*osmiav1.Row{values(stringValue("shop-a"), int64Value(2)), values(stringValue("shop-b"), int64Value(1))}, false)

			row := func(ws *osmiav1.Value, n int64) *osmiav1.Value { return structValue(ws, int64Value(n)) }
			req := inTenant("acme", sqlStep("EMIT ASYNC INTO shop_events (ws, n) VALUES (u.ws, u.n) FROM unnest($p1) AS u(ws Nullable(tk_string), n INT64) ON ROW ERROR SKIP RETURNING n",
				arrayValue(row(stringValue("x"), 1), row(nullValue(), 2), row(stringValue("y"), -3), row(stringValue("z"), 4))))
			req.IdempotencyKey = "async-1"
			got := cl.emitTx(t, req)
			checkSkipped(t, "the EMIT ASYNC INTO with ON ROW ERROR SKIP", got.GetResults()[0], []int64{1, 4}, []uint32{0, 3}, []string{"1 NOT_NULL_VIOLATION", "2 CHECK_VIOLATION"})
			replay := cl.emitTx(t, req)
			if !replay.GetReplayed() || len(replay.GetResults()) != 1 || !slices.Equal(replay.GetResults()[0].GetReturnedRowIndices(), []uint32{0, 3}) || !slices.Equal(skippedRows(replay.GetResults()[0]), skippedRows(got.GetResults()[0])) {
				t.Errorf("the replay of the EMIT ASYNC INTO = %v, want replayed with the same result as %v", replay, got)
			}
		},
	})
}

// RETURNING of EMIT ASYNC INTO reads _emitted_at and _caused_by in
// ExecuteTx and in the steps of CommitTx, which commit, and fails with
// INVALID_REQUEST in a statement of an interactive transaction before its
// commit and in a dry run, which read the other columns.
func TestEmitAsyncReturnsTheValuesOfTheCommitOnlyAtTheCommit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, asyncTargets...)
		const committed = "EMIT ASYNC INTO global_events (n) VALUES (1) RETURNING n, _emitted_at IS NOT NULL AS at, _caused_by"
		const early = "EMIT ASYNC INTO global_events (n) VALUES (2) RETURNING n, _event_id IS NOT NULL AS id"
		cols := []*osmiav1.Column{{Name: "n", Type: "INT64"}, {Name: "at", Type: "BOOL"}, {Name: "_caused_by", Type: "Array(UUID)"}}

		tx := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "an EMIT ASYNC INTO in an interactive transaction", tx.run(t, sqlStep(early)), []*osmiav1.Column{{Name: "n", Type: "INT64"}, {Name: "id", Type: "BOOL"}},
			[]*osmiav1.Row{values(int64Value(2), boolValue(true))}, true)
		got, _ := tx.execute(t, sqlStep(committed))
		checkFailure(t, "an EMIT ASYNC INTO ... RETURNING _emitted_at before CommitTx", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})

		tx = cl.begin(t, &osmiav1.BeginTx{})
		got, res := tx.commitWithSteps(t, sqlStep(committed))
		if got.code != 0 || res == nil {
			t.Fatalf("CommitTx with an EMIT ASYNC INTO in its steps = %v, want committed", got)
		}
		checkResult(t, "the RETURNING of an EMIT ASYNC INTO of CommitTx", res.GetResults()[0], cols, []*osmiav1.Row{values(int64Value(1), boolValue(true), arrayValue())}, true)

		checkResult(t, "the RETURNING of an EMIT ASYNC INTO of ExecuteTx", cl.emitIn(t, "", sqlStep(committed))[0], cols, []*osmiav1.Row{values(int64Value(1), boolValue(true), arrayValue())}, true)
		dry := inTenant("", sqlStep(early))
		dry.DryRun = true
		checkResult(t, "an EMIT ASYNC INTO of a dry run", cl.emitTx(t, dry).GetResults()[0], []*osmiav1.Column{{Name: "n", Type: "INT64"}, {Name: "id", Type: "BOOL"}},
			[]*osmiav1.Row{values(int64Value(2), boolValue(true))}, true)
		dry = inTenant("", sqlStep(committed))
		dry.DryRun = true
		checkFailure(t, "an EMIT ASYNC INTO ... RETURNING _emitted_at of a dry run", cl.executeTx(t, dry), failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST", metadata: map[string]string{"stepIndex": "0"}})
	}))
}

// The outbox of a sender tenant holds up to 64 MiB of events that are not
// delivered: an EMIT ASYNC INTO over it fails with TENANT_QUOTA_EXCEEDED
// with the limit outbox and no object, in ExecuteTx, in a dry run, and in a
// statement of an interactive transaction, and another sender tenant still
// emits. The receiver is fenced, so that no event is delivered.
func TestEmitAsyncStopsAtTheLimitOfTheOutboxOfTheSender(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the limit of the outbox does not depend on the entry point"),
		config: DiskOnly("64 MiB of events of the outbox are held on a disk"),
		send:   BatchOnly("dry_run and a statement of an interactive transaction are in ExecuteTx and Transaction"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, asyncTargets...)
			cl.fenceOf(t, "FENCE TENANT", "rcv", fenceToken("rcv"), sqlStep("FENCE TENANT"))
			// Each event holds 1,040,000 bytes: 64 events fit in 64 MiB, and a
			// 65th does not.
			const eventBytes = 1_040_000
			payload := strings.Repeat("p", eventBytes-16)
			emit := func(n int) *osmiav1.SqlStep {
				return sqlStep(fmt.Sprintf("EMIT ASYNC INTO shop_events (ws, n, note) VALUES ('rcv', u.n, $p1) FROM unnest(ARRAY[%s]) AS u(n)", strings.TrimSuffix(strings.Repeat("1,", n), ",")), stringValue(payload))
			}
			for range 8 {
				cl.emitIn(t, "snd", emit(8))
			}
			full := failure{code: connect.CodeResourceExhausted, reason: "TENANT_QUOTA_EXCEEDED", metadata: map[string]string{"limit": "outbox", "stepIndex": "0"}}
			checkFailure(t, "an EMIT ASYNC INTO over the limit of the outbox", cl.executeTx(t, inTenant("snd", emit(1))), full)
			dry := inTenant("snd", emit(1))
			dry.DryRun = true
			checkFailure(t, "a dry run of an EMIT ASYNC INTO over the limit of the outbox", cl.executeTx(t, dry), full)
			tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("snd")})
			got, _ := tx.execute(t, emit(1))
			checkFailure(t, "an EMIT ASYNC INTO over the limit of the outbox in a transaction", got, failure{code: connect.CodeResourceExhausted, reason: "TENANT_QUOTA_EXCEEDED", metadata: map[string]string{"limit": "outbox"}})
			cl.emitIn(t, "other", emit(1))
		},
	})
}
