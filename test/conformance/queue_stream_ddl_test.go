package conformance

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
)

// The tests in this file create, change, and drop typed Streams and Queues.
// No read shows the definition of a Stream or a Queue, so the tests observe
// a definition by the statements that it makes fail or succeed.

// sqlSyntaxAt is the SQL_SYNTAX failure at the offset of at in sql.
func sqlSyntaxAt(sql, at string) failure {
	return failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(sql, at))}}
}

// queueStreamTables are the tables and the types that the links and the
// columns of the Streams and the Queues of the tests use: shops, of the
// tenant type tk_string, the SHARED table plans, and the table regions,
// which has neither TENANT KEY nor SHARED.
var queueStreamTables = []string{
	createTKString,
	createTKInt64,
	"CREATE TABLE shops (shop tk_string, id INT64, PRIMARY KEY (shop, id)) TENANT KEY (shop)",
	"CREATE TABLE counters (owner tk_int64, id INT64, PRIMARY KEY (owner, id)) TENANT KEY (owner)",
	"CREATE TABLE plans (code STRING, PRIMARY KEY (code)) SHARED",
	"CREATE TABLE regions (id INT64, PRIMARY KEY (id))",
}

// CREATE STREAM and CREATE QUEUE create an object with typed columns, CHECK
// constraints, LINKs to tables, and an optional TENANT KEY after the
// columns. Without (...), the object has no column and no tenant. The events
// have no primary key, no unique constraint, no index, no AUTO_INCREMENT
// column, no ENFORCED link, and no TTL: each fails with INVALID_REQUEST,
// and SHARED and an empty () or WITH () are no part of the statement. A
// LINK points to a table of the scope of the object: of the same tenant
// type or SHARED for an object with TENANT KEY, and without TENANT KEY or
// SHARED for an object without it. A Queue without TENANT KEY takes no
// max_size_per_tenant and no dead_letter_max_size_per_tenant but NULL.
func TestQueueStreamDDLCreate(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(queueStreamTables...)...)
			cl.execDDL(t,
				sqlStep("CREATE STREAM system_events (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE QUEUE jobs"),
				sqlStep("CREATE TYPE amount_t AS INT64"),
				sqlStep("CREATE STREAM invoice_paid (ws tk_string, shop_id INT64, plan STRING, amount amount_t, total INT64, doubled INT64 AS (total * 2) STORED, "+
					"note Nullable(STRING) DEFAULT 'none', paid_at TIMESTAMP DEFAULT NOW(), CHECK (total >= 0), LINK shop (ws, shop_id) TO shops, LINK plan_l (plan) TO plans) "+
					"TENANT KEY (ws) WITH (max_age = '7 days', max_size = '10 GiB', max_size_per_tenant = '100 MiB', on_full = 'DROP_OLDEST')"),
				sqlStep("CREATE QUEUE payment_retries (ws tk_string, plan STRING, attempts Array(INT64), LINK p (plan) TO plans) TENANT KEY (ws) "+
					"WITH (max_size_per_tenant = '64 MiB', max_inflight_per_tenant = 1000, ack_wait = '1 hour', max_deliver = 1000, max_defer = 1000, "+
					"retry_delay_min = '1 millisecond', retry_delay_max = '24 hours', dead_letter_max_age = '1 day', dead_letter_max_size = '1 MiB', dead_letter_max_size_per_tenant = '1 MiB')"),
				sqlStep("CREATE QUEUE welcome (region INT64, plan STRING, template STRING DEFAULT 'welcome', LINK r (region) TO regions, LINK p (plan) TO plans) WITH (max_inflight = 10000)"),
				sqlStep("CREATE QUEUE IF NOT EXISTS jobs (a INT64, PRIMARY KEY (a))"),
				sqlStep("CREATE STREAM IF NOT EXISTS jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			)
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"CREATE QUEUE jobs", existsAlready("QUEUE", "public.jobs")},
				{"CREATE QUEUE system_events", existsAlready("QUEUE", "public.system_events")},
				{"CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))", existsAlready("STREAM", "public.jobs")},
				{"CREATE TABLE jobs (id INT64, PRIMARY KEY (id))", existsAlready("TABLE", "public.jobs")},
				{"CREATE QUEUE \"Bad\"", invalidValue},
				{"CREATE QUEUE nope.q", notFoundOf("SCHEMA", "nope")},
				{"CREATE QUEUE q (_a INT64)", invalidValue},
				{"CREATE STREAM s (a INT64, CONSTRAINT _c CHECK (a > 0))", invalidValue},
				{"CREATE QUEUE q (a INT64, a STRING)", existsAlready("COLUMN", "public.q.a")},
				{"CREATE STREAM s (a INT64, PRIMARY KEY (a))", invalidRequest},
				{"CREATE QUEUE q (a INT64, UNIQUE (a))", invalidRequest},
				{"CREATE STREAM s (a INT64, INDEX (a))", invalidRequest},
				{"CREATE QUEUE q (a INT64 AUTO_INCREMENT)", invalidRequest},
				{"CREATE STREAM s (region INT64, LINK r (region) TO regions ENFORCED)", invalidRequest},
				{"CREATE STREAM s (region INT64, LINK _event_id (region) TO regions)", invalidValue},
				{"CREATE QUEUE q (region INT64, LINK _r (region) TO regions)", invalidValue},
				{"CREATE QUEUE q (at TIMESTAMP, TTL (at))", invalidRequest},
				{"CREATE STREAM s (at TIMESTAMP TTL (at + INTERVAL '1 day') SET NULL)", invalidRequest},
				{"CREATE QUEUE q (ws Nullable(tk_string)) TENANT KEY (ws)", invalidRequest},
				{"CREATE STREAM s (ws STRING) TENANT KEY (ws)", invalidRequest},
				{"CREATE QUEUE q (ws tk_string DEFAULT 'a') TENANT KEY (ws)", invalidRequest},
				{"CREATE STREAM s (ws tk_string AS ('a') STORED) TENANT KEY (ws)", invalidRequest},
				{"CREATE QUEUE q (a INT64) TENANT KEY (nope)", notFoundOf("COLUMN", "public.q.nope")},
				{"CREATE STREAM s (a INT64, LINK x (a) TO system_events)", notFoundOf("TABLE", "public.system_events")},
				{"CREATE STREAM s (a INT64, LINK x (a) TO nope)", notFoundOf("TABLE", "public.nope")},
				{"CREATE QUEUE q (ws tk_string, region INT64, LINK r (region) TO regions) TENANT KEY (ws)", invalidRequest},
				{"CREATE STREAM s (ws tk_string, id INT64, LINK c (ws, id) TO counters) TENANT KEY (ws)", invalidRequest},
				{"CREATE QUEUE q (ws tk_string, id INT64, LINK sh (ws, id) TO shops)", invalidRequest},
				{"CREATE STREAM s (a INT64 DEFAULT NULL, b INT64)", invalidRequest},
				{"CREATE STREAM s WITH (retention = 'LIMITS')", invalidRequest},
				{"CREATE STREAM s WITH (max_size_per_tenant = '1 MiB')", invalidRequest},
				{"CREATE STREAM s WITH (max_age = '999 milliseconds')", invalidValue},
				{"CREATE QUEUE q WITH (max_size_per_tenant = '1 MiB')", invalidRequest},
				{"CREATE QUEUE q WITH (dead_letter_max_size_per_tenant = '1 MiB')", invalidRequest},
				{"CREATE QUEUE q (ws tk_string) TENANT KEY (ws) WITH (dead_letter_max_size_per_tenant = '1023 KiB')", invalidValue},
				{"CREATE QUEUE q WITH (max_inflight_per_tenant = 4)", invalidRequest},
				{"CREATE QUEUE q (ws tk_string) TENANT KEY (ws) WITH (max_inflight = 4)", invalidRequest},
				{"CREATE QUEUE q WITH (max_inflight = 10001)", invalidValue},
				{"CREATE QUEUE q (ws tk_string) TENANT KEY (ws) WITH (max_inflight_per_tenant = 1001)", invalidValue},
				{"CREATE QUEUE q WITH (max_defer = 1001)", invalidValue},
				{"CREATE QUEUE q WITH (max_defer = 0)", invalidValue},
				{"CREATE QUEUE q WITH (max_age = '1 day')", invalidRequest},
				{"CREATE QUEUE q WITH (on_full = 'REJECT')", invalidRequest},
				{"CREATE QUEUE q WITH (retry_delay_min = '2 seconds', retry_delay_max = '1 second')", invalidValue},
				{"CREATE QUEUE q WITH (completed_max_age = '-1 second')", invalidValue},
				{"CREATE QUEUE q WITH (completed_max_age = NULL)", invalidValue},
				{"CREATE QUEUE q WITH (completed_max_size = '1023 KiB')", invalidValue},
				{"CREATE QUEUE q WITH (completed_max_size = NULL)", invalidValue},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			for _, f := range []struct{ sql, at string }{
				{"CREATE STREAM s ()", ")"},
				{"CREATE QUEUE q ()", ")"},
				{"CREATE QUEUE q WITH ()", ")"},
				{"CREATE STREAM s (a INT64) SHARED", "SHARED"},
				{"CREATE QUEUE q (a INT64) SHARED", "SHARED"},
				{"CREATE QUEUE q TENANT KEY (a)", "TENANT"},
			} {
				cl.execDDLFails(t, sqlSyntaxAt(f.sql, f.at), sqlStep(f.sql))
			}
			cl.execDDL(t,
				sqlStep("CREATE STREAM g (a INT64) WITH (max_size_per_tenant = NULL, on_full = 'REJECT')"),
				sqlStep("CREATE QUEUE gq (a INT64) WITH (max_size_per_tenant = NULL, dead_letter_max_age = NULL, dead_letter_max_size = NULL, dead_letter_max_size_per_tenant = NULL)"),
			)
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER QUEUE gq SET (dead_letter_max_size_per_tenant = '1 MiB')"))
			cl.execDDL(t,
				sqlStep("ALTER QUEUE payment_retries SET (dead_letter_max_size_per_tenant = '2 MiB')"),
				sqlStep("ALTER QUEUE payment_retries SET (dead_letter_max_size_per_tenant = NULL)"),
				sqlStep("CREATE QUEUE qc (a INT64) WITH (completed_max_age = '0 seconds', completed_max_size = '1 MiB')"),
				sqlStep("ALTER QUEUE qc SET (completed_max_age = '3650 days', completed_max_size = '16 TiB')"),
			)
		},
	})
}

// A Consumer receives the events of a Stream: CREATE CONSUMER ... ON a
// Queue and SEEK CONSUMER of a Queue fail with OBJECT_NOT_FOUND. START AT
// comes before WITH (...), which takes neither filter nor start_at, and
// takes no settings without WITH. A Consumer of a Stream with TENANT KEY
// takes max_inflight_per_tenant from 1 to 1,000, and a Consumer of a Stream
// without it max_inflight from 1 to 10,000; the other fails with
// INVALID_REQUEST.
func TestQueueStreamDDLConsumers(t *testing.T) {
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
				sqlStep("CREATE STREAM paid (ws tk_string, amount INT64) TENANT KEY (ws)"),
				sqlStep("CREATE STREAM changed (code STRING)"),
				sqlStep("CREATE QUEUE jobs (a INT64)"),
			)
			cl.execDDL(t,
				sqlStep("CREATE CONSUMER billing ON paid START AT EARLIEST WITH (max_inflight_per_tenant = 1000, max_defer = 1, dead_letter_max_size = '1 MiB')"),
				sqlStep("CREATE CONSUMER audit ON paid"),
				sqlStep("CREATE CONSUMER listener ON changed START AT TIMESTAMP '2026-04-01T00:00:00Z' WITH (max_inflight = 10000, ack_wait = '30 seconds')"),
				sqlStep("CREATE CONSUMER latest ON changed START AT LATEST"),
			)
			cl.execDDL(t,
				sqlStep("ALTER CONSUMER billing SET (max_inflight_per_tenant = 1, max_defer = 1000, dead_letter_max_age = NULL)"),
				sqlStep("ALTER CONSUMER listener SET (max_inflight = 1)"),
				sqlStep("CREATE CONSUMER comp ON changed WITH (completed_max_age = '0 seconds', completed_max_size = '1 MiB')"),
				sqlStep("ALTER CONSUMER comp SET (completed_max_age = '3650 days', completed_max_size = '16 TiB')"),
			)
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"CREATE CONSUMER c ON jobs", notFoundOf("STREAM", "public.jobs")},
				{"CREATE CONSUMER c ON jobs WITH (max_inflight = 4)", notFoundOf("STREAM", "public.jobs")},
				{"CREATE CONSUMER c ON paid WITH (filter = '#')", invalidRequest},
				{"CREATE CONSUMER c ON paid WITH (start_at = 'EARLIEST')", invalidRequest},
				{"CREATE CONSUMER c ON paid WITH (max_inflight = 4)", invalidRequest},
				{"CREATE CONSUMER c ON changed WITH (max_inflight_per_tenant = 4)", invalidRequest},
				{"CREATE CONSUMER c ON paid WITH (max_inflight_per_tenant = 1001)", invalidValue},
				{"CREATE CONSUMER c ON changed WITH (max_inflight = 10001)", invalidValue},
				{"CREATE CONSUMER c ON changed WITH (max_defer = 1001)", invalidValue},
				{"CREATE CONSUMER c ON changed START AT TIMESTAMP '2026-04-01 00:00:00'", invalidValue},
				{"CREATE CONSUMER c ON changed WITH (completed_max_age = '-1 second')", invalidValue},
				{"CREATE CONSUMER c ON changed WITH (completed_max_age = NULL)", invalidValue},
				{"CREATE CONSUMER c ON changed WITH (completed_max_size = '1023 KiB')", invalidValue},
				{"CREATE CONSUMER c ON changed WITH (completed_max_size = NULL)", invalidValue},
				{"ALTER CONSUMER billing SET (max_inflight = 4)", invalidRequest},
				{"ALTER CONSUMER listener SET (max_inflight_per_tenant = 4)", invalidRequest},
				{"ALTER CONSUMER listener SET (start_at = 'EARLIEST')", invalidRequest},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			const empty = "CREATE CONSUMER c ON changed WITH ()"
			cl.execDDLFails(t, sqlSyntaxAt(empty, ")"), sqlStep(empty))
			for _, sql := range []string{
				"CREATE CONSUMER c ON changed START AT EARLIEST (max_inflight = 4)",
				"CREATE CONSUMER c ON changed START AT TIMESTAMP '2026-04-01T00:00:00Z' (max_inflight = 4)",
			} {
				cl.execDDLFails(t, sqlSyntaxAt(sql, "("), sqlStep(sql))
			}
			cl.fails(t, notFoundOf("CONSUMER", "public.jobs"), sqlStep("SEEK CONSUMER jobs TO EARLIEST"))
		},
	})
}

// DROP TYPE fails with DEPENDENTS_EXIST while a column of a Stream or a
// Queue uses the type: the column of TENANT KEY, or another column, also
// inside Array, and also when the Stream has events. It succeeds after the
// object or the column goes. The error names the column with the name that
// the object has now.
func TestQueueStreamDDLDropType(t *testing.T) {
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
				sqlStep("CREATE TENANT TYPE owner_t AS STRING"),
				sqlStep("CREATE TYPE money AS INT64"),
				sqlStep("CREATE STREAM paid (ws tk_string, amount INT64) TENANT KEY (ws)"),
				sqlStep("CREATE QUEUE work (owners Array(owner_t), note Nullable(STRING))"),
			)
			cl.batchIn(t, "acme", sqlStep("EMIT INTO paid (amount) VALUES (1)"))
			cl.execDDLFails(t, dependentsExist("COLUMN", "public.paid.ws"), sqlStep("DROP TYPE tk_string"))
			cl.execDDLFails(t, dependentsExist("COLUMN", "public.work.owners"), sqlStep("DROP TYPE owner_t"))
			cl.execDDL(t, sqlStep("ALTER QUEUE work ADD COLUMN m Nullable(money)"))
			cl.execDDLFails(t, dependentsExist("COLUMN", "public.work.m"), sqlStep("DROP TYPE money"))
			cl.execDDL(t, sqlStep("ALTER QUEUE work RENAME TO work2"))
			cl.execDDLFails(t, dependentsExist("COLUMN", "public.work2.m"), sqlStep("DROP TYPE money"))
			cl.execDDL(t, sqlStep("ALTER QUEUE work2 DROP COLUMN m"), sqlStep("DROP TYPE money"))
			cl.execDDL(t, sqlStep("ALTER STREAM paid ADD COLUMN by Nullable(owner_t)"))
			cl.execDDL(t, sqlStep("DROP QUEUE work2"))
			cl.execDDLFails(t, dependentsExist("COLUMN", "public.paid.by"), sqlStep("DROP TYPE owner_t"))
			cl.execDDL(t, sqlStep("ALTER STREAM paid ALTER COLUMN by SET DATA TYPE Nullable(STRING)"), sqlStep("DROP TYPE owner_t"))
			cl.execDDL(t, sqlStep("DROP STREAM paid"), sqlStep("DROP TYPE tk_string"))

			cl.execDDL(t,
				sqlStep("CREATE SCHEMA app"),
				sqlStep("CREATE TENANT TYPE app.tenant_t AS STRING"),
				sqlStep("CREATE QUEUE app.q (t app.tenant_t) TENANT KEY (t)"),
				sqlStep("CREATE STREAM app.s (t app.tenant_t) TENANT KEY (t)"),
			)
			cl.execDDLFails(t, dependentsExist("SCHEMA", "app"), sqlStep("DROP SCHEMA app"))
			cl.execDDL(t, sqlStep("DROP SCHEMA app CASCADE"))
			cl.execDDLFails(t, notFoundOf("SCHEMA", "app"), sqlStep("CREATE QUEUE app.q"))
		},
	})
}

// A default LINK of a Stream or a Queue stops DROP TABLE of its target,
// with DEPENDENTS_EXIST that names the link, and does not stop TRUNCATE
// TABLE. DROP LINK, DROP QUEUE, and DROP STREAM end it. ADD LINK takes no
// ENFORCED.
func TestQueueStreamDDLLinks(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(queueStreamTables...)...)
			cl.execDDL(t,
				sqlStep("CREATE QUEUE welcome (region INT64, plan STRING, LINK r (region) TO regions)"),
				sqlStep("CREATE STREAM orders (ws tk_string, shop INT64, LINK sh (ws, shop) TO shops) TENANT KEY (ws)"),
			)
			cl.execDDL(t, sqlStep("ALTER QUEUE welcome ADD LINK p (plan) TO plans"))
			cl.batch(t, sqlStep("INSERT INTO regions (id) VALUES (1)"), sqlStep("TRUNCATE TABLE regions"), sqlStep("TRUNCATE TABLE plans"))
			cl.batchIn(t, "acme", sqlStep("INSERT INTO shops (shop, id) VALUES ('acme', 1)"), sqlStep("TRUNCATE TABLE shops"))
			cl.execDDLFails(t, dependentsExist("LINK", "public.welcome.r"), sqlStep("DROP TABLE regions"))
			cl.execDDLFails(t, dependentsExist("LINK", "public.welcome.p"), sqlStep("DROP TABLE plans"))
			cl.execDDLFails(t, dependentsExist("LINK", "public.orders.sh"), sqlStep("DROP TABLE shops"))
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER QUEUE welcome ADD LINK p2 (plan) TO plans ENFORCED"))
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER QUEUE welcome ADD LINK sh (region, region) TO shops"))
			cl.execDDLFails(t, notFoundOf("TABLE", "public.orders"), sqlStep("ALTER QUEUE welcome ADD LINK o (plan) TO orders"))
			cl.execDDLFails(t, dependentsExist("LINK", "public.welcome.p"), sqlStep("ALTER QUEUE welcome DROP COLUMN plan"))
			cl.execDDL(t, sqlStep("ALTER QUEUE welcome RENAME TO welcome2"))
			cl.execDDLFails(t, dependentsExist("LINK", "public.welcome2.p"), sqlStep("DROP TABLE plans"))
			cl.execDDL(t, sqlStep("ALTER QUEUE welcome2 DROP LINK p"), sqlStep("DROP TABLE plans"))
			cl.execDDL(t, sqlStep("DROP QUEUE welcome2"), sqlStep("DROP TABLE regions"))
			cl.execDDL(t, sqlStep("DROP STREAM orders"), sqlStep("DROP TABLE shops"))
		},
	})
}

// ALTER TABLE ... RENAME TO renames a table that LINKs of a Stream and of a
// Queue point to. The links then point to the table by its new name: they
// stop DROP TABLE of it, and the Stream, the Queue, and the table take
// further changes.
func TestQueueStreamDDLRenameLinkedTable(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE p (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE STREAM s (pid INT64, LINK lp (pid) TO p)"),
				sqlStep("CREATE QUEUE q (pid INT64, LINK lp (pid) TO p)"),
			)
			cl.execDDL(t, sqlStep("ALTER TABLE p RENAME TO p2"))
			cl.execDDLFails(t, notFoundOf("TABLE", "public.p"), sqlStep("DROP TABLE p"))
			cl.execDDL(t, sqlStep("ALTER STREAM s DROP LINK lp"))
			cl.execDDLFails(t, dependentsExist("LINK", "public.q.lp"), sqlStep("DROP TABLE p2"))
			cl.execDDL(t,
				sqlStep("ALTER STREAM s ADD LINK lp2 (pid) TO p2"),
				sqlStep("ALTER QUEUE q RENAME TO q2"),
				sqlStep("ALTER TABLE p2 RENAME TO p3"),
				sqlStep("ALTER TABLE p3 ADD COLUMN note Nullable(STRING)"),
			)
			cl.execDDLFails(t, dependentsExist("LINK", "public.s.lp2"), sqlStep("ALTER QUEUE q2 DROP LINK lp"), sqlStep("DROP TABLE p3"))
			cl.execDDL(t, sqlStep("DROP STREAM s"))
			cl.execDDLFails(t, dependentsExist("LINK", "public.q2.lp"), sqlStep("DROP TABLE p3"))
			cl.execDDL(t, sqlStep("DROP QUEUE q2"), sqlStep("DROP TABLE p3"))
		},
	})
}

// ALTER STREAM and ALTER QUEUE change the settings with SET (...) and change
// the definition of the events with one action, at once, whatever the
// events are. An action that would check or fill the events that are there
// takes only an object that the same ExecuteCatalogTx created: ADD COLUMN
// with uuidv7() or AS (...) STORED, and ADD CHECK on columns that were
// there. ADD CHECK on columns that the same ExecuteCatalogTx added checks
// the values that ADD COLUMN gave the events, and fails with
// CHECK_VIOLATION when they break it. The column of TENANT KEY stays as it
// is.
func TestQueueStreamDDLAlter(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlSteps(queueStreamTables...)...)
			for _, kind := range []string{"STREAM", "QUEUE"} {
				obj := strings.ToLower(kind) + "_ev"
				full := "public." + obj
				alter := "ALTER " + kind + " " + obj + " "
				cl.execDDL(t,
					sqlStep("CREATE "+kind+" "+obj+" (ws tk_string, a INT64, p Struct(x INT64, y STRING), code STRING, shop INT64, CHECK (a >= 0), LINK sh (ws, shop) TO shops) TENANT KEY (ws)"),
					sqlStep("CREATE CONSUMER IF NOT EXISTS watcher ON stream_ev"),
				)
				if kind == "STREAM" {
					cl.batchIn(t, "acme", sqlStep("EMIT INTO stream_ev (a, p, code, shop) VALUES (1, STRUCT(1 AS x, 'y' AS y), 'c', 1)"))
					cl.execDDL(t, sqlStep(alter+"SET (max_age = '1 day', max_size = '1 GiB', max_size_per_tenant = '1 MiB', on_full = 'DROP_OLDEST')"))
				} else {
					cl.execDDL(t, sqlStep(alter+"SET (max_size_per_tenant = '1 MiB', max_inflight_per_tenant = 4, max_defer = 5, dead_letter_max_age = '1 day')"))
				}
				for _, a := range []string{
					"ADD COLUMN note Nullable(STRING)",
					"ADD COLUMN at TIMESTAMP DEFAULT NOW()",
					"ADD COLUMN level INT64 DEFAULT 1",
					"RENAME COLUMN note TO memo",
					"ALTER COLUMN memo SET DEFAULT 'm'",
					"ALTER COLUMN memo DROP DEFAULT",
					"ALTER COLUMN a SET DATA TYPE Nullable(INT64)",
					"ALTER COLUMN p ADD FIELD z Nullable(INT64)",
					"ALTER COLUMN p RENAME FIELD z TO w",
					"ALTER COLUMN p DROP FIELD w",
					"DROP CONSTRAINT _a_check",
					"ADD LINK p2 (code) TO plans",
					"DROP LINK p2",
					"DROP COLUMN memo",
					"ALTER COLUMN ws DROP DEFAULT",
				} {
					cl.execDDL(t, sqlStep(alter+a))
				}
				cl.execDDL(t,
					sqlStep(alter+"ADD COLUMN status STRING DEFAULT 'V1'"),
					sqlStep(alter+"ADD CONSTRAINT status_ok CHECK (status IN ('V1', 'V2'))"),
				)
				for _, f := range []struct {
					steps []string
					want  failure
				}{
					{[]string{"ADD COLUMN s2 STRING DEFAULT 'V1'", "ADD CONSTRAINT s2_ok CHECK (s2 IN ('V2', 'V3'))"},
						failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"objectType": kind, "objectName": full, "constraint": "s2_ok"}}},
					{[]string{"ADD COLUMN s2 Nullable(STRING)", "ADD CONSTRAINT s2_ok CHECK (s2 IS NOT NULL)"},
						failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"objectType": kind, "objectName": full, "constraint": "s2_ok"}}},
					{[]string{"ADD COLUMN s2 STRING DEFAULT 'V1'", "ADD CHECK (s2 = 'V1' AND a > 0)"}, invalidRequest},
					{[]string{"ADD CHECK (a > 0)"}, invalidRequest},
					{[]string{"ADD CHECK (FALSE)"}, failure{code: connect.CodeFailedPrecondition, reason: "CHECK_VIOLATION", metadata: map[string]string{"objectType": kind, "objectName": full, "constraint": "_check"}}},
					{[]string{"ADD COLUMN id UUID DEFAULT uuidv7()"}, invalidRequest},
					{[]string{"ADD COLUMN d INT64 AS (level * 2) STORED"}, invalidRequest},
					{[]string{"ADD COLUMN n INT64"}, invalidRequest},
					{[]string{"ADD COLUMN n INT64 DEFAULT CAST(NULL AS INT64)"},
						failure{code: connect.CodeFailedPrecondition, reason: "NOT_NULL_VIOLATION", metadata: map[string]string{"objectType": kind, "objectName": full, "column": "n"}}},
					{[]string{"ADD LINK _event_id (code) TO plans"}, invalidValue},
					{[]string{"ADD LINK _p (code) TO plans"}, invalidValue},
					{[]string{"ADD COLUMN _x INT64"}, invalidValue},
					{[]string{"ADD COLUMN level STRING"}, existsAlready("COLUMN", full+".level")},
					{[]string{"ADD COLUMN x INT64 AUTO_INCREMENT"}, invalidRequest},
					{[]string{"ADD INDEX (a)"}, invalidRequest},
					{[]string{"ADD UNIQUE (a)"}, invalidRequest},
					{[]string{"SET TTL (at)"}, invalidRequest},
					{[]string{"ALTER COLUMN at SET TTL (at) SET NULL"}, invalidRequest},
					{[]string{"ADD LINK p3 (code) TO plans ENFORCED"}, invalidRequest},
					{[]string{"ADD LINK r (a) TO regions"}, invalidRequest},
					{[]string{"DROP COLUMN ws"}, invalidRequest},
					{[]string{"ALTER COLUMN ws SET DEFAULT 'x'"}, invalidRequest},
					{[]string{"ALTER COLUMN ws SET DATA TYPE STRING"}, invalidRequest},
					{[]string{"ALTER COLUMN code SET DATA TYPE INT64"}, invalidRequest},
					{[]string{"ALTER COLUMN level SET DATA TYPE Nullable(INT64)", "ALTER COLUMN level SET DATA TYPE INT64"}, invalidRequest},
					{[]string{"DROP COLUMN shop"}, dependentsExist("LINK", full+".sh")},
					{[]string{"DROP COLUMN status"}, dependentsExist("CONSTRAINT", full+".status_ok")},
					{[]string{"DROP COLUMN nope"}, notFoundOf("COLUMN", full+".nope")},
					{[]string{"DROP CONSTRAINT nope"}, notFoundOf("CONSTRAINT", full+".nope")},
					{[]string{"DROP LINK nope"}, notFoundOf("LINK", full+".nope")},
					{[]string{"RENAME TO plans"}, existsAlready(kind, "public.plans")},
					{[]string{"SET (max_size_per_tenant = '1 KiB')"}, invalidValue},
				} {
					steps := make([]string, len(f.steps))
					for i, a := range f.steps {
						steps[i] = alter + a
					}
					cl.execDDLFails(t, f.want, sqlSteps(steps...)...)
				}
				cl.startJobFails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX"}, "START JOB "+alter+"ADD COLUMN x Nullable(INT64)")
			}
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER STREAM stream_ev SET (retention = 'LIMITS')"))
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER QUEUE queue_ev SET (max_inflight = 4)"))
			cl.execDDLFails(t, notFoundOf("QUEUE", "public.stream_ev"), sqlStep("ALTER QUEUE stream_ev ADD COLUMN x Nullable(INT64)"))
			cl.execDDLFails(t, notFoundOf("STREAM", "public.queue_ev"), sqlStep("ALTER STREAM queue_ev SET (max_age = NULL)"))

			cl.execDDL(t, sqlStep("ALTER STREAM stream_ev RENAME TO renamed"))
			cl.execDDLFails(t, notFoundOf("STREAM", "public.stream_ev"), sqlStep("ALTER STREAM stream_ev SET (max_age = NULL)"))
			cl.execDDLFails(t, dependentsExist("CONSUMER", "public.watcher"), sqlStep("DROP STREAM renamed"))
			cl.execDDL(t, sqlStep("ALTER CONSUMER watcher SET (max_deliver = 3)"), sqlStep("CREATE STREAM stream_ev (type Nullable(STRING), payload Nullable(BYTES))"))
			cl.execDDL(t, sqlStep("DROP STREAM renamed CASCADE"), sqlStep("DROP CONSUMER IF EXISTS watcher"))

			cl.execDDL(t,
				sqlStep("CREATE QUEUE fresh (a INT64)"),
				sqlStep("ALTER QUEUE fresh ADD COLUMN id UUID DEFAULT uuidv7()"),
				sqlStep("ALTER QUEUE fresh ADD COLUMN d INT64 AS (a * 2) STORED"),
				sqlStep("ALTER QUEUE fresh ADD COLUMN n INT64 DEFAULT 0"),
				sqlStep("ALTER QUEUE fresh ADD COLUMN m INT64"),
				sqlStep("ALTER QUEUE fresh ADD CONSTRAINT a_pos CHECK (a > 0)"),
				sqlStep("ALTER QUEUE fresh ALTER COLUMN d DROP EXPRESSION"),
				sqlStep("CREATE STREAM fresh_s (code Nullable(STRING))"),
				sqlStep("ALTER STREAM fresh_s ADD COLUMN a INT64"),
				sqlStep("ALTER STREAM fresh_s ALTER COLUMN code SET DATA TYPE STRING"),
				sqlStep("ALTER STREAM fresh_s ADD CHECK (code <> '')"),
			)
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER QUEUE fresh ALTER COLUMN a SET DATA TYPE Nullable(INT64)"), sqlStep("ALTER QUEUE fresh ALTER COLUMN a SET DATA TYPE INT64"))
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER STREAM fresh_s ADD COLUMN b INT64"))
		},
	})
}

// DROP QUEUE drops a Queue, and DROP QUEUE IF EXISTS of a missing Queue does
// nothing. TRUNCATE QUEUE truncates the events of the partition of the
// transaction: a Queue with TENANT KEY in a transaction of a tenant of its
// tenant type, and a Queue without it in a transaction without a tenant.
// Another pair fails with INVALID_REQUEST.
func TestQueueStreamDDLDropAndTruncate(t *testing.T) {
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
				sqlStep(createTKInt64),
				sqlStep("CREATE QUEUE global_q (a INT64)"),
				sqlStep("CREATE QUEUE tenant_q (ws tk_string) TENANT KEY (ws)"),
				sqlStep("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"),
			)
			cl.batch(t, sqlStep("TRUNCATE QUEUE global_q"))
			cl.batchIn(t, "acme", sqlStep("TRUNCATE QUEUE tenant_q"), sqlStep("PURGE TENANT"))
			cl.failsIn(t, "acme", invalidRequest, sqlStep("TRUNCATE QUEUE global_q"))
			cl.failsIn(t, "", invalidRequest, sqlStep("TRUNCATE QUEUE tenant_q"))
			cl.failsIn(t, ofType("tk_int64", "7"), invalidRequest, sqlStep("TRUNCATE QUEUE tenant_q"))
			cl.fails(t, notFoundOf("QUEUE", "public.s"), sqlStep("TRUNCATE QUEUE s"))
			cl.fails(t, notFoundOf("QUEUE", "public.nope"), sqlStep("TRUNCATE QUEUE nope"))
			cl.fails(t, notFoundOf("STREAM", "public.global_q"), sqlStep("TRUNCATE STREAM global_q"))
			cl.execDDLFails(t, notFoundOf("QUEUE", "public.s"), sqlStep("DROP QUEUE s"))
			cl.execDDLFails(t, notFoundOf("STREAM", "public.global_q"), sqlStep("DROP STREAM global_q"))
			cl.execDDLFails(t, notFoundOf("TABLE", "public.global_q"), sqlStep("DROP TABLE global_q"))
			cl.execDDL(t,
				sqlStep("DROP QUEUE IF EXISTS nope"),
				sqlStep("DROP QUEUE IF EXISTS nope.q"),
				sqlStep("DROP QUEUE global_q"),
				sqlStep("DROP QUEUE tenant_q CASCADE"),
			)
			cl.execDDLFails(t, notFoundOf("QUEUE", "public.global_q"), sqlStep("DROP QUEUE global_q"))
			cl.fails(t, notFoundOf("QUEUE", "public.global_q"), sqlStep("TRUNCATE QUEUE global_q"))
			cl.execDDL(t, sqlStep("CREATE QUEUE global_q"), sqlStep("DROP TYPE tk_string"))
		},
	})
}

// The events of a Stream and of a Queue have at most 1,000 columns, 64
// CHECK constraints, and 64 LINKs, and one more fails with INVALID_VALUE.
func TestQueueStreamDDLLimits(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE lt (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE TABLE lt2 (id INT64, PRIMARY KEY (id))"))
			columns := func(n int) string {
				cols := make([]string, n)
				for i := range cols {
					cols[i] = fmt.Sprintf("c%d Nullable(INT64)", i)
				}
				return strings.Join(cols, ", ")
			}
			checks := func(n int) string {
				out := make([]string, n)
				for i := range out {
					out[i] = fmt.Sprintf("CHECK (c0 <> %d)", i)
				}
				return strings.Join(out, ", ")
			}
			links := func(n int, target string) string {
				out := make([]string, n)
				for i := range out {
					out[i] = fmt.Sprintf("LINK l%d (c0) TO %s", i, target)
				}
				return strings.Join(out, ", ")
			}
			cl.execDDL(t,
				sqlStep("CREATE STREAM wide ("+columns(1000)+")"),
				sqlStep("CREATE QUEUE checked ("+columns(1)+", "+checks(64)+")"),
				sqlStep("CREATE QUEUE linked ("+columns(1)+", "+links(64, "lt")+")"),
			)
			for _, sql := range []string{
				"CREATE QUEUE wide2 (" + columns(1001) + ")",
				"CREATE STREAM checked2 (" + columns(1) + ", " + checks(65) + ")",
				"CREATE STREAM linked2 (" + columns(1) + ", " + links(65, "lt2") + ")",
				"ALTER STREAM wide ADD COLUMN c1000 Nullable(INT64)",
			} {
				cl.execDDLFails(t, invalidValue, sqlStep(sql))
			}
			cl.execDDLFails(t, invalidValue, sqlStep("ALTER QUEUE checked ADD COLUMN x Nullable(INT64)"), sqlStep("ALTER QUEUE checked ADD CHECK (x IS NULL)"))
			cl.execDDLFails(t, invalidValue, sqlStep("ALTER QUEUE linked ADD LINK l64 (c0) TO lt2"))
		},
	})
}
