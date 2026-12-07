package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file create, change, and drop Consumers. A Consumer
// shows in no read yet, so the tests observe a Consumer by the statements
// that its name and its Stream make fail or succeed.

// dependentsExist is the DEPENDENTS_EXIST failure that names the object name
// of the type objectType.
func dependentsExist(objectType, name string) failure {
	return failure{code: connect.CodeFailedPrecondition, reason: "DEPENDENTS_EXIST", metadata: map[string]string{"objectType": objectType, "objectName": name}}
}

// CREATE CONSUMER creates a Consumer of a Stream with its settings, ALTER
// CONSUMER changes the settings that change, and DROP CONSUMER drops it. A
// Consumer shares the names of a namespace with the tables and the Streams:
// CREATE of a used name fails with OBJECT_ALREADY_EXISTS, and a statement
// on a Consumer that names another object, or a CREATE CONSUMER whose ON
// names another object than a Stream, fails with OBJECT_NOT_FOUND with the
// type of the object that it wanted. IF NOT EXISTS of a used name and IF
// EXISTS of a missing name do nothing.
func TestCreateAlterAndDropConsumer(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM async_jobs"),
				sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE CONSUMER email_worker ON async_jobs (filter = 'email.send.*', max_inflight_per_tenant = 4, ack_wait = '30 seconds', max_deliver = 5, dead_letter_max_age = '30 days', dead_letter_max_size = '1 GiB')"),
				sqlStep("CREATE CONSUMER public.audit ON public.async_jobs"),
				sqlStep("CREATE CONSUMER IF NOT EXISTS email_worker ON nope (filter = '')"),
				sqlStep("CREATE CONSUMER IF NOT EXISTS t ON async_jobs"),
			)
			cl.execDDL(t,
				sqlStep("ALTER CONSUMER email_worker SET (ack_wait = '1 minute', max_deliver = 10, retry_delay_min = '2 seconds', retry_delay_max = '1 hour', max_inflight_per_tenant = 1, dead_letter_max_age = NULL, dead_letter_max_size = NULL)"),
				sqlStep("ALTER CONSUMER email_worker SET (dead_letter_max_age = '1 day', dead_letter_max_size = '2 MiB')"),
			)
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"CREATE CONSUMER email_worker ON async_jobs", existsAlready("consumer", "public.email_worker")},
				{"CREATE CONSUMER t ON async_jobs", existsAlready("consumer", "public.t")},
				{"CREATE CONSUMER async_jobs ON async_jobs", existsAlready("consumer", "public.async_jobs")},
				{"CREATE TABLE email_worker (id INT64, PRIMARY KEY (id))", existsAlready("table", "public.email_worker")},
				{"CREATE STREAM email_worker", existsAlready("stream", "public.email_worker")},
				{"CREATE CONSUMER c ON nope", notFoundOf("stream", "public.nope")},
				{"CREATE CONSUMER c ON t", notFoundOf("stream", "public.t")},
				{"CREATE CONSUMER c ON audit", notFoundOf("stream", "public.audit")},
				{"CREATE CONSUMER c ON nope.async_jobs", notFoundOf("schema", "nope")},
				{"CREATE CONSUMER \"Bad\" ON async_jobs", invalidValue},
				{"ALTER CONSUMER nope SET (max_deliver = 3)", notFoundOf("consumer", "public.nope")},
				{"ALTER CONSUMER async_jobs SET (max_deliver = 3)", notFoundOf("consumer", "public.async_jobs")},
				{"ALTER CONSUMER t SET (max_deliver = 3)", notFoundOf("consumer", "public.t")},
				{"ALTER CONSUMER email_worker SET (filter = '#')", invalidRequest},
				{"ALTER CONSUMER email_worker SET (start_at = 'EARLIEST')", invalidRequest},
				{"ALTER STREAM audit SET (max_size = NULL)", notFoundOf("stream", "public.audit")},
				{"DROP STREAM audit", notFoundOf("stream", "public.audit")},
				{"DROP TABLE audit", notFoundOf("table", "public.audit")},
				{"DROP CONSUMER t", notFoundOf("consumer", "public.t")},
				{"DROP CONSUMER nope", notFoundOf("consumer", "public.nope")},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.fails(t, notFoundOf("table", "public.audit"), sqlStep("INSERT INTO audit (id) VALUES (1)"))
			cl.fails(t, notFoundOf("stream", "public.audit"), sqlStep("EMIT INTO audit TYPE 'e' PAYLOAD X''"))
			cl.execDDL(t,
				sqlStep("DROP CONSUMER IF EXISTS nope"),
				sqlStep("DROP CONSUMER IF EXISTS t"),
				sqlStep("DROP CONSUMER email_worker"),
				sqlStep("DROP CONSUMER audit CASCADE"),
			)
			cl.execDDLFails(t, notFoundOf("consumer", "public.email_worker"), sqlStep("DROP CONSUMER email_worker"))
			cl.execDDL(t,
				sqlStep("DROP STREAM async_jobs"),
				sqlStep("CREATE STREAM email_worker"),
				sqlStep("CREATE STREAM jobs"),
				sqlStep("CREATE CONSUMER audit ON jobs"),
				sqlStep("DROP CONSUMER audit"),
				sqlStep("CREATE TABLE audit (id INT64, PRIMARY KEY (id))"),
			)
		},
	})
}

// Each setting of a Consumer takes the values of its range, and its default
// when CREATE CONSUMER does not write it. A value out of the range fails
// with INVALID_VALUE, a literal of the wrong kind with TYPE_MISMATCH at the
// offset of the literal, and NULL for a setting that has no NULL, an unknown
// setting, and a setting written twice with INVALID_REQUEST.
// retry_delay_min is at most retry_delay_max after the statement, also when
// ALTER CONSUMER writes only one of them.
func TestTheSettingsOfAConsumer(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"))
			for _, settings := range []string{
				"filter = '#'",
				"filter = 'a'",
				"filter = '_osmia.*.#'",
				"filter = 'a.*.#.b-c_d.9'",
				"filter = '" + segments(16, "a") + "'",
				"filter = '" + longFilter(255) + "'",
				"start_at = 'EARLIEST'",
				"start_at = 'LATEST'",
				"start_at = '2026-01-15T09:00:00+09:00'",
				"max_inflight_per_tenant = 1",
				"max_inflight_per_tenant = 9223372036854775807",
				"ack_wait = '1 second'",
				"ack_wait = '1 hour'",
				"max_deliver = 1",
				"max_deliver = 1000",
				"retry_delay_min = '1 millisecond'",
				"retry_delay_min = '5 minutes'",
				"retry_delay_max = '1 second'",
				"retry_delay_max = '24 hours'",
				"retry_delay_min = '24 hours', retry_delay_max = '24 hours'",
				"dead_letter_max_age = '1 second'",
				"dead_letter_max_age = NULL",
				"dead_letter_max_size = '1 MiB'",
				"dead_letter_max_size = NULL",
			} {
				cl.execDDL(t, sqlStep("CREATE CONSUMER c ON ev ("+settings+")"), sqlStep("DROP CONSUMER c"))
			}
			for _, f := range []struct {
				settings string
				want     failure
			}{
				{"filter = ''", invalidValue},
				{"filter = 'a..b'", invalidValue},
				{"filter = '.a'", invalidValue},
				{"filter = 'A'", invalidValue},
				{"filter = 'a.b*'", invalidValue},
				{"filter = 'a.##'", invalidValue},
				{"filter = '" + segments(17, "a") + "'", invalidValue},
				{"filter = '" + longFilter(256) + "'", invalidValue},
				{"filter = NULL", invalidRequest},
				{"start_at = 'NOW'", invalidValue},
				{"start_at = '2026-01-15 09:00:00'", invalidValue},
				{"start_at = NULL", invalidRequest},
				{"max_inflight_per_tenant = 0", invalidValue},
				{"ack_wait = '999 milliseconds'", invalidValue},
				{"ack_wait = '3601 seconds'", invalidValue},
				{"ack_wait = NULL", invalidRequest},
				{"max_deliver = 0", invalidValue},
				{"max_deliver = 1001", invalidValue},
				{"retry_delay_min = '999 microseconds'", invalidValue},
				{"retry_delay_max = '86401 seconds'", invalidValue},
				{"retry_delay_min = '6 minutes'", invalidValue},
				{"retry_delay_max = '999 milliseconds'", invalidValue},
				{"retry_delay_min = '2 seconds', retry_delay_max = '1 second'", invalidValue},
				{"dead_letter_max_age = '999 milliseconds'", invalidValue},
				{"dead_letter_max_size = '1023 KiB'", invalidValue},
				{"retention = 'LIMITS'", invalidRequest},
				{"max_deliver = 2, max_deliver = 3", invalidRequest},
				{"max_deliver = 1 + 1", invalidRequest},
			} {
				cl.execDDLFails(t, f.want, sqlStep("CREATE CONSUMER c ON ev ("+f.settings+")"))
			}
			for _, f := range []struct{ settings, literal string }{
				{"filter = 5", "5"},
				{"start_at = 5", "5"},
				{"max_inflight_per_tenant = '4'", "'4'"},
				{"ack_wait = 30", "30"},
				{"max_deliver = '5'", "'5'"},
				{"retry_delay_min = INTERVAL '1 second'", "INTERVAL"},
				{"dead_letter_max_size = 1048576", "1048576"},
			} {
				sql := "CREATE CONSUMER c ON ev (" + f.settings + ")"
				cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": sqlOffsetOf(sql, f.literal)}}, sqlStep(sql))
			}
			cl.execDDL(t, sqlStep("CREATE CONSUMER c ON ev"))
			cl.execDDLFails(t, invalidValue, sqlStep("ALTER CONSUMER c SET (retry_delay_max = '999 milliseconds')"))
			cl.execDDLFails(t, invalidValue, sqlStep("ALTER CONSUMER c SET (retry_delay_min = '6 minutes')"))
			cl.execDDLFails(t, invalidValue, sqlStep("ALTER CONSUMER c SET (max_deliver = 1001)"))
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER CONSUMER c SET (max_deliver = NULL)"))
			cl.execDDL(t, sqlStep("ALTER CONSUMER c SET (retry_delay_min = '10 minutes', retry_delay_max = '1 hour')"))
			cl.execDDLFails(t, invalidValue, sqlStep("ALTER CONSUMER c SET (retry_delay_max = '5 minutes')"))
			cl.execDDL(t, sqlStep("ALTER CONSUMER c SET (retry_delay_max = '10 minutes')"))
		},
	})
}

// segments returns n segments word that '.' separates.
func segments(n int, word string) string {
	out := word
	for range n - 1 {
		out += "." + word
	}
	return out
}

// longFilter returns a filter of n bytes, n at least 1.
func longFilter(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'a'
	}
	return string(b)
}

// On a 'WORKQUEUE' Stream, each event goes to the Consumer whose filter
// matches its TYPE, so the filters of two Consumers do not overlap, with
// their wildcards too: CREATE CONSUMER of a filter that some TYPE matches
// with the filter of another Consumer of the Stream fails with
// INVALID_REQUEST. Its Consumers receive every event that it keeps, so they
// take no start_at. The Consumers of a 'LIMITS' Stream each receive the
// events, so their filters can overlap.
func TestTheConsumersOfAWorkQueueStream(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE STREAM jobs (retention = 'WORKQUEUE')"),
				sqlStep("CREATE STREAM log"),
				sqlStep("CREATE SCHEMA other"),
				sqlStep("CREATE CONSUMER mail ON jobs (filter = 'email.#')"),
				sqlStep("CREATE CONSUMER other.ab ON jobs (filter = 'a.#.b')"),
				sqlStep("CREATE CONSUMER sms ON jobs (filter = 'sms.*')"),
			)
			for _, filter := range []string{"#", "email", "email.send", "*.send", "*", "a.x.#", "a.b", "a.#", "#.b", "sms.x", "sms.*.#", "*.*"} {
				cl.execDDLFails(t, invalidRequest, sqlStep("CREATE CONSUMER c ON jobs (filter = '"+filter+"')"))
			}
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE CONSUMER c ON jobs (filter = 'push', start_at = 'EARLIEST')"))
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE CONSUMER c ON jobs (start_at = 'LATEST', filter = 'push')"))
			for _, filter := range []string{"push", "sms", "sms.a.b", "a", "b.#.a", "a.x.c", "sms.x.y", "_osmia.#"} {
				cl.execDDL(t, sqlStep("CREATE CONSUMER c ON jobs (filter = '"+filter+"')"), sqlStep("DROP CONSUMER c"))
			}
			cl.execDDL(t, sqlStep("DROP CONSUMER mail"), sqlStep("CREATE CONSUMER c ON jobs (filter = 'email.send')"))
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE CONSUMER d ON jobs (filter = 'email.#')"))
			cl.execDDL(t,
				sqlStep("CREATE CONSUMER l1 ON log (filter = '#', start_at = 'EARLIEST')"),
				sqlStep("CREATE CONSUMER l2 ON log (filter = '#')"),
			)
		},
	})
}

// DROP STREAM fails with DEPENDENTS_EXIST while the Stream has a Consumer,
// also one in another namespace, and the metadata names the Consumer.
// CASCADE drops the Consumers with the Stream. DROP SCHEMA fails with
// DEPENDENTS_EXIST while the namespace has a Consumer, and CASCADE drops
// the Consumers of its Streams in every namespace, and its Consumers of the
// Streams of other namespaces, which keep their other Consumers.
func TestDropAStreamOrANamespaceWithConsumers(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA a"),
				sqlStep("CREATE SCHEMA b"),
				sqlStep("CREATE STREAM a.x"),
				sqlStep("CREATE STREAM y"),
				sqlStep("CREATE CONSUMER b.c ON a.x"),
				sqlStep("CREATE CONSUMER a.d ON y"),
				sqlStep("CREATE CONSUMER e ON y"),
			)
			cl.execDDLFails(t, dependentsExist("consumer", "b.c"), sqlStep("DROP STREAM a.x"))
			cl.execDDLFails(t, dependentsExist("schema", "a"), sqlStep("DROP SCHEMA a"))
			cl.execDDLFails(t, dependentsExist("schema", "b"), sqlStep("DROP SCHEMA b"))
			cl.execDDL(t, sqlStep("DROP SCHEMA a CASCADE"))
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"DROP CONSUMER b.c", notFoundOf("consumer", "b.c")},
				{"DROP CONSUMER a.d", notFoundOf("schema", "a")},
				{"DROP STREAM y", dependentsExist("consumer", "public.e")},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDL(t,
				sqlStep("DROP SCHEMA b"),
				sqlStep("CREATE SCHEMA b"),
				sqlStep("CREATE STREAM b.x"),
				sqlStep("CREATE CONSUMER b.c ON b.x"),
				sqlStep("CREATE CONSUMER f ON b.x"),
				sqlStep("CREATE CONSUMER g ON y"),
			)
			cl.execDDLFails(t, dependentsExist("consumer", "public.e"), sqlStep("DROP STREAM y"))
			cl.execDDL(t, sqlStep("DROP STREAM y CASCADE"), sqlStep("DROP SCHEMA b CASCADE"))
			cl.execDDL(t,
				sqlStep("CREATE TABLE e (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE f (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE g (id INT64, PRIMARY KEY (id))"),
			)
			cl.execDDL(t,
				sqlStep("CREATE STREAM z"),
				sqlStep("CREATE CONSUMER h ON z"),
				sqlStep("DROP STREAM z CASCADE"),
				sqlStep("CREATE STREAM h"),
			)
		},
	})
}

// The DDL of Consumers runs only in a batch without a tenant ID, alone with
// other DDL: in a Query, in a request with a tenant ID, with DML or a query
// in one batch, and in an interactive transaction, it fails with
// INVALID_REQUEST and changes nothing. A batch of it returns the catalog
// version, which grows with each change.
func TestConsumerDDLRunsOnlyInABatchOfDDL(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("the test sends each RPC itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev"), sqlStep("CREATE CONSUMER c ON ev"))
			invalid := func(what string, got outcome) {
				t.Helper()
				if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
					t.Errorf("%s = %v, want INVALID_REQUEST", what, got)
				}
			}
			for _, sql := range []string{"CREATE CONSUMER d ON ev", "ALTER CONSUMER c SET (max_deliver = 3)", "DROP CONSUMER c"} {
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: sql})
				invalid("Query of "+sql, got)
				invalid("ExecuteTx with a tenant ID of "+sql, cl.executeTx(t, inTenant("a", sqlStep(sql))))
				invalid("ExecuteTx with EMIT of "+sql, cl.executeTx(t, sqlBatch(sql, "EMIT INTO ev TYPE 'e' PAYLOAD X''")))
				invalid("ExecuteTx with SELECT of "+sql, cl.executeTx(t, sqlBatch("SELECT 1", sql)))
			}
			cl.execDDLFails(t, existsAlready("consumer", "public.c"), sqlStep("CREATE CONSUMER c ON ev"))
			cl.execDDL(t, sqlStep("ALTER CONSUMER c SET (max_deliver = 3)"))
			versions := make([]uint64, 0, 3)
			for _, sql := range []string{"CREATE CONSUMER d ON ev", "ALTER CONSUMER d SET (max_deliver = 3)", "DROP CONSUMER d"} {
				got, _, hdrs := cl.execTxWithHeaders(t, sqlBatch(sql))
				if got.code != 0 {
					t.Fatalf("%s = %v", sql, got)
				}
				v := parseCatalogVersionHeader(t, sql, hdrs)
				if len(versions) > 0 && v <= versions[len(versions)-1] {
					t.Errorf("%s returned the catalog version %d, want more than %d", sql, v, versions[len(versions)-1])
				}
				versions = append(versions, v)
			}
		},
	})
}

// A Consumer in an interactive transaction fails with INVALID_REQUEST, and
// changes nothing.
func TestConsumerDDLRunsInNoInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive([]configuration{configInMemory, configSingleNode}, func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev"))
		tx := cl.begin(t, &osmiav1.BeginTx{})
		got, _ := tx.execute(t, sqlStep("CREATE CONSUMER c ON ev"))
		if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
			t.Errorf("CREATE CONSUMER in a Transaction = %v, want INVALID_REQUEST", got)
		}
		cl.execDDL(t, sqlStep("CREATE CONSUMER c ON ev"))
	}))
}
