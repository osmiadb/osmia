package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file create, change, and drop Consumers. No read shows
// a Consumer, so the tests observe a Consumer by the statements that its
// name and its Stream make fail or succeed.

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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE STREAM async_jobs "+tenantEvents),
				sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE CONSUMER email_worker ON async_jobs WITH (max_inflight_per_tenant = 4, ack_wait = '30 seconds', max_deliver = 5, dead_letter_max_age = '30 days', dead_letter_max_size = '1 GiB')"),
				sqlStep("CREATE CONSUMER public.audit ON public.async_jobs"),
				sqlStep("CREATE CONSUMER IF NOT EXISTS email_worker ON nope"),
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
				{"CREATE CONSUMER email_worker ON async_jobs", existsAlready("CONSUMER", "public.email_worker")},
				{"CREATE CONSUMER t ON async_jobs", existsAlready("CONSUMER", "public.t")},
				{"CREATE CONSUMER async_jobs ON async_jobs", existsAlready("CONSUMER", "public.async_jobs")},
				{"CREATE TABLE email_worker (id INT64, PRIMARY KEY (id))", existsAlready("TABLE", "public.email_worker")},
				{"CREATE STREAM email_worker (type Nullable(STRING), payload Nullable(BYTES))", existsAlready("STREAM", "public.email_worker")},
				{"CREATE CONSUMER c ON nope", notFoundOf("STREAM", "public.nope")},
				{"CREATE CONSUMER c ON t", notFoundOf("STREAM", "public.t")},
				{"CREATE CONSUMER c ON audit", notFoundOf("STREAM", "public.audit")},
				{"CREATE CONSUMER c ON nope.async_jobs", notFoundOf("SCHEMA", "nope")},
				{"CREATE CONSUMER \"Bad\" ON async_jobs", invalidValue},
				{"ALTER CONSUMER nope SET (max_deliver = 3)", notFoundOf("CONSUMER", "public.nope")},
				{"ALTER CONSUMER async_jobs SET (max_deliver = 3)", notFoundOf("CONSUMER", "public.async_jobs")},
				{"ALTER CONSUMER t SET (max_deliver = 3)", notFoundOf("CONSUMER", "public.t")},
				{"ALTER CONSUMER email_worker SET (filter = '#')", invalidRequest},
				{"ALTER CONSUMER email_worker SET (start_at = 'EARLIEST')", invalidRequest},
				{"ALTER STREAM audit SET (max_size = NULL)", notFoundOf("STREAM", "public.audit")},
				{"DROP STREAM audit", notFoundOf("STREAM", "public.audit")},
				{"DROP TABLE audit", notFoundOf("TABLE", "public.audit")},
				{"DROP CONSUMER t", notFoundOf("CONSUMER", "public.t")},
				{"DROP CONSUMER nope", notFoundOf("CONSUMER", "public.nope")},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.fails(t, notFoundOf("TABLE", "public.audit"), sqlStep("INSERT INTO audit (id) VALUES (1)"))
			cl.fails(t, notFoundOf("STREAM", "public.audit"), sqlStep("EMIT INTO audit (type, payload) VALUES ('e', X'')"))
			cl.execDDL(t,
				sqlStep("DROP CONSUMER IF EXISTS nope"),
				sqlStep("DROP CONSUMER IF EXISTS t"),
				sqlStep("DROP CONSUMER email_worker"),
				sqlStep("DROP CONSUMER audit CASCADE"),
			)
			cl.execDDLFails(t, notFoundOf("CONSUMER", "public.email_worker"), sqlStep("DROP CONSUMER email_worker"))
			cl.execDDL(t,
				sqlStep("DROP STREAM async_jobs"),
				sqlStep("CREATE STREAM email_worker (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE CONSUMER audit ON jobs"),
				sqlStep("DROP CONSUMER audit"),
				sqlStep("CREATE TABLE audit (id INT64, PRIMARY KEY (id))"),
			)
		},
	})
}

// Each setting of a Consumer takes the values of its range, and its default
// when CREATE CONSUMER does not write it. A Consumer of a Stream with
// TENANT KEY takes max_inflight_per_tenant and dead_letter_max_size_per_tenant,
// and one of a Stream without it max_inflight and no
// dead_letter_max_size_per_tenant but NULL. A value out of the range fails with INVALID_VALUE, a
// literal of the wrong kind with TYPE_MISMATCH at the offset of the
// literal, and NULL for a setting that has no NULL, an unknown setting, the
// setting of the other kind of Stream, and a setting written twice with
// INVALID_REQUEST. START AT is not a setting. retry_delay_min is at most
// retry_delay_max after the statement, also when ALTER CONSUMER writes only
// one of them.
func TestTheSettingsOfAConsumer(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev "+globalEvents), sqlStep("CREATE STREAM tev "+tenantEvents))
			for _, w := range []struct{ stream, clauses string }{
				{"ev", "START AT EARLIEST"},
				{"ev", "START AT LATEST"},
				{"ev", "START AT TIMESTAMP '2026-01-15T09:00:00+09:00'"},
				{"ev", "WITH (max_inflight = 1)"},
				{"ev", "WITH (max_inflight = 10000)"},
				{"tev", "WITH (max_inflight_per_tenant = 1)"},
				{"tev", "WITH (max_inflight_per_tenant = 1000)"},
				{"ev", "WITH (ack_wait = '1 second')"},
				{"ev", "WITH (ack_wait = '1 hour')"},
				{"ev", "WITH (max_deliver = 1)"},
				{"ev", "WITH (max_deliver = 1000)"},
				{"ev", "WITH (retry_delay_min = '1 millisecond')"},
				{"ev", "WITH (retry_delay_min = '5 minutes')"},
				{"ev", "WITH (retry_delay_max = '1 second')"},
				{"ev", "WITH (retry_delay_max = '24 hours')"},
				{"ev", "WITH (retry_delay_min = '24 hours', retry_delay_max = '24 hours')"},
				{"ev", "WITH (dead_letter_max_age = '1 second')"},
				{"ev", "WITH (dead_letter_max_age = NULL)"},
				{"ev", "WITH (dead_letter_max_size = '1 MiB')"},
				{"ev", "WITH (dead_letter_max_size = NULL)"},
				{"tev", "WITH (dead_letter_max_size_per_tenant = '1 MiB')"},
				{"tev", "WITH (dead_letter_max_size_per_tenant = NULL)"},
				{"ev", "WITH (dead_letter_max_size_per_tenant = NULL)"},
			} {
				cl.execDDL(t, sqlStep("CREATE CONSUMER c ON "+w.stream+" "+w.clauses), sqlStep("DROP CONSUMER c"))
			}
			for _, f := range []struct {
				stream, clauses string
				want            failure
			}{
				{"ev", "START AT TIMESTAMP '2026-01-15 09:00:00'", invalidValue},
				{"ev", "WITH (filter = '#')", invalidRequest},
				{"ev", "WITH (start_at = 'EARLIEST')", invalidRequest},
				{"ev", "WITH (max_inflight = 0)", invalidValue},
				{"ev", "WITH (max_inflight = 10001)", invalidValue},
				{"ev", "WITH (max_inflight_per_tenant = 1)", invalidRequest},
				{"tev", "WITH (max_inflight = 1)", invalidRequest},
				{"tev", "WITH (max_inflight_per_tenant = 0)", invalidValue},
				{"tev", "WITH (max_inflight_per_tenant = 1001)", invalidValue},
				{"ev", "WITH (ack_wait = '999 milliseconds')", invalidValue},
				{"ev", "WITH (ack_wait = '3601 seconds')", invalidValue},
				{"ev", "WITH (ack_wait = NULL)", invalidRequest},
				{"ev", "WITH (max_deliver = 0)", invalidValue},
				{"ev", "WITH (max_deliver = 1001)", invalidValue},
				{"ev", "WITH (retry_delay_min = '999 microseconds')", invalidValue},
				{"ev", "WITH (retry_delay_max = '86401 seconds')", invalidValue},
				{"ev", "WITH (retry_delay_min = '6 minutes')", invalidValue},
				{"ev", "WITH (retry_delay_max = '999 milliseconds')", invalidValue},
				{"ev", "WITH (retry_delay_min = '2 seconds', retry_delay_max = '1 second')", invalidValue},
				{"ev", "WITH (dead_letter_max_age = '999 milliseconds')", invalidValue},
				{"ev", "WITH (dead_letter_max_size = '1023 KiB')", invalidValue},
				{"ev", "WITH (dead_letter_max_size_per_tenant = '1 MiB')", invalidRequest},
				{"tev", "WITH (dead_letter_max_size_per_tenant = '1023 KiB')", invalidValue},
				{"ev", "WITH (retention = 'LIMITS')", invalidRequest},
				{"ev", "WITH (max_deliver = 2, max_deliver = 3)", invalidRequest},
				{"ev", "WITH (max_deliver = 1 + 1)", invalidRequest},
			} {
				cl.execDDLFails(t, f.want, sqlStep("CREATE CONSUMER c ON "+f.stream+" "+f.clauses))
			}
			for _, f := range []struct{ stream, settings, literal string }{
				{"tev", "max_inflight_per_tenant = '4'", "'4'"},
				{"ev", "max_inflight = '4'", "'4'"},
				{"ev", "ack_wait = 30", "30"},
				{"ev", "max_deliver = '5'", "'5'"},
				{"ev", "retry_delay_min = INTERVAL '1 second'", "INTERVAL"},
				{"ev", "dead_letter_max_size = 1048576", "1048576"},
			} {
				sql := "CREATE CONSUMER c ON " + f.stream + " WITH (" + f.settings + ")"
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
			cl.execDDLFails(t, invalidRequest, sqlStep("ALTER CONSUMER c SET (dead_letter_max_size_per_tenant = '1 MiB')"))
			cl.execDDL(t, sqlStep("CREATE CONSUMER tc ON tev"), sqlStep("ALTER CONSUMER tc SET (dead_letter_max_size_per_tenant = '2 MiB')"))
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA a"),
				sqlStep("CREATE SCHEMA b"),
				sqlStep("CREATE STREAM a.x (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE STREAM y (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE CONSUMER b.c ON a.x"),
				sqlStep("CREATE CONSUMER a.d ON y"),
				sqlStep("CREATE CONSUMER e ON y"),
			)
			cl.execDDLFails(t, dependentsExist("CONSUMER", "b.c"), sqlStep("DROP STREAM a.x"))
			cl.execDDLFails(t, dependentsExist("SCHEMA", "a"), sqlStep("DROP SCHEMA a"))
			cl.execDDLFails(t, dependentsExist("SCHEMA", "b"), sqlStep("DROP SCHEMA b"))
			cl.execDDL(t, sqlStep("DROP SCHEMA a CASCADE"))
			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"DROP CONSUMER b.c", notFoundOf("CONSUMER", "b.c")},
				{"DROP CONSUMER a.d", notFoundOf("SCHEMA", "a")},
				{"DROP STREAM y", dependentsExist("CONSUMER", "public.e")},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}
			cl.execDDL(t,
				sqlStep("DROP SCHEMA b"),
				sqlStep("CREATE SCHEMA b"),
				sqlStep("CREATE STREAM b.x (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE CONSUMER b.c ON b.x"),
				sqlStep("CREATE CONSUMER f ON b.x"),
				sqlStep("CREATE CONSUMER g ON y"),
			)
			cl.execDDLFails(t, dependentsExist("CONSUMER", "public.e"), sqlStep("DROP STREAM y"))
			cl.execDDL(t, sqlStep("DROP STREAM y CASCADE"), sqlStep("DROP SCHEMA b CASCADE"))
			cl.execDDL(t,
				sqlStep("CREATE TABLE e (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE f (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE g (id INT64, PRIMARY KEY (id))"),
			)
			cl.execDDL(t,
				sqlStep("CREATE STREAM z (type Nullable(STRING), payload Nullable(BYTES))"),
				sqlStep("CREATE CONSUMER h ON z"),
				sqlStep("DROP STREAM z CASCADE"),
				sqlStep("CREATE STREAM h (type Nullable(STRING), payload Nullable(BYTES))"),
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
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the test sends each RPC itself"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"), sqlStep("CREATE CONSUMER c ON ev"))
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
				invalid("ExecuteTx with EMIT of "+sql, cl.executeTx(t, sqlBatch(sql, "EMIT INTO ev (type, payload) VALUES ('e', X'')")))
				invalid("ExecuteTx with SELECT of "+sql, cl.executeTx(t, sqlBatch("SELECT 1", sql)))
			}
			cl.execDDLFails(t, existsAlready("CONSUMER", "public.c"), sqlStep("CREATE CONSUMER c ON ev"))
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
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
		tx := cl.begin(t, &osmiav1.BeginTx{})
		got, _ := tx.execute(t, sqlStep("CREATE CONSUMER c ON ev"))
		if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_REQUEST" {
			t.Errorf("CREATE CONSUMER in a Transaction = %v, want INVALID_REQUEST", got)
		}
		cl.execDDL(t, sqlStep("CREATE CONSUMER c ON ev"))
	}))
}
