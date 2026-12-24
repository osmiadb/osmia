package conformance

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file create, change, and drop Schedules, and read their
// settings in system.schedules.

// schedulesSQL reads every column of system.schedules, by namespace and
// then by name.
const schedulesSQL = "SELECT * FROM system.schedules ORDER BY schema_name, schedule_name"

// scheduleRow returns the row of system.schedules of the Schedule
// schema.name with the cron expression cron in the zone zone, whose other
// settings are the defaults of CREATE SCHEDULE.
func scheduleRow(schema, name, cron, zone string) *osmiav1.Row {
	return values(stringValue(schema), stringValue(name), stringValue(cron), stringValue(zone), uint64Value(64<<20), uint64Value(1),
		intervalValue(300, 0), uint64Value(5), uint64Value(100), intervalValue(5, 0), intervalValue(300, 0), nullValue(), nullValue(),
		intervalValue(7*24*3600, 0), uint64Value(64<<20))
}

// withCron returns the settings setting of a CREATE SCHEDULE, with the cron
// expression '0 9 * * *' before it when it does not write cron.
func withCron(setting string) string {
	if strings.HasPrefix(setting, "cron ") {
		return setting
	}
	return "cron = '0 9 * * *', " + setting
}

// checkSchedules fails the test when system.schedules does not have the
// rows want.
func (c *client) checkSchedules(t *testing.T, want ...*osmiav1.Row) {
	t.Helper()
	c.checkQueryIn(t, "", schedulesSQL, viewColumns(systemviews.Schedules), want, true)
}

// CREATE SCHEDULE creates a Schedule with the settings that it writes and
// the defaults of the others, ALTER SCHEDULE changes the settings that it
// writes, and DROP SCHEDULE drops it, in public and in another namespace.
// system.schedules shows the settings. A Schedule shares the names of a
// namespace with the other objects: CREATE of a used name fails with
// OBJECT_ALREADY_EXISTS, and a statement on a Schedule that names another
// object fails with OBJECT_NOT_FOUND of a SCHEDULE. IF NOT EXISTS of a used
// name and IF EXISTS of a missing name do nothing. A name of 63 bytes is a
// name, and one of 64 bytes fails with INVALID_VALUE.
func TestScheduleDDLCreatesAltersAndDropsASchedule(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			long := strings.Repeat("s", 63)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA billing"),
				sqlStep("CREATE SCHEDULE billing.daily_report WITH (cron = '0 9 * * *', time_zone = 'Asia/Tokyo')"),
				sqlStep("CREATE SCHEDULE sync_exchange_rates WITH (cron = '0 * * * *', ack_wait = '2 minutes')"),
				sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE SCHEDULE IF NOT EXISTS sync_exchange_rates WITH (cron = 'not a cron')"),
				sqlStep("CREATE SCHEDULE IF NOT EXISTS t WITH (max_inflight = 0)"),
				sqlStep("CREATE SCHEDULE "+long+" WITH (cron = '*/5 * * * *')"),
			)
			rates := scheduleRow("public", "sync_exchange_rates", "0 * * * *", "UTC")
			rates.GetValues()[6] = intervalValue(120, 0)
			cl.checkSchedules(t,
				scheduleRow("billing", "daily_report", "0 9 * * *", "Asia/Tokyo"),
				scheduleRow("public", long, "*/5 * * * *", "UTC"),
				rates,
			)

			cl.execDDL(t, sqlStep("ALTER SCHEDULE sync_exchange_rates SET (cron = '30 */2 * * 1-5', time_zone = 'America/New_York', max_size = '1 MiB', max_inflight = 10000, ack_wait = '1 hour', max_deliver = 1000, max_defer = 1000, retry_delay_min = '1 millisecond', retry_delay_max = '24 hours', dead_letter_max_age = '1 second', dead_letter_max_size = '1 MiB')"))
			altered := values(stringValue("public"), stringValue("sync_exchange_rates"), stringValue("30 */2 * * 1-5"), stringValue("America/New_York"), uint64Value(1<<20), uint64Value(10_000),
				intervalValue(3600, 0), uint64Value(1000), uint64Value(1000), intervalValue(0, 1_000_000), intervalValue(24*3600, 0), intervalValue(1, 0), uint64Value(1<<20),
				intervalValue(7*24*3600, 0), uint64Value(64<<20))
			cl.checkSchedules(t, scheduleRow("billing", "daily_report", "0 9 * * *", "Asia/Tokyo"), scheduleRow("public", long, "*/5 * * * *", "UTC"), altered)
			cl.execDDL(t, sqlStep("ALTER SCHEDULE public.sync_exchange_rates SET (dead_letter_max_age = NULL, dead_letter_max_size = NULL, max_inflight = 1)"))
			altered.GetValues()[5], altered.GetValues()[11], altered.GetValues()[12] = uint64Value(1), nullValue(), nullValue()
			cl.checkSchedules(t, scheduleRow("billing", "daily_report", "0 9 * * *", "Asia/Tokyo"), scheduleRow("public", long, "*/5 * * * *", "UTC"), altered)

			for _, f := range []struct {
				sql  string
				want failure
			}{
				{"CREATE SCHEDULE sync_exchange_rates WITH (cron = '0 9 * * *')", existsAlready("SCHEDULE", "public.sync_exchange_rates")},
				{"CREATE SCHEDULE t WITH (cron = '0 9 * * *')", existsAlready("SCHEDULE", "public.t")},
				{"CREATE TABLE sync_exchange_rates (id INT64, PRIMARY KEY (id))", existsAlready("TABLE", "public.sync_exchange_rates")},
				{"CREATE QUEUE billing.daily_report (type STRING)", existsAlready("QUEUE", "billing.daily_report")},
				{"CREATE SCHEDULE " + long + "s WITH (cron = '0 9 * * *')", invalidValue},
				{"CREATE SCHEDULE \"Daily\" WITH (cron = '0 9 * * *')", invalidValue},
				{"CREATE SCHEDULE nope.s WITH (cron = '0 9 * * *')", notFoundOf("SCHEMA", "nope")},
				{"ALTER SCHEDULE nope SET (max_inflight = 2)", notFoundOf("SCHEDULE", "public.nope")},
				{"ALTER SCHEDULE t SET (max_inflight = 2)", notFoundOf("SCHEDULE", "public.t")},
				{"ALTER SCHEDULE daily_report SET (max_inflight = 2)", notFoundOf("SCHEDULE", "public.daily_report")},
				{"ALTER SCHEDULE " + long + "s SET (max_inflight = 2)", notFoundOf("SCHEDULE", "public."+long+"s")},
				{"ALTER QUEUE sync_exchange_rates SET (max_inflight = 2)", notFoundOf("QUEUE", "public.sync_exchange_rates")},
				{"DROP SCHEDULE nope", notFoundOf("SCHEDULE", "public.nope")},
				{"DROP SCHEDULE t", notFoundOf("SCHEDULE", "public.t")},
				{"DROP TABLE sync_exchange_rates", notFoundOf("TABLE", "public.sync_exchange_rates")},
				{"DROP STREAM sync_exchange_rates", notFoundOf("STREAM", "public.sync_exchange_rates")},
			} {
				cl.execDDLFails(t, f.want, sqlStep(f.sql))
			}

			cl.execDDL(t,
				sqlStep("DROP SCHEDULE IF EXISTS nope"),
				sqlStep("DROP SCHEDULE IF EXISTS t"),
				sqlStep("DROP SCHEDULE sync_exchange_rates"),
				sqlStep("DROP SCHEDULE billing.daily_report CASCADE"),
				sqlStep("DROP SCHEDULE IF EXISTS "+long),
			)
			cl.checkSchedules(t)
			cl.execDDLFails(t, notFoundOf("SCHEDULE", "public.sync_exchange_rates"), sqlStep("DROP SCHEDULE sync_exchange_rates"))
			cl.execDDL(t,
				sqlStep("CREATE TABLE sync_exchange_rates (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE SCHEDULE billing.daily_report WITH (cron = '0 10 * * *')"),
			)
			cl.checkSchedules(t, scheduleRow("billing", "daily_report", "0 10 * * *", "UTC"))
		},
	})
}

// Each setting of a Schedule takes the values of its range, and fails with
// INVALID_VALUE out of it. NULL fails with INVALID_VALUE for each setting
// but dead_letter_max_age and dead_letter_max_size. A CREATE SCHEDULE
// without cron, and a setting that a Schedule does not have, fail with
// INVALID_REQUEST. retry_delay_min is at most retry_delay_max after the
// statement, also when ALTER SCHEDULE writes only one of them.
func TestScheduleDDLChecksTheSettings(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, w := range []string{
				"cron = '0 0 1 1 *'",
				"cron = '0-59/15 0,12 * 1-12 0-6'",
				"time_zone = 'UTC'",
				"time_zone = 'Australia/Lord_Howe'",
				"max_size = '1 MiB'",
				"max_inflight = 1",
				"max_inflight = 10000",
				"ack_wait = '1 second'",
				"ack_wait = '1 hour'",
				"max_deliver = 1",
				"max_deliver = 1000",
				"max_defer = 1",
				"max_defer = 1000",
				"retry_delay_min = '1 millisecond'",
				"retry_delay_min = '5 minutes'",
				"retry_delay_max = '5 seconds'",
				"retry_delay_max = '24 hours'",
				"dead_letter_max_age = '1 second'",
				"dead_letter_max_age = NULL",
				"dead_letter_max_size = '1 MiB'",
				"dead_letter_max_size = NULL",
				"completed_max_age = '0 seconds'",
				"completed_max_age = '3650 days'",
				"completed_max_size = '1 MiB'",
				"completed_max_size = '16 TiB'",
			} {
				cl.execDDL(t, sqlStep("CREATE SCHEDULE s WITH ("+withCron(w)+")"), sqlStep("DROP SCHEDULE s"))
			}
			cl.execDDL(t, sqlStep("CREATE SCHEDULE s WITH (cron = '0 9 * * *')"))
			for _, f := range []struct {
				setting string
				want    failure
			}{
				{"cron = '0 9 * *'", invalidValue},
				{"cron = '60 9 * * *'", invalidValue},
				{"cron = '0 9 1 * 1'", invalidValue},
				{"cron = '0 9 31 2 *'", invalidValue},
				{"time_zone = 'asia/tokyo'", invalidValue},
				{"max_size = '1023 KiB'", invalidValue},
				{"max_inflight = 0", invalidValue},
				{"max_inflight = 10001", invalidValue},
				{"ack_wait = '999 milliseconds'", invalidValue},
				{"ack_wait = '61 minutes'", invalidValue},
				{"max_deliver = 0", invalidValue},
				{"max_deliver = 1001", invalidValue},
				{"max_defer = 0", invalidValue},
				{"max_defer = 1001", invalidValue},
				{"retry_delay_min = '999 microseconds'", invalidValue},
				{"retry_delay_min = '6 minutes'", invalidValue},
				{"retry_delay_max = '4 seconds'", invalidValue},
				{"retry_delay_max = '25 hours'", invalidValue},
				{"dead_letter_max_age = '999 milliseconds'", invalidValue},
				{"dead_letter_max_size = '1023 KiB'", invalidValue},
				{"cron = NULL", invalidValue},
				{"time_zone = NULL", invalidValue},
				{"max_size = NULL", invalidValue},
				{"max_inflight = NULL", invalidValue},
				{"ack_wait = NULL", invalidValue},
				{"max_deliver = NULL", invalidValue},
				{"max_defer = NULL", invalidValue},
				{"retry_delay_min = NULL", invalidValue},
				{"retry_delay_max = NULL", invalidValue},
				{"max_age = '1 day'", invalidRequest},
				{"on_full = 'REJECT'", invalidRequest},
				{"max_size_per_tenant = '1 MiB'", invalidRequest},
				{"max_inflight_per_tenant = 4", invalidRequest},
				{"completed_max_age = '-1 second'", invalidValue},
				{"completed_max_age = NULL", invalidValue},
				{"completed_max_size = '1023 KiB'", invalidValue},
				{"completed_max_size = NULL", invalidValue},
			} {
				cl.execDDLFails(t, f.want, sqlStep("ALTER SCHEDULE s SET ("+f.setting+")"))
				cl.execDDLFails(t, f.want, sqlStep("CREATE SCHEDULE s2 WITH ("+withCron(f.setting)+")"))
			}
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE SCHEDULE s2"))
			cl.execDDLFails(t, invalidRequest, sqlStep("CREATE SCHEDULE s2 WITH (time_zone = 'UTC')"))
			cl.checkSchedules(t, scheduleRow("public", "s", "0 9 * * *", "UTC"))
		},
	})
}

// DROP SCHEMA of a namespace with a Schedule fails with DEPENDENTS_EXIST
// and drops nothing. DROP SCHEMA ... CASCADE drops its Schedules with it,
// and leaves those of other namespaces.
func TestScheduleDDLDropSchemaDropsItsSchedulesOnlyWithCascade(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA jobs"),
				sqlStep("CREATE SCHEDULE jobs.nightly WITH (cron = '0 2 * * *')"),
				sqlStep("CREATE SCHEDULE jobs.hourly WITH (cron = '0 * * * *')"),
				sqlStep("CREATE SCHEDULE nightly WITH (cron = '0 3 * * *')"),
			)
			cl.execDDLFails(t, dependents("SCHEMA", "jobs"), sqlStep("DROP SCHEMA jobs"))
			cl.checkSchedules(t,
				scheduleRow("jobs", "hourly", "0 * * * *", "UTC"),
				scheduleRow("jobs", "nightly", "0 2 * * *", "UTC"),
				scheduleRow("public", "nightly", "0 3 * * *", "UTC"),
			)
			cl.execDDL(t, sqlStep("DROP SCHEMA jobs CASCADE"))
			cl.checkSchedules(t, scheduleRow("public", "nightly", "0 3 * * *", "UTC"))
			cl.execDDL(t, sqlStep("CREATE SCHEMA jobs"), sqlStep("CREATE SCHEDULE jobs.nightly WITH (cron = '0 4 * * *')"))
			cl.checkSchedules(t, scheduleRow("jobs", "nightly", "0 4 * * *", "UTC"), scheduleRow("public", "nightly", "0 3 * * *", "UTC"))
		},
	})
}

// The statements on a Schedule in one ExecuteCatalogTx see the Schedules
// that the earlier statements created, changed, and dropped, and commit
// together. When a later statement fails, none of them commits.
func TestScheduleDDLInOneCatalogTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL runs in a batch"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEDULE a WITH (cron = '0 9 * * *')"),
				sqlStep("ALTER SCHEDULE a SET (max_inflight = 3)"),
				sqlStep("ALTER SCHEDULE a SET (cron = '0 10 * * *')"),
				sqlStep("CREATE SCHEDULE b WITH (cron = '0 9 * * *')"),
				sqlStep("DROP SCHEDULE b"),
				sqlStep("CREATE TABLE b (id INT64, PRIMARY KEY (id))"),
			)
			a := scheduleRow("public", "a", "0 10 * * *", "UTC")
			a.GetValues()[5] = uint64Value(3)
			cl.checkSchedules(t, a)
			cl.execDDLFails(t, invalidValue,
				sqlStep("CREATE SCHEDULE c WITH (cron = '0 9 * * *')"),
				sqlStep("ALTER SCHEDULE a SET (max_inflight = 4)"),
				sqlStep("DROP SCHEDULE a"),
				sqlStep("ALTER SCHEDULE c SET (max_defer = 0)"),
			)
			cl.execDDLFails(t, existsAlready("SCHEDULE", "public.a"),
				sqlStep("ALTER SCHEDULE a SET (max_inflight = 5)"),
				sqlStep("CREATE SCHEDULE a WITH (cron = '0 9 * * *')"),
			)
			cl.checkSchedules(t, a)
		},
	})
}

// system.schedules answers a Query without a tenant alone: a Query with a
// tenant and a CROSS TENANT query fail with INVALID_REQUEST, and so does a
// transaction that reads it.
func TestScheduleDDLViewIsReadWithoutATenant(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the view is read by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createTKString), sqlStep("CREATE SCHEDULE s WITH (cron = '0 9 * * *')"))
			cl.checkSchedules(t, scheduleRow("public", "s", "0 9 * * *", "UTC"))
			cl.queryFailsIn(t, "acme", schedulesSQL, invalidRequest)
			cl.queryFailsIn(t, "", "CROSS TENANT "+schedulesSQL, invalidRequest)
			cl.fails(t, invalidRequest, sqlStep(schedulesSQL))
		},
	})
}
