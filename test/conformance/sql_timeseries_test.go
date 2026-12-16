package conformance

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// instant returns the TIMESTAMP value of the RFC 3339 text s.
func instant(t *testing.T, s string) *osmiav1.Value {
	t.Helper()
	u, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return timestampValue(u.Unix(), int32(u.Nanosecond()))
}

// valueCase is a query of one item v, the type of v, and its value.
type valueCase struct {
	sql, typ string
	want     *osmiav1.Value
}

// checkValues runs each query of cases in a batch and in a Query, and fails
// the test when its one row is not the value of the case.
func checkValues(t *testing.T, cl *client, cases []valueCase) {
	t.Helper()
	for _, q := range cases {
		cl.checkBoth(t, q.sql, nil, cols("v", q.typ), []*osmiav1.Row{values(q.want)}, false)
	}
}

// failsWithReason runs sql in a batch, and fails the test when the batch does not
// fail with the reason. It does not check the metadata of the error.
func failsWithReason(t *testing.T, cl *client, reason string, sql string, params ...*osmiav1.Value) {
	t.Helper()
	if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(sql, params...)}}); got.reason != reason {
		t.Errorf("ExecuteTx of %s = %v, want the reason %s", sql, got, reason)
	}
}

// date_trunc returns the first instant of the calendar unit that has the
// instant, and date_part a field of the calendar, on the clock of the time
// zone of their argument tz. A week starts on Monday, and the day of the
// week is 1 for Monday to 7 for Sunday. Where the clock skips 00:00:00, the
// day starts at the first instant that it reads. Where it reads an hour
// twice, date_trunc to the hour stays on the side of the change that the
// instant is on. Of a DATE, they take no time zone. A unit that the form
// does not take fails with INVALID_VALUE, and a TIMESTAMP without a time
// zone, or a DATE with one, with TYPE_MISMATCH.
func TestDateTruncAndDatePartReadTheClockOfTheZone(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const at = "TIMESTAMP '2026-08-15T12:34:56.789Z', 'UTC'"
			trunc := func(unit, arg, want string) valueCase {
				return valueCase{"SELECT date_trunc('" + unit + "', " + arg + ") AS v", "TIMESTAMP", instant(t, want)}
			}
			part := func(unit, arg string, want int64) valueCase {
				return valueCase{"SELECT date_part('" + unit + "', " + arg + ") AS v", "INT64", int64Value(want)}
			}
			truncDate := func(unit, d string, want *osmiav1.Value) valueCase {
				return valueCase{"SELECT date_trunc('" + unit + "', DATE '" + d + "') AS v", "DATE", want}
			}
			const tokyo = "TIMESTAMP '2026-12-31T20:00:00Z', 'Asia/Tokyo'"
			newYork := func(s string) string { return "TIMESTAMP '" + s + "', 'America/New_York'" }
			checkValues(t, cl, []valueCase{
				trunc("year", at, "2026-01-01T00:00:00Z"),
				trunc("quarter", at, "2026-07-01T00:00:00Z"),
				trunc("month", at, "2026-08-01T00:00:00Z"),
				trunc("week", at, "2026-08-10T00:00:00Z"),
				trunc("day", at, "2026-08-15T00:00:00Z"),
				trunc("hour", at, "2026-08-15T12:00:00Z"),
				trunc("minute", at, "2026-08-15T12:34:00Z"),
				trunc("second", at, "2026-08-15T12:34:56Z"),
				part("year", at, 2026),
				part("quarter", at, 3),
				part("month", at, 8),
				part("day", at, 15),
				part("hour", at, 12),
				part("minute", at, 34),
				part("second", at, 56),
				part("dow", at, 6),
				part("dow", "TIMESTAMP '2026-08-16T12:00:00Z', 'UTC'", 7),
				part("dow", "TIMESTAMP '2026-08-17T12:00:00Z', 'UTC'", 1),
				trunc("year", tokyo, "2026-12-31T15:00:00Z"),
				part("year", tokyo, 2027),
				part("hour", tokyo, 5),
				part("hour", "TIMESTAMP '2026-12-31T20:00:00Z', 'Asia/Kathmandu'", 1),
				part("minute", "TIMESTAMP '2026-12-31T20:00:00Z', 'Asia/Kathmandu'", 45),
				// Santiago skips 00:00 to 01:00 on 2026-09-06.
				trunc("day", "TIMESTAMP '2026-09-06T12:00:00Z', 'America/Santiago'", "2026-09-06T04:00:00Z"),
				// New York skips 02:00 to 03:00 on 2026-03-08, and reads 01:00
				// to 02:00 twice on 2026-11-01.
				trunc("day", newYork("2026-03-08T12:00:00Z"), "2026-03-08T05:00:00Z"),
				trunc("hour", newYork("2026-03-08T07:30:00Z"), "2026-03-08T07:00:00Z"),
				trunc("hour", newYork("2026-11-01T05:30:00Z"), "2026-11-01T05:00:00Z"),
				trunc("hour", newYork("2026-11-01T06:30:00Z"), "2026-11-01T06:00:00Z"),
				part("hour", newYork("2026-11-01T05:30:00Z"), 1),
				part("hour", newYork("2026-11-01T06:30:00Z"), 1),
				trunc("day", newYork("2026-11-01T06:30:00Z"), "2026-11-01T04:00:00Z"),
				// The time zone can be any STRING.
				trunc("day", "TIMESTAMP '2026-12-31T20:00:00Z', 'Asia/' || 'Tokyo'", "2026-12-31T15:00:00Z"),
				// A DATE takes no time zone. 2026-08-15 is a Saturday.
				truncDate("year", "2026-08-15", dateValue(2026, 1, 1)),
				truncDate("quarter", "2026-08-15", dateValue(2026, 7, 1)),
				truncDate("month", "2026-08-15", dateValue(2026, 8, 1)),
				truncDate("week", "2026-08-15", dateValue(2026, 8, 10)),
				truncDate("week", "0001-01-07", dateValue(1, 1, 1)),
				part("year", "DATE '2026-08-15'", 2026),
				part("quarter", "DATE '2026-08-15'", 3),
				part("month", "DATE '2026-08-15'", 8),
				part("day", "DATE '2026-08-15'", 15),
				part("dow", "DATE '2026-08-15'", 6),
			})
			cl.checkBoth(t, "SELECT date_trunc('day', CAST(NULL AS TIMESTAMP), 'UTC') AS v, date_part('day', TIMESTAMP '2026-01-01T00:00:00Z', CAST(NULL AS STRING)) AS w", nil,
				cols("v", "Nullable(TIMESTAMP)", "w", "Nullable(INT64)"), []*osmiav1.Row{values(nullValue(), nullValue())}, false)
			for _, sql := range []string{
				"SELECT date_trunc('dow', TIMESTAMP '2026-01-01T00:00:00Z', 'UTC') AS v",
				"SELECT date_part('week', TIMESTAMP '2026-01-01T00:00:00Z', 'UTC') AS v",
				"SELECT date_trunc('day', DATE '2026-01-01') AS v",
				"SELECT date_part('hour', DATE '2026-01-01') AS v",
				"SELECT date_trunc('Day', TIMESTAMP '2026-01-01T00:00:00Z', 'UTC') AS v",
				"SELECT date_trunc('day', TIMESTAMP '2026-01-01T00:00:00Z', 'asia/tokyo') AS v",
				"SELECT date_part('day', TIMESTAMP '2026-01-01T00:00:00Z', '+09:00') AS v",
			} {
				failsWithReason(t, cl, "INVALID_VALUE", sql)
			}
			for _, sql := range []string{
				"SELECT date_trunc('day', TIMESTAMP '2026-01-01T00:00:00Z') AS v",
				"SELECT date_part('day', TIMESTAMP '2026-01-01T00:00:00Z') AS v",
				"SELECT date_trunc('day', DATE '2026-01-01', 'UTC') AS v",
				"SELECT date_trunc(lower('DAY'), TIMESTAMP '2026-01-01T00:00:00Z', 'UTC') AS v",
			} {
				failsWithReason(t, cl, "TYPE_MISMATCH", sql)
			}
			// A start outside the range of TIMESTAMP fails.
			failsWithReason(t, cl, "VALUE_OUT_OF_RANGE", "SELECT date_trunc('year', TIMESTAMP '0001-06-01T00:00:00Z', 'Asia/Tokyo') AS v")
			// A time zone that is not a literal is read when the call runs.
			failsWithReason(t, cl, "INVALID_VALUE", "SELECT date_trunc('day', TIMESTAMP '2026-01-01T00:00:00Z', $p1) AS v", stringValue("Mars/Olympus"))
			cl.checkBoth(t, "SELECT date_trunc('day', TIMESTAMP '2026-12-31T20:00:00Z', $p1) AS v", []*osmiav1.Value{stringValue("Asia/Tokyo")},
				cols("v", "Nullable(TIMESTAMP)"), []*osmiav1.Row{values(instant(t, "2026-12-31T15:00:00Z"))}, false)
		},
	})
}

// to_date returns the date of an instant on the calendar of a time zone,
// and to_timestamp the instant at which a date starts in a time zone: its
// 00:00:00, or the first instant that the clock reads on a day whose
// 00:00:00 it skips. A result outside the range of its type fails with
// VALUE_OUT_OF_RANGE. A name that the time zone data does not have, or a
// fixed offset, fails with INVALID_VALUE: a literal when the statement is
// checked, and another expression when it runs. A string literal in the
// place of the date of to_timestamp is a DATE. No CAST converts between
// TIMESTAMP and DATE.
func TestToDateAndToTimestampConvertInAZone(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			toDate := func(ts, tz string, want *osmiav1.Value) valueCase {
				return valueCase{"SELECT to_date(TIMESTAMP '" + ts + "', '" + tz + "') AS v", "DATE", want}
			}
			toTimestamp := func(d, tz, want string) valueCase {
				return valueCase{"SELECT to_timestamp(DATE '" + d + "', '" + tz + "') AS v", "TIMESTAMP", instant(t, want)}
			}
			checkValues(t, cl, []valueCase{
				toDate("2026-12-31T14:59:59.999999Z", "Asia/Tokyo", dateValue(2026, 12, 31)),
				toDate("2026-12-31T15:00:00Z", "Asia/Tokyo", dateValue(2027, 1, 1)),
				toDate("2026-01-15T04:59:59Z", "America/New_York", dateValue(2026, 1, 14)),
				toDate("0001-01-01T00:00:00Z", "UTC", dateValue(1, 1, 1)),
				toDate("9999-12-31T23:59:59.999999Z", "America/New_York", dateValue(9999, 12, 31)),
				toTimestamp("2026-12-11", "Asia/Tokyo", "2026-12-10T15:00:00Z"),
				toTimestamp("2026-03-08", "America/New_York", "2026-03-08T05:00:00Z"),
				// Sao Paulo and Havana skip 00:00 to 01:00 on these days.
				toTimestamp("2018-11-04", "America/Sao_Paulo", "2018-11-04T03:00:00Z"),
				toTimestamp("2024-03-10", "America/Havana", "2024-03-10T05:00:00Z"),
				// The local mean time of New York was -4:56:02.
				toTimestamp("0001-01-01", "America/New_York", "0001-01-01T04:56:02Z"),
				toTimestamp("9999-12-31", "UTC", "9999-12-31T00:00:00Z"),
				{"SELECT to_timestamp('2026-12-11', 'Asia/Tokyo') AS v", "TIMESTAMP", instant(t, "2026-12-10T15:00:00Z")},
			})
			cl.checkBoth(t, "SELECT to_date($p1, $p2) AS d, to_timestamp($p3, $p2) AS t", []*osmiav1.Value{instant(t, "2026-12-31T15:00:00Z"), stringValue("Asia/Tokyo"), dateValue(2026, 12, 11)},
				cols("d", "Nullable(DATE)", "t", "Nullable(TIMESTAMP)"), []*osmiav1.Row{values(dateValue(2027, 1, 1), instant(t, "2026-12-10T15:00:00Z"))}, false)
			cl.checkBoth(t, "SELECT to_date(CAST(NULL AS TIMESTAMP), 'UTC') AS d, to_timestamp(DATE '2026-01-01', CAST(NULL AS STRING)) AS t", nil,
				cols("d", "Nullable(DATE)", "t", "Nullable(TIMESTAMP)"), []*osmiav1.Row{values(nullValue(), nullValue())}, false)
			for _, sql := range []string{
				"SELECT to_date(TIMESTAMP '9999-12-31T23:59:59.999999Z', 'Asia/Tokyo') AS v",
				"SELECT to_date(TIMESTAMP '0001-01-01T00:00:00Z', 'America/New_York') AS v",
				"SELECT to_timestamp(DATE '0001-01-01', 'Asia/Tokyo') AS v",
			} {
				failsWithReason(t, cl, "VALUE_OUT_OF_RANGE", sql)
			}
			for _, sql := range []string{
				"SELECT to_date(TIMESTAMP '2026-01-01T00:00:00Z', 'Mars/Olympus') AS v",
				"SELECT to_date(TIMESTAMP '2026-01-01T00:00:00Z', '+09:00') AS v",
				"SELECT to_timestamp(DATE '2026-01-01', 'JST') AS v",
				"SELECT to_timestamp('2026-02-30', 'UTC') AS v",
			} {
				failsWithReason(t, cl, "INVALID_VALUE", sql)
			}
			failsWithReason(t, cl, "INVALID_VALUE", "SELECT to_timestamp(DATE '2026-01-01', $p1) AS v", stringValue("+09:00"))
			for _, sql := range []string{
				"SELECT CAST(TIMESTAMP '2026-01-01T00:00:00Z' AS DATE) AS v",
				"SELECT CAST(DATE '2026-01-01' AS TIMESTAMP) AS v",
				"SELECT to_date(DATE '2026-01-01', 'UTC') AS v",
				"SELECT to_timestamp(TIMESTAMP '2026-01-01T00:00:00Z', 'UTC') AS v",
				"SELECT to_date(TIMESTAMP '2026-01-01T00:00:00Z', 9) AS v",
			} {
				failsWithReason(t, cl, "TYPE_MISMATCH", sql)
			}
		},
	})
}

// parse_timestamp reads a date and a time in the forms that it accepts. A
// text with an offset is the instant that the offset gives. A time without
// one is a time on the clock of the time zone, which fails with
// INVALID_VALUE where the clock skips it or reads it twice. A date alone is
// the start of the day, as to_timestamp gives it. It checks the time zone
// before the text, also for a text with an offset.
func TestParseTimestampReadsATextInAZone(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			parse := func(text, tz, want string) valueCase {
				return valueCase{"SELECT parse_timestamp('" + text + "', '" + tz + "') AS v", "TIMESTAMP", instant(t, want)}
			}
			checkValues(t, cl, []valueCase{
				parse("2026-12-11 12:00", "Asia/Tokyo", "2026-12-11T03:00:00Z"),
				parse("  2026/1/5 9:00:00.123456789\t", "UTC", "2026-01-05T09:00:00.123456Z"),
				parse("2026-01-05t09:00z", "Asia/Tokyo", "2026-01-05T09:00:00Z"),
				parse("2026-01-05 09:00 -0930", "UTC", "2026-01-05T18:30:00Z"),
				parse("2026-01-05T09:00+09", "America/New_York", "2026-01-05T00:00:00Z"),
				parse("2026-11-01 01:30-05:00", "America/New_York", "2026-11-01T06:30:00Z"),
				parse("2026-1-5", "Asia/Tokyo", "2026-01-04T15:00:00Z"),
				parse("2018-11-04", "America/Sao_Paulo", "2018-11-04T03:00:00Z"),
				parse("0001-01-01 00:00", "America/New_York", "0001-01-01T04:56:02Z"),
			})
			for _, sql := range []string{
				"SELECT parse_timestamp('2026-03-08 02:30', 'America/New_York') AS v",
				"SELECT parse_timestamp('2026-11-01 01:30', 'America/New_York') AS v",
				"SELECT parse_timestamp('2018-11-04 00:30', 'America/Sao_Paulo') AS v",
				"SELECT parse_timestamp('2026-12-11+09:00', 'UTC') AS v",
				"SELECT parse_timestamp('12/11/2026', 'UTC') AS v",
				"SELECT parse_timestamp('26-12-11', 'UTC') AS v",
				"SELECT parse_timestamp('2026-12-11 12:00 PST', 'UTC') AS v",
				"SELECT parse_timestamp('2026/12-11', 'UTC') AS v",
				"SELECT parse_timestamp('2026-12-11 23:59:60', 'UTC') AS v",
				"SELECT parse_timestamp('2026-12-11T12:00+09:00', 'Mars/Olympus') AS v",
				"SELECT parse_timestamp('2026-12-11T12:00+09:00', '+09:00') AS v",
			} {
				failsWithReason(t, cl, "INVALID_VALUE", sql)
			}
			failsWithReason(t, cl, "INVALID_VALUE", "SELECT parse_timestamp('2026-12-11T12:00+09:00', $p1) AS v", stringValue("Mars/Olympus"))
			for _, sql := range []string{
				"SELECT parse_timestamp('0001-01-01', 'Asia/Tokyo') AS v",
				"SELECT parse_timestamp('9999-12-31 23:59:59.999999', 'America/New_York') AS v",
			} {
				failsWithReason(t, cl, "VALUE_OUT_OF_RANGE", sql)
			}
			cl.checkBoth(t, "SELECT parse_timestamp(CAST(NULL AS STRING), $p1) AS v", []*osmiav1.Value{stringValue("Mars/Olympus")},
				cols("v", "Nullable(TIMESTAMP)"), []*osmiav1.Row{values(nullValue())}, false)
		},
	})
}

// add_months moves a date by months, and puts a day that the month of the
// result does not have on the last day of that month. A result outside the
// range of DATE fails with VALUE_OUT_OF_RANGE.
func TestAddMonthsMovesADateByMonths(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			add := func(d, months string, want *osmiav1.Value) valueCase {
				return valueCase{"SELECT add_months(DATE '" + d + "', " + months + ") AS v", "DATE", want}
			}
			checkValues(t, cl, []valueCase{
				add("2026-01-31", "1", dateValue(2026, 2, 28)),
				add("2024-01-31", "1", dateValue(2024, 2, 29)),
				add("2026-03-31", "-1", dateValue(2026, 2, 28)),
				add("2026-01-15", "-13", dateValue(2024, 12, 15)),
				add("9999-11-30", "1", dateValue(9999, 12, 30)),
				add("0001-02-28", "-1", dateValue(1, 1, 28)),
			})
			for _, sql := range []string{
				"SELECT add_months(DATE '9999-12-01', 1) AS v",
				"SELECT add_months(DATE '0001-01-31', -1) AS v",
				"SELECT add_months(DATE '2026-01-15', 9223372036854775807) AS v",
				"SELECT add_months(DATE '2026-01-15', -9223372036854775808) AS v",
			} {
				failsWithReason(t, cl, "VALUE_OUT_OF_RANGE", sql)
			}
		},
	})
}

// A nominal type over STRING, TIMESTAMP, or DATE goes into the functions of
// strings and of times without a CAST. date_trunc, time_bucket, add_months,
// and an INTERVAL added to or subtracted from it keep the nominal type. The
// difference of two values of one nominal type has the type of the
// difference of its base type. The other functions give their base type. A
// parameter of such a function takes the nominal type of another place of
// the same parameter.
func TestTheCalendarFunctionsKeepANominalType(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TYPE ev_at AS TIMESTAMP"), sqlStep("CREATE TYPE ev_at2 AS TIMESTAMP"),
				sqlStep("CREATE TYPE due_on AS DATE"), sqlStep("CREATE TYPE zone_name AS STRING"),
				sqlStep("CREATE TABLE evs (id INT64, at ev_at, at2 ev_at2, raw TIMESTAMP, d due_on, z zone_name, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO evs (id, at, at2, raw, d, z) VALUES (1, '2026-01-31T15:00:00Z', '2026-01-31T15:00:00Z', '2026-01-31T15:00:00Z', '2026-01-31', 'Asia/Tokyo')"))
			ts := func(s string) *osmiav1.Value { return instant(t, s) }
			for _, q := range []valueCase{
				{"SELECT date_trunc('day', at, z) AS v FROM evs", "public.ev_at", ts("2026-01-31T15:00:00Z")},
				{"SELECT time_bucket(INTERVAL '1 day', at) AS v FROM evs", "public.ev_at", ts("2026-01-31T00:00:00Z")},
				{"SELECT time_bucket(INTERVAL '1 day', at, at) AS v FROM evs", "public.ev_at", ts("2026-01-31T15:00:00Z")},
				{"SELECT at + INTERVAL '1 hour' AS v FROM evs", "public.ev_at", ts("2026-01-31T16:00:00Z")},
				{"SELECT at - at AS v FROM evs", "INTERVAL", intervalValue(0, 0)},
				{"SELECT add_months(d, 1) AS v FROM evs", "public.due_on", dateValue(2026, 2, 28)},
				{"SELECT date_trunc('month', d) AS v FROM evs", "public.due_on", dateValue(2026, 1, 1)},
				{"SELECT d + INTERVAL '1 day' AS v FROM evs", "public.due_on", dateValue(2026, 2, 1)},
				{"SELECT d - d AS v FROM evs", "INT64", int64Value(0)},
				{"SELECT to_date(at, z) AS v FROM evs", "DATE", dateValue(2026, 2, 1)},
				{"SELECT to_timestamp(d, z) AS v FROM evs", "TIMESTAMP", ts("2026-01-30T15:00:00Z")},
				{"SELECT date_part('day', d) AS v FROM evs", "INT64", int64Value(31)},
				{"SELECT lower(z) AS v FROM evs", "STRING", stringValue("asia/tokyo")},
				{"SELECT char_length(z) AS v FROM evs", "INT64", int64Value(10)},
			} {
				cl.checkBoth(t, q.sql, nil, cols("v", q.typ), []*osmiav1.Row{values(q.want)}, false)
			}
			cl.checkBoth(t, "SELECT id FROM evs WHERE z = $p1 AND raw >= to_timestamp($p2, $p1)", []*osmiav1.Value{stringValue("Asia/Tokyo"), dateValue(2026, 1, 31)},
				cols("id", "INT64"), []*osmiav1.Row{values(int64Value(1))}, false)
			at, day := ts("2026-01-31T15:00:00Z"), dateValue(2026, 1, 31)
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
				typ    string
				want   *osmiav1.Value
			}{
				{"SELECT add_months($p1, 1) AS v FROM evs WHERE d = $p1", []*osmiav1.Value{day}, "Nullable(public.due_on)", dateValue(2026, 2, 28)},
				{"SELECT date_trunc('month', $p1) AS v FROM evs WHERE d = $p1", []*osmiav1.Value{day}, "Nullable(public.due_on)", dateValue(2026, 1, 1)},
				{"SELECT date_trunc('day', $p1, $p2) AS v FROM evs WHERE at = $p1", []*osmiav1.Value{at, stringValue("Asia/Tokyo")}, "Nullable(public.ev_at)", at},
				{"SELECT time_bucket('1 hour', $p1) AS v FROM evs WHERE at = $p1", []*osmiav1.Value{at}, "Nullable(public.ev_at)", at},
				{"SELECT time_bucket('1 day', $p1, at) AS v FROM evs WHERE at = $p1", []*osmiav1.Value{at}, "Nullable(public.ev_at)", at},
				{"SELECT time_bucket('1 day', at, $p1) AS v FROM evs WHERE at = $p1", []*osmiav1.Value{at}, "Nullable(public.ev_at)", at},
				{"SELECT $p1 - at AS v FROM evs", []*osmiav1.Value{ts("2026-01-31T16:00:00Z")}, "Nullable(INTERVAL)", intervalValue(3600, 0)},
				{"SELECT $p1 - d AS v FROM evs", []*osmiav1.Value{dateValue(2026, 2, 2)}, "Nullable(INT64)", int64Value(2)},
				{"SELECT byte_length($p1) AS v FROM evs WHERE z = $p1", []*osmiav1.Value{stringValue("Asia/Tokyo")}, "Nullable(INT64)", int64Value(10)},
			} {
				cl.checkBoth(t, q.sql, q.params, cols("v", q.typ), []*osmiav1.Row{values(q.want)}, false)
			}
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
			}{
				{"SELECT id FROM evs WHERE at = $p1 AND date_trunc('day', $p1, 'UTC') <= at AND time_bucket('1 hour', $p1) = at", []*osmiav1.Value{at}},
				{"SELECT id FROM evs WHERE d = $p1 AND add_months($p1, 0) = d AND date_trunc('month', $p1) <= d", []*osmiav1.Value{day}},
				{"SELECT id FROM evs WHERE raw >= to_timestamp($p1, $p2) AND raw < to_timestamp($p1 + INTERVAL '1 day', $p2)", []*osmiav1.Value{dateValue(2026, 2, 1), stringValue("Asia/Tokyo")}},
			} {
				cl.checkBoth(t, q.sql, q.params, cols("id", "INT64"), []*osmiav1.Row{values(int64Value(1))}, false)
			}
			for _, sql := range []string{
				"SELECT time_bucket('1 hour', at, $p1) AS v FROM evs WHERE at2 = $p1",
				"SELECT time_bucket('1 hour', $p1, at) AS v FROM evs WHERE at2 = $p1",
				"SELECT $p1 - at AS v FROM evs WHERE at2 = $p1",
				"SELECT byte_length($p1) AS v FROM evs",
			} {
				failsWithReason(t, cl, "TYPE_MISMATCH", sql)
			}
			for _, sql := range []string{
				"SELECT at - at2 AS v FROM evs",
				"SELECT at - raw AS v FROM evs",
				"SELECT at - $p1 AS v FROM evs",
				"SELECT time_bucket(INTERVAL '1 day', at, at2) AS v FROM evs",
				"SELECT date_part('day', at) AS v FROM evs",
				"SELECT z || 'x' AS v FROM evs",
				"SELECT id FROM evs WHERE z = $p1 AND json_value(JSON '{}', $p1) IS NULL",
			} {
				failsWithReason(t, cl, "TYPE_MISMATCH", sql)
			}
		},
	})
}

// time_bucket returns the start of the bucket of the fixed width that has
// the instant: the last instant origin + k*width, for an integer k, that is
// not after it. The origin is 1970-01-01T00:00:00Z when the call has none.
func TestTimeBucketRoundsDownToTheStartOfItsBucket(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			bucket := func(args, want string) valueCase {
				return valueCase{"SELECT time_bucket(" + args + ") AS v", "TIMESTAMP", instant(t, want)}
			}
			checkValues(t, cl, []valueCase{
				bucket("INTERVAL '15 minutes', TIMESTAMP '2026-08-15T12:34:56Z'", "2026-08-15T12:30:00Z"),
				bucket("INTERVAL '15 minutes', TIMESTAMP '2026-08-15T12:30:00Z'", "2026-08-15T12:30:00Z"),
				bucket("INTERVAL '15 minutes', TIMESTAMP '1969-12-31T23:59:59.999999Z'", "1969-12-31T23:45:00Z"),
				bucket("INTERVAL '1 day', TIMESTAMP '0001-01-01T12:00:00Z'", "0001-01-01T00:00:00Z"),
				bucket("INTERVAL '7 days', TIMESTAMP '2026-08-15T12:00:00Z', TIMESTAMP '2026-08-10T00:00:00Z'", "2026-08-10T00:00:00Z"),
				bucket("INTERVAL '7 days', TIMESTAMP '2026-08-09T12:00:00Z', TIMESTAMP '2026-08-10T00:00:00Z'", "2026-08-03T00:00:00Z"),
				bucket("INTERVAL '1 hour', TIMESTAMP '2026-08-15T18:19:56+05:45'", "2026-08-15T12:00:00Z"),
			})
		},
	})
}

// The functions of time read the rows in the places of expressions: in
// WHERE, GROUP BY, and HAVING, in a CHECK constraint, and in a STORED
// generated column.
func TestTheFunctionsOfTimeReadTheRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(`CREATE TABLE readings (id INT64, at TIMESTAMP, ms FLOAT64,
				day TIMESTAMP AS (date_trunc('day', at, 'Asia/Tokyo')) STORED,
				slot TIMESTAMP AS (time_bucket(INTERVAL '6 hours', at)) STORED,
				PRIMARY KEY (id), CONSTRAINT weekdays CHECK (date_part('dow', at, 'Asia/Tokyo') <= 5))`))
			cl.batch(t, sqlStep(`INSERT INTO readings (id, at, ms) VALUES
				(1, TIMESTAMP '2026-08-13T20:00:00Z', 1.0),
				(2, TIMESTAMP '2026-08-13T22:00:00Z', 3.0),
				(3, TIMESTAMP '2026-08-14T01:00:00Z', 5.0),
				(4, TIMESTAMP '2026-08-16T16:00:00Z', 7.0)`))
			// 2026-08-15T00:00:00Z is a Saturday in Tokyo.
			cl.fails(t, wantCheckViolation("public.readings", "weekdays"), sqlStep("INSERT INTO readings (id, at, ms) VALUES (5, TIMESTAMP '2026-08-15T00:00:00Z', 9.0)"))
			ts := func(s string) *osmiav1.Value { return instant(t, s) }
			cl.checkBoth(t, "SELECT id, day, slot FROM readings WHERE date_part('hour', at, 'UTC') >= 16", nil,
				cols("id", "INT64", "day", "TIMESTAMP", "slot", "TIMESTAMP"), []*osmiav1.Row{
					values(int64Value(1), ts("2026-08-13T15:00:00Z"), ts("2026-08-13T18:00:00Z")),
					values(int64Value(2), ts("2026-08-13T15:00:00Z"), ts("2026-08-13T18:00:00Z")),
					values(int64Value(4), ts("2026-08-16T15:00:00Z"), ts("2026-08-16T12:00:00Z")),
				}, false)
			cl.checkBoth(t, `SELECT date_trunc('day', at, 'Asia/Tokyo') AS d, count(*) AS n, percentile(ms, 0.5) AS m
				FROM readings GROUP BY date_trunc('day', at, 'Asia/Tokyo') HAVING percentile(ms, 1) > 4 ORDER BY d`, nil,
				cols("d", "TIMESTAMP", "n", "INT64", "m", "Nullable(FLOAT64)"), []*osmiav1.Row{
					values(ts("2026-08-13T15:00:00Z"), int64Value(3), float64Value(3)),
					values(ts("2026-08-16T15:00:00Z"), int64Value(1), float64Value(7)),
				}, true)
		},
	})
}

// percentileCont is percentile_cont of the SQL standard over the values vs,
// in their order: the value at the position p*(n-1), by the linear
// interpolation between the values next to it.
func percentileCont(vs []float64, p float64) float64 {
	vs = slices.Sorted(slices.Values(vs))
	rn := p * float64(len(vs)-1)
	lo, hi := math.Floor(rn), math.Ceil(rn)
	a, b := vs[int(lo)], vs[int(hi)]
	if a == b {
		return a
	}
	f := rn - lo
	return (1-f)*a + f*b
}

// percentile returns the quantile p of the values that are not NULL, of
// INT64, UINT64, DECIMAL, or FLOAT64, as a FLOAT64: percentile_cont of the
// SQL standard, which interpolates linearly between the values next to the
// position p*(n-1). A group without such a value has NULL. The result does
// not depend on the order of the rows, and does not overflow at the ends
// of FLOAT64.
func TestPercentileInterpolatesBetweenTheValues(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(`CREATE TABLE metrics (id INT64, g STRING, i Nullable(INT64), u Nullable(UINT64),
				d Nullable(DECIMAL(10, 2)), f Nullable(FLOAT64), PRIMARY KEY (id))`))
			cl.batch(t, sqlStep(`INSERT INTO metrics (id, g, i, u, d, f) VALUES
				(1, 'a', 40, 4, 4.25, 0.25),
				(2, 'a', 10, $p1, 1.50, -1.5),
				(3, 'a', 30, 3, NULL, 2.0),
				(4, 'a', NULL, 1, 2.75, 1e300),
				(5, 'a', 50, 2, 3.00, -1e300),
				(6, 'a', 20, NULL, 0.10, NULL),
				(7, 'b', NULL, NULL, NULL, NULL),
				(8, 'c', -9223372036854775808, 0, -99999999.99, $p2),
				(9, 'c', 9223372036854775807, 1, 99999999.99, $p3)`,
				uint64Value(math.MaxUint64), float64Value(-math.MaxFloat64), float64Value(math.MaxFloat64)))
			for _, col := range []struct {
				name string
				a, c []float64
			}{
				{"i", []float64{40, 10, 30, 50, 20}, []float64{math.MinInt64, math.MaxInt64}},
				{"u", []float64{4, math.MaxUint64, 3, 1, 2}, []float64{0, 1}},
				{"d", []float64{4.25, 1.5, 2.75, 3, 0.1}, []float64{-99999999.99, 99999999.99}},
				{"f", []float64{0.25, -1.5, 2, 1e300, -1e300}, []float64{-math.MaxFloat64, math.MaxFloat64}},
			} {
				for _, p := range []string{"0", "0.0", "0.25", "0.5", "0.95", "1", "1.0", "1e0"} {
					pf, err := strconv.ParseFloat(p, 64)
					if err != nil {
						t.Fatal(err)
					}
					want := []*osmiav1.Row{
						values(stringValue("a"), float64Value(percentileCont(col.a, pf))),
						values(stringValue("b"), nullValue()),
						values(stringValue("c"), float64Value(percentileCont(col.c, pf))),
					}
					sql := "SELECT g, percentile(" + col.name + ", " + p + ") AS v FROM metrics GROUP BY g"
					cl.checkBoth(t, sql, nil, cols("g", "STRING", "v", "Nullable(FLOAT64)"), want, false)
				}
				sql := "SELECT percentile(" + col.name + ", 0.5) AS v FROM metrics WHERE id > 100"
				cl.checkBoth(t, sql, nil, cols("v", "Nullable(FLOAT64)"), []*osmiav1.Row{values(nullValue())}, false)
			}
		},
	})
}

// The unit of date_trunc and date_part, and the quantile of percentile, are
// literals: another expression fails with TYPE_MISMATCH at the argument, and
// so does a time zone that is not a STRING, or a TIMESTAMP without a time
// zone. A unit or a time zone that the function does not have, also in a
// column, and a width of time_bucket that is not positive, fail with
// INVALID_VALUE.
// A quantile out of 0.0 to 1.0, and a result out of the range of
// TIMESTAMP, fail with VALUE_OUT_OF_RANGE. percentile in WHERE fails with
// INVALID_REQUEST.
func TestTheFunctionsOfTimeSeriesRejectBadArguments(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE samples (id INT64, at TIMESTAMP, unit STRING, ms FLOAT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO samples (id, at, unit, ms) VALUES (1, TIMESTAMP '2026-08-15T12:00:00Z', 'day', 1.0)"))
			mismatch := func(sql, token string) failure {
				return failure{code: connect.CodeInvalidArgument, reason: "TYPE_MISMATCH", metadata: map[string]string{"sqlOffset": strconv.Itoa(strings.Index(sql, token))}}
			}
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}
			outOfRange := failure{code: connect.CodeOutOfRange, reason: "VALUE_OUT_OF_RANGE"}
			for _, q := range []struct {
				sql    string
				params []*osmiav1.Value
				want   func(sql string) failure
			}{
				{"SELECT date_trunc(unit, at, 'UTC') FROM samples", nil, func(q string) failure { return mismatch(q, "unit,") }},
				{"SELECT date_trunc($p1, at, 'UTC') FROM samples", []*osmiav1.Value{stringValue("day")}, func(q string) failure { return mismatch(q, "$p1") }},
				{"SELECT date_trunc('da' || 'y', at, 'UTC') FROM samples", nil, func(q string) failure { return mismatch(q, "'da'") }},
				{"SELECT date_part(NULL, at, 'UTC') FROM samples", nil, func(q string) failure { return mismatch(q, "NULL") }},
				{"SELECT date_trunc('day', at) FROM samples", nil, func(q string) failure { return mismatch(q, "at)") }},
				{"SELECT date_part('day', at, ms) FROM samples", nil, func(q string) failure { return mismatch(q, "ms)") }},
				{"SELECT percentile(ms, ms) FROM samples", nil, func(q string) failure { return mismatch(q, "ms)") }},
				{"SELECT percentile(ms, $p1) FROM samples", []*osmiav1.Value{float64Value(0.5)}, func(q string) failure { return mismatch(q, "$p1") }},
				{"SELECT percentile(ms, '0.5') FROM samples", nil, func(q string) failure { return mismatch(q, "'0.5'") }},
				{"SELECT date_trunc('days', at, 'UTC') FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT date_trunc('dow', at, 'UTC') FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT date_part('week', at, 'UTC') FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT date_part('day', at, unit) FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT date_trunc('day', at, 'Mars/Olympus') FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT date_part('day', at, 'asia/tokyo') FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT time_bucket(INTERVAL '0 seconds', at) FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT time_bucket(INTERVAL '0 seconds' - INTERVAL '1 hour', at) FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT percentile(ms, 1.5) FROM samples", nil, func(string) failure { return outOfRange }},
				{"SELECT percentile(ms, -0.1) FROM samples", nil, func(string) failure { return outOfRange }},
				{"SELECT percentile(ms, 1.0000001) FROM samples", nil, func(string) failure { return outOfRange }},
				// In New York, 0001-01-01T00:00:00Z reads a time of the year 0.
				{"SELECT date_trunc('year', TIMESTAMP '0001-01-01T00:00:00Z', 'America/New_York') FROM samples", nil, func(string) failure { return outOfRange }},
				{"SELECT time_bucket(INTERVAL '3 seconds', TIMESTAMP '0001-01-01T00:00:00Z', TIMESTAMP '1970-01-01T00:00:00.000001Z') FROM samples", nil, func(string) failure { return outOfRange }},
				{"SELECT id FROM samples WHERE percentile(ms, 0.5) > 0", nil, func(string) failure {
					return failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
				}},
			} {
				want := q.want(q.sql)
				cl.fails(t, want, sqlStep(q.sql, q.params...))
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: q.sql, Params: paramsOf(q.params...)})
				checkFailure(t, "Query of "+q.sql, got, want)
			}
		},
	})
}

// percentile keeps each value that it takes until the group ends, and the
// working memory of the statement counts them. A percentile over too many
// values fails with SIZE_LIMIT_EXCEEDED and limit=statement_memory, in a
// batch and in a Query. The same statement over fewer values runs.
func TestAPercentileOverTheWorkingMemoryLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			// Four rows of 2,200,000 values: 8,800,000 values in all, which
			// take more than 64 MiB at 8 bytes or more each, and two rows,
			// which take less.
			const perRow = 2_200_000
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE series (id INT64, xs Array(INT64), PRIMARY KEY (id))"))
			for k := range int64(4) {
				xs := make([]*osmiav1.Value, perRow)
				for i := range xs {
					xs[i] = int64Value(k*perRow + int64(i))
				}
				cl.batch(t, sqlStep("INSERT INTO series (id, xs) VALUES ($p1, $p2)", int64Value(k+1), arrayValue(xs...)))
			}
			const median = "SELECT percentile(x, 0.5) AS v FROM series AS s, unnest(s.xs) AS x"
			want := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "statement_memory"}}
			cl.fails(t, want, sqlStep(median))
			got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: median})
			checkFailure(t, "Query of "+median, got, want)
			// The values 0 to 2*perRow-1 have the median perRow-0.5.
			cl.checkBoth(t, median+" WHERE s.id <= 2", nil, cols("v", "Nullable(FLOAT64)"), []*osmiav1.Row{values(float64Value(perRow - 0.5))}, false)
		},
	})
}
