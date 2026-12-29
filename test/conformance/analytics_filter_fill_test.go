package conformance

import (
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The table of the tests of FILTER and FILL. at has a nominal type over
// TIMESTAMP, and raw is the same instant as TIMESTAMP, or NULL. The rows 5
// and 6 are at 01:30 in New York, before and after its clock goes back on
// 2026-11-01. The row 4 is at 01:30 in New York on 2026-03-08, the day of 23
// hours.
const (
	createObs = `CREATE TABLE obs (id INT64, at obs_at, raw Nullable(TIMESTAMP), status STRING,
		amount Nullable(INT64), x Nullable(INT64), region STRING, d DATE, PRIMARY KEY (id))`
	insertObs = `INSERT INTO obs (id, at, raw, status, amount, x, region, d) VALUES
		(1, '2026-03-01T10:00:00Z', '2026-03-01T10:00:00Z', 'OK', 10, 0, 'east', '2026-03-01'),
		(2, '2026-03-01T20:00:00Z', '2026-03-01T20:00:00Z', 'ERROR', 5, 4, 'west', '2026-03-01'),
		(3, '2026-03-03T01:00:00Z', '2026-03-03T01:00:00Z', 'ERROR', NULL, 5, 'east', '2026-03-03'),
		(4, '2026-03-08T06:30:00Z', '2026-03-08T06:30:00Z', 'OK', 7, NULL, 'east', '2026-03-08'),
		(5, '2026-11-01T05:30:00Z', '2026-11-01T05:30:00Z', 'OK', 1, 2, 'east', '2026-11-01'),
		(6, '2026-11-01T06:30:00Z', '2026-11-01T06:30:00Z', 'OK', 2, 2, 'east', '2026-11-01'),
		(7, '2026-03-20T00:00:00Z', NULL, 'OK', 3, NULL, 'west', '2026-03-20')`
)

// obsTable creates the type obs_at and the table obs with its rows.
func obsTable(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep("CREATE TYPE obs_at AS TIMESTAMP"), sqlStep(createObs))
	cl.batch(t, sqlStep(insertObs))
}

// FILTER (WHERE ...) after a call of an aggregate function gives the call
// only the rows for which its condition is TRUE: count(*), DISTINCT, sum,
// min, max, and percentile alike. It does not evaluate the argument of the
// other rows, so a division by 0 there does not fail. A call whose FILTER
// keeps no row has its value of no rows: 0 for count, and NULL for the
// others. A parameter in the condition is BOOL, and NULL keeps no row. A
// condition that is not BOOL fails with TYPE_MISMATCH, and an aggregate
// function in it, and FILTER after a call of another function, with
// INVALID_REQUEST.
func TestAnalyticsFilterGivesTheAggregateTheRowsOfItsCondition(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, str, null := int64Value, stringValue, nullValue()
			for _, q := range []queryCase{
				{
					sql: "SELECT count(*) AS n, count(*) FILTER (WHERE status = 'ERROR') AS errors, count(DISTINCT region) FILTER (WHERE x > 0) AS r, " +
						"sum(amount) FILTER (WHERE status = 'OK') AS s, sum(100 / x) FILTER (WHERE x > 0) AS q, min(amount) FILTER (WHERE x > 3) AS mn, " +
						"max(amount) FILTER (WHERE x IS NULL) AS mx, percentile(x, 0.5) FILTER (WHERE x > 0) AS p FROM obs",
					columns: cols("n", "INT64", "errors", "INT64", "r", "INT64", "s", "Nullable(INT64)", "q", "Nullable(INT64)",
						"mn", "Nullable(INT64)", "mx", "Nullable(INT64)", "p", "Nullable(FLOAT64)"),
					want: []*osmiav1.Row{values(i(7), i(2), i(2), i(23), i(145), i(5), i(7), float64Value(3))},
				},
				{
					sql:     "SELECT count(*) FILTER (WHERE FALSE) AS c, count(DISTINCT x) FILTER (WHERE x > 100) AS d, sum(amount) FILTER (WHERE x > 100) AS s, max(status) FILTER (WHERE NULL) AS m FROM obs",
					columns: cols("c", "INT64", "d", "INT64", "s", "Nullable(INT64)", "m", "Nullable(STRING)"),
					want:    []*osmiav1.Row{values(i(0), i(0), null, null)},
				},
				{
					sql:     "SELECT region, count(*) FILTER (WHERE status = 'ERROR') AS e, sum(amount) FILTER (WHERE status = 'ERROR') AS s FROM obs GROUP BY region ORDER BY region",
					columns: cols("region", "STRING", "e", "INT64", "s", "Nullable(INT64)"),
					want:    []*osmiav1.Row{values(str("east"), i(1), null), values(str("west"), i(1), i(5))},
					ordered: true,
				},
				{
					sql:     "SELECT avg(100 / x) FILTER (WHERE x > 0) AS a FROM obs",
					columns: cols("a", "Nullable(DECIMAL(38, 9))"),
					want:    []*osmiav1.Row{values(decimalValue("36.250000000"))},
				},
				{
					sql:     "SELECT count(*) FILTER (WHERE $p1) AS c FROM obs",
					params:  []*osmiav1.Value{boolValue(true)},
					columns: cols("c", "INT64"),
					want:    []*osmiav1.Row{values(i(7))},
				},
				{
					sql:     "SELECT count(*) FILTER (WHERE $p1) AS c FROM obs",
					params:  []*osmiav1.Value{null},
					columns: cols("c", "INT64"),
					want:    []*osmiav1.Row{values(i(0))},
				},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
			failsWithReason(t, cl, "DIVISION_BY_ZERO", "SELECT sum(100 / x) AS q FROM obs")
			failsWithReason(t, cl, "DIVISION_BY_ZERO", "SELECT avg(100 / x) AS a FROM obs")
			failsWithReason(t, cl, "TYPE_MISMATCH", "SELECT count(*) FILTER (WHERE x) AS c FROM obs")
			for _, sql := range []string{
				"SELECT count(*) FILTER (WHERE count(*) > 0) AS c FROM obs",
				"SELECT lower(status) FILTER (WHERE x > 0) AS l FROM obs",
				"SELECT coalesce(x, 0) FILTER (WHERE x > 0) AS l FROM obs",
			} {
				failsWithReason(t, cl, "INVALID_REQUEST", sql)
			}
		},
	}, obsTable)
}

// GROUP BY ... FILL gives a row for each bucket of date_trunc from the
// bucket of FROM up to TO, in the time zone of TIME ZONE, also for a bucket
// without rows: the items read the aggregates over no row, 0 for count and
// NULL for the others. GROUP BY reads the name of an item of the SELECT, and
// a key of a nominal type over TIMESTAMP takes FILL, whose parameters take
// that type. A FROM after the start of its bucket starts at the start of its
// bucket, and TO equal to FROM at the start of a bucket gives no bucket.
// HAVING, ORDER BY, and LIMIT take the rows of the buckets. The groups that
// are not buckets of FILL, as those of NULL and of the rows outside the
// range when WHERE keeps them, stay.
func TestAnalyticsFillGivesARowForEachBucketOfDateTrunc(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, ts, null := int64Value, func(s string) *osmiav1.Value { return instant(t, s) }, nullValue()
			utc := stringValue("UTC")
			const daily = "SELECT date_trunc('day', at, $p1) AS day, count(*) AS events, count(*) FILTER (WHERE status = 'ERROR') AS errors, " +
				"coalesce(sum(amount), 0) AS revenue FROM obs WHERE at >= $p2 AND at < $p3 GROUP BY day FILL FROM $p2 TO $p3 STEP "
			dayCols := cols("day", "Nullable(public.obs_at)", "events", "INT64", "errors", "INT64", "revenue", "INT64")
			for _, q := range []queryCase{
				{
					sql:     daily + "'1 day' TIME ZONE $p1 ORDER BY day ASC",
					params:  []*osmiav1.Value{utc, ts("2026-03-01T00:00:00Z"), ts("2026-03-05T00:00:00Z")},
					columns: dayCols,
					want: []*osmiav1.Row{
						values(ts("2026-03-01T00:00:00Z"), i(2), i(1), i(15)),
						values(ts("2026-03-02T00:00:00Z"), i(0), i(0), i(0)),
						values(ts("2026-03-03T00:00:00Z"), i(1), i(1), i(0)),
						values(ts("2026-03-04T00:00:00Z"), i(0), i(0), i(0)),
					},
					ordered: true,
				},
				{
					sql:     daily + "'1 days' TIME ZONE $p1 ORDER BY day ASC",
					params:  []*osmiav1.Value{utc, ts("2026-03-01T12:00:00Z"), ts("2026-03-03T00:00:00Z")},
					columns: dayCols,
					want: []*osmiav1.Row{
						values(ts("2026-03-01T00:00:00Z"), i(1), i(1), i(5)),
						values(ts("2026-03-02T00:00:00Z"), i(0), i(0), i(0)),
					},
					ordered: true,
				},
				{
					sql:     daily + "'1 day' TIME ZONE $p1",
					params:  []*osmiav1.Value{utc, ts("2026-03-02T00:00:00Z"), ts("2026-03-02T00:00:00Z")},
					columns: dayCols,
				},
				{
					sql:     daily + "'1 day' TIME ZONE $p1 HAVING count(*) = 0 ORDER BY day",
					params:  []*osmiav1.Value{utc, ts("2026-03-01T00:00:00Z"), ts("2026-03-05T00:00:00Z")},
					columns: dayCols,
					want:    []*osmiav1.Row{values(ts("2026-03-02T00:00:00Z"), i(0), i(0), i(0)), values(ts("2026-03-04T00:00:00Z"), i(0), i(0), i(0))},
					ordered: true,
				},
				{
					sql:     daily + "'1 day' TIME ZONE $p1 ORDER BY day DESC LIMIT 1",
					params:  []*osmiav1.Value{utc, ts("2026-03-01T00:00:00Z"), ts("2026-03-05T00:00:00Z")},
					columns: dayCols,
					want:    []*osmiav1.Row{values(ts("2026-03-04T00:00:00Z"), i(0), i(0), i(0))},
				},
				{
					// Without WHERE, the groups outside the range and the
					// group of NULL stay.
					sql: "SELECT date_trunc('day', raw, 'UTC') AS day, count(*) AS n FROM obs GROUP BY day " +
						"FILL FROM TIMESTAMP '2026-03-02T00:00:00Z' TO TIMESTAMP '2026-03-04T00:00:00Z' STEP '1 day' TIME ZONE 'UTC'",
					columns: cols("day", "Nullable(TIMESTAMP)", "n", "INT64"),
					want: []*osmiav1.Row{
						values(ts("2026-03-01T00:00:00Z"), i(2)),
						values(ts("2026-03-02T00:00:00Z"), i(0)),
						values(ts("2026-03-03T00:00:00Z"), i(1)),
						values(ts("2026-03-08T00:00:00Z"), i(1)),
						values(ts("2026-11-01T00:00:00Z"), i(2)),
						values(null, i(1)),
					},
				},
				{
					// New York has a day of 23 hours on 2026-03-08.
					sql: "SELECT date_trunc('day', raw, 'America/New_York') AS day, count(*) AS n FROM obs GROUP BY day " +
						"FILL FROM TIMESTAMP '2026-03-07T12:00:00Z' TO TIMESTAMP '2026-03-10T04:00:00Z' STEP '1 day' TIME ZONE 'America/New_York' " +
						"HAVING day >= TIMESTAMP '2026-03-07T00:00:00Z' AND day < TIMESTAMP '2026-04-01T00:00:00Z' ORDER BY day",
					columns: cols("day", "Nullable(TIMESTAMP)", "n", "INT64"),
					want: []*osmiav1.Row{
						values(ts("2026-03-07T05:00:00Z"), i(0)),
						values(ts("2026-03-08T05:00:00Z"), i(1)),
						values(ts("2026-03-09T04:00:00Z"), i(0)),
					},
					ordered: true,
				},
				{
					// New York has a day of 25 hours on 2026-11-01.
					sql: "SELECT date_trunc('day', raw, 'America/New_York') AS day, count(*) AS n FROM obs WHERE raw >= $p1 AND raw < $p2 GROUP BY day " +
						"FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'America/New_York' ORDER BY day",
					params:  []*osmiav1.Value{ts("2026-10-31T04:00:00Z"), ts("2026-11-03T05:00:00Z")},
					columns: cols("day", "Nullable(TIMESTAMP)", "n", "INT64"),
					want: []*osmiav1.Row{
						values(ts("2026-10-31T04:00:00Z"), i(0)),
						values(ts("2026-11-01T04:00:00Z"), i(2)),
						values(ts("2026-11-02T05:00:00Z"), i(0)),
					},
					ordered: true,
				},
				{
					// New York reads 01:00 to 02:00 twice on 2026-11-01: two
					// buckets of one hour.
					sql: "SELECT date_trunc('hour', raw, 'America/New_York') AS h, count(*) AS n FROM obs WHERE raw >= $p1 AND raw < $p2 GROUP BY h " +
						"FILL FROM $p1 TO $p2 STEP '1 hours' TIME ZONE 'America/New_York' ORDER BY h",
					params:  []*osmiav1.Value{ts("2026-11-01T04:00:00Z"), ts("2026-11-01T08:00:00Z")},
					columns: cols("h", "Nullable(TIMESTAMP)", "n", "INT64"),
					want: []*osmiav1.Row{
						values(ts("2026-11-01T04:00:00Z"), i(0)),
						values(ts("2026-11-01T05:00:00Z"), i(1)),
						values(ts("2026-11-01T06:00:00Z"), i(1)),
						values(ts("2026-11-01T07:00:00Z"), i(0)),
					},
					ordered: true,
				},
			} {
				cl.checkBoth(t, q.sql, q.params, q.columns, q.want, q.ordered)
			}
		},
	}, obsTable)
}

// FILL of a key of time_bucket gives a bucket of the width of STEP from the
// bucket of FROM, counted from the origin of the call, up to TO.
func TestAnalyticsFillGivesARowForEachBucketOfTimeBucket(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			i, ts := int64Value, func(s string) *osmiav1.Value { return instant(t, s) }
			want := []*osmiav1.Row{
				values(ts("2026-02-28T21:00:00Z"), i(0)),
				values(ts("2026-03-01T03:00:00Z"), i(0)),
				values(ts("2026-03-01T09:00:00Z"), i(1)),
				values(ts("2026-03-01T15:00:00Z"), i(1)),
				values(ts("2026-03-01T21:00:00Z"), i(0)),
			}
			for _, tc := range []struct{ width, step string }{
				{"INTERVAL '6 hours'", "'6 hours'"},
				{"'6 hours'", "'6 hours'"},
				{"6h", "6h"},
			} {
				cl.checkBoth(t, "SELECT time_bucket("+tc.width+", raw, TIMESTAMP '2026-03-01T03:00:00Z') AS b, count(*) AS n FROM obs WHERE raw >= $p1 AND raw < $p2 GROUP BY b "+
					"FILL FROM $p1 TO $p2 STEP "+tc.step+" ORDER BY b", []*osmiav1.Value{ts("2026-03-01T00:00:00Z"), ts("2026-03-02T00:00:00Z")},
					cols("b", "Nullable(TIMESTAMP)", "n", "INT64"), want, true)
			}
		},
	}, obsTable)
}

// The rules of FILL: STEP that is not a string literal fails with
// TYPE_MISMATCH. FILL after a GROUP BY of two keys, of a key that is not
// TIMESTAMP, or of a key that is no call of date_trunc or time_bucket, a
// STEP of another unit or width than the key, TIME ZONE missing for
// date_trunc, another than the time zone of date_trunc, or present for
// time_bucket fail with INVALID_REQUEST. A STEP that is not one unit or a
// positive INTERVAL, a NULL bound or time zone, a name that is no time
// zone, and TO before FROM fail with INVALID_VALUE.
func TestAnalyticsFillFailsForEachBrokenRule(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			ts := func(s string) *osmiav1.Value { return instant(t, s) }
			a, b := ts("2026-03-01T00:00:00Z"), ts("2026-03-05T00:00:00Z")
			const key = "SELECT date_trunc('day', raw, 'UTC') AS day, count(*) AS n FROM obs GROUP BY day "
			for _, f := range []struct {
				reason string
				sql    string
				params []*osmiav1.Value
			}{
				{"TYPE_MISMATCH", key + "FILL FROM $p1 TO $p2 STEP $p3 TIME ZONE 'UTC'", []*osmiav1.Value{a, b, stringValue("1 day")}},
				{"TYPE_MISMATCH", key + "FILL FROM $p1 TO $p2 STEP INTERVAL '1 day' TIME ZONE 'UTC'", []*osmiav1.Value{a, b}},
				{"TYPE_MISMATCH", key + "FILL FROM $p1 TO $p2 STEP 1d TIME ZONE 'UTC'", []*osmiav1.Value{a, b}},
				{"INVALID_REQUEST", "SELECT region, date_trunc('day', raw, 'UTC') AS day, count(*) AS n FROM obs GROUP BY region, day FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC'", []*osmiav1.Value{a, b}},
				{"INVALID_REQUEST", "SELECT d, count(*) AS n FROM obs GROUP BY d FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC'", []*osmiav1.Value{a, b}},
				{"INVALID_REQUEST", "SELECT raw, count(*) AS n FROM obs GROUP BY raw FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC'", []*osmiav1.Value{a, b}},
				{"INVALID_REQUEST", key + "FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC'", []*osmiav1.Value{a, b}},
				{"INVALID_REQUEST", key + "FILL FROM $p1 TO $p2 STEP '1 day'", []*osmiav1.Value{a, b}},
				{"INVALID_REQUEST", key + "FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'Asia/Tokyo'", []*osmiav1.Value{a, b}},
				{"INVALID_REQUEST", "SELECT time_bucket(INTERVAL '1 hour', raw) AS b, count(*) AS n FROM obs GROUP BY b FILL FROM $p1 TO $p2 STEP '2 hours'", []*osmiav1.Value{a, b}},
				{"INVALID_REQUEST", "SELECT time_bucket(INTERVAL '1 hour', raw) AS b, count(*) AS n FROM obs GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hour' TIME ZONE 'UTC'", []*osmiav1.Value{a, b}},
				{"INVALID_VALUE", key + "FILL FROM $p1 TO $p2 STEP '1 dya' TIME ZONE 'UTC'", []*osmiav1.Value{a, b}},
				{"INVALID_VALUE", "SELECT time_bucket(INTERVAL '1 hour', raw) AS b, count(*) AS n FROM obs GROUP BY b FILL FROM $p1 TO $p2 STEP '0 hours'", []*osmiav1.Value{a, b}},
				{"INVALID_VALUE", "SELECT time_bucket(1h, raw) AS b, count(*) AS n FROM obs GROUP BY b FILL FROM $p1 TO $p2 STEP -1h", []*osmiav1.Value{a, b}},
				{"INVALID_VALUE", key + "FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC'", []*osmiav1.Value{nullValue(), b}},
				{"INVALID_VALUE", key + "FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE 'UTC'", []*osmiav1.Value{b, a}},
				{"INVALID_VALUE", "SELECT date_trunc('day', raw, $p3) AS day, count(*) AS n FROM obs GROUP BY day FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE $p3", []*osmiav1.Value{a, b, stringValue("Mars/Olympus")}},
				{"INVALID_VALUE", "SELECT date_trunc('day', raw, $p3) AS day, count(*) AS n FROM obs WHERE raw IS NULL GROUP BY day FILL FROM $p1 TO $p2 STEP '1 day' TIME ZONE $p3", []*osmiav1.Value{a, b, nullValue()}},
			} {
				failsWithReason(t, cl, f.reason, f.sql, f.params...)
			}
		},
	}, obsTable)
}

// GROUP BY ... FILL makes at most 100,000 buckets in a statement: one more
// fails with SIZE_LIMIT_EXCEEDED and the limit fill_buckets. The buckets of
// the FILLs of the parts of a UNION ALL add up.
func TestAnalyticsFillLimitsItsBuckets(t *testing.T) {
	parallel(t)
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			ts := func(s string) *osmiav1.Value { return instant(t, s) }
			const sql = "SELECT date_trunc('second', raw, 'UTC') AS s, count(*) AS n FROM obs WHERE raw >= $p1 AND raw < $p2 GROUP BY s " +
				"FILL FROM $p1 TO $p2 STEP '1 second' TIME ZONE 'UTC' HAVING count(*) > 0 ORDER BY s"
			// 2026-03-01T00:00:00Z and 100,000 seconds after it.
			start, end := ts("2026-03-01T00:00:00Z"), ts("2026-03-02T03:46:40Z")
			cl.checkBoth(t, sql, []*osmiav1.Value{start, end}, cols("s", "Nullable(TIMESTAMP)", "n", "INT64"),
				[]*osmiav1.Row{values(ts("2026-03-01T10:00:00Z"), int64Value(1)), values(ts("2026-03-01T20:00:00Z"), int64Value(1))}, true)
			got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(sql, start, ts("2026-03-02T03:46:41Z"))}})
			if got.reason != "SIZE_LIMIT_EXCEEDED" || got.metadata["limit"] != "fill_buckets" {
				t.Errorf("ExecuteTx of %d buckets = %v, want SIZE_LIMIT_EXCEEDED with the limit fill_buckets", 100_001, got)
			}
			part := func(to string) string {
				return "SELECT date_trunc('second', raw, 'UTC') AS s, count(*) AS n FROM obs WHERE raw >= $p1 AND raw < " + to + " GROUP BY s " +
					"FILL FROM $p1 TO " + to + " STEP '1 second' TIME ZONE 'UTC' HAVING count(*) > 0"
			}
			union := part("$p2") + " UNION ALL " + part("$p3")
			// 50,000 and 50,001 seconds after 2026-03-01T00:00:00Z.
			half, more := ts("2026-03-01T13:53:20Z"), ts("2026-03-01T13:53:21Z")
			at10 := values(ts("2026-03-01T10:00:00Z"), int64Value(1))
			cl.checkBoth(t, union, []*osmiav1.Value{start, half, half}, cols("s", "Nullable(TIMESTAMP)", "n", "INT64"), []*osmiav1.Row{at10, at10}, false)
			got = cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(union, start, half, more)}})
			if got.reason != "SIZE_LIMIT_EXCEEDED" || got.metadata["limit"] != "fill_buckets" {
				t.Errorf("ExecuteTx of a UNION ALL of %d and %d buckets = %v, want SIZE_LIMIT_EXCEEDED with the limit fill_buckets", 50_000, 50_001, got)
			}
		},
	}, obsTable)
}
