package conformance

import (
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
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

// date_trunc returns the first instant of the calendar unit that has the
// instant, and date_part a field of the calendar, on the clock of the time
// zone of the type of the argument, or of the zone of the third argument.
// A week starts on Monday, and the day of the week is 1 for Monday to 7 for
// Sunday. Where the clock skips 00:00:00, the day starts at the first
// instant that it reads. Where it reads an hour twice, date_trunc to the
// hour stays on the side of the change that the instant is on. The result
// of date_trunc is a TIMESTAMP without a time zone.
func TestDateTruncAndDatePartReadTheClockOfTheZone(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			const at = "TIMESTAMP '2026-08-15T12:34:56.789Z'"
			trunc := func(unit, arg, want string) valueCase {
				return valueCase{"SELECT date_trunc('" + unit + "', " + arg + ") AS v", "TIMESTAMP", instant(t, want)}
			}
			part := func(unit, arg string, want int64) valueCase {
				return valueCase{"SELECT date_part('" + unit + "', " + arg + ") AS v", "INT64", int64Value(want)}
			}
			tokyo := "CAST(TIMESTAMP '2026-12-31T20:00:00Z' AS TIMESTAMP('Asia/Tokyo'))"
			newYork := func(s string) string { return "CAST(TIMESTAMP '" + s + "' AS TIMESTAMP('America/New_York'))" }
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
				part("dow", "TIMESTAMP '2026-08-16T12:00:00Z'", 7),
				part("dow", "TIMESTAMP '2026-08-17T12:00:00Z'", 1),
				// The zone of the type, and the zone of the argument tz.
				trunc("year", tokyo, "2026-12-31T15:00:00Z"),
				trunc("year", tokyo+", 'UTC'", "2026-01-01T00:00:00Z"),
				trunc("year", "TIMESTAMP '2026-12-31T20:00:00Z', 'Asia/Tokyo'", "2026-12-31T15:00:00Z"),
				part("year", tokyo, 2027),
				part("hour", tokyo, 5),
				part("year", tokyo+", 'UTC'", 2026),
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
			})
			cl.checkBoth(t, "SELECT date_trunc('day', NULL) AS v, date_part('day', NULL, 'UTC') AS w", nil,
				cols("v", "Nullable(TIMESTAMP)", "w", "Nullable(INT64)"), []*osmiav1.Row{values(nullValue(), nullValue())}, false)
		},
	})
}

// time_bucket returns the start of the bucket of the fixed width that has
// the instant: the last instant origin + k*width, for an integer k, that is
// not after it. The origin is 1970-01-01T00:00:00Z when the call has none.
func TestTimeBucketRoundsDownToTheStartOfItsBucket(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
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
				bucket("INTERVAL '1 hour', CAST(TIMESTAMP '2026-08-15T12:34:56Z' AS TIMESTAMP('Asia/Kathmandu'))", "2026-08-15T12:00:00Z"),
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
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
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
			cl.checkBoth(t, "SELECT id, day, slot FROM readings WHERE date_part('hour', at) >= 16", nil,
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
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(`CREATE TABLE metrics (id INT64, g STRING, i Nullable(INT64), u Nullable(UINT64),
				d Nullable(DECIMAL(10, 2)), f Nullable(FLOAT64), PRIMARY KEY (id))`))
			cl.batch(t, sqlStep(`INSERT INTO metrics (id, g, i, u, d, f) VALUES
				(1, 'a', 40, 4, 4.25, 0.25),
				(2, 'a', 10, ?, 1.50, -1.5),
				(3, 'a', 30, 3, NULL, 2.0),
				(4, 'a', NULL, 1, 2.75, 1e300),
				(5, 'a', 50, 2, 3.00, -1e300),
				(6, 'a', 20, NULL, 0.10, NULL),
				(7, 'b', NULL, NULL, NULL, NULL),
				(8, 'c', -9223372036854775808, 0, -99999999.99, ?),
				(9, 'c', 9223372036854775807, 1, 99999999.99, ?)`,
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

// The unit and the time zone of date_trunc and date_part, and the quantile
// of percentile, are literals: another expression fails with TYPE_MISMATCH
// at the argument. A unit or a time zone that the function does not have,
// and a width of time_bucket that is not positive, fail with INVALID_VALUE.
// A quantile out of 0.0 to 1.0, and a result out of the range of
// TIMESTAMP, fail with VALUE_OUT_OF_RANGE. percentile in WHERE fails with
// INVALID_REQUEST.
func TestTheFunctionsOfTimeSeriesRejectBadArguments(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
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
				{"SELECT date_trunc(unit, at) FROM samples", nil, func(q string) failure { return mismatch(q, "unit,") }},
				{"SELECT date_trunc(?, at) FROM samples", []*osmiav1.Value{stringValue("day")}, func(q string) failure { return mismatch(q, "?") }},
				{"SELECT date_trunc('da' || 'y', at) FROM samples", nil, func(q string) failure { return mismatch(q, "'da'") }},
				{"SELECT date_part('day', at, unit) FROM samples", nil, func(q string) failure { return mismatch(q, "unit)") }},
				{"SELECT date_part(NULL, at) FROM samples", nil, func(q string) failure { return mismatch(q, "NULL") }},
				{"SELECT percentile(ms, ms) FROM samples", nil, func(q string) failure { return mismatch(q, "ms)") }},
				{"SELECT percentile(ms, ?) FROM samples", []*osmiav1.Value{float64Value(0.5)}, func(q string) failure { return mismatch(q, "?") }},
				{"SELECT percentile(ms, '0.5') FROM samples", nil, func(q string) failure { return mismatch(q, "'0.5'") }},
				{"SELECT date_trunc('days', at) FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT date_trunc('dow', at) FROM samples", nil, func(string) failure { return invalid }},
				{"SELECT date_part('week', at) FROM samples", nil, func(string) failure { return invalid }},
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
				got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: q.sql, Params: q.params})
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
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		large:          true,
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
				cl.batch(t, sqlStep("INSERT INTO series (id, xs) VALUES (?, ?)", int64Value(k+1), arrayValue(xs...)))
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
