package exec

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr/dberrtest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// eventsGroupOf returns the Group of the plan of sql, a SELECT of the table
// t (id INT64, at Nullable(TIMESTAMP), v Nullable(INT64)), with the rows
// rows as its input, and the probe of the input.
func eventsGroupOf(t *testing.T, sql string, rows ...[]types.Value) (*plan.Group, *probe) {
	t.Helper()
	tbl := catalog.NewTable(7)
	at, _ := types.NullableOf(types.Of(types.Timestamp))
	v, _ := types.NullableOf(types.Of(types.Int64))
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "at", Type: at}, {Name: "v", Type: v}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %s: %v", sql, err)
	}
	n := plan.Build(s.Statement).(*plan.Select).Root
	for {
		if g, ok := n.(*plan.Group); ok {
			in := &probe{rows: func([]types.Value) [][]types.Value { return rows }, width: 3, size: 10}
			g.Input = in
			return g, in
		}
		n = n.Inputs()[0]
	}
}

// ts returns the TIMESTAMP of the RFC 3339 text s.
func ts(t *testing.T, s string) timeval.Timestamp {
	t.Helper()
	v, err := timeval.ParseTimestamp(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// event returns a row of the table of eventsGroupOf: at is NULL when it is
// "", and v is NULL when it is nil.
func event(t *testing.T, id int64, at string, v *int64) []types.Value {
	t.Helper()
	out := []types.Value{types.Int64Value(id), types.Null(), types.Null()}
	if at != "" {
		out[1] = types.TimestampValue(ts(t, at))
	}
	if v != nil {
		out[2] = types.Int64Value(*v)
	}
	return out
}

// runFill runs the Group n with the parameters params, and returns its rows,
// each as its values joined by ",": a TIMESTAMP as its text.
func runFill(t *testing.T, n *plan.Group, params ...types.Value) ([]string, error) {
	t.Helper()
	r := newRunOf(t)
	var got []string
	err := r.rows(n, &bind.Env{Work: r.acct, Queries: testQueriesOf(r), Params: params}, nil, func(row []types.Value, _ int) (bool, error) {
		parts := make([]string, len(row))
		for i, v := range row {
			switch {
			case !v.IsNull() && v.Kind() == types.Timestamp:
				parts[i] = strings.Replace(v.AsTimestamp().Format(), ".000000Z", "Z", 1)
			case !v.IsNull() && v.Kind() == types.Decimal:
				parts[i] = v.AsDecimal().Format(2)
			default:
				parts[i] = text([]types.Value{v})
			}
		}
		got = append(got, strings.Join(parts, ","))
		return true, nil
	})
	return got, err
}

// FILTER drops the rows for which its condition is not TRUE before the
// argument of its aggregate: a division by 0 in the argument of a row that
// FILTER drops does not fail. An aggregate whose FILTER drops every row has
// the value of no rows.
func TestFilterDropsTheRowsBeforeTheArgument(t *testing.T) {
	rows := [][]types.Value{event(t, 1, "", ptr(0)), event(t, 2, "", ptr(4)), event(t, 3, "", nil), event(t, 4, "", ptr(5))}
	n, _ := eventsGroupOf(t, "SELECT avg(100 / v) FILTER (WHERE v > 0) AS a, count(*) FILTER (WHERE v > 0) AS c, "+
		"count(*) FILTER (WHERE v IS NULL OR v = 0) AS z, sum(v) FILTER (WHERE id > 9) AS s, count(DISTINCT v) FILTER (WHERE FALSE) AS d FROM t", rows...)
	got, err := runFill(t, n)
	if want := []string{"22.50,2,2,NULL,0"}; err != nil || !slices.Equal(got, want) {
		t.Errorf("the Group with FILTER = %v with %q, want %q", err, got, want)
	}
	n, _ = eventsGroupOf(t, "SELECT avg(100 / v) AS a FROM t", rows...)
	if _, err := runFill(t, n); reasonOf(err) != reasons.DivisionByZero {
		t.Errorf("the Group without FILTER = %v, want DIVISION_BY_ZERO", err)
	}
}

// FILL gives a row for each bucket from the bucket of FROM up to TO, in
// order: the row of the group of the bucket, or the values of the
// aggregates over no row. The groups outside the buckets, and the group of
// NULL, come after them. TO equal to FROM gives the bucket of FROM only
// when FROM is after its start.
func TestFillGivesARowForEachBucket(t *testing.T) {
	rows := [][]types.Value{
		event(t, 1, "2026-03-03T10:00:00Z", ptr(1)),
		event(t, 2, "2026-03-10T00:00:00Z", ptr(2)),
		event(t, 3, "", ptr(3)),
		event(t, 4, "2026-03-01T23:59:59Z", ptr(4)),
		event(t, 5, "2026-03-03T23:00:00Z", nil),
	}
	n, in := eventsGroupOf(t, "SELECT date_trunc('day', at, 'UTC') AS d, count(*) AS c, sum(v) AS s FROM t GROUP BY d "+
		"FILL FROM TIMESTAMP '2026-03-01T12:00:00Z' TO TIMESTAMP '2026-03-05T00:00:00Z' STEP '1 day' TIME ZONE 'UTC'", rows...)
	got, err := runFill(t, n)
	want := []string{
		"2026-03-01T00:00:00Z,1,4",
		"2026-03-02T00:00:00Z,0,NULL",
		"2026-03-03T00:00:00Z,2,1",
		"2026-03-04T00:00:00Z,0,NULL",
		"2026-03-10T00:00:00Z,1,2",
		"NULL,1,3",
	}
	if err != nil || !slices.Equal(got, want) || in.passed != len(rows) {
		t.Errorf("the Group with FILL = %v with %q after %d rows, want %q after %d", err, got, in.passed, want, len(rows))
	}
	n, _ = eventsGroupOf(t, "SELECT time_bucket(INTERVAL '90 minutes', at, TIMESTAMP '2026-03-01T00:30:00Z') AS b, count(*) AS c FROM t GROUP BY b "+
		"FILL FROM TIMESTAMP '2026-03-03T08:00:00Z' TO TIMESTAMP '2026-03-03T12:00:00Z' STEP '90 minutes'", rows...)
	got, err = runFill(t, n)
	want = []string{
		"2026-03-03T08:00:00Z,0",
		"2026-03-03T09:30:00Z,1",
		"2026-03-03T11:00:00Z,0",
		"2026-03-09T23:00:00Z,1",
		"NULL,1",
		"2026-03-01T23:00:00Z,1",
		"2026-03-03T23:00:00Z,1",
	}
	if err != nil || !slices.Equal(got, want) {
		t.Errorf("the Group with FILL of time_bucket = %v with %q, want %q", err, got, want)
	}
	for _, tt := range []struct {
		from string
		want []string
	}{
		{"2026-03-01T00:00:00Z", nil},
		{"2026-03-01T12:00:00Z", []string{"2026-03-01T00:00:00Z,0"}},
	} {
		n, _ = eventsGroupOf(t, "SELECT date_trunc('day', at, 'UTC') AS d, count(*) AS c FROM t GROUP BY d "+
			"FILL FROM TIMESTAMP '"+tt.from+"' TO TIMESTAMP '"+tt.from+"' STEP '1 day' TIME ZONE 'UTC'")
		if got, err = runFill(t, n); err != nil || !slices.Equal(got, tt.want) {
			t.Errorf("the Group with FILL from %s to %s = %v with %q, want %q", tt.from, tt.from, err, got, tt.want)
		}
	}
}

// A bucket of FILL starts where date_trunc starts one: in the middle of an
// hour of the clock where the offset changes by less than an hour, and on
// the first day of the year 10000 on the clock of a zone ahead of UTC.
func TestFillStartsTheBucketsOfDateTrunc(t *testing.T) {
	for _, tt := range []struct {
		unit, zone, from, to string
		want                 []string
	}{
		{"hour", "Pacific/Chatham", "2026-09-26T13:15:00Z", "2026-09-26T15:00:00Z", []string{"2026-09-26T13:15:00Z,0", "2026-09-26T14:00:00Z,1", "2026-09-26T14:15:00Z,0"}},
		{"day", "Asia/Tokyo", "9999-12-31T00:00:00Z", "9999-12-31T20:00:00Z", []string{"9999-12-30T15:00:00Z,0", "9999-12-31T15:00:00Z,1"}},
	} {
		n, _ := eventsGroupOf(t, "SELECT date_trunc('"+tt.unit+"', at, '"+tt.zone+"') AS b, count(*) AS c FROM t GROUP BY b "+
			"FILL FROM TIMESTAMP '"+tt.from+"' TO TIMESTAMP '"+tt.to+"' STEP '1 "+tt.unit+"' TIME ZONE '"+tt.zone+"'",
			event(t, 1, "2026-09-26T14:05:00Z", nil), event(t, 2, "9999-12-31T16:00:00Z", nil))
		got, err := runFill(t, n)
		if err != nil || !slices.Equal(got[:len(got)-1], tt.want) {
			t.Errorf("FILL of the unit %s in %s from %s to %s = %v with %q, want %q and the group outside", tt.unit, tt.zone, tt.from, tt.to, err, got, tt.want)
		}
	}
}

// FILL makes at most MaxFillBuckets buckets: one more fails with
// SIZE_LIMIT_EXCEEDED and the limit fill_buckets, before the Group reads a
// row of its input, and with no memory held.
func TestFillFailsOverTheLimitOfTheBuckets(t *testing.T) {
	const query = "SELECT date_trunc('second', at, 'UTC') AS s, count(*) AS c FROM t GROUP BY s FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO $p1 STEP '1 second' TIME ZONE 'UTC'"
	start := ts(t, "2026-01-01T00:00:00Z")
	end := func(seconds int64) types.Value {
		d, _ := timeval.IntervalFromMicros(seconds * 1_000_000)
		v, _ := start.Add(d)
		return types.TimestampValue(v)
	}
	n, _ := eventsGroupOf(t, query, event(t, 1, "2026-01-01T00:00:05Z", nil))
	got, err := runFill(t, n, end(MaxFillBuckets))
	if err != nil || len(got) != MaxFillBuckets || got[5] != "2026-01-01T00:00:05Z,1" || got[6] != "2026-01-01T00:00:06Z,0" {
		t.Errorf("FILL of %d buckets = %v with %d rows, want %d rows", MaxFillBuckets, err, len(got), MaxFillBuckets)
	}
	n, in := eventsGroupOf(t, query, event(t, 1, "2026-01-01T00:00:05Z", nil))
	r := newRunOf(t)
	err = r.rows(n, &bind.Env{Work: r.acct, Queries: testQueriesOf(r), Params: []types.Value{end(MaxFillBuckets + 1)}}, nil, func([]types.Value, int) (bool, error) { return true, nil })
	if reasonOf(err) != reasons.SizeLimitExceeded || dberrtest.Metadata(t, err)["limit"] != "fill_buckets" || in.starts != 0 || r.acct.Memory() != 0 {
		t.Errorf("FILL of %d buckets = %v after %d runs of the input with %d bytes held, want SIZE_LIMIT_EXCEEDED with the limit fill_buckets before the input", MaxFillBuckets+1, err, in.starts, r.acct.Memory())
	}
}

// The limit of the buckets of FILL is for the statement: the buckets of the
// FILLs of the parts of a UNION ALL add up. Two parts of 50,000 buckets
// make MaxFillBuckets, and one more bucket fails with SIZE_LIMIT_EXCEEDED
// and the limit fill_buckets.
func TestFillCountsTheBucketsOfTheStatement(t *testing.T) {
	_, tx := memTable(t, []catalog.Column{{Name: "at", Type: types.Of(types.Timestamp)}}, nil)
	part := func(to string) string {
		return "SELECT date_trunc('second', at, 'UTC') AS s, count(*) AS c FROM t WHERE FALSE GROUP BY s " +
			"FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO " + to + " STEP '1 second' TIME ZONE 'UTC' HAVING count(*) > 0"
	}
	p := planSQL(t, tx, part("$p1")+" UNION ALL "+part("$p2"), nil, false)
	start := ts(t, "2026-01-01T00:00:00Z")
	end := func(seconds int64) types.Value {
		d, _ := timeval.IntervalFromMicros(seconds * 1_000_000)
		v, _ := start.Add(d)
		return types.TimestampValue(v)
	}
	for _, tt := range []struct {
		first, second int64
		fails         bool
	}{
		{MaxFillBuckets / 2, MaxFillBuckets / 2, false},
		{MaxFillBuckets / 2, MaxFillBuckets/2 + 1, true},
		{MaxFillBuckets/2 + 400, MaxFillBuckets/2 + 400, true},
	} {
		_, err := Execute(tx, newMemAcct(t, nil), p, bind.Values(end(tt.first), end(tt.second)), &pageTestLeader{})
		if tt.fails && (reasonOf(err) != reasons.SizeLimitExceeded || dberrtest.Metadata(t, err)["limit"] != "fill_buckets") || !tt.fails && err != nil {
			t.Errorf("UNION ALL of FILLs of %d and %d buckets = %v, want SIZE_LIMIT_EXCEEDED with the limit fill_buckets: %v", tt.first, tt.second, err, tt.fails)
		}
	}
}

// The limit of the buckets of FILL is shared across separate subqueries in one
// statement: two NOT EXISTS subqueries whose buckets exceed MaxFillBuckets fail
// with SIZE_LIMIT_EXCEEDED and the limit fill_buckets.
func TestFillCountsTheBucketsAcrossSubqueries(t *testing.T) {
	_, tx := memTable(t, []catalog.Column{{Name: "at", Type: types.Of(types.Timestamp)}}, [][]types.Value{{types.Int64Value(1), types.TimestampValue(ts(t, "2026-01-01T00:00:00Z"))}})
	sub := func(to string) string {
		return "NOT EXISTS (SELECT date_trunc('second', at, 'UTC') AS s, count(*) AS c FROM t WHERE FALSE GROUP BY s " +
			"FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO " + to + " STEP '1 second' TIME ZONE 'UTC' HAVING count(*) > 0)"
	}
	p := planSQL(t, tx, "SELECT 1 WHERE "+sub("$p1")+" AND "+sub("$p2"), nil, false)
	start := ts(t, "2026-01-01T00:00:00Z")
	end := func(seconds int64) types.Value {
		d, _ := timeval.IntervalFromMicros(seconds * 1_000_000)
		v, _ := start.Add(d)
		return types.TimestampValue(v)
	}
	for _, tt := range []struct {
		first, second int64
		fails         bool
	}{
		{MaxFillBuckets / 2, MaxFillBuckets / 2, false},
		{MaxFillBuckets / 2, MaxFillBuckets/2 + 1, true},
	} {
		res, err := Execute(tx, newMemAcct(t, nil), p, bind.Values(end(tt.first), end(tt.second)), &pageTestLeader{})
		if tt.fails {
			if reasonOf(err) != reasons.SizeLimitExceeded || dberrtest.Metadata(t, err)["limit"] != "fill_buckets" {
				t.Errorf("NOT EXISTS FILLs of %d and %d buckets = %v, want SIZE_LIMIT_EXCEEDED with limit fill_buckets", tt.first, tt.second, err)
			}
			continue
		}
		if err != nil || len(res.Rows) != 1 {
			t.Errorf("NOT EXISTS FILLs of %d and %d buckets = (%d rows, %v), want (1 row, nil)", tt.first, tt.second, len(res.Rows), err)
		}
	}
}

// A NULL bound, time zone, or origin, a time zone that does not exist, and
// TO before FROM fail with INVALID_VALUE. A width of time_bucket other than
// STEP fails with INVALID_REQUEST. Each fails before the Group reads a row.
func TestFillFailsForBadValues(t *testing.T) {
	const day = "SELECT date_trunc('day', at, $p1) AS d, count(*) AS c FROM t GROUP BY d FILL FROM $p2 TO $p3 STEP '1 day' TIME ZONE $p1"
	const bucket = "SELECT time_bucket($p1, at, $p2) AS b, count(*) AS c FROM t GROUP BY b FILL FROM $p3 TO $p4 STEP '1 hour'"
	a, b := types.TimestampValue(ts(t, "2026-01-01T00:00:00Z")), types.TimestampValue(ts(t, "2026-01-02T00:00:00Z"))
	hour, _ := timeval.IntervalFromMicros(3_600_000_000)
	halfHour, _ := timeval.IntervalFromMicros(1_800_000_000)
	utc := types.StringValue("UTC")
	for _, tt := range []struct {
		sql    string
		params []types.Value
		want   reasons.Error
	}{
		{day, []types.Value{utc, a, b}, reasons.Error{}},
		{day, []types.Value{utc, types.Null(), b}, reasons.InvalidValue},
		{day, []types.Value{utc, a, types.Null()}, reasons.InvalidValue},
		{day, []types.Value{types.Null(), a, b}, reasons.InvalidValue},
		{day, []types.Value{types.StringValue("Mars/Olympus"), a, b}, reasons.InvalidValue},
		{day, []types.Value{utc, b, a}, reasons.InvalidValue},
		{bucket, []types.Value{types.IntervalValue(hour), a, a, b}, reasons.Error{}},
		{bucket, []types.Value{types.IntervalValue(hour), types.Null(), a, b}, reasons.InvalidValue},
		{bucket, []types.Value{types.IntervalValue(halfHour), a, a, b}, reasons.InvalidRequest},
		{bucket, []types.Value{types.Null(), a, a, b}, reasons.InvalidRequest},
	} {
		n, in := eventsGroupOf(t, tt.sql, event(t, 1, "2026-01-01T05:00:00Z", nil))
		_, err := runFill(t, n, tt.params...)
		if reasonOf(err) != tt.want || (err != nil && in.starts != 0) {
			t.Errorf("%s with %v = %v after %d runs of the input, want the reason %v", tt.sql, tt.params, err, in.starts, tt.want)
		}
	}
}
