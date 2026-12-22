package sqlmodel

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/sketch"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The inputs of the tests of the oracles of the analytic queries: the
// windows of the times of the events of the load (anWindows), the time
// zones of its calendar functions (anZones), and the time zones of the
// load of the expressions (exZones).
var (
	anWindows = [][2]int64{
		{1324944000, 1325548800}, // 2011-12-27 to 2012-01-03
		{1772668800, 1773187200}, // 2026-03-05 to 2026-03-11
		{1774483200, 1775001600}, // 2026-03-26 to 2026-04-01
		{1775174400, 1775606400}, // 2026-04-03 to 2026-04-08
		{1793145600, 1793664000}, // 2026-10-29 to 2026-11-04
	}
	anZones = []string{"UTC", "America/New_York", "Europe/London", "Pacific/Chatham", "Pacific/Apia", "Australia/Lord_Howe", "Asia/Kathmandu"}
	exZones = []string{"UTC", "Asia/Tokyo", "America/New_York", "Asia/Kathmandu"}
)

// The oracles of the analytic queries follow the rules, and not the code
// of the server. The tests below compare them with the packages of the
// values of the server, which compute the same rules in another way, on
// generated inputs, so that a defect of either shows; and they show that
// each oracle tells a right result from a wrong one that a defect of the
// server would give.

// micros returns the microseconds of the instant of the text in RFC 3339.
func micros(t *testing.T, text string) int64 {
	t.Helper()
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatal(err)
	}
	return at.UnixMicro()
}

// texts returns the instants of ms, in microseconds, in RFC 3339 in UTC.
func texts(ms []int64) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = time.UnixMicro(m).UTC().Format(time.RFC3339Nano)
	}
	return out
}

// serverStarts returns the buckets of FILL of date_trunc of unit in the
// zone from from up to to, as the package timeval of the server gives
// them: from the start of the bucket of from, each next start.
func serverStarts(t *testing.T, unit, zone string, from, to int64) []int64 {
	t.Helper()
	u, err := timeval.ParseTruncUnit(unit)
	if err != nil {
		t.Fatal(err)
	}
	z, err := timeval.LoadZone(zone)
	if err != nil {
		t.Fatal(err)
	}
	f, _ := timeval.TimestampFromMicros(from)
	cur, err := timeval.DateTrunc(u, f, z)
	if err != nil {
		t.Fatal(err)
	}
	var out []int64
	for ok := true; ok && cur.Micros() < to; cur, ok = timeval.NextStart(u, cur, z) {
		out = append(out, cur.Micros())
	}
	return out
}

// truncStarts returns the buckets of the oracle of FILL of date_trunc.
func truncStarts(t *testing.T, unit, zone string, from, to int64, limit int) ([]int64, Failures) {
	t.Helper()
	loc, err := time.LoadLocation(zone)
	if err != nil {
		t.Fatal(err)
	}
	return fillPlan{unit: unit, loc: loc}.starts(from, to, limit)
}

func TestAnalyticsDateTruncFollowsTheClockOfTheZone(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for range 4000 {
		win := anWindows[rng.IntN(len(anWindows))]
		at := (win[0]+rng.Int64N(win[1]-win[0]))*1_000_000 + rng.Int64N(1_000_000)
		zone := anZones[rng.IntN(len(anZones))]
		unit := truncUnits[rng.IntN(len(truncUnits))]
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatal(err)
		}
		u, _ := timeval.ParseTruncUnit(unit)
		z, _ := timeval.LoadZone(zone)
		ts, _ := timeval.TimestampFromMicros(at)
		want, err := timeval.DateTrunc(u, ts, z)
		if err != nil {
			t.Fatal(err)
		}
		if got := truncInstant(unit, loc, at); got != want.Micros() {
			t.Fatalf("date_trunc(%q, %s, %q) is %s in the model, and %s in timeval", unit, texts([]int64{at})[0], zone, texts([]int64{got})[0], texts([]int64{want.Micros()})[0])
		}
	}
}

// At the ends of the range of TIMESTAMP, the start of a unit can be
// outside the range, which fails with VALUE_OUT_OF_RANGE.
func TestAnalyticsDateTruncFailsOutsideTheRangeOfTimestamp(t *testing.T) {
	for _, zone := range slices.Concat(anZones, exZones) {
		loc, err := time.LoadLocation(zone)
		if err != nil {
			t.Fatal(err)
		}
		z, _ := timeval.LoadZone(zone)
		for _, unit := range truncUnits {
			u, _ := timeval.ParseTruncUnit(unit)
			for _, at := range []int64{minTimestampMicros, minTimestampMicros + 3600e6, maxTimestampMicros, maxTimestampMicros - 3600e6} {
				ts, _ := timeval.TimestampFromMicros(at)
				want, werr := timeval.DateTrunc(u, ts, z)
				got := timestampOutcome(truncInstant(unit, loc, at), types.Of(types.Timestamp))
				if got.ok != (werr == nil) || got.ok && timestampMicros(got.v) != want.Micros() {
					t.Errorf("date_trunc(%q, %s, %q) gives %v (%s) in the model, and %s (%v) in timeval", unit, texts([]int64{at})[0], zone, got.v, got.fails, texts([]int64{want.Micros()})[0], werr)
				}
			}
		}
	}
}

func TestAnalyticsFillStartsAreTheStartsOfTheServer(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for range 600 {
		win := anWindows[rng.IntN(len(anWindows))]
		zone := anZones[rng.IntN(len(anZones))]
		unit := truncUnits[rng.IntN(len(truncUnits))]
		from := (win[0]+rng.Int64N(win[1]-win[0]))*1_000_000 + rng.Int64N(1_000_000)
		size := map[string]int64{"second": 1, "minute": 60, "hour": 3600, "day": 86400, "week": 7 * 86400, "month": 31 * 86400, "quarter": 92 * 86400, "year": 366 * 86400}[unit]
		to := from + rng.Int64N(300*size*1_000_000+1)
		got, f := truncStarts(t, unit, zone, from, to, MaxFillBuckets)
		if f != 0 {
			t.Fatalf("FILL of %s in %s from %d to %d fails with %s", unit, zone, from, to, f)
		}
		if want := serverStarts(t, unit, zone, from, to); !slices.Equal(got, want) {
			t.Fatalf("FILL of %s in %s from %s to %s gives the buckets %v in the model, and %v in timeval", unit, zone, texts([]int64{from}), texts([]int64{to}), texts(got), texts(want))
		}
	}
}

// The buckets of the changes of the offsets: an hour that the clock of
// Pacific/Chatham reads twice when it goes back from 03:45 to 02:45, whose
// start before FROM is no bucket when FROM is after it, the
// day 2011-12-30 that Pacific/Apia skipped, the day of 23 hours of
// America/New_York, and the hour of Australia/Lord_Howe whose clock goes
// back by 30 minutes. Each case gives other buckets for the generator of a
// server with a defect of the zones: date_trunc of each second in the
// order of the instants, which gives a start twice where the clock goes
// back; a bucket for each day of the calendar, which gives the start of a
// skipped day twice; and a step of the width of the unit from the first
// start. A generator that does not cut FROM to its bucket gives other
// buckets in each case.
func TestAnalyticsFillStartsCatchWrongBucketsAcrossChangesOfTheOffset(t *testing.T) {
	eachSecond := func(unit string, loc *time.Location, from, to int64) []int64 {
		var out []int64
		for sec := FloorDiv(from, 1e6); sec*1e6 < to; sec++ {
			if s := truncInstant(unit, loc, sec*1e6); len(out) == 0 || out[len(out)-1] != s {
				out = append(out, s)
			}
		}
		return out
	}
	eachDate := func(_ string, loc *time.Location, from, to int64) []int64 {
		var out []int64
		y, m, d := time.UnixMicro(from).In(loc).Date()
		for day := time.Date(y, m, d, 0, 0, 0, 0, time.UTC); ; day = day.AddDate(0, 0, 1) {
			first, _ := wallInstants(loc, day.Unix())
			if first*1e6 >= to {
				return out
			}
			out = append(out, first*1e6)
		}
	}
	step := func(unit string, loc *time.Location, from, to int64) []int64 {
		size := map[string]int64{"hour": 3600e6, "day": 86400e6}[unit]
		var out []int64
		for at := truncInstant(unit, loc, from); at < to; at += size {
			out = append(out, at)
		}
		return out
	}
	for _, tc := range []struct {
		name, unit, zone, from, to string
		want                       []string
		wrong                      func(unit string, loc *time.Location, from, to int64) []int64
	}{
		{"an hour read twice", "hour", "Pacific/Chatham", "2026-04-04T12:30:00Z", "2026-04-04T15:20:00Z",
			[]string{"2026-04-04T12:15:00Z", "2026-04-04T13:15:00Z", "2026-04-04T14:15:00Z", "2026-04-04T15:15:00Z"}, eachSecond},
		{"FROM before the hour read twice", "hour", "Pacific/Chatham", "2026-04-04T13:20:00Z", "2026-04-04T14:30:00Z",
			[]string{"2026-04-04T13:15:00Z", "2026-04-04T14:15:00Z"}, eachSecond},
		{"a skipped day", "day", "Pacific/Apia", "2011-12-28T12:00:00Z", "2011-12-31T12:00:00Z",
			[]string{"2011-12-28T10:00:00Z", "2011-12-29T10:00:00Z", "2011-12-30T10:00:00Z", "2011-12-31T10:00:00Z"}, eachDate},
		{"a day of 23 hours", "day", "America/New_York", "2026-03-07T12:00:00Z", "2026-03-09T12:00:00Z",
			[]string{"2026-03-07T05:00:00Z", "2026-03-08T05:00:00Z", "2026-03-09T04:00:00Z"}, step},
		{"30 minutes back", "hour", "Australia/Lord_Howe", "2026-04-04T14:00:00Z", "2026-04-04T16:00:00Z",
			[]string{"2026-04-04T14:00:00Z", "2026-04-04T15:30:00Z"}, step},
	} {
		t.Run(tc.name, func(t *testing.T) {
			from, to := micros(t, tc.from), micros(t, tc.to)
			got, f := truncStarts(t, tc.unit, tc.zone, from, to, MaxFillBuckets)
			if f != 0 || !slices.Equal(texts(got), tc.want) {
				t.Fatalf("the buckets are %v (%s), want %v", texts(got), f, tc.want)
			}
			if server := serverStarts(t, tc.unit, tc.zone, from, to); !slices.Equal(got, server) {
				t.Fatalf("timeval gives the buckets %v, and the model %v", texts(server), texts(got))
			}
			loc, _ := time.LoadLocation(tc.zone)
			if wrong := tc.wrong(tc.unit, loc, from, to); slices.Equal(wrong, got) {
				t.Fatalf("the wrong generator gives the buckets of the model, %v", texts(got))
			}
			size := map[string]int64{"hour": 3600e6, "day": 86400e6}[tc.unit]
			var uncut []int64
			for at := from; at < to; at += size {
				uncut = append(uncut, at)
			}
			if slices.Equal(uncut, got) {
				t.Fatalf("the buckets of a FROM not cut are those of the model, %v", texts(got))
			}
		})
	}
	// date_trunc goes back to an earlier start after a later one in the
	// hour that Pacific/Chatham reads twice: the buckets are the distinct
	// starts, which the starts of each second give too.
	loc, _ := time.LoadLocation("Pacific/Chatham")
	from, to := micros(t, "2026-04-04T12:00:00Z"), micros(t, "2026-04-04T16:00:00Z")
	var each []int64
	back := false
	for sec := from / 1e6; sec < to/1e6; sec++ {
		s := truncInstant("hour", loc, sec*1e6)
		if len(each) > 0 && s < each[len(each)-1] {
			back = true
		}
		each = append(each, s)
	}
	first := truncInstant("hour", loc, from)
	each = slices.DeleteFunc(each, func(s int64) bool { return s < first })
	slices.Sort(each)
	got, _ := truncStarts(t, "hour", "Pacific/Chatham", from, to, MaxFillBuckets)
	if !back || !slices.Equal(slices.Compact(each), got) {
		t.Fatalf("the starts of each second, which go back (%t), are %v, and the buckets %v", back, texts(slices.Compact(each)), texts(got))
	}
}

func TestAnalyticsFillStartsCountTheBucketsOfTheRange(t *testing.T) {
	from := micros(t, "2026-01-01T00:00:00Z")
	for _, tc := range []struct {
		name     string
		from, to int64
		want     int
	}{
		{"FROM at a start and TO at FROM", from, from, 0},
		{"FROM after a start and TO at FROM", from + 1, from + 1, 1},
		{"TO at the next start", from, from + 3600e6, 1},
		{"TO after the next start", from, from + 3600e6 + 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, f := truncStarts(t, "hour", "UTC", tc.from, tc.to, MaxFillBuckets)
			if f != 0 || len(got) != tc.want {
				t.Fatalf("the buckets are %v (%s), want %d", texts(got), f, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		n    int64
		want Failures
	}{{MaxFillBuckets, 0}, {MaxFillBuckets + 1, FailSize}} {
		got, f := truncStarts(t, "second", "UTC", from, from+tc.n*1e6, MaxFillBuckets)
		if f != tc.want || f == 0 && len(got) != int(tc.n) {
			t.Errorf("FILL of %d seconds fails with %s, want %s", tc.n, f, tc.want)
		}
		_, f = fillPlan{width: 1e6, origin: 7e6}.starts(from, from+tc.n*1e6, MaxFillBuckets)
		if f != tc.want {
			t.Errorf("FILL of %d buckets of time_bucket fails with %s, want %s", tc.n, f, tc.want)
		}
	}
}

func TestAnalyticsTimeBucketStartsAreTheStartsOfTheServer(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	for range 500 {
		width := []int64{1e6, 90e6, 3600e6, 26 * 3600e6, 7 * 86400e6}[rng.IntN(5)]
		origin := rng.Int64N(1e15) - 5e14
		from := 1.7e15 + rng.Int64N(1e14)
		to := from + rng.Int64N(500*width)
		got, f := fillPlan{width: width, origin: origin}.starts(from, to, MaxFillBuckets)
		w, _ := timeval.IntervalFromMicros(width)
		o, _ := timeval.TimestampFromMicros(origin)
		fr, _ := timeval.TimestampFromMicros(from)
		cur, err := timeval.TimeBucket(w, fr, o)
		if err != nil || f != 0 {
			t.Fatal(err, f)
		}
		var want []int64
		for ok := true; ok && cur.Micros() < to; cur, ok = cur.Add(w) {
			want = append(want, cur.Micros())
		}
		if !slices.Equal(got, want) {
			t.Fatalf("time_bucket of %d µs from %d: the model gives %v, and timeval %v", width, origin, got, want)
		}
	}
}

// anSketchValue returns a value of a kind of the load, of JSON, or of an
// Array, a Struct, or a Map, in the two forms: of the harness, and of the
// server.
func anSketchValue(t *testing.T, rng *rand.Rand) (Value, types.Value) {
	t.Helper()
	switch rng.IntN(10) {
	case 0:
		n := rng.Int64N(1 << 40)
		return history.Int64Value(n), types.Int64Value(n)
	case 1:
		u := rng.Uint64()
		return history.Uint64Value(u), types.Uint64Value(u)
	case 2:
		f := []float64{0, math.Copysign(0, -1), 1e-310, rng.NormFloat64() * 1e6}[rng.IntN(4)]
		return history.Float64Value(f), types.Float64Value(f + 0)
	case 3:
		text := []string{"1.5", "1.50", "-0.10", "12345678901234567890.25", "0", "0.000"}[rng.IntN(6)]
		d, err := decimal.Parse(text)
		if err != nil {
			t.Fatal(err)
		}
		return history.DecimalValue(text), types.DecimalValue(d)
	case 4:
		s := strings.Repeat(string(rune('a'+rng.IntN(26))), 1+rng.IntN(3))
		return history.StringValue(s), types.StringValue(s)
	case 5:
		text := []string{`{"b": 1.50, "a": [1, 2]}`, `{"a":[1,2],"b":1.5}`, `[1e2, "x", null]`, `[100, "x", null]`, `"é"`, `true`, `{"n": ` + strconv.Itoa(rng.IntN(50)) + `}`}[rng.IntN(7)]
		doc, jerr := jsonvalue.Parse(text)
		if jerr != nil {
			t.Fatal(jerr)
		}
		return history.JSONValue(text), types.JSONValue(doc)
	case 6:
		var mine []Value
		var theirs []types.Value
		for range rng.IntN(4) {
			n := rng.Int64N(3)
			mine, theirs = append(mine, history.Int64Value(n)), append(theirs, types.Int64Value(n))
		}
		return history.ArrayValue(mine...), types.ArrayValue(theirs)
	case 7:
		n := rng.Int64N(5)
		if rng.IntN(2) == 0 {
			return history.StructValue(history.Int64Value(n), history.NullValue()), types.StructValue([]types.Value{types.Int64Value(n), {}})
		}
		return history.StructValue(history.Int64Value(n), history.StringValue("x")), types.StructValue([]types.Value{types.Int64Value(n), types.StringValue("x")})
	case 8:
		var entries []history.MapEntry
		var keys, values []types.Value
		for _, k := range []string{"a", "b", "c"} {
			if rng.IntN(2) == 0 {
				n := rng.Int64N(2)
				entries = append(entries, history.MapEntry{Key: history.StringValue(k), Value: history.Int64Value(n)})
				keys, values = append(keys, types.StringValue(k)), append(values, types.Int64Value(n))
			}
		}
		m, err := types.MapValue(keys, values)
		if err != nil {
			t.Fatal(err)
		}
		return history.MapValue(entries...), m
	}
	sec := 1.7e9 + rng.Int64N(1e8)
	ts, _ := timeval.TimestampFromMicros(sec * 1e6)
	return history.TimestampValue(sec, 0), types.TimestampValue(ts)
}

func TestAnalyticsDistinctEstimateIsTheHLLOfTheServer(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8))
	for _, n := range []int{0, 1, 5, 300, 2047, 2049, 5000, 60000} {
		var mine []Value
		parts := make([]sketch.HLL, 1+rng.IntN(4))
		for range n {
			v, sv := anSketchValue(t, rng)
			mine = append(mine, v)
			parts[rng.IntN(len(parts))].Add(sv)
		}
		var all sketch.HLL
		for i := range parts {
			all.Merge(&parts[i])
		}
		got, err := distinctEstimate(mine)
		if err != nil {
			t.Fatal(err)
		}
		if want := all.Estimate(); got != want {
			t.Fatalf("approx_count_distinct of %d values is %d in the model, and %d in the sketch of the server", n, got, want)
		}
	}
}

// The estimate is within 3% of the number of distinct values, more than
// 3 times the standard error of 2^14 registers. A merge of two shards that
// adds their estimates counts the values of both shards twice, and the
// oracle tells it apart.
func TestAnalyticsDistinctEstimateIsNearTheCountAndCatchesAWrongMerge(t *testing.T) {
	for _, n := range []int{10, 1000, 100000} {
		var vs []Value
		for i := range n {
			vs = append(vs, history.Int64Value(int64(i)))
		}
		got, err := distinctEstimate(vs)
		if err != nil {
			t.Fatal(err)
		}
		if math.Abs(float64(got-int64(n))) > 0.03*float64(n) {
			t.Errorf("approx_count_distinct of %d distinct values is %d", n, got)
		}
		// Two shards with the same values, as two tenants have.
		wrong := 2 * got
		twice, err := distinctEstimate(append(slices.Clone(vs), vs...))
		if err != nil {
			t.Fatal(err)
		}
		if twice != got || wrong == twice {
			t.Errorf("approx_count_distinct of the values twice is %d, of once %d, and the wrong merge gives %d", twice, got, wrong)
		}
	}
	// Equal values of other forms: 1.5 and 1.50, and 0.0 and -0.0.
	a, _ := distinctEstimate([]Value{history.DecimalValue("1.5"), history.DecimalValue("1.50"), history.Float64Value(0), history.Float64Value(math.Copysign(0, -1))})
	b, _ := distinctEstimate([]Value{history.DecimalValue("1.5"), history.Float64Value(0)})
	if a != b || a != 2 {
		t.Errorf("approx_count_distinct of equal values of other forms is %d, and of one of each %d, want 2", a, b)
	}
}

func TestAnalyticsApproxQuantileIsThePercentileOfTheServer(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 10))
	for range 300 {
		n := 1 + rng.IntN(2000)
		xs := make([]float64, n)
		parts := make([]sketch.Percentile, 1+rng.IntN(4))
		for i := range xs {
			switch rng.IntN(5) {
			case 0:
				xs[i] = float64(rng.IntN(10))
			case 1:
				xs[i] = rng.NormFloat64() * 1e-300
			case 2:
				xs[i] = 1e-310 * float64(rng.IntN(5)-2)
			default:
				xs[i] = rng.NormFloat64() * math.Pow(10, float64(rng.IntN(20)))
			}
			parts[rng.IntN(len(parts))].Add(xs[i])
		}
		var all sketch.Percentile
		for i := range parts {
			all.Merge(&parts[i])
		}
		p := []float64{0, 1, 0.5, 0.999, rng.Float64()}[rng.IntN(5)]
		got, want := approxQuantile(xs, p), all.Quantile(p)
		if math.Float64bits(got) != math.Float64bits(want) {
			t.Fatalf("approx_percentile(%v) of %d values is %v in the model, and %v in the sketch of the server", p, n, got, want)
		}
	}
}

// The result is within the relative width of a bucket, 2^-6, of the value
// at the rank of p. The median of the medians of two shards, which a merge
// of the results and not of the sketches gives, is another value.
func TestAnalyticsApproxQuantileIsNearThePercentileAndCatchesAWrongMerge(t *testing.T) {
	var a, b []float64
	for i := range 1000 {
		a = append(a, float64(i+1))
		b = append(b, float64(10000+i*i))
	}
	all := slices.Concat(a, b)
	for _, p := range []float64{0.1, 0.5, 0.9} {
		got := approxQuantile(all, p)
		sorted := slices.Clone(all)
		slices.Sort(sorted)
		exact := sorted[int(p*float64(len(sorted)-1))]
		if math.Abs(got-exact) > exact/64 {
			t.Errorf("approx_percentile(%v) is %v, and the value at its rank %v", p, got, exact)
		}
	}
	wrong := approxQuantile([]float64{approxQuantile(a, 0.5), approxQuantile(b, 0.5)}, 0.5)
	if got := approxQuantile(all, 0.5); got == wrong {
		t.Errorf("approx_percentile(0.5) of two shards is %v, which the median of their medians also gives", got)
	}
}

// anGlobCreate creates an_g, the table of the events of the load of the
// analytic queries without a tenant column.
const anGlobCreate = "CREATE TABLE an_g (id INT64, at TIMESTAMP, day DATE, n INT64, u UINT64, d DECIMAL(38, 2), f FLOAT64, s STRING, o Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (at))"

// anRead is what the model gives for a read of the tests: the columns and
// the rows of its result, whether it succeeds, and the reasons of the
// errors that it can end with.
type anRead struct {
	cols  []catalog.Column
	rows  [][]Value
	ok    bool
	fails Failures
	limit int
}

// gives reports whether rows are rows that the read can return.
func (r anRead) gives(rows []string) bool {
	return relation{rows: r.rows, limit: r.limit}.gives(rows)
}

// anModelRead returns what the model gives for the query sql with the
// parameters params over the events of an_g of the values of n and o at
// the times ats.
func anModelRead(t *testing.T, sql string, params []Value, ns []int64, ats []int64) anRead {
	t.Helper()
	r, err := anModelRun(t, sql, params, ns, ats)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// anModelRun returns what the model gives for the query sql, as anModelRead
// does, and an error of the model other than a failure of the read.
func anModelRun(t *testing.T, sql string, params []Value, ns []int64, ats []int64) (anRead, error) {
	t.Helper()
	p, perr := syntax.Parse(anGlobCreate)
	if perr != nil {
		t.Fatal(perr)
	}
	ct := p.Statement.(*syntax.CreateTable)
	tbl := catalog.NewTable(1)
	for _, c := range ct.Columns {
		typ, err := TypeOf(c.Type)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddColumn(c.Name.Name, typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("an_g_pk", []catalog.ColumnID{tbl.Columns[0].ID}); err != nil {
		t.Fatal(err)
	}
	cat := NewCatalog(DefaultTenantLayout())
	if err := cat.PutTable("an_g", tbl); err != nil {
		t.Fatal(err)
	}
	st := NewState(cat)
	for i, n := range ns {
		o := history.NullValue()
		if n%2 == 0 {
			o = history.Int64Value(n)
		}
		days, ok := timeval.DateFromDays(FloorDiv(ats[i]/1e6, 86400))
		if !ok {
			t.Fatalf("the instant %d has no DATE", ats[i])
		}
		row := []Value{history.Int64Value(int64(i)), timestampOfMicros(ats[i]), DateValue(days), history.Int64Value(n), history.Uint64Value(uint64(i)), history.DecimalValue("1.50"), history.Float64Value(float64(n)), history.StringValue("a"), o, history.StringValue("m1")}
		if err := st.Put(1, row); err != nil {
			t.Fatal(err)
		}
	}
	q, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	b, err := Bind(cat, q.Statement, params)
	if err != nil {
		return anRead{}, err
	}
	res, err := NewTx(st, "", DefaultTenantLayout(), TxOptions{}).Run(b)
	if fe, ok := errors.AsType[*FailError](err); ok {
		return anRead{cols: b.Columns(), ok: false, fails: fe.Fails, limit: -1}, nil
	}
	if err != nil {
		return anRead{}, err
	}
	return anRead{cols: res.Columns, rows: res.Rows, ok: true, fails: res.Fails, limit: res.Limit}, nil
}

// A column that a statement names through the name of its table can be
// missing at a state, as a column without that name can: ALTER TABLE adds and
// drops it while the load reads it.
func TestAnalyticsMissingQualifiedColumnIsAMissingName(t *testing.T) {
	at := micros(t, "2026-01-01T00:00:00Z")
	for _, sql := range []string{
		"SELECT count(*) AS c, sum(e.cx) AS s FROM an_g AS e",
		"SELECT count(*) AS c, sum(cx) AS s FROM an_g AS e",
	} {
		_, err := anModelRun(t, sql, nil, []int64{1, 2}, []int64{at, at})
		if !MissingName(err) || NotRun(err) {
			t.Errorf("%s on a table without cx: the model gives the error %v, want a missing name", sql, err)
		}
	}
}

// FILTER evaluates its condition first, and the argument only on the rows
// whose condition is TRUE: a division by 0 of a row that FILTER leaves out
// is no error, which it is without FILTER. An error of the condition is
// certain.
func TestAnalyticsFilterRunsTheArgumentOnlyOnTheRowsOfItsCondition(t *testing.T) {
	at := micros(t, "2026-01-01T00:00:00Z")
	ns, ats := []int64{0, 2, 5, -4}, []int64{at, at, at, at}
	filtered := anModelRead(t, "SELECT sum(100 / e.n) FILTER (WHERE e.n <> 0) AS q, count(*) FILTER (WHERE e.o > 0) AS c, count(*) FILTER (WHERE e.n > 100) AS none, sum(e.n) FILTER (WHERE e.n > 100) AS nul FROM an_g AS e", nil, ns, ats)
	if !filtered.ok || filtered.fails != 0 || !filtered.gives([]string{history.RowText([]Value{history.Int64Value(50 + 20 - 25), history.Int64Value(1), history.Int64Value(0), history.NullValue()})}) {
		t.Errorf("the model gives %v (ok %t, %s), want q 45, c 1, none 0, nul NULL", filtered.rows, filtered.ok, filtered.fails)
	}
	whole := anModelRead(t, "SELECT sum(100 / e.n) AS q FROM an_g AS e", nil, ns, ats)
	if whole.ok || whole.fails&FailZero == 0 {
		t.Errorf("the model without FILTER gives %v (ok %t, %s), want DIVISION_BY_ZERO", whole.rows, whole.ok, whole.fails)
	}
	cond := anModelRead(t, "SELECT count(*) FILTER (WHERE 10 / e.n > 1) AS c FROM an_g AS e", nil, ns, ats)
	if cond.ok || cond.fails&FailZero == 0 {
		t.Errorf("the model with a condition that divides by 0 gives %v (ok %t, %s), want DIVISION_BY_ZERO", cond.rows, cond.ok, cond.fails)
	}
}

// FILL gives a row for each bucket, with the aggregates of no row for a
// bucket without rows, and HAVING after FILL; the name of the item of the
// key reads the key. Its errors come before the rows.
func TestAnalyticsFillGivesARowForEachBucket(t *testing.T) {
	from, to := micros(t, "2026-04-04T12:30:00Z"), micros(t, "2026-04-04T15:20:00Z")
	ats := []int64{micros(t, "2026-04-04T13:20:00Z"), micros(t, "2026-04-04T14:10:00Z"), micros(t, "2026-04-04T14:20:00Z")}
	sql := "SELECT date_trunc('hour', e.at, 'Pacific/Chatham') AS b, count(*) AS c, count(*) FILTER (WHERE e.n > 0) AS p, approx_count_distinct(e.n) AS d FROM an_g AS e GROUP BY b FILL FROM $p1 TO $p2 STEP '1 hours' TIME ZONE 'Pacific/Chatham'"
	rel := anModelRead(t, sql, []Value{timestampOfMicros(from), timestampOfMicros(to)}, []int64{1, -1, 3}, ats)
	ts := func(text string) Value { return timestampOfMicros(micros(t, text)) }
	// 14:10Z is 02:55 after the clock went back, in the hour of 02:00,
	// which starts at 12:15Z.
	want := [][]Value{
		{ts("2026-04-04T12:15:00Z"), history.Int64Value(1), history.Int64Value(0), history.Int64Value(1)},
		{ts("2026-04-04T13:15:00Z"), history.Int64Value(1), history.Int64Value(1), history.Int64Value(1)},
		{ts("2026-04-04T14:15:00Z"), history.Int64Value(1), history.Int64Value(1), history.Int64Value(1)},
		{ts("2026-04-04T15:15:00Z"), history.Int64Value(0), history.Int64Value(0), history.Int64Value(0)},
	}
	if !rel.ok || !rel.gives(ResultSet(want)) {
		t.Errorf("FILL gives %v (ok %t, %s), want %v", ResultSet(rel.rows), rel.ok, rel.fails, ResultSet(want))
	}
	having := anModelRead(t, sql+" HAVING count(*) = 0", []Value{timestampOfMicros(from), timestampOfMicros(to)}, []int64{1, -1, 3}, ats)
	if !having.gives(ResultSet(want[3:])) {
		t.Errorf("FILL with HAVING gives %v, want the bucket without rows", ResultSet(having.rows))
	}
	for _, tc := range []struct {
		name   string
		params []Value
		want   Failures
	}{
		{"TO before FROM", []Value{timestampOfMicros(to), timestampOfMicros(from)}, FailInvalid},
		{"a NULL FROM", []Value{history.NullValue(), timestampOfMicros(to)}, FailInvalid},
		{"more buckets than the limit", []Value{timestampOfMicros(from), timestampOfMicros(from + 200_000*3600e6)}, FailSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rel := anModelRead(t, sql, tc.params, []int64{1}, ats[:1])
			if rel.ok || rel.fails != tc.want {
				t.Errorf("FILL gives %v (ok %t, %s), want only %s", rel.rows, rel.ok, rel.fails, tc.want)
			}
		})
	}
}

// <col> + <offset> fails out of the range of the type of <col>, and not at
// its end: the boundary of the overflow of each type of the load, on the
// event of n 5, u 0, d 1.50, f 5, day and at 2026-01-01.
func TestAnalyticsOffsetsOverflowPastTheEndsOfTheirTypes(t *testing.T) {
	at := micros(t, "2026-01-01T00:00:00Z")
	for _, tc := range []struct {
		expr     string
		end, out Value
	}{
		{"e.n + $p1", history.Int64Value(math.MaxInt64 - 5), history.Int64Value(math.MaxInt64 - 4)},
		{"e.n - $p1", history.Int64Value(math.MinInt64 + 6), history.Int64Value(math.MinInt64 + 5)},
		{"e.u - $p1", history.Uint64Value(0), history.Uint64Value(1)},
		{"e.d + $p1", history.DecimalValue("999999999999999999999999999999999998.49"), history.DecimalValue("999999999999999999999999999999999998.50")},
		{"e.f + $p1 + $p1", history.Float64Value(8e307), history.Float64Value(9e307)},
		{"e.at + $p1", IntervalValue(ivMicros(maxTimestampMicros - at)), IntervalValue(ivMicros(maxTimestampMicros - at + 1))},
		{"e.at - $p1", IntervalValue(ivMicros(at - minTimestampMicros)), IntervalValue(ivMicros(at - minTimestampMicros + 1))},
		{"e.day + $p1", IntervalValue(ivMicros(2914 * 365 * MicrosPerDay)), IntervalValue(ivMicros(MaxIntervalMicros / MicrosPerDay * MicrosPerDay))},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			read := func(p Value) anRead {
				return anModelRead(t, "SELECT "+tc.expr+" AS v FROM an_g AS e", []Value{p}, []int64{5}, []int64{at})
			}
			if end := read(tc.end); !end.ok || end.fails != 0 {
				t.Errorf("%s of %v gives %v (ok %t, %s), want a value", tc.expr, history.RowText([]Value{tc.end}), end.rows, end.ok, end.fails)
			}
			if out := read(tc.out); out.ok || out.fails != FailRange {
				t.Errorf("%s of %v gives %v (ok %t, %s), want VALUE_OUT_OF_RANGE", tc.expr, history.RowText([]Value{tc.out}), out.rows, out.ok, out.fails)
			}
		})
	}
}

// A subquery without a row is NULL of the type of its column, which a
// TIMESTAMP or a DATE takes in + and -, as the unfolded read of a pair
// gives it for a link to no plan.
func TestAnalyticsSubqueryWithoutARowHasTheTypeOfItsColumn(t *testing.T) {
	at := micros(t, "2026-01-01T00:00:00Z")
	sub := "(SELECT x.at - x.at FROM an_g AS x WHERE x.id = 99)"
	rel := anModelRead(t, "SELECT e.at - "+sub+" AS a, e.day + "+sub+" AS d, "+sub+" AS i FROM an_g AS e", nil, []int64{5}, []int64{at})
	if !rel.ok || rel.fails != 0 || len(rel.rows) != 1 || !slices.EqualFunc(rel.rows[0], []Value{history.NullValue(), history.NullValue(), history.NullValue()}, func(a, b Value) bool {
		return history.RowText([]Value{a}) == history.RowText([]Value{b})
	}) {
		t.Fatalf("the read gives %v (ok %t, %s), want one row of NULL", rel.rows, rel.ok, rel.fails)
	}
	for i, want := range []types.Kind{types.Timestamp, types.Date, types.Interval} {
		if got := rel.cols[i].Type; got.Kind() != want {
			t.Errorf("the column %s has the type %s, want one of the kind %s", rel.cols[i].Name, got, want)
		}
	}
}

// approx_percentile fails with VALUE_OUT_OF_RANGE for a p outside 0 to 1,
// also a negative one, and not for one in it.
func TestAnalyticsPercentileFailsForAPOutsideZeroToOne(t *testing.T) {
	at := micros(t, "2026-01-01T00:00:00Z")
	for _, tc := range []struct {
		p    string
		fail bool
	}{{"-0.1", true}, {"-1", true}, {"1.5", true}, {"0", false}, {"-0", false}, {"-(-0.5)", false}, {"1", false}} {
		rel := anModelRead(t, "SELECT approx_percentile(e.f, "+tc.p+") AS q FROM an_g AS e", nil, []int64{5}, []int64{at})
		switch {
		case tc.fail && (rel.ok || rel.fails != FailRange):
			t.Errorf("approx_percentile with p %s gives %v (ok %t, %s), want VALUE_OUT_OF_RANGE", tc.p, rel.rows, rel.ok, rel.fails)
		case !tc.fail && (!rel.ok || rel.fails != 0):
			t.Errorf("approx_percentile with p %s gives %v (ok %t, %s), want a value", tc.p, rel.rows, rel.ok, rel.fails)
		}
	}
}

// ivMicros returns the INTERVAL of micros microseconds.
func ivMicros(micros int64) timeval.Interval {
	iv, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		panic("an INTERVAL out of its range")
	}
	return iv
}
