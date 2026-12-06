package bind

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// NOW() is the transaction time of the Env, in UTC and to the microsecond.
// A transaction time outside the range of TIMESTAMP fails with
// VALUE_OUT_OF_RANGE.
func TestNowIsTheTransactionTimeOfTheEnv(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	s, err := bindIn(t, "SELECT NOW() AS a", cat, cat)
	if err != nil {
		t.Fatal(err)
	}
	x := s.(*Select).Items[0]
	for _, c := range []struct {
		now  time.Time
		want outcome
	}{
		{time.Date(2026, time.March, 4, 5, 6, 7, 123456000, time.FixedZone("", 9*3600)), outcome{typ: "TIMESTAMP", value: "2026-03-03T20:06:07.123456Z"}},
		{time.Date(9999, time.December, 31, 23, 59, 59, 999999000, time.UTC), outcome{typ: "TIMESTAMP", value: "9999-12-31T23:59:59.999999Z"}},
		{time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC), outcome{typ: "TIMESTAMP", reason: reasons.ValueOutOfRange}},
	} {
		got := outcome{typ: x.typ.String()}
		v, err := x.Eval(nil, &Env{Now: c.now, Work: unlimited{}})
		if err != nil {
			got.reason = reasonOf(err)
		} else {
			got.value = textOf(t, v, x.typ)
		}
		if got != c.want {
			t.Errorf("NOW() at the transaction time %s = %+v, want %+v", c.now, got, c.want)
		}
	}
}

// date_trunc and date_part read the clock of the zone of the type of their
// argument without tz, and of the zone tz with it. The result of date_trunc
// is a TIMESTAMP without a time zone, Nullable when the argument is. The
// unit and the zone are string literals, which the check of the call reads:
// a name that is no unit, a unit in other case, and a zone in other case
// fail then with INVALID_VALUE, and another expression with TYPE_MISMATCH.
func TestDateTruncAndDatePartReadTheZoneOfTheirType(t *testing.T) {
	var n int
	cat := oneTable{t: tableOf(t, [][2]string{{"id", "INT64"}, {"ts", "TIMESTAMP('Asia/Tokyo')"}, {"nts", "Nullable(TIMESTAMP)"}, {"u", "STRING"}}), reads: &n}
	at, err := timeval.ParseTimestamp("2026-12-31T20:00:00Z", timeval.Zone{})
	if err != nil {
		t.Fatal(err)
	}
	row := []types.Value{types.Int64Value(1), types.TimestampValue(at), types.Null(), types.StringValue("day")}
	for _, c := range []struct {
		expr string
		want outcome
	}{
		{"date_trunc('year', ts)", outcome{typ: "TIMESTAMP", value: "2026-12-31T15:00:00.000000Z"}},
		{"date_trunc('year', ts, 'UTC')", outcome{typ: "TIMESTAMP", value: "2026-01-01T00:00:00.000000Z"}},
		{"date_trunc('year', nts)", outcome{typ: "Nullable(TIMESTAMP)", value: "NULL"}},
		{"date_part('year', ts)", outcome{typ: "INT64", value: "2027"}},
		{"date_part('year', ts, 'Etc/GMT+1')", outcome{typ: "INT64", value: "2026"}},
		{"time_bucket(INTERVAL '1 day', ts, nts)", outcome{typ: "Nullable(TIMESTAMP)", value: "NULL"}},
		{"time_bucket(INTERVAL '1 day', ts)", outcome{typ: "TIMESTAMP", value: "2026-12-31T00:00:00.000000Z"}},
		{"date_trunc('Day', ts)", outcome{reason: reasons.InvalidValue}},
		{"date_trunc('dow', ts)", outcome{reason: reasons.InvalidValue}},
		{"date_part('week', ts)", outcome{reason: reasons.InvalidValue}},
		{"date_part('day', ts, 'asia/tokyo')", outcome{reason: reasons.InvalidValue}},
		{"date_part('day', ts, '')", outcome{reason: reasons.InvalidValue}},
		{"date_trunc(u, ts)", outcome{reason: reasons.TypeMismatch}},
		{"date_trunc('day', ts, u)", outcome{reason: reasons.TypeMismatch}},
		{"date_trunc(CAST('day' AS STRING), ts)", outcome{reason: reasons.TypeMismatch}},
		{"date_part(1, ts)", outcome{reason: reasons.TypeMismatch}},
	} {
		s, err := bindIn(t, "SELECT "+c.expr+" AS v FROM t", cat, cat)
		var got outcome
		if err != nil {
			got.reason = reasonOf(err)
		} else {
			x := s.(*Select).Items[0]
			got.typ = x.typ.String()
			v, err := x.Eval(row, &Env{Work: unlimited{}})
			if err != nil {
				t.Fatalf("%s: %v", c.expr, err)
			}
			got.value = textOf(t, v, x.typ)
		}
		if got != c.want {
			t.Errorf("%s = %+v, want %+v", c.expr, got, c.want)
		}
	}
}
