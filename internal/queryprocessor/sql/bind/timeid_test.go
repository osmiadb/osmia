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

// The calendar functions read their time zone from a STRING argument. A
// string literal that names no zone fails when the call is checked, with
// INVALID_VALUE, and any other expression when it is evaluated. A NULL
// argument makes the call NULL before its zone is read. date_trunc and
// date_part take a TIMESTAMP with a zone and a DATE without one. The unit is
// a string literal, which the check of the call reads: a name that is no
// unit of the form fails then with INVALID_VALUE, and another expression
// with TYPE_MISMATCH. No CAST converts between TIMESTAMP and DATE.
func TestTheCalendarFunctionsReadTheirZoneArgument(t *testing.T) {
	var n int
	cat := oneTable{t: tableOf(t, [][2]string{
		{"id", "INT64"}, {"ts", "TIMESTAMP"}, {"nts", "Nullable(TIMESTAMP)"}, {"u", "STRING"}, {"d", "DATE"},
		{"z", "STRING"}, {"nz", "Nullable(STRING)"}, {"bz", "STRING"}, {"s", "STRING"},
	}), reads: &n}
	at, err := timeval.ParseTimestamp("2026-12-31T20:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	day, err := timeval.ParseDate("2026-03-31")
	if err != nil {
		t.Fatal(err)
	}
	row := []types.Value{
		types.Int64Value(1), types.TimestampValue(at), types.Null(), types.StringValue("day"), types.DateValue(day),
		types.StringValue("Asia/Tokyo"), types.Null(), types.StringValue("Mars/Olympus"), types.StringValue("2026-12-11 12:00"),
	}
	for _, c := range []struct {
		expr string
		want outcome
	}{
		{"date_trunc('year', ts, 'Asia/Tokyo')", outcome{typ: "TIMESTAMP", value: "2026-12-31T15:00:00.000000Z"}},
		{"date_trunc('year', ts, 'UTC')", outcome{typ: "TIMESTAMP", value: "2026-01-01T00:00:00.000000Z"}},
		{"date_trunc('year', ts, z)", outcome{typ: "TIMESTAMP", value: "2026-12-31T15:00:00.000000Z"}},
		{"date_trunc('year', nts, 'UTC')", outcome{typ: "Nullable(TIMESTAMP)", value: "NULL"}},
		{"date_trunc('year', ts, nz)", outcome{typ: "Nullable(TIMESTAMP)", value: "NULL"}},
		{"date_trunc('year', ts, bz)", outcome{typ: "TIMESTAMP", reason: reasons.InvalidValue}},
		{"date_trunc('month', d)", outcome{typ: "DATE", value: "2026-03-01"}},
		{"date_trunc('week', d)", outcome{typ: "DATE", value: "2026-03-30"}},
		{"date_part('year', ts, 'Asia/Tokyo')", outcome{typ: "INT64", value: "2027"}},
		{"date_part('year', ts, 'Etc/GMT+1')", outcome{typ: "INT64", value: "2026"}},
		{"date_part('dow', d)", outcome{typ: "INT64", value: "2"}},
		{"date_part('hour', ts, bz)", outcome{typ: "INT64", reason: reasons.InvalidValue}},
		{"to_date(ts, 'Asia/Tokyo')", outcome{typ: "DATE", value: "2027-01-01"}},
		{"to_date(ts, 'UTC')", outcome{typ: "DATE", value: "2026-12-31"}},
		{"to_date(ts, bz)", outcome{typ: "DATE", reason: reasons.InvalidValue}},
		{"to_date(TIMESTAMP '9999-12-31T23:59:59.999999Z', 'Asia/Tokyo')", outcome{typ: "DATE", reason: reasons.ValueOutOfRange}},
		{"to_timestamp(d, 'Asia/Tokyo')", outcome{typ: "TIMESTAMP", value: "2026-03-30T15:00:00.000000Z"}},
		{"to_timestamp('2026-12-11', z)", outcome{typ: "TIMESTAMP", value: "2026-12-10T15:00:00.000000Z"}},
		{"to_timestamp(DATE '0001-01-01', 'Asia/Tokyo')", outcome{typ: "TIMESTAMP", reason: reasons.ValueOutOfRange}},
		{"parse_timestamp(s, 'Asia/Tokyo')", outcome{typ: "TIMESTAMP", value: "2026-12-11T03:00:00.000000Z"}},
		{"parse_timestamp('2026-12-11T12:00+09:00', bz)", outcome{typ: "TIMESTAMP", reason: reasons.InvalidValue}},
		{"parse_timestamp(NULL, bz)", outcome{typ: "Nullable(TIMESTAMP)", value: "NULL"}},
		{"parse_timestamp('12/11/2026', 'UTC')", outcome{typ: "TIMESTAMP", reason: reasons.InvalidValue}},
		{"add_months(d, 1)", outcome{typ: "DATE", value: "2026-04-30"}},
		{"add_months(d, 11)", outcome{typ: "DATE", value: "2027-02-28"}},
		{"add_months(d, 100000)", outcome{typ: "DATE", reason: reasons.ValueOutOfRange}},
		{"time_bucket(INTERVAL '1 day', ts, nts)", outcome{typ: "Nullable(TIMESTAMP)", value: "NULL"}},
		{"time_bucket(INTERVAL '1 day', ts)", outcome{typ: "TIMESTAMP", value: "2026-12-31T00:00:00.000000Z"}},
		{"date_trunc('Day', ts, 'UTC')", outcome{reason: reasons.InvalidValue}},
		{"date_trunc('dow', ts, 'UTC')", outcome{reason: reasons.InvalidValue}},
		{"date_trunc('day', d)", outcome{reason: reasons.InvalidValue}},
		{"date_part('week', ts, 'UTC')", outcome{reason: reasons.InvalidValue}},
		{"date_part('hour', d)", outcome{reason: reasons.InvalidValue}},
		{"date_part('day', ts, 'asia/tokyo')", outcome{reason: reasons.InvalidValue}},
		{"date_part('day', ts, '')", outcome{reason: reasons.InvalidValue}},
		{"to_date(ts, '+09:00')", outcome{reason: reasons.InvalidValue}},
		{"parse_timestamp('2026-12-11T12:00+09:00', 'Mars/Olympus')", outcome{reason: reasons.InvalidValue}},
		{"date_trunc(u, ts, 'UTC')", outcome{reason: reasons.TypeMismatch}},
		{"date_trunc(CAST('day' AS STRING), ts, 'UTC')", outcome{reason: reasons.TypeMismatch}},
		{"date_part(1, ts, 'UTC')", outcome{reason: reasons.TypeMismatch}},
		{"date_trunc('day', ts)", outcome{reason: reasons.TypeMismatch}},
		{"date_trunc('day', d, 'UTC')", outcome{reason: reasons.TypeMismatch}},
		{"date_part('day', ts)", outcome{reason: reasons.TypeMismatch}},
		{"to_date(ts, 1)", outcome{reason: reasons.TypeMismatch}},
		{"to_timestamp(ts, 'UTC')", outcome{reason: reasons.TypeMismatch}},
		{"add_months(ts, 1)", outcome{reason: reasons.TypeMismatch}},
		{"CAST(ts AS DATE)", outcome{reason: reasons.TypeMismatch}},
		{"CAST(d AS TIMESTAMP)", outcome{reason: reasons.TypeMismatch}},
		{"date_trunc('day')", outcome{reason: reasons.SqlSyntax}},
		{"to_date(ts)", outcome{reason: reasons.SqlSyntax}},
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
				got.reason = reasonOf(err)
			} else {
				got.value = textOf(t, v, x.typ)
			}
		}
		if got != c.want {
			t.Errorf("%s = %+v, want %+v", c.expr, got, c.want)
		}
	}
}

func TestFormatTimestampMsgNegativeYear(t *testing.T) {
	for _, c := range []struct {
		at   time.Time
		want string
	}{
		{time.Date(-1, time.January, 1, 0, 0, 0, 0, time.UTC), "-0001-01-01T00:00:00Z"},
		{time.Date(-1, time.January, 1, 0, 0, 0, 500000000, time.UTC), "-0001-01-01T00:00:00.5Z"},
		{time.Date(0, time.January, 1, 0, 0, 0, 0, time.UTC), "0000-01-01T00:00:00Z"},
	} {
		if got := formatTimestampMsg(c.at).String(); got != c.want {
			t.Errorf("formatTimestampMsg(%v) = %q, want %q", c.at, got, c.want)
		}
	}
}
