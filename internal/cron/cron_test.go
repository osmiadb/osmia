package cron

import (
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/tzdata"
)

func mustParse(t *testing.T, expr, zone string) Schedule {
	t.Helper()
	s, err := Parse(expr, zone)
	if err != nil {
		t.Fatalf("Parse(%q, %q): %v", expr, zone, err)
	}
	return s
}

func micros(t *testing.T, text string) int64 {
	t.Helper()
	tt, err := time.Parse(time.RFC3339, text)
	if err != nil {
		t.Fatal(err)
	}
	return tt.UnixMicro()
}

func show(us int64) string { return time.UnixMicro(us).UTC().Format(time.RFC3339) }

func TestParseMasks(t *testing.T) {
	tests := []struct {
		expr   string
		minute uint64
		hour   uint32
		dom    uint32
		month  uint16
		dow    uint8
	}{
		{"* * * * *", 1<<60 - 1, 1<<24 - 1, 1<<32 - 2, 1<<13 - 2, 1<<7 - 1},
		{"0 0 1 1 *", 1, 1, 1 << 1, 1 << 1, 1<<7 - 1},
		{"59 23 31 12 *", 1 << 59, 1 << 23, 1 << 31, 1 << 12, 1<<7 - 1},
		{"0 0 * * 0", 1, 1, 1<<32 - 2, 1<<13 - 2, 1},
		{"0 0 * * 6", 1, 1, 1<<32 - 2, 1<<13 - 2, 1 << 6},
		{"\t0,30  9-17/4 */10 1-12/6 *\t", 1 | 1<<30, 1<<9 | 1<<13 | 1<<17, 1<<1 | 1<<11 | 1<<21 | 1<<31, 1<<1 | 1<<7, 1<<7 - 1},
		{"*/60 */24 * * 1-5/2", 1, 1, 1<<32 - 2, 1<<13 - 2, 1<<1 | 1<<3 | 1<<5},
		{"5-5 05 * * *", 1 << 5, 1 << 5, 1<<32 - 2, 1<<13 - 2, 1<<7 - 1},
	}
	for _, tt := range tests {
		s := mustParse(t, tt.expr, "UTC")
		if s.minute != tt.minute || s.hour != tt.hour || s.dom != tt.dom || s.month != tt.month || s.dow != tt.dow {
			t.Errorf("Parse(%q) = minute %b hour %b dom %b month %b dow %b, want %b %b %b %b %b",
				tt.expr, s.minute, s.hour, s.dom, s.month, s.dow, tt.minute, tt.hour, tt.dom, tt.month, tt.dow)
		}
	}
}

func TestParseRejects(t *testing.T) {
	tests := []struct{ expr, zone string }{
		{"", "UTC"},
		{"* * * *", "UTC"},
		{"* * * * * *", "UTC"},
		{"60 * * * *", "UTC"},
		{"* 24 * * *", "UTC"},
		{"* * 0 * *", "UTC"},
		{"* * 32 * *", "UTC"},
		{"* * * 0 *", "UTC"},
		{"* * * 13 *", "UTC"},
		{"* * * * 7", "UTC"},
		{"* * * JAN *", "UTC"},
		{"* * * * MON", "UTC"},
		{"@daily", "UTC"},
		{"@hourly * * * *", "UTC"},
		{"* * ? * *", "UTC"},
		{"* * L * *", "UTC"},
		{"* * 15W * *", "UTC"},
		{"* * * * 1#2", "UTC"},
		{"*/0 * * * *", "UTC"},
		{"*/61 * * * *", "UTC"},
		{"* * * * */8", "UTC"},
		{"5/10 * * * *", "UTC"},
		{"10-5 * * * *", "UTC"},
		{"1,,2 * * * *", "UTC"},
		{"1, * * * *", "UTC"},
		{"-1 * * * *", "UTC"},
		{"1-2-3 * * * *", "UTC"},
		{"*-5 * * * *", "UTC"},
		{"+1 * * * *", "UTC"},
		{"99999999999999999999 * * * *", "UTC"},
		{"*/99999999999999999999 * * * *", "UTC"},
		{"* * 1 * 1", "UTC"},
		{"* * 1-31 * 1", "UTC"},
		{"* * */1 * 0-6", "UTC"},
		{"0 0 30 2 *", "UTC"},
		{"0 0 31 4,6,9,11 *", "UTC"},
		{"0 0 30,31 2 *", "UTC"},
		{"* * * * *", ""},
		{"* * * * *", "Mars/Olympus"},
		{"* * * * *", "asia/tokyo"},
	}
	for _, tt := range tests {
		_, err := Parse(tt.expr, tt.zone)
		var de *dberr.Error
		if !errors.As(err, &de) || de.Reason() != reasons.InvalidValue {
			t.Errorf("Parse(%q, %q) = %v, want INVALID_VALUE", tt.expr, tt.zone, err)
		}
	}
	for _, expr := range []string{"0 0 29 2 *", "0 0 31 * *", "0 0 * 2 1", "0 0 31 1-12 *", "0 0 * * *"} {
		if _, err := Parse(expr, "UTC"); err != nil {
			t.Errorf("Parse(%q) = %v, want no error", expr, err)
		}
	}
}

// oracle returns the scheduled instants after from and up to and including
// to, in Unix seconds: each matching wall minute resolves with
// tzdata.Resolve to its first instant, and equal instants count once.
func oracle(s Schedule, from, to int64) []int64 {
	var got []int64
	for w := (from-window)/60*60 - 60; w <= to+window; w += 60 {
		tt := time.Unix(w, 0).UTC()
		if s.minute>>tt.Minute()&1 == 0 || s.hour>>tt.Hour()&1 == 0 || s.dom>>tt.Day()&1 == 0 ||
			s.month>>int(tt.Month())&1 == 0 || s.dow>>int(tt.Weekday())&1 == 0 {
			continue
		}
		at := tzdata.Resolve(s.loc, w).First
		if at > from && at <= to {
			got = append(got, at)
		}
	}
	slices.Sort(got)
	return slices.Compact(got)
}

// steps returns the instants that Next gives one after another after from
// and up to and including to, in Unix seconds.
func steps(t *testing.T, s Schedule, from, to int64) []int64 {
	t.Helper()
	var got []int64
	at := from * 1e6
	for {
		next, ok := s.Next(at)
		if !ok || next > to*1e6 {
			return got
		}
		if next <= at {
			t.Fatalf("Next(%s) = %s, not after it", show(at), show(next))
		}
		got = append(got, next/1e6)
		at = next
	}
}

func TestNextAgreesWithTheResolutionOfEachWallMinute(t *testing.T) {
	tests := []struct {
		expr, zone, from, to string
	}{
		{"* * * * *", "America/New_York", "2026-03-08T05:00:00Z", "2026-03-08T09:00:00Z"},
		{"* * * * *", "America/New_York", "2026-11-01T04:00:00Z", "2026-11-01T08:00:00Z"},
		{"*/15 * * * *", "Australia/Lord_Howe", "2026-10-03T12:00:00Z", "2026-10-04T18:00:00Z"},
		{"*/15 * * * *", "Australia/Lord_Howe", "2026-04-04T12:00:00Z", "2026-04-05T18:00:00Z"},
		{"30 2 * * *", "America/New_York", "2026-03-01T00:00:00Z", "2026-03-20T00:00:00Z"},
		{"30 1 * * *", "America/New_York", "2026-10-25T00:00:00Z", "2026-11-10T00:00:00Z"},
		{"*/20 2 * * 0", "Europe/Berlin", "2026-03-20T00:00:00Z", "2026-04-10T00:00:00Z"},
		{"0 0 * * *", "Pacific/Apia", "2011-12-25T00:00:00Z", "2012-01-05T00:00:00Z"},
		{"7 3 1,15 * *", "Asia/Tokyo", "2026-01-01T00:00:00Z", "2026-03-01T00:00:00Z"},
		{"0 9 * * 1-5", "UTC", "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"},
		{"*/7 */5 */3 * *", "America/Sao_Paulo", "2018-10-30T00:00:00Z", "2018-11-10T00:00:00Z"},
		{"0 12 * * *", "Africa/Monrovia", "1972-01-03T00:00:00Z", "1972-01-12T00:00:00Z"},
	}
	for _, tt := range tests {
		s := mustParse(t, tt.expr, tt.zone)
		from, to := micros(t, tt.from)/1e6, micros(t, tt.to)/1e6
		want := oracle(s, from, to)
		got := steps(t, s, from, to)
		if !slices.Equal(got, want) {
			t.Errorf("%q in %s from %s to %s: Next gives %d instants, the oracle %d\n got %v\nwant %v",
				tt.expr, tt.zone, tt.from, tt.to, len(got), len(want), got, want)
		}
		if n, last := s.Advance(from*1e6, to*1e6); n != uint64(len(want)) || (n > 0 && last != want[len(want)-1]*1e6) {
			t.Errorf("%q in %s: Advance = %d, %s, want %d instants", tt.expr, tt.zone, n, show(last), len(want))
		}
	}
}

func TestNextAtTheChangesOfDaylightSavingTime(t *testing.T) {
	tests := []struct {
		name, expr, zone, after string
		want                    []string
	}{
		{
			name: "a skipped wall time fires right after the jump",
			expr: "30 2 * * *", zone: "America/New_York", after: "2026-03-07T12:00:00Z",
			want: []string{"2026-03-08T07:00:00Z", "2026-03-09T06:30:00Z"},
		},
		{
			name: "skipped wall times that collapse onto one instant fire once",
			expr: "*/30 2 * * *", zone: "America/New_York", after: "2026-03-07T12:00:00Z",
			want: []string{"2026-03-08T07:00:00Z", "2026-03-09T06:00:00Z"},
		},
		{
			name: "a repeated wall time fires at its first reading only",
			expr: "30 1 * * *", zone: "America/New_York", after: "2026-10-31T12:00:00Z",
			want: []string{"2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z"},
		},
		{
			name: "a half-hour jump collapses the skipped wall times and the first one after the jump",
			expr: "*/15 2 * * *", zone: "Australia/Lord_Howe", after: "2026-10-03T12:00:00Z",
			want: []string{"2026-10-03T15:30:00Z", "2026-10-03T15:45:00Z", "2026-10-04T15:00:00Z"},
		},
		{
			name: "a half-hour fall back fires the repeated wall times once",
			expr: "*/15 1 * * *", zone: "Australia/Lord_Howe", after: "2026-04-04T12:00:00Z",
			want: []string{"2026-04-04T14:00:00Z", "2026-04-04T14:15:00Z", "2026-04-04T14:30:00Z", "2026-04-04T14:45:00Z", "2026-04-05T14:30:00Z"},
		},
		{
			name: "a leap day comes back after the year 2100, which is not a leap year",
			expr: "0 0 29 2 *", zone: "UTC", after: "2096-03-01T00:00:00Z",
			want: []string{"2104-02-29T00:00:00Z", "2108-02-29T00:00:00Z"},
		},
		{
			name: "a day that a zone skips",
			expr: "0 12 30 12 *", zone: "Pacific/Apia", after: "2010-12-01T00:00:00Z",
			want: []string{"2010-12-30T22:00:00Z", "2011-12-30T10:00:00Z"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustParse(t, tt.expr, tt.zone)
			at := micros(t, tt.after)
			for _, w := range tt.want {
				next, ok := s.Next(at)
				if !ok || next != micros(t, w) {
					t.Fatalf("Next(%s) = %s, %v, want %s", show(at), show(next), ok, w)
				}
				at = next
			}
		})
	}
}

func TestNextTakesTheFirstInstantAfterAFractionOfASecond(t *testing.T) {
	s := mustParse(t, "0 0 * * *", "UTC")
	day := micros(t, "2026-01-02T00:00:00Z")
	for _, tt := range []struct{ after, want int64 }{
		{day - 1, day},
		{day, day + 86400e6},
		{day - 1e6, day},
		{day + 1, day + 86400e6},
	} {
		if got, ok := s.Next(tt.after); !ok || got != tt.want {
			t.Errorf("Next(%d) = %d, %v, want %d", tt.after, got, ok, tt.want)
		}
	}
}

func TestNextAtTheEndsOfTheRange(t *testing.T) {
	s := mustParse(t, "0 0 * * *", "UTC")
	if got, ok := s.Next(math.MinInt64); !ok || got != minSec*1e6 {
		t.Errorf("Next(MinInt64) = %s, %v, want 0001-01-01T00:00:00Z", show(got), ok)
	}
	if got, ok := s.Next(micros(t, "9999-12-30T12:00:00Z")); !ok || got != micros(t, "9999-12-31T00:00:00Z") {
		t.Errorf("Next(9999-12-30T12:00:00Z) = %s, %v, want 9999-12-31T00:00:00Z", show(got), ok)
	}
	for _, after := range []int64{micros(t, "9999-12-31T00:00:00Z"), math.MaxInt64} {
		if got, ok := s.Next(after); ok {
			t.Errorf("Next(%d) = %s, want none", after, show(got))
		}
	}
	tokyo := mustParse(t, "59 23 31 12 *", "Asia/Tokyo")
	if got, ok := tokyo.Next(micros(t, "9999-01-01T00:00:00Z")); !ok || got != micros(t, "9999-12-31T14:59:00Z") {
		t.Errorf("Next in Tokyo = %s, %v, want 9999-12-31T14:59:00Z", show(got), ok)
	}
	honolulu := mustParse(t, "59 23 31 12 *", "Pacific/Honolulu")
	if got, ok := honolulu.Next(micros(t, "9999-01-02T00:00:00Z")); ok {
		t.Errorf("Next in Honolulu = %s, want none: the instant is in the year 10000", show(got))
	}
	if n, last := s.Advance(math.MinInt64, math.MaxInt64); n != 3652059 || last != micros(t, "9999-12-31T00:00:00Z") {
		t.Errorf("Advance over the whole range = %d, %s, want 3652059 days to 9999-12-31", n, show(last))
	}
}

func TestAdvanceAgreesWithNext(t *testing.T) {
	exprs := []string{"* * * * *", "*/7 * * * *", "0 */3 * * *", "30 2 * * *", "15 1 * * 0", "0 0 29 2 *", "*/15 0-3 * 3,10,11 *", "0 0 1 * *"}
	zones := []string{"UTC", "America/New_York", "Australia/Lord_Howe", "Europe/London", "Asia/Kolkata", "Pacific/Apia"}
	rng := rand.New(rand.NewPCG(1, 2))
	base := micros(t, "2000-01-01T00:00:00Z")
	for i := range 300 {
		expr, zone := exprs[i%len(exprs)], zones[rng.IntN(len(zones))]
		s := mustParse(t, expr, zone)
		from := base + rng.Int64N(30*365*86400e6)
		span := rng.Int64N(3 * 86400e6)
		if expr == "0 0 29 2 *" || expr == "0 0 1 * *" {
			span *= 400
		}
		to := from + span
		var n uint64
		last := from
		for at := from; ; {
			next, ok := s.Next(at)
			if !ok || next > to {
				break
			}
			n++
			last, at = next, next
		}
		gotN, gotLast := s.Advance(from, to)
		if gotN != n || gotLast != last {
			t.Fatalf("%q in %s from %s to %s: Advance = %d, %s; Next steps %d, %s", expr, zone, show(from), show(to), gotN, show(gotLast), n, show(last))
		}
	}
}

func TestAdvanceOverAThousandYears(t *testing.T) {
	from, to := micros(t, "2000-01-01T00:00:00Z"), micros(t, "3000-01-01T00:00:00Z")
	days := uint64((to - from) / 86400e6)
	for _, tt := range []struct {
		expr, zone string
		want       uint64
		last       string
	}{
		{"0 0 * * *", "UTC", days, "3000-01-01T00:00:00Z"},
		{"* * * * *", "UTC", days * 1440, "3000-01-01T00:00:00Z"},
		{"30 2 * * *", "America/New_York", days, "2999-12-31T07:30:00Z"},
		{"0 9 * * *", "Australia/Lord_Howe", days, "2999-12-31T22:00:00Z"},
	} {
		s := mustParse(t, tt.expr, tt.zone)
		if n, last := s.Advance(from, to); n != tt.want || last != micros(t, tt.last) {
			t.Errorf("%q in %s: Advance over 1,000 years = %d, %s, want %d, %s", tt.expr, tt.zone, n, show(last), tt.want, tt.last)
		}
	}
	weekly := mustParse(t, "0 12 * * 1", "America/New_York")
	var n uint64
	var last int64
	for at := from; ; {
		next, ok := weekly.Next(at)
		if !ok || next > to {
			break
		}
		n++
		last, at = next, next
	}
	if gotN, gotLast := weekly.Advance(from, to); gotN != n || gotLast != last {
		t.Errorf("weekly over 1,000 years: Advance = %d, %s; Next steps %d, %s", gotN, show(gotLast), n, show(last))
	}
}

func TestAdvanceWithNothingToCount(t *testing.T) {
	s := mustParse(t, "0 0 1 1 *", "UTC")
	from := micros(t, "2026-01-01T00:00:00Z")
	for _, to := range []int64{from, from - 1, from + 364*86400e6} {
		if n, last := s.Advance(from, to); n != 0 || last != from {
			t.Errorf("Advance(%s, %s) = %d, %s, want 0 and the start", show(from), show(to), n, show(last))
		}
	}
	if n, last := s.Advance(from-1, from); n != 1 || last != from {
		t.Errorf("Advance up to an instant = %d, %s, want 1 at it", n, show(last))
	}
}

func BenchmarkAdvanceAThousandYears(b *testing.B) {
	from := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	to := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	for _, zone := range []string{"UTC", "America/New_York"} {
		s, err := Parse("*/5 * * * *", zone)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(zone, func(b *testing.B) {
			for b.Loop() {
				s.Advance(from, to)
			}
		})
	}
}

func BenchmarkNext(b *testing.B) {
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	for _, expr := range []string{"*/5 * * * *", "0 0 29 2 *"} {
		s, err := Parse(expr, "America/New_York")
		if err != nil {
			b.Fatal(err)
		}
		b.Run(expr, func(b *testing.B) {
			for b.Loop() {
				s.Next(at)
			}
		})
	}
}
