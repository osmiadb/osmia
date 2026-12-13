package timeval

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

// TestDateAgreesWithGo compares the days of dates with the calendar of Go,
// for random days and the ends of the range.
func TestDateAgreesWithGo(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	days := []int64{minDays, minDays + 1, -1, 0, 1, maxDays - 1, maxDays}
	for range 5000 {
		days = append(days, minDays+r.Int64N(maxDays-minDays+1))
	}
	for _, n := range days {
		d, ok := DateFromDays(n)
		if !ok {
			t.Fatalf("DateFromDays(%d) is outside the range", n)
		}
		g := time.Unix(n*secondsPerDay, 0).UTC()
		y, m, day := d.Civil()
		if y != int64(g.Year()) || m != int64(g.Month()) || day != int64(g.Day()) || int64(d.Days()) != n {
			t.Errorf("DateFromDays(%d).Civil() = %d-%d-%d, want %s", n, y, m, day, g.Format(time.DateOnly))
		}
		if text := d.Format(); text != g.Format(time.DateOnly) {
			t.Errorf("Format() of the day %d = %s, want %s", n, text, g.Format(time.DateOnly))
		}
		if got, err := ParseDate(d.Format()); err != nil || got != d {
			t.Errorf("ParseDate(%q) = %d, %v, want %d", d.Format(), got.Days(), err, n)
		}
		if got, err := DateFromCivil(y, m, day); err != nil || got != d {
			t.Errorf("DateFromCivil(%d, %d, %d) = %d, %v, want %d", y, m, day, got.Days(), err, n)
		}
	}
}

func TestDateRange(t *testing.T) {
	for _, tt := range []struct {
		days int64
		ok   bool
	}{
		{minDays, true}, {minDays - 1, false}, {maxDays, true}, {maxDays + 1, false},
		{math.MinInt64, false}, {math.MaxInt64, false},
	} {
		if _, ok := DateFromDays(tt.days); ok != tt.ok {
			t.Errorf("DateFromDays(%d) ok = %v, want %v", tt.days, ok, tt.ok)
		}
	}
	if d, _ := DateFromDays(minDays); d.Format() != "0001-01-01" {
		t.Errorf("the first DATE is %s, want 0001-01-01", d.Format())
	}
	if d, _ := DateFromDays(maxDays); d.Format() != "9999-12-31" {
		t.Errorf("the last DATE is %s, want 9999-12-31", d.Format())
	}
}

func TestParseDate(t *testing.T) {
	tests := []struct {
		text, want string
	}{
		{"2026-01-15", "2026-01-15"},
		{"2024-02-29", "2024-02-29"},
		{"2000-02-29", "2000-02-29"},
		{"0001-01-01", "0001-01-01"},
		{"9999-12-31", "9999-12-31"},
		{"0000-12-31", "VALUE_OUT_OF_RANGE"},
		{"0000-02-29", "VALUE_OUT_OF_RANGE"},
		{"2026-02-29", "INVALID_VALUE"},
		{"1900-02-29", "INVALID_VALUE"},
		{"2026-02-30", "INVALID_VALUE"},
		{"2026-04-31", "INVALID_VALUE"},
		{"2026-13-01", "INVALID_VALUE"},
		{"2026-00-01", "INVALID_VALUE"},
		{"2026-01-00", "INVALID_VALUE"},
		{"", "INVALID_VALUE"},
		{"2026-01-1", "INVALID_VALUE"},
		{"2026-1-15", "INVALID_VALUE"},
		{"26-01-15", "INVALID_VALUE"},
		{"10000-01-01", "INVALID_VALUE"},
		{"2026/01/15", "INVALID_VALUE"},
		{"20260115", "INVALID_VALUE"},
		{" 2026-01-15", "INVALID_VALUE"},
		{"2026-01-15 ", "INVALID_VALUE"},
		{"2026-01-15T00:00:00Z", "INVALID_VALUE"},
		{"+2026-01-15", "INVALID_VALUE"},
	}
	for _, tt := range tests {
		got, err := ParseDate(tt.text)
		if isReason(tt.want) {
			if reason(err) != tt.want {
				t.Errorf("ParseDate(%q) = %s, %v, want %s", tt.text, got.Format(), err, tt.want)
			}
			continue
		}
		if err != nil || got.Format() != tt.want {
			t.Errorf("ParseDate(%q) = %s, %v, want %s", tt.text, got.Format(), err, tt.want)
		}
	}
}

func TestDateFromCivilFails(t *testing.T) {
	tests := []struct {
		y, m, d int64
		want    string
	}{
		{2026, 2, 29, "INVALID_VALUE"},
		{2026, 13, 1, "INVALID_VALUE"},
		{2026, 0, 1, "INVALID_VALUE"},
		{2026, 1, 0, "INVALID_VALUE"},
		{2026, 1, 32, "INVALID_VALUE"},
		{0, 1, 1, "VALUE_OUT_OF_RANGE"},
		{10000, 1, 1, "VALUE_OUT_OF_RANGE"},
		{-1, 1, 1, "VALUE_OUT_OF_RANGE"},
		{math.MaxInt64, 1, 1, "VALUE_OUT_OF_RANGE"},
		{math.MinInt64, 12, 31, "VALUE_OUT_OF_RANGE"},
	}
	for _, tt := range tests {
		if _, err := DateFromCivil(tt.y, tt.m, tt.d); reason(err) != tt.want {
			t.Errorf("DateFromCivil(%d, %d, %d) = %v, want %s", tt.y, tt.m, tt.d, err, tt.want)
		}
	}
}

func TestDateStart(t *testing.T) {
	tests := []struct {
		date, zone, want string
	}{
		{"2026-01-15", "", "2026-01-15T00:00:00Z"},
		{"2026-01-15", "Asia/Tokyo", "2026-01-14T15:00:00Z"},
		{"2026-07-15", "America/New_York", "2026-07-15T04:00:00Z"},
		// The clock of Sao Paulo skipped from 00:00 to 01:00 at the start of
		// daylight saving time. The day starts at 01:00.
		{"2018-11-04", "America/Sao_Paulo", "2018-11-04T03:00:00Z"},
		// The clock of Havana read 00:00 twice at the end of daylight
		// saving time. The day starts at the first.
		{"2024-11-03", "America/Havana", "2024-11-03T04:00:00Z"},
		// Apia skipped the day: it starts when the next day starts.
		{"2011-12-30", "Pacific/Apia", "2011-12-30T10:00:00Z"},
		{"0001-01-01", "America/New_York", "0001-01-01T04:56:02Z"},
		{"9999-12-31", "Asia/Tokyo", "9999-12-30T15:00:00Z"},
		{"9999-12-31", "", "9999-12-31T00:00:00Z"},
		{"0001-01-01", "", "0001-01-01T00:00:00Z"},
		{"0001-01-01", "Asia/Tokyo", "VALUE_OUT_OF_RANGE"},
	}
	for _, tt := range tests {
		d, err := ParseDate(tt.date)
		if err != nil {
			t.Fatal(err)
		}
		got, err := d.Start(zone(t, tt.zone))
		if isReason(tt.want) {
			if reason(err) != tt.want {
				t.Errorf("Start(%s, %q) = %s, %v, want %s", tt.date, tt.zone, got.Format(), err, tt.want)
			}
			continue
		}
		if err != nil || got.Micros() != micros(t, tt.want) {
			t.Errorf("Start(%s, %q) = %s, %v, want %s", tt.date, tt.zone, got.Format(), err, tt.want)
		}
	}
}
