package ids_test

import (
	"math"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
)

func TestEpochMicrosCutsTowardThePastAndRoundTrips(t *testing.T) {
	cases := []struct {
		t    time.Time
		want ids.EpochMicros
	}{
		{time.Unix(0, 0), 0},
		{time.Unix(1, 999), 1_000_000},
		{time.Unix(1, 1999), 1_000_001},
		{time.Unix(-1, 999_999_999), -1},
		{time.Unix(-1, 1), -1_000_000},
		{time.Date(2026, 12, 18, 1, 2, 3, 4000, time.FixedZone("x", 9*3600)), ids.EpochMicros(time.Date(2026, 12, 17, 16, 2, 3, 4000, time.UTC).UnixMicro())},
	}
	for _, c := range cases {
		got := ids.EpochMicrosOf(c.t)
		if got != c.want {
			t.Errorf("EpochMicrosOf(%v) = %d; want %d", c.t, got, c.want)
		}
		back := got.Time()
		if back.Location() != time.UTC || ids.EpochMicrosOf(back) != got || back.After(c.t) || c.t.Sub(back) >= time.Microsecond {
			t.Errorf("EpochMicros(%d).Time() = %v; want the time of %v cut to microseconds, in UTC", got, back, c.t)
		}
	}
}

func TestDurationMicrosCutsTowardZeroAndKeepsTheRange(t *testing.T) {
	for _, c := range []struct {
		d    time.Duration
		want ids.DurationMicros
	}{
		{0, 0},
		{1999 * time.Nanosecond, 1},
		{-1999 * time.Nanosecond, -1},
		{time.Hour, 3_600_000_000},
		{math.MaxInt64, math.MaxInt64 / 1000},
		{math.MinInt64, math.MinInt64 / 1000},
	} {
		got := ids.DurationMicrosOf(c.d)
		if got != c.want {
			t.Errorf("DurationMicrosOf(%v) = %d; want %d", c.d, got, c.want)
		}
		back, ok := got.Duration()
		if !ok || ids.DurationMicrosOf(back) != got {
			t.Errorf("DurationMicros(%d).Duration() = %v, %t; want a Duration of %d microseconds", got, back, ok, got)
		}
	}
	for _, m := range []ids.DurationMicros{math.MaxInt64/1000 + 1, math.MinInt64/1000 - 1, math.MaxInt64, math.MinInt64} {
		if d, ok := m.Duration(); ok {
			t.Errorf("DurationMicros(%d).Duration() = %v, true; want false outside the range of a Duration", m, d)
		}
	}
}

func TestEpochMicrosAddAndSubMoveByADuration(t *testing.T) {
	for _, c := range []struct {
		e ids.EpochMicros
		d ids.DurationMicros
	}{
		{0, 0},
		{1_000_000, 1},
		{-5, 7},
		{math.MaxInt64 - 3, 3},
		{math.MinInt64 + 3, -3},
	} {
		if got, want := c.e.Add(c.d), ids.EpochMicros(int64(c.e)+int64(c.d)); got != want {
			t.Errorf("EpochMicros(%d).Add(%d) = %d; want %d", c.e, c.d, got, want)
		}
		if got := c.e.Add(c.d).Sub(c.d); got != c.e {
			t.Errorf("EpochMicros(%d).Add(%d).Sub(%d) = %d; want %d", c.e, c.d, c.d, got, c.e)
		}
	}
}

func TestStampDelaySinceAndEpochMicrosStampAfter(t *testing.T) {
	delayCases := []struct {
		s    ids.Stamp
		at   ids.EpochMicros
		want ids.DurationMicros
	}{
		{100, 100, 0},
		{99, 100, 0},
		{105, 100, 5},
		{math.MaxInt64, math.MinInt64, math.MaxInt64},
		{0, math.MinInt64, math.MaxInt64},
		{1, math.MinInt64 + 1, math.MaxInt64},
	}
	for _, c := range delayCases {
		if got := c.s.DelaySince(c.at); got != c.want {
			t.Errorf("Stamp(%d).DelaySince(%d) = %d, want %d", c.s, c.at, got, c.want)
		}
	}

	addCases := []struct {
		e      ids.EpochMicros
		d      ids.DurationMicros
		want   ids.Stamp
		wantOK bool
	}{
		{100, 50, 150, true},
		{100, 0, 100, true},
		{100, -1, math.MaxInt64, false},
		{math.MinInt64, math.MaxInt64, -1, true},
		{math.MaxInt64 - 5, 5, math.MaxInt64, true},
		{math.MaxInt64 - 5, 6, math.MaxInt64, false},
	}
	for _, c := range addCases {
		got, ok := c.e.StampAfter(c.d)
		if got != c.want || ok != c.wantOK {
			t.Errorf("EpochMicros(%d).StampAfter(%d) = (%d, %v), want (%d, %v)", c.e, c.d, got, ok, c.want, c.wantOK)
		}
	}
}

func TestEpochMicrosDelaySince(t *testing.T) {
	cases := []struct {
		e    ids.EpochMicros
		at   ids.EpochMicros
		want ids.DurationMicros
	}{
		{100, 100, 0},
		{99, 100, 0},
		{105, 100, 5},
		{-10, -20, 10},
		{-20, -10, 0},
		{0, math.MaxInt64, 0},
		{math.MinInt64, math.MaxInt64, 0},
		{math.MinInt64, math.MinInt64, 0},
		{math.MinInt64 + 1, math.MinInt64, 1},
		{-1, math.MinInt64, math.MaxInt64},
		{0, math.MinInt64, math.MaxInt64},
		{1, math.MinInt64 + 1, math.MaxInt64},
		{math.MaxInt64, math.MinInt64, math.MaxInt64},
	}
	for _, c := range cases {
		if got := c.e.DelaySince(c.at); got != c.want {
			t.Errorf("EpochMicros(%d).DelaySince(%d) = %d, want %d", c.e, c.at, got, c.want)
		}
	}
}
