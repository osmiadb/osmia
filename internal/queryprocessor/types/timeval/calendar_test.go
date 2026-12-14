package timeval

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

func TestDateTrunc(t *testing.T) {
	tests := []struct {
		unit, instant, zone, want string
	}{
		{"year", "2026-08-15T12:34:56.789Z", "", "2026-01-01T00:00:00Z"},
		{"quarter", "2026-08-15T12:34:56.789Z", "", "2026-07-01T00:00:00Z"},
		{"month", "2026-08-15T12:34:56.789Z", "", "2026-08-01T00:00:00Z"},
		// 2026-08-15 is a Saturday, and its week starts on Monday the 10th.
		{"week", "2026-08-15T12:34:56.789Z", "", "2026-08-10T00:00:00Z"},
		{"week", "2026-08-10T00:00:00Z", "", "2026-08-10T00:00:00Z"},
		{"week", "2026-08-16T23:59:59Z", "", "2026-08-10T00:00:00Z"},
		{"day", "2026-08-15T12:34:56.789Z", "", "2026-08-15T00:00:00Z"},
		{"hour", "2026-08-15T12:34:56.789Z", "", "2026-08-15T12:00:00Z"},
		{"minute", "2026-08-15T12:34:56.789Z", "", "2026-08-15T12:34:00Z"},
		{"second", "2026-08-15T12:34:56.789Z", "", "2026-08-15T12:34:56Z"},
		{"second", "1969-12-31T23:59:59.5Z", "", "1969-12-31T23:59:59Z"},
		{"day", "1969-12-31T23:59:59.5Z", "", "1969-12-31T00:00:00Z"},
		// On the clock of Tokyo, 2026-12-31T20:00Z is 2027-01-01T05:00.
		{"year", "2026-12-31T20:00:00Z", "Asia/Tokyo", "2026-12-31T15:00:00Z"},
		{"hour", "2026-12-31T20:30:00Z", "Asia/Kathmandu", "2026-12-31T20:15:00Z"},
		// New York skips 02:00 to 03:00 on 2026-03-08, and reads 01:00 to
		// 02:00 twice on 2026-11-01: at -04:00, then at -05:00.
		{"hour", "2026-03-08T07:30:00Z", "America/New_York", "2026-03-08T07:00:00Z"},
		{"hour", "2026-11-01T05:30:00Z", "America/New_York", "2026-11-01T05:00:00Z"},
		{"hour", "2026-11-01T06:30:00Z", "America/New_York", "2026-11-01T06:00:00Z"},
		{"minute", "2026-11-01T05:30:30Z", "America/New_York", "2026-11-01T05:30:00Z"},
		{"minute", "2026-11-01T06:30:30Z", "America/New_York", "2026-11-01T06:30:00Z"},
		{"day", "2026-11-01T06:30:00Z", "America/New_York", "2026-11-01T04:00:00Z"},
		// Santiago skips 00:00 to 01:00 on 2026-09-06: the day starts at
		// 01:00 -03:00.
		{"day", "2026-09-06T12:00:00Z", "America/Santiago", "2026-09-06T04:00:00Z"},
		{"month", "2026-09-06T12:00:00Z", "America/Santiago", "2026-09-01T04:00:00Z"},
		// Havana skips 00:00 to 01:00 on 2026-03-08.
		{"week", "2026-03-10T12:00:00Z", "America/Havana", "2026-03-09T04:00:00Z"},
		{"day", "2026-03-08T12:00:00Z", "America/Havana", "2026-03-08T05:00:00Z"},
	}
	for _, tt := range tests {
		u, err := ParseTruncUnit(tt.unit)
		if err != nil {
			t.Fatal(err)
		}
		got, err := DateTrunc(u, timestamp(t, tt.instant), zone(t, tt.zone))
		if err != nil {
			t.Errorf("DateTrunc(%s, %s, %q): %v", tt.unit, tt.instant, tt.zone, err)
			continue
		}
		if got.Micros() != micros(t, tt.want) {
			t.Errorf("DateTrunc(%s, %s, %q) = %s, want %s", tt.unit, tt.instant, tt.zone, got.Format(), tt.want)
		}
	}
}

// The start of a unit outside the range of TIMESTAMP fails with
// VALUE_OUT_OF_RANGE.
func TestDateTruncOutOfRange(t *testing.T) {
	tests := []struct {
		unit, instant, zone, want string
	}{
		// In Tokyo, the first instant reads 0001-01-01T09:18:59, and the
		// day starts before the range.
		{"day", "0001-01-01T00:00:00Z", "Asia/Tokyo", "VALUE_OUT_OF_RANGE"},
		{"hour", "0001-01-01T00:00:00Z", "Asia/Tokyo", "VALUE_OUT_OF_RANGE"},
		{"minute", "0001-01-01T00:00:00Z", "Asia/Tokyo", "VALUE_OUT_OF_RANGE"},
		{"second", "0001-01-01T00:00:00Z", "Asia/Tokyo", ""},
		{"hour", "0001-01-01T00:41:01Z", "Asia/Tokyo", ""},
		// In New York, the first instant reads 0000-12-31T19:03:58.
		{"year", "0001-01-01T00:00:00Z", "America/New_York", "VALUE_OUT_OF_RANGE"},
		{"year", "0001-01-01T00:00:00Z", "", ""},
		// 0001-01-01 is a Monday.
		{"week", "0001-01-03T00:00:00Z", "", ""},
		{"year", "9999-12-31T23:59:59.999999Z", "Asia/Tokyo", ""},
		{"year", "9999-12-31T23:59:59.999999Z", "", ""},
	}
	for _, tt := range tests {
		u, _ := ParseTruncUnit(tt.unit)
		_, err := DateTrunc(u, timestamp(t, tt.instant), zone(t, tt.zone))
		if got := reason(err); got != tt.want {
			t.Errorf("DateTrunc(%s, %s, %q) fails with %q, want %q", tt.unit, tt.instant, tt.zone, got, tt.want)
		}
	}
}

// DateTrunc agrees with the calendar of package time: the result reads the
// start of the unit on the clock of the zone, it is not after the instant,
// and no later instant up to the instant reads an earlier start. Where the
// clock reads the start once, the result is that instant.
func TestDateTruncAgreesWithPackageTime(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 803))
	zones := []string{"", "Asia/Tokyo", "America/New_York", "Europe/London", "Australia/Lord_Howe", "America/Santiago", "Asia/Kathmandu", "Pacific/Apia"}
	units := []string{"year", "quarter", "month", "week", "day", "hour", "minute", "second"}
	lo, hi := micros(t, "1900-01-01T00:00:00Z"), micros(t, "2100-01-01T00:00:00Z")
	for range 20_000 {
		name := zones[r.IntN(len(zones))]
		z := zone(t, name)
		loc := time.UTC
		if z.loc != nil {
			loc = z.loc
		}
		unit := units[r.IntN(len(units))]
		u, _ := ParseTruncUnit(unit)
		ts, _ := TimestampFromMicros(lo + r.Int64N(hi-lo))
		got, err := DateTrunc(u, ts, z)
		if err != nil {
			t.Fatalf("DateTrunc(%s, %d, %q): %v", unit, ts.Micros(), name, err)
		}
		at := time.UnixMicro(ts.Micros()).In(loc)
		want := goStart(unit, at)
		if got.Micros() > ts.Micros() {
			t.Fatalf("DateTrunc(%s, %s, %q) = %s, after the instant", unit, at, name, time.UnixMicro(got.Micros()).In(loc))
		}
		g := time.UnixMicro(got.Micros()).In(loc)
		if !sameWall(g, want) && !skipped(loc, want) {
			t.Fatalf("DateTrunc(%s, %s, %q) = %s, which does not read %s", unit, at, name, g, want.Format("2006-01-02T15:04:05"))
		}
	}
}

// goStart returns the start of the unit that has at, as a reading of the
// clock of at.
func goStart(unit string, at time.Time) time.Time {
	y, m, d := at.Date()
	switch unit {
	case "year":
		return time.Date(y, 1, 1, 0, 0, 0, 0, time.UTC)
	case "quarter":
		return time.Date(y, (m-1)/3*3+1, 1, 0, 0, 0, 0, time.UTC)
	case "month":
		return time.Date(y, m, 1, 0, 0, 0, 0, time.UTC)
	case "week":
		back := (int(at.Weekday()) + 6) % 7
		return time.Date(y, m, d-back, 0, 0, 0, 0, time.UTC)
	case "day":
		return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	case "hour":
		return time.Date(y, m, d, at.Hour(), 0, 0, 0, time.UTC)
	case "minute":
		return time.Date(y, m, d, at.Hour(), at.Minute(), 0, 0, time.UTC)
	}
	return time.Date(y, m, d, at.Hour(), at.Minute(), at.Second(), 0, time.UTC)
}

// sameWall reports whether the clock of g reads want, a reading in UTC.
func sameWall(g, want time.Time) bool {
	y, m, d := g.Date()
	return time.Date(y, m, d, g.Hour(), g.Minute(), g.Second(), g.Nanosecond(), time.UTC).Equal(want)
}

// skipped reports whether the clock of loc never reads want, a reading in
// UTC.
func skipped(loc *time.Location, want time.Time) bool {
	y, m, d := want.Date()
	return !sameWall(time.Date(y, m, d, want.Hour(), want.Minute(), want.Second(), 0, loc), want)
}

func TestDatePart(t *testing.T) {
	tests := []struct {
		unit, instant, zone string
		want                int64
	}{
		{"year", "2026-08-15T12:34:56.789Z", "", 2026},
		{"quarter", "2026-08-15T12:34:56.789Z", "", 3},
		{"month", "2026-08-15T12:34:56.789Z", "", 8},
		{"day", "2026-08-15T12:34:56.789Z", "", 15},
		{"hour", "2026-08-15T12:34:56.789Z", "", 12},
		{"minute", "2026-08-15T12:34:56.789Z", "", 34},
		{"second", "2026-08-15T12:34:56.789Z", "", 56},
		{"dow", "2026-08-15T12:34:56.789Z", "", 6},
		{"dow", "2026-08-16T12:00:00Z", "", 7},
		{"dow", "2026-08-17T12:00:00Z", "", 1},
		{"dow", "1970-01-01T00:00:00Z", "", 4},
		{"dow", "1969-12-28T00:00:00Z", "", 7},
		{"dow", "0001-01-01T00:00:00Z", "", 1},
		{"second", "1969-12-31T23:59:59.5Z", "", 59},
		{"hour", "2026-08-15T12:34:56Z", "Asia/Tokyo", 21},
		{"day", "2026-08-15T20:00:00Z", "Asia/Tokyo", 16},
		{"minute", "2026-08-15T12:34:56Z", "Asia/Kathmandu", 19},
		{"year", "0001-01-01T00:00:00Z", "America/New_York", 0},
		{"year", "9999-12-31T23:59:59Z", "Asia/Tokyo", 10000},
	}
	for _, tt := range tests {
		u, err := ParsePartUnit(tt.unit)
		if err != nil {
			t.Fatal(err)
		}
		if got := DatePart(u, timestamp(t, tt.instant), zone(t, tt.zone)); got != tt.want {
			t.Errorf("DatePart(%s, %s, %q) = %d, want %d", tt.unit, tt.instant, tt.zone, got, tt.want)
		}
	}
}

func TestUnitNames(t *testing.T) {
	for _, name := range []string{"dow", "Year", "YEAR", "years", "", "millisecond"} {
		if _, err := ParseTruncUnit(name); reason(err) != "INVALID_VALUE" {
			t.Errorf("ParseTruncUnit(%q) fails with %q, want INVALID_VALUE", name, reason(err))
		}
	}
	for _, name := range []string{"week", "Year", "", "epoch"} {
		if _, err := ParsePartUnit(name); reason(err) != "INVALID_VALUE" {
			t.Errorf("ParsePartUnit(%q) fails with %q, want INVALID_VALUE", name, reason(err))
		}
	}
}

func TestTimeBucket(t *testing.T) {
	epoch := Timestamp{}
	minTS, maxTS := Timestamp{micros: minMicros}, Timestamp{micros: maxMicros}
	longest := Interval{micros: MaxIntervalMicros}
	tests := []struct {
		width   int64
		instant Timestamp
		origin  Timestamp
		want    int64
		reason  string
	}{
		{width: 15 * 60 * microsPerSecond, instant: timestamp(t, "2026-08-15T12:34:56Z"), origin: epoch, want: micros(t, "2026-08-15T12:30:00Z")},
		{width: 15 * 60 * microsPerSecond, instant: timestamp(t, "2026-08-15T12:30:00Z"), origin: epoch, want: micros(t, "2026-08-15T12:30:00Z")},
		// Before the origin, the bucket starts at a multiple below.
		{width: 15 * 60 * microsPerSecond, instant: timestamp(t, "1969-12-31T23:59:59.999999Z"), origin: epoch, want: micros(t, "1969-12-31T23:45:00Z")},
		{width: 7 * microsPerDay, instant: timestamp(t, "2026-08-15T12:00:00Z"), origin: timestamp(t, "2026-08-10T00:00:00Z"), want: micros(t, "2026-08-10T00:00:00Z")},
		{width: 7 * microsPerDay, instant: timestamp(t, "2026-08-09T12:00:00Z"), origin: timestamp(t, "2026-08-10T00:00:00Z"), want: micros(t, "2026-08-03T00:00:00Z")},
		{width: 1, instant: maxTS, origin: minTS, want: maxMicros},
		// The longest width is longer than the range of TIMESTAMP.
		{width: longest.micros, instant: maxTS, origin: minTS, want: minMicros},
		{width: longest.micros / 2, instant: maxTS, origin: minTS, want: minMicros + longest.micros/2},
		{width: longest.micros, instant: minTS, origin: maxTS, reason: "VALUE_OUT_OF_RANGE"},
		{width: longest.micros, instant: maxTS, origin: maxTS, want: maxMicros},
		{width: longest.micros, instant: minTS, origin: minTS, want: minMicros},
		{width: 3 * microsPerSecond, instant: minTS, origin: Timestamp{micros: 1}, reason: "VALUE_OUT_OF_RANGE"},
		{width: 0, instant: epoch, origin: epoch, reason: "INVALID_VALUE"},
		{width: -1, instant: epoch, origin: epoch, reason: "INVALID_VALUE"},
	}
	for _, tt := range tests {
		got, err := TimeBucket(Interval{micros: tt.width}, tt.instant, tt.origin)
		if reason(err) != tt.reason || err == nil && got.Micros() != tt.want {
			t.Errorf("TimeBucket(%d, %d, %d) = %d, %q, want %d, %q", tt.width, tt.instant.Micros(), tt.origin.Micros(), got.Micros(), reason(err), tt.want, tt.reason)
		}
	}
}

// TimeBucket returns origin + k*width, not after the instant, with the
// instant less than one width after it, for any instants and widths of
// their ranges.
func TestTimeBucketIsTheFloorOfTheMultiples(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 803))
	for range 100_000 {
		ts := Timestamp{micros: minMicros + r.Int64N(maxMicros-minMicros+1)}
		origin := Timestamp{micros: minMicros + r.Int64N(maxMicros-minMicros+1)}
		w := 1 + r.Int64N(MaxIntervalMicros)
		if r.IntN(2) == 0 {
			w = 1 + r.Int64N(microsPerDay)
		}
		got, err := TimeBucket(Interval{micros: w}, ts, origin)
		if err != nil {
			continue
		}
		g := got.Micros()
		if g > ts.Micros() || ts.Micros()-g >= w || (g-origin.Micros())%w != 0 {
			t.Fatalf("TimeBucket(%d, %d, %d) = %d", w, ts.Micros(), origin.Micros(), g)
		}
	}
}

func TestDateTruncDate(t *testing.T) {
	tests := []struct {
		unit, date, want string
	}{
		{"year", "2026-08-15", "2026-01-01"},
		{"quarter", "2026-08-15", "2026-07-01"},
		{"month", "2026-08-15", "2026-08-01"},
		// 2026-08-15 is a Saturday.
		{"week", "2026-08-15", "2026-08-10"},
		{"week", "2026-08-10", "2026-08-10"},
		{"week", "2026-01-01", "2025-12-29"},
		// 0001-01-01 is a Monday, so no unit starts before it.
		{"week", "0001-01-07", "0001-01-01"},
		{"year", "0001-12-31", "0001-01-01"},
		{"month", "9999-12-31", "9999-12-01"},
	}
	for _, tt := range tests {
		u, err := ParseDateTruncUnit(tt.unit)
		if err != nil {
			t.Fatal(err)
		}
		if got := DateTruncDate(u, date(t, tt.date)); got.Format() != tt.want {
			t.Errorf("DateTruncDate(%s, %s) = %s, want %s", tt.unit, tt.date, got.Format(), tt.want)
		}
	}
	for _, name := range []string{"day", "hour", "minute", "second", "dow", "Year", ""} {
		if _, err := ParseDateTruncUnit(name); reason(err) != "INVALID_VALUE" {
			t.Errorf("ParseDateTruncUnit(%q) = %v, want INVALID_VALUE", name, err)
		}
	}
}

func TestDatePartDate(t *testing.T) {
	tests := []struct {
		unit, date string
		want       int64
	}{
		{"year", "2026-08-15", 2026},
		{"quarter", "2026-08-15", 3},
		{"month", "2026-08-15", 8},
		{"day", "2026-08-15", 15},
		{"dow", "2026-08-15", 6},
		{"dow", "2026-08-16", 7},
		{"dow", "2026-08-17", 1},
		{"dow", "0001-01-01", 1},
		{"year", "9999-12-31", 9999},
	}
	for _, tt := range tests {
		u, err := ParseDatePartUnit(tt.unit)
		if err != nil {
			t.Fatal(err)
		}
		if got := DatePartDate(u, date(t, tt.date)); got != tt.want {
			t.Errorf("DatePartDate(%s, %s) = %d, want %d", tt.unit, tt.date, got, tt.want)
		}
	}
	for _, name := range []string{"week", "hour", "minute", "second", "DOW", ""} {
		if _, err := ParseDatePartUnit(name); reason(err) != "INVALID_VALUE" {
			t.Errorf("ParseDatePartUnit(%q) = %v, want INVALID_VALUE", name, err)
		}
	}
}

func TestAddMonths(t *testing.T) {
	tests := []struct {
		date   string
		months int64
		// want is the date, or the reason of the error.
		want string
	}{
		{"2026-01-15", 1, "2026-02-15"},
		{"2026-01-31", 1, "2026-02-28"},
		{"2024-01-31", 1, "2024-02-29"},
		{"2026-03-31", -1, "2026-02-28"},
		{"2026-05-31", 1, "2026-06-30"},
		{"2026-01-15", -13, "2024-12-15"},
		{"2026-01-15", 0, "2026-01-15"},
		{"2026-12-15", 1, "2027-01-15"},
		{"9999-12-31", 0, "9999-12-31"},
		{"9999-11-30", 1, "9999-12-30"},
		{"9999-12-01", 1, "VALUE_OUT_OF_RANGE"},
		{"0001-01-31", -1, "VALUE_OUT_OF_RANGE"},
		{"0001-02-28", -1, "0001-01-28"},
		{"0001-01-01", 9999*12 - 1, "9999-12-01"},
		{"0001-01-01", 9999 * 12, "VALUE_OUT_OF_RANGE"},
		{"2026-01-15", math.MaxInt64, "VALUE_OUT_OF_RANGE"},
		{"2026-01-15", math.MinInt64, "VALUE_OUT_OF_RANGE"},
	}
	for _, tt := range tests {
		got, err := AddMonths(date(t, tt.date), tt.months)
		if isReason(tt.want) {
			if reason(err) != tt.want {
				t.Errorf("AddMonths(%s, %d) = %s, %v, want %s", tt.date, tt.months, got.Format(), err, tt.want)
			}
			continue
		}
		if err != nil || got.Format() != tt.want {
			t.Errorf("AddMonths(%s, %d) = %s, %v, want %s", tt.date, tt.months, got.Format(), err, tt.want)
		}
	}
}

// NextStart gives the values of DateTrunc in order: for each zone and
// unit, the starts from the start of a unit over a range are the distinct
// values of DateTrunc of the instants of the range, one minute apart, in
// order. Days of 23 and 25 hours, an hour that the clock reads twice, a
// zone that moves its clock by 30 minutes, a zone of an offset of 45
// minutes that moves its clock by an hour, a day that the calendar of a
// zone skips, and the end of the range of TIMESTAMP are all in the ranges.
// Where the clock moves back by less than an hour, it reads a part of an
// hour twice, and DateTrunc gives the start of that hour again there:
// NextStart gives that start once.
func TestNextStartIsTheNextValueOfDateTrunc(t *testing.T) {
	minute := Interval{micros: 60 * microsPerSecond}
	for _, tt := range []struct {
		zone     string
		from, to string
		units    []Unit
	}{
		{"", "2026-01-30T00:00:00Z", "2026-03-03T00:00:00Z", []Unit{UnitMinute, UnitHour, UnitDay, UnitWeek, UnitMonth}},
		{"America/New_York", "2026-03-06T00:00:00Z", "2026-03-10T00:00:00Z", []Unit{UnitMinute, UnitHour, UnitDay}},
		{"America/New_York", "2026-10-30T00:00:00Z", "2026-11-03T00:00:00Z", []Unit{UnitMinute, UnitHour, UnitDay}},
		{"Australia/Lord_Howe", "2026-04-03T00:00:00Z", "2026-04-06T00:00:00Z", []Unit{UnitMinute, UnitHour, UnitDay}},
		{"Australia/Lord_Howe", "2026-10-02T00:00:00Z", "2026-10-05T00:00:00Z", []Unit{UnitMinute, UnitHour, UnitDay}},
		{"America/Santiago", "2026-09-04T00:00:00Z", "2026-09-08T00:00:00Z", []Unit{UnitHour, UnitDay}},
		{"Pacific/Apia", "2011-12-28T00:00:00Z", "2012-01-02T00:00:00Z", []Unit{UnitHour, UnitDay, UnitWeek}},
		{"Asia/Kathmandu", "2026-12-30T00:00:00Z", "2027-01-02T00:00:00Z", []Unit{UnitMinute, UnitHour, UnitDay, UnitMonth, UnitQuarter, UnitYear}},
		{"Pacific/Chatham", "2026-09-25T00:00:00Z", "2026-09-28T00:00:00Z", []Unit{UnitMinute, UnitHour, UnitDay}},
		{"Pacific/Chatham", "2026-04-03T00:00:00Z", "2026-04-06T00:00:00Z", []Unit{UnitMinute, UnitHour, UnitDay}},
		{"Asia/Tokyo", "9999-12-25T00:00:00Z", "9999-12-31T23:59:00Z", []Unit{UnitHour, UnitDay, UnitWeek, UnitMonth, UnitQuarter, UnitYear}},
		{"America/New_York", "9999-12-25T00:00:00Z", "9999-12-31T23:59:00Z", []Unit{UnitHour, UnitDay, UnitMonth}},
	} {
		z := zone(t, tt.zone)
		from, to := timestamp(t, tt.from), timestamp(t, tt.to)
		for _, u := range tt.units {
			var starts []int64
			for at := from; at.micros < to.micros; at, _ = at.Add(minute) {
				b, err := DateTrunc(u, at, z)
				if err != nil {
					t.Fatal(err)
				}
				starts = append(starts, b.micros)
			}
			slices.Sort(starts)
			want := slices.Compact(starts)
			var got []int64
			for cur, ok := (Timestamp{micros: want[0]}), true; ok && cur.micros < to.micros && len(got) <= len(want); cur, ok = NextStart(u, cur, z) {
				got = append(got, cur.micros)
			}
			if !slices.Equal(got, want) {
				t.Errorf("the starts of the unit %d in %q from %s = %v, want %v", u, tt.zone, tt.from, got, want)
			}
		}
	}
}

// NextStart is false after the last start in the range of TIMESTAMP.
func TestNextStartAtTheEndOfTheRange(t *testing.T) {
	for _, tt := range []struct {
		unit       Unit
		zone, from string
	}{
		{UnitSecond, "", "9999-12-31T23:59:59Z"},
		{UnitMinute, "", "9999-12-31T23:59:00Z"},
		{UnitHour, "Asia/Kathmandu", "9999-12-31T23:15:00Z"},
		{UnitDay, "", "9999-12-31T00:00:00Z"},
		{UnitDay, "Asia/Tokyo", "9999-12-31T15:00:00Z"},
		{UnitYear, "America/New_York", "9999-01-01T05:00:00Z"},
	} {
		if n, ok := NextStart(tt.unit, timestamp(t, tt.from), zone(t, tt.zone)); ok {
			t.Errorf("NextStart(%d, %s, %q) = %s, want none", tt.unit, tt.from, tt.zone, n.Format())
		}
	}
}
