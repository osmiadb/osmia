package timeval

import (
	"math"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
)

func TestTimestampRange(t *testing.T) {
	tests := []struct {
		micros int64
		ok     bool
	}{
		{micros(t, "0001-01-01T00:00:00Z"), true},
		{micros(t, "0001-01-01T00:00:00Z") - 1, false},
		{micros(t, "9999-12-31T23:59:59.999999Z"), true},
		{micros(t, "9999-12-31T23:59:59.999999Z") + 1, false},
		{0, true},
		{math.MinInt64, false},
		{math.MaxInt64, false},
	}
	for _, tt := range tests {
		ts, ok := TimestampFromMicros(tt.micros)
		if ok != tt.ok || ok && ts.Micros() != tt.micros {
			t.Errorf("TimestampFromMicros(%d) = %d, %v, want ok %v", tt.micros, ts.Micros(), ok, tt.ok)
		}
	}
}

func TestFormatTimestamp(t *testing.T) {
	tests := []struct {
		instant, want string
	}{
		{"2026-01-15T00:00:00Z", "2026-01-15T00:00:00.000000Z"},
		{"2026-01-15T09:00:00+09:00", "2026-01-15T00:00:00.000000Z"},
		{"2026-01-15T00:00:00.123456Z", "2026-01-15T00:00:00.123456Z"},
		{"1969-12-31T23:59:59.999999Z", "1969-12-31T23:59:59.999999Z"},
		{"0001-01-01T00:00:00Z", "0001-01-01T00:00:00.000000Z"},
		{"0099-03-01T00:00:00Z", "0099-03-01T00:00:00.000000Z"},
		{"9999-12-31T23:59:59.999999Z", "9999-12-31T23:59:59.999999Z"},
	}
	for _, tt := range tests {
		if got := timestamp(t, tt.instant).Format(); got != tt.want {
			t.Errorf("Format(%s) = %s, want %s", tt.instant, got, tt.want)
		}
	}
}

func TestParseTimestamp(t *testing.T) {
	tests := []struct {
		text string
		// want is the instant, or the reason of the error.
		want string
	}{
		{"2026-01-15T09:00:00+09:00", "2026-01-15T00:00:00Z"},
		{"2026-01-15T00:00:00Z", "2026-01-15T00:00:00Z"},
		{"2026-01-15 00:00:00Z", "2026-01-15T00:00:00Z"},
		{"2026-01-15T00:00:00-00:00", "2026-01-15T00:00:00Z"},
		{"2026-01-15T00:00:00+23:59", "2026-01-14T00:01:00Z"},
		{"2026-01-15T00:00:00-23:59", "2026-01-15T23:59:00Z"},
		{"2026-01-15T00:00:00.5Z", "2026-01-15T00:00:00.5Z"},
		{"2026-01-15T00:00:00.123456Z", "2026-01-15T00:00:00.123456Z"},
		// The digits after the 6th are cut, toward the past.
		{"2026-01-15T00:00:00.123456789Z", "2026-01-15T00:00:00.123456Z"},
		{"1969-12-31T23:59:59.9999999Z", "1969-12-31T23:59:59.999999Z"},
		{"2026-01-15T00:00:00.000000000Z", "2026-01-15T00:00:00Z"},
		// The text must have its offset.
		{"2026-01-15T00:00:00", "INVALID_VALUE"},
		{"2026-01-15T00:00:00.5", "INVALID_VALUE"},
		// The ends of the range.
		{"0001-01-01T00:00:00Z", "0001-01-01T00:00:00Z"},
		{"0000-12-31T23:59:59.999999Z", "VALUE_OUT_OF_RANGE"},
		{"0000-12-31T23:00:00-01:00", "0001-01-01T00:00:00Z"},
		{"0001-01-01T00:59:59+01:00", "VALUE_OUT_OF_RANGE"},
		{"9999-12-31T23:59:59.999999Z", "9999-12-31T23:59:59.999999Z"},
		{"9999-12-31T23:59:59.999999-00:01", "VALUE_OUT_OF_RANGE"},
		// The year has 4 digits.
		{"10000-01-01T08:59:59.999999+09:00", "INVALID_VALUE"},
		{"99999-12-31T23:59:59Z", "INVALID_VALUE"},
		{"09999-12-31T23:59:59Z", "INVALID_VALUE"},
		// The form.
		{"", "INVALID_VALUE"},
		{"2026-01-15", "INVALID_VALUE"},
		{"2026-01-15T", "INVALID_VALUE"},
		{"2026-01-15T00:00Z", "INVALID_VALUE"},
		{"2026-01-15t00:00:00Z", "INVALID_VALUE"},
		{"2026-01-15T00:00:00z", "INVALID_VALUE"},
		{"2026-01-15  00:00:00Z", "INVALID_VALUE"},
		{" 2026-01-15T00:00:00Z", "INVALID_VALUE"},
		{"2026-01-15T00:00:00Z ", "INVALID_VALUE"},
		{"2026-01-15T00:00:00ZZ", "INVALID_VALUE"},
		{"2026-1-15T00:00:00Z", "INVALID_VALUE"},
		{"2026/01/15T00:00:00Z", "INVALID_VALUE"},
		{"+2026-01-15T00:00:00Z", "INVALID_VALUE"},
		{"2026-01-15T00:00:00.Z", "INVALID_VALUE"},
		{"2026-01-15T00:00:00.1234567890Z", "INVALID_VALUE"},
		{"2026-01-15T00:00:00,5Z", "INVALID_VALUE"},
		{"2026-01-15T00:00:00+09", "INVALID_VALUE"},
		{"2026-01-15T00:00:00+0900", "INVALID_VALUE"},
		{"2026-01-15T00:00:00+09:00:00", "INVALID_VALUE"},
		{"2026-01-15T00:00:00+24:00", "INVALID_VALUE"},
		{"2026-01-15T00:00:00+09:60", "INVALID_VALUE"},
		{"2026-01-15T00:00:00 +09:00", "INVALID_VALUE"},
		{"2026-01-15T00:00:00UTC", "INVALID_VALUE"},
		{"2026-13-15T00:00:00Z", "INVALID_VALUE"},
		{"2026-00-15T00:00:00Z", "INVALID_VALUE"},
		{"2026-02-29T00:00:00Z", "INVALID_VALUE"},
		{"2024-02-29T00:00:00Z", "2024-02-29T00:00:00Z"},
		{"2026-04-31T00:00:00Z", "INVALID_VALUE"},
		{"2026-01-00T00:00:00Z", "INVALID_VALUE"},
		{"2026-01-15T24:00:00Z", "INVALID_VALUE"},
		{"2026-01-15T00:60:00Z", "INVALID_VALUE"},
		{"2026-01-15T23:59:60Z", "INVALID_VALUE"},
		{"2026-01-15T00:00:61Z", "INVALID_VALUE"},
		{"２０２６-01-15T00:00:00Z", "INVALID_VALUE"},
	}
	for _, tt := range tests {
		got, err := ParseTimestamp(tt.text)
		if isReason(tt.want) {
			if reason(err) != tt.want {
				t.Errorf("ParseTimestamp(%q) = %d, %v, want %s", tt.text, got.Micros(), err, tt.want)
			}
			continue
		}
		if err != nil || got.Micros() != micros(t, tt.want) {
			t.Errorf("ParseTimestamp(%q) = %d, %v, want %s", tt.text, got.Micros(), err, tt.want)
		}
	}
}

// TestParseTimestampReadsTheExamplesOfRFC3339 reads the examples of the
// specification of the text form.
func TestParseTimestampReadsTheExamplesOfRFC3339(t *testing.T) {
	data, err := os.ReadFile("testdata/rfc3339.txt")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSuffix(line, "\n")
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		text, want, ok := strings.Cut(line, "\t")
		if !ok {
			t.Fatalf("the line %q has no tab", line)
		}
		n++
		got, err := ParseTimestamp(text)
		if err != nil {
			if reason(err) != want {
				t.Errorf("ParseTimestamp(%q) failed with %v, want %s", text, err, want)
			}
			continue
		}
		if s := got.Format(); s != want {
			t.Errorf("ParseTimestamp(%q) = %s, want %s", text, s, want)
		}
	}
	if n != 5 {
		t.Fatalf("read %d examples, want 5", n)
	}
}

// TestFormatThenParseTimestamp checks that the text of an instant names the
// instant, for random instants and the ends of the range.
func TestFormatThenParseTimestamp(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	instants := []int64{minMicros, minMicros + 1, maxMicros - 1, maxMicros, -1, 0, 1}
	for range 2000 {
		instants = append(instants, minMicros+r.Int64N(maxMicros-minMicros+1))
	}
	for _, m := range instants {
		ts, _ := TimestampFromMicros(m)
		text := ts.Format()
		got, err := ParseTimestamp(text)
		if err != nil || got != ts {
			t.Errorf("ParseTimestamp(%q) = %d, %v, want %d", text, got.Micros(), err, m)
		}
	}
}

func TestTimestampFromUnix(t *testing.T) {
	tests := []struct {
		sec  int64
		nsec int32
		want string
	}{
		{0, 0, "1970-01-01T00:00:00Z"},
		{0, 999_999_999, "1970-01-01T00:00:00.999999Z"},
		{-1, 999_999_500, "1969-12-31T23:59:59.999999Z"},
		{-62135596800, 0, "0001-01-01T00:00:00Z"},
		{253402300799, 999_999_999, "9999-12-31T23:59:59.999999Z"},
		{-62135596801, 999_999_999, "VALUE_OUT_OF_RANGE"},
		{253402300800, 0, "VALUE_OUT_OF_RANGE"},
		{math.MinInt64, 0, "VALUE_OUT_OF_RANGE"},
		{0, -1, "INVALID_VALUE"},
		{0, 1_000_000_000, "INVALID_VALUE"},
	}
	for _, tt := range tests {
		got, err := TimestampFromUnix(tt.sec, tt.nsec)
		if isReason(tt.want) {
			if reason(err) != tt.want {
				t.Errorf("TimestampFromUnix(%d, %d) = %d, %v, want %s", tt.sec, tt.nsec, got.Micros(), err, tt.want)
			}
			continue
		}
		if err != nil || got.Micros() != micros(t, tt.want) {
			t.Errorf("TimestampFromUnix(%d, %d) = %d, %v, want %s", tt.sec, tt.nsec, got.Micros(), err, tt.want)
		}
		if sec, nsec := got.Unix(); sec != tt.sec || nsec != tt.nsec/1000*1000 {
			t.Errorf("Unix() of %s = %d, %d, want %d, %d", tt.want, sec, nsec, tt.sec, tt.nsec/1000*1000)
		}
	}
}

func TestTimestampDate(t *testing.T) {
	tests := []struct {
		instant, zone, want string
	}{
		{"2026-01-15T00:00:00Z", "", "2026-01-15"},
		{"2026-01-15T14:59:59.999999Z", "Asia/Tokyo", "2026-01-15"},
		{"2026-01-15T15:00:00Z", "Asia/Tokyo", "2026-01-16"},
		{"2026-01-15T04:59:59Z", "America/New_York", "2026-01-14"},
		{"1969-12-31T23:59:59.999999Z", "", "1969-12-31"},
		{"0001-01-01T00:00:00Z", "", "0001-01-01"},
		{"9999-12-31T23:59:59.999999Z", "", "9999-12-31"},
		{"0001-01-01T00:00:00Z", "Asia/Tokyo", "0001-01-01"},
		{"9999-12-31T23:59:59.999999Z", "America/New_York", "9999-12-31"},
		// The calendar uses the offset with its seconds: Monrovia was
		// -0:44:30, so 00:44:15Z was 23:59:45 of the day before.
		{"1950-06-02T00:44:15Z", "Africa/Monrovia", "1950-06-01"},
		{"1950-06-02T00:44:30Z", "Africa/Monrovia", "1950-06-02"},
		// The day that the clock of Apia skipped has no instant.
		{"2011-12-30T09:59:59Z", "Pacific/Apia", "2011-12-29"},
		{"2011-12-30T10:00:00Z", "Pacific/Apia", "2011-12-31"},
		{"0001-01-01T00:00:00Z", "America/New_York", "VALUE_OUT_OF_RANGE"},
		{"9999-12-31T15:00:00Z", "Asia/Tokyo", "VALUE_OUT_OF_RANGE"},
	}
	for _, tt := range tests {
		got, err := timestamp(t, tt.instant).Date(zone(t, tt.zone))
		if isReason(tt.want) {
			if reason(err) != tt.want {
				t.Errorf("Date(%s, %q) = %s, %v, want %s", tt.instant, tt.zone, got.Format(), err, tt.want)
			}
			continue
		}
		if err != nil || got.Format() != tt.want {
			t.Errorf("Date(%s, %q) = %s, %v, want %s", tt.instant, tt.zone, got.Format(), err, tt.want)
		}
	}
}

func TestLoadZone(t *testing.T) {
	z := zone(t, "Asia/Tokyo")
	if z != zone(t, "Asia/Tokyo") || z == zone(t, "Japan") || z == (Zone{}) {
		t.Error("Zones are equal with == only when they have the same name")
	}
	for _, name := range []string{"", "Local", "asia/tokyo", "Asia/Tokyo ", "Mars/Olympus_Mons", "+09:00"} {
		if _, err := LoadZone(name); reason(err) != "INVALID_VALUE" {
			t.Errorf("LoadZone(%q) = %v, want INVALID_VALUE", name, err)
		}
	}
}

func TestParseLocal(t *testing.T) {
	tests := []struct {
		text, zone string
		// want is the instant, or the reason of the error.
		want string
	}{
		{"2026-12-11 12:00", "Asia/Tokyo", "2026-12-11T03:00:00Z"},
		{" \t2026/1/5 9:00:00.5\r\n", "", "2026-01-05T09:00:00.5Z"},
		{"2026-1-5", "Asia/Tokyo", "2026-01-04T15:00:00Z"},
		{"2026-01-05t09:00Z", "Asia/Tokyo", "2026-01-05T09:00:00Z"},
		{"2026-01-05   09:00 z", "Asia/Tokyo", "2026-01-05T09:00:00Z"},
		{"2026-01-05T09:00+0900", "", "2026-01-05T00:00:00Z"},
		{"2026-01-05T09:00+09", "", "2026-01-05T00:00:00Z"},
		{"2026-01-05T09:00-09:30", "", "2026-01-05T18:30:00Z"},
		{"2026-01-05 09:00:00.123456789", "", "2026-01-05T09:00:00.123456Z"},
		// A text with an offset is the same instant in every zone.
		{"2026-01-05T09:00:00+09:00", "America/New_York", "2026-01-05T00:00:00Z"},
		// A time on the clock that it skips or reads twice.
		{"2024-03-10 02:30", "America/New_York", "INVALID_VALUE"},
		{"2024-11-03 01:30", "America/New_York", "INVALID_VALUE"},
		{"2024-11-03 01:30-04:00", "America/New_York", "2024-11-03T05:30:00Z"},
		{"2024-11-03 01:30-05:00", "America/New_York", "2024-11-03T06:30:00Z"},
		// A date alone is the start of the day: the first instant of a day
		// whose midnight the clock skips.
		{"2018-11-04", "America/Sao_Paulo", "2018-11-04T03:00:00Z"},
		{"2018-11-04 00:30", "America/Sao_Paulo", "INVALID_VALUE"},
		{"2024-03-10", "America/Havana", "2024-03-10T05:00:00Z"},
		// The local mean time of New York was -4:56:02.
		{"0001-01-01 00:00", "America/New_York", "0001-01-01T04:56:02Z"},
		// The ends of the range.
		{"0001-01-01", "", "0001-01-01T00:00:00Z"},
		{"0001-01-01", "Asia/Tokyo", "VALUE_OUT_OF_RANGE"},
		{"0000-12-31 23:00-01:00", "", "0001-01-01T00:00:00Z"},
		{"9999-12-31 23:59:59.999999", "Asia/Tokyo", "9999-12-31T14:59:59.999999Z"},
		{"9999-12-31 23:59:59.999999", "America/New_York", "VALUE_OUT_OF_RANGE"},
		{"2024-02-29", "", "2024-02-29T00:00:00Z"},
		// The form.
		{"", "", "INVALID_VALUE"},
		{" \t", "", "INVALID_VALUE"},
		{"2026/01-05", "", "INVALID_VALUE"},
		{"2026-01-05+09:00", "", "INVALID_VALUE"},
		{"2026-01-05 Z", "", "INVALID_VALUE"},
		{"2026-01-05T", "", "INVALID_VALUE"},
		{"26-01-05", "", "INVALID_VALUE"},
		{"01/05/2026", "", "INVALID_VALUE"},
		{"2026-01-05 09:00 PST", "", "INVALID_VALUE"},
		{"2026-01-05 9:00:60", "", "INVALID_VALUE"},
		{"2026-01-05 24:00", "", "INVALID_VALUE"},
		{"2026-01-05 9:0", "", "INVALID_VALUE"},
		{"2026-01-05 009:00", "", "INVALID_VALUE"},
		{"2026-01-05 09:00:00.", "", "INVALID_VALUE"},
		{"2026-01-05 09:00:00.1234567891", "", "INVALID_VALUE"},
		{"2026-01-05 09:00+24:00", "", "INVALID_VALUE"},
		{"2026-01-05 09:00+09:60", "", "INVALID_VALUE"},
		{"2026-01-05 09:00+9", "", "INVALID_VALUE"},
		{"2026-01-05 09:00Zx", "", "INVALID_VALUE"},
		{"2026-001-05", "", "INVALID_VALUE"},
		{"2026-13-05", "", "INVALID_VALUE"},
		{"2026-02-29", "", "INVALID_VALUE"},
		{"２０２６-01-05", "", "INVALID_VALUE"},
	}
	for _, tt := range tests {
		got, err := ParseLocal(tt.text, zone(t, tt.zone))
		if isReason(tt.want) {
			if reason(err) != tt.want {
				t.Errorf("ParseLocal(%q, %q) = %d, %v, want %s", tt.text, tt.zone, got.Micros(), err, tt.want)
			}
			continue
		}
		if err != nil || got.Micros() != micros(t, tt.want) {
			t.Errorf("ParseLocal(%q, %q) = %d, %v, want %s", tt.text, tt.zone, got.Micros(), err, tt.want)
		}
	}
}
