package timeval

import "testing"

// TestParseLegacyInterval checks that ParseInterval reads the space-separated
// word form of an interval and reports its form and range errors.
func TestParseLegacyInterval(t *testing.T) {
	tests := []struct {
		text string
		want int64
		// reason is the reason of the error, or "".
		reason string
	}{
		{"30 minutes", 30 * minute, ""},
		{"-1 day", -day, ""},
		{"1 day 2 hours 30 seconds", day + 2*hour + 30*second, ""},
		{"1 day 2 hours", day + 2*hour, ""},
		{"1.5 seconds", 1500 * ms, ""},
		{"-1 hour -30 minutes", -90 * minute, ""},
		{"0 seconds", 0, ""},
		{"1 days", day, ""},
		{"2 day", 2 * day, ""},
		{"1 hour", hour, ""},
		{"1 minute", minute, ""},
		{"1 second", second, ""},
		{"1 millisecond", ms, ""},
		{"3 milliseconds", 3 * ms, ""},
		{"1 microsecond", us, ""},
		{"7 microseconds", 7 * us, ""},
		{"007 seconds", 7 * second, ""},
		{"1.50 seconds", 1500 * ms, ""},
		{"0.5 days", 12 * hour, ""},
		{"0.000001 seconds", us, ""},
		{"1.000000000000000000000 seconds", second, ""},
		{"0.0000000000001 day", 0, "INVALID_VALUE"},
		{"0.0000000000005 day", 0, "INVALID_VALUE"},
		{"0.000000000003125 days", 0, "INVALID_VALUE"},
		{"0.0000000000125 day", 0, "INVALID_VALUE"},
		// 13 digits of a fraction of a day can be whole microseconds.
		{"0.0000000003125 days", 27 * us, ""},
		{"0.00000000125 day", 108 * us, ""},
		{"1 day -24 hours", 0, ""},
		{"-0 seconds", 0, ""},
		{"1  day   2 hours", day + 2*hour, ""},
		{"3652500 days", MaxIntervalMicros, ""},
		{"-3652500 days", -MaxIntervalMicros, ""},
		{"315576000000 seconds", MaxIntervalMicros, ""},
		{"-315576000000000000 microseconds", -MaxIntervalMicros, ""},
		{"3652500 days 1 microsecond -1 microsecond", MaxIntervalMicros, ""},
		// A term outside the range counts only through the sum.
		{"4000000 days -1000000 days", 3000000 * day, ""},
		{"9223372036854775807 microseconds -9223372036854775807 microseconds", 0, ""},
		{"-9223372036854775808 microseconds 9223372036854775807 microseconds", -us, ""},
		{"0000000000000000000000000001 microsecond", us, ""},
		// A fraction of a microsecond is not cut.
		{"0.0000005 seconds", 0, "INVALID_VALUE"},
		{"1.5 microseconds", 0, "INVALID_VALUE"},
		{"0.0005 milliseconds", 0, "INVALID_VALUE"},
		{"0.0000005 seconds 0.0000005 seconds", 0, "INVALID_VALUE"},
		// The range.
		{"3652500 days 1 microsecond", 0, "VALUE_OUT_OF_RANGE"},
		{"-3652500 days -1 microsecond", 0, "VALUE_OUT_OF_RANGE"},
		{"315576000000.000001 seconds", 0, "VALUE_OUT_OF_RANGE"},
		{"3652501 days", 0, "VALUE_OUT_OF_RANGE"},
		{"9223372036854775807 microseconds", 0, "VALUE_OUT_OF_RANGE"},
		{"-9223372036854775808 microseconds", 0, "VALUE_OUT_OF_RANGE"},
		{"9223372036854775808 microseconds", 0, "VALUE_OUT_OF_RANGE"},
		{"9223372036854775807 microseconds 9223372036854775807 microseconds", 0, "VALUE_OUT_OF_RANGE"},
		{"-9223372036854775808 microseconds -9223372036854775808 microseconds", 0, "VALUE_OUT_OF_RANGE"},
		{"106751992 days", 0, "VALUE_OUT_OF_RANGE"},
		{"99999999999999999999 microseconds", 0, "VALUE_OUT_OF_RANGE"},
		{"1e3 seconds", 0, "INVALID_VALUE"},
		// The form.
		{"", 0, "INVALID_VALUE"},
		{"30", 0, "INVALID_VALUE"},
		{"30 ", 0, "INVALID_VALUE"},
		{"minutes", 0, "INVALID_VALUE"},
		{"30minutes", 0, "INVALID_VALUE"},
		{" 30 minutes", 0, "INVALID_VALUE"},
		{"30 minutes ", 0, "INVALID_VALUE"},
		{"30 Minutes", 0, "INVALID_VALUE"},
		{"30 mins", 0, "INVALID_VALUE"},
		{"30 minutess", 0, "INVALID_VALUE"},
		{"1 month", 0, "INVALID_VALUE"},
		{"1 year", 0, "INVALID_VALUE"},
		{"1 week", 0, "INVALID_VALUE"},
		{"+30 minutes", 0, "INVALID_VALUE"},
		{"- 30 minutes", 0, "INVALID_VALUE"},
		{"--30 minutes", 0, "INVALID_VALUE"},
		{".5 seconds", 0, "INVALID_VALUE"},
		{"5. seconds", 0, "INVALID_VALUE"},
		{"1,000 seconds", 0, "INVALID_VALUE"},
		{"1 day, 2 hours", 0, "INVALID_VALUE"},
		{"1 day2 hours", 0, "INVALID_VALUE"},
		{"1\tday", 0, "INVALID_VALUE"},
		{"1 day\t2 hours", 0, "INVALID_VALUE"},
		{"01:30:00", 0, "INVALID_VALUE"},
		{"PT30M", 0, "INVALID_VALUE"},
	}
	for _, tt := range tests {
		got, err := ParseInterval(tt.text)
		if reason(err) != tt.reason || tt.reason == "" && got.Micros() != tt.want {
			t.Errorf("ParseInterval(%q) = %d, %v, want %d, %q", tt.text, got.Micros(), err, tt.want, tt.reason)
		}
	}
}
