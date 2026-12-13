package timeval

import "testing"

// FuzzParseTimestamp checks that ParseTimestamp fails only with its reasons,
// and that the text of each instant that it reads names the same instant.
func FuzzParseTimestamp(f *testing.F) {
	for _, s := range []string{
		"2026-01-15T09:00:00+09:00", "2026-01-15 00:00:00.123456789Z",
		"2024-03-10T02:30:00", "0000-12-31T23:00:00-01:00", "1990-12-31T23:59:60Z", "",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		ts, err := ParseTimestamp(s)
		if err != nil {
			if !isReason(reason(err)) {
				t.Fatalf("ParseTimestamp(%q) failed with %v, not INVALID_VALUE or VALUE_OUT_OF_RANGE", s, err)
			}
			return
		}
		text := ts.Format()
		if got, err := ParseTimestamp(text); err != nil || got != ts {
			t.Fatalf("ParseTimestamp(%q) = %d, %v, want %d, the value of %q", text, got.Micros(), err, ts.Micros(), s)
		}
	})
}

// FuzzParseLocal checks that ParseLocal fails only with its reasons, that it
// reads each text with an offset that ParseTimestamp reads as the same
// instant in every zone, and that it reads the text of each instant as that
// instant.
func FuzzParseLocal(f *testing.F) {
	for _, s := range []string{
		"2026-01-15T09:00:00+09:00", " 2026/1/5 9:00 ", "2026-1-5", "2024-03-10T02:30:00",
		"2024-11-03 01:30", "0001-01-01", "9999-12-31 23:59:59.9999999-0100", "2026-01-15 t", "",
	} {
		f.Add(s, false)
		f.Add(s, true)
	}
	newYork := zone(f, "America/New_York")
	f.Fuzz(func(t *testing.T, s string, zoned bool) {
		z := Zone{}
		if zoned {
			z = newYork
		}
		ts, err := ParseLocal(s, z)
		if err != nil {
			if !isReason(reason(err)) {
				t.Fatalf("ParseLocal(%q) failed with %v, not INVALID_VALUE or VALUE_OUT_OF_RANGE", s, err)
			}
		} else if got, err := ParseLocal(ts.Format(), z); err != nil || got != ts {
			t.Fatalf("ParseLocal(%q) = %d, %v, want %d, the value of %q", ts.Format(), got.Micros(), err, ts.Micros(), s)
		}
		if strict, serr := ParseTimestamp(s); serr == nil && (err != nil || ts != strict) {
			t.Fatalf("ParseLocal(%q) = %d, %v, and ParseTimestamp reads %d", s, ts.Micros(), err, strict.Micros())
		}
	})
}

// FuzzParseDate checks that ParseDate fails only with its reasons, and that
// it reads only the text that Format writes.
func FuzzParseDate(f *testing.F) {
	for _, s := range []string{"2026-01-15", "2026-02-30", "0000-01-01", "9999-12-31", ""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		d, err := ParseDate(s)
		if err != nil {
			if !isReason(reason(err)) {
				t.Fatalf("ParseDate(%q) failed with %v, not INVALID_VALUE or VALUE_OUT_OF_RANGE", s, err)
			}
			return
		}
		if text := d.Format(); text != s {
			t.Fatalf("Format() of ParseDate(%q) = %q", s, text)
		}
	})
}

// FuzzParseInterval checks that ParseInterval fails only with its reasons,
// that each interval that it reads is in the range of INTERVAL, and that
// the text of each interval that it reads names the same interval.
func FuzzParseInterval(f *testing.F) {
	for _, s := range []string{
		"30 minutes", "-1 day", "1 day 2 hours 30 seconds", "1.5 seconds", "-1 hour -30 minutes",
		"0.0000000003125 days", "3652500 days", "9223372036854775807 microseconds", "0.0000005 seconds", "",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		i, err := ParseInterval(s)
		if err != nil {
			if !isReason(reason(err)) {
				t.Fatalf("ParseInterval(%q) failed with %v, not INVALID_VALUE or VALUE_OUT_OF_RANGE", s, err)
			}
			return
		}
		if i.Micros() < -MaxIntervalMicros || i.Micros() > MaxIntervalMicros {
			t.Fatalf("ParseInterval(%q) = %d, outside the range of INTERVAL", s, i.Micros())
		}
		text := i.Format()
		if got, err := ParseInterval(text); err != nil || got != i {
			t.Fatalf("ParseInterval(%q) = %d, %v, want %d, the value of %q", text, got.Micros(), err, i.Micros(), s)
		}
	})
}
