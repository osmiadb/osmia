package timeval

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/tzdata/tzdatatest"
)

// sourceZones returns the offsets of every zone and link up to the year 2100,
// from the source files of the embedded time zone data, by name.
func sourceZones(t *testing.T) map[string]tzdatatest.Zone {
	t.Helper()
	s, err := tzdatatest.Load()
	if err != nil {
		t.Fatal(err)
	}
	zones := map[string]tzdatatest.Zone{}
	for _, name := range s.Names() {
		if zones[name], err = s.Zone(name, 2100); err != nil {
			t.Fatal(err)
		}
	}
	return zones
}

// TestTimestampAgreesWithTheSource finds the date of the instants at each
// change of the offset of each zone, and reads the times on its clock around
// each change.
// It compares the results with the offsets that the source files give.
func TestTimestampAgreesWithTheSource(t *testing.T) {
	for name, src := range sourceZones(t) {
		z := zone(t, name)
		before := src.Initial
		for _, c := range src.Changes {
			// The last microsecond before the change, and the change.
			for _, m := range []struct{ sec, micros, offset int64 }{
				{c.At - 1, 999_999, before},
				{c.At, 0, c.Offset},
			} {
				ts, _ := TimestampFromMicros(m.sec*microsPerSecond + m.micros)
				d, err := ts.Date(z)
				if want := floorDiv(m.sec+m.offset, secondsPerDay); err != nil || int64(d.Days()) != want {
					t.Errorf("%s: Date(%d) = %d, %v, want %d", name, ts.Micros(), d.Days(), err, want)
				}
			}
			// The times on the clock around the change, without an offset.
			low, high := c.At+min(before, c.Offset), c.At+max(before, c.Offset)
			for _, wall := range []int64{low - 1, low, (low + high) / 2, high - 1, high} {
				text := time.Unix(wall, 0).UTC().Format("2006-01-02T15:04:05") + ".25"
				got, err := ParseLocal(text, z)
				switch found := src.Instants(wall); len(found) {
				case 1:
					if err != nil || got.Micros() != found[0]*microsPerSecond+250_000 {
						t.Errorf("%s: ParseLocal(%q) = %d, %v, want %d", name, text, got.Micros(), err, found[0]*microsPerSecond+250_000)
					}
				default:
					if reason(err) != "INVALID_VALUE" {
						t.Errorf("%s: ParseLocal(%q) = %d, %v, want INVALID_VALUE: the clock reads it %d times", name, text, got.Micros(), err, len(found))
					}
				}
			}
			before = c.Offset
		}
	}
}

// TestDateStartAgreesWithTheSource finds the start of each day around each
// change of the offset of each zone, and compares it with the offsets that
// the source files give. The start is the first instant at which the clock
// reads 00:00:00 of the day. When the clock skips that time, the clock reads
// a time of a later day at the start, and of an earlier day one second
// before it.
func TestDateStartAgreesWithTheSource(t *testing.T) {
	for name, src := range sourceZones(t) {
		z := zone(t, name)
		before := src.Initial
		for _, c := range src.Changes {
			first := floorDiv(c.At+min(before, c.Offset), secondsPerDay)
			for days := first - 1; days <= first+1; days++ {
				d, ok := DateFromDays(days)
				if !ok {
					continue
				}
				start, err := d.Start(z)
				if err != nil {
					t.Errorf("%s: Start(%s) failed: %v", name, d.Format(), err)
					continue
				}
				sec := start.Micros() / microsPerSecond
				if found := src.Instants(days * secondsPerDay); len(found) > 0 {
					if sec != found[0] {
						t.Errorf("%s: Start(%s) = %s, want %s", name, d.Format(), start.Format(), time.Unix(found[0], 0).UTC().Format(time.RFC3339))
					}
					continue
				}
				after := floorDiv(sec+src.OffsetAt(sec), secondsPerDay)
				earlier := floorDiv(sec-1+src.OffsetAt(sec-1), secondsPerDay)
				if after < days || earlier >= days {
					t.Errorf("%s: Start(%s) = %s, whose day on the clock is %d, and %d one second before, want %d", name, d.Format(), start.Format(), after, earlier, days)
				}
			}
			before = c.Offset
		}
	}
}
