package tzdata

import (
	"math"
	"time"
)

// Occurrence says how often a wall clock reads a time.
type Occurrence uint8

// The occurrences.
const (
	// Once is a time that the clock reads at one instant.
	Once Occurrence = iota + 1
	// Skipped is a time that the clock jumps over when its offset grows,
	// such as at the start of daylight saving time.
	Skipped
	// Repeated is a time that the clock reads more than once because its
	// offset shrinks, such as at the end of daylight saving time.
	Repeated
)

// Resolution is the instants at which a wall clock reads a time.
type Resolution struct {
	Occurrence Occurrence
	// First is an instant in Unix seconds. For Once, it is the instant at
	// which the clock reads the time. For Skipped, it is the instant at
	// which the clock jumps over the time. For Repeated, it is the first
	// instant at which the clock reads the time.
	First int64
	// Last is the last instant at which the clock reads the time, in Unix
	// seconds. It is First, except for Repeated.
	Last int64
}

// window is longer than any offset from UTC. Every instant at which a wall
// clock reads a time is less than window seconds from the instant at which
// UTC reads that time.
const window = 30 * 60 * 60

// Resolve returns the instants at which the wall clock of loc reads wall.
// wall is the reading of the clock in seconds since 1970-01-01T00:00:00 on
// that clock: the Unix time of the instant at which UTC reads the same.
//
// Offsets and their changes are whole seconds, so a reading with a fraction
// of a second resolves as its whole second does, with the same fraction
// added to each instant.
func Resolve(loc *time.Location, wall int64) Resolution {
	r := Resolution{}
	found := 0
	jump := int64(0)
	// Visit each period of one offset that has an instant within window of
	// wall. The clock reads wall at wall-offset when that instant is in the
	// period. The first period starts at the first instant visited, which
	// is before every instant at which the clock reads wall.
	for start := wall - window; ; {
		end, offset := Period(loc, start)
		at := wall - offset
		switch {
		case start <= at && at < end:
			if found == 0 {
				r.First = at
			}
			r.Last = at
			found++
		case at < start && found == 0 && jump == 0:
			// The clock starts the period after wall: it jumped over
			// wall at the start of the period.
			jump = start
		}
		if end > wall+window {
			break
		}
		start = end
	}
	switch found {
	case 0:
		return Resolution{Occurrence: Skipped, First: jump, Last: jump}
	case 1:
		r.Occurrence = Once
	default:
		r.Occurrence = Repeated
	}
	return r
}

// Period returns the end of the period of one offset of loc that has the
// instant t, in Unix seconds, and its offset. A period with no end ends at
// math.MaxInt64.
//
// It does not return the start of the period: for the first period that
// the rule at the end of the data covers, Go gives the start that the rule
// gives, which can be before the last change of the data.
func Period(loc *time.Location, t int64) (end, offset int64) {
	tt := time.Unix(t, 0).In(loc)
	_, off := tt.Zone()
	_, e := tt.ZoneBounds()
	end = math.MaxInt64
	if !e.IsZero() {
		end = e.Unix()
	}
	if end <= t {
		// For the times that the rule at the end of the data covers, Go
		// ends the last period of a leap year 365 days after the year
		// starts in UTC: before the last day of the year. The offset is
		// right, and it lasts to the end of the year in UTC.
		end = time.Date(tt.UTC().Year()+1, time.January, 1, 0, 0, 0, 0, time.UTC).Unix()
	}
	return end, int64(off)
}
