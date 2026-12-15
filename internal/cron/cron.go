// Package cron parses the 5-field cron expressions of a Schedule and finds
// the instants that they name in a time zone.
//
// A Schedule holds each field as a bitmask. A search for the next matching
// wall time jumps from one set bit to the next with bits.TrailingZeros,
// from the month to the day, the hour, and the minute, so it visits at most
// a few calendar months for each year it crosses. The day of the month and
// the day of the week are never both restricted, so one mask of the days of
// a month holds both: the days that the day-of-month field allows, and on
// which the day of the week is one that the day-of-week field allows.
//
// The instants come from the wall times of the zone. The package walks the
// periods of one offset of the zone (tzdata.Period). In a period that
// starts at s and ends at e with the offset off, the wall clock reads each
// wall time w in [s+off, e+off) at the instant w-off. A wall time that an
// earlier period read is not scheduled again: when the offset shrinks at s,
// the period schedules only the wall times from the end wall time of the
// period before it. When the offset grows at s, the clock skips the wall
// times between the two offsets, and each matching wall time of them is
// scheduled at s, the instant right after the jump. Two wall times that
// fall on one instant count as one scheduled instant.
//
// Advance counts the matching wall times of a period with popcounts: the
// whole years by the kind of the year (the day of the week of 1 January,
// and whether it is a leap year), and the parts of the first and the last
// year by the months, the days, and the hours before a wall time. Its cost
// grows with the number of years and of periods, not of minutes.
//
// Every instant lies from 0001-01-01T00:00:00Z to 9999-12-31T23:59:59Z, the
// range of a TIMESTAMP.
package cron

import (
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/tzdata"
)

// The range of the instants, in Unix seconds.
const (
	minSec int64 = -62135596800 // 0001-01-01T00:00:00Z
	maxSec int64 = 253402300799 // 9999-12-31T23:59:59Z
)

// window is longer than any offset of a zone from UTC, and than any change
// of an offset. A walk of the periods starts window seconds before the
// first instant that it looks for, so that it knows the offset before every
// period that can schedule that instant.
const window = 30 * 60 * 60

// The years of the wall times that a search visits. A wall time differs
// from its instant by less than window, so the years one past the range of
// the instants hold every wall time of an instant in that range.
const (
	minWallYear = 0
	maxWallYear = 10000
)

// Schedule is a parsed cron expression and the zone in which it reads the
// wall clock. The zero Schedule is not valid; Parse makes one.
type Schedule struct {
	minute uint64 // bits 0 to 59
	hour   uint32 // bits 0 to 23
	dom    uint32 // bits 1 to 31
	month  uint16 // bits 1 to 12
	dow    uint8  // bits 0 to 6, 0 for Sunday
	loc    *time.Location
	// cum holds, for each kind of year (yearKind), the number of the
	// matching days of the months before each month: cum[k][i] counts the
	// months 1 to i, so cum[k][12] counts the whole year.
	cum [14][13]uint16
}

// field is one field of a cron expression.
type field struct {
	name     string
	min, max int
}

var fields = [5]field{
	{"minute", 0, 59},
	{"hour", 0, 23},
	{"day-of-month", 1, 31},
	{"month", 1, 12},
	{"day-of-week", 0, 6},
}

// Parse reads the 5-field cron expression expr in the zone of the IANA name
// tzName. It fails with INVALID_VALUE when expr does not follow the grammar,
// restricts both the day of the month and the day of the week, or names no
// date, and when the embedded time zone data has no zone of that name.
func Parse(expr, tzName string) (Schedule, error) {
	parts := strings.FieldsFunc(expr, func(r rune) bool { return r == ' ' || r == '\t' })
	if len(parts) != len(fields) {
		return Schedule{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the cron expression has %d fields, want 5: minute, hour, day of month, month, and day of week, separated by spaces", len(parts)))
	}
	var masks [5]uint64
	for i, p := range parts {
		m, err := parseField(p, fields[i])
		if err != nil {
			return Schedule{}, err
		}
		masks[i] = m
	}
	if parts[2] != "*" && parts[4] != "*" {
		return Schedule{}, dberr.New(reasons.InvalidValue, "the cron expression restricts both the day of month and the day of week; write * in one of them")
	}
	loc, ok := tzdata.LoadLocation(tzName)
	if !ok {
		return Schedule{}, dberr.New(reasons.InvalidValue, "the time zone of the Schedule is not a name of the IANA Time Zone Database that the server has; a name is case-sensitive, such as Asia/Tokyo")
	}
	s := Schedule{
		minute: masks[0],
		hour:   uint32(masks[1]),
		dom:    uint32(masks[2]),
		month:  uint16(masks[3]),
		dow:    uint8(masks[4]),
		loc:    loc,
	}
	// 2000 is a leap year, and the 28 years from it have every kind of year.
	found := 0
	var seen [14]bool
	for y := int64(2000); found < len(seen); y++ {
		k := yearKind(y)
		if seen[k] {
			continue
		}
		seen[k] = true
		found++
		for m := 1; m <= 12; m++ {
			s.cum[k][m] = s.cum[k][m-1]
			if s.month>>m&1 != 0 {
				s.cum[k][m] += uint16(bits.OnesCount32(s.days(y, m)))
			}
		}
	}
	if s.cum[yearKind(2000)][12] == 0 {
		// A leap year has every date of every other year.
		return Schedule{}, dberr.New(reasons.InvalidValue, "the cron expression names no date: no month that it allows has a day of month that it allows")
	}
	return s, nil
}

// parseField reads one field: a list of items separated by commas. An item
// is *, a number, a range a-b, or one of these two with a step: */n, a-b/n.
func parseField(text string, f field) (uint64, error) {
	var mask uint64
	for item := range strings.SplitSeq(text, ",") {
		if item == "" {
			//msgcheck:allow the name of the field comes from the constant list of the fields
			return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the %s field of the cron expression has an empty item in its list", f.name))
		}
		rng, stepText, hasStep := strings.Cut(item, "/")
		lo, hi := f.min, f.max
		if rng != "*" {
			a, b, isRange := strings.Cut(rng, "-")
			var err error
			if lo, err = parseNumber(a, f); err != nil {
				return 0, err
			}
			hi = lo
			if isRange {
				if hi, err = parseNumber(b, f); err != nil {
					return 0, err
				}
				if hi < lo {
					//msgcheck:allow the name of the field comes from the constant list of the fields
					return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the %s field of the cron expression has the range %d-%d, whose start is after its end", f.name, lo, hi))
				}
			} else if hasStep {
				//msgcheck:allow the name of the field comes from the constant list of the fields
				return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the %s field of the cron expression has a step after a single number; write a step after * or a range a-b", f.name))
			}
		}
		step := 1
		if hasStep {
			n, err := strconv.Atoi(stepText)
			if err != nil || !digitsOnly(stepText) || n < 1 || n > f.max-f.min+1 {
				//msgcheck:allow the name of the field comes from the constant list of the fields
				return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the step of the %s field of the cron expression is not a number from 1 to %d", f.name, f.max-f.min+1))
			}
			step = n
		}
		for v := lo; v <= hi; v += step {
			mask |= 1 << v
		}
	}
	return mask, nil
}

// parseNumber reads one decimal number of the field f.
func parseNumber(text string, f field) (int, error) {
	if !digitsOnly(text) {
		//msgcheck:allow the name of the field comes from the constant list of the fields
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the %s field of the cron expression has an item that is not *, a number, a range a-b, or a step */n or a-b/n; names, ?, L, W, #, and @ aliases are not allowed", f.name))
	}
	n, err := strconv.Atoi(text)
	if err != nil || n < f.min || n > f.max {
		//msgcheck:allow the name of the field comes from the constant list of the fields
		return 0, dberr.New(reasons.InvalidValue, fmt.Sprintf("the %s field of the cron expression has a value outside %d to %d", f.name, f.min, f.max))
	}
	return n, nil
}

func digitsOnly(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// Next returns the first scheduled instant after afterMicros, in
// microseconds since the Unix epoch. ok is false when no scheduled instant
// comes after afterMicros by 9999-12-31T23:59:59Z.
func (s Schedule) Next(afterMicros int64) (next int64, ok bool) {
	t0 := max(floorDiv(afterMicros, 1e6)+1, minSec)
	if t0 > maxSec {
		return 0, false
	}
	start := t0 - 1 - window
	prevOff, known := int64(0), false
	for {
		end, off := tzdata.Period(s.loc, start)
		end = min(end, maxSec+1)
		lo := start + off
		if known {
			if off > prevOff && start >= t0 && s.any(start+prevOff, start+off) {
				return start * 1e6, true
			}
			if prevOff > off {
				lo = start + prevOff
			}
		}
		lo = max(lo, t0+off)
		if hi := end + off; lo < hi {
			if w, ok := s.nextWall(lo); ok && w < hi {
				return (w - off) * 1e6, true
			}
		}
		if end > maxSec {
			return 0, false
		}
		prevOff, known, start = off, true, end
	}
}

// Advance counts the scheduled instants after afterMicros and up to and
// including upToMicros, in microseconds since the Unix epoch. lastMicros is
// the last of them, or afterMicros when count is 0.
func (s Schedule) Advance(afterMicros, upToMicros int64) (count uint64, lastMicros int64) {
	t0 := max(floorDiv(afterMicros, 1e6)+1, minSec)
	t1 := min(floorDiv(upToMicros, 1e6), maxSec)
	if t1 < t0 {
		return 0, afterMicros
	}
	// The last instant is in the last period that has one: at the start of
	// the period for a skipped wall time, or the last matching wall time of
	// the period.
	lastSkip, lastHi, lastOff := int64(0), int64(0), int64(0)
	lastInRange := false
	start := t0 - 1 - window
	prevOff, known := int64(0), false
	for {
		end, off := tzdata.Period(s.loc, start)
		lo := start + off
		if known {
			if off > prevOff && start >= t0 && start <= t1 && s.any(start+prevOff, start+off) {
				count++
				lastSkip, lastInRange = start, false
				if (start+off)%60 == 0 {
					// The wall time start+off falls on the same instant.
					lo++
				}
			}
			if prevOff > off {
				lo = start + prevOff
			}
		}
		lo = max(lo, t0+off)
		if hi := min(end, t1+1) + off; lo < hi {
			if n := s.countWalls(lo, hi); n > 0 {
				count += n
				lastHi, lastOff, lastInRange = hi, off, true
			}
		}
		if end > t1 {
			break
		}
		prevOff, known, start = off, true, end
	}
	switch {
	case lastInRange:
		w, _ := s.prevWall(lastHi)
		return count, (w - lastOff) * 1e6
	case count > 0:
		return count, lastSkip * 1e6
	}
	return 0, afterMicros
}

// any reports whether a matching wall time is in [lo, hi).
func (s *Schedule) any(lo, hi int64) bool {
	w, ok := s.nextWall(lo)
	return ok && w < hi
}

// days returns the mask of the matching days of the month m of the year y:
// bit d for the day d.
func (s *Schedule) days(y int64, m int) uint32 {
	wd1 := weekday(daysFromCivil(y, m, 1))
	p := uint64(s.dow)
	// Bit j of r is the bit of the day of the week of the day j+1.
	r := (p>>wd1 | p<<(7-wd1)) & 0x7f
	rep := r | r<<7 | r<<14 | r<<21 | r<<28
	all := uint32(1)<<(daysIn(y, m)+1) - 2
	return uint32(rep<<1) & s.dom & all
}

// civil is a wall time to the minute.
type civil struct {
	y            int64
	mo, d, h, mi int
}

func civilOf(w int64) civil {
	days := floorDiv(w, 86400)
	sec := int(w - days*86400)
	y, mo, d := civilFromDays(days)
	return civil{y: y, mo: mo, d: d, h: sec / 3600, mi: sec % 3600 / 60}
}

func (c civil) wall() int64 {
	return daysFromCivil(c.y, c.mo, c.d)*86400 + int64(c.h*3600+c.mi*60)
}

// nextWall returns the first matching wall time at or after w, in seconds
// since 1970-01-01T00:00:00 on the wall clock.
func (s *Schedule) nextWall(w int64) (int64, bool) {
	c := civilOf(ceilDiv(w, 60) * 60)
	for c.y <= maxWallYear {
		mm := uint32(s.month) >> c.mo << c.mo
		if mm == 0 {
			c = civil{y: c.y + 1, mo: 1, d: 1}
			continue
		}
		if m := bits.TrailingZeros32(mm); m != c.mo {
			c = civil{y: c.y, mo: m, d: 1}
		}
		dm := s.days(c.y, c.mo) >> c.d << c.d
		if dm == 0 {
			c = civil{y: c.y, mo: c.mo + 1, d: 1}
			continue
		}
		if d := bits.TrailingZeros32(dm); d != c.d {
			c.d, c.h, c.mi = d, 0, 0
		}
		hm := s.hour >> c.h << c.h
		if hm == 0 {
			c.d, c.h, c.mi = c.d+1, 0, 0
			continue
		}
		if h := bits.TrailingZeros32(hm); h != c.h {
			c.h, c.mi = h, 0
		}
		mn := s.minute >> c.mi << c.mi
		if mn == 0 {
			c.h, c.mi = c.h+1, 0
			continue
		}
		c.mi = bits.TrailingZeros64(mn)
		return c.wall(), true
	}
	return 0, false
}

// prevWall returns the last matching wall time before w.
func (s *Schedule) prevWall(w int64) (int64, bool) {
	c := civilOf(floorDiv(w-1, 60) * 60)
	for c.y >= minWallYear {
		mm := uint32(s.month) & uint32(upTo(c.mo))
		if mm == 0 {
			c = civil{y: c.y - 1, mo: 12, d: 31, h: 23, mi: 59}
			continue
		}
		if m := 31 - bits.LeadingZeros32(mm); m != c.mo {
			c = civil{y: c.y, mo: m, d: 31, h: 23, mi: 59}
		}
		dm := s.days(c.y, c.mo) & uint32(upTo(c.d))
		if dm == 0 {
			c = civil{y: c.y, mo: c.mo - 1, d: 31, h: 23, mi: 59}
			continue
		}
		if d := 31 - bits.LeadingZeros32(dm); d != c.d {
			c.d, c.h, c.mi = d, 23, 59
		}
		hm := s.hour & uint32(upTo(c.h))
		if hm == 0 {
			c.d, c.h, c.mi = c.d-1, 23, 59
			continue
		}
		if h := 31 - bits.LeadingZeros32(hm); h != c.h {
			c.h, c.mi = h, 59
		}
		mn := s.minute & upTo(c.mi)
		if mn == 0 {
			c.h, c.mi = c.h-1, 59
			continue
		}
		c.mi = 63 - bits.LeadingZeros64(mn)
		return c.wall(), true
	}
	return 0, false
}

// upTo returns the mask of the bits 0 to n, or 0 when n is negative. n is
// at most 59.
func upTo(n int) uint64 {
	if n < 0 {
		return 0
	}
	return uint64(1)<<(n+1) - 1
}

// countWalls returns the number of the matching wall times in [lo, hi).
func (s *Schedule) countWalls(lo, hi int64) uint64 {
	ylo, nlo := s.countInYear(lo)
	yhi, n := s.countInYear(hi)
	perDay := s.perDay()
	for y := ylo; y < yhi; y++ {
		n += uint64(s.cum[yearKind(y)][12]) * perDay
	}
	return n - nlo
}

func (s *Schedule) perDay() uint64 {
	return uint64(bits.OnesCount32(s.hour)) * uint64(bits.OnesCount64(s.minute))
}

// countInYear returns the year of the first minute at or after w, and the
// number of the matching wall times of that year before w.
func (s *Schedule) countInYear(w int64) (int64, uint64) {
	c := civilOf(ceilDiv(w, 60) * 60)
	perHour := uint64(bits.OnesCount64(s.minute))
	days := uint64(s.cum[yearKind(c.y)][c.mo-1])
	n := uint64(0)
	if s.month>>c.mo&1 != 0 {
		dm := s.days(c.y, c.mo)
		days += uint64(bits.OnesCount32(dm & (uint32(1)<<c.d - 2)))
		if dm>>c.d&1 != 0 {
			n += uint64(bits.OnesCount32(s.hour&(uint32(1)<<c.h-1))) * perHour
			if s.hour>>c.h&1 != 0 {
				n += uint64(bits.OnesCount64(s.minute & (uint64(1)<<c.mi - 1)))
			}
		}
	}
	return c.y, n + days*s.perDay()
}

// yearKind returns the kind of the year y: the day of the week of 1 January
// and whether the year is a leap year. Two years of the same kind have the
// same days of the week on the same dates.
func yearKind(y int64) int {
	k := weekday(daysFromCivil(y, 1, 1)) * 2
	if daysIn(y, 2) == 29 {
		k++
	}
	return k
}

// daysIn returns the number of the days of the month m of the year y.
func daysIn(y int64, m int) int {
	switch m {
	case 2:
		if y%4 == 0 && (y%100 != 0 || y%400 == 0) {
			return 29
		}
		return 28
	case 4, 6, 9, 11:
		return 30
	}
	return 31
}

// weekday returns the day of the week of the day z since 1970-01-01, 0 for
// Sunday. 1970-01-01 was a Thursday.
func weekday(z int64) int {
	return int(z + 4 - floorDiv(z+4, 7)*7)
}

// daysFromCivil returns the day since 1970-01-01 of the date y-m-d in the
// proleptic Gregorian calendar.
func daysFromCivil(y int64, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := floorDiv(y, 400)
	yoe := y - era*400
	mp := int64((m + 9) % 12)
	doy := (153*mp+2)/5 + int64(d) - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

// civilFromDays returns the date of the day z since 1970-01-01.
func civilFromDays(z int64) (y int64, m, d int) {
	z += 719468
	era := floorDiv(z, 146097)
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

// floorDiv returns a divided by b, rounded toward the past. b is positive.
func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b < 0 {
		q--
	}
	return q
}

// ceilDiv returns a divided by b, rounded toward the future. b is positive.
func ceilDiv(a, b int64) int64 {
	return -floorDiv(-a, b)
}
