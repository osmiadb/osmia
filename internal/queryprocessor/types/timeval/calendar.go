package timeval

import (
	"math"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/tzdata"
)

// The calendar fields of an instant in a zone, and the start of the
// calendar unit that has an instant. The fields are those of the wall clock
// of the zone: the clock reads the instant plus the offset of the zone at
// that instant, with its seconds.

// Unit is a calendar unit of date_trunc and date_part.
type Unit uint8

// The units.
const (
	UnitYear Unit = iota + 1
	UnitQuarter
	UnitMonth
	// UnitWeek is the week of ISO 8601, which starts on Monday. Only
	// DateTrunc takes it.
	UnitWeek
	UnitDay
	UnitHour
	UnitMinute
	UnitSecond
	// UnitDayOfWeek is the day of the week of ISO 8601: 1 for Monday to 7
	// for Sunday. Only DatePart takes it.
	UnitDayOfWeek
)

// ParseTruncUnit returns the unit of date_trunc that name names, in lower
// case. It fails with INVALID_VALUE for another name.
func ParseTruncUnit(name string) (Unit, error) {
	if u, ok := unitNames[name]; ok && u != UnitDayOfWeek {
		return u, nil
	}
	return 0, dberr.New(reasons.InvalidValue, "the unit of date_trunc is not 'year', 'quarter', 'month', 'week', 'day', 'hour', 'minute', or 'second'")
}

// ParsePartUnit returns the unit of date_part that name names, in lower
// case. It fails with INVALID_VALUE for another name.
func ParsePartUnit(name string) (Unit, error) {
	if u, ok := unitNames[name]; ok && u != UnitWeek {
		return u, nil
	}
	return 0, dberr.New(reasons.InvalidValue, "the unit of date_part is not 'year', 'quarter', 'month', 'day', 'hour', 'minute', 'second', or 'dow'")
}

// ParseDateTruncUnit returns the unit of date_trunc of a DATE that name
// names, in lower case. It fails with INVALID_VALUE for another name.
func ParseDateTruncUnit(name string) (Unit, error) {
	switch u := unitNames[name]; u {
	case UnitYear, UnitQuarter, UnitMonth, UnitWeek:
		return u, nil
	case UnitDay, UnitHour, UnitMinute, UnitSecond, UnitDayOfWeek:
	}
	return 0, dberr.New(reasons.InvalidValue, "the unit of date_trunc of a DATE is not 'year', 'quarter', 'month', or 'week'")
}

// ParseDatePartUnit returns the unit of date_part of a DATE that name
// names, in lower case. It fails with INVALID_VALUE for another name.
func ParseDatePartUnit(name string) (Unit, error) {
	switch u := unitNames[name]; u {
	case UnitYear, UnitQuarter, UnitMonth, UnitDay, UnitDayOfWeek:
		return u, nil
	case UnitWeek, UnitHour, UnitMinute, UnitSecond:
	}
	return 0, dberr.New(reasons.InvalidValue, "the unit of date_part of a DATE is not 'year', 'quarter', 'month', 'day', or 'dow'")
}

var unitNames = map[string]Unit{
	"year":    UnitYear,
	"quarter": UnitQuarter,
	"month":   UnitMonth,
	"week":    UnitWeek,
	"day":     UnitDay,
	"hour":    UnitHour,
	"minute":  UnitMinute,
	"second":  UnitSecond,
	"dow":     UnitDayOfWeek,
}

// wallClock returns the reading of the clock of z at t, cut to whole
// seconds: its days since 1970-01-01, and the seconds since the start of
// that day. t's second is sec, its instant cut to whole seconds.
func (t Timestamp) wallClock(z Zone) (sec, days, secOfDay int64) {
	sec = floorDiv(t.micros, microsPerSecond)
	wall := sec + z.offset(sec)
	days = floorDiv(wall, secondsPerDay)
	return sec, days, wall - days*secondsPerDay
}

// DateTrunc returns the first instant of the unit u that has t, on the
// clock of the zone z. u is a unit of ParseTruncUnit.
//
// A unit of a day or longer starts at the start of its first day, as
// Date.Start gives it: where the clock skips 00:00:00, at the instant at
// which it jumps over it. An hour or a minute starts at the instant at
// which the clock reads its start. Where the clock reads that start twice,
// it is the later of the two instants that is not after t, so that the
// result stays on the side of the change of the offset that t is on. A
// second starts at t cut to whole seconds, as the offsets are whole
// seconds.
//
// It fails with VALUE_OUT_OF_RANGE when the start is outside the range of
// TIMESTAMP, at the start of the range in a zone ahead of UTC.
func DateTrunc(u Unit, t Timestamp, z Zone) (Timestamp, error) {
	sec, days, secOfDay := t.wallClock(z)
	var start int64
	switch u {
	case UnitSecond:
		return Timestamp{micros: sec * microsPerSecond}, nil
	case UnitMinute:
		start = z.instantOf(days*secondsPerDay+secOfDay-secOfDay%60, sec)
	case UnitHour:
		start = z.instantOf(days*secondsPerDay+secOfDay-secOfDay%3600, sec)
	case UnitYear, UnitQuarter, UnitMonth, UnitWeek, UnitDay, UnitDayOfWeek:
		start = z.dayStart(firstDay(u, days))
	}
	r, ok := TimestampFromMicros(start * microsPerSecond)
	if !ok {
		return Timestamp{}, dberr.New(reasons.ValueOutOfRange, "the start of the unit of date_trunc in the time zone is outside the range of TIMESTAMP, 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999Z")
	}
	return r, nil
}

// NextStart returns the start of the unit u after the unit that starts at
// t, on the clock of the zone z: the least value of DateTrunc of u that is
// after t. t is a value of DateTrunc of u, and u is a unit of
// ParseTruncUnit. ok is false when the start is after the range of
// TIMESTAMP. Where the clock goes back by less than the unit, DateTrunc
// gives the start of a unit again after a later start, and NextStart gives
// each start once, in order.
//
// A unit of a day or longer ends where the next day, week, month, quarter,
// or year of the calendar starts, so a day of 23 or 25 hours is one unit.
// The next day can be the first day of the year 10000 on the clock of a
// zone ahead of UTC, whose start is in the range. An hour or a minute ends
// where the clock reaches the start of the next one, or where the offset
// changes and DateTrunc gives a later start: an hour that the clock reads
// twice is two units, and a change of the offset by less than the unit can
// start a unit in the middle of an hour of the clock.
func NextStart(u Unit, t Timestamp, z Zone) (next Timestamp, ok bool) {
	sec, days, _ := t.wallClock(z)
	var start int64
	switch u {
	case UnitSecond:
		start = sec + 1
	case UnitMinute, UnitHour:
		size := int64(60)
		if u == UnitHour {
			size = 3600
		}
		return z.nextShort(u, t, size)
	case UnitYear, UnitQuarter, UnitMonth, UnitWeek, UnitDay, UnitDayOfWeek:
		start = z.dayStart(nextDay(u, firstDay(u, days)))
	}
	return TimestampFromMicros(start * microsPerSecond)
}

// nextShort returns NextStart of u, an hour or a minute of size seconds,
// after t. From t, it steps to the next instant at which the clock reaches
// the start of a unit or the offset changes, until DateTrunc gives a start
// after t there.
func (z Zone) nextShort(u Unit, t Timestamp, size int64) (Timestamp, bool) {
	for at := floorDiv(t.micros, microsPerSecond); ; {
		end, off := int64(math.MaxInt64), int64(0)
		if z.loc != nil {
			end, off = tzdata.Period(z.loc, at)
		}
		wall := at + off
		at = min(at+(floorDiv(wall, size)+1)*size-wall, end)
		c, ok := TimestampFromMicros(at * microsPerSecond)
		if !ok {
			return Timestamp{}, false
		}
		n, err := DateTrunc(u, c, z)
		if err != nil {
			return Timestamp{}, false
		}
		if n.micros > t.micros {
			return n, true
		}
	}
}

// nextDay returns the first day of the unit u, of a day or longer, after
// the unit whose first day is first. Days count from 1970-01-01, and the
// day can be after the range of DATE.
func nextDay(u Unit, first int64) int64 {
	y, m, _ := civilFromDays(first)
	switch u {
	case UnitYear:
		return daysFromCivil(y+1, 1, 1)
	case UnitQuarter:
		m += 3
	case UnitMonth:
		m++
	case UnitWeek:
		return first + 7
	case UnitDay, UnitHour, UnitMinute, UnitSecond, UnitDayOfWeek:
		return first + 1
	}
	return daysFromCivil(y+(m-1)/12, (m-1)%12+1, 1)
}

// firstDay returns the first day of the unit u, of a day or longer, that
// has the day days. Days count from 1970-01-01.
func firstDay(u Unit, days int64) int64 {
	y, m, _ := civilFromDays(days)
	switch u {
	case UnitYear:
		return daysFromCivil(y, 1, 1)
	case UnitQuarter:
		return daysFromCivil(y, (m-1)/3*3+1, 1)
	case UnitMonth:
		return daysFromCivil(y, m, 1)
	case UnitWeek:
		return days - (isoWeekday(days) - 1)
	case UnitDay, UnitHour, UnitMinute, UnitSecond, UnitDayOfWeek:
	}
	return days
}

// isoWeekday returns the day of the week of the day days of ISO 8601: 1 for
// Monday to 7 for Sunday. 1970-01-01 was a Thursday.
func isoWeekday(days int64) int64 { return days + 3 - floorDiv(days+3, 7)*7 + 1 }

// dayStart returns the first instant of the day days on the clock of z, in
// Unix seconds, as Date.Start does.
func (z Zone) dayStart(days int64) int64 {
	wall := days * secondsPerDay
	if z.loc == nil {
		return wall
	}
	return tzdata.Resolve(z.loc, wall).First
}

// instantOf returns the instant at which the clock of z reads wall, in Unix
// seconds: the instant at which it jumps over wall when it skips it, and
// the later instant that is not after the instant sec when it reads wall
// twice.
func (z Zone) instantOf(wall, sec int64) int64 {
	if z.loc == nil {
		return wall
	}
	r := tzdata.Resolve(z.loc, wall)
	if r.Occurrence == tzdata.Repeated && r.Last <= sec {
		return r.Last
	}
	return r.First
}

// DatePart returns the field u of t on the clock of the zone z. u is a unit
// of ParsePartUnit. The year is the year of the clock: 0 or 10000 at the
// ends of the range of TIMESTAMP in some zones. The second is a whole
// number, without its fraction.
func DatePart(u Unit, t Timestamp, z Zone) int64 {
	_, days, secOfDay := t.wallClock(z)
	y, m, d := civilFromDays(days)
	switch u {
	case UnitYear:
		return y
	case UnitQuarter:
		return (m-1)/3 + 1
	case UnitMonth:
		return m
	case UnitDay:
		return d
	case UnitHour:
		return secOfDay / 3600
	case UnitMinute:
		return secOfDay / 60 % 60
	case UnitSecond:
		return secOfDay % 60
	case UnitDayOfWeek:
		return isoWeekday(days)
	case UnitWeek:
		// Precondition: callers obtain u from ParsePartUnit, which rejects UnitWeek.
		panic("timeval: DatePart called with UnitWeek")
	}
	return isoWeekday(days)
}

// DateTruncDate returns the first day of the unit u that has d. u is a
// unit of ParseDateTruncUnit. The day is in the range of DATE, as
// 0001-01-01 is a Monday and the first day of its year.
func DateTruncDate(u Unit, d Date) Date { return Date{days: int32(firstDay(u, int64(d.days)))} }

// DatePartDate returns the field u of d. u is a unit of ParseDatePartUnit.
func DatePartDate(u Unit, d Date) int64 {
	days := int64(d.days)
	y, m, day := civilFromDays(days)
	switch u {
	case UnitYear:
		return y
	case UnitQuarter:
		return (m-1)/3 + 1
	case UnitMonth:
		return m
	case UnitDay:
		return day
	case UnitDayOfWeek:
		return isoWeekday(days)
	case UnitWeek, UnitHour, UnitMinute, UnitSecond:
		// Precondition: callers obtain u from ParseDatePartUnit, which rejects these units.
		panic("timeval: DatePartDate called with invalid unit")
	}
	return isoWeekday(days)
}

// AddMonths returns d moved by months months, back for a negative months.
// A day that the month of the result does not have becomes the last day of
// that month. It fails with VALUE_OUT_OF_RANGE when the date is outside the
// range of DATE.
func AddMonths(d Date, months int64) (Date, error) {
	y, m, day := d.Civil()
	// The range of DATE has fewer than 12 * 10000 months, so a larger
	// months is outside it, and the sum below cannot overflow.
	const span = 12 * 10_000
	if months < -span || months > span {
		return Date{}, outOfRangeDate()
	}
	index := y*12 + (m - 1) + months
	ny, nm := floorDiv(index, 12), index-floorDiv(index, 12)*12+1
	if ny < 1 || ny > 9999 {
		return Date{}, outOfRangeDate()
	}
	return Date{days: int32(daysFromCivil(ny, nm, min(day, daysIn(ny, nm))))}, nil
}

// TimeBucket returns the start of the bucket of the width width that has t:
// the last instant origin + k*width, for an integer k, that is not after t.
// It fails with INVALID_VALUE when width is not positive, and with
// VALUE_OUT_OF_RANGE when the start is outside the range of TIMESTAMP.
func TimeBucket(width Interval, t, origin Timestamp) (Timestamp, error) {
	w := width.micros
	if w <= 0 {
		return Timestamp{}, dberr.New(reasons.InvalidValue, "the width of time_bucket is not positive")
	}
	// The instants are within ±2^58 and the width within 2^59, so the
	// difference, the multiple of the width, and the sum stay within
	// ±2^61, and the arithmetic of int64 is exact.
	d := t.micros - origin.micros
	r, ok := TimestampFromMicros(origin.micros + floorDiv(d, w)*w)
	if !ok {
		return Timestamp{}, dberr.New(reasons.ValueOutOfRange, "the start of the bucket of time_bucket is outside the range of TIMESTAMP, 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999Z")
	}
	return r, nil
}
