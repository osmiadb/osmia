package timeval

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/tzdata"
)

// Date is a DATE: a day from 0001-01-01 to 9999-12-31. Two Dates are equal
// with == when they are the same day.
type Date struct {
	days int32
}

// DateFromDays returns the date days after 1970-01-01. ok is false when the
// date is outside the range of DATE.
func DateFromDays(days int64) (d Date, ok bool) {
	if days < minDays || days > maxDays {
		return Date{}, false
	}
	return Date{days: int32(days)}, true
}

// Days returns the days since 1970-01-01. It is negative before that day.
func (d Date) Days() int32 { return d.days }

// DateFromCivil returns the date year-month-day. It fails with
// INVALID_VALUE when the month has no such day, and with VALUE_OUT_OF_RANGE
// when the date is outside the range of DATE.
func DateFromCivil(year, month, day int64) (Date, error) {
	if month < 1 || month > 12 {
		return Date{}, dberr.New(reasons.InvalidValue, "the month of the DATE is not 1 to 12")
	}
	if day < 1 || day > daysIn(year, month) {
		return Date{}, dberr.New(reasons.InvalidValue, "the day of the DATE does not exist in its month")
	}
	if year < 1 || year > 9999 {
		return Date{}, outOfRangeDate()
	}
	return Date{days: int32(daysFromCivil(year, month, day))}, nil
}

// Civil returns the year, the month, and the day of the date.
func (d Date) Civil() (year, month, day int64) { return civilFromDays(int64(d.days)) }

// AppendFormat appends the text of the date: YYYY-MM-DD.
func (d Date) AppendFormat(b []byte) []byte {
	y, m, day := d.Civil()
	return appendDate(b, y, m, day)
}

// Format returns the text of the date: YYYY-MM-DD.
func (d Date) Format() string { return string(d.AppendFormat(nil)) }

// ParseDate reads the text of a date. It accepts YYYY-MM-DD only. It fails
// with INVALID_VALUE when s has another form or names a day that its month
// does not have, and with VALUE_OUT_OF_RANGE when the date is outside the
// range of DATE.
func ParseDate(s string) (Date, error) {
	var c civil
	_, f := scanDate(s, &c)
	if f == (fault{}) && len(s) > 10 {
		f = fault{long, 10}
	}
	if f != (fault{}) {
		return Date{}, f.dateError()
	}
	if c.year < 1 {
		return Date{}, outOfRangeDate()
	}
	return Date{days: int32(daysFromCivil(c.year, c.month, c.day))}, nil
}

// dateError returns the error of the fault in the text of a DATE.
func (f fault) dateError() error {
	switch f.kind {
	case short:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the DATE text ends at the position %d, before the end of the form YYYY-MM-DD", f.at))
	case needDigit:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the DATE text needs a digit at the position %d, in the form YYYY-MM-DD", f.at))
	case needDash:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the DATE text needs '-' at the position %d, in the form YYYY-MM-DD", f.at))
	case long:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the DATE text goes on at the position %d, after the end of the form YYYY-MM-DD", f.at))
	case badMonth:
		return dberr.New(reasons.InvalidValue, "the month of the DATE text is not 01 to 12")
	case badDay:
		return dberr.New(reasons.InvalidValue, "the day of the DATE text does not exist in its month")
	case needT, needColon, needOffset, badHour, badMinute, badSecond, longFraction, badOffset:
		// Invariant: scanDate and ParseDate emit only the six DATE fault kinds above.
		panic(fmt.Sprintf("timeval: unexpected DATE fault kind %d", f.kind))
	}
	// Invariant: fault.kind is always one of the defined fault constants.
	panic(fmt.Sprintf("timeval: unknown DATE fault kind %d", f.kind))
}

func outOfRangeDate() error {
	return dberr.New(reasons.ValueOutOfRange, "the DATE is outside the range of DATE, 0001-01-01 to 9999-12-31")
}

// Start returns the first instant of the date in the zone z. When the clock
// of the zone skips the start of the day, it is the instant at which the
// clock jumps over it. It fails with VALUE_OUT_OF_RANGE when the instant is
// outside the range of TIMESTAMP.
func (d Date) Start(z Zone) (Timestamp, error) {
	wall := int64(d.days) * secondsPerDay
	sec := wall
	if z.loc != nil {
		sec = tzdata.Resolve(z.loc, wall).First
	}
	t, ok := TimestampFromMicros(sec * microsPerSecond)
	if !ok {
		return Timestamp{}, dberr.New(reasons.ValueOutOfRange, "the start of the DATE in the time zone is outside the range of TIMESTAMP, 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999Z")
	}
	return t, nil
}
