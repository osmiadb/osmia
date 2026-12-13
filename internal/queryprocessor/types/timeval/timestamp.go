package timeval

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Timestamp is a TIMESTAMP: an instant from 0001-01-01T00:00:00Z to
// 9999-12-31T23:59:59.999999Z, in microseconds. Two Timestamps are equal
// with == when they are the same instant.
type Timestamp struct {
	micros int64
}

// MaxTimestampMicros is the last instant of TIMESTAMP,
// 9999-12-31T23:59:59.999999Z, in microseconds since 1970-01-01T00:00:00Z.
const MaxTimestampMicros = maxMicros

// TimestampFromMicros returns the instant micros microseconds after
// 1970-01-01T00:00:00Z. ok is false when the instant is outside the range
// of TIMESTAMP.
func TimestampFromMicros(micros int64) (t Timestamp, ok bool) {
	if micros < minMicros || micros > maxMicros {
		return Timestamp{}, false
	}
	return Timestamp{micros: micros}, true
}

// Micros returns the microseconds since 1970-01-01T00:00:00Z. It is negative
// before that instant.
func (t Timestamp) Micros() int64 { return t.micros }

// TimestampFromUnix returns the instant sec seconds and nsec nanoseconds
// after 1970-01-01T00:00:00Z, cut to whole microseconds toward the past.
// nsec is from 0 to 999999999, as in google.protobuf.Timestamp. It fails
// with INVALID_VALUE when nsec is outside that range, and with
// VALUE_OUT_OF_RANGE when the instant is outside the range of TIMESTAMP.
func TimestampFromUnix(sec int64, nsec int32) (Timestamp, error) {
	if nsec < 0 || nsec >= 1_000_000_000 {
		return Timestamp{}, dberr.New(reasons.InvalidValue, "the nanoseconds of the TIMESTAMP are not 0 to 999999999")
	}
	if sec < floorDiv(minMicros, microsPerSecond) || sec > floorDiv(maxMicros, microsPerSecond) {
		return Timestamp{}, outOfRangeTimestamp()
	}
	return Timestamp{micros: sec*microsPerSecond + int64(nsec)/1000}, nil
}

// Unix returns the instant as seconds and nanoseconds after
// 1970-01-01T00:00:00Z. nsec is from 0 to 999999999.
func (t Timestamp) Unix() (sec int64, nsec int32) {
	sec = floorDiv(t.micros, microsPerSecond)
	return sec, int32((t.micros - sec*microsPerSecond) * 1000)
}

// AppendFormat appends the text of t: RFC 3339 in UTC with 6 digits of the
// fraction of a second and the offset Z, such as
// 2026-01-15T00:00:00.000000Z. The year has 4 digits in the range of
// TIMESTAMP.
func (t Timestamp) AppendFormat(b []byte) []byte {
	days := floorDiv(t.micros, microsPerDay)
	y, m, d := civilFromDays(days)
	b = appendDate(b, y, m, d)
	tod := t.micros - days*microsPerDay
	b = append(b, 'T')
	b = appendDigits(b, tod/(3600*microsPerSecond), 2)
	b = append(b, ':')
	b = appendDigits(b, tod/(60*microsPerSecond)%60, 2)
	b = append(b, ':')
	b = appendDigits(b, tod/microsPerSecond%60, 2)
	b = append(b, '.')
	b = appendDigits(b, tod%microsPerSecond, 6)
	return append(b, 'Z')
}

// Format returns the text of t, as AppendFormat writes it.
func (t Timestamp) Format() string { return string(t.AppendFormat(nil)) }

// ParseTimestamp reads the text of an instant: RFC 3339 in the form
// YYYY-MM-DDThh:mm:ss[.fraction](Z|±hh:mm), with these rules.
//
//   - 'T' and 'Z' are uppercase. A space can take the place of 'T'.
//   - The fraction has 1 to 9 digits. The digits after the 6th are cut.
//   - The second 60, a leap second, is not accepted.
//   - The offset is from -23:59 to +23:59, and the text must have it.
//
// It fails with INVALID_VALUE when s breaks the form, and with
// VALUE_OUT_OF_RANGE when the instant is outside the range of TIMESTAMP.
func ParseTimestamp(s string) (Timestamp, error) {
	var c civil
	var offset int64
	hasOffset := false
	n, f := scanDate(s, &c)
	if f == (fault{}) {
		n, f = scanTime(s, n, &c)
	}
	if f == (fault{}) {
		n, hasOffset, offset, f = scanOffset(s, n)
	}
	if f == (fault{}) && !hasOffset {
		f = fault{needOffset, n}
	}
	if f == (fault{}) && n < len(s) {
		f = fault{long, n}
	}
	if f != (fault{}) {
		return Timestamp{}, f.timestampError()
	}
	sec := daysFromCivil(c.year, c.month, c.day)*secondsPerDay + c.hour*3600 + c.minute*60 + c.second - offset
	t, ok := TimestampFromMicros(sec*microsPerSecond + c.micros)
	if !ok {
		return Timestamp{}, outOfRangeTimestamp()
	}
	return t, nil
}

// scanTime reads Thh:mm:ss[.fraction] at the offset at of s into c, and
// returns the offset after it.
func scanTime(s string, at int, c *civil) (int, fault) {
	if f := scanForm(s, at, "Tdd:dd:dd"); f != (fault{}) {
		return 0, f
	}
	c.hour, c.minute, c.second = number(s[at+1:at+3]), number(s[at+4:at+6]), number(s[at+7:at+9])
	switch {
	case c.hour > 23:
		return 0, fault{badHour, at + 1}
	case c.minute > 59:
		return 0, fault{badMinute, at + 4}
	case c.second > 59:
		return 0, fault{badSecond, at + 7}
	}
	at += 9
	if at == len(s) || s[at] != '.' {
		return at, fault{}
	}
	at++
	start := at
	for at < len(s) && isDigit(s[at]) {
		at++
	}
	switch k := at - start; {
	case k == 0:
		return 0, fault{needDigit, at}
	case k > 9:
		return 0, fault{longFraction, start + 9}
	}
	for i := range 6 {
		c.micros *= 10
		if start+i < at {
			c.micros += int64(s[start+i] - '0')
		}
	}
	return at, fault{}
}

// scanOffset reads the offset at the offset at of s, if s has one, and
// returns the offset after it. offset is in seconds.
func scanOffset(s string, at int) (end int, has bool, offset int64, f fault) {
	if at == len(s) {
		return at, false, 0, fault{}
	}
	switch s[at] {
	case 'Z':
		return at + 1, true, 0, fault{}
	case '+', '-':
	default:
		return 0, false, 0, fault{needOffset, at}
	}
	if f := scanForm(s, at+1, "dd:dd"); f != (fault{}) {
		return 0, false, 0, f
	}
	h, m := number(s[at+1:at+3]), number(s[at+4:at+6])
	if h > 23 || m > 59 {
		return 0, false, 0, fault{badOffset, at}
	}
	offset = h*3600 + m*60
	if s[at] == '-' {
		offset = -offset
	}
	return at + 6, true, offset, fault{}
}

// timestampError returns the error of the fault in the text of a TIMESTAMP.
func (f fault) timestampError() error {
	switch f.kind {
	case short:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TIMESTAMP text ends at the position %d, before the end of the form YYYY-MM-DDThh:mm:ss", f.at))
	case needDigit:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TIMESTAMP text needs a digit at the position %d, in the form YYYY-MM-DDThh:mm:ss[.fraction](Z|±hh:mm)", f.at))
	case needDash:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TIMESTAMP text needs '-' at the position %d, in the form YYYY-MM-DDThh:mm:ss[.fraction](Z|±hh:mm)", f.at))
	case needT:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TIMESTAMP text needs 'T' or a space at the position %d, in the form YYYY-MM-DDThh:mm:ss[.fraction](Z|±hh:mm)", f.at))
	case needColon:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TIMESTAMP text needs ':' at the position %d, in the form YYYY-MM-DDThh:mm:ss[.fraction](Z|±hh:mm)", f.at))
	case needOffset:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TIMESTAMP text needs an offset, Z or ±hh:mm, at the position %d", f.at))
	case long:
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the TIMESTAMP text goes on at the position %d, after the end of the form YYYY-MM-DDThh:mm:ss[.fraction](Z|±hh:mm)", f.at))
	case badMonth:
		return dberr.New(reasons.InvalidValue, "the month of the TIMESTAMP text is not 01 to 12")
	case badDay:
		return dberr.New(reasons.InvalidValue, "the day of the TIMESTAMP text does not exist in its month")
	case badHour:
		return dberr.New(reasons.InvalidValue, "the hour of the TIMESTAMP text is not 00 to 23")
	case badMinute:
		return dberr.New(reasons.InvalidValue, "the minute of the TIMESTAMP text is not 00 to 59")
	case badSecond:
		return dberr.New(reasons.InvalidValue, "the second of the TIMESTAMP text is not 00 to 59; a leap second is not accepted")
	case longFraction:
		return dberr.New(reasons.InvalidValue, "the fraction of a second of the TIMESTAMP text has more than 9 digits")
	case badOffset:
	}
	return dberr.New(reasons.InvalidValue, "the offset of the TIMESTAMP text is not -23:59 to +23:59")
}

func outOfRangeTimestamp() error {
	return dberr.New(reasons.ValueOutOfRange, "the TIMESTAMP is outside the range of TIMESTAMP, 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999Z")
}

// Date returns the date of t on the calendar of the zone z. The calendar
// uses the offset of the zone with its seconds. It fails with
// VALUE_OUT_OF_RANGE when the date is outside the range of DATE: at the
// start of the range in a zone behind UTC, and at its end in a zone ahead
// of UTC.
func (t Timestamp) Date(z Zone) (Date, error) {
	sec := floorDiv(t.micros, microsPerSecond)
	d, ok := DateFromDays(floorDiv(sec+z.offset(sec), secondsPerDay))
	if !ok {
		return Date{}, dberr.New(reasons.ValueOutOfRange, "the date of the TIMESTAMP in the time zone is outside the range of DATE, 0001-01-01 to 9999-12-31")
	}
	return d, nil
}
