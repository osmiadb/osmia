package timeval

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/tzdata"
)

// ParseLocal reads the text s of a date and a time, which can lack its
// offset, as an instant, in the zone z. It is the reading of
// parse_timestamp, which accepts these forms after it removes the ASCII
// spaces, tabs, carriage returns, and line feeds at both ends of s:
//
//   - The date is YYYY-M-D or YYYY/M/D: a year of 4 digits, and a month and
//     a day of 1 or 2 digits, with one separator in both places.
//   - The time can follow the date after 'T', 't', or one or more spaces:
//     H:MM, or H:MM:SS with a fraction of 1 to 9 digits. The hour has 1 or
//     2 digits. The digits of the fraction after the 6th are cut. The
//     second 60, a leap second, is not accepted.
//   - The offset can follow the time, after zero or more spaces: Z, z,
//     ±hh:mm, ±hhmm, or ±hh, from -23:59 to +23:59. A date without a time
//     has no offset.
//
// A text with an offset is the instant that the offset gives. A time
// without an offset is a time on the clock of z, and fails with
// INVALID_VALUE when the clock skips that time or reads it twice. A date
// without a time is the start of the date in z, as Date.Start gives it.
//
// It fails with INVALID_VALUE when s breaks the forms, and with
// VALUE_OUT_OF_RANGE when the instant is outside the range of TIMESTAMP.
func ParseLocal(s string, z Zone) (Timestamp, error) {
	lo, hi := 0, len(s)
	for lo < hi && isSpace(s[lo]) {
		lo++
	}
	for hi > lo && isSpace(s[hi-1]) {
		hi--
	}
	p := localParser{s: s[:hi], at: lo}
	var c civil
	if err := p.date(&c); err != nil {
		return Timestamp{}, err
	}
	days := daysFromCivil(c.year, c.month, c.day)
	if p.at == len(p.s) {
		sec := z.dayStart(days)
		return localResult(sec, 0)
	}
	if err := p.time(&c); err != nil {
		return Timestamp{}, err
	}
	wall := days*secondsPerDay + c.hour*3600 + c.minute*60 + c.second
	for p.at < len(p.s) && p.s[p.at] == ' ' {
		p.at++
	}
	if p.at < len(p.s) {
		offset, err := p.offset()
		if err != nil {
			return Timestamp{}, err
		}
		return localResult(wall-offset, c.micros)
	}
	if z.loc == nil {
		return localResult(wall, c.micros)
	}
	r := tzdata.Resolve(z.loc, wall)
	switch r.Occurrence {
	case tzdata.Skipped:
		return Timestamp{}, dberr.New(reasons.InvalidValue, "the text of parse_timestamp has no offset, and the clock of the time zone skips its time; write the offset")
	case tzdata.Repeated:
		return Timestamp{}, dberr.New(reasons.InvalidValue, "the text of parse_timestamp has no offset, and the clock of the time zone reads its time twice; write the offset to choose one")
	case tzdata.Once:
	}
	return localResult(r.First, c.micros)
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\r' || c == '\n' }

// localResult returns the instant sec seconds and micros microseconds after
// 1970-01-01T00:00:00Z, or VALUE_OUT_OF_RANGE outside the range of
// TIMESTAMP.
func localResult(sec, micros int64) (Timestamp, error) {
	t, ok := TimestampFromMicros(sec*microsPerSecond + micros)
	if !ok {
		return Timestamp{}, outOfRangeTimestamp()
	}
	return t, nil
}

// localParser reads the text s of ParseLocal from the offset at.
type localParser struct {
	s  string
	at int
}

// fail returns the INVALID_VALUE of the text at the offset of p, which
// needs what.
func (p *localParser) fail(what string) error {
	//msgcheck:allow the position is a number, and what is a constant of the callers
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("the text of parse_timestamp needs %s at the position %d, in the form YYYY-M-D[(T| )H:MM[:SS[.fraction]][(Z|±hh:mm|±hhmm|±hh)]]", what, p.at))
}

// digits reads a run of minDigits to maxDigits digits, and returns its
// value. what says what the run is.
func (p *localParser) digits(minDigits, maxDigits int, what string) (int64, error) {
	start := p.at
	for p.at < len(p.s) && p.at-start < maxDigits && isDigit(p.s[p.at]) {
		p.at++
	}
	if p.at-start < minDigits {
		return 0, p.fail(what)
	}
	return number(p.s[start:p.at]), nil
}

// byte reads the byte c.
func (p *localParser) byte(c byte, what string) error {
	if p.at >= len(p.s) || p.s[p.at] != c {
		return p.fail(what)
	}
	p.at++
	return nil
}

// date reads YYYY-M-D or YYYY/M/D into c.
func (p *localParser) date(c *civil) error {
	var err error
	if c.year, err = p.digits(4, 4, "a year of 4 digits"); err != nil {
		return err
	}
	if p.at >= len(p.s) || (p.s[p.at] != '-' && p.s[p.at] != '/') {
		return p.fail("'-' or '/'")
	}
	sep := p.s[p.at]
	p.at++
	if c.month, err = p.digits(1, 2, "a month of 1 or 2 digits"); err != nil {
		return err
	}
	if err := p.byte(sep, "the same separator as after the year"); err != nil {
		return err
	}
	if c.day, err = p.digits(1, 2, "a day of 1 or 2 digits"); err != nil {
		return err
	}
	if c.month < 1 || c.month > 12 {
		return dberr.New(reasons.InvalidValue, "the month of the text of parse_timestamp is not 1 to 12")
	}
	if c.day < 1 || c.day > daysIn(c.year, c.month) {
		return dberr.New(reasons.InvalidValue, "the day of the text of parse_timestamp does not exist in its month")
	}
	return nil
}

// time reads the separator after the date and H:MM[:SS[.fraction]] into c.
func (p *localParser) time(c *civil) error {
	switch p.s[p.at] {
	case 'T', 't':
		p.at++
	case ' ':
		for p.at < len(p.s) && p.s[p.at] == ' ' {
			p.at++
		}
	default:
		return p.fail("'T', 't', or a space before the time, or the end of the text after the date,")
	}
	var err error
	if c.hour, err = p.digits(1, 2, "an hour of 1 or 2 digits"); err != nil {
		return err
	}
	if err := p.byte(':', "':'"); err != nil {
		return err
	}
	if c.minute, err = p.digits(2, 2, "a minute of 2 digits"); err != nil {
		return err
	}
	if p.at < len(p.s) && p.s[p.at] == ':' {
		p.at++
		if c.second, err = p.digits(2, 2, "a second of 2 digits"); err != nil {
			return err
		}
		if p.at < len(p.s) && p.s[p.at] == '.' {
			p.at++
			start := p.at
			for p.at < len(p.s) && isDigit(p.s[p.at]) {
				p.at++
			}
			switch k := p.at - start; {
			case k == 0:
				return p.fail("a digit of the fraction")
			case k > 9:
				return dberr.New(reasons.InvalidValue, "the fraction of a second of the text of parse_timestamp has more than 9 digits")
			}
			for i := range 6 {
				c.micros *= 10
				if start+i < p.at {
					c.micros += int64(p.s[start+i] - '0')
				}
			}
		}
	}
	switch {
	case c.hour > 23:
		return dberr.New(reasons.InvalidValue, "the hour of the text of parse_timestamp is not 0 to 23")
	case c.minute > 59:
		return dberr.New(reasons.InvalidValue, "the minute of the text of parse_timestamp is not 00 to 59")
	case c.second > 59:
		return dberr.New(reasons.InvalidValue, "the second of the text of parse_timestamp is not 00 to 59; a leap second is not accepted")
	}
	return nil
}

// offset reads Z, z, ±hh:mm, ±hhmm, or ±hh up to the end of the text, and
// returns the offset in seconds.
func (p *localParser) offset() (int64, error) {
	switch p.s[p.at] {
	case 'Z', 'z':
		p.at++
		if p.at < len(p.s) {
			return 0, p.fail("the end of the text after the offset")
		}
		return 0, nil
	case '+', '-':
	default:
		return 0, p.fail("an offset, Z or ±hh:mm,")
	}
	sign := p.s[p.at]
	p.at++
	h, err := p.digits(2, 2, "an hour of the offset of 2 digits")
	if err != nil {
		return 0, err
	}
	var m int64
	switch {
	case p.at == len(p.s):
	case p.s[p.at] == ':':
		p.at++
		if m, err = p.digits(2, 2, "a minute of the offset of 2 digits"); err != nil {
			return 0, err
		}
	default:
		if m, err = p.digits(2, 2, "a minute of the offset of 2 digits"); err != nil {
			return 0, err
		}
	}
	if p.at < len(p.s) {
		return 0, p.fail("the end of the text after the offset")
	}
	if h > 23 || m > 59 {
		return 0, dberr.New(reasons.InvalidValue, "the offset of the text of parse_timestamp is not -23:59 to +23:59")
	}
	offset := h*3600 + m*60
	if sign == '-' {
		offset = -offset
	}
	return offset, nil
}
