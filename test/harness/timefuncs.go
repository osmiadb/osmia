package harness

import (
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	// The time zones of the calendar functions come with the binary of the
	// server, so the checks take them from the binary of the test too.
	_ "time/tzdata"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The models of the time functions of the load, to_date, to_timestamp,
// parse_timestamp, date_trunc, date_part, add_months, and time_bucket, and
// of the aggregate function percentile. They follow the rules of the
// functions with the time package of Go and big.Rat, and not the code of
// the server. date_trunc, add_months, and time_bucket give the type of the
// value that they round or move, which keeps a nominal type.

// float64Type is the type FLOAT64.
var float64Type = types.Of(types.Float64)

// exZones are the time zones that the expression load sends to the
// calendar functions: UTC, a zone without daylight saving time, a zone with
// it, and a zone with an offset of 45 minutes. The others had an offset
// with seconds before their first change.
var exZones = []string{"UTC", "Asia/Tokyo", "America/New_York", "Asia/Kathmandu"}

// exLocalTimes are the texts that the expression load sends to
// parse_timestamp: each form of a date, a time, and an offset, the ends of
// the range of TIMESTAMP, local times that America/New_York skips or reads
// twice, and texts of no form or of no day of the calendar.
var exLocalTimes = []string{
	"2026-01-15", "2026/1/5", " 2026-01-15 09:00 ", "2026-01-15t09:00:05", "2026-01-15T9:00:05.1234567",
	"2026-01-15 09:00 Z", "2026-01-15T09:00:00+09:00", "2026-01-15 09:00 -0530", "2026-01-15 09:00+05",
	"0001-01-01", "0001-01-01T00:00:00Z", "9999-12-31 23:59:59.999999", "9999-12-31T23:59:59.999999-01",
	"2026-03-08 02:30", "2026-11-01 01:30", "2026-03-08", "2026-11-01",
	"2026-02-30", "2026-01-15 24:00", "2026-01-15 23:59:60", "01/15/2026", "26-01-15", "2026-01-15 09:00 PST",
	"2026-01/15", "2026-01-15Z", "2026-01-15 09:00 +09:00:00",
}

// stringLiteral returns the text of the string literal e, which the
// calendar functions take for their unit and the load for their time zone.
func stringLiteral(e syntax.Expr) (string, error) {
	lit, ok := e.(*syntax.Literal)
	if !ok || lit.Kind != syntax.LiteralString {
		return "", notRunForm("a unit or a time zone that is not a string literal")
	}
	return lit.Text, nil
}

// zoneLiteral returns the location of the time zone that the string
// literal e names.
func zoneLiteral(e syntax.Expr) (*time.Location, error) {
	tz, err := stringLiteral(e)
	if err != nil {
		return nil, err
	}
	return loadZone(tz)
}

// loadZone returns the location of the time zone of the name tz.
func loadZone(tz string) (*time.Location, error) {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, notRunForm("the time zone %q, which the load does not send", tz)
	}
	return loc, nil
}

// zoneArg returns the location of the time zone of the argument e of a
// calendar function: a string literal, or a parameter whose value is the
// name of a time zone.
func zoneArg(ev *evaluator, e syntax.Expr) (*time.Location, error) {
	p, ok := e.(*syntax.Param)
	if !ok {
		return zoneLiteral(e)
	}
	o, err := ev.eval(p, types.Of(types.String))
	if err != nil {
		return nil, err
	}
	if o.v.String == nil {
		return nil, notRunForm("a time zone parameter of the value %s", rowText([]Value{o.v}))
	}
	return loadZone(*o.v.String)
}

// calendarArgs returns the unit and the outcome of the value of a call of
// date_trunc or date_part with the arguments args: (unit, ts, tz) with the
// location of tz, or (unit, d) with no location.
func calendarArgs(ev *evaluator, args []syntax.Expr) (string, outcome, *time.Location, error) {
	if len(args) != 2 && len(args) != 3 {
		return "", outcome{}, nil, notRunForm("a call with %d arguments, and the function takes 2 or 3", len(args))
	}
	unit, err := stringLiteral(args[0])
	if err != nil {
		return "", outcome{}, nil, err
	}
	want := types.Of(types.Date)
	var loc *time.Location
	if len(args) == 3 {
		want = types.Of(types.Timestamp)
		if loc, err = zoneArg(ev, args[2]); err != nil {
			return "", outcome{}, nil, err
		}
	}
	x, err := ev.eval(args[1], want)
	if err != nil {
		return "", outcome{}, nil, err
	}
	if k := x.t.ValueType().Kind(); k != want.Kind() && k != 0 {
		return "", outcome{}, nil, notRunForm("a calendar function of %s with %d arguments", x.t, len(args))
	}
	return strings.ToLower(unit), x, loc, nil
}

// civilOf returns the year, the month, and the day of the DATE v.
func civilOf(v Value) (int, time.Month, int) {
	y, m, d := time.UnixMilli(dateDays(v) * 86_400_000).UTC().Date()
	return y, m, d
}

// dateOutcome returns the DATE y-m-d, which Go normalizes, or the failure
// of a date outside the range of DATE.
func dateOutcome(y int, m time.Month, d int, t types.Type) outcome {
	n := time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
	if n.Year() < 1 || n.Year() > 9999 {
		return fail(t, failRange)
	}
	day, err := timeval.DateFromCivil(int64(n.Year()), int64(n.Month()), int64(n.Day()))
	if err != nil {
		panic("harness: " + err.Error())
	}
	return give(DateValue(day), t)
}

// dayStart returns the first instant of the day y-m-d in loc, which Go
// normalizes. ok is false when the clock does not read that midnight, or
// reads it twice: the load sends no such day.
func dayStart(y int, m time.Month, d int, loc *time.Location) (time.Time, bool) {
	y, m, d = time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Date()
	start := time.Date(y, m, d, 0, 0, 0, 0, loc)
	l := start.In(loc)
	before := start.Add(-time.Second).In(loc)
	return start, l.Hour() == 0 && l.Minute() == 0 && l.Second() == 0 && l.Day() == d && before.Day() != d
}

// dateTruncFunc is date_trunc(unit, ts, tz) and date_trunc(unit, d). For a
// TIMESTAMP, it is the start of the unit of the calendar in the time zone
// that holds ts (truncInstant). For a DATE, it is the first day of the
// unit.
func dateTruncFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	unit, x, loc, err := calendarArgs(ev, args)
	if err != nil {
		return outcome{}, err
	}
	firstDay := func(y int, m time.Month, d int, weekday time.Weekday) (int, time.Month, int) {
		switch unit {
		case "week":
			return y, m, d - (int(weekday)+6)%7
		case "month":
			return y, m, 1
		case "quarter":
			return y, (m-1)/3*3 + 1, 1
		}
		return y, time.January, 1
	}
	if loc == nil {
		switch unit {
		case "year", "quarter", "month", "week":
		default:
			return outcome{}, notRunForm("date_trunc of a DATE to the unit %q", unit)
		}
		t := typeOfArg(x, types.Date)
		return strict(t, NullValue(), []outcome{x}, func(vs []Value) outcome {
			y, m, d := civilOf(vs[0])
			y, m, d = firstDay(y, m, d, time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Weekday())
			return dateOutcome(y, m, d, t)
		}), nil
	}
	switch unit {
	case "second", "minute", "hour", "day", "week", "month", "quarter", "year":
	default:
		return outcome{}, notRunForm("date_trunc of the unit %q", unit)
	}
	t := typeOfArg(x, types.Timestamp)
	return strict(t, NullValue(), []outcome{x}, func(vs []Value) outcome {
		return timestampOutcome(truncInstant(unit, loc, timestampMicros(vs[0])), t)
	}), nil
}

// truncInstant returns date_trunc(unit, ts, tz) of the instant micros, in
// microseconds since 1970, on the clock of the time zone loc. A second
// starts at the instant cut to whole seconds. An hour or a minute starts at
// the instant at which the clock reads its start: where the clock skips
// that reading, at the instant at which it jumps over it, and where it reads
// it twice, at the later of the two instants that is not after ts, so that
// the start stays on the side of the change of the offset that ts is on. A
// unit of a day or longer starts at the first instant of its first day:
// where the clock skips 00:00:00, at the instant at which it jumps over
// it. A week starts on Monday.
func truncInstant(unit string, loc *time.Location, micros int64) int64 {
	sec := floorDiv(micros, 1_000_000)
	l := time.Unix(sec, 0).In(loc)
	_, off := l.Zone()
	wall := sec + int64(off)
	switch unit {
	case "second":
		return sec * 1_000_000
	case "minute", "hour":
		size := int64(60)
		if unit == "hour" {
			size = 3600
		}
		first, last := wallInstants(loc, wall-floorMod(wall, size))
		if last <= sec {
			return last * 1_000_000
		}
		return first * 1_000_000
	}
	y, m, d := l.Date()
	switch unit {
	case "week":
		d -= (int(l.Weekday()) + 6) % 7
	case "month":
		d = 1
	case "quarter":
		m, d = (m-1)/3*3+1, 1
	case "year":
		m, d = time.January, 1
	}
	first, _ := wallInstants(loc, time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Unix())
	return first * 1_000_000
}

// floorDiv returns a / b rounded toward minus infinity, and floorMod the
// remainder of it, from 0 up to b, for b > 0.
func floorDiv(a, b int64) int64 { return (a - floorMod(a, b)) / b }

func floorMod(a, b int64) int64 {
	r := a % b
	if r < 0 {
		r += b
	}
	return r
}

// wallInstants returns the first and the last instant, in Unix seconds, at
// which the clock of loc reads wall, a reading of the clock in seconds
// since 1970-01-01T00:00:00: one instant twice when the clock reads it
// once, and when it skips it, the instant at which it jumps over it. It
// reads the offsets of loc from the periods of the time zone around wall,
// which are within a day of it.
func wallInstants(loc *time.Location, wall int64) (first, last int64) {
	const day = 86_400
	first, last = math.MaxInt64, math.MinInt64
	jump := int64(math.MinInt64)
	prevOff, havePrev := 0, false
	for at := wall - 2*day; at < wall+2*day; {
		l := time.Unix(at, 0).In(loc)
		_, off := l.Zone()
		start, end := l.ZoneBounds()
		ps, pe := int64(math.MinInt64), int64(math.MaxInt64)
		if !start.IsZero() {
			ps = start.Unix()
		}
		if !end.IsZero() {
			pe = end.Unix()
		}
		if y := wall - int64(off); y >= ps && y < pe {
			first, last = min(first, y), max(last, y)
		}
		if havePrev && prevOff < off && ps+int64(prevOff) <= wall && wall < ps+int64(off) {
			jump = ps
		}
		if pe == math.MaxInt64 {
			break
		}
		prevOff, havePrev, at = off, true, pe
	}
	if first == math.MaxInt64 {
		return jump, jump
	}
	return first, last
}

// datePartFunc is date_part(unit, ts, tz) and date_part(unit, d): a field
// of the calendar of ts in the time zone, or of d, and for 'dow' the day of
// the week of ISO 8601, from 1 for Monday to 7 for Sunday.
func datePartFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	unit, x, loc, err := calendarArgs(ev, args)
	if err != nil {
		return outcome{}, err
	}
	fields := map[string]func(l time.Time) int{
		"year":    func(l time.Time) int { return l.Year() },
		"quarter": func(l time.Time) int { return (int(l.Month())-1)/3 + 1 },
		"month":   func(l time.Time) int { return int(l.Month()) },
		"day":     func(l time.Time) int { return l.Day() },
		"hour":    func(l time.Time) int { return l.Hour() },
		"minute":  func(l time.Time) int { return l.Minute() },
		"second":  func(l time.Time) int { return l.Second() },
		"dow":     func(l time.Time) int { return (int(l.Weekday())+6)%7 + 1 },
	}
	field, ok := fields[unit]
	if loc == nil && (unit == "hour" || unit == "minute" || unit == "second") {
		ok = false
	}
	if !ok {
		return outcome{}, notRunForm("date_part of the unit %q with %d arguments", unit, len(args))
	}
	return strict(int64Type, NullValue(), []outcome{x}, func(vs []Value) outcome {
		var l time.Time
		if loc == nil {
			y, m, d := civilOf(vs[0])
			l = time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
		} else {
			l = time.UnixMicro(timestampMicros(vs[0])).In(loc)
		}
		return give(Int64Value(int64(field(l))), int64Type)
	}), nil
}

// toDateFunc is to_date(ts, tz): the date of ts on the calendar of the time
// zone, which fails outside the range of DATE.
func toDateFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, notRunForm("to_date with %d arguments", len(args))
	}
	loc, err := zoneLiteral(args[1])
	if err != nil {
		return outcome{}, err
	}
	ts, err := ev.eval(args[0], types.Of(types.Timestamp))
	if err != nil {
		return outcome{}, err
	}
	t := types.Of(types.Date)
	return strict(t, NullValue(), []outcome{ts}, func(vs []Value) outcome {
		y, m, d := time.UnixMicro(timestampMicros(vs[0])).In(loc).Date()
		return dateOutcome(y, m, d, t)
	}), nil
}

// toTimestampFunc is to_timestamp(d, tz): the first instant of the day d in
// the time zone, which fails outside the range of TIMESTAMP.
func toTimestampFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, notRunForm("to_timestamp with %d arguments", len(args))
	}
	loc, err := zoneLiteral(args[1])
	if err != nil {
		return outcome{}, err
	}
	d, err := ev.eval(args[0], types.Of(types.Date))
	if err != nil {
		return outcome{}, err
	}
	t := types.Of(types.Timestamp)
	var problem error
	out := strict(t, NullValue(), []outcome{d}, func(vs []Value) outcome {
		y, m, day := civilOf(vs[0])
		start, ok := dayStart(y, m, day, loc)
		if !ok {
			problem = notRunForm("to_timestamp of a day whose midnight the time zone skips or repeats")
			return give(NullValue(), t)
		}
		return timestampOutcome(start.UnixMicro(), t)
	})
	return out, problem
}

// typeOfArg returns the type of the argument x, which the result of a
// function that rounds or moves it has, or the type of the kind k when x
// is NULL alone.
func typeOfArg(x outcome, k types.Kind) types.Type {
	if x.t.Kind() == 0 {
		return types.Of(k)
	}
	return x.t.NonNull()
}

// parseTimestampFunc is parse_timestamp(s, tz): the instant that the text s
// names, after the ASCII white space around it is cut. The text is a date,
// YYYY-M-D or YYYY/M/D, then optionally a time, H:MM or H:MM:SS with a
// fraction of 1 to 9 digits that is cut to microseconds, after a T, a t,
// or spaces, and then optionally an offset after spaces: Z, z, +hh:mm,
// +hhmm, or +hh, and the same with -. With an offset, it is the instant of
// the offset. Without one, it is the local time in tz, which fails when
// the clock skips it or reads it twice. A date alone is the first instant
// of the day in tz, and takes no offset. Any other text, a day that the
// calendar does not have, and a second 60 fail with INVALID_VALUE. An
// instant outside the range of TIMESTAMP fails with VALUE_OUT_OF_RANGE.
func parseTimestampFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, notRunForm("parse_timestamp with %d arguments", len(args))
	}
	loc, err := zoneLiteral(args[1])
	if err != nil {
		return outcome{}, err
	}
	s, err := ev.eval(args[0], stringType)
	if err != nil {
		return outcome{}, err
	}
	t := types.Of(types.Timestamp)
	var problem error
	out := strict(t, NullValue(), []outcome{s}, func(vs []Value) outcome {
		l, ok := scanLocalTime(strings.Trim(*vs[0].String, " \t\r\n"))
		switch {
		case !ok:
			return fail(t, failInvalid)
		case l.year == 0:
			problem = notRunForm("parse_timestamp of the year 0000")
			return give(NullValue(), t)
		}
		days := time.Date(l.year, time.Month(l.month), 1, 0, 0, 0, 0, time.UTC).AddDate(0, 1, -1).Day()
		if l.month < 1 || l.month > 12 || l.day < 1 || l.day > days {
			return fail(t, failInvalid)
		}
		if !l.hasTime {
			start, ok := dayStart(l.year, time.Month(l.month), l.day, loc)
			if !ok {
				problem = notRunForm("parse_timestamp of a day whose midnight the time zone skips or repeats")
				return give(NullValue(), t)
			}
			return timestampOutcome(start.UnixMicro(), t)
		}
		wall := time.Date(l.year, time.Month(l.month), l.day, l.hour, l.minute, l.second, 0, time.UTC)
		micros := wall.Unix()*1_000_000 + l.micros
		if l.hasOffset {
			return timestampOutcome(micros-l.offset*1_000_000, t)
		}
		at, ok := localInstant(wall, loc)
		if !ok {
			return fail(t, failInvalid)
		}
		return timestampOutcome(at*1_000_000+l.micros, t)
	})
	return out, problem
}

// localTime is the parts of a text of parse_timestamp. offset is in
// seconds east of UTC.
type localTime struct {
	year, month, day     int
	hasTime, hasOffset   bool
	hour, minute, second int
	micros, offset       int64
}

// scanLocalTime returns the parts of the text s of parse_timestamp, and
// false when s has no form that parse_timestamp takes. It does not check
// the calendar.
func scanLocalTime(s string) (localTime, bool) {
	var l localTime
	digits := func(min, max int) (int, bool) {
		n := 0
		for n < len(s) && n < max && '0' <= s[n] && s[n] <= '9' {
			n++
		}
		if n < min {
			return 0, false
		}
		v, _ := strconv.Atoi(s[:n])
		s = s[n:]
		return v, true
	}
	take := func(c byte) bool {
		if len(s) > 0 && s[0] == c {
			s = s[1:]
			return true
		}
		return false
	}
	var ok bool
	if l.year, ok = digits(4, 4); !ok || len(s) == 0 || s[0] != '-' && s[0] != '/' {
		return l, false
	}
	sep := s[0]
	s = s[1:]
	if l.month, ok = digits(1, 2); !ok || !take(sep) {
		return l, false
	}
	if l.day, ok = digits(1, 2); !ok {
		return l, false
	}
	if s == "" {
		return l, true
	}
	switch {
	case take('T'), take('t'):
	case len(s) > 0 && s[0] == ' ':
		s = strings.TrimLeft(s, " ")
	default:
		return l, false
	}
	l.hasTime = true
	if l.hour, ok = digits(1, 2); !ok || l.hour > 23 || !take(':') {
		return l, false
	}
	if l.minute, ok = digits(2, 2); !ok || l.minute > 59 {
		return l, false
	}
	if take(':') {
		if l.second, ok = digits(2, 2); !ok || l.second > 59 {
			return l, false
		}
		if take('.') {
			n := len(s)
			frac, ok := digits(1, 9)
			if !ok {
				return l, false
			}
			for n -= len(s); n < 9; n++ {
				frac *= 10
			}
			l.micros = int64(frac / 1000)
		}
	}
	s = strings.TrimLeft(s, " ")
	if s == "" {
		return l, true
	}
	l.hasOffset = true
	if s == "Z" || s == "z" {
		return l, true
	}
	sign := int64(1)
	switch {
	case take('+'):
	case take('-'):
		sign = -1
	default:
		return l, false
	}
	hh, ok := digits(2, 2)
	if !ok || hh > 23 {
		return l, false
	}
	mm := 0
	if s != "" {
		take(':')
		if mm, ok = digits(2, 2); !ok || mm > 59 {
			return l, false
		}
	}
	l.offset = sign * int64(hh*3600+mm*60)
	return l, s == ""
}

// localInstant returns the Unix seconds of the one instant at which the
// clock of loc reads the wall time wall, which is in UTC, and false when
// the clock reads it never or twice. The offsets of the zones of the load
// change at most once in a day.
func localInstant(wall time.Time, loc *time.Location) (int64, bool) {
	var found []int64
	for _, near := range []time.Duration{-36 * time.Hour, 0, 36 * time.Hour} {
		_, off := wall.Add(near).In(loc).Zone()
		at := wall.Unix() - int64(off)
		if _, o := time.Unix(at, 0).In(loc).Zone(); o == off && !slices.Contains(found, at) {
			found = append(found, at)
		}
	}
	if len(found) != 1 {
		return 0, false
	}
	return found[0], true
}

// maxMonths is more months than the range of DATE has.
const maxMonths = 12 * 10_000

// addMonthsFunc is add_months(d, months): the date months months after d,
// or before it for a negative months, on the last day of its month when the
// month has no day of d. It fails outside the range of DATE.
func addMonthsFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, notRunForm("add_months with %d arguments", len(args))
	}
	d, err := ev.eval(args[0], types.Of(types.Date))
	if err != nil {
		return outcome{}, err
	}
	n, err := ev.eval(args[1], int64Type)
	if err != nil {
		return outcome{}, err
	}
	t := typeOfArg(d, types.Date)
	return strict(t, NullValue(), []outcome{d, n}, func(vs []Value) outcome {
		months := *vs[1].Int64
		if months < -maxMonths || months > maxMonths {
			return fail(t, failRange)
		}
		y, m, day := civilOf(vs[0])
		first := time.Date(y, m+time.Month(months), 1, 0, 0, 0, 0, time.UTC)
		last := first.AddDate(0, 1, -1).Day()
		return dateOutcome(first.Year(), first.Month(), min(day, last), t)
	}), nil
}

// timeBucketFunc is time_bucket(width, ts, origin): the start of the bucket
// of the fixed width that holds ts, counted from origin, or from the Unix
// epoch without origin.
func timeBucketFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 && len(args) != 3 {
		return outcome{}, notRunForm("time_bucket with %d arguments", len(args))
	}
	width, err := ev.eval(args[0], types.Of(types.Interval))
	if err != nil {
		return outcome{}, err
	}
	ts, err := ev.eval(args[1], types.Of(types.Timestamp))
	if err != nil {
		return outcome{}, err
	}
	t := typeOfArg(ts, types.Timestamp)
	xs := []outcome{width, ts}
	if len(args) == 3 {
		origin, err := ev.eval(args[2], t)
		if err != nil {
			return outcome{}, err
		}
		xs = append(xs, origin)
	}
	return strict(t, NullValue(), xs, func(vs []Value) outcome {
		w := intervalMicros(vs[0])
		if w <= 0 {
			return fail(t, failInvalid)
		}
		var origin int64
		if len(vs) == 3 {
			origin = timestampMicros(vs[2])
		}
		d := new(big.Int).Sub(big.NewInt(timestampMicros(vs[1])), big.NewInt(origin))
		// Div rounds toward minus infinity for a positive divisor.
		q := new(big.Int).Div(d, big.NewInt(w))
		start := new(big.Int).Add(new(big.Int).Mul(q, big.NewInt(w)), big.NewInt(origin))
		if !start.IsInt64() {
			return fail(t, failRange)
		}
		return timestampOutcome(start.Int64(), t)
	}), nil
}

// percentileOf returns percentile(x, p) of the values vs of a group, as
// percentile_cont of the SQL standard defines it: with the values in
// order, the value at the place p times one less than their number, by a
// linear interpolation between the values around that place, which it
// computes exactly, and rounds to the nearest FLOAT64. It is NULL for no
// value. The load takes percentile of INT64.
func percentileOf(vs []Value, p *big.Rat) outcome {
	t := orNull(float64Type)
	if len(vs) == 0 {
		return give(NullValue(), t)
	}
	xs := make([]int64, len(vs))
	for i, v := range vs {
		xs[i] = *v.Int64
	}
	slices.Sort(xs)
	place := new(big.Rat).Mul(p, new(big.Rat).SetInt64(int64(len(xs)-1)))
	lo := new(big.Int).Quo(place.Num(), place.Denom())
	frac := new(big.Rat).Sub(place, new(big.Rat).SetInt(lo))
	i := int(lo.Int64())
	r := new(big.Rat).SetInt64(xs[i])
	if frac.Sign() > 0 {
		step := new(big.Rat).SetInt64(xs[i+1] - xs[i])
		r.Add(r, step.Mul(step, frac))
	}
	f, _ := r.Float64()
	return give(Float64Value(f+0), t)
}

// percentileArg returns p of a call of percentile: a numeric literal from
// 0 to 1.
func percentileArg(e syntax.Expr) (*big.Rat, error) {
	lit, ok := e.(*syntax.Literal)
	if !ok || (lit.Kind != syntax.LiteralDecimal && lit.Kind != syntax.LiteralFloat && lit.Kind != syntax.LiteralInt) {
		return nil, notRunForm("percentile with a p that is not a numeric literal")
	}
	p, ok := new(big.Rat).SetString(lit.Text)
	if !ok || p.Sign() < 0 || p.Cmp(big.NewRat(1, 1)) > 0 {
		return nil, notRunForm("percentile with p %s, which the load does not send", strconv.Quote(lit.Text))
	}
	return p, nil
}
