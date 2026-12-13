package harness

import (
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
// date_trunc, date_part, add_months, and time_bucket, and of the aggregate
// function percentile. They follow the
// rules of the functions with the time package of Go and big.Rat, and not
// the code of the server.

// float64Type is the type FLOAT64.
var float64Type = types.Of(types.Float64)

// exZones are the time zones that the expression load sends to the
// calendar functions: UTC, a zone without daylight saving time, a zone with
// it, and a zone with an offset of 45 minutes. The others had an offset
// with seconds before their first change. Their changes of the offset move
// the clock by whole hours, so the start of an hour or a minute keeps the
// offset of the instant, as dateTruncFunc computes it.
var exZones = []string{"UTC", "Asia/Tokyo", "America/New_York", "Asia/Kathmandu"}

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
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, notRunForm("the time zone %q, which the load does not send", tz)
	}
	return loc, nil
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
		if loc, err = zoneLiteral(args[2]); err != nil {
			return "", outcome{}, nil, err
		}
	}
	x, err := ev.eval(args[1], want)
	if err != nil {
		return "", outcome{}, nil, err
	}
	if k := x.t.Kind(); k != want.Kind() && k != 0 {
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
// that holds ts. A week starts on Monday. A unit of a day or longer starts
// at the first instant of its first day, which is its midnight in the time
// zones of the load. A shorter unit keeps the offset of ts. For a DATE, it
// is the first day of the unit.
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
		t := types.Of(types.Date)
		return strict(t, NullValue(), []outcome{x}, func(vs []Value) outcome {
			y, m, d := civilOf(vs[0])
			y, m, d = firstDay(y, m, d, time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Weekday())
			return dateOutcome(y, m, d, t)
		}), nil
	}
	t := types.Of(types.Timestamp)
	var trunc func(at time.Time) (time.Time, bool)
	switch unit {
	case "second", "minute", "hour":
		// The seconds of the clock, and the width, in whole seconds: the
		// ends of the range of TIMESTAMP are farther from 1970 than a
		// time.Duration reaches.
		width := map[string]int64{"second": 1, "minute": 60, "hour": 3600}[unit]
		trunc = func(at time.Time) (time.Time, bool) {
			_, off := at.In(loc).Zone()
			wall := at.Unix() + int64(off)
			r := wall % width
			if r < 0 {
				r += width
			}
			return time.Unix(at.Unix()-r, 0), true
		}
	case "day":
		trunc = func(at time.Time) (time.Time, bool) {
			y, m, d := at.In(loc).Date()
			return dayStart(y, m, d, loc)
		}
	case "week", "month", "quarter", "year":
		trunc = func(at time.Time) (time.Time, bool) {
			l := at.In(loc)
			y, m, d := l.Date()
			y, m, d = firstDay(y, m, d, l.Weekday())
			return dayStart(y, m, d, loc)
		}
	default:
		return outcome{}, notRunForm("date_trunc of the unit %q", unit)
	}
	var problem error
	out := strict(t, NullValue(), []outcome{x}, func(vs []Value) outcome {
		at, ok := trunc(time.UnixMicro(timestampMicros(vs[0])))
		if !ok {
			problem = notRunForm("date_trunc of a day whose midnight the time zone skips or repeats")
			return give(NullValue(), t)
		}
		return timestampOutcome(at.UnixMicro(), t)
	})
	return out, problem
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
	t := types.Of(types.Date)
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
	t := types.Of(types.Timestamp)
	width, err := ev.eval(args[0], types.Of(types.Interval))
	if err != nil {
		return outcome{}, err
	}
	ts, err := ev.eval(args[1], t)
	if err != nil {
		return outcome{}, err
	}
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
