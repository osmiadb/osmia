package harness

import (
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	// The time zones of date_trunc and date_part come with the binary of
	// the server, so the checks take them from the binary of the test too.
	_ "time/tzdata"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The models of the time functions of the load, date_trunc, date_part, and
// time_bucket, and of the aggregate function percentile. They follow the
// rules of the functions with the time package of Go and big.Rat, and not
// the code of the server.

// float64Type is the type FLOAT64.
var float64Type = types.Of(types.Float64)

// stringLiteral returns the text of the string literal e, which date_trunc
// and date_part take for their unit and their time zone.
func stringLiteral(e syntax.Expr) (string, error) {
	lit, ok := e.(*syntax.Literal)
	if !ok || lit.Kind != syntax.LiteralString {
		return "", notRunForm("a unit or a time zone that is not a string literal")
	}
	return lit.Text, nil
}

// timeArgs returns the unit, the TIMESTAMP outcome, and the location of a
// call of date_trunc or date_part with the arguments args: the time zone of
// the third argument, or UTC without one.
func timeArgs(ev *evaluator, args []syntax.Expr) (string, outcome, *time.Location, error) {
	if len(args) != 2 && len(args) != 3 {
		return "", outcome{}, nil, notRunForm("a call with %d arguments, and the function takes 2 or 3", len(args))
	}
	unit, err := stringLiteral(args[0])
	if err != nil {
		return "", outcome{}, nil, err
	}
	ts, err := ev.eval(args[1], types.Of(types.Timestamp))
	if err != nil {
		return "", outcome{}, nil, err
	}
	if k := ts.t.Kind(); k != types.Timestamp && k != 0 {
		return "", outcome{}, nil, notRunForm("a time function of %s", ts.t)
	}
	loc := time.UTC
	if len(args) == 3 {
		tz, err := stringLiteral(args[2])
		if err != nil {
			return "", outcome{}, nil, err
		}
		if loc, err = time.LoadLocation(tz); err != nil {
			return "", outcome{}, nil, notRunForm("the time zone %q, which the load does not send", tz)
		}
	}
	return strings.ToLower(unit), ts, loc, nil
}

// dateTruncFunc is date_trunc(unit, ts, tz): the start of the unit of the
// calendar in the time zone that holds ts. A week starts on Monday. A unit
// of a day or longer starts at the first instant of its first day, which is
// its midnight in the time zones of the load. A shorter unit keeps the
// offset of ts.
func dateTruncFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	unit, ts, loc, err := timeArgs(ev, args)
	if err != nil {
		return outcome{}, err
	}
	t := types.Of(types.Timestamp)
	var trunc func(at time.Time) (time.Time, bool)
	day := func(y int, m time.Month, d int) (time.Time, bool) {
		start := time.Date(y, m, d, 0, 0, 0, 0, loc)
		// A midnight that the time zone skips has no instant: the load
		// sends no such day.
		l := start.In(loc)
		return start, l.Hour() == 0 && l.Minute() == 0 && l.Day() == d
	}
	switch unit {
	case "second", "minute", "hour":
		width := map[string]time.Duration{"second": time.Second, "minute": time.Minute, "hour": time.Hour}[unit]
		trunc = func(at time.Time) (time.Time, bool) {
			l := at.In(loc)
			_, off := l.Zone()
			wall := time.Duration(l.Unix()+int64(off))*time.Second + time.Duration(l.Nanosecond())
			return at.Add(-(wall % width)), true
		}
	case "day":
		trunc = func(at time.Time) (time.Time, bool) {
			y, m, d := at.In(loc).Date()
			return day(y, m, d)
		}
	case "week":
		trunc = func(at time.Time) (time.Time, bool) {
			l := at.In(loc)
			back := (int(l.Weekday()) + 6) % 7
			y, m, d := l.AddDate(0, 0, -back).Date()
			return day(y, m, d)
		}
	case "month", "quarter", "year":
		trunc = func(at time.Time) (time.Time, bool) {
			y, m, _ := at.In(loc).Date()
			switch unit {
			case "quarter":
				m = (m-1)/3*3 + 1
			case "year":
				m = time.January
			}
			return day(y, m, 1)
		}
	default:
		return outcome{}, notRunForm("date_trunc of the unit %q", unit)
	}
	var problem error
	out := strict(t, NullValue(), []outcome{ts}, func(vs []Value) outcome {
		at, ok := trunc(time.UnixMicro(timestampMicros(vs[0])))
		if !ok {
			problem = notRunForm("date_trunc of a day whose midnight the time zone skips")
			return give(NullValue(), t)
		}
		return timestampOutcome(at.UnixMicro(), t)
	})
	return out, problem
}

// datePartFunc is date_part(unit, ts, tz): a field of the calendar of ts in
// the time zone, and for 'dow' the day of the week of ISO 8601, from 1 for
// Monday to 7 for Sunday.
func datePartFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	unit, ts, loc, err := timeArgs(ev, args)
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
	if !ok {
		return outcome{}, notRunForm("date_part of the unit %q", unit)
	}
	return strict(int64Type, NullValue(), []outcome{ts}, func(vs []Value) outcome {
		return give(Int64Value(int64(field(time.UnixMicro(timestampMicros(vs[0])).In(loc)))), int64Type)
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
