package exec

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// MaxFillBuckets is the largest number of buckets that GROUP BY ... FILL
// makes in one run of a query.
const MaxFillBuckets = 100_000

// buckets is the sequence of the buckets of a Fill in one run: the start of
// the bucket of From, and each next start before end, the value of To.
type buckets struct {
	fill  *bind.Fill
	zone  timeval.Zone
	first timeval.Timestamp
	end   timeval.Timestamp
}

// fillBuckets evaluates the expressions of f, which read no row of the
// input, and returns its buckets. It counts the buckets before the Group
// reads a row, with no memory for them, and fails with SIZE_LIMIT_EXCEEDED
// when there are more than MaxFillBuckets. A NULL in From, To, the time
// zone, or the origin, a name that is no time zone, and a To before From
// fail with INVALID_VALUE. A width of time_bucket that is not STEP fails
// with INVALID_REQUEST.
func (r *run) fillBuckets(f *bind.Fill, env *bind.Env, left []types.Value) (*buckets, error) {
	from, err := fillValue(f.From, env, left, "FROM", f.At)
	if err != nil {
		return nil, err
	}
	to, err := fillValue(f.To, env, left, "TO", f.At)
	if err != nil {
		return nil, err
	}
	start := from.AsTimestamp()
	b := &buckets{fill: f, end: to.AsTimestamp()}
	if b.end.Micros() < start.Micros() {
		return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("TO of FILL at the offset %d is before FROM", f.At))
	}
	if f.Zone != nil {
		tz, err := fillValue(f.Zone, env, left, "TIME ZONE", f.At)
		if err != nil {
			return nil, err
		}
		if b.zone, err = timeval.LoadZone(tz.AsString()); err != nil {
			return nil, fillWithin(err, "TIME ZONE", f.At)
		}
		if b.first, err = timeval.DateTrunc(f.Unit, start, b.zone); err != nil {
			return nil, fillWithin(err, "FROM", f.At)
		}
	} else {
		w, err := f.Width.Eval(left, env)
		if err != nil {
			return nil, err
		}
		if w.IsNull() || w.AsInterval() != f.Step {
			return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("FILL at the offset %d: the width of time_bucket in the key of GROUP BY is not STEP", f.At))
		}
		var origin timeval.Timestamp
		if f.Origin != nil {
			o, err := fillValue(f.Origin, env, left, "the origin of time_bucket", f.At)
			if err != nil {
				return nil, err
			}
			origin = o.AsTimestamp()
		}
		if b.first, err = timeval.TimeBucket(f.Step, start, origin); err != nil {
			return nil, fillWithin(err, "FROM", f.At)
		}
	}
	n := 0
	for cur, ok := b.first, true; ok && cur.Micros() < b.end.Micros(); cur, ok = b.next(cur) {
		if n++; n > MaxFillBuckets {
			return nil, dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("FILL at the offset %d makes more than %d buckets, the limit of the buckets of GROUP BY ... FILL", f.At, MaxFillBuckets),
				dberr.Field(reasons.MetadataLimit, "fill_buckets"))
		}
		if err := r.acct.Pass(0); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// fillValue returns the value of x, an expression of FILL that what names,
// and fails with INVALID_VALUE when it is NULL.
func fillValue(x *bind.Expr, env *bind.Env, left []types.Value, what string, at int) (types.Value, error) {
	v, err := x.Eval(left, env)
	if err != nil {
		return types.Value{}, err
	}
	if v.IsNull() {
		//msgcheck:allow what is a constant of the callers, and the offset is a number
		return types.Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("%s of FILL at the offset %d is NULL", what, at))
	}
	return v, nil
}

// fillWithin returns err, an error of package timeval, with the part what
// of FILL at the offset at first in its message.
func fillWithin(err error, what string, at int) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return err
	}
	//msgcheck:allow what is a constant of the callers, and the offset is a number
	return e.Within(fmt.Sprintf("%s of FILL at the offset %d", what, at))
}

// The lengths of the units of date_trunc shorter than a day.
var (
	hour, _   = timeval.IntervalFromMicros(3_600_000_000)
	minute, _ = timeval.IntervalFromMicros(60_000_000)
	second, _ = timeval.IntervalFromMicros(1_000_000)
)

// next returns the start of the bucket after the bucket that starts at
// cur, and false when it is after the range of TIMESTAMP.
//
// A bucket of time_bucket ends after its width. A bucket of date_trunc of
// a day or longer ends where the next day, week, month, quarter, or year of
// the calendar starts on the clock of the zone, so a day of 23 or 25 hours
// is one bucket. A bucket of an hour, a minute, or a second ends where
// date_trunc first gives a later start, one unit or more after cur: an hour
// that the clock reads twice is two buckets, as date_trunc gives them.
func (b *buckets) next(cur timeval.Timestamp) (timeval.Timestamp, bool) {
	var d timeval.Date
	var err error
	// The units of a day or longer step on the calendar.
	//exhaustive:ignore
	switch b.fill.Unit {
	case 0:
		return cur.Add(b.fill.Step)
	case timeval.UnitHour:
		return b.nextShort(cur, hour)
	case timeval.UnitMinute:
		return b.nextShort(cur, minute)
	case timeval.UnitSecond:
		return b.nextShort(cur, second)
	}
	if d, err = cur.Date(b.zone); err != nil {
		return timeval.Timestamp{}, false
	}
	ok := true
	// The units shorter than a day returned above.
	//exhaustive:ignore
	switch b.fill.Unit {
	case timeval.UnitDay:
		d, ok = d.AddDays(1)
	case timeval.UnitWeek:
		d, ok = d.AddDays(7)
	case timeval.UnitMonth:
		d, err = timeval.AddMonths(d, 1)
	case timeval.UnitQuarter:
		d, err = timeval.AddMonths(d, 3)
	case timeval.UnitYear:
		d, err = timeval.AddMonths(d, 12)
	}
	if !ok || err != nil {
		return timeval.Timestamp{}, false
	}
	t, err := d.Start(b.zone)
	return t, err == nil
}

// nextShort returns the start of the bucket after cur of date_trunc to the
// unit of the length unit.
func (b *buckets) nextShort(cur timeval.Timestamp, unit timeval.Interval) (timeval.Timestamp, bool) {
	for t := cur; ; {
		var ok bool
		if t, ok = t.Add(unit); !ok {
			return timeval.Timestamp{}, false
		}
		n, err := timeval.DateTrunc(b.fill.Unit, t, b.zone)
		if err != nil {
			return timeval.Timestamp{}, false
		}
		if n.Micros() > cur.Micros() {
			return n, true
		}
	}
}

// passFilled passes the row of each group of all and of each bucket of bs
// to out: first the bucket of each start in order, with the group of its
// key, or the values of the aggregates over no row when no group has it,
// and then each other group, in the order of their first rows, such as the
// group of NULL. A bucket without a group takes no memory after its row.
func (r *run) passFilled(aggs []*bind.Aggregate, bs *buckets, all *groups, out emit) error {
	empty := make([]types.Value, len(aggs))
	for i, a := range aggs {
		s := a.Start()
		v, err := s.Result()
		if err != nil {
			return err
		}
		empty[i] = v
	}
	for cur, ok := bs.first, true; ok && cur.Micros() < bs.end.Micros(); cur, ok = bs.next(cur) {
		key := types.TimestampValue(cur)
		g, err := all.lookup(r, []types.Value{key})
		if err != nil {
			return err
		}
		var row []types.Value
		if g != nil {
			g.filled = true
			if row, err = g.row(); err != nil {
				return err
			}
		} else {
			row = append(make([]types.Value, 0, 1+len(empty)), key)
			row = append(row, empty...)
		}
		if more, err := r.pass(row, out); err != nil || !more {
			return err
		}
	}
	for _, g := range all.list {
		if g.filled {
			continue
		}
		row, err := g.row()
		if err != nil {
			return err
		}
		if more, err := r.pass(row, out); err != nil || !more {
			return err
		}
	}
	return nil
}

// pass passes the row of a group to out, and passes the turn through the
// account.
func (r *run) pass(row []types.Value, out emit) (bool, error) {
	more, err := out(row, account.ValuesMemorySize(row))
	if err != nil || !more {
		return false, err
	}
	return true, r.acct.Pass(0)
}
