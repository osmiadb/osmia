package bind

import (
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The functions of the time and of the IDs.

// Now is the kernel of now(). Its value is the transaction time of the Env,
// a TIMESTAMP in UTC. Every call in a run of a statement has the same value,
// and so has every statement of the transaction.
func (scalars) Now(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.expr(func(_ argValues, env *Env) (types.Value, error) {
			ts, err := timeval.TimestampFromUnix(env.Now.Unix(), int32(env.Now.Nanosecond()))
			if err != nil {
				return types.Value{}, dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("NOW() has no value: the transaction time %s is outside the range of TIMESTAMP, 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999Z", formatTimestampMsg(env.Now)))
			}
			return types.TimestampValue(ts), nil
		})
	}
}

// The calendar functions take the time zone as a STRING argument tz: a name
// of the IANA Time Zone Database that the embedded data has. zoneArg reads
// a string literal when it checks the call, and any other expression at
// each evaluation, so a name that the data does not have fails with
// INVALID_VALUE then. Every argument that is NULL makes the call NULL
// before its zone is read.

// zoneOf returns the zone of the argument i of a call from the values of
// its arguments.
type zoneOf func(vs argValues) (timeval.Zone, error)

// zoneArg returns the zone of the argument i of c.
func zoneArg(c *call, i int) (zoneOf, error) {
	if l, ok := c.written[i].(*syntax.Literal); ok && l.Kind == syntax.LiteralString {
		z, err := timeval.LoadZone(l.Text.Raw())
		if err != nil {
			return nil, within(err, c, l.At)
		}
		return func(argValues) (timeval.Zone, error) { return z, nil }, nil
	}
	at := c.written[i].Pos()
	return func(vs argValues) (timeval.Zone, error) {
		z, err := timeval.LoadZone(vs[i].AsString())
		if err != nil {
			return timeval.Zone{}, within(err, c, at)
		}
		return z, nil
	}, nil
}

// ToDate is the kernel of to_date(ts, tz).
func (scalars) ToDate(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		zone, err := zoneArg(c, 1)
		if err != nil {
			return nil, err
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			z, err := zone(vs)
			if err != nil {
				return types.Value{}, err
			}
			d, err := vs[0].AsTimestamp().Date(z)
			if err != nil {
				return types.Value{}, within(err, c, c.at)
			}
			return types.DateValue(d), nil
		})
	}
}

// ToTimestamp is the kernel of to_timestamp(d, tz).
func (scalars) ToTimestamp(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		zone, err := zoneArg(c, 1)
		if err != nil {
			return nil, err
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			z, err := zone(vs)
			if err != nil {
				return types.Value{}, err
			}
			ts, err := vs[0].AsDate().Start(z)
			if err != nil {
				return types.Value{}, within(err, c, c.at)
			}
			return types.TimestampValue(ts), nil
		})
	}
}

// ParseTimestamp is the kernel of parse_timestamp(s, tz). It reads the zone
// before the text, so a wrong zone fails even for a text with an offset.
func (scalars) ParseTimestamp(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		zone, err := zoneArg(c, 1)
		if err != nil {
			return nil, err
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			z, err := zone(vs)
			if err != nil {
				return types.Value{}, err
			}
			ts, err := timeval.ParseLocal(vs[0].AsString(), z)
			if err != nil {
				return types.Value{}, within(err, c, c.at)
			}
			return types.TimestampValue(ts), nil
		})
	}
}

// DateTruncStringLiteralTimestampString is the kernel of date_trunc(unit,
// ts, tz). The unit is a string literal, which the check of the call reads:
// a name that is no unit fails then, with INVALID_VALUE.
func (scalars) DateTruncStringLiteralTimestampString(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		u, err := timeval.ParseTruncUnit(literalText(c, 0))
		if err != nil {
			return nil, within(err, c, c.written[0].Pos())
		}
		zone, err := zoneArg(c, 2)
		if err != nil {
			return nil, err
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			z, err := zone(vs)
			if err != nil {
				return types.Value{}, err
			}
			ts, err := timeval.DateTrunc(u, vs[1].AsTimestamp(), z)
			if err != nil {
				return types.Value{}, within(err, c, c.at)
			}
			return types.TimestampValue(ts), nil
		})
	}
}

// DateTruncStringLiteralDate is the kernel of date_trunc(unit, d).
func (scalars) DateTruncStringLiteralDate(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		u, err := timeval.ParseDateTruncUnit(literalText(c, 0))
		if err != nil {
			return nil, within(err, c, c.written[0].Pos())
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			return types.DateValue(timeval.DateTruncDate(u, vs[1].AsDate())), nil
		})
	}
}

// DatePartStringLiteralTimestampString is the kernel of date_part(unit, ts,
// tz). It reads its unit as date_trunc does.
func (scalars) DatePartStringLiteralTimestampString(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		u, err := timeval.ParsePartUnit(literalText(c, 0))
		if err != nil {
			return nil, within(err, c, c.written[0].Pos())
		}
		zone, err := zoneArg(c, 2)
		if err != nil {
			return nil, err
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			z, err := zone(vs)
			if err != nil {
				return types.Value{}, err
			}
			return types.Int64Value(timeval.DatePart(u, vs[1].AsTimestamp(), z)), nil
		})
	}
}

// DatePartStringLiteralDate is the kernel of date_part(unit, d).
func (scalars) DatePartStringLiteralDate(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		u, err := timeval.ParseDatePartUnit(literalText(c, 0))
		if err != nil {
			return nil, within(err, c, c.written[0].Pos())
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			return types.Int64Value(timeval.DatePartDate(u, vs[1].AsDate())), nil
		})
	}
}

// AddMonths is the kernel of add_months(d, months).
func (scalars) AddMonths(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			d, err := timeval.AddMonths(vs[0].AsDate(), vs[1].AsInt64())
			if err != nil {
				return types.Value{}, within(err, c, c.at)
			}
			return types.DateValue(d), nil
		})
	}
}

// TimeBucket is the kernel of time_bucket(width, ts [, origin]). The origin
// is 1970-01-01T00:00:00Z when the call has none. An origin of a nominal
// type has the type of ts, as the result has the type of ts.
func (scalars) TimeBucket(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		hasOrigin := len(c.args) == 3
		if hasOrigin {
			o, ts := c.args[2].typ.NonNull(), c.args[1].typ.NonNull()
			if o.Kind() == types.Nominal && !o.Equal(ts) {
				return nil, typerule.Mismatch(c.written[2].Pos(), dberr.Sprintf("the function time_bucket takes an origin of the type of its argument 2 or TIMESTAMP, and the origin has the type %s and the argument 2 the type %s", dberr.IdentOf(o), dberr.IdentOf(ts)))
			}
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			var origin timeval.Timestamp
			if hasOrigin {
				origin = vs[2].AsTimestamp()
			}
			ts, err := timeval.TimeBucket(vs[0].AsInterval(), vs[1].AsTimestamp(), origin)
			if err != nil {
				return types.Value{}, within(err, c, c.at)
			}
			return types.TimestampValue(ts), nil
		})
	}
}

// originParam reads again the argument 2 of the call c of time_bucket, a
// parameter of the base type TIMESTAMP, with the nominal type of the origin
// of c, so that the parameter and the result have the type of the origin.
func (b callBinder) originParam(c *call, sc *scope) error {
	if len(c.args) < 3 || c.args[1] == nil || c.args[2] == nil {
		return nil
	}
	o := c.args[2].typ.NonNull()
	if _, ok := c.written[1].(*syntax.Param); !ok || o.Kind() != types.Nominal || c.args[1].typ.NonNull().Kind() != types.Timestamp {
		return nil
	}
	x, err := exprBinder(b).compileAs(c.written[1], sc, typerule.Expect{T: o})
	if err != nil {
		return err
	}
	c.args[1] = x
	return nil
}

// literalText returns the text of the string literal that is the argument
// i of c.
func literalText(c *call, i int) string {
	v, _ := c.args[i].eval(nil, nil)
	return v.AsString()
}

// within returns err, an error of package timeval, with the function of the
// call c and the offset at first in its message.
func within(err error, c *call, at int) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return err
	}
	return e.Within(fmt.Sprintf("the function %s at the offset %d", dberr.IdentOf(c.fn), at))
}

func formatTimestampMsg(t time.Time) dberr.Msg {
	u := t.UTC()
	y := u.Year()
	year := dberr.Sprintf("%04d", y)
	if y < 0 {
		year = dberr.Sprintf("-%04d", -y)
	}
	ns := u.Nanosecond()
	if ns == 0 {
		return dberr.Sprintf("%s-%02d-%02dT%02d:%02d:%02dZ", year, int(u.Month()), u.Day(), u.Hour(), u.Minute(), u.Second())
	}
	digits := 9
	for digits > 0 && ns%10 == 0 {
		ns /= 10
		digits--
	}
	return dberr.Sprintf("%s-%02d-%02dT%02d:%02d:%02d.%0*dZ", year, int(u.Month()), u.Day(), u.Hour(), u.Minute(), u.Second(), digits, ns)
}

func (scalars) Uuidv7(functions.Signature) scalarKernel {
	return newUUID(func(ids IDs) types.Value { return types.UUIDValue(ids.NewV7()) })
}

func (scalars) Uuidv4(functions.Signature) scalarKernel {
	return newUUID(func(ids IDs) types.Value { return types.UUIDValue(ids.NewV4()) })
}

// newUUID returns the kernel of a function that gives a new UUID at each
// evaluation: the value that gen takes from the IDs of the Env. The function
// is volatile, so the statement evaluates the call at each place where the
// order of the evaluation reaches it.
func newUUID(gen func(IDs) types.Value) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.expr(func(_ argValues, env *Env) (types.Value, error) { return gen(env.IDs), nil })
	}
}
