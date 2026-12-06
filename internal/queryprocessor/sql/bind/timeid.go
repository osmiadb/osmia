package bind

import (
	"errors"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
				//msgcheck:allow the transaction time is the leader time, not a value of the data
				return types.Value{}, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("NOW() has no value: the transaction time %s is outside the range of TIMESTAMP, 0001-01-01T00:00:00Z to 9999-12-31T23:59:59.999999Z", env.Now.UTC().Format(time.RFC3339Nano)))
			}
			return types.TimestampValue(ts), nil
		})
	}
}

// DateTrunc is the kernel of date_trunc(unit, ts [, tz]). The unit and the
// time zone are string literals, which the check of the call reads: a
// name that is no unit or no zone fails then, with INVALID_VALUE. Without
// tz, the zone is the zone of the type of ts. The result is a TIMESTAMP
// without a time zone, as for every zone of ts.
func (scalars) DateTrunc(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		z, err := callZone(c)
		if err != nil {
			return nil, err
		}
		u, err := timeval.ParseTruncUnit(literalText(c, 0))
		if err != nil {
			return nil, within(err, c, c.written[0].Pos())
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			ts, err := timeval.DateTrunc(u, vs[1].AsTimestamp(), z)
			if err != nil {
				return types.Value{}, within(err, c, c.at)
			}
			return types.TimestampValue(ts), nil
		})
	}
}

// DatePart is the kernel of date_part(unit, ts [, tz]). It reads its unit
// and its zone as DateTrunc does.
func (scalars) DatePart(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		z, err := callZone(c)
		if err != nil {
			return nil, err
		}
		u, err := timeval.ParsePartUnit(literalText(c, 0))
		if err != nil {
			return nil, within(err, c, c.written[0].Pos())
		}
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			return types.Int64Value(timeval.DatePart(u, vs[1].AsTimestamp(), z)), nil
		})
	}
}

// TimeBucket is the kernel of time_bucket(width, ts [, origin]). The origin
// is 1970-01-01T00:00:00Z when the call has none.
func (scalars) TimeBucket(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		hasOrigin := len(c.args) == 3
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

// callZone returns the time zone of the call c of date_trunc or date_part:
// the zone that its third argument names, or the zone of the type of its
// second argument.
func callZone(c *call) (timeval.Zone, error) {
	if len(c.args) < 3 {
		return c.args[1].typ.Zone(), nil
	}
	z, err := timeval.LoadZone(literalText(c, 2))
	if err != nil {
		return timeval.Zone{}, within(err, c, c.written[2].Pos())
	}
	return z, nil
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
	//msgcheck:allow the name is the name of a function of the DB, and the offset is a number
	return e.Within(fmt.Sprintf("the function %s at the offset %d", c.name, at))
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
