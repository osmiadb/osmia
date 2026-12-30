package bind

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// Fill is FILL of a GROUP BY of one key of the type TIMESTAMP, or of a
// nominal type over it: a call of date_trunc or of time_bucket. A grouped
// query with FILL gives a group for each bucket of the key from the bucket
// of From up to To, also for a bucket without rows. Its expressions read
// no column, so each has one value for a run of the query.
type Fill struct {
	// At is the offset of FILL in the statement.
	At int
	// From and To are the bounds of FILL. A value of From in a bucket starts
	// at the start of the bucket, and the last bucket starts before To.
	From, To EvalExpr
	// Unit is the unit of date_trunc for a key of date_trunc, and 0 for a
	// key of time_bucket.
	Unit timeval.Unit
	// Zone is the time zone of date_trunc: the expression of TIME ZONE, and
	// None for a key of time_bucket.
	Zone opt.Val[EvalExpr]
	// Step is the width of a bucket of time_bucket: the INTERVAL of STEP.
	// Width is the argument width of the key, which a run checks to be
	// Step, as a parameter can give it. Origin is the argument origin of
	// the key, or None. Width and Origin are None for date_trunc.
	Step          timeval.Interval
	Width, Origin opt.Val[EvalExpr]
}

// fillError returns the INVALID_REQUEST error of FILL at the offset at,
// which msg explains.
func fillError(at int, msg dberr.Msg) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("FILL at the offset %d: %s", at, msg))
}

// bindFill checks f, FILL of the GROUP BY of g, in the scope sc of the row
// of FROM. The keys of g are bound.
func (b binder) bindFill(f *syntax.Fill, g *grouping, sc *scope) (*Fill, error) {
	if n := len(g.query.Keys); n != 1 {
		return nil, fillError(f.At, dberr.Sprintf("GROUP BY has %d keys, and FILL takes a GROUP BY of one key", n))
	}
	kt := g.query.Keys[0].typ.NonNull()
	if kt.Kind() != types.Timestamp && !typerule.OverKind(kt, types.Timestamp) {
		return nil, fillError(f.At, dberr.Sprintf("the key of GROUP BY has the type %s, and FILL takes a key of the type TIMESTAMP", dberr.IdentOf(kt)))
	}
	out := &Fill{At: f.At}
	from, err := b.fillBound(f.From, kt, sc, dberr.Sprintf("FROM"))
	if err != nil {
		return nil, err
	}
	out.From = from.AsEval()
	to, err := b.fillBound(f.To, kt, sc, dberr.Sprintf("TO"))
	if err != nil {
		return nil, err
	}
	out.To = to.AsEval()
	key, _ := g.keys[0].(*syntax.Call)
	name := ""
	if key != nil {
		name = typerule.LowerASCII(key.Name.Name)
	}
	switch name {
	case "date_trunc":
		step, ok := f.Step.(*syntax.Literal)
		if !ok || step.Kind != syntax.LiteralString {
			return nil, typerule.Mismatch(f.Step.Pos(), dberr.Sprintf("STEP of FILL takes a string literal"))
		}
		err = b.fillDateTrunc(f, key, step, sc, out)
	case "time_bucket":
		err = b.fillTimeBucket(f, key, sc, out)
	default:
		if !isFillStepSyntax(f.Step) {
			return nil, typerule.Mismatch(f.Step.Pos(), dberr.Sprintf("STEP of FILL takes an interval literal or a string literal"))
		}
		err = fillError(f.At, dberr.Sprintf("the key of GROUP BY is not a call of date_trunc or time_bucket"))
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

func isFillStepSyntax(e syntax.Expr) bool {
	switch s := e.(type) {
	case *syntax.Literal:
		return s.Kind == syntax.LiteralString || s.Kind == syntax.LiteralInterval
	case *syntax.Unary:
		_, ok := typerule.NegativeInterval(s)
		return ok
	}
	return false
}

// fillBound checks the bound e of FILL, which clause names: an expression of
// the type kt of the key, or of TIMESTAMP, that reads no column: of FROM, or
// of a query that encloses it. A parameter there has the type kt.
func (b binder) fillBound(e syntax.Expr, kt types.Type, sc *scope, clause dberr.Msg) (*Expr, error) {
	x, err := b.compileAs(e, sc, typerule.Expect{T: kt})
	if err != nil {
		return nil, err
	}
	if t := x.typ.NonNull(); !typerule.IsNull(x.typ) && !t.Equal(kt) && t.Kind() != types.Timestamp {
		return nil, typerule.Mismatch(e.Pos(), dberr.Sprintf("%s of FILL takes a value of the type %s of the key of GROUP BY, or of TIMESTAMP, and the expression has the type %s", clause, dberr.IdentOf(kt), dberr.IdentOf(x.typ)))
	}
	if !x.Deps.None() {
		return nil, fillError(e.Pos(), dberr.Sprintf("%s of FILL reads a column, and takes an expression that reads none", clause))
	}
	return x, nil
}

// fillArg checks the expression e that FILL reads with the key of GROUP BY,
// in the scope sc: TIME ZONE, or an argument of time_bucket. It takes the
// type kind, or a nominal type over it, as an argument of a scalar function
// does, and reads no column: of FROM, or of a query that encloses it. what
// names e in an error.
func (b binder) fillArg(e syntax.Expr, kind types.Kind, sc *scope, what dberr.Msg) (*Expr, error) {
	want, err := b.argWant(e, typerule.Expect{T: types.Of(kind), BaseArg: true})
	if err != nil {
		return nil, err
	}
	x, err := b.compileAs(e, sc, want)
	if err != nil {
		return nil, err
	}
	if t := x.typ.NonNull(); !typerule.IsNull(x.typ) && t.Kind() != kind && !typerule.OverKind(t, kind) {
		return nil, typerule.Mismatch(e.Pos(), dberr.Sprintf("%s takes a value of the type %s, and the expression has the type %s", what, dberr.IdentOf(types.Of(kind)), dberr.IdentOf(x.typ)))
	}
	if !x.Deps.None() {
		return nil, fillError(e.Pos(), dberr.Sprintf("%s reads a column, and FILL takes an expression that reads none", what))
	}
	return x, nil
}

// fillDateTrunc checks STEP and TIME ZONE of f for the key key, a call of
// date_trunc of a TIMESTAMP. STEP is one unit of the call, as '1 day' or
// '1 days', and TIME ZONE is the time zone of the call.
func (b binder) fillDateTrunc(f *syntax.Fill, key *syntax.Call, step *syntax.Literal, sc *scope, out *Fill) error {
	// The check of the key read its unit, a string literal.
	out.Unit, _ = timeval.ParseTruncUnit(key.Args[0].(*syntax.Literal).Text.Raw())
	u, ok := stepUnit(step.Text.Raw())
	if !ok {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("STEP of FILL at the offset %d is not one unit of date_trunc, such as '1 day' or '1 days'", step.At))
	}
	if u != out.Unit {
		return fillError(step.At, dberr.Sprintf("STEP is another unit than the unit of date_trunc in the key of GROUP BY"))
	}
	if f.TimeZone == nil {
		return fillError(f.At, dberr.Sprintf("FILL of a key of date_trunc takes TIME ZONE, the time zone of the call"))
	}
	zone, err := b.fillArg(f.TimeZone, types.String, sc, dberr.Sprintf("TIME ZONE of FILL"))
	if err != nil {
		return err
	}
	out.Zone = zone.AsOptEval()
	if !syntax.SameExpr(key.Args[2], f.TimeZone) {
		return fillError(f.TimeZone.Pos(), dberr.Sprintf("TIME ZONE is not the expression of the time zone of date_trunc in the key of GROUP BY"))
	}
	return nil
}

// stepUnit returns the unit of date_trunc that text, the STEP of FILL,
// names: '1 <unit>', or '1 <unit>s'.
func stepUnit(text string) (timeval.Unit, bool) {
	n, name, ok := strings.Cut(text, " ")
	if !ok || n != "1" {
		return 0, false
	}
	u, err := timeval.ParseTruncUnit(strings.TrimSuffix(name, "s"))
	return u, err == nil
}

// fillTimeBucket checks STEP of f for the key key, a call of time_bucket:
// a positive interval literal, which the width of the call
// has when the query runs. f has no TIME ZONE.
func (b binder) fillTimeBucket(f *syntax.Fill, key *syntax.Call, sc *scope, out *Fill) error {
	var raw string
	switch s := f.Step.(type) {
	case *syntax.Literal:
		if s.Kind != syntax.LiteralInterval {
			return typerule.Mismatch(f.Step.Pos(), dberr.Sprintf("STEP of FILL for time_bucket takes an interval literal"))
		}
		raw = s.Text.Raw()
	case *syntax.Unary:
		lit, ok := typerule.NegativeInterval(s)
		if !ok {
			return typerule.Mismatch(f.Step.Pos(), dberr.Sprintf("STEP of FILL for time_bucket takes an interval literal"))
		}
		raw = "-" + lit.Text.Raw()
	default:
		return typerule.Mismatch(f.Step.Pos(), dberr.Sprintf("STEP of FILL for time_bucket takes an interval literal"))
	}
	if f.TimeZone != nil {
		return fillError(f.TimeZone.Pos(), dberr.Sprintf("FILL of a key of time_bucket takes no TIME ZONE"))
	}
	iv, err := timeval.ParseUnitInterval(raw)
	if err != nil {
		if e, ok := errors.AsType[*dberr.Error](err); ok {
			return e.Within(fmt.Sprintf("STEP of FILL at the offset %d", f.Step.Pos()))
		}
		return err
	}
	if iv.Micros() <= 0 {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("STEP of FILL at the offset %d is not a positive INTERVAL", f.Step.Pos()))
	}
	out.Step = iv
	width, err := b.fillArg(key.Args[0], types.Interval, sc, dberr.Sprintf("the width of time_bucket in the key of GROUP BY ... FILL"))
	if err != nil {
		return err
	}
	out.Width = width.AsOptEval()
	if len(key.Args) == 3 {
		origin, err := b.fillArg(key.Args[2], types.Timestamp, sc, dberr.Sprintf("the origin of time_bucket in the key of GROUP BY ... FILL"))
		if err != nil {
			return err
		}
		out.Origin = origin.AsOptEval()
	}
	return nil
}
