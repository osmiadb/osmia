package bind

import (
	"maps"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/dberr/dberrtest"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The error of the value of a literal puts the literal and its offset in
// front of the message, and keeps the reason and the metadata of the error.
func TestTheErrorOfALiteralKeepsTheMetadata(t *testing.T) {
	inner := dberr.New(reasons.SizeLimitExceeded, "the value is too large", dberr.Field(reasons.MetadataLimit, "computed_value"))
	for _, c := range []struct {
		err    error
		prefix string
	}{
		{typerule.LiteralError(inner, 5), "the literal at the offset 5: "},
		{typerule.InLiteral(inner, "CAST", 5), "the CAST at the offset 5: "},
	} {
		if reasonOf(c.err) != reasons.SizeLimitExceeded || !strings.HasPrefix(c.err.Error(), c.prefix) {
			t.Errorf("the error = %q, want SIZE_LIMIT_EXCEEDED that begins with %q", c.err, c.prefix)
		}
		if got := dberrtest.Metadata(t, c.err); !maps.Equal(got, map[string]string{"limit": "computed_value"}) {
			t.Errorf("the error %q has the metadata %v, want limit=computed_value", c.err, got)
		}
	}
}

// While the binder checks an input row of a statement with ON ROW ERROR
// SKIP, a literal of a known type without a value of it binds to an
// expression of the type whose evaluation fails with the error of the
// literal. Elsewhere, the same literal fails the binding with that error. A
// number whose place expects no type, and an error of the types, fail the
// binding in both.
func TestALiteralOfAnInputRowFailsWhenItIsEvaluated(t *testing.T) {
	decimal42, err := types.DecimalOf(4, 2)
	if err != nil {
		t.Fatal(err)
	}
	dates, err := types.ArrayOf(types.Of(types.Date))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql  string
		want types.Type
		typ  string
		err  reasons.Error
	}{
		{"'2024-13-01'", types.Of(types.Date), "DATE", reasons.InvalidValue},
		{"DATE '2024-13-01'", types.Type{}, "DATE", reasons.InvalidValue},
		{"X'ABC'", types.Of(types.Bytes), "BYTES", reasons.InvalidValue},
		{"X'ZZ'", types.Type{}, "BYTES", reasons.InvalidValue},
		{"99999999999999999999", types.Of(types.Int64), "INT64", reasons.ValueOutOfRange},
		{"-1", types.Of(types.Uint64), "UINT64", reasons.ValueOutOfRange},
		{"123.456", decimal42, "DECIMAL(4, 2)", reasons.ValueOutOfRange},
		{"1e400", types.Of(types.Float64), "FLOAT64", reasons.ValueOutOfRange},
		{"ARRAY['2024-13-01']", dates, "Array(DATE)", reasons.InvalidValue},
	} {
		x := compileLiteralRow(t, c.sql, c.want, true)
		if x == nil {
			continue
		}
		if got := x.Type().String(); got != c.typ {
			t.Errorf("%s: the expression has the type %s, want %s", c.sql, got, c.typ)
		}
		if _, err := x.Eval(nil, nil); reasonOf(err) != c.err {
			t.Errorf("%s: the evaluation = %v, want %s", c.sql, err, c.err.Reason())
		}
		if _, err := compileLiteral(t, c.sql, c.want, false); reasonOf(err) != c.err {
			t.Errorf("%s outside an input row: %v, want %s", c.sql, err, c.err.Reason())
		}
	}
	for _, c := range []struct {
		sql             string
		inRow, outOfRow reasons.Error
	}{
		{"99999999999999999999", reasons.ValueOutOfRange, reasons.ValueOutOfRange},
		{"1e400", reasons.ValueOutOfRange, reasons.ValueOutOfRange},
		{"DATE '2024-13-01' + TRUE", reasons.TypeMismatch, reasons.InvalidValue},
	} {
		if _, err := compileLiteral(t, c.sql, types.Type{}, true); reasonOf(err) != c.inRow {
			t.Errorf("%s in an input row: %v, want %s", c.sql, err, c.inRow.Reason())
		}
		if _, err := compileLiteral(t, c.sql, types.Type{}, false); reasonOf(err) != c.outOfRow {
			t.Errorf("%s outside an input row: %v, want %s", c.sql, err, c.outOfRow.Reason())
		}
	}
}

// compileLiteral checks the expression sql where its place expects want,
// in an input row of a statement with ON ROW ERROR SKIP when deferred is
// true.
func compileLiteral(t *testing.T, sql string, want types.Type, deferred bool) (*Expr, error) {
	t.Helper()
	e, perr := syntax.ParseExpression(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	b := newBinder(bindConfig{}, nil, 0)
	b.s.ec.deferRowLiteral = deferred
	return exprBinder(b).compileAs(e, newScope(nil), typerule.Expect{T: want})
}

// compileLiteralRow is compileLiteral that fails the test when the binding
// fails.
func compileLiteralRow(t *testing.T, sql string, want types.Type, deferred bool) *Expr {
	t.Helper()
	x, err := compileLiteral(t, sql, want, deferred)
	if err != nil {
		t.Errorf("%s in an input row: %v, want an expression", sql, err)
		return nil
	}
	return x
}
