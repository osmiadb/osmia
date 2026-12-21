package bind

import (
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// A call finds its function by the name without case. A name that no
// function has fails with SQL_SYNTAX at the name. A function that this
// server does not run in an expression, such as unnest, fails with
// UNIMPLEMENTED.
func TestACallFindsItsFunctionByNameWithoutCase(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for _, c := range []struct {
		sql  string
		want failure
	}{
		{"SELECT no_such_function(1) AS n", failure{reasons.SqlSyntax, "7"}},
		{"SELECT id FROM t WHERE id = No_Such_Function()", failure{reasons.SqlSyntax, "28"}},
		{"SELECT count(*) AS n FROM t", failure{}},
		{"SELECT COUNT(DISTINCT id) AS n FROM t", failure{}},
		{"SELECT Sum(id) AS n FROM t", failure{}},
		{"SELECT unnest(ARRAY[1]) AS n", failure{reason: reasons.Unimplemented}},
		{"SELECT Char_Length(name) AS n FROM t", failure{}},
		{"SELECT Lower(name) AS n FROM t", failure{}},
		{"SELECT NULLIF(id, 1) AS n FROM t", failure{}},
	} {
		_, err := bindIn(t, c.sql, cat, cat)
		if got := failureOf(t, err); got != c.want {
			t.Errorf("%s: %v (%+v), want %+v", c.sql, err, got, c.want)
		}
	}
}

// A call has the form that its function takes: * and DISTINCT only where a
// form of the function takes them, and a number of arguments that the
// parameters of the form take. Another call fails with SQL_SYNTAX at the
// name of the function.
func TestACallHasAFormOfItsFunction(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for _, sql := range []string{
		"SELECT lower(*) AS v",
		"SELECT lower(DISTINCT 'a') AS v",
		"SELECT coalesce(*) AS v",
		"SELECT nullif(DISTINCT 1, 2) AS v",
		"SELECT min(DISTINCT id) AS v FROM t",
		"SELECT sum(*) AS v FROM t",
		"SELECT lower() AS v",
		"SELECT lower('a', 'b') AS v",
		"SELECT trim('a', 'b', 'c') AS v",
		"SELECT substring('a') AS v",
		"SELECT now(1) AS v",
		"SELECT json_object('a') AS v",
		"SELECT json_object('a', 1, 'b') AS v",
		"SELECT coalesce() AS v",
		"SELECT nullif(1) AS v",
		"SELECT count(id, id) AS v FROM t",
		"SELECT date_trunc('day') AS v",
		"SELECT date_part('day', DATE '2026-01-15', 'UTC', 'UTC') AS v",
		"SELECT to_date(NOW()) AS v",
	} {
		_, err := bindIn(t, sql, cat, cat)
		name := strings.Index(sql, "SELECT ") + len("SELECT ")
		if got, want := failureOf(t, err), (failure{reasons.SqlSyntax, strconv.Itoa(name)}); got != want {
			t.Errorf("%s: %v (%+v), want %+v", sql, err, got, want)
		}
	}
	for _, sql := range []string{
		"SELECT trim('a') AS v",
		"SELECT trim('a', 'b') AS v",
		"SELECT substring('a', 1) AS v",
		"SELECT substring('a', 1, 2) AS v",
		"SELECT json_object() AS v",
		"SELECT json_object('a', 1, 'b', 2) AS v",
		"SELECT json_array() AS v",
		"SELECT json_array(1, 'a', NULL) AS v",
		"SELECT date_trunc('day', NOW(), 'UTC') AS v",
		"SELECT date_trunc('month', DATE '2026-01-15') AS v",
	} {
		if _, err := bindIn(t, sql, cat, cat); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

// An argument has a type that the parameter of a signature of the form
// takes. Another argument fails with TYPE_MISMATCH at the argument. NULL
// alone has every type, and the call then takes the first signature.
func TestAnArgumentHasATypeOfItsParameter(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for _, c := range []struct {
		sql string
		arg string
	}{
		{"SELECT lower(id) AS v FROM t", "id"},
		{"SELECT substring(name, name) AS v FROM t", "name)"},
		{"SELECT byte_length(1) AS v", "1"},
		{"SELECT abs(name) AS v FROM t", "name"},
		{"SELECT round(1.5, id) AS v FROM t", "id"},
		{"SELECT round(id, 1) AS v FROM t", "id"},
		{"SELECT json_value('{}', 1) AS v", "1"},
		{"SELECT json_array(MAP[1 => 2]) AS v", "MAP"},
		{"SELECT has(ARRAY[1], name) AS v FROM t", "name"},
		{"SELECT has(id, 1) AS v FROM t", "id"},
		{"SELECT has_any(ARRAY[1], ARRAY[name]) AS v FROM t", "ARRAY[name]"},
		{"SELECT length(name) AS v FROM t", "name"},
	} {
		_, err := bindIn(t, c.sql, cat, cat)
		if got, want := failureOf(t, err), (failure{reasons.TypeMismatch, strconv.Itoa(strings.LastIndex(c.sql, c.arg))}); got != want {
			t.Errorf("%s: %v (%+v), want %+v", c.sql, err, got, want)
		}
	}
	for _, c := range []struct {
		expr string
		want types.Type
	}{
		{"abs(-2)", types.Of(types.Int64)},
		{"abs(2.50)", decimalTypeOf(t, 3, 2)},
		{"byte_length(NULL)", nullableOf(t, types.Of(types.Int64))},
		{"byte_length(X'00')", types.Of(types.Int64)},
		{"round(NULL, 2)", nullableOf(t, decimalTypeOf(t, 38, 2))},
		{"round(2, 0)", decimalTypeOf(t, 38, 0)},
		{"round(-2, 1)", decimalTypeOf(t, 38, 1)},
		{"round(1.5e0, 2)", types.Of(types.Float64)},
		{"round_half_even(CAST(1 AS FLOAT64), 2)", types.Of(types.Float64)},
		{"json_value(NULL, '$')", nullableOf(t, types.Of(types.String))},
		{"json_set('{}', '$.a', NULL)", types.Of(types.JSON)},
		{"json_object('a', NULL)", types.Of(types.JSON)},
	} {
		s, err := bindIn(t, "SELECT "+c.expr+" AS v", cat, cat)
		if err != nil {
			t.Errorf("%s: %v", c.expr, err)
			continue
		}
		if got := s.(*Select).Items[0].typ; !got.Equal(c.want) {
			t.Errorf("%s has the type %s, want %s", c.expr, got, c.want)
		}
	}
}

// decimalTypeOf returns DECIMAL(p, s).
func decimalTypeOf(t *testing.T, p, s int) types.Type {
	t.Helper()
	d, err := types.DecimalOf(p, s)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// nullableOf returns Nullable(typ).
func nullableOf(t *testing.T, typ types.Type) types.Type {
	t.Helper()
	n, err := types.NullableOf(typ)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// function is a function that a test adds: compile checks a call of it, and
// a call of a volatile function is Volatile.
type function struct {
	name     string
	compile  func(b exprBinder, e *syntax.Call, sc *scope) (*Expr, error)
	volatile bool
}

// registerForTest adds f for the test t, and removes it at the end of t.
func registerForTest(t *testing.T, f function) {
	t.Helper()
	testCalls[f.name] = func(b exprBinder, e *syntax.Call, sc *scope) (*Expr, error) {
		x, err := f.compile(b, e, sc)
		if err == nil && f.volatile {
			x.Volatile = true
			callBinder(b).volatileCall()
		}
		return x, err
	}
	t.Cleanup(func() { delete(testCalls, f.name) })
}

// A call of a volatile function is Volatile, and so is each expression
// that takes it as an operand. A call reads no column when its arguments
// read none.
func TestACallOfAVolatileFunctionIsVolatile(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for _, c := range []struct {
		expr               string
		volatile, constant bool
	}{
		{"uuidv7()", true, true},
		{"UUIDV4()", true, true},
		{"char_length(CAST(uuidv7() AS STRING)) + id", true, false},
		{"-char_length(CAST(uuidv7() AS STRING))", true, true},
		{"CAST(uuidv7() AS STRING)", true, true},
		{"ARRAY[uuidv7(), uuidv4()]", true, true},
		{"uuidv7() IS NULL AND id = 1", true, false},
		{"lower(CAST(uuidv7() AS STRING))", true, true},
		{"now()", false, true},
		{"lower(name)", false, false},
		{"1 + 1", false, true},
		{"id = $p1", false, false},
	} {
		s, err := bindIn(t, "SELECT "+c.expr+" AS v FROM t", cat, cat)
		if err != nil {
			t.Errorf("%s: %v", c.expr, err)
			continue
		}
		x := s.(*Select).Items[0]
		if x.Volatile != c.volatile || x.Deps.None() != c.constant {
			t.Errorf("%s is Volatile %t and a constant %t, want %t and %t", c.expr, x.Volatile, x.Deps.None(), c.volatile, c.constant)
		}
	}
}

// The evaluation of a call allocates nothing, as an evaluation runs once for
// each row.
func TestTheEvaluationOfACallAllocatesNothing(t *testing.T) {
	s, err := bindIn(t, "SELECT abs(id) AS a, round(CAST($p1 AS DECIMAL(10, 2)), 1) AS r, length(tags) AS l, has(tags, 'y') AS h FROM u", twoTables(t), twoTables(t))
	if err != nil {
		t.Fatal(err)
	}
	half, err := decimal.Parse("-2.25")
	if err != nil {
		t.Fatal(err)
	}
	row := []types.Value{types.Int64Value(-5), types.Int64Value(1), types.ArrayValue([]types.Value{types.StringValue("x"), types.StringValue("y")})}
	env := &Env{Params: []types.Value{types.DecimalValue(half)}, Work: unlimited{}}
	for i, x := range s.(*Select).Items {
		var evalErr error
		allocs := testing.AllocsPerRun(100, func() { _, evalErr = x.Eval(row, env) })
		if evalErr != nil {
			t.Fatalf("item %d: %v", i+1, evalErr)
		}
		if allocs != 0 {
			t.Errorf("item %d allocates %v times in each evaluation, want 0", i+1, allocs)
		}
	}
}

// expr evaluates a call of at most maxArgs arguments, and fails for a call
// with more, as no kernel of such a call uses it.
func TestExprFailsForACallOfMoreArgumentsThanItTakes(t *testing.T) {
	c := &call{name: "f", args: make([]*Expr, maxArgs+1)}
	if x, err := c.expr(nil); err == nil {
		t.Errorf("expr of %d arguments returned %v, want an error", maxArgs+1, x)
	}
}

// roundFloat rounds the shortest decimal number of a FLOAT64, and gives the
// nearest FLOAT64 to the rounded number: half away from 0, or half to even.
// A digit after the halfway 5 rounds up in both. A value that rounds to 0
// is 0 and not -0.
func TestRoundFloatRoundsTheDecimalNumberOfTheText(t *testing.T) {
	for _, c := range []struct {
		x        float64
		s        int
		away, ev float64
	}{
		{2.5, 0, 3, 2},
		{3.5, 0, 4, 4},
		{-2.5, 0, -3, -2},
		{0.5, 0, 1, 0},
		{2.675, 2, 2.68, 2.68},
		{2.665, 2, 2.67, 2.66},
		{2.6651, 2, 2.67, 2.67},
		{1.005, 2, 1.01, 1.0},
		{99.95, 1, 100, 100},
		{9.96, 1, 10, 10},
		{0.04, 1, 0, 0},
		{0.05, 1, 0.1, 0},
		{0.05, 0, 0, 0},
		{-0.04, 1, 0, 0},
		{-0.001, 0, 0, 0},
		{0.1 + 0.2, 2, 0.3, 0.3},
		{1.5, 5, 1.5, 1.5},
		{123456.789, 0, 123457, 123457},
		{1e300, 2, 1e300, 1e300},
		{5e-324, 38, 0, 0},
		{1.7976931348623157e308, 0, 1.7976931348623157e308, 1.7976931348623157e308},
		{0, 3, 0, 0},
	} {
		for _, r := range []struct {
			halfEven bool
			want     float64
		}{{false, c.away}, {true, c.ev}} {
			got := opkernel.RoundFloat(c.x, c.s, r.halfEven)
			if got != r.want || math.Signbit(got) != math.Signbit(r.want) {
				t.Errorf("roundFloat(%v, %d, %t) = %v, want %v", c.x, c.s, r.halfEven, got, r.want)
			}
		}
	}
}
