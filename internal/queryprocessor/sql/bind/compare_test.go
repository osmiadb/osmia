package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// compareRow returns a row of the table wide, with the values of rowValues
// and these: j {"a":1}, a [1.00, 2.00], r {"x":1,"y":NULL}, and m
// {"k":[1]}.
func compareRow(t *testing.T) map[string]types.Value {
	t.Helper()
	tbl := wide(t)
	col := func(name string) types.Type {
		pos, _ := tbl.ColumnIndexByName(name)
		return tbl.Columns[pos].Type
	}
	fromJSON := func(name, doc string) types.Value {
		d, perr := jsonvalue.Parse(doc)
		if perr != nil {
			t.Fatal(perr)
		}
		v, err := cast.FromJSON(d, col(name).NonNull())
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	row := map[string]types.Value{
		"j": typestest.JSON(`{"a":1}`),
		"a": fromJSON("a", "[1, 2]"),
		"r": fromJSON("r", `{"x": 1, "y": null}`),
		"m": fromJSON("m", `{"k": [1]}`),
	}
	for name, v := range rowValues {
		row[name] = v
	}
	return row
}

// rowOutcome returns the outcome of the condition expr on the table wide,
// for the row row.
func rowOutcome(t *testing.T, expr string, row map[string]types.Value) outcome {
	t.Helper()
	var n int
	cat := oneTable{t: wide(t), reads: &n}
	s, err := bindIn(t, "SELECT id FROM t WHERE "+expr, cat, cat)
	if err != nil {
		return outcome{reason: reasonOf(err)}
	}
	sel := s.(*Select)
	values := make([]types.Value, len(sel.From[0].Columns))
	for i, c := range sel.From[0].Columns {
		values[i] = row[c.Name]
	}
	v, err := sel.Where.Eval(values, &Env{Work: unlimited{}})
	if err != nil {
		return outcome{typ: sel.Where.typ.String(), reason: reasonOf(err)}
	}
	return outcome{typ: sel.Where.typ.String(), value: textOf(t, v, types.Of(types.Bool))}
}

// = and != compare values of every type, and the order comparisons the
// types with an order. NULL gives UNKNOWN, also inside a Struct, an Array,
// and a Map, where a FALSE part decides the result. IS [NOT] DISTINCT FROM
// takes NULLs as the same value, also inside, and IS [NOT] NULL looks at the
// value as a whole. A comparison of two types that are not the same fails
// with TYPE_MISMATCH.
func TestComparisonsFollowTheThreeValuedLogic(t *testing.T) {
	row := compareRow(t)
	mismatch := outcome{reason: reasons.TypeMismatch}
	yes := func(typ string) outcome { return outcome{typ: typ, value: "true"} }
	no := func(typ string) outcome { return outcome{typ: typ, value: "false"} }
	unknown := func(typ string) outcome { return outcome{typ: typ, value: "NULL"} }
	const b, nb = "BOOL", "Nullable(BOOL)"
	for _, c := range []struct {
		expr string
		want outcome
	}{
		{"j = '{\"a\": 1.0}'", yes(b)},
		{"j != JSON '{\"a\": 2}'", yes(b)},
		{"j = JSON 'null'", no(b)},
		{"j < '{}'", mismatch},
		{"a = ARRAY[1, 2]", yes(b)},
		{"a = ARRAY[1.0, 2.000]", yes(b)},
		{"a = ARRAY[2, 1]", no(b)},
		{"a = ARRAY[1]", no(b)},
		{"a != ARRAY[]", yes(b)},
		{"a < ARRAY[1]", mismatch},
		{"a = ARRAY['1']", mismatch},
		{"r = STRUCT(1, 'x')", unknown(nb)},
		{"r = STRUCT(2, 'x')", no(nb)},
		{"r = STRUCT(1 AS x, NULL AS y)", unknown(nb)},
		{"r != STRUCT(2, NULL)", yes(nb)},
		{"r = STRUCT(1 AS y, 'x' AS x)", mismatch},
		{"r = STRUCT(1 AS x)", mismatch},
		{"r > STRUCT(1, 'x')", mismatch},
		{"r IS NOT DISTINCT FROM STRUCT(1, NULL)", yes(b)},
		{"r IS DISTINCT FROM STRUCT(1, NULL)", no(b)},
		{"r IS DISTINCT FROM STRUCT(1, 'x')", yes(b)},
		{"r IS NULL", no(b)},
		{"r IS NOT NULL", yes(b)},
		{"m = MAP['k' => ARRAY[1]]", yes(b)},
		{"m = MAP['k' => ARRAY[1], 'l' => ARRAY[]]", no(b)},
		{"m = MAP['l' => ARRAY[1]]", no(b)},
		{"m != MAP[]", yes(b)},
		{"m = MAP[1 => ARRAY[1]]", mismatch},
		{"m < MAP[]", mismatch},
		{"u IS NULL", no(b)},
		{"NULL IS NULL", yes(b)},
		{"NULL IS NOT DISTINCT FROM NULL", yes(b)},
		{"NULL IS DISTINCT FROM 1", yes(b)},
		{"u IS NOT DISTINCT FROM 42", yes(b)},
		{"u IS DISTINCT FROM 43", yes(b)},
		{"u IS DISTINCT FROM 'x'", mismatch},
		{"NULL = NULL", unknown(nb)},
		{"uu >= '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", yes(b)},
		{"ts < tz", no(b)},
		{"ts = tz", yes(b)},
		{"iv <= '30 minutes'", yes(b)},
		{"b > X''", yes(b)},
		{"dt > '2026-01-14'", yes(b)},
	} {
		if got := rowOutcome(t, c.expr, row); got != c.want {
			t.Errorf("WHERE %s = %+v, want %+v", c.expr, got, c.want)
		}
	}
	row["r"] = types.Null()
	for _, c := range []struct {
		expr string
		want outcome
	}{
		{"r IS NULL", yes(b)},
		{"r IS NOT NULL", no(b)},
		{"r IS NOT DISTINCT FROM NULL", yes(b)},
		{"r IS DISTINCT FROM STRUCT(1, NULL)", yes(b)},
		{"r = STRUCT(1, NULL)", unknown(nb)},
	} {
		if got := rowOutcome(t, c.expr, row); got != c.want {
			t.Errorf("WHERE %s on NULL = %+v, want %+v", c.expr, got, c.want)
		}
	}
}

// ORDER BY puts NULL last in an ascending order and first in a descending
// one, and NULLS FIRST and NULLS LAST put it where they say.
func TestOrderByPutsNullWhereItsItemSays(t *testing.T) {
	var n int
	cat := oneTable{t: wide(t), reads: &n}
	for sql, want := range map[string]bool{
		"SELECT id FROM t ORDER BY r":                  false,
		"SELECT id FROM t ORDER BY u DESC":             true,
		"SELECT id FROM t ORDER BY u NULLS FIRST":      true,
		"SELECT id FROM t ORDER BY u DESC NULLS LAST":  false,
		"SELECT id FROM t ORDER BY u ASC NULLS LAST":   false,
		"SELECT id FROM t ORDER BY u DESC NULLS FIRST": true,
	} {
		s, err := bindIn(t, sql, cat, cat)
		if sql == "SELECT id FROM t ORDER BY r" {
			if reasonOf(err) != reasons.TypeMismatch {
				t.Errorf("bind %q: %v, want TYPE_MISMATCH", sql, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		if got := s.(*Select).Order[0].NullsFirst; got != want {
			t.Errorf("%s has NULLS FIRST %v, want %v", sql, got, want)
		}
	}
}
