package bind

import (
	"strconv"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
)

// tableOf returns a table with the columns cols, each a name and the text
// of a type, and the primary key on the first column.
func tableOf(t *testing.T, cols [][2]string) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range cols {
		typ, err := createType(t, c[1])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddColumn(c[0], typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// rowOf returns the row of the table tbl whose columns have the values of
// JSON in docs. A column that docs does not name is NULL.
func rowOf(t *testing.T, tbl *catalog.Table, docs map[string]string) []types.Value {
	t.Helper()
	row := make([]types.Value, len(tbl.Columns))
	for i, c := range tbl.Columns {
		doc, ok := docs[c.Name]
		if !ok {
			continue
		}
		d, perr := jsonvalue.Parse(doc)
		if perr != nil {
			t.Fatalf("the value %s of the column %s: %v", doc, c.Name, perr)
		}
		v, err := cast.FromJSON(d, c.Type.NonNull())
		if err != nil {
			t.Fatalf("the value %s of the column %s: %v", doc, c.Name, err)
		}
		row[i] = v
	}
	return row
}

// result is the type and the text of the value of an expression, or the
// failure of the expression, in bind or in its evaluation.
type result struct {
	typ, value string
	failure
}

// ok is the result of the type typ and the value value.
func ok(typ, value string) result { return result{typ: typ, value: value} }

// failsAt is the failure for the reason r at the offset at in the
// expression. The offset of a failure in the evaluation is empty.
func failsAt(r reasons.Error, at int) result {
	return result{failure: failure{reason: r, offset: strconv.Itoa(at)}}
}

// fails is the failure for the reason r without an offset.
func fails(r reasons.Error) result { return result{failure: failure{reason: r}} }

// selectPrefix is the text in front of the expression in itemResult.
const selectPrefix = "SELECT "

// itemResult returns the result of SELECT expr FROM t on the row row of the
// table t of cat. The offset of a failure counts from the start of expr.
func itemResult(t *testing.T, cat oneTable, expr string, row []types.Value) result {
	t.Helper()
	s, err := bindIn(t, selectPrefix+expr+" AS v FROM t", cat, cat)
	if err != nil {
		f := failureOf(t, err)
		if f.offset != "" {
			n, _ := strconv.Atoi(f.offset)
			f.offset = strconv.Itoa(n - len(selectPrefix))
		}
		return result{failure: f}
	}
	x := s.(*Select).Items[0]
	v, err := x.Eval(row, &Env{Work: unlimited{}})
	if err != nil {
		return result{failure: failureOf(t, err)}
	}
	return ok(x.typ.String(), textOf(t, v, x.typ))
}

// checkResults checks the result of each expression of cases on the row row
// of the table t of cat.
func checkResults(t *testing.T, cat oneTable, row []types.Value, cases []struct {
	expr string
	want result
}) {
	t.Helper()
	for _, c := range cases {
		if got := itemResult(t, cat, c.expr, row); got != c.want {
			t.Errorf("%s = %+v, want %+v", c.expr, got, c.want)
		}
	}
}

// composites returns the table t with columns of Arrays, Maps, and Structs,
// and a row of it. ns is a NULL Struct.
func composites(t *testing.T) (oneTable, []types.Value) {
	t.Helper()
	tbl := tableOf(t, [][2]string{
		{"id", "INT64"},
		{"ni", "Nullable(INT64)"},
		{"u", "UINT64"},
		{"j", "JSON"},
		{"arr", "Array(INT64)"},
		{"tags", "Array(STRING)"},
		{"ss", "Array(Struct(a INT64, b Nullable(STRING)))"},
		{"sj", "Array(Struct(j JSON))"},
		{"m", "Map(STRING, INT64)"},
		{"ma", "Map(STRING, Array(INT64))"},
		{"md", "Map(DECIMAL(5, 2), STRING)"},
		{"s", "Struct(a INT64, b Nullable(STRING), c Struct(d INT64), e Array(INT64), f Map(STRING, INT64), g Nullable(Struct(h INT64)))"},
		{"ns", "Nullable(Struct(a INT64, b Nullable(STRING), e Array(INT64), f Map(STRING, INT64), g Struct(h INT64), n Nullable(INT64)))"},
	})
	var n int
	row := rowOf(t, tbl, map[string]string{
		"id":   "1",
		"u":    "42",
		"j":    "[1, 2]",
		"arr":  "[10, 20, 30]",
		"tags": `["x", "y"]`,
		"ss":   `[{"a": 1, "b": "p"}, {"a": 2, "b": null}]`,
		"sj":   `[{"j": 1}]`,
		"m":    `{"k": 5}`,
		"ma":   `{"k": [7, 8]}`,
		"s":    `{"a": 1, "b": null, "c": {"d": 4}, "e": [5], "f": {"q": 6}, "g": {"h": 9}}`,
	})
	// A Map with keys other than STRING has no value of JSON.
	pos, _ := tbl.ColumnIndexByName("md")
	key, err := cast.Parse("1.5", tbl.Columns[pos].Type.Key())
	if err != nil {
		t.Fatal(err)
	}
	if row[pos], err = types.MapValue([]types.Value{key}, []types.Value{types.StringValue("p")}); err != nil {
		t.Fatal(err)
	}
	return oneTable{t: tbl, reads: &n}, row
}

// arr[i] reads the element i of an Array, counted from 1. A subscript out
// of the range fails with VALUE_OUT_OF_RANGE, and a NULL subscript or a
// NULL Array gives NULL, before the check of the range. A subscript
// that is not an INT64, and [] after a value that is not an Array or a Map,
// fail with TYPE_MISMATCH.
func TestASubscriptReadsTheElementCountedFromOne(t *testing.T) {
	cat, row := composites(t)
	checkResults(t, cat, row, []struct {
		expr string
		want result
	}{
		{"arr[1]", ok("INT64", "10")},
		{"arr[3]", ok("INT64", "30")},
		{"arr[id + 1]", ok("INT64", "20")},
		{"arr[0]", fails(reasons.ValueOutOfRange)},
		{"arr[4]", fails(reasons.ValueOutOfRange)},
		{"arr[-1]", fails(reasons.ValueOutOfRange)},
		{"arr[ni]", ok("Nullable(INT64)", "NULL")},
		{"arr[NULL]", ok("Nullable(INT64)", "NULL")},
		{"tags[2]", ok("STRING", "y")},
		{"ss[2]", ok("Struct(a INT64, b Nullable(STRING))", `{"a":2,"b":null}`)},
		{"ss[1].b", ok("Nullable(STRING)", "p")},
		{"ss[ni].a", ok("Nullable(INT64)", "NULL")},
		{"ARRAY[MAP['k' => 1]][ni]", ok("Nullable(Map(STRING, INT64))", "NULL")},
		{"ARRAY[MAP['k' => 1]][1]['k']", ok("Nullable(INT64)", "1")},
		{"ARRAY[1, 2][2]", ok("INT64", "2")},
		{"arr['1']", failsAt(reasons.TypeMismatch, 4)},
		{"arr[u]", failsAt(reasons.TypeMismatch, 4)},
		{"arr[1.5]", fails(reasons.ValueOutOfRange)},
		{"id[1]", failsAt(reasons.TypeMismatch, 2)},
		{"j[1]", failsAt(reasons.TypeMismatch, 1)},
		{"s[1]", failsAt(reasons.TypeMismatch, 1)},
	})
}

// m[k] reads the value of the key k of a Map. A missing key, a NULL key,
// and a NULL Map give NULL, also for a value that is an Array. A key of
// another type fails with TYPE_MISMATCH. A number keeps its own digits, as
// in a comparison.
func TestAKeyReadsTheValueOfAMap(t *testing.T) {
	cat, row := composites(t)
	checkResults(t, cat, row, []struct {
		expr string
		want result
	}{
		{"m['k']", ok("Nullable(INT64)", "5")},
		{"m['nope']", ok("Nullable(INT64)", "NULL")},
		{"m[NULL]", ok("Nullable(INT64)", "NULL")},
		{"ma['k']", ok("Nullable(Array(INT64))", "[7,8]")},
		{"ma['nope']", ok("Nullable(Array(INT64))", "NULL")},
		{"ma['k'][2]", ok("Nullable(INT64)", "8")},
		{"ma['nope'][1]", ok("Nullable(INT64)", "NULL")},
		{"ma['nope'][0]", ok("Nullable(INT64)", "NULL")},
		{"ma['k'][3]", fails(reasons.ValueOutOfRange)},
		{"ma['nope']['x']", failsAt(reasons.TypeMismatch, 11)},
		{"md[1.5]", ok("Nullable(STRING)", "p")},
		{"md[1.50]", ok("Nullable(STRING)", "p")},
		{"md[1.234]", ok("Nullable(STRING)", "NULL")},
		{"md[1]", ok("Nullable(STRING)", "NULL")},
		{"MAP['a' => 1, 'b' => 2]['b']", ok("Nullable(INT64)", "2")},
		{"m[1]", failsAt(reasons.TypeMismatch, 2)},
		{"m[u]", failsAt(reasons.TypeMismatch, 2)},
	})
}

// col.field reads a field of a Struct, also of a nested one and of an
// expression in parentheses. A field of a Nullable Struct is Nullable, and
// a NULL Struct gives NULL, also for a field that is an Array or a Map. A name that the Struct does not have, and a field of
// a value that is not a Struct, fail with TYPE_MISMATCH at the name.
func TestAFieldReadsAPartOfAStruct(t *testing.T) {
	cat, row := composites(t)
	checkResults(t, cat, row, []struct {
		expr string
		want result
	}{
		{"s.a", ok("INT64", "1")},
		{"s.b", ok("Nullable(STRING)", "NULL")},
		{"s.c.d", ok("INT64", "4")},
		{"t.s.c.d", ok("INT64", "4")},
		{"public.t.s.c.d", ok("INT64", "4")},
		{"(s).c.d", ok("INT64", "4")},
		{"(s.c).d", ok("INT64", "4")},
		{`s."a"`, ok("INT64", "1")},
		{"s.e[1]", ok("INT64", "5")},
		{"s.f['q']", ok("Nullable(INT64)", "6")},
		{"s.g.h", ok("Nullable(INT64)", "9")},
		{"ns.a", ok("Nullable(INT64)", "NULL")},
		{"ns.b", ok("Nullable(STRING)", "NULL")},
		{"ns.e", ok("Nullable(Array(INT64))", "NULL")},
		{"ns.f", ok("Nullable(Map(STRING, INT64))", "NULL")},
		{"ns.g", ok("Nullable(Struct(h INT64))", "NULL")},
		{"ns.g.h", ok("Nullable(INT64)", "NULL")},
		{"ns.n", ok("Nullable(INT64)", "NULL")},
		{"STRUCT(1 AS a, 'x' AS b).b", ok("STRING", "x")},
		{"CAST(NULL AS Nullable(Struct(a INT64))).a", ok("Nullable(INT64)", "NULL")},
		{"s.nope", failsAt(reasons.TypeMismatch, 2)},
		{"s.A", failsAt(reasons.TypeMismatch, 2)},
		{"t.s.c.nope", failsAt(reasons.TypeMismatch, 6)},
		{"(s).nope", failsAt(reasons.TypeMismatch, 4)},
		{"s.a.b", failsAt(reasons.TypeMismatch, 4)},
		{"id.a", failsAt(reasons.TypeMismatch, 3)},
		{"arr[1].a", failsAt(reasons.TypeMismatch, 7)},
		{"(j).a", failsAt(reasons.TypeMismatch, 4)},
	})
}

// NULL alone has NULL elements, entries, and fields, whatever they are.
func TestThePartsOfNullAloneAreNull(t *testing.T) {
	cat, row := composites(t)
	checkResults(t, cat, row, []struct {
		expr string
		want result
	}{
		{"NULL[1] IS NULL", ok("BOOL", "true")},
		{"NULL['k'] IS NULL", ok("BOOL", "true")},
		{"NULL.a.b IS NULL", ok("BOOL", "true")},
		{"(NULL)[1].a IS NULL", ok("BOOL", "true")},
	})
}

// The first name of a reference names a column, or the table in front of a
// column. A name that does both fails with INVALID_REQUEST: an alias of the
// table resolves it. A name that does neither fails with OBJECT_NOT_FOUND.
func TestANameOfBothTheTableAndAColumnFails(t *testing.T) {
	tbl := tableOf(t, [][2]string{
		{"id", "INT64"},
		{"x", "INT64"},
		{"t", "Struct(x INT64)"},
		{"public", "Struct(t Struct(x INT64))"},
	})
	var n int
	cat := oneTable{t: tbl, reads: &n}
	row := rowOf(t, tbl, map[string]string{"id": "1", "x": "2", "t": `{"x": 3}`, "public": `{"t": {"x": 4}}`})
	for _, c := range []struct {
		sql  string
		want result
	}{
		{"SELECT x AS v FROM t", ok("INT64", "2")},
		{"SELECT t AS v FROM t", ok("Struct(x INT64)", `{"x":3}`)},
		{"SELECT t.x AS v FROM t", fails(reasons.InvalidRequest)},
		{"SELECT t.t.x AS v FROM t", fails(reasons.InvalidRequest)},
		{"SELECT public.t.x AS v FROM t", fails(reasons.InvalidRequest)},
		{"SELECT (t).x AS v FROM t", ok("INT64", "3")},
		{"SELECT u.x AS v FROM t AS u", ok("INT64", "2")},
		{"SELECT u.t.x AS v FROM t AS u", ok("INT64", "3")},
		{"SELECT t.x AS v FROM t AS u", ok("INT64", "3")},
		{"SELECT public.t.x AS v FROM t AS u", ok("INT64", "4")},
		{"SELECT public.x AS v FROM t AS u", failsAt(reasons.TypeMismatch, 14)},
		{"SELECT nope.x AS v FROM t", fails(reasons.ObjectNotFound)},
		{"SELECT u.nope AS v FROM t AS u", fails(reasons.ObjectNotFound)},
		{"SELECT a.b AS v", failsAt(reasons.ObjectNotFound, 7)},
	} {
		got := result{}
		s, err := bindIn(t, c.sql, cat, cat)
		if err == nil {
			x := s.(*Select).Items[0]
			v, err := x.Eval(row, &Env{Work: unlimited{}})
			if err != nil {
				t.Fatalf("%s: %v", c.sql, err)
			}
			got = ok(x.typ.String(), textOf(t, v, x.typ))
		} else {
			got.failure = failureOf(t, err)
		}
		if got != c.want {
			t.Errorf("%s = %+v, want %+v", c.sql, got, c.want)
		}
	}
}

// length counts the elements of an Array, and the functions has, has_any,
// and has_all find values in it as = does: an element matches when = gives
// TRUE, so an element whose field is NULL is not found, and the result is
// TRUE or FALSE. A NULL argument, also a NULL Array, gives NULL. A literal Array takes the type of the elements from
// the other argument. A wrong number of arguments fails with SQL_SYNTAX at
// the name, and an argument of another type with TYPE_MISMATCH.
func TestTheFunctionsOfArraysFindValuesAsTheSame(t *testing.T) {
	cat, row := composites(t)
	checkResults(t, cat, row, []struct {
		expr string
		want result
	}{
		{"length(arr)", ok("INT64", "3")},
		{"length(ma['nope'])", ok("Nullable(INT64)", "NULL")},
		{"length(ma['k'])", ok("Nullable(INT64)", "2")},
		{"length(NULL)", ok("Nullable(INT64)", "NULL")},
		{"length(id)", failsAt(reasons.TypeMismatch, 7)},
		{"length()", failsAt(reasons.SqlSyntax, 0)},
		{"LENGTH(arr, 1)", failsAt(reasons.SqlSyntax, 0)},

		{"has(arr, 20)", ok("BOOL", "true")},
		{"has(arr, 25)", ok("BOOL", "false")},
		{"has(arr, ni)", ok("Nullable(BOOL)", "NULL")},
		{"has(arr, NULL)", ok("Nullable(BOOL)", "NULL")},
		{"has(NULL, 1)", ok("Nullable(BOOL)", "NULL")},
		{"has(tags, 'y')", ok("BOOL", "true")},
		{"has(ss, STRUCT(2 AS a, NULL AS b))", ok("BOOL", "false")},
		{"NOT has(ss, STRUCT(2 AS a, NULL AS b))", ok("BOOL", "true")},
		{"has(ss, STRUCT(1 AS a, 'p' AS b))", ok("BOOL", "true")},
		{"has(ma['nope'], 7)", ok("Nullable(BOOL)", "NULL")},
		{"NOT has(ma['nope'], 7)", ok("Nullable(BOOL)", "NULL")},
		{"has(ma['k'], 7)", ok("Nullable(BOOL)", "true")},
		{"has(ss, STRUCT(2, 'p'))", ok("BOOL", "false")},
		{"has(sj, STRUCT(JSON '1.0' AS j))", ok("BOOL", "true")},
		{"has(ARRAY[42], u)", ok("BOOL", "true")},
		{"has(ARRAY[1, 2], u)", ok("BOOL", "false")},
		{"has(arr, 'x')", failsAt(reasons.TypeMismatch, 9)},
		{"has(m, 1)", failsAt(reasons.TypeMismatch, 4)},
		{"has(arr)", failsAt(reasons.SqlSyntax, 0)},

		{"has_any(arr, ARRAY[5, 30])", ok("BOOL", "true")},
		{"has_any(arr, ARRAY[5])", ok("BOOL", "false")},
		{"has_any(arr, CAST(ARRAY[] AS Array(INT64)))", ok("BOOL", "false")},
		{"has_any(ARRAY['y', 'z'], tags)", ok("BOOL", "true")},
		{"has_all(arr, ARRAY[30, 10, 10])", ok("BOOL", "true")},
		{"has_all(arr, ARRAY[10, 5])", ok("BOOL", "false")},
		{"has_all(arr, CAST(ARRAY[] AS Array(INT64)))", ok("BOOL", "true")},
		{"has_all(ss, ss)", ok("BOOL", "false")},
		{"has_any(ss, ss)", ok("BOOL", "true")},
		{"has_any(ma['nope'], ARRAY[7])", ok("Nullable(BOOL)", "NULL")},
		{"has_all(ss, ARRAY[STRUCT(2 AS a, NULL AS b)])", ok("BOOL", "false")},
		{"has_any(sj, ARRAY[STRUCT(JSON '1.00' AS j)])", ok("BOOL", "true")},
		{"has_all(NULL, arr)", ok("Nullable(BOOL)", "NULL")},
		{"has_any(arr, tags)", failsAt(reasons.TypeMismatch, 13)},
		{"has_all(id, arr)", failsAt(reasons.TypeMismatch, 8)},
		{"has_all(arr, 1)", failsAt(reasons.TypeMismatch, 13)},
		{"has_any(arr)", failsAt(reasons.SqlSyntax, 0)},
	})
}

// length counts the keys of a Map, map_contains_key finds a key as m[k]
// does, and map_keys gives the keys in their order. A number for a DECIMAL
// key keeps its own digits. A NULL argument gives NULL, and an argument of
// another type fails with TYPE_MISMATCH.
func TestTheFunctionsOfMapsReadTheKeys(t *testing.T) {
	cat, row := composites(t)
	checkResults(t, cat, row, []struct {
		expr string
		want result
	}{
		{"length(m)", ok("INT64", "1")},
		{"length(MAP['b' => 1, 'a' => 2])", ok("INT64", "2")},
		{"length(s.f)", ok("INT64", "1")},
		{"length(ns.f)", ok("Nullable(INT64)", "NULL")},
		{"map_contains_key(m, 'k')", ok("BOOL", "true")},
		{"map_contains_key(m, 'K')", ok("BOOL", "false")},
		{"map_contains_key(md, 1.50)", ok("BOOL", "true")},
		{"map_contains_key(md, 1.5)", ok("BOOL", "true")},
		{"map_contains_key(md, 1.25)", ok("BOOL", "false")},
		{"map_contains_key(m, NULL)", ok("Nullable(BOOL)", "NULL")},
		{"map_contains_key(NULL, 'k')", ok("Nullable(BOOL)", "NULL")},
		{"map_contains_key(MAP[3 => 'c', 1 => 'a'], 3)", ok("BOOL", "true")},
		{"map_contains_key(m, 1)", failsAt(reasons.TypeMismatch, 20)},
		{"map_contains_key(arr, 1)", failsAt(reasons.TypeMismatch, 17)},
		{"map_contains_key(m)", failsAt(reasons.SqlSyntax, 0)},
		{"map_keys(m)", ok("Array(STRING)", `["k"]`)},
		{"map_keys(MAP['b' => 1, 'c' => 3, 'a' => 2])", ok("Array(STRING)", `["a","b","c"]`)},
		{"map_keys(ma)", ok("Array(STRING)", `["k"]`)},
		{"map_keys(ns.f)", ok("Nullable(Array(STRING))", "NULL")},
		{"length(map_keys(NULL))", ok("Nullable(INT64)", "NULL")},
		{"map_keys(arr)", failsAt(reasons.TypeMismatch, 9)},
	})
}
