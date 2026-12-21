package bind

import (
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// metadataOf returns the metadata of err, an error of the DB, or nil.
func metadataOf(t *testing.T, err error) map[string]string {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return nil
	}
	details := e.Wire("t").Details()
	if len(details) == 0 {
		return nil
	}
	d, uerr := connectproto.UnmarshalErrorDetail(details[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	return d.(*errdetails.ErrorInfo).GetMetadata()
}

func sqlOffsetOf(t *testing.T, err error) (int, bool) {
	t.Helper()
	raw, ok := metadataOf(t, err)["sqlOffset"]
	if !ok {
		return 0, false
	}
	off, perr := strconv.Atoi(raw)
	if perr != nil {
		t.Fatal(perr)
	}
	return off, true
}

// paramCatalog returns a catalog with the table t, whose columns have the
// types that the parameters of the tests take.
func paramCatalog(t *testing.T) oneTable {
	t.Helper()
	tbl := catalog.NewTable(7)
	dec10, err := types.DecimalOf(10, 2)
	if err != nil {
		t.Fatal(err)
	}
	dec12, err := types.DecimalOf(12, 2)
	if err != nil {
		t.Fatal(err)
	}
	arrStr, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	mapSI, err := types.MapOf(types.Of(types.String), types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "u", Type: types.Of(types.Uint64)},
		{Name: "s", Type: types.Of(types.String)},
		{Name: "ns", Type: nullStr},
		{Name: "b", Type: types.Of(types.Bytes)},
		{Name: "d", Type: dec10},
		{Name: "f", Type: types.Of(types.Float64)},
		{Name: "ts", Type: types.Of(types.Timestamp)},
		{Name: "dt", Type: types.Of(types.Date)},
		{Name: "iv", Type: types.Of(types.Interval)},
		{Name: "j", Type: types.Of(types.JSON)},
		{Name: "tags", Type: arrStr},
		{Name: "m", Type: mapSI},
		{Name: "d2", Type: nullable(t, dec12)},
		{Name: "nid", Type: nullable(t, types.NominalOf(types.NominalTarget{ID: 30, Schema: "public", Name: "order_id"}, types.Of(types.Int64)))},
		{Name: "nid2", Type: nullable(t, types.NominalOf(types.NominalTarget{ID: 31, Schema: "public", Name: "user_id"}, types.Of(types.Int64)))},
		{Name: "nname", Type: nullable(t, types.NominalOf(types.NominalTarget{ID: 32, Schema: "public", Name: "code"}, types.Of(types.String)))},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	var reads int
	return oneTable{t: tbl, reads: &reads}
}

// nullable returns Nullable(typ).
func nullable(t *testing.T, typ types.Type) types.Type {
	t.Helper()
	n, err := types.NullableOf(typ)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// wantParam is the spec that a parameter of a case of paramCases takes.
type wantParam struct {
	typ        string
	exact      bool
	anyDecimal bool
}

// paramCase is a statement with '?' parameters, and the spec of each.
type paramCase struct {
	sql  string
	want []wantParam
}

// paramCases returns statements whose '?' parameters take their types from
// each context of the static inference, on the table of paramCatalog.
func paramCases() []paramCase {
	return []paramCase{
		// Comparisons, bidirectional.
		{"SELECT id FROM t WHERE id = $p1", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE $p1 = id", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE $p1 = 1", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE $p1 = 'abc'", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT id FROM t WHERE d = $p1", []wantParam{{typ: "Nullable(DECIMAL(10, 2))", anyDecimal: true}}},
		{"SELECT id FROM t WHERE $p1 < d", []wantParam{{typ: "Nullable(DECIMAL(10, 2))", anyDecimal: true}}},
		{"SELECT id FROM t WHERE $p1 BETWEEN 1 AND $p2", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE $p1 IN (id, $p2)", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE $p1 IN ('a', $p2)", []wantParam{{typ: "Nullable(STRING)"}, {typ: "Nullable(STRING)"}}},

		// Boolean and clause positions.
		{"SELECT id FROM t WHERE $p1", []wantParam{{typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t WHERE NOT $p1", []wantParam{{typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t WHERE $p1 AND $p2", []wantParam{{typ: "Nullable(BOOL)"}, {typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t WHERE $p1 OR $p2", []wantParam{{typ: "Nullable(BOOL)"}, {typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t GROUP BY id HAVING $p1", []wantParam{{typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t LIMIT $p1", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT CASE WHEN $p1 THEN 1 ELSE $p2 END AS v", []wantParam{{typ: "Nullable(BOOL)"}, {typ: "Nullable(INT64)"}}},
		{"SELECT CASE $p1 WHEN id THEN $p2 ELSE 'x' END AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(STRING)"}}},

		// Conditionals, LIKE, concat, JSON postfix.
		{"SELECT COALESCE($p1, s) AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT NULLIF($p1, 1) AS v", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT $p1 LIKE $p2 AS v", []wantParam{{typ: "Nullable(STRING)"}, {typ: "Nullable(STRING)"}}},
		{"SELECT $p1 || s AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT b || $p1 AS v FROM t", []wantParam{{typ: "Nullable(BYTES)"}}},
		{"SELECT $p1->'k' AS v", []wantParam{{typ: "Nullable(JSON)"}}},
		{"SELECT $p1->>'k' AS v", []wantParam{{typ: "Nullable(JSON)"}}},

		// Array, Map, and collection functions.
		{"SELECT ARRAY[$p1, 1] AS v", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT MAP[$p1 => 1, 'a' => $p2] AS v", []wantParam{{typ: "Nullable(STRING)"}, {typ: "Nullable(INT64)"}}},
		{"SELECT has(tags, $p1) AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT has($p1, 'a') AS v", []wantParam{{typ: "Nullable(Array(STRING))"}}},
		{"SELECT has_any(tags, $p1) AS v FROM t", []wantParam{{typ: "Nullable(Array(STRING))"}}},
		{"SELECT has_any($p1, tags) AS v FROM t", []wantParam{{typ: "Nullable(Array(STRING))"}}},
		{"SELECT has_all($p1, ARRAY[1]) AS v", []wantParam{{typ: "Nullable(Array(INT64))"}}},
		{"SELECT map_contains_key(m, $p1) AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT m[$p1] AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT tags[$p1] AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},

		// Unique arithmetic forms.
		{"SELECT id + $p1 AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT $p1 + id AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT u - $p1 AS v FROM t", []wantParam{{typ: "Nullable(UINT64)"}}},
		{"SELECT f * $p1 AS v FROM t", []wantParam{{typ: "Nullable(FLOAT64)"}}},
		{"SELECT ts + $p1 AS v FROM t", []wantParam{{typ: "Nullable(INTERVAL)"}}},
		{"SELECT dt + $p1 AS v FROM t", []wantParam{{typ: "Nullable(INTERVAL)"}}},
		{"SELECT iv * $p1 AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT $p1 * iv AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},

		// Subquery IN both directions.
		{"SELECT $p1 IN (SELECT id FROM t) AS v", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE id IN (SELECT $p1)", []wantParam{{typ: "Nullable(INT64)"}}},

		// UNION both directions and 3-way.
		{"SELECT id FROM t UNION SELECT $p1", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT $p1 AS id UNION SELECT id FROM t", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT $p1 AS id UNION SELECT $p2 UNION ALL SELECT id FROM t", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(INT64)"}}},

		// DML writes (not anyDecimal on writes!).
		{"INSERT INTO t (id, d, tags, m) VALUES ($p1, $p2, $p3, $p4)", []wantParam{
			{typ: "Nullable(INT64)"},
			{typ: "Nullable(DECIMAL(10, 2))", anyDecimal: false},
			{typ: "Nullable(Array(STRING))"},
			{typ: "Nullable(Map(STRING, INT64))"},
		}},
		{"INSERT INTO t (id, s) SELECT $p1, $p2", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(STRING)"}}},
		{"UPDATE t SET d = $p1, s = $p2 WHERE id = $p3", []wantParam{
			{typ: "Nullable(DECIMAL(10, 2))", anyDecimal: false},
			{typ: "Nullable(STRING)"},
			{typ: "Nullable(INT64)"},
		}},
		{"INSERT INTO t (id, s) VALUES ($p1, $p2) ON CONFLICT (id) DO UPDATE SET s = $p3", []wantParam{
			{typ: "Nullable(INT64)"},
			{typ: "Nullable(STRING)"},
			{typ: "Nullable(STRING)"},
		}},

		// CAST(? AS T) sets Exact: true and preserves nullability and arguments.
		{"SELECT CAST($p1 AS INT64) AS v", []wantParam{{typ: "INT64", exact: true}}},
		{"SELECT CAST($p1 AS Nullable(INT64)) AS v", []wantParam{{typ: "Nullable(INT64)", exact: true}}},
		{"SELECT CAST($p1 AS DECIMAL(10, 2)) AS v", []wantParam{{typ: "DECIMAL(10, 2)", exact: true, anyDecimal: false}}},
		{"SELECT CAST($p1 AS TIMESTAMP) AS v", []wantParam{{typ: "TIMESTAMP", exact: true}}},
		{"SELECT CAST($p1 AS Array(STRING)) AS v", []wantParam{{typ: "Array(STRING)", exact: true}}},
		{"SELECT CAST(CAST($p1 AS STRING) AS BYTES) AS v", []wantParam{{typ: "STRING", exact: true}}},
	}
}

// Static parameter inference resolves parameters bidirectionally from
// columns, literals, operators, functions, UNION branches, subqueries, and
// statement clauses, giving Nullable(T) for every type T.
func TestStaticParameterInferenceContexts(t *testing.T) {
	cat := paramCatalog(t)

	for _, c := range paramCases() {
		b, err := bindInBound(t, c.sql, cat, cat)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		if len(b.Params) != len(c.want) {
			t.Errorf("bind %q: got %d params %+v, want %d", c.sql, len(b.Params), b.Params, len(c.want))
			continue
		}
		for i, w := range c.want {
			g := b.Params[i]
			checkAnyDec := g.Type.ValueType().NonNull().Kind() == types.Decimal
			if g.Type.String() != w.typ || g.Exact != w.exact || (checkAnyDec && g.AnyDecimal() != w.anyDecimal) {
				t.Errorf("bind %q param %d: got (type=%s exact=%t anyDecimal=%t), want (type=%s exact=%t anyDecimal=%t)",
					c.sql, i+1, g.Type, g.Exact, g.AnyDecimal(), w.typ, w.exact, w.anyDecimal)
			}
		}
	}
}

// Parameters without a unique static type fail at bind time with
// TYPE_MISMATCH and sqlOffset pointing to the unresolved parameter.
func TestUnresolvedParametersFailWithTypeMismatchAndOffset(t *testing.T) {
	tbl := catalog.NewTable(7)
	dec10, err := types.DecimalOf(10, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "d", Type: dec10},
		{Name: "ts", Type: types.Of(types.Timestamp)},
		{Name: "dt", Type: types.Of(types.Date)},
		{Name: "iv", Type: types.Of(types.Interval)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	var reads int
	cat := oneTable{t: tbl, reads: &reads}

	for _, c := range []struct {
		sql string
		off int // expected sqlOffset of the unresolved ?
	}{
		{"SELECT $p1", 7},
		{"SELECT $p1 + $p2", 7},
		{"SELECT $p1 = $p2", 7},
		{"SELECT $p1 || $p2", 7},
		{"SELECT -$p1", 8},
		{"SELECT ARRAY[$p1]", 13},
		{"SELECT COALESCE($p1, $p2)", 16},
		{"SELECT $p1 UNION SELECT $p2", 7},
		{"SELECT $p1 IS NULL", 7},
		{"SELECT abs($p1)", 11},
		{"SELECT non_null($p1)", 16},
		{"SELECT json_array($p1)", 18},
		{"SELECT json_object('k', $p1)", 24},
		{"SELECT * FROM t, unnest($p1) AS x", 24},
		// Ambiguous arithmetic operators.
		{"SELECT id * $p1 FROM t", 12},
		{"SELECT $p1 * id FROM t", 7},
		{"SELECT $p1 / id FROM t", 7},
		{"SELECT iv / $p1 FROM t", 12},
		{"SELECT ts - $p1 FROM t", 12},
		{"SELECT dt - $p1 FROM t", 12},
		{"SELECT $p1 + iv FROM t", 7},
		{"SELECT $p1 - iv FROM t", 7},
		// DECIMAL arithmetic rejects bare ? because result scale depends on param scale.
		{"SELECT d + $p1 FROM t", 11},
		{"SELECT $p1 + d FROM t", 7},
		{"SELECT d - $p1 FROM t", 11},
		{"SELECT d * $p1 FROM t", 11},
		{"SELECT d / $p1 FROM t", 11},
		// Unannotated standalone unnest(?) in plain SELECT.
		{"SELECT * FROM unnest($p1) AS x", 21},
		// Returning expression cannot infer bare ?.
		{"INSERT INTO t (id) VALUES (1) RETURNING $p1", 40},
		// Paginated SELECT bare ?.
	} {
		_, err := bindInBound(t, c.sql, cat, cat)
		if got := reasonOf(err); got != reasons.TypeMismatch {
			t.Errorf("bind %q: got reason %v (%v), want TYPE_MISMATCH", c.sql, got, err)
			continue
		}
		if off, ok := sqlOffsetOf(t, err); !ok || off != c.off {
			t.Errorf("bind %q: sqlOffset = (%d, %t), want (%d, true)", c.sql, off, ok, c.off)
		}
	}

	// Paginated SELECT ? also rejects unresolved ? at bind time.
	parsed, perr := syntax.Parse("SELECT $p1 AS v FROM t ORDER BY id")
	if perr != nil {
		t.Fatal(perr)
	}
	_, err = Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Paginated: true})
	if got := reasonOf(err); got != reasons.TypeMismatch {
		t.Errorf("paginated SELECT $p1: got %v, want TYPE_MISMATCH", err)
	}
}

// The occurrences of one '$<name>' share one value, so their types unify:
// a DECIMAL of any digits takes the fixed DECIMAL(p, s) of another place,
// an argument of a scalar function that takes the base type B takes a
// nominal type over B, and CAST fixes the type with its Nullable. Two fixed
// DECIMAL types, two nominal types, a nominal type and its base type in
// the places of a column, or two other types fail with TYPE_MISMATCH at the
// later occurrence.
func TestTheOccurrencesOfANamedParameterUnify(t *testing.T) {
	cat := paramCatalog(t)
	for _, c := range []struct {
		sql        string
		typ        string
		exact      bool
		anyDecimal bool
	}{
		{"SELECT id FROM t WHERE id = $x OR id > $x", "Nullable(INT64)", false, false},
		{"SELECT id FROM t WHERE d > $x AND d < $x", "Nullable(DECIMAL(10, 2))", false, true},
		{"UPDATE t SET d = $x WHERE d > $x", "Nullable(DECIMAL(10, 2))", false, false},
		{"UPDATE t SET d2 = $x WHERE d > $x", "Nullable(DECIMAL(12, 2))", false, false},
		{"SELECT id FROM t WHERE d2 > $x AND d = $x", "Nullable(DECIMAL(12, 2))", false, true},
		{"SELECT id FROM t WHERE d > $x AND CAST($x AS DECIMAL(12, 2)) IS NOT NULL", "DECIMAL(12, 2)", true, false},
		{"SELECT id FROM t WHERE nname = $x AND upper($x) = 'A'", "Nullable(public.code)", false, false},
		{"SELECT id FROM t WHERE upper($x) = 'A' AND nname = $x", "Nullable(public.code)", false, false},
		{"SELECT id FROM t WHERE upper($x) = 'A' AND lower($x) = 'a'", "Nullable(STRING)", false, false},
		{"SELECT id FROM t WHERE nname = $x AND to_date(ts, $x) = DATE '2026-01-15'", "Nullable(public.code)", false, false},
		{"SELECT id FROM t WHERE json_value(j, $x) IS NULL AND s = $x", "Nullable(STRING)", false, false},
		{"SELECT id FROM t WHERE ns = $x AND CAST($x AS STRING) <> ''", "STRING", true, false},
		{"SELECT CAST($x AS Nullable(STRING)) AS a, CAST($x AS Nullable(STRING)) AS b", "Nullable(STRING)", true, false},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		if len(b.Params) != 1 {
			t.Errorf("bind %q: %d named parameters, want 1", c.sql, len(b.Params))
			continue
		}
		e := b.Params[0]
		decimal := e.Type.NonNull().Kind() == types.Decimal
		if e.Name != "x" || e.Type.String() != c.typ || e.Exact != c.exact || decimal && e.AnyDecimal() != c.anyDecimal {
			t.Errorf("bind %q: $x is (type=%s exact=%t anyDecimal=%t), want (type=%s exact=%t anyDecimal=%t)", c.sql, e.Type, e.Exact, e.AnyDecimal(), c.typ, c.exact, c.anyDecimal)
		}
	}
	for _, c := range []struct {
		sql string
		at  int
	}{
		{"UPDATE t SET d = $x, d2 = $x", 26},
		{"SELECT id FROM t WHERE nid = $x OR nid2 = $x", 42},
		{"SELECT id FROM t WHERE nid = $x OR id = $x", 40},
		{"SELECT id FROM t WHERE id = $x OR s = $x", 38},
		{"SELECT id FROM t WHERE nname = $x OR json_value(j, $x) IS NULL", 51},
		{"SELECT CAST($x AS STRING) AS a, CAST($x AS Nullable(STRING)) AS b", 37},
	} {
		_, err := bindInBound(t, c.sql, cat, cat)
		if off, ok := sqlOffsetOf(t, err); reasonOf(err) != reasons.TypeMismatch || !ok || off != c.at {
			t.Errorf("bind %q = %v, want TYPE_MISMATCH at the offset %d", c.sql, err, c.at)
		}
	}
}

// The value of a '$<name>' is the value of its ParamID, the index of the
// name in the order of the first occurrences, whatever the place of the
// occurrence.
func TestANamedParameterReadsTheValueOfItsParamID(t *testing.T) {
	cat := paramCatalog(t)
	b, err := bindInBound(t, "SELECT $b + $a + $b AS v", cat, cat)
	if err == nil {
		t.Fatalf("bind of parameters with no type = %+v, want TYPE_MISMATCH", b)
	}
	b, err = bindInBound(t, "SELECT CAST($b AS INT64) - CAST($a AS INT64) - CAST($b AS INT64) AS v", cat, cat)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Params) != 2 || b.Params[0].Name != "b" || b.Params[1].Name != "a" {
		t.Fatalf("the named parameters are %+v, want $b and then $a", b.Params)
	}
	q := b.Statement.(*Select)
	v, err := q.Items[0].Eval(nil, &Env{Params: []types.Value{types.Int64Value(10), types.Int64Value(3)}, Work: unlimited{}})
	if err != nil || v.AsInt64() != 10-3-10 {
		t.Errorf("$b - $a - $b with $b = 10 and $a = 3 = %v, %v, want -3", v, err)
	}
}

func TestParamSpecAcceptsType(t *testing.T) {
	dec10 := typestest.Must(types.DecimalOf(10, 2))
	dec12 := typestest.Must(types.DecimalOf(12, 4))
	intT := types.Of(types.Int64)
	strT := types.Of(types.String)
	tsT := types.Of(types.Timestamp)
	nullInt := nullable(t, intT)
	nullStr := nullable(t, strT)
	nullDec10 := nullable(t, dec10)
	nullTs := nullable(t, tsT)

	orderID := types.NominalOf(types.NominalTarget{ID: 30, Schema: "public", Name: "order_id"}, intT)
	userID := types.NominalOf(types.NominalTarget{ID: 31, Schema: "public", Name: "user_id"}, intT)
	codeStr := types.NominalOf(types.NominalTarget{ID: 32, Schema: "public", Name: "code"}, strT)
	priceDec := types.NominalOf(types.NominalTarget{ID: 33, Schema: "public", Name: "price"}, dec10)

	structAB := typestest.Must(types.StructOf([]types.Field{
		{Name: "a", ID: 1, Type: intT},
		{Name: "b", ID: 2, Type: nullStr},
	}))
	structABOtherIDs := typestest.Must(types.StructOf([]types.Field{
		{Name: "a", ID: 9, Type: intT},
		{Name: "b", ID: 10, Type: nullStr},
	}))
	structBA := typestest.Must(types.StructOf([]types.Field{
		{Name: "b", Type: nullStr},
		{Name: "a", Type: intT},
	}))
	structAC := typestest.Must(types.StructOf([]types.Field{
		{Name: "a", Type: intT},
		{Name: "c", Type: nullStr},
	}))
	structABNonNull := typestest.Must(types.StructOf([]types.Field{
		{Name: "a", Type: intT},
		{Name: "b", Type: strT},
	}))

	for _, tc := range []struct {
		name string
		spec ParamSpec
		src  types.Type
		want bool
	}{
		{"equal base", ParamSpec{Type: intT}, intT, true},
		{"widen non-null to nullable", ParamSpec{Type: nullInt}, intT, true},
		{"nullable to nullable", ParamSpec{Type: nullInt}, nullInt, true},
		{"reject nullable to non-null", ParamSpec{Type: intT}, nullInt, false},
		{"same nominal", ParamSpec{Type: orderID}, orderID, true},
		{"same nominal widen nullable", ParamSpec{Type: nullable(t, orderID)}, orderID, true},
		{"different nominal", ParamSpec{Type: orderID}, userID, false},
		{"nominal dst rejects base src", ParamSpec{Type: orderID}, intT, false},
		{"nominal dst rejects base src even with baseArg", ParamSpec{Type: orderID, baseArg: true}, intT, false},
		{"base dst rejects nominal src without baseArg", ParamSpec{Type: intT}, orderID, false},
		{"base dst accepts nominal src with baseArg", ParamSpec{Type: nullInt, baseArg: true}, orderID, true},
		{"base dst accepts nullable nominal src with baseArg", ParamSpec{Type: nullInt, baseArg: true}, nullable(t, orderID), true},
		{"base dst rejects nullable nominal when non-null", ParamSpec{Type: intT, baseArg: true}, nullable(t, orderID), false},
		{"base dst rejects nominal over different base", ParamSpec{Type: nullInt, baseArg: true}, codeStr, false},
		{"decimal exact match", ParamSpec{Type: nullDec10}, dec10, true},
		{"decimal mismatch without anyDecimal", ParamSpec{Type: nullDec10}, dec12, false},
		{"decimal mismatch with anyDecimal", ParamSpec{Type: nullDec10, anyDecimal: true}, dec12, true},
		{"anyDecimal rejects non-decimal src", ParamSpec{Type: nullDec10, anyDecimal: true}, intT, false},
		{"anyDecimal rejects decimal src on non-decimal dst", ParamSpec{Type: nullInt, anyDecimal: true}, dec10, false},
		{"decimal baseArg accepts nominal over matching decimal", ParamSpec{Type: nullDec10, baseArg: true}, priceDec, true},
		{"decimal anyDecimal rejects nominal without matching baseArg", ParamSpec{Type: nullDec10, anyDecimal: true}, priceDec, false},
		{"decimal baseArg rejects nominal over different decimal", ParamSpec{Type: nullDec10, anyDecimal: true, baseArg: true}, types.NominalOf(types.NominalTarget{ID: 34, Schema: "public", Name: "big_price"}, dec12), false},
		{"struct equal ignores field ids", ParamSpec{Type: nullable(t, structAB)}, structABOtherIDs, true},
		{"struct rejects reordered fields", ParamSpec{Type: nullable(t, structAB)}, structBA, false},
		{"struct rejects renamed field", ParamSpec{Type: nullable(t, structAB)}, structAC, false},
		{"struct rejects nested nullability mismatch", ParamSpec{Type: nullable(t, structAB)}, structABNonNull, false},
		{"timestamp instant equal", ParamSpec{Type: nullTs}, tsT, true},
		{"timestamp rejects non-timestamp", ParamSpec{Type: nullTs}, intT, false},
	} {
		if got := tc.spec.AcceptsType(tc.src); got != tc.want {
			t.Errorf("%s: (%+v).AcceptsType(%s) = %t, want %t", tc.name, tc.spec, tc.src, got, tc.want)
		}
	}
}

// The ParamIDs of the '$<name>' parameters follow the first occurrences of
// the names in the text, also when the binder checks a later clause first,
// as it checks WHERE before the items of the SELECT.
func TestTheParamIDsFollowTheText(t *testing.T) {
	cat := paramCatalog(t)
	b, err := bindInBound(t, "SELECT CAST($x AS INT64) AS v FROM t WHERE id = $id", cat, cat)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Params) != 2 || b.Params[0].Name != "x" || b.Params[1].Name != "id" {
		t.Fatalf("the named parameters are %+v, want $x and then $id", b.Params)
	}
	q := b.Statement.(*Select)
	v, err := q.Items[0].Eval(nil, &Env{Params: []types.Value{types.Int64Value(7), types.Int64Value(1)}, Work: unlimited{}})
	if err != nil || v.AsInt64() != 7 {
		t.Errorf("$x with $x = 7 and $id = 1 = %v, %v, want 7", v, err)
	}
}

// A bare '$<name>' item of a SELECT takes the type of the other occurrences
// of its name that the statement checked before the items, in an item
// before it, or in LIMIT, also in a paginated SELECT. ORDER BY that names
// the item by its alias sorts by the bound item. Without one, it fails with
// TYPE_MISMATCH at the occurrence.
func TestABareNamedItemTakesTheTypeOfItsName(t *testing.T) {
	cat := paramCatalog(t)
	for _, c := range []struct {
		sql       string
		paginated bool
		typ       string
		cols      []string
	}{
		{"SELECT CAST($x AS INT64) AS a, $x AS b", false, "INT64", []string{"INT64", "INT64"}},
		{"SELECT $x AS a FROM t WHERE id = $x", false, "Nullable(INT64)", []string{"Nullable(INT64)"}},
		{"SELECT $x AS a FROM t WHERE id = $x ORDER BY a", false, "Nullable(INT64)", []string{"Nullable(INT64)"}},
		{"SELECT $x AS a FROM t LIMIT $x", false, "Nullable(INT64)", []string{"Nullable(INT64)"}},
		{"SELECT $x AS a FROM t WHERE id = $x ORDER BY id", true, "Nullable(INT64)", []string{"Nullable(INT64)"}},
		{"SELECT $x AS a FROM t WHERE id = $x ORDER BY a", true, "Nullable(INT64)", []string{"Nullable(INT64)"}},
	} {
		parsed, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		b, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Paginated: c.paginated})
		if err != nil {
			t.Errorf("bind %q (paginated %t): %v", c.sql, c.paginated, err)
			continue
		}
		q := b.Statement.(*Select)
		var cols []string
		for _, col := range q.Columns {
			cols = append(cols, col.Type.String())
		}
		if len(b.Params) != 1 || b.Params[0].Type.String() != c.typ || !slices.Equal(cols, c.cols) {
			t.Errorf("bind %q (paginated %t): $x is %+v and the columns %v, want %s and %v", c.sql, c.paginated, b.Params, cols, c.typ, c.cols)
		}
		for i, k := range q.Order {
			if k.Value.eval == nil && typerule.IsNull(k.Value.typ) {
				t.Errorf("bind %q (paginated %t): the key %d of ORDER BY is the unbound item %+v", c.sql, c.paginated, i, k.Value)
			}
		}
	}
	for _, c := range []struct {
		sql string
		at  int
	}{
		{"SELECT $x AS a", 7},
		{"SELECT $x AS a, $y AS b FROM t WHERE id = $y", 7},
	} {
		_, err := bindInBound(t, c.sql, cat, cat)
		if off, ok := sqlOffsetOf(t, err); reasonOf(err) != reasons.TypeMismatch || !ok || off != c.at {
			t.Errorf("bind %q = %v, want TYPE_MISMATCH at the offset %d", c.sql, err, c.at)
		}
	}
}

// The name of a '$<name>' follows the rule of the names of objects, or the
// statement fails with INVALID_VALUE.
func TestNamedParametersFollowTheirForm(t *testing.T) {
	cat := paramCatalog(t)
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT id FROM t WHERE id = $X", reasons.InvalidValue},
		{"SELECT id FROM t WHERE id = $" + strings.Repeat("a", types.NameMaxBytes+1), reasons.InvalidValue},
	} {
		if _, err := bindInBound(t, c.sql, cat, cat); reasonOf(err) != c.want {
			t.Errorf("bind %q = %v, want %v", c.sql, err, c.want.Reason())
		}
	}
	if b, err := bindInBound(t, "SELECT id FROM t WHERE id = $"+strings.Repeat("a", types.NameMaxBytes), cat, cat); err != nil || len(b.Params) != 1 {
		t.Errorf("a name of %d bytes = %+v, %v, want one named parameter", types.NameMaxBytes, b, err)
	}
}

// bindEmit binds sql on a catalog with the Stream ev and the table t.
func bindEmit(t *testing.T, sql string) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	ev := catalog.NewStream(40)
	ev.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:     []catalog.Column{{ID: 1, Name: "t", Type: typestest.Nullable(types.Of(types.String))}, {ID: 2, Name: "p", Type: typestest.Nullable(types.Of(types.Bytes))}},
			MaxColumnID: 2,
		},
	}
	c := streamAndTable{s: ev, g: catalog.NewStream(41), t: items(t)}
	return Bind(p, Catalog{Uses: c, Reads: c}, Request{})
}

// The columns of a standalone FROM unnest(<parameter>) of an EMIT, which
// the statement writes without types, take the types of the clauses that
// they give, as the columns of an INSERT ... SELECT take the types of the
// target columns: the parameter is then an Array of a Struct of those types.
// A column that gives no clause has no type, and the EMIT fails with
// TYPE_MISMATCH. The EMIT names the element of an error by rowIndex, and
// marks its parameter RowIndexed, only without WHERE, ORDER BY, and
// aggregate functions.
func TestTheColumnsOfAnUnnestOfAnEmitTakeTheTypesOfItsClauses(t *testing.T) {
	for _, c := range []struct {
		sql    string
		typ    string
		direct bool
	}{
		{"EMIT INTO ev (t, p) VALUES (u.t, u.p) FROM unnest($p1) AS u(t, p)", "Array(Struct(t Nullable(STRING), p Nullable(BYTES)))", true},
		{"EMIT INTO ev (t) VALUES (u.t) ORDERING KEY u.k HEADERS u.h FROM unnest($e) AS u(t, k, h)", "Array(Struct(t Nullable(STRING), k STRING, h Map(STRING, STRING)))", true},
		{"EMIT INTO ev (t, p) VALUES (t, p) VISIBLE AT at FROM unnest($p1) AS u(t, p, at)", "Array(Struct(t Nullable(STRING), p Nullable(BYTES), at TIMESTAMP))", true},
		{"EMIT INTO ev (t, p) VALUES (u.t, u.p) FROM unnest($p1) AS u(t, p) WHERE u.t <> 'x'", "Array(Struct(t Nullable(STRING), p Nullable(BYTES)))", false},
		{"EMIT INTO ev (t, p) VALUES (u.t, u.p) FROM unnest($p1) AS u(t, p) ORDER BY u.t", "Array(Struct(t Nullable(STRING), p Nullable(BYTES)))", false},
		{"EMIT INTO ev (t) VALUES (u.t) FROM unnest($p1) AS u(t STRING)", "Array(STRING)", true},
		{"EMIT INTO ev (t) VALUES (max(u.t)) FROM unnest($p1) AS u(t STRING)", "Array(STRING)", false},
	} {
		b, err := bindEmit(t, c.sql)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		var specs []ParamSpec
		for _, e := range b.Params {
			specs = append(specs, e.ParamSpec)
		}
		e, ok := b.Statement.(*Emit)
		if len(specs) != 1 || specs[0].Type.String() != c.typ || !ok || e.RowIndexed != c.direct || specs[0].RowIndexed != c.direct {
			t.Errorf("bind %q: the parameters %+v, row-indexed %v, want %s and row-indexed %v", c.sql, specs, ok && e.RowIndexed, c.typ, c.direct)
		}
	}
	for _, sql := range []string{
		"EMIT INTO ev (t, p) VALUES ('x', u.p) FROM unnest($p1) AS u(t, p)",
		"EMIT INTO ev (t, p) VALUES (u.t || 'x', u.p) FROM unnest($p1) AS u(t, p)",
	} {
		if _, err := bindEmit(t, sql); reasonOf(err) != reasons.TypeMismatch {
			t.Errorf("bind %q = %v, want TYPE_MISMATCH", sql, err)
		}
	}
}

// A parameter that only one row of a multi-row VALUES holds has the row,
// counted from 1, in ValueRow, so an error of its value names the row. A
// named parameter in two rows, in a VALUES of one row, or out of VALUES has
// none. A later occurrence of a named parameter in a row of a multi-row
// VALUES whose type the earlier occurrences break names its row.
func TestAParameterOfOneRowOfVALUESKnowsTheRow(t *testing.T) {
	cat := paramCatalog(t)
	for _, c := range []struct {
		sql  string
		rows []int
	}{
		{"INSERT INTO t (id, s) VALUES (1, 'a'), ($p1, $p2)", []int{2, 2}},
		{"INSERT INTO t (id, s) VALUES ($p1, 'a')", []int{0}},
		{"INSERT INTO t (id, s) VALUES (1, 'a'), ($x, 'b')", []int{2}},
		{"INSERT INTO t (id, s) VALUES ($x, 'a'), ($x, 'b')", []int{0}},
		{"INSERT INTO t (id, s) VALUES ($x, 'a')", []int{0}},
		{"INSERT INTO t (id, s) VALUES (1, 'a'), ($x, 'b') ON CONFLICT (id) DO UPDATE SET s = 'c' WHERE t.id = $x", []int{0}},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		var rows []int
		for _, e := range b.Params {
			rows = append(rows, e.ValueRow)
		}
		if !slices.Equal(rows, c.rows) {
			t.Errorf("bind %q: the parameters are in the rows %v, want %v", c.sql, rows, c.rows)
		}
	}
	for _, c := range []struct {
		sql string
		row string
	}{
		{"INSERT INTO t (id, s) VALUES (1, $x), ($x, 'b')", "1"},
		{"INSERT INTO t (id, s) VALUES ($x, $x)", ""},
	} {
		_, err := bindInBound(t, c.sql, cat, cat)
		if reasonOf(err) != reasons.TypeMismatch || metadataOf(t, err)["rowIndex"] != c.row {
			t.Errorf("bind %q = %v with %v, want TYPE_MISMATCH with rowIndex %q", c.sql, err, metadataOf(t, err), c.row)
		}
	}
}
