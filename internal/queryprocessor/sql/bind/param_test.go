package bind

import (
	"errors"
	"strconv"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func sqlOffsetOf(t *testing.T, err error) (int, bool) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return 0, false
	}
	details := e.Wire("t").Details()
	if len(details) == 0 {
		return 0, false
	}
	d, uerr := connectproto.UnmarshalErrorDetail(details[0])
	if uerr != nil {
		t.Fatal(uerr)
	}
	raw, ok := d.(*errdetails.ErrorInfo).GetMetadata()["sqlOffset"]
	if !ok {
		return 0, false
	}
	off, perr := strconv.Atoi(raw)
	if perr != nil {
		t.Fatal(perr)
	}
	return off, true
}

// Static parameter inference resolves parameters bidirectionally from
// columns, literals, operators, functions, UNION branches, subqueries, and
// statement clauses, giving Nullable(T) for non-Array/Map types and T for
// Array/Map types.
func TestStaticParameterInferenceContexts(t *testing.T) {
	tbl := catalog.NewTable(7)
	dec10, err := types.DecimalOf(10, 2)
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
	zTokyo, err := timeval.LoadZone("Asia/Tokyo")
	if err != nil {
		t.Fatal(err)
	}
	tsTokyo := types.TimestampIn(zTokyo)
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
		{Name: "ts", Type: tsTokyo},
		{Name: "dt", Type: types.Of(types.Date)},
		{Name: "iv", Type: types.Of(types.Interval)},
		{Name: "j", Type: types.Of(types.JSON)},
		{Name: "tags", Type: arrStr},
		{Name: "m", Type: mapSI},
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

	type wantParam struct {
		typ        string
		exact      bool
		anyDecimal bool
	}
	for _, c := range []struct {
		sql  string
		want []wantParam
	}{
		// Comparisons, bidirectional.
		{"SELECT id FROM t WHERE id = ?", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE ? = id", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE ? = 1", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE ? = 'abc'", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT id FROM t WHERE d = ?", []wantParam{{typ: "Nullable(DECIMAL(10, 2))", anyDecimal: true}}},
		{"SELECT id FROM t WHERE ? < d", []wantParam{{typ: "Nullable(DECIMAL(10, 2))", anyDecimal: true}}},
		{"SELECT id FROM t WHERE ? BETWEEN 1 AND ?", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE ? IN (id, ?)", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE ? IN ('a', ?)", []wantParam{{typ: "Nullable(STRING)"}, {typ: "Nullable(STRING)"}}},

		// Boolean and clause positions.
		{"SELECT id FROM t WHERE ?", []wantParam{{typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t WHERE NOT ?", []wantParam{{typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t WHERE ? AND ?", []wantParam{{typ: "Nullable(BOOL)"}, {typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t WHERE ? OR ?", []wantParam{{typ: "Nullable(BOOL)"}, {typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t GROUP BY id HAVING ?", []wantParam{{typ: "Nullable(BOOL)"}}},
		{"SELECT id FROM t LIMIT ?", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT CASE WHEN ? THEN 1 ELSE ? END AS v", []wantParam{{typ: "Nullable(BOOL)"}, {typ: "Nullable(INT64)"}}},
		{"SELECT CASE ? WHEN id THEN ? ELSE 'x' END AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(STRING)"}}},

		// Conditionals, LIKE, concat, JSON postfix.
		{"SELECT COALESCE(?, s) AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT NULLIF(?, 1) AS v", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT ? LIKE ? AS v", []wantParam{{typ: "Nullable(STRING)"}, {typ: "Nullable(STRING)"}}},
		{"SELECT ? || s AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT b || ? AS v FROM t", []wantParam{{typ: "Nullable(BYTES)"}}},
		{"SELECT ?->'k' AS v", []wantParam{{typ: "Nullable(JSON)"}}},
		{"SELECT ?->>'k' AS v", []wantParam{{typ: "Nullable(JSON)"}}},

		// Array, Map, and collection functions.
		{"SELECT ARRAY[?, 1] AS v", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT MAP[? => 1, 'a' => ?] AS v", []wantParam{{typ: "Nullable(STRING)"}, {typ: "Nullable(INT64)"}}},
		{"SELECT has(tags, ?) AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT has(?, 'a') AS v", []wantParam{{typ: "Array(STRING)"}}},
		{"SELECT has_any(tags, ?) AS v FROM t", []wantParam{{typ: "Array(STRING)"}}},
		{"SELECT has_any(?, tags) AS v FROM t", []wantParam{{typ: "Array(STRING)"}}},
		{"SELECT has_all(?, ARRAY[1]) AS v", []wantParam{{typ: "Array(INT64)"}}},
		{"SELECT map_contains_key(m, ?) AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT m[?] AS v FROM t", []wantParam{{typ: "Nullable(STRING)"}}},
		{"SELECT tags[?] AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},

		// Unique arithmetic forms.
		{"SELECT id + ? AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT ? + id AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT u - ? AS v FROM t", []wantParam{{typ: "Nullable(UINT64)"}}},
		{"SELECT f * ? AS v FROM t", []wantParam{{typ: "Nullable(FLOAT64)"}}},
		{"SELECT ts + ? AS v FROM t", []wantParam{{typ: "Nullable(INTERVAL)"}}},
		{"SELECT dt + ? AS v FROM t", []wantParam{{typ: "Nullable(INTERVAL)"}}},
		{"SELECT iv * ? AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT ? * iv AS v FROM t", []wantParam{{typ: "Nullable(INT64)"}}},

		// Subquery IN both directions.
		{"SELECT ? IN (SELECT id FROM t) AS v", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT id FROM t WHERE id IN (SELECT ?)", []wantParam{{typ: "Nullable(INT64)"}}},

		// UNION both directions and 3-way.
		{"SELECT id FROM t UNION SELECT ?", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT ? AS id UNION SELECT id FROM t", []wantParam{{typ: "Nullable(INT64)"}}},
		{"SELECT ? AS id UNION SELECT ? UNION ALL SELECT id FROM t", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(INT64)"}}},

		// DML writes (not anyDecimal on writes!).
		{"INSERT INTO t (id, d, tags, m) VALUES (?, ?, ?, ?)", []wantParam{
			{typ: "Nullable(INT64)"},
			{typ: "Nullable(DECIMAL(10, 2))", anyDecimal: false},
			{typ: "Array(STRING)"},
			{typ: "Map(STRING, INT64)"},
		}},
		{"INSERT INTO t (id, s) SELECT ?, ?", []wantParam{{typ: "Nullable(INT64)"}, {typ: "Nullable(STRING)"}}},
		{"UPDATE t SET d = ?, s = ? WHERE id = ?", []wantParam{
			{typ: "Nullable(DECIMAL(10, 2))", anyDecimal: false},
			{typ: "Nullable(STRING)"},
			{typ: "Nullable(INT64)"},
		}},
		{"INSERT INTO t (id, s) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET s = ?", []wantParam{
			{typ: "Nullable(INT64)"},
			{typ: "Nullable(STRING)"},
			{typ: "Nullable(STRING)"},
		}},

		// CAST(? AS T) sets Exact: true and preserves nullability and arguments.
		{"SELECT CAST(? AS INT64) AS v", []wantParam{{typ: "INT64", exact: true}}},
		{"SELECT CAST(? AS Nullable(INT64)) AS v", []wantParam{{typ: "Nullable(INT64)", exact: true}}},
		{"SELECT CAST(? AS DECIMAL(10, 2)) AS v", []wantParam{{typ: "DECIMAL(10, 2)", exact: true, anyDecimal: false}}},
		{"SELECT CAST(? AS TIMESTAMP('Asia/Tokyo')) AS v", []wantParam{{typ: "TIMESTAMP('Asia/Tokyo')", exact: true}}},
		{"SELECT CAST(? AS Array(STRING)) AS v", []wantParam{{typ: "Array(STRING)", exact: true}}},
		{"SELECT CAST(CAST(? AS STRING) AS BYTES) AS v", []wantParam{{typ: "STRING", exact: true}}},
	} {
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
		{"SELECT ?", 7},
		{"SELECT ? + ?", 7},
		{"SELECT ? = ?", 7},
		{"SELECT ? || ?", 7},
		{"SELECT -?", 8},
		{"SELECT ARRAY[?]", 13},
		{"SELECT COALESCE(?, ?)", 16},
		{"SELECT ? UNION SELECT ?", 7},
		{"SELECT ? IS NULL", 7},
		{"SELECT abs(?)", 11},
		{"SELECT non_null(?)", 16},
		{"SELECT json_array(?)", 18},
		{"SELECT json_object('k', ?)", 24},
		{"SELECT * FROM t, unnest(?) AS x", 24},
		// Ambiguous arithmetic operators.
		{"SELECT id * ? FROM t", 12},
		{"SELECT ? * id FROM t", 7},
		{"SELECT ? / id FROM t", 7},
		{"SELECT iv / ? FROM t", 12},
		{"SELECT ts - ? FROM t", 12},
		{"SELECT dt - ? FROM t", 12},
		{"SELECT ? + iv FROM t", 7},
		{"SELECT ? - iv FROM t", 7},
		// DECIMAL arithmetic rejects bare ? because result scale depends on param scale.
		{"SELECT d + ? FROM t", 11},
		{"SELECT ? + d FROM t", 7},
		{"SELECT d - ? FROM t", 11},
		{"SELECT d * ? FROM t", 11},
		{"SELECT d / ? FROM t", 11},
		// Unannotated standalone unnest(?) in plain SELECT.
		{"SELECT * FROM unnest(?) AS x", 21},
		// Returning expression cannot infer bare ?.
		{"INSERT INTO t (id) VALUES (1) RETURNING ?", 40},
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
	parsed, perr := syntax.Parse("SELECT ? AS v FROM t ORDER BY id")
	if perr != nil {
		t.Fatal(perr)
	}
	_, err = Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Paginated: true})
	if got := reasonOf(err); got != reasons.TypeMismatch {
		t.Errorf("paginated SELECT ?: got %v, want TYPE_MISMATCH", err)
	}
}
