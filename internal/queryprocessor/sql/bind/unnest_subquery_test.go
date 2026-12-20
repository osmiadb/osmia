package bind

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// Standalone 1-item FROM unnest(...) binds 2+ columns as Array(Struct(...)),
// 1 column as flat Array(T) (unless the input is already 1-field Array(Struct)),
// infers omitted column types from top-level INSERT ... SELECT target columns
// (including nominal columns), and enforces MaxFields, MaxDepth, Paginated,
// and START JOB restrictions.
func TestStandaloneUnnestBindingAndInference(t *testing.T) {
	tbl := nominalTable(t)
	var reads int
	cat := oneTable{t: tbl, reads: &reads}

	// 1. Explicit column types: 1-col flat scalar, 2+-col Struct, and 1-field Array(Struct).
	for _, c := range []struct {
		sql        string
		wantParam  string
		wantCols   []string
		wantUnpack bool
	}{
		{
			sql:        "SELECT u.x FROM unnest($p1) AS u(x INT64)",
			wantParam:  "Array(INT64)",
			wantCols:   []string{"INT64"},
			wantUnpack: false,
		},
		{
			sql:        "SELECT u.a, u.b FROM unnest($p1) AS u(a INT64, b Nullable(STRING))",
			wantParam:  "Array(Struct(a INT64, b Nullable(STRING)))",
			wantCols:   []string{"INT64", "Nullable(STRING)"},
			wantUnpack: true,
		},
		{
			sql:        "SELECT u.x FROM unnest(ARRAY[STRUCT(1 AS x), STRUCT(2 AS x)]) AS u(x)",
			wantCols:   []string{"INT64"},
			wantUnpack: true,
		},
		{
			sql:        "SELECT u.x FROM unnest(ARRAY[STRUCT(1 AS x)]) AS u(x INT64)",
			wantCols:   []string{"INT64"},
			wantUnpack: true,
		},
		{
			sql:        "SELECT u.a, u.b FROM unnest(ARRAY[STRUCT(1 AS a, 'x' AS b)]) AS u(a, b)",
			wantCols:   []string{"INT64", "STRING"},
			wantUnpack: true,
		},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		sel := b.Statement.(*Select)
		if len(sel.Columns) != len(c.wantCols) {
			t.Errorf("bind %q: cols = %d, want %d", c.sql, len(sel.Columns), len(c.wantCols))
			continue
		}
		for i, wt := range c.wantCols {
			if got := sel.Columns[i].Type.String(); got != wt {
				t.Errorf("bind %q: col %d = %s, want %s", c.sql, i, got, wt)
			}
		}
		if c.wantParam != "" {
			if len(b.Params) != 1 || b.Params[0].Type.String() != c.wantParam {
				t.Errorf("bind %q: params = %+v, want [%s]", c.sql, b.Params, c.wantParam)
			}
		}
		u, _ := sel.From[0].Source.(*Unnest)
		if u == nil || u.Unpack != c.wantUnpack {
			t.Errorf("bind %q: From[0].Source = %+v, want *Unnest with Unpack=%t", c.sql, sel.From[0].Source, c.wantUnpack)
		}
	}

	// 2. Top-level INSERT ... SELECT reverse inference with omitted types,
	// including reordered columns, SELECT *, and nominal target columns.
	for _, c := range []struct {
		sql       string
		wantParam string
	}{
		{
			sql:       "INSERT INTO t (id, em, nid) SELECT u.id, u.em, u.nid FROM unnest($p1) AS u(id, em, nid)",
			wantParam: "Array(Struct(id public.order_id, em public.email, nid Nullable(public.order_id)))",
		},
		{
			sql:       "INSERT INTO t (em, id) SELECT u.b, u.a FROM unnest($p1) AS u(a, b)",
			wantParam: "Array(Struct(a public.order_id, b public.email))",
		},
		{
			sql:       "INSERT INTO t (id, em) SELECT * FROM unnest($p1) AS u(id, em)",
			wantParam: "Array(Struct(id public.order_id, em public.email))",
		},
		{
			sql:       "INSERT INTO t (id) SELECT u.id FROM unnest($p1) AS u(id)",
			wantParam: "Array(public.order_id)",
		},
		{
			sql:       "INSERT INTO t (id, em) SELECT u.id, 'fixed@example.com' FROM unnest($p1) AS u(id)",
			wantParam: "Array(public.order_id)",
		},
		{
			sql:       "INSERT INTO t (id, em) SELECT u.a, u.b FROM unnest($p1) AS u(a, b) UNION ALL SELECT 1, 'x'",
			wantParam: "Array(Struct(a public.order_id, b public.email))",
		},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		if len(b.Params) != 1 || b.Params[0].Type.String() != c.wantParam {
			t.Errorf("bind %q: params = %+v, want [%s]", c.sql, b.Params, c.wantParam)
		}
	}

	// 3. Rejections when omitted types cannot be uniquely inferred.
	for _, sql := range []string{
		"SELECT u.a, u.b FROM unnest($p1) AS u(a, b)",
		"INSERT INTO t (id, em) SELECT u.a, u.a FROM unnest($p1) AS u(a)",                       // conflicting target types (order_id vs email)
		"INSERT INTO t (id) SELECT u.a FROM unnest($p1) AS u(a, b)",                             // b unused in target list
		"INSERT INTO t (raw_i) SELECT u.a + 1 FROM unnest($p1) AS u(a)",                         // expression, not direct col ref
		"INSERT INTO t (id) SELECT (SELECT u.id FROM unnest($p1) AS u(id))",                     // non-top-level scalar subquery
		"INSERT INTO t (id) WITH c AS (SELECT u.id FROM unnest($p1) AS u(id)) SELECT id FROM c", // CTE, not top-level INSERT SELECT
	} {
		if _, err := bindInBound(t, sql, cat, cat); reasonOf(err) != reasons.TypeMismatch {
			t.Errorf("bind %q: got %v, want TYPE_MISMATCH", sql, err)
		}
	}

	// 4. Paginated standalone unnest fails with INVALID_REQUEST.
	parsed, perr := syntax.Parse("SELECT u.x FROM unnest($p1) AS u(x INT64) ORDER BY u.x")
	if perr != nil {
		t.Fatal(perr)
	}
	if _, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Paginated: true}); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("paginated standalone unnest: got %v, want INVALID_REQUEST", err)
	}

	// 5. START JOB INSERT ... SELECT rejects standalone unnest with INVALID_REQUEST.
	if _, err := bindInBound(t, "START JOB INSERT INTO t (id) SELECT u.id FROM unnest($p1) AS u(id)", cat, cat); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("START JOB standalone unnest: got %v, want INVALID_REQUEST", err)
	}

	// 6. MaxFields (256) and MaxDepth (16) enforced with INVALID_VALUE.
	var cols257 []string
	for i := range types.MaxFields + 1 {
		cols257 = append(cols257, fmt.Sprintf("c%d INT64", i))
	}
	sql257 := "SELECT * FROM unnest($p1) AS u(" + strings.Join(cols257, ", ") + ")"
	if _, err := bindInBound(t, sql257, cat, cat); reasonOf(err) != reasons.InvalidValue {
		t.Errorf("unnest with 257 cols: got %v, want INVALID_VALUE", err)
	}
	// Array(Struct(a <15-deep Struct>, b INT64)) = depth 17 > MaxDepth (16).
	deep15 := strings.Repeat("Struct(x ", 15) + "INT64" + strings.Repeat(")", 15)
	sqlDeep := fmt.Sprintf("SELECT u.a, u.b FROM unnest($p1) AS u(a %s, b INT64)", deep15)
	if _, err := bindInBound(t, sqlDeep, cat, cat); reasonOf(err) != reasons.InvalidValue {
		t.Errorf("unnest with depth 17: got %v, want INVALID_VALUE", err)
	}
	// Depth 16 (Array(Struct(a <14-deep Struct>, b INT64))) succeeds.
	deep14 := strings.Repeat("Struct(x ", 14) + "INT64" + strings.Repeat(")", 14)
	if _, err := bindInBound(t, fmt.Sprintf("SELECT u.a, u.b FROM unnest($p1) AS u(a %s, b INT64)", deep14), cat, cat); err != nil {
		t.Errorf("unnest with depth 16: got %v, want nil", err)
	}
}

// 2+-column scalar subqueries return Nullable(Struct(<col> <T>, ...)), require
// non-empty unique column names (INVALID_REQUEST), and enforce MaxFields and
// MaxDepth (INVALID_VALUE).
func TestMultiColumnScalarSubqueryBinding(t *testing.T) {
	var reads int
	cat := oneTable{t: nominalTable(t), reads: &reads}

	// Valid 2-column scalar subquery and field access.
	b, err := bindInBound(t, "SELECT (SELECT id, em FROM t LIMIT 1) AS pair, (SELECT id, em FROM t LIMIT 1).em AS email", cat, cat)
	if err != nil {
		t.Fatalf("bind 2-col scalar subquery: %v", err)
	}
	sel := b.Statement.(*Select)
	if got := sel.Columns[0].Type.String(); got != "Nullable(Struct(id public.order_id, em public.email))" {
		t.Errorf("pair type = %s, want Nullable(Struct(id public.order_id, em public.email))", got)
	}
	if got := sel.Columns[1].Type.String(); got != "Nullable(public.email)" {
		t.Errorf("email type = %s, want Nullable(public.email)", got)
	}

	// Missing column name or duplicate column name fails with INVALID_REQUEST.
	for _, sql := range []string{
		"SELECT (SELECT 1, 2) AS v",
		"SELECT (SELECT id, 1 FROM t LIMIT 1) AS v",
		"SELECT (SELECT id AS a, raw_i AS a FROM t LIMIT 1) AS v",
		"SELECT (SELECT id, id FROM t LIMIT 1) AS v",
	} {
		if _, err := bindInBound(t, sql, cat, cat); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("bind %q: got %v, want INVALID_REQUEST", sql, err)
		}
	}

	// MaxFields (256) enforced with INVALID_VALUE.
	var items257 []string
	for i := range types.MaxFields + 1 {
		items257 = append(items257, fmt.Sprintf("1 AS c%d", i))
	}
	sql257 := "SELECT (SELECT " + strings.Join(items257, ", ") + ") AS v"
	if _, err := bindInBound(t, sql257, cat, cat); reasonOf(err) != reasons.InvalidValue {
		t.Errorf("257-col scalar subquery: got %v, want INVALID_VALUE", err)
	}

	// MaxDepth (16) enforced with INVALID_VALUE: Struct wrapping 16-deep Struct is depth 17.
	deep16 := strings.Repeat("Struct(x ", 16) + "INT64" + strings.Repeat(")", 16)
	sqlDeep := fmt.Sprintf("SELECT (SELECT CAST($p1 AS %s) AS a, 1 AS b) AS v", deep16)
	if _, err := bindInBound(t, sqlDeep, cat, cat); reasonOf(err) != reasons.InvalidValue {
		t.Errorf("depth-17 scalar subquery: got %v, want INVALID_VALUE", err)
	}
	// Depth 16 (Struct wrapping 15-deep Struct) succeeds.
	deep15 := strings.Repeat("Struct(x ", 15) + "INT64" + strings.Repeat(")", 15)
	if _, err := bindInBound(t, fmt.Sprintf("SELECT (SELECT CAST($p1 AS %s) AS a, 1 AS b) AS v", deep15), cat, cat); err != nil {
		t.Errorf("depth-16 scalar subquery: got %v, want nil", err)
	}
}

func TestUnnestAliasErrorUsesIdentWithoutPanicking(t *testing.T) {
	tbl := nominalTable(t)
	var reads int
	cat := oneTable{t: tbl, reads: &reads}

	// Conflicting INSERT target types with an uppercase quoted unnest alias
	// returns TYPE_MISMATCH and names the alias without panicking.
	_, err := bindInBound(t, `INSERT INTO t (id, em) SELECT "BadAlias", "BadAlias" FROM unnest($xs) AS "BadAlias"`, cat, cat)
	if reasonOf(err) != reasons.TypeMismatch || err == nil || !strings.Contains(err.Error(), "BadAlias") {
		t.Errorf("uppercase unnest alias conflict = %v, want TYPE_MISMATCH mentioning BadAlias", err)
	}

	// Unaliased uppercase UNNEST reports lowercase unnest in errors.
	_, err = bindInBound(t, `SELECT missing FROM UNNEST(ARRAY[1])`, cat, cat)
	if reasonOf(err) != reasons.ObjectNotFound || err == nil || !strings.Contains(err.Error(), "unnest.missing") {
		t.Errorf("unaliased uppercase UNNEST missing column = %v, want OBJECT_NOT_FOUND mentioning unnest.missing", err)
	}
}

type oneTableWithType struct {
	oneTable
	typ *catalog.NominalType
}

func (c oneTableWithType) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.PublicID && name == "code_t" {
		return c.typ.Object(), true, nil
	}
	return c.oneTable.Name(ns, name)
}

func (c oneTableWithType) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == c.typ.ID {
		return c.typ, true, nil
	}
	return c.oneTable.Descriptor(id)
}

func TestStandaloneOneColWrappedUnnestBinding(t *testing.T) {
	nomCode := types.NominalOf(types.NominalTarget{ID: 120, Schema: "public", Name: "code_t"}, types.Of(types.String))
	nullNom := typestest.Must(types.NullableOf(nomCode))
	nullInt := typestest.Must(types.NullableOf(types.Of(types.Int64)))
	structKV := typestest.Must(types.StructOf([]types.Field{
		{Name: "k", Type: types.Of(types.String)},
		{Name: "v", Type: types.Of(types.Int64)},
	}))
	nullStruct := typestest.Must(types.NullableOf(structKV))
	arrStr := typestest.Must(types.ArrayOf(types.Of(types.String)))
	mapSI := typestest.Must(types.MapOf(types.Of(types.String), types.Of(types.Int64)))

	tbl := catalog.NewTable(30)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "ni", Type: nullInt},
		{Name: "nn", Type: nullNom},
		{Name: "ns", Type: nullStruct},
		{Name: "j", Type: types.Of(types.JSON)},
		{Name: "tags", Type: arrStr},
		{Name: "fs", Type: structKV},
		{Name: "fm", Type: mapSI},
		{Name: "fn", Type: nomCode},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	var reads int
	cat := oneTableWithType{
		oneTable: oneTable{t: tbl, reads: &reads},
		typ:      &catalog.NominalType{ID: 120, Base: types.Of(types.String)},
	}

	// Wrapped 1-field Array(Struct(...)) for Nullable, Array, and JSON; flat
	// Array(T) preserved for non-null Struct, Map, and Nominal.
	for _, tc := range []struct {
		sql        string
		wantParam  string
		wantCol    string
		wantColTyp string
		wantUnpack bool
	}{
		{"SELECT u.x FROM unnest($p) AS u(x Nullable(INT64))", "Array(Struct(x Nullable(INT64)))", "x", "Nullable(INT64)", true},
		{"SELECT u.x FROM unnest($p) AS u(x Nullable(public.code_t))", "Array(Struct(x Nullable(public.code_t)))", "x", "Nullable(public.code_t)", true},
		{"SELECT u.x FROM unnest($p) AS u(x Nullable(Struct(k STRING, v INT64)))", "Array(Struct(x Nullable(Struct(k STRING, v INT64))))", "x", "Nullable(Struct(k STRING, v INT64))", true},
		{"SELECT u.x FROM unnest($p) AS u(x JSON)", "Array(Struct(x JSON))", "x", "JSON", true},
		{"SELECT u.x FROM unnest($p) AS u(x Array(STRING))", "Array(Struct(x Array(STRING)))", "x", "Array(STRING)", true},
		{"INSERT INTO t (ni) SELECT u.ni FROM unnest($p) AS u(ni)", "Array(Struct(ni Nullable(INT64)))", "", "", true},
		{"INSERT INTO t (nn) SELECT u.nn FROM unnest($p) AS u(nn)", "Array(Struct(nn Nullable(public.code_t)))", "", "", true},
		{"INSERT INTO t (ns) SELECT u.ns FROM unnest($p) AS u(ns)", "Array(Struct(ns Nullable(Struct(k STRING, v INT64))))", "", "", true},
		{"INSERT INTO t (j) SELECT u.j FROM unnest($p) AS u(j)", "Array(Struct(j JSON))", "", "", true},
		{"INSERT INTO t (tags) SELECT u.tags FROM unnest($p) AS u(tags)", "Array(Struct(tags Array(STRING)))", "", "", true},
		{"INSERT INTO t (ni) SELECT u FROM unnest($p) AS u", "Array(Struct(u Nullable(INT64)))", "u", "Nullable(INT64)", true},
		{"INSERT INTO t (nn) SELECT u FROM unnest($p) AS u", "Array(Struct(u Nullable(public.code_t)))", "u", "Nullable(public.code_t)", true},
		{"INSERT INTO t (ns) SELECT u FROM unnest($p) AS u", "Array(Struct(u Nullable(Struct(k STRING, v INT64))))", "u", "Nullable(Struct(k STRING, v INT64))", true},
		{"INSERT INTO t (j) SELECT u FROM unnest($p) AS u", "Array(Struct(u JSON))", "u", "JSON", true},
		{"INSERT INTO t (tags) SELECT u FROM unnest($p) AS u", "Array(Struct(u Array(STRING)))", "u", "Array(STRING)", true},
		{`INSERT INTO t (j) SELECT "BadAlias" FROM unnest($p) AS "BadAlias"`, "Array(Struct(_col0 JSON))", "BadAlias", "JSON", true},
		{`INSERT INTO t (ni) SELECT "BadAlias" FROM unnest($p) AS "BadAlias"`, "Array(Struct(_col0 Nullable(INT64)))", "BadAlias", "Nullable(INT64)", true},
		{"SELECT u.x FROM unnest($p) AS u(x Struct(k STRING, v INT64))", "Array(Struct(k STRING, v INT64))", "x", "Struct(k STRING, v INT64)", false},
		{"SELECT u.x FROM unnest($p) AS u(x Map(STRING, INT64))", "Array(Map(STRING, INT64))", "x", "Map(STRING, INT64)", false},
		{"SELECT u.x FROM unnest($p) AS u(x public.code_t)", "Array(public.code_t)", "x", "public.code_t", false},
		{"INSERT INTO t (fs) SELECT u FROM unnest($p) AS u", "Array(Struct(k STRING, v INT64))", "u", "Struct(k STRING, v INT64)", false},
		{"INSERT INTO t (fm) SELECT u FROM unnest($p) AS u", "Array(Map(STRING, INT64))", "u", "Map(STRING, INT64)", false},
		{"INSERT INTO t (fn) SELECT u FROM unnest($p) AS u", "Array(public.code_t)", "u", "public.code_t", false},
	} {
		b, err := bindInBound(t, tc.sql, cat, cat)
		if err != nil {
			t.Errorf("bind %q: %v", tc.sql, err)
			continue
		}
		if len(b.Params) != 1 || b.Params[0].Type.String() != tc.wantParam {
			t.Errorf("bind %q: params = %+v, want [%s]", tc.sql, b.Params, tc.wantParam)
		}
		var sel *Query
		switch st := b.Statement.(type) {
		case *Select:
			sel = &st.Query
		case *Insert:
			sel = st.Query
		}
		u, _ := sel.From[0].Source.(*Unnest)
		if u == nil || u.Unpack != tc.wantUnpack || u.Cols != 1 {
			t.Errorf("bind %q: unnest = %+v, want Unpack=%t Cols=1", tc.sql, sel.From[0].Source, tc.wantUnpack)
		}
		if tc.wantCol != "" && (sel.Columns[0].Name != tc.wantCol || sel.Columns[0].Type.String() != tc.wantColTyp) {
			t.Errorf("bind %q: col 0 = (%q, %s), want (%q, %s)", tc.sql, sel.Columns[0].Name, sel.Columns[0].Type, tc.wantCol, tc.wantColTyp)
		}
	}

	// Literal ARRAY[] with illegal element type remains rejected with TYPE_MISMATCH.
	for _, sql := range []string{
		"SELECT u.x FROM unnest(ARRAY[]) AS u(x Nullable(INT64))",
		"SELECT u.x FROM unnest(ARRAY[]) AS u(x JSON)",
		"SELECT u.x FROM unnest(ARRAY[]) AS u(x Array(STRING))",
	} {
		if _, err := bindInBound(t, sql, cat, cat); reasonOf(err) != reasons.TypeMismatch {
			t.Errorf("bind %q: got %v, want TYPE_MISMATCH", sql, err)
		}
	}

	// MaxDepth = 16 succeeds; depth 17 fails with INVALID_VALUE (both typed and no-col).
	deep13 := strings.Repeat("Struct(x ", 13) + "INT64" + strings.Repeat(")", 13)
	deep14 := strings.Repeat("Struct(x ", 14) + "INT64" + strings.Repeat(")", 14)
	deep15 := strings.Repeat("Struct(x ", 15) + "INT64" + strings.Repeat(")", 15)
	for _, sql := range []string{
		fmt.Sprintf("SELECT u.x FROM unnest($p) AS u(x Nullable(%s))", deep14),
		fmt.Sprintf("SELECT u.x FROM unnest($p) AS u(x Array(%s))", deep13),
		fmt.Sprintf("SELECT u.x FROM unnest($p) AS u(x %s)", deep15), // non-null flat Array(deep15) = depth 16
	} {
		if _, err := bindInBound(t, sql, cat, cat); err != nil {
			t.Errorf("depth-16 bind %q: got %v, want nil", sql, err)
		}
	}
	for _, sql := range []string{
		fmt.Sprintf("SELECT u.x FROM unnest($p) AS u(x Nullable(%s))", deep15),
		fmt.Sprintf("SELECT u.x FROM unnest($p) AS u(x Array(%s))", deep14),
	} {
		if _, err := bindInBound(t, sql, cat, cat); reasonOf(err) != reasons.InvalidValue {
			t.Errorf("depth-17 bind %q: got %v, want INVALID_VALUE", sql, err)
		}
	}

	// No-col depth-16 pass vs depth-17 fail.
	depthTbl := catalog.NewTable(31)
	nest := func(n int) types.Type {
		cur := types.Of(types.Int64)
		for range n {
			cur = typestest.Must(types.StructOf([]types.Field{{Name: "x", Type: cur}}))
		}
		return cur
	}
	if _, err := depthTbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := depthTbl.AddColumn("d14", typestest.Must(types.NullableOf(nest(14)))); err != nil {
		t.Fatal(err)
	}
	if _, err := depthTbl.AddColumn("d15", typestest.Must(types.NullableOf(nest(15)))); err != nil {
		t.Fatal(err)
	}
	if err := depthTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	dcat := oneTable{t: depthTbl, reads: &reads}
	if _, err := bindInBound(t, "INSERT INTO t (d14) SELECT u FROM unnest($p) AS u", dcat, dcat); err != nil {
		t.Errorf("no-col depth-16 bind: got %v, want nil", err)
	}
	if _, err := bindInBound(t, "INSERT INTO t (d15) SELECT u FROM unnest($p) AS u", dcat, dcat); reasonOf(err) != reasons.InvalidValue {
		t.Errorf("no-col depth-17 bind: got %v, want INVALID_VALUE", err)
	}
}
