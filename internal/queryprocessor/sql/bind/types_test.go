package bind

import (
	"errors"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// createType binds CREATE TABLE of a table with the column c of the type
// typ, and returns the type of c.
func createType(t *testing.T, typ string) (types.Type, error) {
	t.Helper()
	var n int
	cat := oneTable{t: items(t), reads: &n}
	s, err := bindIn(t, "CREATE TABLE u (id INT64, c "+typ+", PRIMARY KEY (id))", cat, cat)
	if err != nil {
		return types.Type{}, err
	}
	return s.(*CreateTable).Def.Columns[1].Type, nil
}

// A column has the type that the statement writes, with the arguments of
// DECIMAL and TIMESTAMP and the parts of Array, Map, and Struct. The name of
// the type is the name that the statement writes.
func TestAColumnHasTheTypeThatTheStatementWrites(t *testing.T) {
	for typ, want := range map[string]string{
		"bool":           "BOOL",
		"UINT64":         "UINT64",
		"FLOAT64":        "FLOAT64",
		"decimal(12, 2)": "DECIMAL(12, 2)",
		"DECIMAL(38,38)": "DECIMAL(38, 38)",
		"BYTES":          "BYTES",
		"UUID":           "UUID",
		"TIMESTAMP":      "TIMESTAMP",
		"DATE":           "DATE",
		"INTERVAL":       "INTERVAL",
		"Nullable(JSON)": "Nullable(JSON)",
		"Array(Struct(x INT64, \"order\" Nullable(STRING)))":    `Array(Struct(x INT64, "order" Nullable(STRING)))`,
		"map(STRING, Array(INT64))":                             "Map(STRING, Array(INT64))",
		"Nullable(Struct(p DECIMAL(5, 1), q Map(DATE, BYTES)))": "Nullable(Struct(p DECIMAL(5, 1), q Map(DATE, BYTES)))",
	} {
		got, err := createType(t, typ)
		if err != nil || got.String() != want {
			t.Errorf("the column of the type %s has the type %s, %v; want %s", typ, got, err, want)
		}
		if again, err := createType(t, got.String()); err != nil || !again.Equal(got) {
			t.Errorf("the name %s of a type binds to %s, %v", got, again, err)
		}
	}
}

// A type that breaks a rule of the types fails with the reason of the
// rule. A type that the DB does not have fails with SQL_SYNTAX, and
// sqlOffset is the offset of the type inside that breaks the rule. A column,
// and a field of a Struct in a column, of Nullable(Array(T)) or
// Nullable(Map(K, V)) fail with INVALID_REQUEST.
func TestATypeThatBreaksARuleFailsWithItsReason(t *testing.T) {
	syntaxAt := func(typ, inner string) failure {
		return failure{reasons.SqlSyntax, strconv.Itoa(len("CREATE TABLE u (id INT64, c ") + strings.Index(typ, inner))}
	}
	deep := "INT64"
	for range types.MaxDepth + 1 {
		deep = "Array(Struct(f " + deep + "))"
	}
	fields := make([]string, types.MaxFields+1)
	for i := range fields {
		fields[i] = "f" + strconv.Itoa(i) + " INT64"
	}
	for _, c := range []struct {
		typ  string
		want failure
	}{
		{"Nullable(Nullable(INT64))", syntaxAt("Nullable(Nullable(INT64))", "Nullable(INT64)")},
		{"Nullable(Array(INT64))", failure{reason: reasons.InvalidRequest}},
		{"Nullable(Map(STRING, INT64))", failure{reason: reasons.InvalidRequest}},
		{"Struct(a Nullable(Array(INT64)))", failure{reason: reasons.InvalidRequest}},
		{"Nullable(Struct(a Struct(b Nullable(Map(STRING, INT64)))))", failure{reason: reasons.InvalidRequest}},
		{"Array(Struct(a Nullable(Array(INT64))))", failure{reason: reasons.InvalidRequest}},
		{"Map(STRING, Struct(a Nullable(Map(STRING, INT64))))", failure{reason: reasons.InvalidRequest}},
		{"Nullable(Array(Nullable(INT64)))", syntaxAt("Nullable(Array(Nullable(INT64)))", "Nullable(INT64)")},
		{"Struct(a Array(INT64), b Map(STRING, INT64), c Nullable(Struct(d Array(INT64))))", failure{}},
		{"Array(Nullable(INT64))", syntaxAt("Array(Nullable(INT64))", "Nullable")},
		{"Array(Array(INT64))", syntaxAt("Array(Array(INT64))", "Array(INT64)")},
		{"Array(JSON)", syntaxAt("Array(JSON)", "JSON")},
		{"Map(JSON, INT64)", syntaxAt("Map(JSON, INT64)", "JSON")},
		{"Map(Nullable(STRING), INT64)", syntaxAt("Map(Nullable(STRING), INT64)", "Nullable")},
		{"Map(STRING, Nullable(INT64))", syntaxAt("Map(STRING, Nullable(INT64))", "Nullable")},
		{"Struct(a Map(Array(INT64), INT64))", syntaxAt("Struct(a Map(Array(INT64), INT64))", "Array")},
		{"Struct(a INT64, a STRING)", failure{reason: reasons.InvalidRequest}},
		{"Struct(\"A\" INT64)", failure{reason: reasons.InvalidValue}},
		{"Struct(" + strings.Join(fields, ", ") + ")", failure{reason: reasons.InvalidValue}},
		{"Struct(" + strings.Join(fields[:types.MaxFields], ", ") + ")", failure{}},
		{deep, failure{reason: reasons.InvalidValue}},
		{"DECIMAL(39, 0)", failure{reason: reasons.InvalidValue}},
		{"DECIMAL(99999999999999999999, 0)", failure{reason: reasons.InvalidValue}},
		{"DECIMAL(5, 6)", failure{reason: reasons.InvalidValue}},
		{"DECIMAL(0, 0)", failure{reason: reasons.InvalidValue}},
	} {
		_, err := createType(t, c.typ)
		if got := failureOf(t, err); got != c.want {
			t.Errorf("a column of %.60s: %v (%+v), want %+v", c.typ, err, got, c.want)
		}
	}
}

// failure is the reason and the sqlOffset of an error.
type failure struct {
	reason reasons.Error
	offset string
}

// failureOf returns the reason and the sqlOffset of err.
func failureOf(t *testing.T, err error) failure {
	t.Helper()
	var e *dberr.Error
	if !errors.As(err, &e) {
		return failure{}
	}
	f := failure{reason: e.Reason()}
	for _, d := range e.Wire("t").Details() {
		m, err := connectproto.UnmarshalErrorDetail(d)
		if err != nil {
			t.Fatal(err)
		}
		if info, ok := m.(*errdetails.ErrorInfo); ok {
			f.offset = info.GetMetadata()["sqlOffset"]
		}
	}
	return f
}

// The type of a CAST follows the rules of the types.
func TestTheTypeOfACastFollowsTheRules(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	_, err := bindIn(t, "SELECT CAST(NULL AS Array(Nullable(INT64)))", cat, cat)
	if got, want := failureOf(t, err), (failure{reasons.SqlSyntax, "26"}); got != want {
		t.Errorf("a CAST to Array(Nullable(INT64)): %v (%+v), want %+v", err, got, want)
	}
	s, err := bindIn(t, "SELECT CAST(NULL AS Array(INT64))", cat, cat)
	if err != nil || s.(*Select).Columns[0].Type.String() != "Nullable(Array(INT64))" {
		t.Errorf("a CAST to Array(INT64): %v, want the type Nullable(Array(INT64))", err)
	}
}

// A primary key has no column of a type without an order: JSON, Array,
// Struct, or Map. It can have a column of each other type.
func TestAPrimaryKeyHasAColumnOfATypeWithAnOrder(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for typ, want := range map[string]reasons.Error{
		"JSON":               reasons.InvalidRequest,
		"Array(INT64)":       reasons.InvalidRequest,
		"Struct(a INT64)":    reasons.InvalidRequest,
		"Map(STRING, INT64)": reasons.InvalidRequest,
		"FLOAT64":            {},
		"DECIMAL(10, 2)":     {},
		"UUID":               {},
		"TIMESTAMP":          {},
		"BYTES":              {},
	} {
		_, err := bindIn(t, "CREATE TABLE u (k "+typ+", PRIMARY KEY (k))", cat, cat)
		if got := reasonOf(err); got != want || (err == nil) != (want == reasons.Error{}) {
			t.Errorf("a primary key of %s: %v, want the reason %v", typ, err, want)
		}
	}
}

// stretch returns the table with the object ID 7 and a column of a type
// with parts:
//
//	id INT64, d DECIMAL(5, 2), a Array(Struct(x INT64, y Nullable(STRING))),
//	m Map(STRING, INT64), j JSON, PRIMARY KEY (id)
func stretch(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	row := typestest.Must(types.StructOf([]types.Field{{Name: "x", Type: types.Of(types.Int64)}, {Name: "y", Type: typestest.Nullable(types.Of(types.String))}}))
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "d", Type: typestest.Must(types.DecimalOf(5, 2))},
		{Name: "a", Type: typestest.Must(types.ArrayOf(row))},
		{Name: "m", Type: typestest.Must(types.MapOf(types.Of(types.String), types.Of(types.Int64)))},
		{Name: "j", Type: types.Of(types.JSON)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// Static parameter inference determines '?' types solely from SQL and schema
// context, rejecting bare '?' without static context.
func TestAParameterTakesTheTypeOfTheColumnThatItTakesThePlaceOf(t *testing.T) {
	var n int
	cat := oneTable{t: stretch(t), reads: &n}
	for _, c := range []struct {
		sql      string
		wantType string
		wantErr  reasons.Error
	}{
		{"INSERT INTO t (id, d) VALUES (1, $p1)", "Nullable(DECIMAL(5, 2))", reasons.Error{}},
		{"INSERT INTO t (id, d) VALUES (1, CAST($p1 AS FLOAT64))", "", reasons.TypeMismatch},
		{"INSERT INTO t (id, a) VALUES (1, $p1)", "Nullable(Array(Struct(x INT64, y Nullable(STRING))))", reasons.Error{}},
		{"UPDATE t SET m = $p1 WHERE id = 1", "Nullable(Map(STRING, INT64))", reasons.Error{}},
		{"SELECT id FROM t WHERE d > $p1", "Nullable(DECIMAL(5, 2))", reasons.Error{}},
		{"SELECT id FROM t WHERE d > CAST($p1 AS INT64)", "", reasons.TypeMismatch},
		{"SELECT id FROM t WHERE a = $p1", "Nullable(Array(Struct(x INT64, y Nullable(STRING))))", reasons.Error{}},
		{"SELECT id FROM t WHERE a != $p1", "Nullable(Array(Struct(x INT64, y Nullable(STRING))))", reasons.Error{}},
		{"SELECT id FROM t WHERE m IS NOT DISTINCT FROM $p1", "Nullable(Map(STRING, INT64))", reasons.Error{}},
		{"SELECT u FROM unnest($p1) AS u(u INT64)", "Array(INT64)", reasons.Error{}},
		{"SELECT id FROM t WHERE j < $p1", "", reasons.TypeMismatch},
		{"SELECT id FROM t ORDER BY m", "", reasons.TypeMismatch},
		{"SELECT id FROM t ORDER BY d DESC", "", reasons.Error{}},
		{"SELECT $p1", "", reasons.TypeMismatch},
		{"SELECT CAST($p1 AS DECIMAL(5, 2))", "DECIMAL(5, 2)", reasons.Error{}},
		{"SELECT a, m, j FROM t", "", reasons.Error{}},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if got := reasonOf(err); got != c.wantErr || (err == nil) != (c.wantErr == reasons.Error{}) {
			t.Errorf("bind %q: %v, want the reason %v", c.sql, err, c.wantErr)
			continue
		}
		if err == nil && c.wantType != "" {
			if len(b.Params) != 1 || b.Params[0].Type.String() != c.wantType {
				t.Errorf("bind %q: inferred params %+v, want %s", c.sql, b.Params, c.wantType)
			}
		}
	}
}

// ParseType reads the name of each type back as the type: the name of a
// column of a result gives its type, with its time zone and the names of its
// fields.
func TestParseTypeReadsTheNameOfEachType(t *testing.T) {
	r := rand.New(rand.NewPCG(0x7061727365, 1))
	for range 500 {
		want := typestest.Type(r, 3)
		got, err := ParseType(want.String())
		if err != nil {
			t.Fatalf("ParseType(%s): %v", want, err)
		}
		if !got.Equal(want) || got.String() != want.String() {
			t.Errorf("ParseType(%s) = %s", want, got)
		}
	}
}

// ParseType refuses a text that is not one type of the DB.
func TestParseTypeRefusesATextThatIsNotAType(t *testing.T) {
	for _, text := range []string{"", "VARCHAR", "task_id", "INT64 INT64", "INT64;", "Array(Nullable(INT64))", "Struct(INT64)", "DECIMAL(39, 1)", "TIMESTAMP('Nowhere/Town')", "STRING\xff", strings.Repeat("Array(", 1000), strings.Repeat(" ", syntax.MaxStatementBytes+1)} {
		if typ, err := ParseType(text); err == nil {
			t.Errorf("ParseType(%q) = %s, want an error", text, typ)
		}
	}
}

func TestParseTypeReadsNominalTypes(t *testing.T) {
	for _, text := range []string{
		"public.task_id",
		"Nullable(public.task_id)",
		"Array(public.task_id)",
		"Map(public.plan_id, public.task_id)",
		"Struct(id public.task_id, plan Nullable(billing.plan_id))",
		`public."order"`,
	} {
		got, err := ParseType(text)
		if err != nil {
			t.Errorf("ParseType(%q): %v", text, err)
			continue
		}
		if got.String() != text {
			t.Errorf("ParseType(%q).String() = %q", text, got.String())
		}
	}
}

func TestCastAndNonNullWithNominalTypes(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT CAST(1 AS public.task_id)", reasons.ObjectNotFound},
		{"SELECT non_null(CAST(1 AS Nullable(INT64)))", reasons.Error{}},
		{"SELECT non_null(1)", reasons.TypeMismatch},
	} {
		if _, err := bindIn(t, tc.sql, cat, cat); reasonOf(err) != tc.want {
			t.Errorf("bind %q: %v, want %v", tc.sql, err, tc.want)
		}
	}
}

// ARRAY(<query>) of one column is an Array of the type of the column, and
// of more columns an Array of Structs whose fields are the columns, by
// their names. A column that an Array cannot hold, a column without a name,
// and two columns of one name fail.
func TestTheTypeOfAnArrayOfAQuery(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}
	for _, c := range []struct {
		sql  string
		want string
	}{
		{"SELECT ARRAY(SELECT id FROM t) AS ids", "Array(INT64)"},
		{"SELECT ARRAY(SELECT id, name AS n FROM t) AS rows", "Array(Struct(id INT64, n STRING))"},
		{"SELECT ARRAY(SELECT ARRAY(SELECT name FROM t) AS names FROM t) AS a", "TYPE_MISMATCH"},
		{"SELECT ARRAY(SELECT CAST(NULL AS Nullable(INT64)) FROM t) AS a", "TYPE_MISMATCH"},
		{"SELECT ARRAY(SELECT id, id + 1 FROM t) AS a", "INVALID_REQUEST"},
		{"SELECT ARRAY(SELECT id, name AS id FROM t) AS a", "INVALID_REQUEST"},
	} {
		st, err := bindIn(t, c.sql, cat, cat)
		got := ""
		if err != nil {
			got = reasonOf(err).Reason()
		} else {
			got = st.(*Select).Columns[0].Type.String()
		}
		if got != c.want {
			t.Errorf("%s: %s, want %s", c.sql, got, c.want)
		}
	}
}

func TestErrorMessageParity(t *testing.T) {
	var n int
	cat := oneTable{t: items(t), reads: &n}

	// DECIMAL precision/scale messages include actual values and limit.
	_, err := createType(t, "DECIMAL(39, 0)")
	if err == nil || !strings.Contains(err.Error(), "39") || !strings.Contains(err.Error(), "38") {
		t.Errorf("DECIMAL(39, 0) = %v, want actual precision 39 and limit 38", err)
	}
	_, err = createType(t, "DECIMAL(5, 6)")
	if err == nil || !strings.Contains(err.Error(), "5") || !strings.Contains(err.Error(), "6") {
		t.Errorf("DECIMAL(5, 6) = %v, want actual precision 5 and scale 6", err)
	}

	// CREATE [TENANT] TYPE preserves DECIMAL(p, s) and reserved-word quoting.
	_, err = bindIn(t, "CREATE TENANT TYPE my_t AS DECIMAL(12, 2)", cat, cat)
	if err == nil || !strings.Contains(err.Error(), "DECIMAL(12, 2)") {
		t.Errorf("CREATE TENANT TYPE DECIMAL(12, 2) = %v, want DECIMAL(12, 2)", err)
	}
	_, err = bindIn(t, `CREATE TYPE my_t AS Struct("order" INT64)`, cat, cat)
	if err == nil || !strings.Contains(err.Error(), `Struct("order" INT64)`) {
		t.Errorf("CREATE TYPE Struct reserved = %v, want Struct(\"order\" INT64)", err)
	}

	// Function argument mismatch keeps Array casing; COALESCE/NULLIF stay lowercase.
	_, err = bindIn(t, "SELECT has(1, 2)", cat, cat)
	if err == nil || !strings.Contains(err.Error(), "Array") {
		t.Errorf("has(1, 2) = %v, want Array casing", err)
	}
	_, err = bindIn(t, "SELECT COALESCE(DISTINCT 1)", cat, cat)
	if err == nil || !strings.Contains(err.Error(), "coalesce") {
		t.Errorf("COALESCE(DISTINCT 1) = %v, want lowercase coalesce", err)
	}
	_, err = bindIn(t, "SELECT NULLIF(DISTINCT 1, 2)", cat, cat)
	if err == nil || !strings.Contains(err.Error(), "nullif") {
		t.Errorf("NULLIF(DISTINCT 1, 2) = %v, want lowercase nullif", err)
	}

	// Non-ordered comparison mismatch reports the SQL type kind.
	_, err = bindIn(t, "SELECT CAST('{}' AS JSON) < CAST('{}' AS JSON)", cat, cat)
	if err == nil || !strings.Contains(err.Error(), "type JSON") {
		t.Errorf("JSON < JSON = %v, want type JSON", err)
	}
	_, err = bindIn(t, "SELECT ARRAY[1] < ARRAY[2]", cat, cat)
	if err == nil || !strings.Contains(err.Error(), "type Array") || strings.Contains(err.Error(), "Array(INT64)") {
		t.Errorf("Array < Array = %v, want type Array", err)
	}

	// tenantTypeIdent keeps unquoted schema.name even for a reserved type name.
	tbl := catalog.NewTable(99)
	tid, err := tbl.AddColumn("tn", types.NominalOf(types.NominalTarget{ID: 55, Schema: catalog.PublicName, Name: "order", IsTenant: true}, types.Of(types.String)))
	if err != nil {
		t.Fatal(err)
	}
	tbl.TenantColumn = tid
	if got := tenantTypeIdent(tbl).String(); got != "public.order" {
		t.Errorf("tenantTypeIdent = %q, want %q", got, "public.order")
	}
}
