package conformance

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/encoding/protojson"
)

// The tests in this file check properties of the values of every type with
// values from the generator, through the server: a value comes back from
// its parameter, reads back from its text, and compares in the order of a
// primary key.

// propertyRows is the number of the rows of each table of the property
// tests. All the rows of a table go in with one statement.
const propertyRows = 24

// typeTable is a table with a column of each of its types, and rows of
// values of them.
type typeTable struct {
	name  string
	types []*sqlType
	rows  [][]genValue
}

// newTypeTable returns the table name with a column of each type of types,
// and propertyRows rows of values from g.
func newTypeTable(g *generator, name string, types []*sqlType) typeTable {
	tt := typeTable{name: name, types: types}
	for range propertyRows {
		row := make([]genValue, len(types))
		for i, typ := range types {
			row[i] = g.value(typ)
		}
		tt.rows = append(tt.rows, row)
	}
	return tt
}

// column returns the name of the column i.
func column(i int) string { return "c" + strconv.Itoa(i) }

// create returns the statement that creates the table, with the primary
// key id before the columns of the types.
func (tt typeTable) create() *osmiav1.SqlStep {
	defs := []string{"id INT64"}
	for i, typ := range tt.types {
		defs = append(defs, column(i)+" "+typ.String())
	}
	return sqlStep("CREATE TABLE " + tt.name + " (" + strings.Join(defs, ", ") + ", PRIMARY KEY (id))")
}

// insert returns one statement that inserts every row, with its number as
// its id, and a parameter for each value.
func (tt typeTable) insert() *osmiav1.SqlStep {
	names := []string{"id"}
	for i := range tt.types {
		names = append(names, column(i))
	}
	var rows []string
	var params []*osmiav1.Value
	for id, row := range tt.rows {
		rows = append(rows, "("+marks(len(params), len(tt.types)+1)+")")
		params = append(params, int64Value(int64(id)))
		for _, v := range row {
			params = append(params, v.sent)
		}
	}
	return sqlStep("INSERT INTO "+tt.name+" ("+strings.Join(names, ", ")+") VALUES "+strings.Join(rows, ", "), params...)
}

// result returns the columns and the rows of a query that returns id and
// then an item of each type, with the names of the columns, in the order
// of id. want gives the value of the item of the type typ for the value v.
func (tt typeTable) result(want func(typ *sqlType, v genValue) *osmiav1.Value) ([]*osmiav1.Column, []*osmiav1.Row) {
	columns := []*osmiav1.Column{{Name: "id", Type: "INT64"}}
	for i, typ := range tt.types {
		columns = append(columns, &osmiav1.Column{Name: column(i), Type: typ.String()})
	}
	var rows []*osmiav1.Row
	for id, row := range tt.rows {
		vs := []*osmiav1.Value{int64Value(int64(id))}
		for i, v := range row {
			vs = append(vs, want(tt.types[i], v))
		}
		rows = append(rows, values(vs...))
	}
	return columns, rows
}

// withNullable returns types, and Nullable of each of them that can be
// Nullable.
func withNullable(types []*sqlType) []*sqlType {
	out := slices.Clone(types)
	for _, typ := range types {
		if typ.canBeNullable() {
			n := *typ
			n.nullable = true
			out = append(out, &n)
		}
	}
	return out
}

// A value of each type, sent as a parameter, comes back in a result as the
// same value, over gRPC and HTTP/JSON. The values come from the generator:
// each scalar type with the edges of its range, and Array, Map, and Struct
// in each other, with NULL where the types allow it. Where many forms give
// one value, the server returns one form: a DECIMAL with the digits of its
// scale, a TIMESTAMP cut to microseconds, 0.0 for -0.0, a Map in the order
// of its keys, and the text form of a JSON.
func TestAValueOfEachTypeComesBackFromItsParameter(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := newGenerator(t)
			types := append(withNullable(g.scalarTypes()), g.compositeTypes(40, false)...)
			tt := newTypeTable(g, "sent", types)
			cl.execDDL(t, tt.create())
			cl.batch(t, tt.insert())
			columns, rows := tt.result(func(_ *sqlType, v genValue) *osmiav1.Value { return v.want })
			cl.checkValues(t, "SELECT * FROM sent ORDER BY id", nil, columns, rows)
		},
	})
}

// A value of each type with a text form, written as STRING with CAST and
// read back with CAST, is the same value. The text of an Array, a Map, and
// a Struct is the text of their JSON, with each BYTES in Base64. The one
// exception is a JSON null in a part of the type Nullable(JSON): the JSON
// of the part is null, which reads back as NULL. BYTES alone and a Map
// whose keys are not STRING have no text form.
func TestAValueOfEachTypeReadsBackFromItsText(t *testing.T) {
	parallel(t)
	g := newGenerator(t)
	var types []*sqlType
	for _, typ := range withNullable(g.scalarTypes()) {
		if typ.hasText() {
			types = append(types, typ)
		}
	}
	types = append(types, g.compositeTypes(40, true)...)
	tt := newTypeTable(g, "texts", types)
	items := []string{"id"}
	for i, typ := range types {
		expr := "CAST(" + column(i) + " AS STRING)"
		if typ.composite() {
			expr = "CAST(CAST(CAST(" + column(i) + " AS JSON) AS STRING) AS JSON)"
		}
		items = append(items, "CAST("+expr+" AS "+typ.nonNull().String()+") AS "+column(i))
	}
	columns, rows := tt.result(func(typ *sqlType, v genValue) *osmiav1.Value {
		if typ.composite() {
			return readBack(typ, v.want)
		}
		return v.want
	})
	// A CAST of JSON to an Array or a Map can give NULL, for the null of
	// JSON, so its type is Nullable.
	for i, typ := range types {
		if typ.kind == sqltypes.Array || typ.kind == sqltypes.Map {
			columns[i+1].Type = "Nullable(" + typ.nonNull().String() + ")"
		}
	}
	startReadOnlyIn(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.checkValues(t, "SELECT "+strings.Join(items, ", ")+" FROM texts ORDER BY id", nil, columns, rows)
		},
	}, func(t *testing.T, admin *client) {
		admin.execDDL(t, tt.create())
		admin.batch(t, tt.insert())
	})
}

// readBack returns v, a value of a part of the type t of a composite value,
// as it reads back from the JSON of the value: NULL in place of each JSON
// null whose type is Nullable(JSON).
func readBack(t *sqlType, v *osmiav1.Value) *osmiav1.Value {
	if _, ok := v.GetKind().(*osmiav1.Value_Null); ok {
		return v
	}
	// The other kinds have no part.
	keep := func() *osmiav1.Value { return v }
	return t.kind.Match(sqltypes.Cases[func() *osmiav1.Value]{
		Bool:      keep,
		Int64:     keep,
		Uint64:    keep,
		Decimal:   keep,
		Float64:   keep,
		String:    keep,
		Bytes:     keep,
		Uuid:      keep,
		Timestamp: keep,
		Date:      keep,
		Interval:  keep,
		Json: func() *osmiav1.Value {
			if t.nullable && v.GetJsonValue() == "null" {
				return nullValue()
			}
			return v
		},
		Array: func() *osmiav1.Value {
			var elems []*osmiav1.Value
			for _, e := range v.GetArrayValue().GetValues() {
				elems = append(elems, readBack(t.elem, e))
			}
			return arrayValue(elems...)
		},
		Struct: func() *osmiav1.Value {
			var fields []*osmiav1.Value
			for i, f := range v.GetStructValue().GetFields() {
				fields = append(fields, readBack(t.fields[i], f))
			}
			return structValue(fields...)
		},
		Map: func() *osmiav1.Value {
			var kv []*osmiav1.Value
			for _, e := range v.GetMapValue().GetEntries() {
				kv = append(kv, e.GetKey(), readBack(t.value, e.GetValue()))
			}
			return mapValue(kv...)
		},
	})()
}

// keyValues is the number of the values of each type that the test of the
// comparisons puts in a primary key.
const keyValues = 32

// The comparisons <, =, and > of a value of each type with an order agree
// with the order of the rows of a primary key of that type. The rows of
// the key are in the order of the specification: FALSE before TRUE, the
// numbers in their order, STRING and BYTES in the order of their bytes,
// UUID as unsigned numbers of 128 bits, and TIMESTAMP, DATE, and INTERVAL
// in time. A parameter that is another form of the value of a row, such as
// 1.5 for 1.50 and -0.0 for 0.0, is equal to it.
func TestTheComparisonsOfEachTypeAgreeWithTheOrderOfAPrimaryKey(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := newGenerator(t)
			var types []*sqlType
			for _, k := range orderedKinds {
				types = append(types, g.keyType(k))
			}
			for _, ps := range edgeDecimals {
				types = append(types, &sqlType{kind: sqltypes.Decimal, precision: ps[0], scale: ps[1]})
			}
			types = append(types, &sqlType{kind: sqltypes.Timestamp}, g.keyType(sqltypes.Timestamp))
			var ddlSteps, dmlSteps []*osmiav1.SqlStep
			keys := make([][]genValue, len(types))
			for i, typ := range types {
				table := "k" + strconv.Itoa(i)
				// The values are distinct, in the order of g.
				for range 4 * keyValues {
					v := g.value(typ)
					if len(keys[i]) < keyValues && !slices.ContainsFunc(keys[i], func(w genValue) bool { return compareKeys(typ.kind, w.want, v.want) == 0 }) {
						keys[i] = append(keys[i], v)
					}
				}
				var params []*osmiav1.Value
				for _, v := range keys[i] {
					params = append(params, v.sent)
				}
				ddlSteps = append(ddlSteps, sqlStep("CREATE TABLE "+table+" (k "+typ.String()+", PRIMARY KEY (k))"))
				dmlSteps = append(dmlSteps, sqlStep("INSERT INTO "+table+" (k) VALUES "+tuples(len(params), 1), params...))
			}
			cl.execDDL(t, ddlSteps...)
			cl.batch(t, dmlSteps...)
			for i, typ := range types {
				checkKeyOrder(t, cl, "k"+strconv.Itoa(i), typ, keys[i])
			}
		},
	})
}

// checkKeyOrder reads the rows of the table, whose primary key k has the
// type typ and the values keys, in the order of the key. Each row also has
// the results of <, =, and > of its key and each value of keys, sent as a
// parameter. It fails the test when the rows are not in the order of the
// specification, or a comparison does not agree with that order.
func checkKeyOrder(t *testing.T, cl *client, table string, typ *sqlType, keys []genValue) {
	t.Helper()
	sorted := slices.Clone(keys)
	slices.SortFunc(sorted, func(a, b genValue) int { return compareKeys(typ.kind, a.want, b.want) })
	// at[j] is the place of the value j of keys in the order of the key.
	at := make([]int, len(keys))
	for j, v := range keys {
		at[j] = slices.IndexFunc(sorted, func(w genValue) bool { return compareKeys(typ.kind, w.want, v.want) == 0 })
	}
	items := []string{"k"}
	columns := []*osmiav1.Column{{Name: "k", Type: typ.String()}}
	var params []*osmiav1.Value
	for j, v := range keys {
		for _, op := range []string{"<", "=", ">"} {
			name := map[string]string{"<": "lt", "=": "eq", ">": "gt"}[op] + strconv.Itoa(j)
			items = append(items, "k "+op+" "+marks(len(params), 1)+" AS "+name)
			columns = append(columns, &osmiav1.Column{Name: name, Type: "Nullable(BOOL)"})
			params = append(params, v.sent)
		}
	}
	var rows []*osmiav1.Row
	for i, v := range sorted {
		vs := []*osmiav1.Value{v.want}
		for j := range keys {
			vs = append(vs, boolValue(i < at[j]), boolValue(i == at[j]), boolValue(i > at[j]))
		}
		rows = append(rows, values(vs...))
	}
	cl.checkValues(t, "SELECT "+strings.Join(items, ", ")+" FROM "+table+" ORDER BY k", params, columns, rows)
}

// checkValues runs the query sql with params in a batch and with Query, and
// fails the test when either does not return the columns columns and the
// rows want, in their order. It names each value that differs, with its
// row, its column, and its type, up to a few of them.
func (c *client) checkValues(t *testing.T, sql string, params []*osmiav1.Value, columns []*osmiav1.Column, want []*osmiav1.Row) {
	t.Helper()
	r := c.batch(t, sqlStep(sql, params...))[0]
	compareValues(t, "ExecuteTx", r.GetRows().GetColumns(), r.GetRows().GetRows(), columns, want)
	got, res := c.query(t, &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(params...)})
	if got.code != 0 {
		t.Fatalf("Query of %.200s = %v, want the rows", sql, got)
	}
	compareValues(t, "Query", res.GetColumns(), res.GetRows(), columns, want)
}

// compareValues fails the test when the columns got and the rows rows that
// method returned are not columns and want.
func compareValues(t *testing.T, method string, got []*osmiav1.Column, rows []*osmiav1.Row, columns []*osmiav1.Column, want []*osmiav1.Row) {
	t.Helper()
	const most = 5
	diffs := 0
	differ := func(format string, args ...any) {
		t.Helper()
		if diffs++; diffs <= most {
			t.Errorf(method+": "+format, args...)
		}
	}
	for i := range max(len(got), len(columns)) {
		if i >= len(got) || i >= len(columns) || got[i].GetName() != columns[i].GetName() || got[i].GetType() != columns[i].GetType() {
			differ("the column %d is %v, want %v", i, at(got, i), at(columns, i))
		}
	}
	if len(rows) != len(want) {
		differ("%d rows, want %d", len(rows), len(want))
	}
	for i := range min(len(rows), len(want)) {
		g, w := rows[i].GetValues(), want[i].GetValues()
		for j := range max(len(g), len(w)) {
			if gs, ws := valueText(at(g, j)), valueText(at(w, j)); gs != ws {
				differ("the row %d has %s in the column %s of the type %s, want %s", i, gs, at(columns, j).GetName(), at(columns, j).GetType(), ws)
			}
		}
	}
	if diffs > most {
		t.Errorf("%s: %d more values differ", method, diffs-most)
	}
}

// at returns the element i of s, or nil when s has none.
func at[E any](s []*E, i int) *E {
	if i < len(s) {
		return s[i]
	}
	return nil
}

// valueText returns v in the form of Protobuf JSON, or "none" for nil.
func valueText(v *osmiav1.Value) string {
	if v == nil {
		return "none"
	}
	b, err := protojson.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(b)
}
