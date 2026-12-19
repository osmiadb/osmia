package workload

import (
	"encoding/json/v2"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The load of the types writes and reads the tables of typeTables: the
// table tyTable, which has a column of each type, a table with a primary key
// of each type that a key can have, and a table with a primary key of five
// columns of other types. typeTables makes the columns and the keys from the
// kinds of package types, so a new kind gets its columns and its key. The
// values come from the seed, and are often at an edge of their types: the
// smallest and the largest values, -0 of FLOAT64, DECIMAL texts with fewer
// digits after the point than the scale, a TIMESTAMP with a part of a
// microsecond, the empty STRING, BYTES, Array, and Map, a STRING with the
// byte 00, NULL in the fields of a Struct, a type that nests as many levels
// as a type can, and a Struct with as many fields as a Struct can have.
// Every value goes in through a parameter.
//
// The setup creates the tables, and inserts a row at each hot key of each:
// the keys 0 up to the number of the hot keys of tyTable, as in the tables
// of the data, and keys of the type of each other table. The workers insert
// rows at hot keys and at other keys, change the rows at hot keys, delete
// them, truncate a table now and then, and read the tables whole, by a range
// of the first column of their keys, and by a key, with ORDER BY of the key
// or without it. A statement that names a row by its key often gives a
// parameter in another form of the same value: -0 for 0, a DECIMAL with
// other zeros, a TIMESTAMP with a part of a microsecond. A bound of a range
// of DECIMAL can have more digits than the column holds.

// tyTable is the table with a column of each type.
const tyTable = "ty"

// Before each request of a worker, the worker sends a request on the tables
// of the types in about one in typeOpOneIn.
const typeOpOneIn = 3

// typeTable is a table of the load of the types.
type typeTable struct {
	name string
	// columns are the columns of the table, in their order, and key the
	// positions of the columns of the primary key in columns, in the order
	// of the key.
	columns []typeColumn
	key     []int
	// create is the statement that creates the table.
	create string
}

// typeColumn is a column of a table of the load of the types.
type typeColumn struct {
	name string
	typ  types.Type
}

// typeTables returns the tables of the load of the types: tyTable, a table
// with a primary key of each type of scalarTypes that a key can have, and
// the table kc, whose primary key has five columns of other types. It fails
// when the check cannot read the type of a column, which is a defect in the
// harness.
func typeTables() ([]typeTable, error) {
	scalars, err := scalarTypes()
	if err != nil {
		return nil, err
	}
	type spec struct {
		name    string
		columns [][2]string
		key     []string
	}
	columns, err := tyColumns(scalars)
	if err != nil {
		return nil, err
	}
	specs := []spec{{tyTable, slices.Concat([][2]string{{"k", "INT64"}}, columns), []string{"k"}}}
	for _, t := range scalars {
		if t.Kind().Ordered() {
			specs = append(specs, spec{"k_" + typeName(t), [][2]string{{"k", t.String()}, {"v", "INT64"}}, []string{"k"}})
		}
	}
	specs = append(specs, spec{"kc", [][2]string{{"c", "STRING"}, {"a", "BOOL"}, {"b", "DECIMAL(10, 2)"}, {"e", "TIMESTAMP"}, {"y", "BYTES"}, {"v", "INT64"}}, []string{"c", "a", "b", "e", "y"}})
	out := make([]typeTable, 0, len(specs))
	for _, sp := range specs {
		var defs []string
		for _, c := range sp.columns {
			defs = append(defs, c[0]+" "+c[1])
		}
		create := fmt.Sprintf("CREATE TABLE %s (%s, PRIMARY KEY (%s))", sp.name, strings.Join(defs, ", "), strings.Join(sp.key, ", "))
		p, err := syntax.Parse(create)
		if err != nil {
			return nil, fmt.Errorf("the statement that creates the table %s: %w", sp.name, err)
		}
		ct, ok := p.Statement.(*syntax.CreateTable)
		if !ok {
			return nil, fmt.Errorf("the statement that creates the table %s is a %T", sp.name, p.Statement)
		}
		tt := typeTable{name: sp.name, create: create}
		for _, c := range ct.Columns {
			typ, err := sqlmodel.TypeOf(c.Type)
			if err != nil {
				return nil, fmt.Errorf("the column %s of the table %s: %w", c.Name.Name, sp.name, err)
			}
			tt.columns = append(tt.columns, typeColumn{name: c.Name.Name, typ: typ})
		}
		for _, name := range sp.key {
			tt.key = append(tt.key, slices.IndexFunc(tt.columns, func(c typeColumn) bool { return c.name == name }))
		}
		out = append(out, tt)
	}
	return out, nil
}

// scalarTypes returns a type of each kind that holds no other value: of
// DECIMAL, with the edges of its precision and its scale.
func scalarTypes() ([]types.Type, error) {
	var out []types.Type
	for k := types.Kind(1); k.Valid(); k++ {
		switch {
		case k.IsComposite(), k == types.Nominal:
		case k == types.Decimal:
			for _, ps := range [][2]int{{38, 0}, {38, 38}, {12, 4}} {
				t, err := types.DecimalOf(ps[0], ps[1])
				if err != nil {
					return nil, err
				}
				out = append(out, t)
			}
		default:
			out = append(out, types.Of(k))
		}
	}
	return out, nil
}

// typeName returns the name of the type t in the names of the columns and
// the tables of the load, such as decimal_12_4.
func typeName(t types.Type) string {
	name := strings.ToLower(t.Kind().String())
	switch t.Kind() {
	case types.Decimal:
		name += fmt.Sprintf("_%d_%d", t.Precision(), t.Scale())
	case types.Int64, types.String, types.Bool, types.Uint64, types.Float64, types.Bytes, types.UUID,
		types.Timestamp, types.Date, types.Interval, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return name
}

// tyColumns returns the columns of tyTable after its key: for each type of
// scalars, a column of the type, of Nullable of the type, of an Array of the
// type when an Array can hold it, and of a Map with keys of the type when a
// key can have it. Then columns of Arrays, Structs, and Maps that hold one
// another, of a type that nests as many levels as a type can, and of a
// Struct with as many fields as a Struct can have.
func tyColumns(scalars []types.Type) ([][2]string, error) {
	var out [][2]string
	for i, t := range scalars {
		name := typeName(t)
		nullable, err := types.NullableOf(t)
		if err != nil {
			return nil, err
		}
		out = append(out, [2]string{"c_" + name, t.String()}, [2]string{"n_" + name, nullable.String()})
		if types.CheckElement(t) == nil {
			a, err := types.ArrayOf(t)
			if err != nil {
				return nil, err
			}
			out = append(out, [2]string{"a_" + name, a.String()})
		}
		if types.CheckMapKey(t) == nil {
			// The values have the type after t, so that each type is the type
			// of the values of a Map too.
			m, err := types.MapOf(t, scalars[(i+1)%len(scalars)])
			if err != nil {
				return nil, err
			}
			out = append(out, [2]string{"m_" + name, m.String()})
		}
	}
	return append(out,
		[2]string{"ast", "Array(Struct(n INT64, tag Nullable(STRING)))"},
		[2]string{"am", "Array(Map(STRING, INT64))"},
		[2]string{"st", `Struct(id INT64, "order" DATE, name Nullable(STRING), tags Array(STRING), attrs Map(STRING, JSON), doc JSON, sub Nullable(Struct(x FLOAT64, at Nullable(TIMESTAMP))))`},
		[2]string{"nst", "Nullable(Struct(flag BOOL, ref Nullable(UUID)))"},
		[2]string{"nsc", "Nullable(Struct(tags Array(STRING), attrs Map(STRING, INT64)))"},
		[2]string{"ms", "Map(STRING, Struct(a INT64, b Nullable(BOOL)))"},
		[2]string{"ma", "Map(DECIMAL(12, 3), Array(INT64))"},
		[2]string{"mm", "Map(INTERVAL, Map(STRING, BOOL))"},
		[2]string{"deep", deepType()},
		[2]string{"wide", wideType()},
	), nil
}

// deepType returns a type that nests as many levels as a type can:
// types.MaxDepth levels of Array and Struct.
func deepType() string {
	n := types.MaxDepth / 2
	return strings.Repeat("Array(Struct(a ", n) + "INT64" + strings.Repeat("))", n)
}

// wideType returns a Struct with as many fields as a Struct can have:
// types.MaxFields fields that allow NULL.
func wideType() string {
	fields := make([]string, types.MaxFields)
	for i := range fields {
		fields[i] = fmt.Sprintf("f%d Nullable(INT64)", i+1)
	}
	return "Struct(" + strings.Join(fields, ", ") + ")"
}

// typeLoad is the part of the load of a run on a server that writes and
// reads the tables of the types.
type TypeLoad struct {
	tables []typeTable
	// hot holds the hot keys of each table, by its name, which the setup
	// inserts. A key has a value for each column of the key.
	hot map[string][][]history.Value
}

// theTypeTables holds what typeTables returns, which is the same in each
// call.
var theTypeTables = sync.OnceValues(typeTables)

// newTypeLoad returns the tables of the types, with the hot keys that r
// chooses. hot is the number of the hot keys of tyTable. It panics when
// typeTables fails, which is a defect in the harness that a test finds.
func newTypeLoad(r *rand.Rand, hot int) *TypeLoad {
	tables, err := theTypeTables()
	if err != nil {
		panic(fmt.Sprintf("harness: the tables of the types: %v", err))
	}
	l := &TypeLoad{tables: tables, hot: map[string][][]history.Value{}}
	g := valueGen{r: r}
	for _, t := range tables {
		if t.name == tyTable {
			for k := range hot {
				l.hot[t.name] = append(l.hot[t.name], []history.Value{history.Int64Value(int64(k))})
			}
			continue
		}
		want := 3 + r.IntN(4)
		for tries := 0; len(l.hot[t.name]) < want && tries < 4*want; tries++ {
			key := g.key(t)
			if !slices.ContainsFunc(l.hot[t.name], func(k []history.Value) bool { return sameKey(t, k, key) }) {
				l.hot[t.name] = append(l.hot[t.name], key)
			}
		}
	}
	return l
}

// sameKey reports whether the keys a and b of t name one row.
func sameKey(t typeTable, a, b []history.Value) bool {
	for i, pos := range t.key {
		x, err := sqlmodel.StoredParam(a[i], t.columns[pos].typ)
		if err != nil {
			return false
		}
		y, err := sqlmodel.StoredParam(b[i], t.columns[pos].typ)
		if err != nil {
			return false
		}
		if c, err := sqlmodel.CompareValues(x, y); err != nil || c != 0 {
			return false
		}
	}
	return true
}

// table returns the table of the name.
func (l *TypeLoad) table(name string) typeTable {
	i := slices.IndexFunc(l.tables, func(t typeTable) bool { return t.name == name })
	return l.tables[i]
}

// createSteps returns the statements that create the tables of the load.
func (l *TypeLoad) CreateSteps() []history.Step {
	steps := make([]history.Step, 0, len(l.tables))
	for _, t := range l.tables {
		steps = append(steps, history.Step{SQL: t.create})
	}
	return steps
}

// insertSteps returns the statements that insert each table's hot rows.
func (l *TypeLoad) InsertSteps(r *rand.Rand) []history.Step {
	g := valueGen{r: r}
	steps := make([]history.Step, 0, len(l.tables))
	for _, t := range l.tables {
		steps = append(steps, insertStep(t, g.rows(t, l.hot[t.name])))
	}
	return steps
}

// insertStep returns the statement that inserts the rows into t, each with a
// value for each column of t.
func insertStep(t typeTable, rows [][]history.Value) history.Step {
	names := make([]string, len(t.columns))
	for i, c := range t.columns {
		names[i] = c.name
	}
	tuples := make([]string, len(rows))
	var params []history.Value
	for i, row := range rows {
		tuples[i] = "(" + ParamMarks(len(params), len(t.columns)) + ")"
		params = append(params, row...)
	}
	return history.Step{SQL: "INSERT INTO " + t.name + " (" + strings.Join(names, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params}
}

// keyCondition returns the condition that names the row of t with the key
// key, with its parameters, which are at the index from on of the Params of
// its statement.
func keyCondition(t typeTable, key []history.Value, from int) (string, []history.Value) {
	terms := make([]string, len(t.key))
	for i, pos := range t.key {
		terms[i] = t.columns[pos].name + " = " + Mark(from+i)
	}
	return strings.Join(terms, " AND "), key
}

// orderBy returns ORDER BY with the columns of the key of t.
func orderBy(t typeTable) string {
	names := make([]string, len(t.key))
	for i, pos := range t.key {
		names[i] = t.columns[pos].name
	}
	return " ORDER BY " + strings.Join(names, ", ")
}

// typeOp returns the next request of a worker on the tables of the types,
// which reads its random numbers from rng: a batch that writes rows, a read
// in a batch or in a Query, a batch that reads and then writes, or a batch
// that truncates a table. A batch can go as a Transaction with the same
// statements.
func (p *Planner) TypeOp(rng *rand.Rand) TxOp {
	l := p.Types
	batch := func(steps []history.Step) TxOp { return TxOp{Method: history.MethodExecuteTx, Steps: steps} }
	var op TxOp
	switch k := rng.IntN(100); {
	case k < 45:
		op = batch(p.Marked(p.typeWrites(rng)))
	case k < 55:
		op = batch(p.typeReads(rng))
	case k < 65:
		op = batch(p.Marked(p.typeReads(rng)))
	case k < 85:
		op = TxOp{Method: history.MethodQuery, Steps: []history.Step{p.typeRead(rng)}}
	case k < 95:
		op = batch(p.Marked(append(p.typeReads(rng), p.typeWrites(rng)...)))
	default:
		t := l.tables[rng.IntN(len(l.tables))]
		steps := []history.Step{{SQL: "TRUNCATE TABLE " + t.name}}
		if rng.IntN(2) == 0 {
			steps = append(steps, p.typeInsert(rng, t))
		}
		op = batch(p.Marked(steps))
	}
	if op.Method == history.MethodExecuteTx && rng.IntN(100) < SameStatementsPercent {
		op.Method, op.Rollback = history.MethodTransaction, rng.IntN(rollbackOneIn) == 0
	}
	return op
}

// typeWrites returns one or two statements that write rows of the tables of
// the types: inserts, changes of rows at hot keys, and deletes of them.
func (p *Planner) typeWrites(rng *rand.Rand) []history.Step {
	var steps []history.Step
	for range 1 + rng.IntN(2) {
		steps = append(steps, p.typeWrite(rng))
	}
	return steps
}

// typeWrite returns a statement that writes rows of a table of the types.
func (p *Planner) typeWrite(rng *rand.Rand) history.Step {
	l := p.Types
	g := valueGen{r: rng}
	t := l.tables[rng.IntN(len(l.tables))]
	if rng.IntN(3) == 0 {
		t = l.table(tyTable)
	}
	hot := l.hot[t.name]
	key := hot[rng.IntN(len(hot))]
	switch k := rng.IntN(100); {
	case k < 50:
		return p.typeInsert(rng, t)
	case k < 90:
		if t.name == tyTable {
			var sets []string
			var values []history.Value
			for _, i := range rng.Perm(len(t.columns) - 1)[:1+rng.IntN(4)] {
				c := t.columns[i+1]
				sets = append(sets, c.name+" = "+Mark(len(values)))
				values = append(values, g.value(c.typ, 0))
			}
			cond, params := keyCondition(t, g.sameKey(t, key), len(values))
			return history.Step{SQL: "UPDATE " + t.name + " SET " + strings.Join(sets, ", ") + " WHERE " + cond, Params: append(values, params...)}
		}
		cond, params := keyCondition(t, g.sameKey(t, key), 1)
		return history.Step{SQL: "UPDATE " + t.name + " SET v = v + $p1 WHERE " + cond, Params: append([]history.Value{history.Int64Value(int64(rng.IntN(21) - 10))}, params...)}
	}
	cond, params := keyCondition(t, g.sameKey(t, key), 0)
	return history.Step{SQL: "DELETE FROM " + t.name + " WHERE " + cond, Params: params}
}

// typeInsert returns a statement that inserts one or two rows into the
// table t of the types: at hot keys, which can have a row, and at other
// keys. The keys of tyTable that are not hot are the keys of the batch
// alone, as in the tables of the data.
func (p *Planner) typeInsert(rng *rand.Rand, t typeTable) history.Step {
	g := valueGen{r: rng}
	hot := p.Types.hot[t.name]
	var keys [][]history.Value
	for range 1 + rng.IntN(2) {
		switch {
		case rng.IntN(4) == 0:
			keys = append(keys, g.sameKey(t, hot[rng.IntN(len(hot))]))
		case t.name == tyTable:
			keys = append(keys, []history.Value{history.Int64Value(p.typeKey())})
		default:
			keys = append(keys, g.key(t))
		}
	}
	return insertStep(t, g.rows(t, keys))
}

// typeKey returns a key of tyTable for a row that only the next batch
// inserts. A batch inserts at most rowsPerBatch rows into tyTable at such
// keys.
func (p *Planner) typeKey() int64 {
	if p.TypeKeyMarker != p.Markers {
		p.TypeKeyMarker, p.TypeKeyRow = p.Markers, 0
	}
	k := UniqueKeys + (p.Markers+1)*RowsPerBatch + p.TypeKeyRow
	p.TypeKeyRow++
	return k
}

// typeReads returns one or two statements that read a table of the types:
// the whole table, a range of the first column of its key, or one key, with
// ORDER BY of the key or without it.
func (p *Planner) typeReads(rng *rand.Rand) []history.Step {
	steps := []history.Step{p.typeRead(rng)}
	if rng.IntN(3) == 0 {
		steps = append(steps, p.typeRead(rng))
	}
	return steps
}

// typeRead returns a statement that reads a table of the types.
func (p *Planner) typeRead(rng *rand.Rand) history.Step {
	l := p.Types
	g := valueGen{r: rng}
	t := l.tables[rng.IntN(len(l.tables))]
	order := ""
	if rng.IntN(4) > 0 {
		order = orderBy(t)
	}
	first := t.columns[t.key[0]]
	switch k := rng.IntN(100); {
	case k < 25:
		return history.Step{SQL: "SELECT * FROM " + t.name + order}
	case k < 40:
		hot := l.hot[t.name]
		cond, params := keyCondition(t, g.sameKey(t, hot[rng.IntN(len(hot))]), 0)
		return history.Step{SQL: "SELECT * FROM " + t.name + " WHERE " + cond + order, Params: params}
	}
	lo, hi := g.bound(first.typ), g.bound(first.typ)
	if t.name == tyTable {
		lo = history.Int64Value(int64(rng.IntN(len(l.hot[t.name]))))
		hi = history.Int64Value(*lo.Int64 + 1 + int64(rng.IntN(len(l.hot[t.name]))))
		if rng.IntN(3) == 0 {
			lo = history.Int64Value(UniqueKeys + int64(rng.IntN(int(p.Markers+1)*RowsPerBatch)))
			hi = history.Int64Value(*lo.Int64 + 4*RowsPerBatch)
		}
	}
	ops := [][2]string{{">=", "<"}, {">", "<="}, {">=", "<="}}[rng.IntN(3)]
	return history.Step{SQL: "SELECT * FROM " + t.name + " WHERE " + first.name + " " + ops[0] + " $p1 AND " + first.name + " " + ops[1] + " $p2" + order, Params: []history.Value{lo, hi}}
}

// finalReads returns the requests that read every table of the types after
// the load, in the order of their keys.
func (l *TypeLoad) FinalReads() []TxOp {
	var ops []TxOp
	for _, t := range l.tables {
		ops = append(ops, TxOp{Method: history.MethodQuery, Steps: []history.Step{{SQL: "SELECT * FROM " + t.name + orderBy(t)}}})
	}
	return ops
}

// valueGen makes the values of the load of the types with the random
// numbers of r.
type valueGen struct{ r *rand.Rand }

// rows returns a row of t for each key: the values of the key, and new values
// of the other columns.
func (g valueGen) rows(t typeTable, keys [][]history.Value) [][]history.Value {
	out := make([][]history.Value, len(keys))
	for i, key := range keys {
		row := make([]history.Value, len(t.columns))
		for j, c := range t.columns {
			switch {
			case slices.Contains(t.key, j):
				row[j] = key[slices.Index(t.key, j)]
			case c.name == "v" && t.name != tyTable:
				row[j] = history.Int64Value(StartAmount)
			default:
				row[j] = g.value(c.typ, 0)
			}
		}
		out[i] = row
	}
	return out
}

// key returns a new key of t, which can be the key of a row.
func (g valueGen) key(t typeTable) []history.Value {
	key := make([]history.Value, len(t.key))
	for i, pos := range t.key {
		key[i] = g.value(t.columns[pos].typ, 0)
	}
	return key
}

// sameKey returns the key key in another form of the same values, now and
// then.
func (g valueGen) sameKey(t typeTable, key []history.Value) []history.Value {
	out := make([]history.Value, len(key))
	for i, v := range key {
		out[i] = g.sameValue(v, t.columns[t.key[i]].typ)
	}
	return out
}

// sameValue returns v, a value of a column of the type t, or another
// parameter that the column holds as the same value: -0 for 0, a DECIMAL
// with other zeros at its ends or a sign, a TIMESTAMP with a part of a
// microsecond.
func (g valueGen) sameValue(v history.Value, t types.Type) history.Value {
	if g.r.IntN(2) == 0 {
		return v
	}
	switch sqlmodel.KindOf(v) {
	case types.Float64:
		if *v.Float64 == 0 {
			return history.Float64Value(math.Copysign(0, -1))
		}
	case types.Decimal:
		d, err := decimal.Parse(*v.Decimal)
		if err != nil {
			return v
		}
		text := d.Format(d.Scale())
		switch g.r.IntN(3) {
		case 0:
			if d.Scale() < t.Scale() {
				text = d.Format(t.Scale())
			}
		case 1:
			if !strings.HasPrefix(text, "-") {
				text = "+" + text
			}
		default:
			if d.IntegerDigits()+t.Scale() < decimal.MaxDigits {
				text = d.Format(t.Scale())
				if !strings.Contains(text, ".") {
					text += "."
				}
				text += "0"
			}
		}
		return history.DecimalValue(text)
	case types.Timestamp:
		ts, err := history.ParseTimestamp(*v.Timestamp)
		if err != nil || ts.Nanosecond()%1000 != 0 {
			return v
		}
		return history.TimestampValue(ts.Unix(), int32(ts.Nanosecond()+g.r.IntN(1000)))
	case types.Int64, types.String, types.Bool, types.Uint64, types.Bytes, types.UUID,
		types.Date, types.Interval, types.JSON, types.Array, types.Struct, types.Map, types.Nominal:
	}
	return v
}

// bound returns a bound of a range of a column of the type t: a value of the
// column, or for DECIMAL now and then a value with more digits than the
// column holds.
func (g valueGen) bound(t types.Type) history.Value {
	if t.Kind() == types.Decimal && g.r.IntN(3) == 0 {
		return history.DecimalValue(g.decimalText(decimal.MaxDigits, min(t.Scale()+1+g.r.IntN(3), decimal.MaxDigits)))
	}
	return g.value(t, 0)
}

// The edges of the types, which the values of the load often take.
var (
	int64Edges   = []int64{math.MinInt64, math.MinInt64 + 1, -1, 0, 1, math.MaxInt64 - 1, math.MaxInt64}
	uint64Edges  = []uint64{0, 1, math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64 - 1, math.MaxUint64}
	float64Edges = []float64{
		0, math.Copysign(0, -1), 1, -1, 0.1, -0.1, 1.5, 1 << 53, -(1 << 53), 0x1p-1022, -0x1p-1022,
		math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.MaxFloat64, -math.MaxFloat64,
	}
	stringEdges = []string{
		"", "\x00", "\x00\x00", "a", "a\x00", "a\x00b", "a\x00\x00", "a\x01", "b", "'", "\x7f", "\u0080",
		"é", "日本語", "😀", "\U0010ffff", strings.Repeat("x", 200),
	}
	bytesEdges = [][]byte{{}, {0}, {0, 0}, {0, 0xff}, {1}, {0xff}, {0xff, 0}, {0xff, 0xff}}
	uuidEdges  = []string{
		"00000000-0000-0000-0000-000000000000", "00000000-0000-0000-0000-000000000001",
		"7fffffff-ffff-ffff-ffff-ffffffffffff", "80000000-0000-0000-0000-000000000000",
		"ffffffff-ffff-ffff-ffff-ffffffffffff",
	}
	jsonEdges = []string{
		"null", "true", "false", "0", "-0", "1.10", "1e400", "-1E-400", `"a"`, `"A\n\u001f"`,
		"{}", "[]", `{ "b": 1.10, "a": "A" }`, `{"a":{"b":[1,2,{"c":null}]}}`, `[1, "x", true, null, 1.5e3]`,
		`{"日本":"語","😀":[]}`, strings.Repeat("[", 100) + strings.Repeat("]", 100),
	}
)

// The range of TIMESTAMP in seconds of the Unix time, and the range of DATE
// in days from the Unix epoch.
const (
	minTimestampSecond = -62135596800
	maxTimestampSecond = 253402300799
	minDateDay         = -719162
	maxDateDay         = 2932896
)

// value returns a value of the type t. depth is the number of the Arrays,
// Structs, and Maps that hold the value: an Array and a Map deep in a value
// have at most one element, so that the values of a deep type stay small.
func (g valueGen) value(t types.Type, depth int) history.Value {
	r := g.r
	if t.Nullable() && r.IntN(4) == 0 {
		return history.NullValue()
	}
	edge := r.IntN(3) == 0
	switch t.Kind() {
	case types.Nominal:
		return g.value(t.ValueType(), depth)
	case types.Bool:
		return history.BoolValue(r.IntN(2) == 0)
	case types.Int64:
		if edge {
			return history.Int64Value(int64Edges[r.IntN(len(int64Edges))])
		}
		return history.Int64Value(int64(r.Uint64()))
	case types.Uint64:
		if edge {
			return history.Uint64Value(uint64Edges[r.IntN(len(uint64Edges))])
		}
		return history.Uint64Value(r.Uint64())
	case types.Float64:
		if edge {
			return history.Float64Value(float64Edges[r.IntN(len(float64Edges))])
		}
		f := math.Float64frombits(r.Uint64())
		if math.IsNaN(f) || math.IsInf(f, 0) {
			f = r.NormFloat64()
		}
		return history.Float64Value(f)
	case types.Decimal:
		return history.DecimalValue(g.decimalText(t.Precision(), t.Scale()))
	case types.String:
		if edge {
			return history.StringValue(stringEdges[r.IntN(len(stringEdges))])
		}
		runes := []rune("az09 '\x00\x7féß日本😀")
		var b strings.Builder
		for range r.IntN(12) {
			b.WriteRune(runes[r.IntN(len(runes))])
		}
		return history.StringValue(b.String())
	case types.Bytes:
		if edge {
			return history.BytesValue(bytesEdges[r.IntN(len(bytesEdges))])
		}
		b := make([]byte, r.IntN(16))
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		return history.BytesValue(b)
	case types.UUID:
		if edge {
			return history.UUIDValue(uuidEdges[r.IntN(len(uuidEdges))])
		}
		var b [16]byte
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		// A UUID of version 7 or 4, with the variant of RFC 9562.
		b[6] = b[6]&0x0f | []byte{0x40, 0x70}[r.IntN(2)]
		b[8] = b[8]&0x3f | 0x80
		return history.UUIDValue(fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]))
	case types.Timestamp:
		if edge {
			e := [][2]int64{{minTimestampSecond, 0}, {maxTimestampSecond, 999999000}, {maxTimestampSecond, 999999999}, {0, 0}, {-1, 999999000}, {-1, 999999500}, {0, 1000}, {0, 999}}
			s := e[r.IntN(len(e))]
			return history.TimestampValue(s[0], int32(s[1]))
		}
		return history.TimestampValue(minTimestampSecond+r.Int64N(maxTimestampSecond-minTimestampSecond+1), int32(r.IntN(1e9)))
	case types.Date:
		days := minDateDay + r.Int64N(maxDateDay-minDateDay+1)
		if edge {
			days = []int64{minDateDay, maxDateDay, 0, -1, 11016}[r.IntN(5)]
		}
		d, _ := timeval.DateFromDays(days)
		return sqlmodel.DateValue(d)
	case types.Interval:
		if edge {
			return intervalValue([]int64{0, 1, -1, 1e6, -1e6, 86400e6, timeval.MaxIntervalMicros, -timeval.MaxIntervalMicros}[r.IntN(8)])
		}
		return intervalValue(r.Int64N(2*timeval.MaxIntervalMicros+1) - timeval.MaxIntervalMicros)
	case types.JSON:
		if edge || r.IntN(2) == 0 {
			return history.JSONValue(jsonEdges[r.IntN(len(jsonEdges))])
		}
		text, err := json.Marshal(map[string]any{"n": r.IntN(1000), "s": stringEdges[r.IntN(len(stringEdges))], "a": []any{r.Float64(), r.IntN(2) == 0, nil}})
		if err != nil {
			panic(fmt.Sprintf("harness: a JSON document of the load: %v", err))
		}
		return history.JSONValue(string(text))
	case types.Array:
		elems := make([]history.Value, g.size(depth))
		for i := range elems {
			elems[i] = g.value(t.Elem(), depth+1)
		}
		return history.ArrayValue(elems...)
	case types.Struct:
		fields := t.Fields()
		out := make([]history.Value, len(fields))
		for i, f := range fields {
			if len(fields) > 16 && f.Type.Nullable() && r.IntN(8) > 0 {
				out[i] = history.NullValue()
				continue
			}
			out[i] = g.value(f.Type, depth+1)
		}
		return history.StructValue(out...)
	case types.Map:
		var entries []history.MapEntry
		for range g.size(depth) {
			key := g.value(t.Key(), depth+1)
			if slices.ContainsFunc(entries, func(e history.MapEntry) bool { return sameParam(e.Key, key, t.Key()) }) {
				continue
			}
			entries = append(entries, history.MapEntry{Key: key, Value: g.value(t.Value(), depth+1)})
		}
		r.Shuffle(len(entries), func(i, j int) { entries[i], entries[j] = entries[j], entries[i] })
		return history.MapValue(entries...)
	}
	panic(fmt.Sprintf("harness: the load makes no value of the type %s", t))
}

// intervalValue returns the INTERVAL of micros microseconds, which the load
// takes in the range of INTERVAL. It panics on another number, which is a
// defect in the load.
func intervalValue(micros int64) history.Value {
	iv, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		panic(fmt.Sprintf("harness: the load makes an INTERVAL of %d microseconds, outside the range of INTERVAL", micros))
	}
	return sqlmodel.IntervalValue(iv)
}

// size returns the number of the elements of an Array or a Map that depth
// others hold: 0 now and then, and at most 1 deep in a value.
func (g valueGen) size(depth int) int {
	if depth >= 2 {
		return g.r.IntN(2)
	}
	return []int{0, 1, 2, 3, 4}[g.r.IntN(5)]
}

// sameParam reports whether the parameters a and b are the same value in a
// place of the type t, such as two keys of a Map.
func sameParam(a, b history.Value, t types.Type) bool {
	x, err := sqlmodel.StoredParam(a, t)
	if err != nil {
		return false
	}
	y, err := sqlmodel.StoredParam(b, t)
	if err != nil {
		return false
	}
	c, err := sqlmodel.CompareValues(x, y)
	return err == nil && c == 0
}

// decimalText returns the text of a DECIMAL with at most p digits, of
// which at most s after the point: often the largest, the smallest, or the
// smallest step, and in the forms that a text can have.
func (g valueGen) decimalText(p, s int) string {
	r := g.r
	intDigits, fracDigits := r.IntN(p-s+1), r.IntN(s+1)
	digit := func() byte { return byte('0' + r.IntN(10)) }
	switch r.IntN(6) {
	case 0:
		intDigits, fracDigits = p-s, s
		digit = func() byte { return '9' }
	case 1:
		if s > 0 {
			return "0." + strings.Repeat("0", s-1) + "1"
		}
		return "1"
	}
	var b strings.Builder
	switch r.IntN(4) {
	case 0:
		b.WriteByte('-')
	case 1:
		b.WriteByte('+')
	}
	for range intDigits {
		b.WriteByte(digit())
	}
	if intDigits == 0 && (fracDigits == 0 || r.IntN(2) == 0) {
		b.WriteByte('0')
	}
	if fracDigits > 0 || r.IntN(4) == 0 {
		b.WriteByte('.')
		for range fracDigits {
			b.WriteByte(digit())
		}
	}
	return b.String()
}

// The load of the tenant types writes and reads the tables of ktCreates,
// whose TENANT KEY columns have the tenant types of tenantTypes. Its
// tenants (ktTenants) give the same tenant ID in several types, such as 42
// of h_org, of h_acct, of h_member, and of h_tenant, which are different
// tenants: a request with one of them reads and writes only its rows, and
// PURGE TENANT of one of them deletes only its keys. Its tables have the
// three scopes: TENANT KEY, SHARED (ktSh and ktShx), and neither (ktGlob,
// GLOBAL). Its links are LINK ... ENFORCED whose columns are only the TENANT
// KEY column (ktDoc to ktWs), whose columns begin the primary key (ktAcctC),
// and whose columns each have an INDEX (ktAcctI), and links without ENFORCED
// to a SHARED table (ktDoc to ktSh) and to a table of the tenant (ktMemT to
// ktMemP), whose rows can name rows that do not exist.
//
// The workers send requests in the three modes of a request: with a tenant
// (a batch, a Transaction, or a Query on the tables of its type, with paths
// over the links and reads of the SHARED tables), without a tenant (on the
// SHARED and GLOBAL tables), and CROSS TENANT Queries on the tables of every
// type, with correlated subqueries that equate the TENANT KEY column. Some
// requests break a rule of the modes and fail with INVALID_REQUEST, which
// the checks compute (staticRefusal). They also send PURGE TENANT, and
// Transactions with a tenant whose client sends a batch without a tenant
// that writes a SHARED or a GLOBAL table before or between their reads of
// ktShx (Request.Forced).

// The tables of the load of the tenant types.
const (
	KTSh    = "kt_sh"
	KTGlob  = "kt_glob"
	KTWs    = "kt_ws"
	KTDoc   = "kt_doc"
	KTAcctP = "kt_acct_p"
	KTAcctC = "kt_acct_c"
	KTAcctI = "kt_acct_i"
	KTMemP  = "kt_mem_p"
	KTMemT  = "kt_mem_t"
	KTDev   = "kt_dev"
	KTHten  = "kt_hten"
)

// ktCreates are the statements that create the tables of the load of the
// tenant types, in the order of the setup: a table comes before the tables
// whose links name it.
var ktCreates = []string{
	"CREATE TABLE " + KTSh + " (k INT64, v INT64, label STRING, w STRING, PRIMARY KEY (k)) SHARED",
	"CREATE TABLE " + KtShx + " (k INT64, v INT64, w STRING, PRIMARY KEY (k)) SHARED",
	"CREATE TABLE " + KTGlob + " (k INT64, v INT64, w STRING, PRIMARY KEY (k))",
	"CREATE TABLE " + KTWs + " (o h_org, name STRING, w STRING, PRIMARY KEY (o)) TENANT KEY (o)",
	"CREATE TABLE " + KTDoc + " (o h_org, k INT64, cfg Nullable(INT64), w STRING, PRIMARY KEY (k), LINK ws (o) TO " + KTWs + " ENFORCED, LINK cf (cfg) TO " + KTSh + ") TENANT KEY (o)",
	"CREATE TABLE " + KTAcctP + " (a h_acct, x INT64, y INT64, label STRING, w STRING, PRIMARY KEY (x, y)) TENANT KEY (a)",
	"CREATE TABLE " + KTAcctC + " (a h_acct, x INT64, y INT64, seq INT64, w STRING, PRIMARY KEY (x, y, seq), LINK lp (x, y) TO " + KTAcctP + " ENFORCED) TENANT KEY (a)",
	"CREATE TABLE " + KTAcctI + " (a h_acct, id INT64, x Nullable(INT64), y Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (x), INDEX (y), LINK li (x, y) TO " + KTAcctP + " ENFORCED) TENANT KEY (a)",
	"CREATE TABLE " + KTMemP + " (m h_member, k INT64, label STRING, w STRING, PRIMARY KEY (k)) TENANT KEY (m)",
	"CREATE TABLE " + KTMemT + " (m h_member, k INT64, p Nullable(INT64), n INT64, w STRING, PRIMARY KEY (k), LINK pl (p) TO " + KTMemP + ") TENANT KEY (m)",
	"CREATE TABLE " + KTDev + " (d h_dev, k INT64, n INT64, w STRING, PRIMARY KEY (k)) TENANT KEY (d)",
	"CREATE TABLE " + KTHten + " (g h_tenant, k INT64, n INT64, w STRING, PRIMARY KEY (k)) TENANT KEY (g)",
}

// ktTenants are the tenants of the load of the tenant types, as tenant refs
// (sqlmodel.TenantRef). ktForcedTenant is the tenant of the Transactions of
// Request.Forced, which no other request of the load names, so that only
// those Transactions and their batches write its rows.
var ktTenants = []string{
	"h_org/42", "h_org/org-7",
	"h_acct/42", "h_acct/-9",
	"h_member/42", "h_member/18446744073709551615",
	"h_dev/00000000-0000-0000-0000-000000000042",
	"42",
}

const KTForcedTenant = "h_dev/ffffffff-ffff-ffff-ffff-ffffffffffff"

// The keys of the rows of the SHARED and GLOBAL tables of the load of the
// tenant types: the setup inserts ktShRows rows into ktSh and ktGlob, and
// two into ktShx. ktForcedKey is the row of ktGlob that only the batches of
// the Transactions of Request.Forced write.
const (
	ktShRows    = 4
	KTForcedKey = 100
)

// Before each request of a worker, the worker sends requests of the load of
// the tenant types in about one in tenantTypeOpOneIn.
const tenantTypeOpOneIn = 2

// The streams of the load of the tenant types of a run on a server.

// tenantTypeCreateSteps returns the statements that create the tenant types
// of tenantTypes, in their order, which gives their object IDs.
func TenantTypeCreateSteps() []history.Step {
	bases := map[types.Kind]string{types.String: "STRING", types.Int64: "INT64", types.Uint64: "UINT64", types.UUID: "UUID"}
	steps := make([]history.Step, 0, len(sqlmodel.TenantTypes))
	for _, tt := range sqlmodel.TenantTypes {
		steps = append(steps, history.Step{SQL: "CREATE TENANT TYPE IF NOT EXISTS " + tt.Name + " AS " + bases[tt.Base]})
	}
	return steps
}

// ktCreateSteps returns the statements that create the tables of the load
// of the tenant types, and the marker table of each tenant type but
// h_tenant.
func KTCreateSteps() []history.Step {
	var steps []history.Step
	for _, tt := range sqlmodel.TenantTypes[1:] {
		steps = append(steps, history.Step{SQL: "CREATE TABLE " + TenantMarkerTableOf(tt.Name+sqlmodel.TenantRefSep) + " (g " + tt.Name + ", id INT64, PRIMARY KEY (id)) TENANT KEY (g)"})
	}
	for _, sql := range ktCreates {
		steps = append(steps, history.Step{SQL: sql})
	}
	return steps
}

// ktSharedSetup returns the statements of the setup batch without a tenant
// that insert the rows of the SHARED and GLOBAL tables.
func (p *Planner) ktSharedSetup() []history.Step {
	var shRows, globRows []string
	var params []history.Value
	for k := range int64(ktShRows) {
		shRows = append(shRows, "("+ParamMarks(len(params), 4)+")")
		params = append(params, history.Int64Value(k), history.Int64Value(10*k), history.StringValue(fmt.Sprintf("L%d", k)), p.Writer())
	}
	sh := history.Step{SQL: "INSERT INTO " + KTSh + " (k, v, label, w) VALUES " + strings.Join(shRows, ", "), Params: params}
	params = nil
	for _, k := range []int64{0, 1, 2, 3, KTForcedKey} {
		globRows = append(globRows, "("+ParamMarks(len(params), 3)+")")
		params = append(params, history.Int64Value(k), history.Int64Value(k), p.Writer())
	}
	glob := history.Step{SQL: "INSERT INTO " + KTGlob + " (k, v, w) VALUES " + strings.Join(globRows, ", "), Params: params}
	shx := history.Step{SQL: "INSERT INTO " + KtShx + " (k, v, w) VALUES (0, 0, $p1), (1, 0, $p2)", Params: []history.Value{p.Writer(), p.Writer()}}
	return []history.Step{sh, glob, shx}
}

// ktTenantSetup returns the setup batches of the tenants of the load of the
// tenant types, one for each tenant of ktTenants and ktForcedTenant. The
// rows of ktDoc and ktMemT include rows whose links without ENFORCED name
// rows that do not exist.
func (p *Planner) ktTenantSetup() []TxOp {
	var ops []TxOp
	for _, tn := range slices.Concat(ktTenants, []string{KTForcedTenant}) {
		w := p.Writer()
		var steps []history.Step
		switch RefTypeName(tn) {
		case "h_org":
			steps = []history.Step{
				{SQL: "INSERT INTO " + KTWs + " (name, w) VALUES ('ws', $p1)", Params: []history.Value{w}},
				{SQL: "INSERT INTO " + KTDoc + " (k, cfg, w) VALUES (1, 0, $p1), (2, $p2, $p1), (3, NULL, $p1)", Params: []history.Value{w, history.Int64Value(ktShRows + 5)}},
			}
		case "h_acct":
			steps = []history.Step{
				{SQL: "INSERT INTO " + KTAcctP + " (x, y, label, w) VALUES (0, 0, 'p00', $p1), (0, 1, 'p01', $p1), (1, 0, 'p10', $p1)", Params: []history.Value{w}},
				{SQL: "INSERT INTO " + KTAcctC + " (x, y, seq, w) VALUES (0, 0, 1, $p1), (0, 1, 2, $p1)", Params: []history.Value{w}},
				{SQL: "INSERT INTO " + KTAcctI + " (id, x, y, w) VALUES (1, 0, 0, $p1), (2, NULL, 1, $p1), (3, 1, 0, $p1)", Params: []history.Value{w}},
			}
		case "h_member":
			steps = []history.Step{
				{SQL: "INSERT INTO " + KTMemP + " (k, label, w) VALUES (1, 'a', $p1), (2, 'b', $p1)", Params: []history.Value{w}},
				{SQL: "INSERT INTO " + KTMemT + " (k, p, n, w) VALUES (1, 1, 10, $p1), (2, 3, 20, $p1), (3, NULL, 30, $p1), (4, 2, 40, $p1)", Params: []history.Value{w}},
			}
		case "h_dev":
			steps = []history.Step{{SQL: "INSERT INTO " + KTDev + " (k, n, w) VALUES (1, 1, $p1), (2, 2, $p1)", Params: []history.Value{w}}}
		default:
			steps = []history.Step{{SQL: "INSERT INTO " + KTHten + " (k, n, w) VALUES (1, 1, $p1), (2, 2, $p1)", Params: []history.Value{w}}}
		}
		ops = append(ops, TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, steps), MinLatestCatalog: true})
	}
	return ops
}

// tenantTypeOp returns the requests of one step of a worker on the tables of
// the load of the tenant types. The client gives up on some of the requests
// that the server refuses, at a time in the middle of the request, so that
// their outcomes are unknown.
func (p *Planner) TenantTypeOp(rng *rand.Rand) []TxOp {
	ops := p.TenantTypeRequests(rng)
	for i := range ops {
		if ops[i].Refusal && rng.IntN(3) == 0 {
			ops[i].Limit = time.Duration(1 + rng.Int64N(int64(2*time.Millisecond)))
		}
	}
	return ops
}

// tenantTypeRequests returns the requests of tenantTypeOp.
func (p *Planner) TenantTypeRequests(rng *rand.Rand) []TxOp {
	tn := ktTenants[rng.IntN(len(ktTenants))]
	method := history.MethodExecuteTx
	if rng.IntN(3) == 0 {
		method = history.MethodTransaction
	}
	switch k := rng.IntN(100); {
	case k < 30:
		return []TxOp{{Method: method, Tenant: tn, Steps: p.MarkedIn(tn, p.ktWrites(rng, tn))}}
	case k < 45:
		read := p.ktRead(rng, tn)
		if rng.IntN(2) == 0 {
			return []TxOp{{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{read}}}
		}
		return []TxOp{{Method: method, Tenant: tn, Steps: p.MarkedIn(tn, []history.Step{read})}}
	case k < 52:
		return []TxOp{p.ktTenantRefused(rng, tn)}
	case k < 62:
		return []TxOp{{Method: method, Steps: p.Marked(p.ktGlobalWrites(rng))}}
	case k < 68:
		return []TxOp{p.ktGlobalRead(rng)}
	case k < 82:
		return []TxOp{p.ktCrossRead(rng)}
	case k < 87:
		return []TxOp{{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, []history.Step{{SQL: "PURGE TENANT"}})}}
	}
	return p.ktForced(rng)
}

// ktWrites returns one to three statements that write the tables of the
// tenant type of tn in a request with the tenant tn. They fail now and then
// by the rules of LINK ... ENFORCED: a row whose link names no row fails
// with REFERENCE_VIOLATION, and the delete of a row that a link names fails
// with DEPENDENTS_EXIST. The links without ENFORCED never fail a write.
func (p *Planner) ktWrites(rng *rand.Rand, tn string) []history.Step {
	var steps []history.Step
	for range 1 + rng.IntN(3) {
		steps = append(steps, p.ktWrite(rng, tn))
	}
	return steps
}

// ktWrite returns one statement of ktWrites.
func (p *Planner) ktWrite(rng *rand.Rand, tn string) history.Step {
	w := p.Writer()
	small := func(n int) history.Value { return history.Int64Value(int64(rng.IntN(n))) }
	switch RefTypeName(tn) {
	case "h_org":
		switch rng.IntN(5) {
		case 0:
			return history.Step{SQL: "INSERT INTO " + KTWs + " (name, w) VALUES ('ws', $p1)", Params: []history.Value{w}}
		case 1:
			return history.Step{SQL: "DELETE FROM " + KTWs}
		case 2:
			return history.Step{SQL: "DELETE FROM " + KTDoc + " WHERE k = $p1", Params: []history.Value{history.Int64Value(int64(1 + rng.IntN(3)))}}
		}
		cfg := history.NullValue()
		if rng.IntN(4) != 0 {
			cfg = history.Int64Value(int64(rng.IntN(ktShRows + 2)))
		}
		return history.Step{SQL: "INSERT INTO " + KTDoc + " (k, cfg, w) VALUES ($p1, $p2, $p3)", Params: []history.Value{p.NewKey(rng.IntN(RowsPerBatch)), cfg, w}}
	case "h_acct":
		x, y := small(2), small(3)
		switch rng.IntN(7) {
		case 0:
			return history.Step{SQL: "INSERT INTO " + KTAcctP + " (x, y, label, w) VALUES ($p1, $p2, 'p', $p3)", Params: []history.Value{x, y, w}}
		case 1:
			return history.Step{SQL: "DELETE FROM " + KTAcctP + " WHERE x = $p1 AND y = $p2", Params: []history.Value{x, y}}
		case 2:
			return history.Step{SQL: "UPDATE " + KTAcctP + " SET label = $p1, w = $p2 WHERE x = $p3 AND y = $p4", Params: []history.Value{history.StringValue(fmt.Sprintf("q%d", rng.IntN(9))), w, x, y}}
		case 3:
			return history.Step{SQL: "DELETE FROM " + KTAcctC + " WHERE x = $p1 AND y = $p2", Params: []history.Value{x, y}}
		case 4:
			return history.Step{SQL: "DELETE FROM " + KTAcctI + " WHERE x = $p1", Params: []history.Value{x}}
		case 5:
			ix, iy := history.NullValue(), history.NullValue()
			if rng.IntN(4) != 0 {
				ix = x
			}
			if rng.IntN(4) != 0 {
				iy = y
			}
			return history.Step{SQL: "INSERT INTO " + KTAcctI + " (id, x, y, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{p.NewKey(rng.IntN(RowsPerBatch)), ix, iy, w}}
		}
		return history.Step{SQL: "INSERT INTO " + KTAcctC + " (x, y, seq, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{x, y, p.NewKey(rng.IntN(RowsPerBatch)), w}}
	case "h_member":
		switch rng.IntN(5) {
		case 0:
			return history.Step{SQL: "INSERT INTO " + KTMemP + " (k, label, w) VALUES ($p1, $p2, $p3)", Params: []history.Value{history.Int64Value(int64(1 + rng.IntN(4))), history.StringValue([]string{"a", "b", "c"}[rng.IntN(3)]), w}}
		case 1:
			return history.Step{SQL: "DELETE FROM " + KTMemP + " WHERE k = $p1", Params: []history.Value{history.Int64Value(int64(1 + rng.IntN(4)))}}
		case 2:
			return history.Step{SQL: "UPDATE " + KTMemT + " SET n = n + 1, w = $p1 WHERE k = $p2", Params: []history.Value{w, history.Int64Value(int64(1 + rng.IntN(4)))}}
		}
		pv := history.NullValue()
		if rng.IntN(4) != 0 {
			pv = history.Int64Value(int64(rng.IntN(6)))
		}
		return history.Step{SQL: "INSERT INTO " + KTMemT + " (k, p, n, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{p.NewKey(rng.IntN(RowsPerBatch)), pv, small(100), w}}
	}
	table := KTDev
	if RefTypeName(tn) == sqlmodel.TenantTypeName {
		table = KTHten
	}
	switch rng.IntN(3) {
	case 0:
		return history.Step{SQL: "UPDATE " + table + " SET n = n + 1, w = $p1 WHERE k = $p2", Params: []history.Value{w, history.Int64Value(int64(1 + rng.IntN(2)))}}
	case 1:
		return history.Step{SQL: "DELETE FROM " + table + " WHERE k = $p1", Params: []history.Value{history.Int64Value(int64(1 + rng.IntN(2)))}}
	}
	return history.Step{SQL: "INSERT INTO " + table + " (k, n, w) VALUES ($p1, $p2, $p3)", Params: []history.Value{p.NewKey(rng.IntN(RowsPerBatch)), small(100), w}}
}

// ktRead returns a read of the tables of the tenant type of tn in a request
// with the tenant tn. Each read gives the TENANT KEY column, and the column
// w of the batch that wrote the row. The reads follow the links: to a
// SHARED table, and to rows that do not exist, with a condition on the
// path that holds for a row of the target, one that holds for NULL, and an
// order by the path.
func (p *Planner) ktRead(rng *rand.Rand, tn string) history.Step {
	switch RefTypeName(tn) {
	case "h_org":
		switch rng.IntN(3) {
		case 0:
			return history.Step{SQL: "SELECT o, name, w FROM " + KTWs}
		case 1:
			return history.Step{SQL: "SELECT o, k, cfg, w FROM " + KTDoc + " ORDER BY k"}
		}
		return history.Step{SQL: "SELECT d.o, d.k, d.cfg, d.cf.v, d.cf.label, d.w FROM " + KTDoc + " AS d ORDER BY d.k"}
	case "h_acct":
		switch rng.IntN(3) {
		case 0:
			return history.Step{SQL: "SELECT a, x, y, label, w FROM " + KTAcctP + " WHERE x = $p1 ORDER BY y", Params: []history.Value{history.Int64Value(int64(rng.IntN(2)))}}
		case 1:
			return history.Step{SQL: "SELECT a, x, y, seq, w FROM " + KTAcctC + " ORDER BY x, y, seq"}
		}
		return history.Step{SQL: "SELECT i.a, i.id, i.x, i.y, i.li.label, i.w FROM " + KTAcctI + " AS i ORDER BY i.id"}
	case "h_member":
		switch rng.IntN(4) {
		case 0:
			return history.Step{SQL: "SELECT t.m, t.k, t.p, t.pl.label, t.w FROM " + KTMemT + " AS t WHERE t.pl.label = $p1 ORDER BY t.k", Params: []history.Value{history.StringValue([]string{"a", "b", "c"}[rng.IntN(3)])}}
		case 1:
			return history.Step{SQL: "SELECT t.m, t.k, t.p, t.pl.label, t.w FROM " + KTMemT + " AS t WHERE t.pl.label IS NULL ORDER BY t.k"}
		case 2:
			return history.Step{SQL: "SELECT t.m, t.k, t.p, t.pl.label, t.w FROM " + KTMemT + " AS t ORDER BY t.pl.label DESC NULLS FIRST, t.k"}
		}
		return history.Step{SQL: "SELECT t.m, t.k, t.p, t.pl.label, t.w FROM " + KTMemT + " AS t ORDER BY t.pl.label, t.k"}
	case "h_dev":
		return history.Step{SQL: "SELECT d, k, n, w FROM " + KTDev + " ORDER BY k"}
	}
	return history.Step{SQL: "SELECT g, k, n, w FROM " + KTHten + " ORDER BY k"}
}

// ktTenantRefused returns a request with the tenant tn that breaks a rule of
// the modes, which the server refuses with INVALID_REQUEST: a write of a
// SHARED table, a read of a GLOBAL table, a read of a table of another
// tenant type, a CROSS TENANT read, or an UPDATE of a column of a primary
// key.
func (p *Planner) ktTenantRefused(rng *rand.Rand, tn string) TxOp {
	other := ktTenants[rng.IntN(len(ktTenants))]
	for RefTypeName(other) == RefTypeName(tn) {
		other = ktTenants[rng.IntN(len(ktTenants))]
	}
	var step history.Step
	isSelect := false
	switch rng.IntN(5) {
	case 0:
		step = history.Step{SQL: "UPDATE " + KTSh + " SET v = v + 1, w = $p1 WHERE k = 0", Params: []history.Value{p.Writer()}}
	case 1:
		step = history.Step{SQL: "SELECT k, v, w FROM " + KTGlob + " ORDER BY k"}
		isSelect = true
	case 2:
		step = p.ktRead(rng, other)
		isSelect = true
	case 3:
		read := p.ktRead(rng, tn)
		return TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{{SQL: "CROSS TENANT " + read.SQL, Params: read.Params}}, Refusal: true}
	default:
		step = history.Step{SQL: "UPDATE " + KTAcctP + " SET y = $p1 WHERE x = 0 AND y = 0", Params: []history.Value{history.Int64Value(5)}}
		tn = ktTenants[2]
	}
	if rng.IntN(2) == 0 && isSelect {
		return TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{step}, Refusal: true}
	}
	return TxOp{Method: history.MethodExecuteTx, Tenant: tn, Steps: p.MarkedIn(tn, []history.Step{step}), Refusal: true}
}

// ktGlobalWrites returns statements without a tenant that write the SHARED
// table ktSh and the GLOBAL table ktGlob: changes of their rows, and
// deletes and inserts of the rows that the links without ENFORCED of ktDoc
// name, which then name rows that do not exist.
func (p *Planner) ktGlobalWrites(rng *rand.Rand) []history.Step {
	var steps []history.Step
	for range 1 + rng.IntN(2) {
		k := history.Int64Value(int64(rng.IntN(ktShRows)))
		w := p.Writer()
		switch rng.IntN(6) {
		case 0:
			steps = append(steps, history.Step{SQL: "DELETE FROM " + KTSh + " WHERE k = $p1", Params: []history.Value{k}})
		case 1:
			steps = append(steps, history.Step{SQL: "INSERT INTO " + KTSh + " (k, v, label, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{k, history.Int64Value(int64(rng.IntN(50))), history.StringValue(fmt.Sprintf("N%d", rng.IntN(9))), w}})
		case 2:
			steps = append(steps, history.Step{SQL: "UPDATE " + KTGlob + " SET v = v + 1, w = $p1 WHERE k = $p2", Params: []history.Value{w, k}})
		case 3:
			steps = append(steps, history.Step{SQL: "INSERT INTO " + KTGlob + " (k, v, w) VALUES ($p1, $p2, $p3)", Params: []history.Value{p.NewKey(rng.IntN(RowsPerBatch)), k, w}})
		default:
			steps = append(steps, history.Step{SQL: "UPDATE " + KTSh + " SET v = v + 1, label = $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.StringValue(fmt.Sprintf("L%d", rng.IntN(9))), w, k}})
		}
	}
	return steps
}

// ktGlobalRead returns a request without a tenant that reads the SHARED or
// GLOBAL tables, or that reads a table with TENANT KEY without CROSS
// TENANT, which the server refuses with INVALID_REQUEST.
func (p *Planner) ktGlobalRead(rng *rand.Rand) TxOp {
	var step history.Step
	refusal := false
	switch rng.IntN(4) {
	case 0:
		step = history.Step{SQL: "SELECT k, v, label, w FROM " + KTSh + " ORDER BY k"}
	case 1:
		step = history.Step{SQL: "SELECT k, v, w FROM " + KTGlob + " ORDER BY k"}
	case 2:
		step = history.Step{SQL: "SELECT g.k, g.v, (SELECT s.label FROM " + KTSh + " AS s WHERE s.k = g.k) AS label FROM " + KTGlob + " AS g ORDER BY g.k"}
	default:
		step, refusal = history.Step{SQL: "SELECT o, k, cfg, w FROM " + KTDoc + " ORDER BY k"}, true
	}
	if rng.IntN(2) == 0 {
		return TxOp{Method: history.MethodQuery, Steps: []history.Step{step}, Refusal: refusal}
	}
	return TxOp{Method: history.MethodExecuteTx, Steps: p.Marked([]history.Step{step}), Refusal: refusal}
}

// ktCrossReads are the CROSS TENANT reads of the tables of the load of the
// tenant types: of the rows of each tenant of each type, over the links,
// and with correlated subqueries that equate the TENANT KEY column of the
// table that they read with that of the table around them.
var KTCrossReads = []string{
	"CROSS TENANT SELECT o, k, cfg, w FROM " + KTDoc + " ORDER BY o, k",
	"CROSS TENANT SELECT d.o, d.k, d.cfg, d.cf.label, d.w FROM " + KTDoc + " AS d WHERE d.cf.label IS NULL ORDER BY d.o, d.k",
	"CROSS TENANT SELECT p.a, p.x, p.y, p.w, (SELECT count(*) FROM " + KTAcctC + " AS c WHERE c.a = p.a AND c.x = p.x AND c.y = p.y) AS n FROM " + KTAcctP + " AS p ORDER BY p.a, p.x, p.y",
	"CROSS TENANT SELECT i.a, i.id, i.li.label, i.w FROM " + KTAcctI + " AS i ORDER BY i.a, i.id",
	"CROSS TENANT SELECT t.m, t.k, t.p, t.pl.label, t.w FROM " + KTMemT + " AS t ORDER BY t.pl.label, t.m, t.k",
	"CROSS TENANT SELECT q.m, q.k, q.label, q.w, ARRAY(SELECT t.k FROM " + KTMemT + " AS t WHERE t.m = q.m AND t.p = q.k ORDER BY t.k) AS ts FROM " + KTMemP + " AS q ORDER BY q.m, q.k",
	"CROSS TENANT SELECT d, k, n, w FROM " + KTDev + " ORDER BY d, k",
	"CROSS TENANT SELECT g, k, n, w FROM " + KTHten + " ORDER BY g, k",
	"CROSS TENANT SELECT o, name, w FROM " + KTWs + " ORDER BY o",
}

// ktCrossRefused are CROSS TENANT reads that the server refuses with
// INVALID_REQUEST: a read of a GLOBAL table, and a correlated subquery that
// does not equate the TENANT KEY column.
var KTCrossRefused = []string{
	"CROSS TENANT SELECT k, v, w FROM " + KTGlob + " ORDER BY k",
	"CROSS TENANT SELECT p.a, p.x, p.y, (SELECT count(*) FROM " + KTAcctC + " AS c WHERE c.x = p.x AND c.y = p.y) AS n FROM " + KTAcctP + " AS p ORDER BY p.a, p.x, p.y",
}

// ktCrossRead returns a CROSS TENANT Query of ktCrossReads, or now and then
// a refused one: of ktCrossRefused, or a CROSS TENANT read in a batch.
func (p *Planner) ktCrossRead(rng *rand.Rand) TxOp {
	switch rng.IntN(10) {
	case 0:
		return TxOp{Method: history.MethodQuery, Steps: []history.Step{{SQL: KTCrossRefused[rng.IntN(len(KTCrossRefused))]}}, Refusal: true}
	case 1:
		return TxOp{Method: history.MethodExecuteTx, Steps: p.Marked([]history.Step{{SQL: KTCrossReads[rng.IntN(len(KTCrossReads))]}}), Refusal: true}
	}
	return TxOp{Method: history.MethodQuery, Steps: []history.Step{{SQL: KTCrossReads[rng.IntN(len(KTCrossReads))]}}}
}

// ktForced returns a Transaction of a kind of Request.Forced with the
// tenant ktForcedTenant, and a Query with that tenant after it, which reads
// ktShx and the row that the Transaction writes. The batch of the
// Transaction, which its client sends after its first statement, writes
// ktShx, which the Transaction reads, or ktGlob, which it cannot read.
func (p *Planner) ktForced(rng *rand.Rand) []TxOp {
	tn := KTForcedTenant
	ownRead := history.Step{SQL: "SELECT d, k, n, w FROM " + KTDev + " WHERE k = 1"}
	sharedRead := history.Step{SQL: "SELECT k, v, w FROM " + KtShx + " WHERE k = 0"}
	tx := TxOp{Method: history.MethodTransaction, Tenant: tn}
	var between TxOp
	globalWrite := func() TxOp {
		return TxOp{Method: history.MethodExecuteTx, Steps: p.Marked([]history.Step{{
			SQL: "UPDATE " + KTGlob + " SET v = v + 1, w = $p1 WHERE k = $p2", Params: []history.Value{p.Writer(), history.Int64Value(KTForcedKey)},
		}})}
	}
	sharedWrite := func(k int64) TxOp {
		return TxOp{Method: history.MethodExecuteTx, Steps: p.Marked([]history.Step{{
			SQL: "UPDATE " + KtShx + " SET v = v + 1, w = $p1 WHERE k = $p2", Params: []history.Value{p.Writer(), history.Int64Value(k)},
		}})}
	}
	switch rng.IntN(4) {
	case 0:
		tx.Forced, tx.Steps, between = ForcedGlobalBeforeRead, []history.Step{ownRead}, globalWrite()
	case 1:
		tx.Forced, tx.Steps, between = ForcedGlobalBetweenRead, []history.Step{sharedRead}, globalWrite()
	case 2:
		tx.Forced, tx.Steps, between = ForcedSharedBeforeRead, []history.Step{ownRead}, sharedWrite(int64(rng.IntN(2)))
	default:
		tx.Forced, tx.Steps, between = ForcedSharedBetweenRead, []history.Step{sharedRead}, sharedWrite(0)
	}
	tx.Between = &between
	rest := p.MarkedIn(tn, []history.Step{
		sharedRead,
		{SQL: "UPDATE " + KTDev + " SET n = n + 1, w = $p1 WHERE k = 1", Params: []history.Value{p.Writer()}},
	})
	tx.Decide = func([]history.StepResult) ([]history.Step, bool) { return rest, false }
	after := TxOp{Method: history.MethodQuery, Tenant: tn, Steps: []history.Step{{SQL: "SELECT x.d, x.k, x.n, x.w, (SELECT s.v FROM " + KtShx + " AS s WHERE s.k = 0) AS v FROM " + KTDev + " AS x WHERE x.k = 1"}}}
	return []TxOp{tx, after}
}

// ktFinalReads returns the requests that read every table of the load of
// the tenant types after the load: CROSS TENANT Queries of the tables with
// TENANT KEY, and Queries without a tenant of the SHARED and GLOBAL tables.
func KTFinalReads() []TxOp {
	ops := []TxOp{
		{Method: history.MethodQuery, Steps: []history.Step{{SQL: "SELECT k, v, label, w FROM " + KTSh + " ORDER BY k"}}},
		{Method: history.MethodQuery, Steps: []history.Step{{SQL: "SELECT k, v, w FROM " + KtShx + " ORDER BY k"}}},
		{Method: history.MethodQuery, Steps: []history.Step{{SQL: "SELECT k, v, w FROM " + KTGlob + " ORDER BY k"}}},
	}
	for _, sql := range KTCrossReads {
		ops = append(ops, TxOp{Method: history.MethodQuery, Steps: []history.Step{{SQL: sql}}})
	}
	return ops
}
