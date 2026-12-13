package harness

import (
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// The load of the expressions writes and reads the table exTable, which has
// a column of each kind that the operators and the functions take, with
// NULL, Arrays, a Map, and a nested Struct. Its values come from parameters,
// and are often at the edges where the operators fail: the smallest and the
// largest integers, 0, the largest DECIMALs, and the ends of the ranges of
// the times. Between their other requests, the workers send requests with
// expressions that exprGen makes at random from the forms of exprForms:
//
//   - a read of exTable whose items are expressions, with a condition that is
//     an expression, alone or after a range of the key, in a Query or in a
//     batch;
//   - a batch that sets columns of a row at a hot key to expressions of the
//     columns of the row, which other batches change at the same time;
//   - a batch that inserts rows whose values are expressions of parameters
//     and literals;
//   - a batch that inserts rows into genTable with the values of uuidv7()
//     and NOW(), which the checker cannot compute: checkIDs checks their
//     order, and the serial run sends the values that the run recorded;
//   - a Query of uuidv7() and NOW() without FROM, which the last reads of a
//     life after a restart also send.
//
// The expressions often fail: an integer that overflows, a division by 0,
// a DECIMAL that its column does not hold, an element outside an Array. The
// checker computes the reasons of these errors.

// The tables of the load of the expressions.
const (
	exTable  = "ex"
	genTable = "gen"
)

// The statements that create the tables of the load of the expressions. The
// key of genTable is the value of uuidv7(), m is the marker of the batch, i
// the number of the row in the batch, from 0, in the order in which the
// batch evaluates its calls, and t the value of NOW().
const (
	createExTable = "CREATE TABLE " + exTable + " (k INT64, i Nullable(INT64), u Nullable(UINT64), f Nullable(FLOAT64), " +
		"d Nullable(DECIMAL(12, 4)), e Nullable(DECIMAL(38, 2)), s Nullable(STRING), y Nullable(BYTES), " +
		"ts Nullable(TIMESTAMP), dt Nullable(DATE), iv Nullable(INTERVAL), a Array(INT64), m Map(STRING, INT64), " +
		"st Nullable(Struct(x INT64, w Nullable(STRING), z Struct(v DECIMAL(12, 4), a Array(INT64)))), j Nullable(JSON), PRIMARY KEY (k))"
	createGenTable = "CREATE TABLE " + genTable + " (u UUID, m INT64, i INT64, t TIMESTAMP, PRIMARY KEY (u))"
)

// exColumns are the columns of exTable after its key, which an insert
// writes.
var exColumns = []string{"i", "u", "f", "d", "e", "s", "y", "ts", "dt", "iv", "a", "m", "st", "j"}

// exHot is the number of the hot keys of exTable, from 0, at which the setup
// inserts rows.
const exHot = 4

// Before each request of a worker, the worker sends a request with
// expressions in about one in exprOpOneIn.
const exprOpOneIn = 4

// idQuery is the Query of uuidv7() and NOW() without FROM.
const idQuery = "SELECT uuidv7() AS u, NOW() AS t"

// exprCreateSteps returns the statements that create the tables of the load
// of the expressions.
func exprCreateSteps() []Step {
	return []Step{{SQL: createExTable}, {SQL: createGenTable}}
}

// exprInsertSteps returns the statement that inserts the rows at the hot
// keys of exTable.
func exprInsertSteps(r *rand.Rand) []Step {
	g := exValues{r: r}
	var tuples []string
	var params []Value
	for k := range exHot {
		tuples = append(tuples, "("+paramMarks(len(params), len(exColumns)+1)+")")
		params = append(params, Int64Value(int64(k)))
		params = append(params, g.row()...)
	}
	return []Step{
		{SQL: "INSERT INTO " + exTable + " (k, " + strings.Join(exColumns, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params},
	}
}

// exprFinalReads returns the requests that read the tables of the load of
// the expressions after the load, and the Query of uuidv7() and NOW().
func exprFinalReads() []txOp {
	return []txOp{
		{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM " + exTable + " ORDER BY k"}}},
		{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM " + genTable + " ORDER BY u"}}},
		{method: MethodQuery, steps: []Step{{SQL: idQuery}}},
	}
}

// exprOp returns the next request of a worker with expressions, which reads
// its random numbers from rng.
func (p *planner) exprOp(rng *rand.Rand) txOp {
	batch := func(steps []Step) txOp { return txOp{method: MethodExecuteTx, steps: steps} }
	var op txOp
	switch k := rng.IntN(100); {
	case k < 25:
		op = txOp{method: MethodQuery, steps: []Step{exprRead(rng)}}
	case k < 35:
		op = batch(p.marked([]Step{exprRead(rng)}))
	case k < 60:
		op = batch(p.marked([]Step{exprUpdate(rng)}))
	case k < 75:
		op = batch(p.marked([]Step{p.exprInsert(rng)}))
	case k < 88:
		steps := []Step{p.idInsert(rng, 0)}
		if rng.IntN(3) == 0 {
			steps = append(steps, p.idInsert(rng, int64(len(steps[0].Params)/2)))
		}
		op = batch(p.marked(steps))
	default:
		op = txOp{method: MethodQuery, steps: []Step{{SQL: idQuery}}}
	}
	if op.method == MethodExecuteTx && rng.IntN(100) < sameStatementsPercent {
		op.method, op.rollback = MethodTransaction, rng.IntN(rollbackOneIn) == 0
	}
	return op
}

// exprRead returns a read of exTable whose items are expressions: of every
// row, of a range of the keys, or of the rows that a condition passes, in
// the order of the key.
func exprRead(rng *rand.Rand) Step {
	g := &exprGen{r: rng, cols: true}
	name := exTable
	from := exTable
	switch rng.IntN(4) {
	case 0:
		name, from = "x", exTable+" AS x"
	case 1:
		g.qualify = exTable
	}
	if name == "x" {
		g.qualify = "x"
	}
	items := []string{"k"}
	for range 1 + rng.IntN(3) {
		items = append(items, g.any(2))
	}
	where := ""
	switch rng.IntN(4) {
	case 0:
		lo := rng.IntN(exHot)
		where = " WHERE k >= " + mark(len(g.params)) + " AND k < " + mark(len(g.params)+1)
		g.params = append(g.params, Int64Value(int64(lo)), Int64Value(int64(lo+1+rng.IntN(exHot))))
		if rng.IntN(2) == 0 {
			where += " AND " + g.boolean(2)
		}
	case 1:
		where = " WHERE " + g.boolean(2)
	case 2:
		where = " WHERE k = " + mark(len(g.params)) + " AND "
		g.params = append(g.params, Int64Value(int64(rng.IntN(exHot))))
		where += g.boolean(1)
	}
	return Step{SQL: "SELECT " + strings.Join(items, ", ") + " FROM " + from + where + " ORDER BY k", Params: g.params}
}

// exprUpdate returns a statement that sets one to three columns of the row
// at a hot key of exTable to expressions of the row.
func exprUpdate(rng *rand.Rand) Step {
	g := &exprGen{r: rng, cols: true}
	var sets []string
	for _, i := range rng.Perm(len(exColumns))[:1+rng.IntN(3)] {
		sets = append(sets, exColumns[i]+" = "+g.column(exColumns[i], 2))
	}
	cond := "k = " + mark(len(g.params))
	g.params = append(g.params, Int64Value(int64(rng.IntN(exHot))))
	if rng.IntN(3) == 0 {
		cond += " AND " + g.boolean(1)
	}
	return Step{SQL: "UPDATE " + exTable + " SET " + strings.Join(sets, ", ") + " WHERE " + cond, Params: g.params}
}

// exprInsert returns a statement that inserts one or two rows into exTable,
// at keys of the batch alone, or now and then at a hot key, which can have a
// row. Its values are parameters, and expressions of parameters and literals.
func (p *planner) exprInsert(rng *rand.Rand) Step {
	g := &exprGen{r: rng}
	var tuples []string
	for range 1 + rng.IntN(2) {
		k := Int64Value(p.exKey())
		if rng.IntN(10) == 0 {
			k = Int64Value(int64(rng.IntN(exHot)))
		}
		values := []string{mark(len(g.params))}
		g.params = append(g.params, k)
		ev := exValues{r: rng}
		for _, c := range exColumns {
			if rng.IntN(2) == 0 {
				values = append(values, mark(len(g.params)))
				g.params = append(g.params, ev.of(c))
				continue
			}
			values = append(values, g.column(c, 1))
		}
		tuples = append(tuples, "("+strings.Join(values, ", ")+")")
	}
	return Step{SQL: "INSERT INTO " + exTable + " (k, " + strings.Join(exColumns, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: g.params}
}

// exKey returns a key of exTable for a row that only the next batch
// inserts. A batch inserts at most rowsPerBatch rows into exTable at such
// keys.
func (p *planner) exKey() int64 {
	if p.exKeyMarker != p.markers {
		p.exKeyMarker, p.exKeyRow = p.markers, 0
	}
	k := uniqueKeys + (p.markers+1)*rowsPerBatch + p.exKeyRow
	p.exKeyRow++
	return k
}

// idInsert returns a statement that inserts one to three rows into
// genTable, with the values of uuidv7() and NOW(), the marker of the next
// batch, and the numbers of the rows from first.
func (p *planner) idInsert(rng *rand.Rand, first int64) Step {
	var tuples []string
	var params []Value
	for i := range 1 + rng.IntN(3) {
		tuples = append(tuples, "(uuidv7(), "+paramMarks(len(params), 2)+", NOW())")
		params = append(params, Int64Value(p.markers+1), Int64Value(first+int64(i)))
	}
	return Step{SQL: "INSERT INTO " + genTable + " (u, m, i, t) VALUES " + strings.Join(tuples, ", "), Params: params}
}

// exValues makes the values of the columns of exTable, which go in through
// parameters, with the random numbers of r.
type exValues struct{ r *rand.Rand }

// row returns a value for each column of exColumns.
func (g exValues) row() []Value {
	out := make([]Value, len(exColumns))
	for i, c := range exColumns {
		out[i] = g.of(c)
	}
	return out
}

// The edges of the values of exTable.
var (
	exIntEdges   = []int64{math.MinInt64, math.MinInt64 + 1, -1, 0, 1, math.MaxInt64 - 1, math.MaxInt64}
	exUintEdges  = []uint64{0, 1, math.MaxUint64 - 1, math.MaxUint64}
	exFloatEdges = []float64{0, 1, -1, 0.5, 1e308, -1e308, math.SmallestNonzeroFloat64}
	exStrings    = []string{"", "a", "ab", "a%b", "a_b", "%", "_", `\`, `a\%`, "é", "日本", "A", "abc"}
	exMapKeys    = []string{"a", "b", "c"}
	exDocs       = []string{
		`{"a":1,"b":{"c":[1,2,{"d":"x"}]},"n":null,"s":"str"}`, `[1,"a",true,null,{"a":2}]`, `{"a":{"b":1}}`,
		`"text"`, `1.50`, `null`, `{}`, `[]`, `{"a.b":3,"日本":"語","a":[]}`, `{"a":[{"sku":"x"},{"sku":"y"}],"b":false}`,
	}
)

// of returns a value of the column c of exTable.
func (g exValues) of(c string) Value {
	r := g.r
	if c != "a" && c != "m" && r.IntN(6) == 0 {
		return NullValue()
	}
	edge := r.IntN(5) == 0
	switch c {
	case "i":
		if edge {
			return Int64Value(exIntEdges[r.IntN(len(exIntEdges))])
		}
		return Int64Value(int64(r.IntN(2001) - 1000))
	case "u":
		if edge {
			return Uint64Value(exUintEdges[r.IntN(len(exUintEdges))])
		}
		return Uint64Value(uint64(r.IntN(1001)))
	case "f":
		if edge {
			return Float64Value(exFloatEdges[r.IntN(len(exFloatEdges))])
		}
		return Float64Value(math.Round(r.NormFloat64()*1e4) / 100)
	case "d":
		return DecimalValue(g.decimal(12, 4, edge))
	case "e":
		return DecimalValue(g.decimal(38, 2, edge))
	case "s":
		return StringValue(exStrings[r.IntN(len(exStrings))])
	case "y":
		b := make([]byte, r.IntN(4))
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		return BytesValue(b)
	case "ts":
		return g.timestamp(edge)
	case "dt":
		return g.date(edge)
	case "iv":
		return g.interval(edge)
	case "a":
		return ArrayValue(g.ints()...)
	case "m":
		var entries []MapEntry
		for _, k := range exMapKeys {
			if r.IntN(2) == 0 {
				entries = append(entries, MapEntry{Key: StringValue(k), Value: Int64Value(int64(r.IntN(201) - 100))})
			}
		}
		return MapValue(entries...)
	case "j":
		return JSONValue(exDocs[r.IntN(len(exDocs))])
	case "st":
		w := NullValue()
		if r.IntN(2) == 0 {
			w = StringValue(exStrings[r.IntN(len(exStrings))])
		}
		return StructValue(Int64Value(int64(r.IntN(201)-100)), w, StructValue(DecimalValue(g.decimal(12, 4, edge)), ArrayValue(g.ints()...)))
	}
	panic("harness: exTable has no column " + c)
}

// ints returns the elements of an Array(INT64): none to three, often small.
func (g exValues) ints() []Value {
	out := make([]Value, g.r.IntN(4))
	for i := range out {
		out[i] = Int64Value(int64(g.r.IntN(7) - 3))
		if g.r.IntN(8) == 0 {
			out[i] = Int64Value(exIntEdges[g.r.IntN(len(exIntEdges))])
		}
	}
	return out
}

// decimal returns the text of a value of DECIMAL(p, s): with edge, the
// largest, the smallest, 0, or the smallest step, and otherwise a value with
// up to four digits before the point.
func (g exValues) decimal(p, s int, edge bool) string {
	r := g.r
	if edge {
		nines := strings.Repeat("9", p-s) + "." + strings.Repeat("9", s)
		return []string{nines, "-" + nines, "0", "0." + strings.Repeat("0", s-1) + "1"}[r.IntN(4)]
	}
	text := strconv.Itoa(r.IntN(20001) - 10000)
	if s > 0 {
		text += "." + fmt.Sprintf("%0*d", s, r.IntN(int(math.Pow10(s))))
	}
	return text
}

// timestamp returns a TIMESTAMP: within some years of 2026, or with edge at
// an end of the range.
func (g exValues) timestamp(edge bool) Value {
	if edge {
		e := [][2]int64{{minTimestampSecond, 0}, {maxTimestampSecond, 999999000}, {0, 0}}[g.r.IntN(3)]
		return TimestampValue(e[0], int32(e[1]))
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	return TimestampValue(base+g.r.Int64N(10*365*86400)-5*365*86400, int32(g.r.IntN(1e6))*1000)
}

// date returns a DATE: within some years of 2026, or with edge at an end of
// the range.
func (g exValues) date(edge bool) Value {
	days := int64(20454 + g.r.IntN(3650) - 1825)
	if edge {
		days = []int64{minDateDay, maxDateDay}[g.r.IntN(2)]
	}
	d, ok := timeval.DateFromDays(days)
	if !ok {
		panic(fmt.Sprintf("harness: the load makes a DATE of %d days, outside the range of DATE", days))
	}
	return DateValue(d)
}

// interval returns an INTERVAL: of whole days, of hours, of microseconds, or
// with edge at an end of the range.
func (g exValues) interval(edge bool) Value {
	if edge {
		return intervalValue([]int64{maxIntervalMicros, -maxIntervalMicros, 0}[g.r.IntN(3)])
	}
	switch g.r.IntN(3) {
	case 0:
		return intervalValue(int64(g.r.IntN(61)-30) * microsPerDay)
	case 1:
		return intervalValue(int64(g.r.IntN(49)-24) * 3600 * microsPerSecond)
	}
	return intervalValue(g.r.Int64N(2*microsPerDay) - microsPerDay)
}
