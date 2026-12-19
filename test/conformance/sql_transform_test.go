package conformance

import (
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/test/querygen"
)

// transformCases is the number of the cases of each transformation that
// TestTransformedFormsOfGeneratedQueriesGiveTheSameRows generates in each
// combination.
const transformCases = 60

// evaluationReasons are the reasons of the errors of an evaluation: an
// error that depends on the values of the rows. The order of the rows is
// not decided, so when two evaluations of a statement fail, either error
// can come first.
var evaluationReasons = []string{"DIVISION_BY_ZERO", "VALUE_OUT_OF_RANGE", "INVALID_VALUE"}

// transformTally counts the forms of the cases of one transformation by
// how they ended.
type transformTally struct {
	cases, forms int
	// equal counts the forms that gave the rows of the query, and failed
	// the forms that failed as the query failed.
	equal, failed int
	// wider counts the forms that failed where the query gave rows, and
	// that evaluate an expression on a row where the query does not need
	// it. narrower counts the forms that gave rows where the query failed,
	// and that do not evaluate an expression on a row where the query
	// evaluates it. order counts the forms that failed with an error of
	// another evaluation than the query.
	wider, narrower, order int
}

// skipped returns the number of the forms that the tally skipped.
func (tl *transformTally) skipped() int { return tl.wider + tl.narrower + tl.order }

// A query and each form of it that a transformation gives have the same
// rows. A generator makes the tables, their rows, and the queries: unnest
// after a comma, subqueries of each form, WITH, UNION, ORDER BY with LIMIT, and
// expressions of each type. The transformations are these:
//
//   - where: the rows of WHERE p, of WHERE NOT p, and of WHERE p IS NULL,
//     with UNION ALL or put together, are the rows of the query without p.
//   - optional: a term OPTIONAL (p OR $off) of WHERE that the request
//     leaves out, or sends with TRUE, passes the rows of the query without
//     it, and one that the request sends with FALSE passes the rows of p.
//   - in: x IN (S) in the outermost AND of WHERE passes the rows that
//     EXISTS (S') passes, where S' is S with the condition that its column
//     equals x. S reads the rows of the query at times.
//   - with: the query in WITH, each table in WITH, and each subquery that
//     reads no outer row in WITH, give the rows of the query.
//   - union: the rows of UNION are the rows of each SELECT, once each, and
//     the rows of UNION ALL are the rows of each SELECT; the order of the
//     SELECTs does not change them.
//   - limit: the rows of LIMIT are a part of the rows of the
//     query without them, in the order of a key that ORDER BY gives.
//   - aggregate: count, sum, min, and max over the rows are sum, sum, min,
//     and max of their values over the rows of WHERE p, of WHERE NOT p,
//     and of WHERE p IS NULL. sum takes INT64, UINT64, and DECIMAL, whose
//     sums are exact.
//   - group: the same in each group of GROUP BY.
//   - distinct: the rows of DISTINCT are the rows of the query without it,
//     once each, and the rows of the query with GROUP BY its items.
//
// The rows compare as multisets, by the equality of DISTINCT: a JSON
// number is equal to the same number with other digits. A query that fails
// fails with an error of an evaluation, and each form fails with the same
// reason. The test skips a form, and counts it, in these cases. A form can
// fail with another error of an evaluation than the query, because the
// order of the rows decides which error comes first. A form that evaluates
// an expression on rows where the query does not need it can fail where
// the query does not, and a query that evaluates an expression on rows
// where the form does not need it can fail where the form does not: the
// error of an expression that the result does not need need not occur.
// The test fails when it skips more than one form of ten of a
// transformation.
func TestTransformedFormsOfGeneratedQueriesGiveTheSameRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it sends one batch to create its tables, and runs its queries with Query, whose rows do not depend on the send mode"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := querygen.New(newGenerator(t).r)
			sc := g.Schema()
			cl.batch(t, sqlSteps(sc.Create()...)...)
			if inserts := sc.Insert(); len(inserts) > 0 {
				cl.batch(t, sqlSteps(inserts...)...)
			}
			tallies := map[string]*transformTally{}
			for _, name := range querygen.Transformations() {
				tallies[name] = &transformTally{}
			}
			for _, cs := range g.Cases(transformCases) {
				checkTransformCase(t, cl, cs, tallies[cs.Transformation])
			}
			for _, name := range querygen.Transformations() {
				tl := tallies[name]
				t.Logf("%s: %d cases, %d forms: %d gave the same rows, %d failed the same way; skipped %d that failed where the query did not, %d that did not fail where the query did, %d that failed with another error", name, tl.cases, tl.forms, tl.equal, tl.failed, tl.wider, tl.narrower, tl.order)
				if tl.skipped()*10 > tl.forms {
					t.Errorf("%s: skipped %d forms of %d, want at most one of ten", name, tl.skipped(), tl.forms)
				}
			}
		},
	})
}

// statementsResult is what the statements of a form gave: the columns and
// the rows of each, or the outcome of the first that failed.
type statementsResult struct {
	failure outcome
	columns [][]*osmiav1.Column
	rows    [][]*osmiav1.Row
}

// runStatements runs each of the statements sqls with Query and the BOOL
// parameters params, up to the first that fails.
func runStatements(t *testing.T, cl *client, sqls []string, params map[string]bool) statementsResult {
	t.Helper()
	var values map[string]*osmiav1.Value
	for name, v := range params {
		if values == nil {
			values = map[string]*osmiav1.Value{}
		}
		values[name] = boolValue(v)
	}
	var r statementsResult
	for _, sql := range sqls {
		got, res := cl.query(t, &osmiav1.QueryRequest{Sql: sql, Params: values})
		if got.code != 0 {
			r.failure = got
			return r
		}
		r.columns = append(r.columns, res.GetColumns())
		r.rows = append(r.rows, res.GetRows())
	}
	return r
}

// evaluationError reports whether o is an error of an evaluation.
func evaluationError(o outcome) bool { return slices.Contains(evaluationReasons, o.reason) }

// checkTransformCase runs the query of cs and its forms, and checks each
// form against the query.
func checkTransformCase(t *testing.T, cl *client, cs querygen.Case, tl *transformTally) {
	t.Helper()
	tl.cases++
	want := runStatements(t, cl, []string{cs.Query}, cs.Params)
	if want.failure.code != 0 && !evaluationError(want.failure) {
		t.Errorf("%s: the query %s = %v, want its rows or an error of an evaluation", cs.Transformation, cs.Query, want.failure)
		return
	}
	for _, f := range cs.Forms {
		tl.forms++
		got := runStatements(t, cl, f.Statements, nil)
		what := func() string {
			return fmt.Sprintf("%s, %s: the query %s and the form %q", cs.Transformation, f.Name, cs.Query, f.Statements)
		}
		switch qf, ff := want.failure, got.failure; {
		case ff.code != 0 && !evaluationError(ff):
			t.Errorf("%s: the form = %v, want its rows or an error of an evaluation", what(), ff)
		case qf.code != 0 && ff.code == 0 && f.Narrower:
			tl.narrower++
		case qf.code != 0 && ff.code == 0:
			t.Errorf("%s: the query = %v, and the form gives rows", what(), qf)
		case qf.code != 0 && ff.reason == qf.reason:
			tl.failed++
		case qf.code != 0:
			tl.order++
		case ff.code != 0 && f.Wider:
			tl.wider++
		case ff.code != 0:
			t.Errorf("%s: the query gives rows, and the form = %v", what(), ff)
		default:
			tl.equal++
			checkFormColumns(t, what, want.columns[0], got.columns)
			checkFormRows(t, what, want.rows[0], f.Rows, got.rows)
		}
	}
}

// checkFormColumns checks the columns of the statements of a form against
// the columns want of the query. One statement has the columns want. With
// several, each has the names of want, and the types of want with or
// without Nullable: the columns of UNION are Nullable when a column of one
// SELECT is.
func checkFormColumns(t *testing.T, what func() string, want []*osmiav1.Column, got [][]*osmiav1.Column) {
	t.Helper()
	strip := func(typ string) string {
		if s, ok := strings.CutPrefix(typ, "Nullable("); ok {
			return strings.TrimSuffix(s, ")")
		}
		return typ
	}
	for _, cols := range got {
		same := len(cols) == len(want)
		for i := 0; same && i < len(cols); i++ {
			same = cols[i].GetName() == want[i].GetName() &&
				(cols[i].GetType() == want[i].GetType() || len(got) > 1 && strip(cols[i].GetType()) == strip(want[i].GetType()))
		}
		if !same {
			t.Errorf("%s: the form has the columns %v, want %v", what(), cols, want)
		}
	}
}

// checkFormRows checks the rows of the statements of a form, which rs puts
// together, against the rows want of the query.
func checkFormRows(t *testing.T, what func() string, want []*osmiav1.Row, rs querygen.Rows, got [][]*osmiav1.Row) {
	t.Helper()
	wantKeys := rowKeys(t, want)
	var gotKeys []string
	seen := map[string]bool{}
	for i, rows := range got {
		for _, k := range rowKeys(t, rows) {
			if i < rs.Dedup {
				if seen[k] {
					continue
				}
				seen[k] = true
			}
			gotKeys = append(gotKeys, k)
		}
	}
	if rs.Ordered {
		gotKeys = gotKeys[:min(rs.Limit, len(gotKeys))]
	} else {
		slices.Sort(wantKeys)
		slices.Sort(gotKeys)
	}
	if !slices.Equal(gotKeys, wantKeys) {
		t.Errorf("%s: the form gives the rows\n%s\nwant\n%s", what(), strings.Join(gotKeys, "\n"), strings.Join(wantKeys, "\n"))
	}
}

// rowKeys returns the key of each row of rows: two rows have one key when
// DISTINCT takes them as one row.
func rowKeys(t *testing.T, rows []*osmiav1.Row) []string {
	t.Helper()
	keys := make([]string, len(rows))
	for i, r := range rows {
		var b strings.Builder
		for _, v := range r.GetValues() {
			valueKey(t, &b, v)
			b.WriteString(", ")
		}
		keys[i] = b.String()
	}
	return keys
}

// valueKey writes the key of the value v to b. Values equal by the
// equality of DISTINCT have one key: NULL is equal to NULL, 0.0 to -0.0, a
// DECIMAL to the same number with other digits, and a JSON to a JSON whose
// numbers are the same numbers. The server writes the keys of an object of
// JSON in one order.
func valueKey(t *testing.T, b *strings.Builder, v *osmiav1.Value) {
	t.Helper()
	switch k := v.GetKind().(type) {
	case *osmiav1.Value_Null:
		b.WriteString("NULL")
	case *osmiav1.Value_BoolValue:
		b.WriteString(strconv.FormatBool(k.BoolValue))
	case *osmiav1.Value_Int64Value:
		b.WriteString(strconv.FormatInt(k.Int64Value, 10))
	case *osmiav1.Value_Uint64Value:
		b.WriteString("u" + strconv.FormatUint(k.Uint64Value, 10))
	case *osmiav1.Value_Float64Value:
		f := k.Float64Value
		if f == 0 {
			f = 0
		}
		b.WriteString("f" + strconv.FormatFloat(f, 'g', -1, 64))
	case *osmiav1.Value_DecimalValue:
		b.WriteString("d" + ratText(t, k.DecimalValue))
	case *osmiav1.Value_StringValue:
		b.WriteString(strconv.Quote(k.StringValue))
	case *osmiav1.Value_BytesValue:
		fmt.Fprintf(b, "x%x", k.BytesValue)
	case *osmiav1.Value_UuidValue:
		b.WriteString("uuid " + k.UuidValue)
	case *osmiav1.Value_TimestampValue:
		fmt.Fprintf(b, "ts %d.%09d", k.TimestampValue.GetSeconds(), k.TimestampValue.GetNanos())
	case *osmiav1.Value_DateValue:
		fmt.Fprintf(b, "date %d-%d-%d", k.DateValue.GetYear(), k.DateValue.GetMonth(), k.DateValue.GetDay())
	case *osmiav1.Value_IntervalValue:
		fmt.Fprintf(b, "iv %d.%09d", k.IntervalValue.GetSeconds(), k.IntervalValue.GetNanos())
	case *osmiav1.Value_JsonValue:
		b.WriteString("json " + jsonKey(t, k.JsonValue))
	case *osmiav1.Value_ArrayValue:
		b.WriteString("[")
		for _, e := range k.ArrayValue.GetValues() {
			valueKey(t, b, e)
			b.WriteString(", ")
		}
		b.WriteString("]")
	case *osmiav1.Value_StructValue:
		b.WriteString("(")
		for _, f := range k.StructValue.GetFields() {
			valueKey(t, b, f)
			b.WriteString(", ")
		}
		b.WriteString(")")
	case *osmiav1.Value_MapValue:
		b.WriteString("{")
		for _, e := range k.MapValue.GetEntries() {
			valueKey(t, b, e.GetKey())
			b.WriteString(": ")
			valueKey(t, b, e.GetValue())
			b.WriteString(", ")
		}
		b.WriteString("}")
	default:
		t.Fatalf("a value of no known kind: %v", v)
	}
}

// ratText returns the text of the number s, a decimal or a number of JSON,
// in one form for each value.
func ratText(t *testing.T, s string) string {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		t.Fatalf("the number %q", s)
	}
	return r.RatString()
}

// jsonKey returns the text of the JSON s with each number in one form for
// each value.
func jsonKey(t *testing.T, s string) string {
	t.Helper()
	d := jsontext.NewDecoder(strings.NewReader(s))
	var b strings.Builder
	for {
		tok, err := d.ReadToken()
		if errors.Is(err, io.EOF) {
			return b.String()
		}
		if err != nil {
			t.Fatalf("the JSON %q: %v", s, err)
		}
		switch tok.Kind() {
		case jsontext.KindNumber:
			b.WriteString(ratText(t, tok.String()))
		case jsontext.KindString:
			b.WriteString(strconv.Quote(tok.String()))
		case jsontext.KindNull, jsontext.KindFalse, jsontext.KindTrue, jsontext.KindBeginObject,
			jsontext.KindEndObject, jsontext.KindBeginArray, jsontext.KindEndArray, jsontext.KindInvalid:
			// These kinds have one form each.
			b.WriteString(tok.String())
		}
		b.WriteString(" ")
	}
}
