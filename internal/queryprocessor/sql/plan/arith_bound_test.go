package plan

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// singleColumn returns the table public.t with the column c of the type
// typ, its primary key.
func singleColumn(t *testing.T, typ types.Type) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	if _, err := tbl.AddColumn("c", typ); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// filterOf returns the condition of the Filter of the plan p of a SELECT.
func filterOf(t *testing.T, p Plan) bind.EvalExpr {
	t.Helper()
	s, ok := p.(*Select)
	if !ok {
		t.Fatalf("the plan %#v is no SELECT", p)
	}
	for n := s.Root; n != nil; {
		if f, ok := n.(*Filter); ok {
			e, _ := f.Cond.Get()
			return e
		}
		ins := n.Inputs()
		if len(ins) == 0 {
			break
		}
		n = ins[0]
	}
	t.Fatal("the plan has no Filter")
	return bind.EvalExpr{}
}

// The intervals of an ArithBound hold each value of the column for which
// the evaluation of the comparison on a row is TRUE or fails, and no other
// value: at each end of each interval, at each end of the range of the
// type, and at random values. The comparison is the oracle: the statement
// evaluates it on each row of the range.
func TestTheIntervalsOfAComparisonOfArithmeticAreTheRowsThatItKeepsOrFails(t *testing.T) {
	must := func(typ types.Type, err error) types.Type {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return typ
	}
	const (
		maxI = "9223372036854775807"
		maxU = "18446744073709551615"
	)
	cases := []struct {
		typ   types.Type
		ks    []string
		rs    []string
		whole bool // the evaluation fails for each value: no narrowing
		forms []string
	}{
		// A NULL comparison keeps no row, but its evaluation still fails
		// where c + K overflows.
		{typ: types.Of(types.Int64), ks: []string{"0", "1", "-1", maxI, "(-" + maxI + " - 1)", "CAST(NULL AS INT64)"}, rs: []string{"0", "5", maxI, "(-" + maxI + " - 1)", "CAST(NULL AS INT64)"}},
		{typ: types.Of(types.Uint64), ks: []string{"CAST(0 AS UINT64)", "CAST(1 AS UINT64)", "CAST('" + maxU + "' AS UINT64)"}, rs: []string{"CAST(0 AS UINT64)", "CAST(10 AS UINT64)", "CAST('" + maxU + "' AS UINT64)"}},
		{typ: must(types.DecimalOf(10, 2)), ks: []string{"CAST(1.005 AS DECIMAL(4, 3))", "CAST(-0.001 AS DECIMAL(4, 3))"}, rs: []string{"CAST(100.0005 AS DECIMAL(8, 4))", "CAST(0 AS DECIMAL(8, 4))"}},
		{typ: must(types.DecimalOf(38, 0)), ks: []string{"CAST(1 AS DECIMAL(38, 0))", "CAST(-1 AS DECIMAL(38, 0))"}, rs: []string{"CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0))", "CAST(0 AS DECIMAL(38, 0))"}},
		// c + 0.1 is a DECIMAL(38, 1), which overflows at both ends of
		// DECIMAL(38, 0).
		{typ: must(types.DecimalOf(38, 0)), ks: []string{"CAST(0.1 AS DECIMAL(2, 1))"}, rs: []string{"CAST(1.1 AS DECIMAL(2, 1))", "CAST(NULL AS DECIMAL(2, 1))"}},
		{typ: types.Of(types.Float64), ks: []string{"0.1", "1.0e308", "5.0e-324", "0.0"}, rs: []string{"0.3", "0.0", "1.7976931348623157e308", "-1.0e308"}},
		{typ: types.Of(types.Timestamp), ks: []string{"INTERVAL '1 day'", "INTERVAL '-1 day'", "INTERVAL '0.000001 seconds'"}, rs: []string{"TIMESTAMP '0001-01-01T00:00:00Z'", "TIMESTAMP '9999-12-31T23:59:59.999999Z'", "TIMESTAMP '2026-01-01T00:00:00Z'"}},
		{typ: types.Of(types.Date), ks: []string{"INTERVAL '1 day'", "INTERVAL '-366 days'"}, rs: []string{"DATE '2024-02-29'", "DATE '9999-12-31'", "DATE '0001-01-01'"}},
		{typ: types.Of(types.Date), ks: []string{"INTERVAL '12 hours'"}, rs: []string{"DATE '2024-02-29'"}, whole: true},
		// TIMESTAMP - c falls as c rises, and its INTERVAL overflows.
		{typ: types.Of(types.Timestamp), ks: []string{"TIMESTAMP '2026-01-01T00:00:00Z'", "TIMESTAMP '9999-12-31T23:59:59.999999Z'"}, rs: []string{"INTERVAL '1 day'", "INTERVAL '-3652000 days'"}, forms: []string{"%[1]s - c %[3]s %[2]s", "%[2]s %[3]s %[1]s - c"}},
		{typ: types.Of(types.Interval), ks: []string{"INTERVAL '1 day'", "INTERVAL '-100000 days'"}, rs: []string{"INTERVAL '0 seconds'", "INTERVAL '3652500 days'"}},
	}
	forms := []string{"c + %[1]s %[3]s %[2]s", "%[1]s + c %[3]s %[2]s", "c - %[1]s %[3]s %[2]s", "%[1]s - c %[3]s %[2]s", "%[2]s %[3]s c + %[1]s"}
	ops := []string{"<", "<=", "=", ">=", ">"}
	env := &bind.Env{Work: unlimited{}}
	rng := rand.New(rand.NewPCG(1, 2))
	for _, c := range cases {
		tbl := singleColumn(t, c.typ)
		d, _ := domainOf(c.typ)
		for _, k := range c.ks {
			for _, r := range c.rs {
				fs := forms
				if c.forms != nil {
					fs = c.forms
				}
				for _, form := range fs {
					for _, op := range ops {
						where := fmt.Sprintf(form, k, r, op)
						// An INTERVAL comes after a TIMESTAMP or a DATE.
						if c.forms == nil && (c.typ.Kind() == types.Timestamp || c.typ.Kind() == types.Date) && (form == forms[1] || form == forms[3]) {
							continue
						}
						checkArith(t, tbl, d, where, c.whole, env, rng)
					}
				}
			}
		}
	}
}

// checkArith checks the ArithBound of the condition where on the table tbl,
// whose column has the domain d.
func checkArith(t *testing.T, tbl *catalog.Table, d domain, where string, whole bool, env *bind.Env, rng *rand.Rand) {
	t.Helper()
	p := planOf(t, tbl, "SELECT * FROM t WHERE "+where, nil)
	scan := Scans(p)[0]
	if len(scan.Range.Columns) != 1 || len(scan.Range.Columns[0].Arith) != 1 {
		t.Fatalf("%s: the range is %+v, want a column with a comparison of arithmetic", where, scan.Range)
	}
	if scan.Fold == nil {
		t.Errorf("%s: the scan has no TenantFold, which its row needs", where)
	}
	ab := scan.Range.Columns[0].Arith[0]
	cond := filterOf(t, p)
	row := []types.Value{types.Null()}
	ivs, ok := ab.Solve(row, env)
	if whole {
		if ok {
			t.Errorf("%s: Solve narrows to %v, want no narrowing: the evaluation fails for each value", where, ivs)
		}
		return
	}
	if !ok {
		t.Errorf("%s: Solve does not narrow", where)
		return
	}
	position := func(v types.Value) u128 {
		return search(u128{}, d.last, func(p u128) bool { return types.Compare(d.value(p), v) >= 0 })
	}
	probes := []u128{{}, {lo: 1}, d.last, d.last.dec()}
	for _, iv := range ivs {
		for _, v := range []types.Value{iv.Lo, iv.Hi} {
			p := position(v)
			probes = append(probes, p, p.inc(), p.dec(), p.inc().inc(), p.dec().dec())
		}
	}
	for range 64 {
		probes = append(probes, u128{hi: rng.Uint64() % (d.last.hi + 1), lo: rng.Uint64()})
	}
	for _, p := range probes {
		if d.last.less(p) {
			continue
		}
		v := d.value(p)
		row[0] = v
		res, err := cond.Eval(row, env)
		keeps := err != nil || !res.IsNull() && res.AsBool()
		in := false
		for _, iv := range ivs {
			if types.Compare(iv.Lo, v) <= 0 && types.Compare(v, iv.Hi) <= 0 {
				in = true
			}
		}
		if in != keeps {
			t.Errorf("%s: the value %v is in the intervals %v: %v, and the row keeps or fails: %v (%v, %v)", where, v, ivs, in, keeps, res, err)
		}
	}
}
