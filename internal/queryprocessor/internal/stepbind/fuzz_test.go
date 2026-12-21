package stepbind

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

const stepbindFuzzSentinel = "osmia_stepbind_fuzz_sentinel_314"

func checkStepbindErr(t *testing.T, err error, allowSentinelKey bool) {
	t.Helper()
	if err == nil {
		return
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("Resolve returned non-dberr %T: %v", err, err)
	}
	if e.Reason() == reasons.Internal {
		t.Fatalf("Resolve returned INTERNAL: %v", err)
	}
	if !allowSentinelKey && strings.Contains(e.Error(), stepbindFuzzSentinel) {
		t.Fatalf("Resolve leaked sentinel into message: %q", e.Error())
	}
}

func FuzzResolveStepParams(f *testing.F) {
	f.Add(uint8(0), "id", "city", "p", 0, 1)
	f.Add(uint8(1), "id", "city", "p", 0, 1)
	f.Add(uint8(2), "id", "name", "arr", 0, 1)
	f.Add(uint8(3), "id", "city", "rows", 0, 1)
	f.Add(uint8(4), "dup", "id", "p", 0, 1)
	f.Add(uint8(5), "", "id", "p", 0, 1)
	f.Add(uint8(6), stepbindFuzzSentinel, "id", "p", 0, 1)
	f.Add(uint8(7), "id", "id", stepbindFuzzSentinel, -1, 1)
	f.Add(uint8(8), "id", "city", "rows", 0, 2)

	must := func(t types.Type, err error) types.Type {
		if err != nil {
			f.Fatal(err)
		}
		return t
	}
	nullInt := must(types.NullableOf(types.Of(types.Int64)))
	arrInt := must(types.ArrayOf(types.Of(types.Int64)))
	st1 := must(types.StructOf([]types.Field{{Name: "id", Type: nullInt}}))
	arr1 := must(types.ArrayOf(st1))
	st2 := must(types.StructOf([]types.Field{{Name: "id", Type: nullInt}, {Name: "city", Type: types.Of(types.String)}}))
	arr2 := must(types.ArrayOf(st2))

	step0 := exec.Result{
		Columns: []exec.Column{
			{Name: "id", Type: nullInt},
			{Name: "city", Type: types.Of(types.String)},
			{Name: "dup", Type: types.Of(types.Int64)},
			{Name: "dup", Type: types.Of(types.Int64)},
		},
		Rows: [][]types.Value{
			{types.Int64Value(1), types.StringValue("Tokyo"), types.Int64Value(9), types.Int64Value(10)},
			{types.Null(), types.StringValue("Osaka"), types.Int64Value(11), types.Int64Value(12)},
		},
	}
	step1Single := exec.Result{
		Columns: []exec.Column{{Name: "id", Type: nullInt}},
		Rows:    [][]types.Value{{types.Int64Value(42)}},
	}
	step2Empty := exec.Result{
		Columns: []exec.Column{{Name: "id", Type: nullInt}},
	}
	results := []exec.Result{step0, step1Single, step2Empty}

	tables := []bind.ParamTable{
		{paramEntry("p", bind.ParamSpec{Type: nullInt, Pos: 1})},
		{paramEntry("arr", bind.ParamSpec{Type: arrInt, Pos: 1})},
		{paramEntry("rows", bind.ParamSpec{Type: arr1, Pos: 1})},
		{paramEntry("rows", bind.ParamSpec{Type: arr2, Pos: 1})},
	}

	f.Fuzz(func(t *testing.T, mode uint8, col1, col2, paramName string, refStep, curStep int) {
		var proj Projection
		switch mode % 4 {
		case 0:
			proj = SingleColumn(col1)
		case 1:
			proj = RowSetColumns([]string{col1})
		case 2:
			proj = RowSetColumns([]string{col1, col2})
		default:
			proj = Projection{}
		}
		if curStep < 0 || curStep > 3 {
			curStep = 1
		}
		table := tables[int(mode>>2)%len(tables)]
		stepParams := map[string]Ref{
			paramName: {Step: refStep, Projection: proj},
		}
		allSteps := make([]map[string]Ref, curStep+1)
		allSteps[curStep] = stepParams
		r := New(allSteps)
		acct := newStmtAcct(t)
		_, err := r.Resolve(curStep, nil, stepParams, results[:min(curStep, len(results))], table, nil, acct)
		checkStepbindErr(t, err, false)
		if r.CachedEntries() != 0 {
			t.Fatalf("CachedEntries() = %d after last consumer resolved, want 0", r.CachedEntries())
		}

		// Also exercise multi-consumer caching when mode selects row-set projections.
		if mode%3 == 0 {
			shared := map[string]Ref{
				"arr":  {Step: 0, Projection: RowSetColumns([]string{"id"})},
				"rows": {Step: 0, Projection: RowSetColumns([]string{"id"})},
			}
			t2 := bind.ParamTable{
				paramEntry("arr", bind.ParamSpec{Type: arrInt, Pos: 1}),
				paramEntry("rows", bind.ParamSpec{Type: arr1, Pos: 1}),
			}
			r2 := New([]map[string]Ref{nil, shared})
			_, err := r2.Resolve(1, nil, shared, results[:1], t2, nil, newStmtAcct(t))
			checkStepbindErr(t, err, false)
			if r2.CachedEntries() != 0 {
				t.Fatalf("shared CachedEntries() = %d after release, want 0", r2.CachedEntries())
			}
		}

		// Exercise InvalidParamName directly to ensure no key bytes leak.
		if err := InvalidParamName(stepbindFuzzSentinel+paramName, 0); err != nil {
			checkStepbindErr(t, err, false)
		}
	})
}
