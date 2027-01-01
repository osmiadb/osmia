package exec

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// switchSQL sorts by the primary key in the branch by_id, which reads in the
// order of the key, and by v in the branch by_v, which sorts the rows.
const switchSQL = "SELECT id FROM t ORDER BY SWITCH $s DEFAULT 'by_v' WHEN 'by_id' THEN id DESC WHEN 'by_v' THEN v END"

// switchRows holds the rows of the table of the tests of ORDER BY SWITCH,
// as (id, v), and switchOrder their ids in the order of each branch, with
// the primary key after v in the direction of v.
var (
	switchRows  = [][2]int64{{1, 30}, {2, 10}, {3, 20}, {4, 10}, {5, 40}}
	switchOrder = map[string][]int64{
		"by_id": {5, 4, 3, 2, 1},
		"by_v":  {2, 4, 3, 1, 5},
	}
)

// switchTxn returns a transaction with the rows switchRows in the table of
// makePageTestTable.
func switchTxn(t *testing.T) (*pageTestTxn, *catalog.Table) {
	t.Helper()
	tbl := makePageTestTable(t)
	atbl := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	tx := newPageTestTxn(oneTable{t: tbl})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	for _, r := range switchRows {
		row, err := codec.Encode(atbl, []types.Value{types.Int64Value(r[0]), types.Int64Value(r[1]), types.StringValue("")})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &atbl, "VALUES", rowwrite.Change{New: checkedRow(t, atbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	return tx, tbl
}

// switchRun is one request of switchSQL: the parameter $s as a label, as
// NULL, or omitted.
type switchRun struct {
	name  string
	state bind.ParamState
	label string
}

// switchRuns are the requests of the tests: each label, an omitted
// parameter, which takes the DEFAULT branch, and NULL and a value that is no
// label, which fail with INVALID_VALUE.
var switchRuns = []struct {
	run  switchRun
	want []int64
	err  reasons.Error
}{
	{switchRun{"by_id", bind.ParamValue, "by_id"}, switchOrder["by_id"], reasons.Error{}},
	{switchRun{"by_v", bind.ParamValue, "by_v"}, switchOrder["by_v"], reasons.Error{}},
	{switchRun{"omitted", bind.ParamOmitted, ""}, switchOrder["by_v"], reasons.Error{}},
	{switchRun{"NULL", bind.ParamNull, ""}, nil, reasons.InvalidValue},
	{switchRun{"no label", bind.ParamValue, "by_w"}, nil, reasons.InvalidValue},
}

// compileSwitch binds and plans switchSQL for the request run, paginated
// when paginated is true, and returns its plan, its parameters, and the
// fingerprint of the request.
func compileSwitch(t *testing.T, tbl *catalog.Table, run switchRun, paginated bool) (plan.Plan, *bind.ParamValues, [32]byte) {
	t.Helper()
	parsed, perr := syntax.ParseCanonical(switchSQL)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Paginated: paginated})
	if err != nil {
		t.Fatal(err)
	}
	mask, err := bind.MaskOf(bound.Optionals, bound.Params, func(int) bool { return run.state == bind.ParamOmitted })
	if err != nil {
		t.Fatal(err)
	}
	v := types.Null()
	if run.state == bind.ParamValue {
		v = types.StringValue(run.label)
	}
	slots := map[string]bind.ParamSlot{}
	if run.state != bind.ParamOmitted {
		slots["s"] = bind.ParamSlot{State: run.state, Value: v}
	}
	return plan.Build(bound.Statement), &bind.ParamValues{Values: []types.Value{v}, Omitted: mask}, QueryFingerprint(testDatabaseHistory(), parsed, slots, tenant.Key{})
}

// idsOf returns the first column of rows.
func idsOf(rows [][]types.Value) []int64 {
	var out []int64
	for _, r := range rows {
		out = append(out, r[0].AsInt64())
	}
	return out
}

// reasonOfErr returns the reason of err, or the zero reason for nil.
func reasonOfErr(err error) reasons.Error {
	var e *dberr.Error
	if errors.As(err, &e) {
		return e.Reason()
	}
	return reasons.Error{}
}

// A run of ORDER BY SWITCH gives the rows in the order of the branch that
// its parameter names, or of the DEFAULT branch when the request omits the
// parameter. NULL and a value that is no label fail with INVALID_VALUE
// before the run reads a row.
func TestASwitchRunsTheBranchThatItsParameterNames(t *testing.T) {
	tx, tbl := switchTxn(t)
	for _, tc := range switchRuns {
		p, params, _ := compileSwitch(t, tbl, tc.run, false)
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		res, err := Execute(tx, acct, p, params, &pageTestLeader{})
		if reasonOfErr(err) != tc.err {
			t.Errorf("%s: Execute = %v, want %v", tc.run.name, err, tc.err)
			continue
		}
		if err == nil && !slices.Equal(idsOf(res.Rows), tc.want) {
			t.Errorf("%s: the rows are %v, want %v", tc.run.name, idsOf(res.Rows), tc.want)
		}
	}
}

// A paginated run of ORDER BY SWITCH pages forward and backward in the order
// of its branch, whether the branch reads in the order of the key or sorts
// the rows. A page token of one branch does not continue another: the
// request fails with INVALID_VALUE.
func TestAPaginatedSwitchPagesInTheOrderOfItsBranch(t *testing.T) {
	tx, tbl := switchTxn(t)
	page := func(p plan.Plan, params *bind.ParamValues, fp [32]byte, tok string) (Result, error) {
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		return ExecutePage(tx, acct, p, params, &pageTestLeader{}, PageRequest{Size: 2, Token: tok, Fingerprint: fp})
	}
	tokens := map[string]string{}
	for _, tc := range switchRuns {
		p, params, fp := compileSwitch(t, tbl, tc.run, true)
		var forward []int64
		var last Result
		for tok := ""; ; {
			res, err := page(p, params, fp, tok)
			if reasonOfErr(err) != tc.err {
				t.Fatalf("%s: ExecutePage = %v, want %v", tc.run.name, err, tc.err)
			}
			if err != nil {
				break
			}
			if tok == "" {
				tokens[tc.run.name] = res.NextPageToken
			}
			forward, last = append(forward, idsOf(res.Rows)...), res
			if res.NextPageToken == "" {
				break
			}
			tok = res.NextPageToken
		}
		if tc.err != (reasons.Error{}) {
			continue
		}
		if !slices.Equal(forward, tc.want) {
			t.Errorf("%s: the pages forward are %v, want %v", tc.run.name, forward, tc.want)
		}
		var backward []int64
		for tok := last.PrevPageToken; tok != ""; {
			res, err := page(p, params, fp, tok)
			if err != nil {
				t.Fatalf("%s: a page backward: %v", tc.run.name, err)
			}
			backward = append(idsOf(res.Rows), backward...)
			tok = res.PrevPageToken
		}
		if want := tc.want[:len(tc.want)-len(last.Rows)]; !slices.Equal(backward, want) {
			t.Errorf("%s: the pages backward are %v, want %v", tc.run.name, backward, want)
		}
	}
	p, params, fp := compileSwitch(t, tbl, switchRuns[1].run, true)
	if _, err := page(p, params, fp, tokens["by_id"]); reasonOfErr(err) != reasons.InvalidValue {
		t.Errorf("the page token of by_id with by_v: %v, want INVALID_VALUE", err)
	}
}
