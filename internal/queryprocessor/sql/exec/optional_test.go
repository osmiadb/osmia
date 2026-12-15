package exec

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// usedWhere leaves out the subtrees of the OPTIONAL items that the run
// omits: the whole predicate, or the children of its top-level AND, and
// gives nil when the run omits each of them.
func TestUsedWhereLeavesOutTheOmittedOptionalSubtrees(t *testing.T) {
	req := &plan.BitmapExpr{Kind: scanplan.BitmapEq}
	opt1 := &plan.BitmapExpr{Kind: scanplan.BitmapEq, Optional: 1}
	opt2 := &plan.BitmapExpr{Kind: scanplan.BitmapRange, Optional: 2}
	and := func(chs ...*plan.BitmapExpr) *plan.BitmapExpr {
		return &plan.BitmapExpr{Kind: scanplan.BitmapAnd, Children: chs}
	}
	omit := func(items ...int) *bind.Env {
		var m bind.OptionalMask = make([]uint64, 1)
		for _, i := range items {
			m[0] |= 1 << i
		}
		return &bind.Env{Omitted: m}
	}
	for _, tc := range []struct {
		name  string
		where *plan.BitmapExpr
		env   *bind.Env
		want  []*plan.BitmapExpr
	}{
		{"nothing omitted", and(req, opt1, opt2), omit(), []*plan.BitmapExpr{req, opt1, opt2}},
		{"one item omitted", and(req, opt1, opt2), omit(0), []*plan.BitmapExpr{req, opt2}},
		{"every item omitted", and(req, opt1, opt2), omit(0, 1), []*plan.BitmapExpr{req}},
		{"every term omitted", and(opt1, opt2), omit(0, 1), nil},
		{"the predicate omitted", opt1, omit(0), nil},
		{"the predicate used", opt1, omit(1), []*plan.BitmapExpr{opt1}},
		{"no predicate", nil, omit(0), nil},
	} {
		got := usedWhere(tc.where, tc.env)
		var terms []*plan.BitmapExpr
		switch {
		case got == nil:
		case got.Kind == scanplan.BitmapAnd:
			terms = got.Children
		default:
			terms = []*plan.BitmapExpr{got}
		}
		if len(terms) != len(tc.want) {
			t.Fatalf("%s: usedWhere gives %d terms, want %d", tc.name, len(terms), len(tc.want))
		}
		for i := range terms {
			if terms[i] != tc.want[i] {
				t.Errorf("%s: the term %d of usedWhere is %+v, want %+v", tc.name, i, terms[i], tc.want[i])
			}
		}
	}
	where := and(req, opt1)
	usedWhere(where, omit(0))
	if len(where.Children) != 2 {
		t.Error("usedWhere changed the plan")
	}
}

// A bitmap scan reads its rows under its first read that no OPTIONAL term
// alone makes, or under the primary key.
func TestABitmapScanReadsItsRowsUnderARequiredRead(t *testing.T) {
	pk := &plan.ScanRead{}
	optional, required := &plan.ScanRead{Optional: true}, &plan.ScanRead{}
	for _, tc := range []struct {
		bp   *plan.BitmapPlan
		want *plan.ScanRead
	}{
		{&plan.BitmapPlan{Reads: []*plan.ScanRead{optional, required}, PKSource: pk}, required},
		{&plan.BitmapPlan{Reads: []*plan.ScanRead{optional}, PKSource: pk}, pk},
		{&plan.BitmapPlan{Reads: []*plan.ScanRead{required}}, required},
		{&plan.BitmapPlan{PKSource: pk}, pk},
	} {
		if got := bitmapRowSource(tc.bp); got != tc.want {
			t.Errorf("bitmapRowSource(%+v) = %p, want %p", tc.bp, got, tc.want)
		}
	}
}
