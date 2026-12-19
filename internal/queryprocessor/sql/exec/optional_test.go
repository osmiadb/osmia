package exec

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
)

// usedWhere leaves out the subtrees of the OPTIONAL items that the run
// omits, unwraps kept OptionalPred nodes, and gives nil when the run omits
// each of them.
func TestUsedWhereLeavesOutTheOmittedOptionalSubtrees(t *testing.T) {
	req := &plan.EqPred{}
	inner1 := &plan.EqPred{}
	inner2 := &plan.RangePred{}
	opt1 := &plan.OptionalPred{Item: 0, Pred: inner1}
	opt2 := &plan.OptionalPred{Item: 1, Pred: inner2}
	and := func(chs ...plan.BitmapPredicate) plan.BitmapPredicate {
		return &plan.AndPred{Children: chs}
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
		where plan.BitmapPredicate
		env   *bind.Env
		want  []plan.BitmapPredicate
	}{
		{"nothing omitted", and(req, opt1, opt2), omit(), []plan.BitmapPredicate{req, inner1, inner2}},
		{"one item omitted", and(req, opt1, opt2), omit(0), []plan.BitmapPredicate{req, inner2}},
		{"every item omitted", and(req, opt1, opt2), omit(0, 1), []plan.BitmapPredicate{req}},
		{"every term omitted", and(opt1, opt2), omit(0, 1), nil},
		{"the predicate omitted", opt1, omit(0), nil},
		{"the predicate used", opt1, omit(1), []plan.BitmapPredicate{inner1}},
		{"no predicate", nil, omit(0), nil},
	} {
		got := usedWhere(tc.where, tc.env)
		var terms []plan.BitmapPredicate
		switch g := got.(type) {
		case nil:
		case *plan.AndPred:
			terms = g.Children
		default:
			terms = []plan.BitmapPredicate{g}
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
	where := and(req, opt1).(*plan.AndPred)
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

// outerCorrelationSlots recurses into OptionalPred so correlated outer slots
// inside OPTIONAL (...) terms are collected.
func TestOuterCorrelationSlotsCollectsSlotsInsideOptionalPred(t *testing.T) {
	s := &plan.Scan{
		Bitmap: &plan.BitmapPlan{
			Where: &plan.AndPred{
				Children: []plan.BitmapPredicate{
					&plan.OptionalPred{
						Item: 0,
						Pred: &plan.EqPred{
							Value: &bind.Expr{Origin: opt.Some(bind.OuterColumn(2))},
						},
					},
					&plan.OptionalPred{
						Item: 1,
						Pred: &plan.AndPred{
							Children: []plan.BitmapPredicate{
								&plan.EqPred{Value: &bind.Expr{Origin: opt.Some(bind.OuterColumn(5))}},
								&plan.EqPred{Value: &bind.Expr{Origin: opt.Some(bind.OuterColumn(2))}},
							},
						},
					},
				},
			},
		},
	}
	want := []int{2, 5}
	if got := outerCorrelationSlots(s); !slices.Equal(got, want) {
		t.Fatalf("outerCorrelationSlots() = %v, want %v", got, want)
	}
}
