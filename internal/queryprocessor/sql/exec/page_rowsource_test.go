package exec

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A page in the order of an index reads its rows under the read of the
// bitmap plan that gives its rows, as a bitmap scan does: under its first
// read of a UNIQUE constraint, not under the read of the order. A write of
// such a row then conflicts through the read of the constraint.
func TestAPageInTheOrderOfAnIndexReadsItsRowsUnderItsRowRead(t *testing.T) {
	c, _ := newCoverRun(t)
	sql := "SELECT id FROM t WHERE e IN ('e1', 'e2') ORDER BY n"
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: oneTable{t: c.tbl}}, bind.Request{Scope: bind.ScopeOf(c.tx.tenant), Paginated: true})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	var s *plan.Scan
	for _, sc := range plan.Scans(p) {
		if sc.Bitmap != nil && len(sc.Bitmap.OrderBy) > 0 {
			s = sc
		}
	}
	if s == nil {
		t.Fatalf("%s reads in the order of no index", sql)
	}
	acct := account.NewRequest(t.Context(), c.tx.tenant, account.User).Transaction(func() error { return nil }).Statement()
	r, env := newRun(Transactional(c.tx), c.tx, acct, p, nil, &pageTestLeader{})
	opts, _, scope, empty, err := r.scanner.bitmapOrderOptions(s, nil, env, false)
	if err != nil || empty {
		t.Fatalf("the options of %s: empty %t, %v", sql, empty, err)
	}
	scope.release()
	want := bitmapRowSource(s.Bitmap)
	if opts.RowSource != want || opts.OrderSource == want {
		t.Errorf("%s reads its rows under %v and its order under %v, want its rows under %v", sql, opts.RowSource, opts.OrderSource, want)
	}
}

func TestBitmapBaseAndActiveRowSourceNeverReturnTypedNil(t *testing.T) {
	empty := &plan.BitmapPlan{}
	if got := bitmapBaseRowSource(empty); got != nil {
		t.Fatalf("bitmapBaseRowSource(empty) = %#v, want untyped nil", got)
	}
	if got := activeRowSource(empty, nil, nil, nil); got != nil {
		t.Fatalf("activeRowSource(empty) = %#v, want untyped nil", got)
	}
	if got := fallbackPKSource(empty, bitmapBaseRowSource(empty)); got != nil {
		t.Fatalf("fallbackPKSource(empty) = %#v, want untyped nil", got)
	}

	optLink := &plan.ScanRead{Optional: true}
	reqLink := &plan.ScanRead{}
	bp := &plan.BitmapPlan{LinkFallbacks: []*plan.ScanRead{optLink, reqLink}}
	if got := bitmapBaseRowSource(bp); got != reqLink {
		t.Fatalf("bitmapBaseRowSource(LinkFallbacks) = %p, want required %p", got, reqLink)
	}
	if got := activeRowSource(bp, nil, nil, nil); got != reqLink {
		t.Fatalf("activeRowSource(LinkFallbacks) = %p, want required %p", got, reqLink)
	}

	hopFB := &plan.ScanRead{}
	lp := access.LinkPred{
		Link: access.BitmapLinkExpr{
			Hops: []scanplan.LinkHop[codec.Table, catalog.ReadSource]{
				{FallbackSource: hopFB},
			},
		},
	}
	if got := accessPredSourceOr(lp, nil); got != hopFB {
		t.Fatalf("accessPredSourceOr(LinkPred) = %p, want %p", got, hopFB)
	}
	if got := firstNonAllRowsSource(access.OrPred{Children: []access.BitmapPredicate{lp}}); got != hopFB {
		t.Fatalf("firstNonAllRowsSource(Or(LinkPred)) = %p, want %p", got, hopFB)
	}
	var typedNil *plan.ScanRead
	if got := activeRowSource(empty, nil, nil, readSource(typedNil)); got != nil {
		t.Fatalf("activeRowSource(readSource(typedNil)) = %#v, want untyped nil", got)
	}

	// F10: activeRowSource prefers chosen filter read over orderSrc.
	chosenSrc := &plan.ScanRead{Key: catalog.UniqueKey(1), RangeCols: scanplan.NarrowedCols(1)}
	orderSrc := &plan.ScanRead{Key: catalog.IndexKey(1)}
	if got := activeRowSource(empty, access.UniquePred{Source: chosenSrc}, nil, orderSrc); got != chosenSrc {
		t.Fatalf("activeRowSource(chosen, orderSrc) = %p, want chosen %p", got, chosenSrc)
	}

	// F10: linkHop0Source prefers pull-back source over FallbackSource.
	pullPK := &plan.ScanRead{Key: catalog.PKKey(), RangeCols: scanplan.NarrowedCols(1)}
	fb := &plan.ScanRead{Key: catalog.PKKey(), Scope: plan.ScopeAdaptive}
	if got := linkHop0Source([]scanplan.LinkHop[codec.Table, catalog.ReadSource]{{PKSource: pullPK, FallbackSource: fb}}); got != pullPK {
		t.Fatalf("linkHop0Source(PKSource, FallbackSource) = %p, want PKSource %p", got, pullPK)
	}
	pullIdx := &plan.ScanRead{Key: catalog.IndexKey(2), RangeCols: scanplan.NarrowedCols(1)}
	if got := linkHop0Source([]scanplan.LinkHop[codec.Table, catalog.ReadSource]{{
		Cols:           []scanplan.LinkCol[catalog.ReadSource]{{Access: scanplan.LinkColIndex[catalog.ReadSource]{IndexID: 2, Source: pullIdx}}},
		FallbackSource: fb,
	}}); got != pullIdx {
		t.Fatalf("linkHop0Source(Index, FallbackSource) = %p, want Index %p", got, pullIdx)
	}
}
