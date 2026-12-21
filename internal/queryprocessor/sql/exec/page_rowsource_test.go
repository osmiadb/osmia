package exec

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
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
