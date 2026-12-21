package exec

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// semiOuterRows is the number of the rows of the table so of semiCatalog.
const semiOuterRows = 3000

// semiCatalog returns a transaction with the tables so (id, x, f,
// INDEX (x), INDEX (f)), of the ids 0 to 2,999 with x = id % xMod and f = 1
// for the ids below 5, sp (id), of the same ids, and si (id, y, INDEX (y)),
// of the ids and keys y of 0 to inner - 1.
func semiCatalog(t *testing.T, xMod, inner int) (*lookupCountTxn, catalog.Reader) {
	t.Helper()
	i64 := types.Of(types.Int64)
	table := func(id catalog.ObjectID, cols []string, indexed ...catalog.ColumnID) *catalog.Table {
		tbl := catalog.NewTable(id)
		for _, c := range cols {
			if _, err := tbl.AddColumn(c, i64); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		for _, c := range indexed {
			if _, err := tbl.AddIndex(c); err != nil {
				t.Fatal(err)
			}
		}
		return tbl
	}
	cat := newMultiCatalog(
		namedTable{"so", table(301, []string{"id", "x", "f"}, 2, 3)},
		namedTable{"si", table(302, []string{"id", "y"}, 2)},
		namedTable{"sp", table(303, []string{"id"})},
	)
	tx := &lookupCountTxn{pageTestTxn: newPageTestTxn(cat)}
	var rows []string
	for id := range semiOuterRows {
		f := 0
		if id < 5 {
			f = 1
		}
		rows = append(rows, fmt.Sprintf("(%d, %d, %d)", id, id%xMod, f))
	}
	execSQL(t, tx, cat, "INSERT INTO so (id, x, f) VALUES "+strings.Join(rows, ", "))
	rows = rows[:0]
	for id := range semiOuterRows {
		rows = append(rows, fmt.Sprintf("(%d)", id))
	}
	execSQL(t, tx, cat, "INSERT INTO sp (id) VALUES "+strings.Join(rows, ", "))
	rows = rows[:0]
	for id := range inner {
		rows = append(rows, fmt.Sprintf("(%d, %d)", id, id))
	}
	execSQL(t, tx, cat, "INSERT INTO si (id, y) VALUES "+strings.Join(rows, ", "))
	return tx, cat
}

// lookupCountTxn counts the keys that its reads through LookupRange visit:
// the reads of a count of the candidates of a scan, which record nothing.
type lookupCountTxn struct {
	*pageTestTxn
	looked int
}

func (*lookupCountTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*lookupCountTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (m *lookupCountTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return m.pageTestTxn.LookupRange(lower, upper, func(key, value []byte) error {
		m.looked++
		return fn(key, value)
	})
}

func (m *lookupCountTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return m.pageTestTxn.LookupRangeReverse(lower, upper, func(key, value []byte) error {
		m.looked++
		return fn(key, value)
	})
}

// The count of the candidates of a scan, by which the scan chooses for its
// semi-joins, reads no more than a page reads. A scan of each live row in
// the order of the primary key takes the number of its candidates from
// the bitmap of its predicate, and reads no row for it: a query with LIMIT
// whose five candidates come first reads few keys of a table of 3,000
// rows. A page counts its candidates up to its cutoff, ScanLimit, also
// when the rows of its predicate are fewer than the count wants, or when
// it wants more of them than the cutoff passes over.
func TestTheCountOfTheCandidatesOfASemiJoinReadsNoMoreThanAPage(t *testing.T) {
	for _, c := range []struct {
		name, sql string
		page      PageRequest
		want      []int64
	}{
		{
			name: "a scan of each live row in the order of the primary key up to LIMIT",
			sql:  "SELECT so.id FROM so WHERE so.f = 1 AND so.x IN (SELECT si.y FROM si) ORDER BY so.id LIMIT 5",
			want: []int64{0, 1, 2, 3, 4},
		},
		{
			name: "a page in the order of the primary key",
			sql:  "SELECT so.id FROM so WHERE so.f = 1 AND so.x IN (SELECT si.y FROM si) ORDER BY so.id",
			page: PageRequest{Size: 3, ScanLimit: pageScanLimit(t, 2048)},
			want: []int64{0, 1, 2},
		},
		{
			name: "a page of a range of the primary key",
			sql:  "SELECT sp.id FROM sp WHERE sp.id >= 0 AND sp.id IN (SELECT si.y FROM si) ORDER BY sp.id",
			page: PageRequest{Size: 3, ScanLimit: pageScanLimit(t, 2048)},
			want: []int64{0, 1, 2},
		},
		{
			name: "a page in the order of an index",
			sql:  "SELECT so.id FROM so WHERE so.f IN (0, 1) AND so.x IN (SELECT si.y FROM si) ORDER BY so.x",
			page: PageRequest{Size: 3, ScanLimit: pageScanLimit(t, 2048)},
			want: []int64{0, 1, 2},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx, cat := semiCatalog(t, semiOuterRows, 10)
			tx.looked = 0
			var got []int64
			if c.page.Size == 0 {
				got = idList(execSQL(t, tx, cat, c.sql).Rows)
			} else {
				p, fp := compilePaginatedIn(t, cat, c.sql)
				c.page.Fingerprint = fp
				sink := &pageStreamSink{}
				if _, err := StreamPage(Transactional(tx), newMemAcct(t, nil), p, bind.Values(), &pageTestLeader{}, c.page, sink); err != nil {
					t.Fatal(err)
				}
				got = idList(sink.rows)
			}
			if !slices.Equal(got, c.want) {
				t.Fatalf("%s = %v, want %v", c.sql, got, c.want)
			}
			if tx.looked > 200 {
				t.Errorf("%s visits %d keys through LookupRange, want at most 200: its count reads past a page", c.sql, tx.looked)
			}
		})
	}
}

// The working memory of the leaves of the semi-joins of a scan that pulls
// back each of them grows with their number in a straight line: the scan
// holds the leaf of each Pullback once, whichever count asks for it, and
// does not hold the leaves of the semi-joins that it chose before again
// for the count of each later one.
func TestASemiJoinHoldsTheLeafOfItsPullbackOnce(t *testing.T) {
	tx, cat := semiCatalog(t, 1000, 1000)
	peak := func(k int) int64 {
		t.Helper()
		terms := make([]string, k)
		for i := range terms {
			terms[i] = fmt.Sprintf("so.x IN (SELECT si.y FROM si WHERE si.y >= %d)", -i)
		}
		sql := "SELECT COUNT(*) FROM so WHERE " + strings.Join(terms, " AND ")
		parsed, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
		if err != nil {
			t.Fatal(err)
		}
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		res, err := Execute(tx, acct, plan.Build(bound.Statement), bind.Values(), &pageTestLeader{})
		if err != nil {
			t.Fatal(err)
		}
		if got := res.Rows[0][0].AsInt64(); got != semiOuterRows {
			t.Fatalf("%s = %d, want %d", sql, got, semiOuterRows)
		}
		return acct.PeakMemory()
	}
	p1, p2, p3, p4 := peak(1), peak(2), peak(3), peak(4)
	step := p2 - p1
	for k, d := range []int64{p3 - p2, p4 - p3} {
		if d > step+step/10 {
			t.Errorf("the semi-join %d adds %d bytes to the peak of the working memory, and the second %d: want a straight line (peaks %d, %d, %d, %d)", k+3, d, step, p1, p2, p3, p4)
		}
	}
}

// semiDriver.Pullback evaluates a non-nil leaf once and caches it, and leaves
// evalLeaf nil when the driver has no leaf so Pullback returns (nil, nil).
func TestSemiDriverPullbackEvaluatesLeafOnce(t *testing.T) {
	tx, cat := semiCatalog(t, 1000, 10)
	parsed, perr := syntax.ParseCanonical("SELECT so.id FROM so WHERE so.x IN (SELECT si.y FROM si)")
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	var sj *plan.SemiJoinPred
	for _, sc := range plan.Scans(p) {
		if sc.Bitmap != nil && sc.Bitmap.Where != nil {
			if pred, ok := asPlanSemiJoin(sc.Bitmap.Where); ok {
				sj = pred
				break
			}
			if and, ok := asPlanAnd(sc.Bitmap.Where); ok {
				for _, ch := range and.Children {
					if pred, ok := asPlanSemiJoin(ch); ok {
						sj = pred
						break
					}
				}
			}
		}
	}
	if sj == nil || sj.Leaf == nil {
		t.Fatalf("planned scan has no SemiJoinPred with non-nil Leaf: %+v", sj)
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	r, env := newRun(Transactional(tx), queryOnly{}, acct, p, nil, &pageTestLeader{})
	getAcct := func() *account.Statement { return acct }

	d := r.scanner.newSemiDriver(sj.Semi, sj.Leaf, nil, env, getAcct, nil)
	if d.evalLeaf == nil {
		t.Fatal("newSemiDriver with non-nil leaf left evalLeaf nil")
	}
	first, err := d.Pullback()
	if err != nil || first == nil {
		t.Fatalf("first Pullback() = (%v, %v), want non-nil leaf and nil error", first, err)
	}
	if got := r.semis.state(sj.Semi.ID).mode; got != bind.SemiPullback {
		t.Errorf("semi mode after Pullback = %v, want SemiPullback", got)
	}
	calls := 0
	d.evalLeaf = func() (access.BitmapPredicate, error) {
		calls++
		return nil, nil
	}
	second, err := d.Pullback()
	if err != nil || second == nil || calls != 0 {
		t.Errorf("second Pullback() = (%v, %v) with %d evalLeaf calls, want cached non-nil leaf and 0 calls", second, err, calls)
	}

	nilLeaf := r.scanner.newSemiDriver(sj.Semi, nil, nil, env, getAcct, nil)
	if nilLeaf.evalLeaf != nil {
		t.Fatal("newSemiDriver with nil leaf set evalLeaf non-nil")
	}
	got, err := nilLeaf.Pullback()
	if err != nil || got != nil {
		t.Errorf("nil-leaf Pullback() = (%v, %v), want (nil, nil)", got, err)
	}
}
