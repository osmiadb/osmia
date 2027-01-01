package exec

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// orderKeyRow is a row of orderKeyTable.
type orderKeyRow struct {
	id     string
	u, p   int64
	padLen int
}

// orderKeyTable returns the table public.t (id STRING, u INT64, p INT64,
// pad STRING), PRIMARY KEY (id), UNIQUE uq_u (u), with the rows rows. The
// pad of a row is padLen bytes of 'x'.
func orderKeyTable(t *testing.T, rows []orderKeyRow) *pageTestTxn {
	t.Helper()
	tbl := catalog.NewTable(45)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.String)},
		{Name: "u", Type: types.Of(types.Int64)},
		{Name: "p", Type: types.Of(types.Int64)},
		{Name: "pad", Type: types.Of(types.String)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("uq_u", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	kv := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := newMemAcct(t, nil)
	for _, r := range rows {
		row, err := codec.Encode(at, []types.Value{types.StringValue(r.id), types.Int64Value(r.u), types.Int64Value(r.p), types.StringValue(strings.Repeat("x", r.padLen))})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	setUsed(t, kv, tbl, kv.nextNum)
	return kv
}

// orderKeyRun is the result of a page of runOrderKeyPage.
type orderKeyRun struct {
	us         []int64
	next, prev string
	reason     reasons.Error
	limit      string
	peak       uint64
}

// runOrderKeyPage runs the page of req of the paginated SELECT sql, whose
// first item is u, over kv.
func runOrderKeyPage(t *testing.T, kv *pageTestTxn, sql string, req PageRequest) (plan.Plan, orderKeyRun) {
	t.Helper()
	p, fp := compilePaginatedIn(t, kv.cat, sql)
	req.Fingerprint = fp
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	sink := &pageStreamSink{}
	tokens, err := StreamPage(Transactional(kv), acct, p, bind.Values(), &pageTestLeader{}, req, sink)
	out := orderKeyRun{us: idList(sink.rows), next: tokens.Next, prev: tokens.Prev, peak: acct.MaxPageOrderKeyBytes()}
	if err != nil {
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			t.Fatalf("%s: %v", sql, err)
		}
		out.reason = e.Reason()
		out.limit, _ = e.Value(reasons.MetadataLimit)
	}
	return p, out
}

// The ORDER BY key of each row of a page on which WHERE holds is at most
// account.PageOrderKeyMax bytes: the size of the values of the completed
// ORDER BY in working memory. A column and an expression count their
// whole value, and the primary key that completes the order counts too.
// A key of the limit passes, and is the peak of the statement. A key one
// byte larger fails with SIZE_LIMIT_EXCEEDED, limit page_order_key, in a
// heap page and in a page in the order of a key, which has no byte to
// spare: its repeated items of the primary key grow by 16 bytes.
func TestThePageOrderKeyOfARowOfWhereIsAtMostTheLimit(t *testing.T) {
	const slot = account.ValueSlotBytes
	// The key of "ORDER BY pad" is pad and then id ("a").
	padAtLimit := account.PageOrderKeyMax - slot - (slot + 1)
	// The key of "ORDER BY u, id, ..., id" with 16 items of id.
	idAtLimit := (account.PageOrderKeyMax-slot)/16 - slot
	for _, c := range []struct {
		name     string
		sql      string
		row      orderKeyRow
		keyOrder bool
		over     bool
	}{
		{"column at the limit", "SELECT u FROM t WHERE p = 1 ORDER BY pad", orderKeyRow{"a", 1, 1, padAtLimit}, false, false},
		{"column over the limit", "SELECT u FROM t WHERE p = 1 ORDER BY pad", orderKeyRow{"a", 1, 1, padAtLimit + 1}, false, true},
		{"expression at the limit", "SELECT u FROM t WHERE p = 1 ORDER BY pad || 'z'", orderKeyRow{"a", 1, 1, padAtLimit - 1}, false, false},
		{"expression over the limit", "SELECT u FROM t WHERE p = 1 ORDER BY pad || 'z'", orderKeyRow{"a", 1, 1, padAtLimit}, false, true},
		{"key at the limit", "SELECT u FROM t WHERE p = 1 ORDER BY u" + strings.Repeat(", id", 16), orderKeyRow{strings.Repeat("y", idAtLimit), 1, 1, 0}, true, false},
		{"key over the limit", "SELECT u FROM t WHERE p = 1 ORDER BY u" + strings.Repeat(", id", 16), orderKeyRow{strings.Repeat("y", idAtLimit+1), 1, 1, 0}, true, true},
	} {
		kv := orderKeyTable(t, []orderKeyRow{c.row})
		p, run := runOrderKeyPage(t, kv, c.sql, PageRequest{Size: 2})
		if keyOrder := p.(*plan.Select).Page.KeyOrder != plan.NoKeyOrder; keyOrder != c.keyOrder {
			t.Fatalf("%s: %s reads in the order of a key: %v, want %v", c.name, c.sql, keyOrder, c.keyOrder)
		}
		if c.over {
			if run.reason != reasons.SizeLimitExceeded || run.limit != "page_order_key" {
				t.Errorf("%s: %s fails with %v (limit %q), want SIZE_LIMIT_EXCEEDED (page_order_key)", c.name, c.sql, run.reason, run.limit)
			}
			continue
		}
		if run.reason != (reasons.Error{}) || len(run.us) != 1 {
			t.Errorf("%s: %s gives %v and fails with %v, want the row", c.name, c.sql, run.us, run.reason)
		}
		if run.peak != account.PageOrderKeyMax {
			t.Errorf("%s: %s records the peak key %d, want %d", c.name, c.sql, run.peak, account.PageOrderKeyMax)
		}
	}
}

// A page in the order of a key that stops past ScanLimit right after a row
// that WHERE excludes holds the values of ORDER BY on that row in its token,
// as large as they are. WHERE excludes the row from the statement, so the
// size of its key fails nothing: the page gives no row and a token, and the
// pages after it, forward and back, give the rows of WHERE.
func TestARowThatWhereExcludesFailsNoPageByItsOrderKey(t *testing.T) {
	big := strings.Repeat("y", 4000)
	kv := orderKeyTable(t, []orderKeyRow{
		{big, 1, 0, 0},
		{"b", 2, 1, 0},
		{big + "z", 3, 0, 0},
		{"d", 4, 1, 0},
	})
	sql := "SELECT u FROM t WHERE p = 1 ORDER BY u" + strings.Repeat(", id", 17)
	first, run := runOrderKeyPage(t, kv, sql, PageRequest{Size: 1, ScanLimit: pageScanLimit(t, 1)})
	if first.(*plan.Select).Page.KeyOrder == plan.NoKeyOrder {
		t.Fatalf("%s reads in no order of a key", sql)
	}
	if run.reason != (reasons.Error{}) || len(run.us) != 0 || run.next == "" {
		t.Fatalf("the first page gives %v, the next token %q, and fails with %v, want no row and a token", run.us, run.next, run.reason)
	}
	if run.peak != 0 {
		t.Errorf("the first page with only a WHERE-excluded row recorded MaxPageOrderKeyBytes()=%d, want 0", run.peak)
	}
	if over := account.ValueSlotBytes + 17*(account.ValueSlotBytes+len(big)); over <= account.PageOrderKeyMax {
		t.Fatalf("the key of the row that WHERE excludes is %d bytes, want more than the limit", over)
	}
	var got []int64
	var last orderKeyRun
	var maxMatchedPeak uint64
	for token, i := run.next, 0; token != ""; i++ {
		if i > 10 {
			t.Fatalf("no last page after %d pages", i)
		}
		_, last = runOrderKeyPage(t, kv, sql, PageRequest{Size: 1, Token: token, ScanLimit: pageScanLimit(t, 1)})
		if last.reason != (reasons.Error{}) {
			t.Fatalf("the page after %d tokens fails with %v", i+1, last.reason)
		}
		maxMatchedPeak = max(maxMatchedPeak, last.peak)
		got = append(got, last.us...)
		token = last.next
	}
	if fmt.Sprint(got) != "[2 4]" {
		t.Fatalf("the pages give %v, want [2 4]", got)
	}
	wantMatchedPeak := uint64(account.ValueSlotBytes + 17*(account.ValueSlotBytes+len("b")))
	if maxMatchedPeak != wantMatchedPeak {
		t.Errorf("matching pages recorded peak %d, want %d", maxMatchedPeak, wantMatchedPeak)
	}
	var back []int64
	for token, i := last.prev, 0; token != ""; i++ {
		if i > 10 {
			t.Fatalf("no first page back after %d pages", i)
		}
		_, p := runOrderKeyPage(t, kv, sql, PageRequest{Size: 1, Token: token, ScanLimit: pageScanLimit(t, 1)})
		if p.reason != (reasons.Error{}) {
			t.Fatalf("the page back after %d tokens fails with %v", i+1, p.reason)
		}
		back = append(p.us, back...)
		token = p.prev
	}
	if fmt.Sprint(back) != "[2]" {
		t.Fatalf("the pages back from the last page give %v, want [2]", back)
	}
}
