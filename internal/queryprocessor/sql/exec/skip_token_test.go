package exec

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// A token that skips a value of the first item of ORDER BY resumes past the
// whole group of the value, or before it when it is inclusive, so that the
// page gives the group. A heap page reads such a token as the scans do, in
// both directions.
func TestAHeapPageReadsATokenThatSkipsAValueAtTheEdgeOfItsGroup(t *testing.T) {
	tbl := makePageTestTable(t)
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	tx := newPageTestTxn(oneTable{t: tbl})
	acct := newMemAcct(t, nil)
	for id, v := range map[int64]int64{1: 10, 2: 20, 3: 20, 4: 30} {
		row, err := codec.Encode(at, []types.Value{types.Int64Value(id), types.Int64Value(v), types.StringValue("")})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	p, fp := compilePaginated(t, tbl, "SELECT id FROM t ORDER BY v", nil)
	for _, c := range []struct {
		isPrev, inclusive bool
		want              []int64
	}{
		{false, false, []int64{4}},
		{false, true, []int64{2, 3, 4}},
		{true, false, []int64{1}},
		{true, true, []int64{1, 2, 3}},
	} {
		sink := &pageStreamSink{}
		tok := encodeSkipPageToken(c.isPrev, c.inclusive, fp, types.Int64Value(20))
		if _, err := StreamPage(Transactional(tx), newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: 5, Token: tok, Fingerprint: fp}, sink); err != nil {
			t.Fatal(err)
		}
		if got := idList(sink.rows); !slices.Equal(got, c.want) {
			t.Errorf("the page of a token that skips 20 (back %v, inclusive %v) = %v, want %v", c.isPrev, c.inclusive, got, c.want)
		}
	}
}

// A page in the order of the column of the target of a link can stop past
// ScanLimit after it passes the rest of a value group, and give a token that
// skips the value. A page with no row that reads from that token gives a
// token back at the same place, which gives the rows of the group: from each
// page, the pages back give the rows before it, and from each page back, the
// pages forward give the rows after it, in both orders of the value.
func TestAPageWithNoRowAfterASkippedValueGoesBackOverItsGroup(t *testing.T) {
	_, kv, proj, _ := linkedTables(t, 200, nil)
	walk := func(sql, token string, limit int64, back bool) (pages [][]int64, reverse []string) {
		for i := 0; i == 0 || token != ""; i++ {
			if i > 200 {
				t.Fatalf("%s limit=%d: no last page after %d pages", sql, limit, i)
			}
			p := runPath(t, kv, proj, sql, nil, PageRequest{Size: 3, Token: token, ScanLimit: pageScanLimit(t, limit)}, 0)
			if p.reason != "" {
				t.Fatalf("%s limit=%d: a page fails with %s", sql, limit, p.reason)
			}
			pages = append(pages, p.rows)
			if back {
				token, reverse = p.prev, append(reverse, p.next)
			} else {
				token, reverse = p.next, append(reverse, p.prev)
			}
		}
		return pages, reverse
	}
	flat := func(pages [][]int64) []int64 { return slices.Concat(pages...) }
	for _, sql := range []string{
		"SELECT s.id FROM items AS s WHERE s.p = 1 AND s.tgt.flag IS NOT DISTINCT FROM 1 ORDER BY s.tgt.flag DESC",
		"SELECT s.id FROM items AS s WHERE s.p = 1 AND s.tgt.flag IS NOT DISTINCT FROM 1 ORDER BY s.tgt.flag",
	} {
		for _, limit := range []int64{2400, 2517} {
			fwd, prevs := walk(sql, "", limit, false)
			all := flat(fwd)
			for i, prev := range prevs {
				if prev == "" {
					continue
				}
				back, _ := walk(sql, prev, limit, true)
				slices.Reverse(back)
				if got, want := flat(back), flat(fwd[:i]); !slices.Equal(got, want) {
					t.Errorf("%s limit=%d: back from the page %d of %d rows gives %v, want %v", sql, limit, i, len(fwd[i]), got, want)
				}
			}
			back, nexts := walk(sql, prevs[len(prevs)-1], limit, true)
			after := len(fwd[len(fwd)-1])
			for i, next := range nexts {
				after += len(back[i])
				if next == "" {
					continue
				}
				ahead, _ := walk(sql, next, limit, false)
				if got, want := flat(ahead), all[len(all)-after+len(back[i]):]; !slices.Equal(got, want) {
					t.Errorf("%s limit=%d: forward from the page %d back of %d rows gives %v, want %v", sql, limit, i, len(back[i]), got, want)
				}
			}
		}
	}
}
