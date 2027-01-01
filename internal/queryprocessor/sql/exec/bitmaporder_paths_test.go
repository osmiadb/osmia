package exec

import (
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// pathRow is a row of pathsTable, as the oracle of the test reads it.
type pathRow struct {
	id, p, cents, r, w, q int64
	s                     string
	u                     *int64
}

// pathsTable returns the table public.t (id INT64, p INT64, d DECIMAL(18,
// 2), s STRING, r INT64, u Nullable(INT64), w INT64, q INT64), PRIMARY KEY
// (id), INDEX (p), INDEX (d), INDEX (s), INDEX (q), UNIQUE uq_u (u), UNIQUE
// uq_w (w), with n rows, and the rows as the oracle reads them. p is 1 for
// one row in five, d has ties, s has values of many lengths, u is NULL for
// one row in twenty, of which p is 1, and w orders the rows in the reverse
// of id. The
// projection holds the rows in Row Groups of 64 rows, apart from the rows
// of idList changed, whose d and s moved after the seal: they are marked.
func pathsTable(t *testing.T, n int64, changed []int64) (*catalog.Table, *pageTestTxn, *accesstest.Projection, []pathRow) {
	t.Helper()
	tbl := catalog.NewTable(44)
	dec, err := types.DecimalOf(18, 2)
	if err != nil {
		t.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "p", Type: types.Of(types.Int64)},
		{Name: "d", Type: dec},
		{Name: "s", Type: types.Of(types.String)},
		{Name: "r", Type: types.Of(types.Int64)},
		{Name: "u", Type: nullInt},
		{Name: "w", Type: types.Of(types.Int64)},
		{Name: "q", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3, 4, 8} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	for _, u := range []struct {
		name string
		col  catalog.ColumnID
	}{{"uq_u", 6}, {"uq_w", 7}} {
		if _, err := tbl.AddUnique(u.name, []catalog.ColumnID{u.col}); err != nil {
			t.Fatal(err)
		}
	}
	kv := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	rowOf := func(id int64, moved bool) pathRow {
		r := pathRow{id: id, p: 2 + id%3, cents: (id*7919)%9973 - 4986, r: id, w: n - id, q: id % 500}
		if id%5 == 0 {
			r.p = 1
		}
		r.s = fmt.Sprintf("%04d", id*31%1000) + strings.Repeat("y", int(id*13%180))
		if moved {
			r.cents, r.s = r.cents+7, "z"+r.s
		}
		if id%20 != 5 {
			u := id * 2
			r.u = &u
		}
		return r
	}
	encode := func(r pathRow) opt.Val[rowwrite.CheckedRow] {
		d, err := decimal.Parse(fmt.Sprintf("%d.%02d", r.cents/100, abs(r.cents%100)))
		if r.cents < 0 && r.cents > -100 {
			d, err = decimal.Parse(fmt.Sprintf("-0.%02d", -r.cents))
		}
		if err != nil {
			t.Fatal(err)
		}
		u := types.Null()
		if r.u != nil {
			u = types.Int64Value(*r.u)
		}
		row, err := codec.Encode(at, []types.Value{types.Int64Value(r.id), types.Int64Value(r.p), types.DecimalValue(d), types.StringValue(r.s), types.Int64Value(r.r), u, types.Int64Value(r.w), types.Int64Value(r.q)})
		if err != nil {
			t.Fatal(err)
		}
		return checkedRow(t, at, row.Values)
	}
	rows := make([]pathRow, n)
	for id := range n {
		rows[id] = rowOf(id, false)
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: encode(rows[id])}); err != nil {
			t.Fatal(err)
		}
	}
	setUsed(t, kv, tbl, kv.nextNum)
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, 64, colState{kv}); err != nil {
		t.Fatal(err)
	}
	for _, id := range changed {
		var old codec.KVRow
		if err := access.ScanKV(source.TransactionalScan(kv, kv), acct, at, access.Range{Key: catalog.PKKey()}, codec.Every(), nil, func(r codec.KVRow, _ int) (bool, error) {
			if r.Values()[0].AsInt64() == id {
				old = r
				return false, nil
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		rows[id] = rowOf(id, true)
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{Old: opt.Some(old), New: encode(rows[id])}); err != nil {
			t.Fatal(err)
		}
	}
	if err := proj.MarkChanged(at, keyspace.NoTenant(), colState{kv}); err != nil {
		t.Fatal(err)
	}
	return tbl, kv, proj, rows
}

func abs(n int64) int64 { return max(n, -n) }

// setUsed makes used the highest row ID that the tenant of tbl used in kv.
func setUsed(t *testing.T, kv *pageTestTxn, tbl *catalog.Table, used uint64) {
	t.Helper()
	counter, err := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	value, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: used})
	if err != nil {
		t.Fatal(err)
	}
	kv.keys[string(counter)] = value
}

// pathRun is the outcome of one statement over one transaction: its rows,
// its tokens, the peak of its working memory, its reads, and the reason of
// its error.
type pathRun struct {
	rows       []int64
	next, prev string
	peak       int64
	reads      string
	reason     string
}

// runPath runs the SELECT sql over the tables of kv and the projection proj,
// with the page of req or without pages for a size of 0, after the
// statement holds held bytes.
func runPath(t *testing.T, kv *pageTestTxn, proj *accesstest.Projection, sql string, params *bind.ParamValues, req PageRequest, held int) pathRun {
	t.Helper()
	tx := &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: proj}, reverse: map[string]*bitmap.RoaringBitmap{}}
	acct := newMemAcct(t, nil)
	if err := acct.Hold(held); err != nil {
		t.Fatal(err)
	}
	if params == nil {
		params = bind.Values()
	}
	var (
		out pathRun
		err error
	)
	if req.Size == 0 {
		var res Result
		res, err = Execute(tx, acct, planSQL(t, kv, sql, nil, false), params, &pageTestLeader{})
		out.rows = idList(res.Rows)
	} else {
		p, fp := compilePaginatedIn(t, kv.cat, sql)
		sink := &pageStreamSink{}
		req.Fingerprint = fp
		var tokens PageTokens
		tokens, err = StreamPage(Transactional(tx), acct, p, params, &pageTestLeader{}, req, sink)
		out.rows, out.next, out.prev = idList(sink.rows), tokens.Next, tokens.Prev
	}
	if err != nil {
		var e *dberr.Error
		if !errors.As(err, &e) {
			t.Fatalf("%s: %v", sql, err)
		}
		out = pathRun{reason: fmt.Sprint(e.Reason())}
	}
	out.peak, out.reads = acct.PeakMemory(), tx.record()
	return out
}

// compilePaginatedIn compiles the paginated SELECT sql over the tables of
// cat, and returns its plan and its fingerprint.
func compilePaginatedIn(t *testing.T, cat catalog.Reader, sql string) (plan.Plan, [32]byte) {
	t.Helper()
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return plan.Build(bound.Statement), QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{})
}

// pathQuery is a statement of TestOrderPathsReadAlikeWithOrWithoutTheFiles,
// with the rows that it gives in its order, the key that the top read of its
// EXPLAIN shows, and whether it reads in the order of that key.
type pathQuery struct {
	sql     string
	params  *bind.ParamValues
	keep    func(r pathRow) bool
	order   func(a, b pathRow) int
	keyType string
	ordered bool
	// limit is the ScanLimit of the pages that stop past one, or 0 for
	// 3 KiB. A WHERE whose bitmap reads more than the ScanLimit of a page
	// gives at most one row in each page.
	limit int64
}

// Each way of a scan in the order of the indexes or the keys of a table
// reads alike with and without the .cpart files of the table: CandidateTopK
// by a DECIMAL and by a STRING, whose values have many widths; a walk of
// the 0x00 entries of the order that pivots to CandidateTopK after 16
// entries; a condition that the caller checks on each row, at a cutoff past
// a small ScanLimit; an AND of a point leaf and a range, which narrows the
// rows of the point leaf by the 0x01 entries of the range when they are
// sparse; and the order of a UNIQUE constraint. Over dense and sparse
// candidates, each page gives the same rows and tokens, holds the same
// working memory, and records the same reads, and EXPLAIN shows the same
// plan. The pages give the rows of the oracle, in its order.
//
// The order of a UNIQUE constraint reads the key of the constraint only
// when no row of the scan can hold NULL in its column: w is not Nullable,
// and u IS NOT NULL or u >= 0 outside OPTIONAL leaves no NULL. The same
// condition inside OPTIONAL, which a run can omit, does not count: a run
// that omits it gives the rows whose u is NULL too.
func TestOrderPathsReadAlikeWithOrWithoutTheFiles(t *testing.T) {
	testport.SetSmallThresholds(true)
	defer testport.SetSmallThresholds(false)
	const n = 3000
	tbl, kv, proj, rows := pathsTable(t, n, []int64{10, 500, 1500, 2995})
	empty := accesstest.New()
	byID := func(a, b pathRow) int { return cmp.Compare(a.id, b.id) }
	then := func(c int, a, b pathRow, desc bool) int {
		if c != 0 {
			return c
		}
		if desc {
			return -byID(a, b)
		}
		return byID(a, b)
	}
	byU := func(a, b pathRow) int {
		switch {
		case a.u == nil && b.u == nil:
			return byID(a, b)
		case a.u == nil:
			return 1
		case b.u == nil:
			return -1
		}
		return then(cmp.Compare(*a.u, *b.u), a, b, false)
	}
	p1 := func(r pathRow) bool { return r.p == 1 }
	omitted := &bind.ParamValues{Values: []types.Value{types.Null()}, Omitted: bind.OptionalMask{1}}
	queries := []pathQuery{
		{sql: "SELECT id FROM t WHERE p = 1 ORDER BY d DESC", keep: p1, order: func(a, b pathRow) int { return then(-cmp.Compare(a.cents, b.cents), a, b, true) }, keyType: catalog.KeyTypeIndex, ordered: true},
		{sql: "SELECT id FROM t WHERE p = 1 ORDER BY d", keep: p1, order: func(a, b pathRow) int { return then(cmp.Compare(a.cents, b.cents), a, b, false) }, keyType: catalog.KeyTypeIndex, ordered: true},
		{sql: "SELECT id FROM t WHERE p = 1 ORDER BY s DESC", keep: p1, order: func(a, b pathRow) int { return then(-strings.Compare(a.s, b.s), a, b, true) }, keyType: catalog.KeyTypeIndex, ordered: true},
		{sql: "SELECT id FROM t WHERE p = 1 AND r % 3 = 0 ORDER BY d DESC", keep: func(r pathRow) bool { return r.p == 1 && r.r%3 == 0 }, order: func(a, b pathRow) int { return then(-cmp.Compare(a.cents, b.cents), a, b, true) }, keyType: catalog.KeyTypeIndex, ordered: true},
		{sql: "SELECT id FROM t WHERE p = 1 AND q > 100 ORDER BY id", keep: func(r pathRow) bool { return r.p == 1 && r.q > 100 }, order: byID, keyType: catalog.KeyTypePrimaryKey, ordered: true, limit: 64 << 10},
		{sql: "SELECT id FROM t WHERE p = 1 AND q BETWEEN 10 AND 300 ORDER BY d", keep: func(r pathRow) bool { return r.p == 1 && r.q >= 10 && r.q <= 300 }, order: func(a, b pathRow) int { return then(cmp.Compare(a.cents, b.cents), a, b, false) }, keyType: catalog.KeyTypeIndex, ordered: true, limit: 64 << 10},
		{sql: "SELECT id FROM t WHERE p = 1 ORDER BY w", keep: p1, order: func(a, b pathRow) int { return cmp.Compare(a.w, b.w) }, keyType: catalog.KeyTypeUnique, ordered: true},
		{sql: "SELECT id FROM t WHERE p = 1 ORDER BY w DESC", keep: p1, order: func(a, b pathRow) int { return -cmp.Compare(a.w, b.w) }, keyType: catalog.KeyTypeUnique, ordered: true},
		{sql: "SELECT id FROM t WHERE r > 2900 ORDER BY w", keep: func(r pathRow) bool { return r.r > 2900 }, order: func(a, b pathRow) int { return cmp.Compare(a.w, b.w) }, keyType: catalog.KeyTypeUnique, ordered: true},
		{sql: "SELECT id FROM t WHERE p = 1 AND u IS NOT NULL ORDER BY u", keep: func(r pathRow) bool { return r.p == 1 && r.u != nil }, order: byU, keyType: catalog.KeyTypeUnique, ordered: true},
		{sql: "SELECT id FROM t WHERE p = 1 AND u >= 0 ORDER BY u DESC", keep: func(r pathRow) bool { return r.p == 1 && r.u != nil }, order: func(a, b pathRow) int { return -byU(a, b) }, keyType: catalog.KeyTypeUnique, ordered: true, limit: 2 << 20},
		{sql: "SELECT id FROM t WHERE p = 1 ORDER BY u", keep: p1, order: byU},
		{sql: "SELECT id FROM t WHERE p = 1 AND OPTIONAL (u >= $m) ORDER BY u", params: omitted, keep: p1, order: byU},
		{sql: "SELECT id FROM t WHERE p = 1 AND OPTIONAL (u >= $m) ORDER BY u", params: bind.Values(types.Int64Value(0)), keep: func(r pathRow) bool { return r.p == 1 && r.u != nil }, order: byU},
	}
	pivots := testport.SceneCount("bitmap_order_stream_pivot")
	for _, used := range []uint64{n, 100 * n} {
		setUsed(t, kv, tbl, used)
		for _, q := range queries {
			var want []int64
			for _, r := range slices.SortedStableFunc(slices.Values(rows), q.order) {
				if q.keep(r) {
					want = append(want, r.id)
				}
			}
			for _, limit := range []int64{0, cmp.Or(q.limit, 3<<10)} {
				name := fmt.Sprintf("%s used=%d limit=%d", q.sql, used, limit)
				run := func(token string) pathRun {
					req := PageRequest{Size: 7, Token: token, ScanLimit: pageScanLimit(t, limit)}
					files := runPath(t, kv, proj, q.sql, q.params, req, 0)
					kvOnly := runPath(t, kv, empty, q.sql, q.params, req, 0)
					if !slices.Equal(files.rows, kvOnly.rows) || files.next != kvOnly.next || files.prev != kvOnly.prev || files.reason != kvOnly.reason {
						t.Fatalf("%s after %q gives %v (next %q, prev %q, %s) with the files, and %v (next %q, prev %q, %s) without", name, token, files.rows, files.next, files.prev, files.reason, kvOnly.rows, kvOnly.next, kvOnly.prev, kvOnly.reason)
					}
					if files.peak != kvOnly.peak {
						t.Fatalf("%s after %q holds %d bytes with the files, and %d without", name, token, files.peak, kvOnly.peak)
					}
					if files.reads != kvOnly.reads {
						t.Fatalf("%s after %q records other reads with the files:\n%s\nwithout:\n%s", name, token, files.reads, kvOnly.reads)
					}
					if files.reason != "" {
						t.Fatalf("%s after %q fails with %s", name, token, files.reason)
					}
					return files
				}
				var got []int64
				token := ""
				var page pathRun
				for range 1000 {
					page = run(token)
					got = append(got, page.rows...)
					if page.next == "" {
						break
					}
					token = page.next
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s gives %d rows in pages, want %d: %s", name, len(got), len(want), diffIDs(got, want))
				}
				var back []int64
				for prev := page.prev; prev != ""; {
					p := run(prev)
					back = append(slices.Clone(p.rows), back...)
					prev = p.prev
				}
				if len(back) > 0 && !slices.Equal(back, want[:len(back)]) {
					t.Errorf("%s gives %v back from its last page, want %v", name, back, want[:len(back)])
				}
			}
			files, kvOnly := explainPath(t, tbl, kv, proj, q.sql, q.params), explainPath(t, tbl, kv, empty, q.sql, q.params)
			if fmt.Sprint(files) != fmt.Sprint(kvOnly) {
				t.Errorf("EXPLAIN %s shows %v with the files, and %v without", q.sql, files, kvOnly)
			}
			if top := topExplainRow(files); q.keyType != "" && (top == nil || top[3].AsString() != q.keyType || !top[10].AsBool() != !q.ordered) {
				t.Errorf("EXPLAIN %s shows the top read %v, want key_type %s and key_ordered %v", q.sql, top, q.keyType, q.ordered)
			} else if q.keyType == "" && top != nil && top[10].AsBool() {
				t.Errorf("EXPLAIN %s shows the top read %v in the order of its key, want a heap page", q.sql, top)
			}
		}
	}
	if counted := testport.SceneCount("bitmap_order_candidates_small") > 0; counted && testport.SceneCount("bitmap_order_stream_pivot") == pivots {
		t.Errorf("no walk of the order pivoted to CandidateTopK")
	}
}

// explainPath returns the rows of EXPLAIN of the paginated SELECT sql.
func explainPath(t *testing.T, tbl *catalog.Table, kv *pageTestTxn, proj *accesstest.Projection, sql string, params *bind.ParamValues) [][]types.Value {
	t.Helper()
	p, fp := compilePaginated(t, tbl, "EXPLAIN "+sql, nil)
	tx := &colTestTxn{pageTestTxn: kv, proj: proj}
	if params == nil {
		params = bind.Values()
	}
	res, err := ExecutePage(tx, newMemAcct(t, nil), p, params, &pageTestLeader{}, PageRequest{Size: 7, Fingerprint: fp})
	if err != nil {
		t.Fatalf("EXPLAIN %s: %v", sql, err)
	}
	return res.Rows
}

// topExplainRow returns the row of the top read of rows of EXPLAIN: the
// row whose key_ordered is not NULL.
func topExplainRow(rows [][]types.Value) []types.Value {
	for _, r := range rows {
		if !r[10].IsNull() {
			return r
		}
	}
	return nil
}

// CandidateTopK by a STRING whose values have many widths holds the same
// working memory with and without the .cpart files of the table, so it
// fails with SIZE_LIMIT_EXCEEDED at the same limit both ways: the most
// bytes that the statement can hold before it with no failure are the same,
// and so are its rows. A scan whose caller drops rows grows its selections
// up to what the statement can still hold, so the limit depends on the
// candidates alone too.
func TestStringCandidateTopKReachesTheMemoryLimitAlike(t *testing.T) {
	testport.SetSmallThresholds(true)
	defer testport.SetSmallThresholds(false)
	const n = 3000
	tbl, kv, proj, _ := pathsTable(t, n, []int64{10, 500})
	setUsed(t, kv, tbl, 100*n)
	empty := accesstest.New()
	for _, sql := range []string{
		"SELECT id FROM t WHERE p = 1 ORDER BY s DESC LIMIT 400",
		"SELECT id FROM t WHERE p = 1 AND r % 2 = 0 ORDER BY s LIMIT 100",
	} {
		// room is the most bytes that the statement can hold before the
		// scan, with no failure over the KV Store alone.
		room := sort.Search(account.MemoryMax, func(held int) bool {
			return runPath(t, kv, empty, sql, nil, PageRequest{}, held).reason != ""
		}) - 1
		if room < 0 || room == account.MemoryMax-1 {
			t.Fatalf("%s fails with any held bytes, or with none: %d", sql, room)
		}
		for _, held := range []int{room, room + 1} {
			files := runPath(t, kv, proj, sql, nil, PageRequest{}, held)
			kvOnly := runPath(t, kv, empty, sql, nil, PageRequest{}, held)
			if files.reason != kvOnly.reason || !slices.Equal(files.rows, kvOnly.rows) {
				t.Errorf("%s after %d bytes gives %v (%q) with the files, and %v (%q) without", sql, held, files.rows, files.reason, kvOnly.rows, kvOnly.reason)
			}
			if fail := files.reason != ""; fail != (held > room) {
				t.Errorf("%s after %d bytes, with room for %d, fails: %v", sql, held, room, fail)
			}
		}
	}
}

// diffIDs describes the first place where got and want differ.
func diffIDs(got, want []int64) string {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			return fmt.Sprintf("at %d, %v, want %v", i, got[max(0, i-3):min(len(got), i+4)], want[max(0, i-3):min(len(want), i+4)])
		}
	}
	return fmt.Sprintf("the shorter ends at %d", min(len(got), len(want)))
}

// covers reports whether the reads that tx recorded hold the key key: a
// point read of it, a range read around it, or a reverse bitmap read of its
// row.
func covers(t *testing.T, tx *readsTxn, key []byte) bool {
	t.Helper()
	k := hex.EncodeToString(key)
	if slices.Contains(tx.points, k) {
		return true
	}
	for _, r := range tx.ranges {
		lo, hi, _ := strings.Cut(r, "-")
		if k >= lo && (hi == "" || k < hi) {
			return true
		}
	}
	if _, indexID, kt, rid, err := tablekey.DecodeBitmapReverseKey(key, 0); err == nil {
		prefix, err := tablekey.BitmapReversePrefix(44, indexID, kt)
		if err != nil {
			t.Fatal(err)
		}
		if rows := tx.reverse[hex.EncodeToString(prefix)]; rows != nil && rows.Contains(uint64(rid)) {
			return true
		}
	}
	return false
}

// A page that pivots from the walk of the 0x00 entries of d to
// CandidateTopK, and an AND that narrows its rows by the 0x01 entries of a
// range, record reads that hold each write that changes their rows, with and
// without the .cpart files: the 0x00 entry of the value of d of a candidate
// that the walk read, which an UPDATE of its d deletes; the 0x01 entry of d
// of a candidate that the walk did not read, which an UPDATE of its d
// writes; and the 0x01 entry of q of a row of the point leaf, which an
// UPDATE of q into the range writes. Without the pivot or the narrowing the
// scans read the 0x00 entries of the whole order or range instead.
func TestPivotAndNarrowingRecordTheReadsOfTheirRows(t *testing.T) {
	testport.SetSmallThresholds(true)
	defer testport.SetSmallThresholds(false)
	if testport.Threshold(2, 1) != 1 {
		t.Skip("the pivot needs the small thresholds of the test-only build")
	}
	const n = 3000
	tbl, kv, proj, rows := pathsTable(t, n, []int64{10, 500})
	empty := accesstest.New()
	dIndex, qIndex := tbl.Indexes[1].ID, uint64(tbl.Indexes[3].ID)
	rid := func(id int64) uint64 { return uint64(id) + 1 }
	for _, c := range []struct {
		sql  string
		used uint64
		// writes returns the keys that the writes of the case write.
		writes func(page []int64) [][]byte
	}{
		{"SELECT id FROM t WHERE p = 1 ORDER BY d", n, func(page []int64) [][]byte {
			// The first row of the page, whose value the walk read, and a
			// candidate after the page.
			first := rows[page[0]]
			d, err := decimal.Parse(fmt.Sprintf("%d.%02d", first.cents/100, abs(first.cents%100)))
			if first.cents < 0 && first.cents > -100 {
				d, err = decimal.Parse(fmt.Sprintf("-0.%02d", -first.cents))
			}
			if err != nil {
				t.Fatal(err)
			}
			hi, lo, _ := d.Unscaled(2)
			old, err := tablekey.BitmapForwardKey(44, dIndex, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int128(hi, lo)), ids.ChunkID(rid(first.id)/bitmap.ChunkBits))
			if err != nil {
				t.Fatal(err)
			}
			later, err := tablekey.BitmapReverseKey(44, dIndex, keyspace.NoTenant(), ids.RowID(rid(2995)))
			if err != nil {
				t.Fatal(err)
			}
			return [][]byte{old, later}
		}},
		{"SELECT id FROM t WHERE p = 1 AND q > 100 ORDER BY id", 100 * n, func([]int64) [][]byte {
			// The row 50 has p = 1 and q = 50.
			moved, err := tablekey.BitmapReverseKey(44, ids.IndexID(qIndex), keyspace.NoTenant(), ids.RowID(rid(50)))
			if err != nil {
				t.Fatal(err)
			}
			return [][]byte{moved}
		}},
	} {
		setUsed(t, kv, tbl, c.used)
		for _, p := range []*accesstest.Projection{proj, empty} {
			pivots := testport.SceneCount("bitmap_order_stream_pivot")
			tx := &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: p}, reverse: map[string]*bitmap.RoaringBitmap{}}
			plan, fp := compilePaginated(t, tbl, c.sql, nil)
			sink := &pageStreamSink{}
			if _, err := StreamPage(Transactional(tx), newMemAcct(t, nil), plan, bind.Values(), &pageTestLeader{}, PageRequest{Size: 7, Fingerprint: fp}, sink); err != nil {
				t.Fatal(err)
			}
			page := idList(sink.rows)
			if len(page) != 7 {
				t.Fatalf("%s gives %v", c.sql, page)
			}
			if c.used == n && testport.SceneCount("bitmap_order_stream_pivot") == pivots {
				t.Errorf("%s did not pivot", c.sql)
			}
			for _, key := range c.writes(page) {
				if !covers(t, tx, key) {
					t.Errorf("%s records no read of the key %x that a write changes:\n%s", c.sql, key, tx.record())
				}
			}
		}
	}
}

// A page in the order of a UNIQUE constraint that ends at the last row of
// WHERE has no next page, though entries that WHERE leaves out follow it:
// the entries of NULL, or of rows out of the bitmaps of WHERE. A range of the column of
// the constraint in the top-level AND of WHERE bounds the entries that the
// scan reads, with and without the .cpart files.
func TestUniqueOrderPagesEndAtTheLastRowOfWhere(t *testing.T) {
	const n = 3000
	_, kv, proj, rows := pathsTable(t, n, nil)
	for _, c := range []struct {
		sql  string
		size int
		keep func(r pathRow) bool
	}{
		// 450 rows, with the 150 entries of NULL after them.
		{"SELECT id FROM t WHERE p = 1 AND u IS NOT NULL ORDER BY u", 15, func(r pathRow) bool { return r.p == 1 && r.u != nil }},
		// 30 rows, with the 100 entries of the rows 99 to 0, out of WHERE,
		// after them.
		{"SELECT id FROM t WHERE q BETWEEN 100 AND 104 ORDER BY w", 10, func(r pathRow) bool { return r.q >= 100 && r.q <= 104 }},
	} {
		want := 0
		for _, r := range rows {
			if c.keep(r) {
				want++
			}
		}
		if want%c.size != 0 {
			t.Fatalf("%s has %d rows, which do not fill pages of %d rows", c.sql, want, c.size)
		}
		for _, p := range []*accesstest.Projection{proj, accesstest.New()} {
			token := ""
			for page := 0; ; page++ {
				run := runPath(t, kv, p, c.sql, nil, PageRequest{Size: uint32(c.size), Token: token}, 0)
				if run.reason != "" || len(run.rows) != c.size {
					t.Fatalf("%s gives %d rows (%s) in the page %d, want %d", c.sql, len(run.rows), run.reason, page, c.size)
				}
				if token = run.next; token == "" {
					if (page+1)*c.size != want {
						t.Fatalf("%s ends after %d pages, want %d", c.sql, page+1, want/c.size)
					}
					break
				}
			}
		}
	}

	// The rows of u >= 5900 are the 48 rows from 2950, apart from 2965 and
	// 2985, whose u is NULL.
	const sql = "SELECT id FROM t WHERE p = 1 AND u >= 5900 ORDER BY u"
	for _, p := range []*accesstest.Projection{proj, accesstest.New()} {
		kv.ranged = map[keys.Kind]int{}
		run := runPath(t, kv, p, sql, nil, PageRequest{Size: 100}, 0)
		read := kv.ranged[keys.UniqueEntry]
		kv.ranged = nil
		if want := []int64{2950, 2955, 2960, 2970, 2975, 2980, 2990, 2995}; !slices.Equal(run.rows, want) || run.next != "" {
			t.Fatalf("%s gives %v (next %q), want %v and no next page", sql, run.rows, run.next, want)
		}
		if read > 48 {
			t.Errorf("%s reads %d entries of uq_u, want at most the 48 entries of u >= 5900", sql, read)
		}
	}
}

// budgetTxn is a readsTxn whose record of the reads holds at most budget
// bytes, as the record of a transaction does: a read that would grow it
// past budget fails with TX_TOO_LARGE. charges holds the size of each read
// in its order, and kinds its kind: 'k' for a key, 'r' for a range, and
// 'v' for a reverse bitmap read.
type budgetTxn struct {
	*readsTxn
	budget, used int64
	charges      []int64
	kinds        []byte
}

func (b *budgetTxn) charge(kind byte, n int64) error {
	if b.used+n > b.budget {
		return dberr.New(reasons.TxTooLarge, fmt.Sprintf("the record of the reads reaches %d bytes, over the limit of %d bytes", b.used+n, b.budget))
	}
	b.used += n
	b.charges, b.kinds = append(b.charges, n), append(b.kinds, kind)
	return nil
}

func (b *budgetTxn) RemainingReadRecord() int64 { return b.budget - b.used }

func (b *budgetTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if err := b.RecordReadKey(src, key); err != nil {
		return nil, false, err
	}
	return b.colTestTxn.Get(src, key)
}

func (b *budgetTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := b.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return b.colTestTxn.Scan(src, lower, upper, fn)
}

func (b *budgetTxn) RecordReadKey(src catalog.ReadSource, key []byte) error {
	if err := b.charge('k', account.KeyReadSize(key)); err != nil {
		return err
	}
	return b.readsTxn.RecordReadKey(src, key)
}

func (b *budgetTxn) RecordReadRange(src catalog.ReadSource, lower, upper []byte) error {
	if err := b.charge('r', account.RangeReadSize(lower, upper)); err != nil {
		return err
	}
	return b.readsTxn.RecordReadRange(src, lower, upper)
}

func (b *budgetTxn) RecordReadReverseBitmap(src catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error {
	prefix, err := tablekey.BitmapReversePrefix(tableID, indexID, kt)
	if err != nil {
		return err
	}
	enc := rows.Clone()
	enc.RunOptimize()
	if err := b.charge('v', account.ReverseBitmapReadSize(prefix, enc.EncodedLen())); err != nil {
		return err
	}
	return b.readsTxn.RecordReadReverseBitmap(src, tableID, indexID, kt, rows)
}

// A walk of the 0x00 entries of d pivots to CandidateTopK only when the
// transaction can still record both the span that the walk read and the
// reverse bitmap read of the rest of the candidates. With room for less
// than both, though for the reverse read alone, the page goes on with the
// walk and gives the same rows, with and without the .cpart files.
func TestPivotFitsTheSpanOfTheWalkInTheRecord(t *testing.T) {
	testport.SetSmallThresholds(true)
	defer testport.SetSmallThresholds(false)
	if testport.Threshold(2, 1) != 1 {
		t.Skip("the pivot needs the small thresholds of the test-only build")
	}
	const n = 3000
	tbl, kv, proj, _ := pathsTable(t, n, []int64{10, 500})
	setUsed(t, kv, tbl, n)
	const sql = "SELECT id FROM t WHERE p = 1 ORDER BY d"
	for _, p := range []*accesstest.Projection{proj, accesstest.New()} {
		run := func(budget int64) (tx *budgetTxn, rows []int64, pivoted bool, err error) {
			tx = &budgetTxn{readsTxn: &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: p}, reverse: map[string]*bitmap.RoaringBitmap{}}, budget: budget}
			pivots := testport.SceneCount("bitmap_order_stream_pivot")
			plan, fp := compilePaginated(t, tbl, sql, nil)
			sink := &pageStreamSink{}
			_, err = StreamPage(Transactional(tx), newMemAcct(t, nil), plan, bind.Values(), &pageTestLeader{}, PageRequest{Size: 7, Fingerprint: fp}, sink)
			return tx, idList(sink.rows), testport.SceneCount("bitmap_order_stream_pivot") > pivots, err
		}
		free, want, pivoted, err := run(math.MaxInt64)
		if err != nil || !pivoted {
			t.Fatalf("%s gives %v and pivots: %v, want no error and a pivot", sql, err, pivoted)
		}
		// The walk records its span, and CandidateTopK then records the
		// reverse bitmap read of the rest of the candidates.
		at := slices.Index(free.kinds, 'v')
		if at < 1 || free.kinds[at-1] != 'r' {
			t.Fatalf("%s records the reads %q, want the span of the walk before the reverse read", sql, free.kinds)
		}
		var before int64
		for _, c := range free.charges[:at-1] {
			before += c
		}
		span, reverse := free.charges[at-1], free.charges[at]
		_, got, pivoted, err := run(before + span + reverse - 1)
		if err != nil || pivoted || !slices.Equal(got, want) {
			t.Errorf("%s with room for %d bytes after the walk, for a span of %d bytes and a reverse read of %d bytes, gives %v (%v) and pivots: %v, want %v with no pivot", sql, span+reverse-1, span, reverse, got, err, pivoted, want)
		}
	}
}

// linkedRow is a row of the table items of linkedTables, as the oracle of
// the test reads it, with the flag of its target.
type linkedRow struct {
	id, p, d, r int64
	flag        bool
}

// linkedTables returns the tables targets (id INT64, flag INT64), PRIMARY
// KEY (id), INDEX (flag), with the rows 1 to 500, whose flag is 0 for one
// row in five, and items (id INT64, p INT64, d INT64, r INT64, tid INT64,
// pad STRING), PRIMARY KEY (id), INDEX (p), INDEX (d), INDEX (tid), LINK
// tgt (tid) to targets, with n rows. p is 1 for one row in five, d has
// ties, r is the id, tid is a target, and pad has many lengths. The
// projection holds the rows of items in Row Groups of 64 rows, apart from
// the rows of idList changed, whose d moved after the seal: they are marked.
// It also returns the rows of items as the oracle reads them.
func linkedTables(t *testing.T, n int64, changed []int64) (*catalog.Table, *pageTestTxn, *accesstest.Projection, []linkedRow) {
	t.Helper()
	i64 := types.Of(types.Int64)
	targets := catalog.NewTable(45)
	for _, name := range []string{"id", "flag"} {
		if _, err := targets.AddColumn(name, i64); err != nil {
			t.Fatal(err)
		}
	}
	if err := targets.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := targets.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	items := catalog.NewTable(46)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "p", Type: i64},
		{Name: "d", Type: i64},
		{Name: "r", Type: i64},
		{Name: "tid", Type: i64},
		{Name: "pad", Type: types.Of(types.String)},
	} {
		if _, err := items.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3, 5} {
		if _, err := items.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := items.AddLink(catalog.Link{Name: "tgt", Columns: []catalog.ColumnID{5}, TargetTable: targets.ID, TargetSchema: "public", TargetName: "targets", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	kv := newPageTestTxn(newMultiCatalog(namedTable{"targets", targets}, namedTable{"items", items}))
	at := codec.Prepare(catalog.TableRef{Def: targets, Name: "public.targets"})
	it := codec.Prepare(catalog.TableRef{Def: items, Name: "public.items"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	for id := int64(1); id <= 500; id++ {
		flag := int64(1)
		if id%5 == 0 {
			flag = 0
		}
		row, err := codec.Encode(at, []types.Value{types.Int64Value(id), types.Int64Value(flag)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	encode := func(r linkedRow) opt.Val[rowwrite.CheckedRow] {
		row, err := codec.Encode(it, []types.Value{types.Int64Value(r.id), types.Int64Value(r.p), types.Int64Value(r.d), types.Int64Value(r.r), types.Int64Value(r.id%500 + 1), types.StringValue(strings.Repeat("y", int(r.id*13%180)))})
		if err != nil {
			t.Fatal(err)
		}
		return checkedRow(t, it, row.Values)
	}
	rows := make([]linkedRow, n)
	for id := range n {
		rows[id] = linkedRow{id: id, p: 2 + id%3, d: id * 37 % 400, r: id, flag: (id%500+1)%5 != 0}
		if id%5 == 0 {
			rows[id].p = 1
		}
		if err := rowwrite.Apply(kv, acct, &it, "VALUES", rowwrite.Change{New: encode(rows[id])}); err != nil {
			t.Fatal(err)
		}
	}
	setUsed(t, kv, items, kv.nextNum)
	proj := accesstest.New()
	if err := proj.Seal(it, keyspace.NoTenant(), kv.nextNum, 64, colState{kv}); err != nil {
		t.Fatal(err)
	}
	for _, id := range changed {
		var old codec.KVRow
		if err := access.ScanKV(source.TransactionalScan(kv, kv), acct, it, access.Range{Key: catalog.PKKey()}, codec.Every(), nil, func(r codec.KVRow, _ int) (bool, error) {
			if r.Values()[0].AsInt64() == id {
				old = r
				return false, nil
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		rows[id].d = 400 + id%7
		if err := rowwrite.Apply(kv, acct, &it, "VALUES", rowwrite.Change{Old: opt.Some(old), New: encode(rows[id])}); err != nil {
			t.Fatal(err)
		}
	}
	if err := proj.MarkChanged(it, keyspace.NoTenant(), colState{kv}); err != nil {
		t.Fatal(err)
	}
	return items, kv, proj, rows
}

// A scan in the order of an index whose rows pass a condition that the
// caller checks and a link to another table reads alike with and without
// the .cpart files of the table: over dense and sparse candidates, and with
// cutoffs past a small ScanLimit, each page gives the same rows and tokens,
// holds the same working memory, and records the same reads, and the pages
// give the rows of the oracle. A scan with a LIMIT fails with
// SIZE_LIMIT_EXCEEDED at the same limit both ways.
func TestResidualAndLinkScansReadAlikeWithOrWithoutTheFiles(t *testing.T) {
	testport.SetSmallThresholds(true)
	defer testport.SetSmallThresholds(false)
	const n = 1500
	items, kv, proj, rows := linkedTables(t, n, []int64{10, 500, 1495})
	empty := accesstest.New()
	keep := func(r linkedRow) bool { return r.p == 1 && r.r%3 == 0 && r.flag }
	sparse, pivots := testport.SceneCount("bitmap_order_candidates_sparse"), testport.SceneCount("bitmap_order_stream_pivot")
	for _, q := range []struct {
		sql  string
		desc bool
	}{
		{"SELECT i.id FROM items AS i WHERE i.p = 1 AND i.r % 3 = 0 AND i.tgt.flag = 1 ORDER BY i.d DESC", true},
		{"SELECT i.id FROM items AS i WHERE i.p = 1 AND i.r % 3 = 0 AND i.tgt.flag = 1 ORDER BY i.d", false},
	} {
		order := func(a, b linkedRow) int {
			c := cmp.Or(cmp.Compare(a.d, b.d), cmp.Compare(a.id, b.id))
			if q.desc {
				return -c
			}
			return c
		}
		var want []int64
		for _, r := range slices.SortedFunc(slices.Values(rows), order) {
			if keep(r) {
				want = append(want, r.id)
			}
		}
		dOf := func(idList []int64) []int64 {
			ds := make([]int64, len(idList))
			for i, id := range idList {
				ds[i] = rows[id].d
			}
			return ds
		}
		for _, used := range []uint64{kv.nextNum, 100 * kv.nextNum} {
			setUsed(t, kv, items, used)
			for _, limit := range []int64{0, 2 << 10} {
				name := fmt.Sprintf("%s used=%d limit=%d", q.sql, used, limit)
				run := func(token string) pathRun {
					req := PageRequest{Size: 7, Token: token, ScanLimit: pageScanLimit(t, limit)}
					files := runPath(t, kv, proj, q.sql, nil, req, 0)
					kvOnly := runPath(t, kv, empty, q.sql, nil, req, 0)
					if !slices.Equal(files.rows, kvOnly.rows) || files.next != kvOnly.next || files.prev != kvOnly.prev || files.reason != kvOnly.reason {
						t.Fatalf("%s after %q gives %v (next %q, prev %q, %s) with the files, and %v (next %q, prev %q, %s) without", name, token, files.rows, files.next, files.prev, files.reason, kvOnly.rows, kvOnly.next, kvOnly.prev, kvOnly.reason)
					}
					if files.peak != kvOnly.peak {
						t.Fatalf("%s after %q holds %d bytes with the files, and %d without", name, token, files.peak, kvOnly.peak)
					}
					if files.reads != kvOnly.reads {
						t.Fatalf("%s after %q records other reads with the files:\n%s\nwithout:\n%s", name, token, files.reads, kvOnly.reads)
					}
					if files.reason != "" {
						t.Fatalf("%s after %q fails with %s", name, token, files.reason)
					}
					return files
				}
				var got []int64
				token, pages := "", 0
				var page pathRun
				for ; pages < 1000; pages++ {
					page = run(token)
					got = append(got, page.rows...)
					if page.next == "" {
						break
					}
					token = page.next
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s gives %d rows in pages, want %d: %s", name, len(got), len(want), diffIDs(got, want))
				}
				if limit > 0 && pages <= (len(want)+6)/7 {
					t.Errorf("%s gives its rows in %d pages, want more pages, which the ScanLimit cuts off", name, pages+1)
				}
				var back []int64
				for prev := page.prev; prev != ""; {
					p := run(prev)
					back = append(slices.Clone(p.rows), back...)
					prev = p.prev
				}
				if len(back) > 0 && !slices.Equal(back, want[:len(back)]) {
					t.Errorf("%s gives %v back from its last page, want %v", name, back, want[:len(back)])
				}
			}

			// room is the most bytes that the statement can hold before
			// the scan, with no failure over the KV Store alone.
			sql := q.sql + " LIMIT 20"
			room := sort.Search(account.MemoryMax, func(held int) bool {
				return runPath(t, kv, empty, sql, nil, PageRequest{}, held).reason != ""
			}) - 1
			if room < 0 || room == account.MemoryMax-1 {
				t.Fatalf("%s fails with any held bytes, or with none: %d", sql, room)
			}
			for _, held := range []int{room, room + 1} {
				files := runPath(t, kv, proj, sql, nil, PageRequest{}, held)
				kvOnly := runPath(t, kv, empty, sql, nil, PageRequest{}, held)
				if files.reason != kvOnly.reason || !slices.Equal(files.rows, kvOnly.rows) || files.peak != kvOnly.peak {
					t.Errorf("%s after %d bytes gives %v (%q, %d bytes at the peak) with the files, and %v (%q, %d bytes) without", sql, held, files.rows, files.reason, files.peak, kvOnly.rows, kvOnly.reason, kvOnly.peak)
				}
				if fail := files.reason != ""; fail != (held > room) {
					t.Errorf("%s after %d bytes, with room for %d, fails: %v", sql, held, room, fail)
				}
				// A statement with no pages orders the rows of a value of d
				// in no promised order: the values of d are the oracle's.
				if held == room && (!slices.Equal(dOf(files.rows), dOf(want[:20])) || files.reads != kvOnly.reads) {
					t.Errorf("%s gives %v with the files, want the values of d of %v, and records the reads alike: %v", sql, files.rows, want[:20], files.reads == kvOnly.reads)
				}
			}
		}
	}
	if testport.Threshold(2, 1) == 1 && (testport.SceneCount("bitmap_order_candidates_sparse") == sparse || testport.SceneCount("bitmap_order_stream_pivot") == pivots) {
		t.Errorf("no scan took CandidateTopK for sparse candidates, or no walk pivoted to it")
	}
}
