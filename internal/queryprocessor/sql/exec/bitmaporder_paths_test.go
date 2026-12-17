package exec

import (
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"google.golang.org/protobuf/proto"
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
// of ids changed, whose d and s moved after the seal: they are marked.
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
	at := access.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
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
	encode := func(r pathRow) *access.Row {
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
		row, err := access.Encode(at, []types.Value{types.Int64Value(r.id), types.Int64Value(r.p), types.DecimalValue(d), types.StringValue(r.s), types.Int64Value(r.r), u, types.Int64Value(r.w), types.Int64Value(r.q)})
		if err != nil {
			t.Fatal(err)
		}
		return &row
	}
	rows := make([]pathRow, n)
	for id := range n {
		rows[id] = rowOf(id, false)
		if err := access.ApplyBitmap(kv, acct, &at, "VALUES", access.Change{New: encode(rows[id])}); err != nil {
			t.Fatal(err)
		}
	}
	setUsed(t, kv, tbl, kv.nextNum)
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, 64, colState{kv}); err != nil {
		t.Fatal(err)
	}
	for _, id := range changed {
		var old access.Row
		if err := access.Scan(kv, acct, at, access.Range{Key: catalog.Key{Kind: catalog.PrimaryKeyKind}}, nil, nil, func(r access.Row, _ int) (bool, error) {
			if r.Values[0].AsInt64() == id {
				old = r
				return false, nil
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		rows[id] = rowOf(id, true)
		if err := access.ApplyBitmap(kv, acct, &at, "VALUES", access.Change{Old: &old, New: encode(rows[id])}); err != nil {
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
	counter, err := keyspace.RowIdCounterKey(uint64(tbl.ID), keyspace.NoTenant())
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

// runPath runs the SELECT sql over the table tbl and the projection proj,
// with the page of req or without pages for a size of 0, after the
// statement holds held bytes.
func runPath(t *testing.T, tbl *catalog.Table, kv *pageTestTxn, proj *accesstest.Projection, sql string, params *bind.ParamValues, req PageRequest, held int) pathRun {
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
		out.rows = ids(res.Rows)
	} else {
		p, fp := compilePaginated(t, tbl, sql, nil)
		sink := &pageStreamSink{}
		req.Fingerprint = fp
		var tokens PageTokens
		tokens, err = StreamPage(tx, acct, p, params, &pageTestLeader{}, req, sink)
		out.rows, out.next, out.prev = ids(sink.rows), tokens.Next, tokens.Prev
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
					req := PageRequest{Size: 7, Token: token, ScanLimit: limit}
					files := runPath(t, tbl, kv, proj, q.sql, q.params, req, 0)
					kvOnly := runPath(t, tbl, kv, empty, q.sql, q.params, req, 0)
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
			if top := topExplainRow(files); q.keyType != "" && (top == nil || top[3].AsString() != q.keyType || !top[9].AsBool() != !q.ordered) {
				t.Errorf("EXPLAIN %s shows the top read %v, want key_type %s and key_ordered %v", q.sql, top, q.keyType, q.ordered)
			} else if q.keyType == "" && top != nil && top[9].AsBool() {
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
		if !r[9].IsNull() {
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
			return runPath(t, tbl, kv, empty, sql, nil, PageRequest{}, held).reason != ""
		}) - 1
		if room < 0 || room == account.MemoryMax-1 {
			t.Fatalf("%s fails with any held bytes, or with none: %d", sql, room)
		}
		for _, held := range []int{room, room + 1} {
			files := runPath(t, tbl, kv, proj, sql, nil, PageRequest{}, held)
			kvOnly := runPath(t, tbl, kv, empty, sql, nil, PageRequest{}, held)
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
	if _, indexID, kt, rid, err := keyspace.DecodeBitmapReverseKey(key, 0); err == nil {
		prefix, err := keyspace.BitmapReversePrefix(44, indexID, kt)
		if err != nil {
			t.Fatal(err)
		}
		if rows := tx.reverse[hex.EncodeToString(prefix)]; rows != nil && rows.Contains(rid) {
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
	dIndex, qIndex := uint64(tbl.Indexes[1].ID), uint64(tbl.Indexes[3].ID)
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
			old, err := keyspace.BitmapForwardKey(44, dIndex, keyspace.NoTenant(), keyspace.BitmapOf(keyspace.Int128(hi, lo)), rid(first.id)/bitmap.ChunkBits)
			if err != nil {
				t.Fatal(err)
			}
			later, err := keyspace.BitmapReverseKey(44, dIndex, keyspace.NoTenant(), rid(2995))
			if err != nil {
				t.Fatal(err)
			}
			return [][]byte{old, later}
		}},
		{"SELECT id FROM t WHERE p = 1 AND q > 100 ORDER BY id", 100 * n, func([]int64) [][]byte {
			// The row 50 has p = 1 and q = 50.
			moved, err := keyspace.BitmapReverseKey(44, qIndex, keyspace.NoTenant(), rid(50))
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
			if _, err := StreamPage(tx, newMemAcct(t, nil), plan, bind.Values(), &pageTestLeader{}, PageRequest{Size: 7, Fingerprint: fp}, sink); err != nil {
				t.Fatal(err)
			}
			page := ids(sink.rows)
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
