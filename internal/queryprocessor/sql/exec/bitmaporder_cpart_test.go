package exec

import (
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// readsTxn records the reads of a transaction as text: the point reads, the
// ranges, and the reverse bitmap reads, which it merges by prefix as the
// transaction does. A Get records its key, and a Scan its range, as they do
// in a transaction.
type readsTxn struct {
	*colTestTxn
	points, ranges []string
	reverse        map[string]*bitmap.RoaringBitmap
}

func (r *readsTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if err := r.RecordReadKey(src, key); err != nil {
		return nil, false, err
	}
	return r.colTestTxn.Get(src, key)
}

func (r *readsTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := r.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return r.colTestTxn.Scan(src, lower, upper, fn)
}

func (r *readsTxn) RecordReadKey(_ catalog.ReadSource, key []byte) error {
	r.points = append(r.points, hex.EncodeToString(key))
	return nil
}

func (r *readsTxn) RecordReadRange(_ catalog.ReadSource, lower, upper []byte) error {
	r.ranges = append(r.ranges, hex.EncodeToString(lower)+"-"+hex.EncodeToString(upper))
	return nil
}

func (r *readsTxn) RecordReadReverseBitmap(_ catalog.ReadSource, tableID ids.ObjectID, indexID ids.IndexID, kt keyspace.Tenant, rows *bitmap.RoaringBitmap) error {
	prefix, err := tablekey.BitmapReversePrefix(tableID, indexID, kt)
	if err != nil {
		return err
	}
	k := hex.EncodeToString(prefix)
	if r.reverse[k] == nil {
		r.reverse[k] = bitmap.NewRoaring()
	}
	r.reverse[k].Or(rows)
	return nil
}

// record returns the reads of r in one text, in a fixed order.
func (r *readsTxn) record() string {
	points, ranges := slices.Sorted(slices.Values(r.points)), slices.Sorted(slices.Values(r.ranges))
	var rev []string
	for k, rows := range r.reverse {
		var idList []string
		rows.ForEach(func(id uint64) bool {
			idList = append(idList, fmt.Sprint(id))
			return true
		})
		rev = append(rev, k+":"+strings.Join(idList, ","))
	}
	slices.Sort(rev)
	return strings.Join(points, " ") + "|" + strings.Join(ranges, " ") + "|" + strings.Join(rev, " ")
}

// projectedTable returns the table public.t (id INT64, p INT64, d INT64,
// pad STRING, s STRING), PRIMARY KEY (id), INDEX (p), INDEX (d), INDEX (s),
// with n rows written in the order of id, whose d is their id, and whose s
// starts with their id and has a tail of a length that varies: p is 1 for every 20th row of the first half,
// and another value for the others. The projection holds the rows in Row
// Groups of 64 rows, apart from the rows of idList changed, whose d moved after
// the seal to n + their id: they are marked.
func projectedTable(t *testing.T, n int, changed []int64) (*catalog.Table, *pageTestTxn, *accesstest.Projection) {
	t.Helper()
	tbl := catalog.NewTable(43)
	for _, c := range []string{"id", "p", "d"} {
		if _, err := tbl.AddColumn(c, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []string{"pad", "s"} {
		if _, err := tbl.AddColumn(c, types.Of(types.String)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3, 5} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	kv := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	row := func(id, d int64) opt.Val[rowwrite.CheckedRow] {
		p := id%7 + 2
		if id%20 == 0 && id < int64(n)/2 {
			p = 1
		}
		r, err := codec.Encode(at, []types.Value{types.Int64Value(id), types.Int64Value(p), types.Int64Value(d), types.StringValue("pad"), types.StringValue(fmt.Sprintf("%05d", d) + strings.Repeat("x", int(id*37%61)))})
		if err != nil {
			t.Fatal(err)
		}
		return checkedRow(t, at, r.Values)
	}
	for id := range int64(n) {
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: row(id, id)}); err != nil {
			t.Fatal(err)
		}
	}
	counter, err := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	value, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: kv.nextNum})
	if err != nil {
		t.Fatal(err)
	}
	kv.keys[string(counter)] = value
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
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{Old: opt.Some(old), New: row(id, int64(n)+id)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := proj.MarkChanged(at, keyspace.NoTenant(), colState{kv}); err != nil {
		t.Fatal(err)
	}
	return tbl, kv, proj
}

// orderRun is the outcome of a statement over one transaction: its rows,
// its tokens, the peak of its working memory, its reads, and the rows of
// the table that it read from the KV Store.
type orderRun struct {
	rows    []int64
	next    string
	prev    string
	peak    int64
	reads   string
	kvRows  int
	groups  int
	batches int
}

func runOrdered(t *testing.T, tbl *catalog.Table, kv *pageTestTxn, proj *accesstest.Projection, sql string, size uint32, token string) orderRun {
	t.Helper()
	return runOrderedPage(t, tbl, kv, proj, sql, PageRequest{Size: size, Token: token})
}

// runOrderedPage runs the SELECT sql over the table tbl with the page of
// req, or without pages for a size of 0, as runOrdered does, with the
// ScanLimit of req.
func runOrderedPage(t *testing.T, tbl *catalog.Table, kv *pageTestTxn, proj *accesstest.Projection, sql string, req PageRequest) orderRun {
	t.Helper()
	size := req.Size
	tx := &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: proj}, reverse: map[string]*bitmap.RoaringBitmap{}}
	acct := newMemAcct(t, nil)
	kv.points = map[keys.Kind]int{}
	defer func() { kv.points = nil }()
	groups, batches := proj.RowGroups, proj.Batches
	var out orderRun
	if size == 0 {
		res, err := Execute(tx, acct, planSQL(t, kv, sql, nil, false), nil, &pageTestLeader{})
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		out.rows = idList(res.Rows)
	} else {
		p, fp := compilePaginated(t, tbl, sql, nil)
		sink := &pageStreamSink{}
		req.Fingerprint = fp
		tokens, err := StreamPage(Transactional(tx), acct, p, nil, &pageTestLeader{}, req, sink)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		out.rows, out.next, out.prev = idList(sink.rows), tokens.Next, tokens.Prev
	}
	out.peak, out.reads, out.kvRows = acct.PeakMemory(), tx.record(), kv.points[keys.TableRow]
	out.groups, out.batches = proj.RowGroups-groups, proj.Batches-batches
	return out
}

// CandidateTopK reads the values of the ORDER BY columns of the sealed
// candidates from the .cpart files: it skips the Row Groups that hold no
// candidate and the Row Groups whose ZoneMap shows no value before the worst
// candidate of a full heap, reads the marked rows from the KV Store, and
// reads only the rows that it passes from the KV Store. With or without the
// files, it gives the same rows, holds the same working memory, and records
// the same reads, so the same writes conflict with it.
func TestCandidateTopKReadsTheValuesOfSealedCandidatesFromTheFiles(t *testing.T) {
	testport.SetSmallThresholds(true)
	defer testport.SetSmallThresholds(false)
	const n = 2000
	tbl, kv, proj := projectedTable(t, n, []int64{100, 400})
	empty := accesstest.New()
	small := testport.Threshold(2, 1) == 1
	for _, q := range []struct {
		sql  string
		size uint32
	}{
		{"SELECT id, pad FROM t WHERE p = 1 ORDER BY d DESC LIMIT 5", 0},
		{"SELECT id, pad FROM t WHERE p = 1 ORDER BY d DESC", 5},
		{"SELECT id, pad FROM t WHERE p = 1 AND d < 900 ORDER BY d DESC", 4},
		{"SELECT id, pad FROM t WHERE p = 1 ORDER BY d ASC", 3},
		{"SELECT id, pad FROM t WHERE p = 1 ORDER BY s DESC LIMIT 5", 0},
		{"SELECT id, pad FROM t WHERE p = 1 ORDER BY s DESC, d", 6},
	} {
		read, pruned, skipped := testport.SceneCount("bitmap_order_cpart_group_read"), testport.SceneCount("bitmap_order_cpart_group_pruned"), testport.SceneCount("bitmap_order_cpart_group_skipped")
		files := runOrdered(t, tbl, kv, proj, q.sql, q.size, "")
		kvOnly := runOrdered(t, tbl, kv, empty, q.sql, q.size, "")
		if !slices.Equal(files.rows, kvOnly.rows) || files.next != kvOnly.next {
			t.Errorf("%s gives %v (next %q) with the files, and %v (next %q) without", q.sql, files.rows, files.next, kvOnly.rows, kvOnly.next)
		}
		if files.peak != kvOnly.peak {
			t.Errorf("%s holds %d bytes with the files, and %d without", q.sql, files.peak, kvOnly.peak)
		}
		if files.reads != kvOnly.reads {
			t.Errorf("%s records other reads with the files:\n%s\nwithout:\n%s", q.sql, files.reads, kvOnly.reads)
		}
		want := int(q.size)
		if q.size == 0 {
			want = 5
		}
		if files.kvRows != want || kvOnly.kvRows != want {
			t.Errorf("%s reads %d and %d rows from the KV Store, want %d", q.sql, files.kvRows, kvOnly.kvRows, want)
		}
		if !small {
			continue
		}
		// The files hold 32 Row Groups, of which the candidates are in the
		// first 16.
		if files.groups == 0 || files.groups > 16 {
			t.Errorf("%s reads %d Row Groups of the files, want those of the 16 with candidates that it needs", q.sql, files.groups)
		}
		if testport.SceneCount("bitmap_order_cpart_group_read") == read {
			t.Errorf("%s reads the values of no Row Group", q.sql)
		}
		if testport.SceneCount("bitmap_order_cpart_group_skipped") == skipped {
			t.Errorf("%s skips no Row Group without a candidate", q.sql)
		}
		// A heap whose entries have values of other widths reads each Row
		// Group with a candidate, so that it charges the same sizes.
		if byZone := testport.SceneCount("bitmap_order_cpart_group_pruned") > pruned; byZone != strings.Contains(q.sql, "BY d") {
			t.Errorf("%s skips Row Groups by its ZoneMap: %v", q.sql, byZone)
		}
	}
	// A page after the first resumes after its boundary with the files too.
	sql := "SELECT id, pad FROM t WHERE p = 1 ORDER BY d DESC"
	var all, allKV []int64
	for token, tokenKV := "", ""; ; {
		files := runOrdered(t, tbl, kv, proj, sql, 7, token)
		kvOnly := runOrdered(t, tbl, kv, empty, sql, 7, tokenKV)
		all, allKV = append(all, files.rows...), append(allKV, kvOnly.rows...)
		if files.reads != kvOnly.reads || files.peak != kvOnly.peak {
			t.Fatalf("%s after %q reads or holds other bytes with the files", sql, token)
		}
		if files.next == "" || kvOnly.next == "" {
			if files.next != kvOnly.next {
				t.Fatalf("%s ends with the files at %q and without at %q", sql, files.next, kvOnly.next)
			}
			break
		}
		token, tokenKV = files.next, kvOnly.next
	}
	if len(all) != 50 || !slices.Equal(all, allKV) || all[0] != 400 || all[1] != 100 {
		t.Errorf("%s in pages gives %v with the files and %v without, want 50 rows from 400 and 100", sql, all, allKV)
	}
}

// Pages read alike with and without the .cpart files of the table: in the
// order of the primary key both ways, in the order of the primary key over
// the rows of a bitmap, in the order of an index, in an order that no index
// gives, and in the order of an index whose values have more rows than
// SmallCandidateLimit, which a walk of table_row orders when they are dense
// among the row IDs, and CandidateTopK when they are sparse. Forward and
// back, with and without a cutoff past ScanLimit, each page gives the same
// rows and tokens, holds the same working memory, and records the same
// reads, and EXPLAIN shows the same plan.
func TestPagesReadAlikeWithOrWithoutTheFiles(t *testing.T) {
	const n, size = 8400, 300
	tbl, kv, proj := projectedTable(t, n, []int64{100, 400, 5000})
	empty := accesstest.New()
	counter, err := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	queries := []string{
		"SELECT id, pad FROM t ORDER BY id",
		"SELECT id, pad FROM t WHERE id >= 10 ORDER BY id DESC",
		"SELECT id, pad FROM t WHERE p = 1 ORDER BY id",
		"SELECT id, pad FROM t WHERE p = 1 ORDER BY id DESC",
		"SELECT id, pad FROM t WHERE p = 1 ORDER BY d DESC",
		"SELECT id, pad FROM t WHERE p = 1 ORDER BY s, d",
		"SELECT id, pad FROM t WHERE p = 1 ORDER BY pad, d",
		"SELECT id, pad FROM t ORDER BY p",
		"SELECT id, pad FROM t WHERE p >= 3 ORDER BY p DESC",
	}
	for _, used := range []uint64{n, 100 * n} {
		value, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: used})
		if err != nil {
			t.Fatal(err)
		}
		kv.keys[string(counter)] = value
		smalls := testport.SceneCount("bitmap_order_candidates_small")
		walks, tops := testport.SceneCount("bitmap_order_group_pk_walk"), testport.SceneCount("bitmap_order_group_pk_topk")
		for _, sql := range queries {
			for _, limit := range []int64{0, 4 << 10} {
				name := fmt.Sprintf("%s used=%d limit=%d", sql, used, limit)
				run := func(token string) orderRun {
					req := PageRequest{Size: size, Token: token, ScanLimit: pageScanLimit(t, limit)}
					files := runOrderedPage(t, tbl, kv, proj, sql, req)
					kvOnly := runOrderedPage(t, tbl, kv, empty, sql, req)
					if !slices.Equal(files.rows, kvOnly.rows) || files.next != kvOnly.next || files.prev != kvOnly.prev {
						t.Fatalf("%s after %q gives %v (next %q, prev %q) with the files, and %v (next %q, prev %q) without", name, token, files.rows, files.next, files.prev, kvOnly.rows, kvOnly.next, kvOnly.prev)
					}
					if files.peak != kvOnly.peak {
						t.Fatalf("%s after %q holds %d bytes with the files, and %d without", name, token, files.peak, kvOnly.peak)
					}
					if files.reads != kvOnly.reads {
						t.Fatalf("%s after %q records other reads with the files:\n%s\nwithout:\n%s", name, token, files.reads, kvOnly.reads)
					}
					return files
				}
				var rows int
				token := ""
				var page orderRun
				// A page past a small ScanLimit can stop before its first
				// row: the pages go on until they gave rows.
				for i := 0; i < 8 || rows == 0 && i < 100; i++ {
					page = run(token)
					rows += len(page.rows)
					if page.next == "" {
						break
					}
					token = page.next
				}
				if rows == 0 {
					t.Fatalf("%s gives no row", name)
				}
				for back := page.prev; back != ""; {
					back = run(back).prev
				}
			}
			explain := func(proj *accesstest.Projection) string {
				p, fp := compilePaginated(t, tbl, "EXPLAIN "+sql, nil)
				tx := &colTestTxn{pageTestTxn: kv, proj: proj}
				res, err := ExecutePage(tx, newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: size, Fingerprint: fp})
				if err != nil {
					t.Fatalf("EXPLAIN %s: %v", sql, err)
				}
				return fmt.Sprint(res.Rows)
			}
			if files, kvOnly := explain(proj), explain(empty); files != kvOnly {
				t.Errorf("EXPLAIN %s shows %s with the files, and %s without", sql, files, kvOnly)
			}
		}
		// In a build that counts scenes, which counts the CandidateTopK of
		// the few candidates of p = 1, the pages over the values of p walk
		// table_row when their rows are dense, and take CandidateTopK alone
		// when they are sparse.
		counted := testport.SceneCount("bitmap_order_candidates_small") > smalls
		walks, tops = testport.SceneCount("bitmap_order_group_pk_walk")-walks, testport.SceneCount("bitmap_order_group_pk_topk")-tops
		if counted && (used == n && walks == 0 || used != n && (walks > 0 || tops == 0)) {
			t.Errorf("over %d row IDs, the pages walk table_row %d times and take CandidateTopK %d times", used, walks, tops)
		}
	}
}
