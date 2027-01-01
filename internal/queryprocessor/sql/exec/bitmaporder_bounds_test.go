package exec

import (
	"errors"
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// statusTable returns the table public.t (id INT64, status INT64, d INT64,
// pad STRING), PRIMARY KEY (id), INDEX (status), INDEX (d), with n rows of
// status 1, apart from every 100th, of status 2, written in an order other
// than the order of their keys. d is the place of the row from the end. The
// row_id_counter of the table says that the tenant used used row IDs.
func statusTable(t *testing.T, n int, used uint64) (*catalog.Table, *pageTestTxn) {
	t.Helper()
	return statusTableOf(t, n, used, func(id int64) int64 {
		if id%100 == 0 {
			return 2
		}
		return 1
	})
}

// statusTableOf returns the table of statusTable, whose row of the id id has
// the status status(id).
func statusTableOf(t *testing.T, n int, used uint64, status func(id int64) int64) (*catalog.Table, *pageTestTxn) {
	t.Helper()
	tbl := catalog.NewTable(44)
	for _, c := range []string{"id", "status", "d"} {
		if _, err := tbl.AddColumn(c, types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tbl.AddColumn("pad", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	tx := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	for i := range n {
		// The row IDs go in another order than the ids.
		id := int64((i * 7919) % n)
		row, err := codec.Encode(at, []types.Value{types.Int64Value(id), types.Int64Value(status(id)), types.Int64Value(int64(n) - id), types.StringValue("pad")})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	key, err := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	value, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: used})
	if err != nil {
		t.Fatal(err)
	}
	tx.keys[string(key)] = value
	return tbl, tx
}

// Pages in the order of a column with few values over a value of thousands
// of rows hold the rows of a page and a few bytes more, record the reads of
// the rows of the page, and visit the rows of the page and the one after it
// on each page, however deep: the scan of the value walks the rows in the
// order of the primary key from the boundary.
func TestPagesOverALargeValueOfOneColumnHoldAndReadAPage(t *testing.T) {
	const n, size = 3000, 20
	tbl, kv := statusTable(t, n, n)
	sql := "SELECT id, pad FROM t ORDER BY status ASC"
	p, fp := compilePaginated(t, tbl, sql, nil)
	token := ""
	next := int64(0)
	for page := range 60 {
		tx := &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: accesstest.New()}, reverse: map[string]*bitmap.RoaringBitmap{}}
		acct := newMemAcct(t, nil)
		kv.ranged = map[keys.Kind]int{}
		sink := &pageStreamSink{}
		tokens, err := StreamPage(Transactional(tx), acct, p, nil, &pageTestLeader{}, PageRequest{Size: size, Token: token, Fingerprint: fp}, sink)
		kv.ranged = nil
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		got := idList(sink.rows)
		var want []int64
		for len(want) < size {
			if next%100 != 0 {
				want = append(want, next)
			}
			next++
		}
		if fmt.Sprint(got) != fmt.Sprint(want) || tokens.Next == "" {
			t.Fatalf("page %d gives %v (next %q), want %v", page, got, tokens.Next, want)
		}
		if peak := acct.PeakMemory(); peak > 16<<10 {
			t.Errorf("page %d holds %d bytes, want at most %d", page, peak, 16<<10)
		}
		if len(tx.points) > size {
			t.Errorf("page %d records %d keys, want the %d rows of the page", page, len(tx.points), size)
		}
		if visited := kv.ranged[keys.TableRow]; visited > size+2 {
			t.Errorf("page %d visits %d rows, want the rows of the page and the next", page, visited)
		}
		token = tokens.Next
	}
}

// Pages in the order of a column with few values over a value of more rows
// than SmallCandidateLimit, which are few among the row IDs of the table,
// order the rows of the value by their primary keys in a heap of a page:
// they read the rows of the page, and visit no other row of the table,
// although every row of the value comes after the other rows of the table
// in the order of the primary key. A walk of table_row would visit those
// rows first.
func TestPagesOverASparseLargeValueVisitNoOtherRowOfTheTable(t *testing.T) {
	const n, from, size = 3000, 1800, 20
	if n-from <= access.SmallCandidateLimit() {
		t.Fatalf("the value has %d rows, want more than %d", n-from, access.SmallCandidateLimit())
	}
	// The tenant used 100 row IDs for each row of the table, so the rows of
	// the value are fewer than one in SparseOrderDenom of them.
	tbl, kv := statusTableOf(t, n, 100*n, func(id int64) int64 {
		if id >= from {
			return 1
		}
		return 2
	})
	sql := "SELECT id, pad FROM t ORDER BY status"
	p, fp := compilePaginated(t, tbl, sql, nil)
	var all []int64
	var tokens []string
	token := ""
	for page := 0; ; page++ {
		tx := &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: accesstest.New()}, reverse: map[string]*bitmap.RoaringBitmap{}}
		acct := newMemAcct(t, nil)
		kv.ranged, kv.points = map[keys.Kind]int{}, map[keys.Kind]int{}
		sink := &pageStreamSink{}
		next, err := StreamPage(Transactional(tx), acct, p, nil, &pageTestLeader{}, PageRequest{Size: size, Token: token, Fingerprint: fp}, sink)
		ranged, points := kv.ranged, kv.points
		kv.ranged, kv.points = nil, nil
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		got := idList(sink.rows)
		all = append(all, got...)
		if got[0] < from {
			// The page reached the other value, whose rows are dense.
			break
		}
		if visited := ranged[keys.TableRow]; visited > 0 {
			t.Fatalf("page %d visits %d rows of the table in a walk, want none", page, visited)
		}
		if read := points[keys.TableRow]; read != len(got) {
			t.Errorf("page %d reads %d rows of the table, want the %d rows of the page", page, read, len(got))
		}
		if peak := acct.PeakMemory(); peak > 16<<10 {
			t.Errorf("page %d holds %d bytes, want at most %d", page, peak, 16<<10)
		}
		if len(tx.points) > 2*size {
			t.Errorf("page %d records %d keys, want the row_id_map and table_row keys of the %d rows of the page", page, len(tx.points), size)
		}
		tokens = append(tokens, token)
		token = next.Next
	}
	for i := range n - from {
		if all[i] != int64(from+i) {
			t.Fatalf("the pages give the id %d at %d, want the ids from %d in order", all[i], i, from)
		}
	}
	// The pages back give the same rows.
	tx := &readsTxn{colTestTxn: &colTestTxn{pageTestTxn: kv, proj: accesstest.New()}, reverse: map[string]*bitmap.RoaringBitmap{}}
	sink := &pageStreamSink{}
	last := tokens[len(tokens)-1]
	if _, err := StreamPage(Transactional(tx), newMemAcct(t, nil), p, nil, &pageTestLeader{}, PageRequest{Size: size, Token: last, Fingerprint: fp}, sink); err != nil {
		t.Fatal(err)
	}
	want := all[(len(tokens)-1)*size : len(tokens)*size]
	if fmt.Sprint(idList(sink.rows)) != fmt.Sprint(want) {
		t.Errorf("the last page of the value gives %v again, want %v", idList(sink.rows), want)
	}
}

// A scan with LIMIT in the order of an index over thousands of candidates
// of WHERE holds the rows that LIMIT keeps and a few bytes more, and reads
// only those rows: CandidateTopK over sparse candidates keeps the first in a
// bounded heap, and a walk of the index stops at LIMIT. Neither sorts the
// values of every candidate.
func TestALimitOverManyCandidatesHoldsTheRowsOfTheLimit(t *testing.T) {
	const n = 3000
	for _, used := range []uint64{n, 100 * n} {
		tbl, kv := statusTable(t, n, used)
		_ = tbl
		for _, sql := range []string{
			"SELECT id, pad FROM t WHERE status = 1 ORDER BY d DESC LIMIT 5",
			"SELECT id, pad FROM t WHERE status = 1 ORDER BY d ASC LIMIT 5",
		} {
			acct := newMemAcct(t, nil)
			kv.points = map[keys.Kind]int{}
			res, err := Execute(kv, acct, planSQL(t, kv, sql, nil, false), nil, &pageTestLeader{})
			points := kv.points
			kv.points = nil
			if err != nil {
				t.Fatalf("%s: %v", sql, err)
			}
			if len(res.Rows) != 5 {
				t.Fatalf("%s gives %d rows, want 5", sql, len(res.Rows))
			}
			// A sort of the values of each of the 2970 candidates holds 64
			// bytes and more for each.
			if peak := acct.PeakMemory(); peak > 16<<10 {
				t.Errorf("%s over %d row IDs holds %d bytes, want at most %d", sql, used, peak, 16<<10)
			}
			if points[keys.TableRow] != 5 {
				t.Errorf("%s over %d row IDs reads %d rows, want 5", sql, used, points[keys.TableRow])
			}
		}
	}
}

// CandidateTopK over thousands of candidates checks the cancellation and the
// snapshot as it takes them, also once its heap is full and a candidate
// holds no more memory: a snapshot that expired fails the scan.
func TestCandidateTopKOverManyCandidatesChecksTheSnapshot(t *testing.T) {
	const n = 3000
	_, kv := statusTable(t, n, 100*n)
	errExpired := errors.New("the snapshot expired")
	sql := "SELECT id, pad FROM t WHERE status = 1 ORDER BY d DESC LIMIT 1"
	acct := newMemAcct(t, func() error { return errExpired })
	if _, err := Execute(kv, acct, planSQL(t, kv, sql, nil, false), nil, &pageTestLeader{}); !errors.Is(err, errExpired) {
		t.Fatalf("%s with an expired snapshot: err = %v, want %v", sql, err, errExpired)
	}
}
