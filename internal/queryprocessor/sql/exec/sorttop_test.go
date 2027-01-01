package exec

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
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

// orderTable returns the table public.t (id INT64, s INT64, n INT64, pad
// STRING), PRIMARY KEY (id), INDEX (s), INDEX (n), with n rows of a pad of
// padBytes bytes: s has few values, and n is the row's place from the end.
// The rows are written in the order of their s, so that the order of their
// Row IDs is not the order of their keys.
func orderTable(t *testing.T, n, padBytes int) (*catalog.Table, *pageTestTxn) {
	t.Helper()
	tbl := catalog.NewTable(31)
	for _, c := range []string{"id", "s", "n"} {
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
	pad := types.StringValue(strings.Repeat("p", padBytes))
	idList := make([]int64, n)
	for i := range idList {
		idList[i] = int64(i + 1)
	}
	slices.SortStableFunc(idList, func(a, b int64) int { return int(a%7) - int(b%7) })
	for _, id := range idList {
		row, err := codec.Encode(at, []types.Value{types.Int64Value(id), types.Int64Value(id % 7), types.Int64Value(int64(n) - id), pad})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	return tbl, tx
}

// idList returns the first column of each row of rows.
func idList(rows [][]types.Value) []int64 {
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r[0].AsInt64()
	}
	return out
}

// A page of a query whose order no index gives holds page_size + 1 rows,
// whatever the number of the rows that WHERE matches: its scan reads no
// value of an index of ORDER BY for the rows, and gives them to the heap of
// the page as it reads them. With no WHERE, the scan reads no index at all.
func TestAHeapPageReadsNoIndexValueOfItsOrder(t *testing.T) {
	const n = 3000
	tbl, tx := orderTable(t, n, 0)
	for _, sql := range []string{
		"SELECT id FROM t WHERE n >= 0 ORDER BY s, n + 0",
		"SELECT id FROM t WHERE n >= 0 ORDER BY s DESC, n + 0 DESC",
		"SELECT id FROM t ORDER BY s, n + 0",
		"SELECT id FROM t WHERE id IN (1, 2, 3, 4) ORDER BY s, n + 0",
	} {
		p, fp := compilePaginated(t, tbl, sql, nil)
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		sink := &pageStreamSink{}
		tx.points, tx.ranged = map[keys.Kind]int{}, map[keys.Kind]int{}
		if _, err := StreamPage(Transactional(tx), acct, p, nil, &pageTestLeader{}, PageRequest{Size: 3, Fingerprint: fp}, sink); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		points, ranged := tx.points, tx.ranged
		tx.points, tx.ranged = nil, nil
		if points[keys.IndexEntry] != 0 {
			t.Errorf("%s reads %d keys of the indexes, want 0", sql, points[keys.IndexEntry])
		}
		if !strings.Contains(sql, "WHERE n") && ranged[keys.IndexEntry]+ranged[keys.RowIdMap] != 0 {
			t.Errorf("%s reads %d keys of the indexes and row_id_map, want 0", sql, ranged[keys.IndexEntry]+ranged[keys.RowIdMap])
		}
		if got := len(sink.rows); got != 3 {
			t.Fatalf("%s gives %d rows, want 3", sql, got)
		}
		// The heap of 4 rows holds a few KiB; a sort of the values of the
		// indexes of every row would hold 64 bytes for each of the 3000.
		if peak := acct.PeakMemory(); peak > 32<<10 {
			t.Errorf("%s holds %d bytes over %d rows, want at most %d", sql, peak, n, 32<<10)
		}
	}
}

// A Sort under LIMIT holds the rows that LIMIT keeps, and passes the first
// rows of the order of the Sort, with the rows of equal keys in the order of
// the primary key: the first rows of the sort of every row. Its scan reads
// no value of an index of ORDER BY.
func TestASortUnderALimitHoldsTheRowsOfTheLimit(t *testing.T) {
	const n = 400
	_, tx := orderTable(t, n, 64<<10)
	var ranged map[keys.Kind]int
	run := func(sql string) (Result, *account.Statement, map[keys.Kind]int) {
		t.Helper()
		acct := newMemAcct(t, nil)
		tx.points, tx.ranged = map[keys.Kind]int{}, map[keys.Kind]int{}
		defer func() { tx.points, tx.ranged = nil, nil }()
		res, err := Execute(tx, acct, planSQL(t, tx, sql, nil, false), nil, &pageTestLeader{})
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		ranged = tx.ranged
		return res, acct, tx.points
	}
	// Every row is 64 KiB: a sort of each of the 400 rows holds 25 MiB.
	for _, q := range []struct {
		sql  string
		want []int64
	}{
		{"SELECT id, pad FROM t WHERE n >= 0 ORDER BY s, n + 0 LIMIT 3", []int64{399, 392, 385}},
		{"SELECT id, pad FROM t WHERE n >= 0 ORDER BY s DESC, pad LIMIT 3", []int64{6, 13, 20}},
		{"SELECT id, pad FROM t ORDER BY s DESC, id + 0 DESC LIMIT 2", []int64{398, 391}},
		{"SELECT id, pad FROM t WHERE s = 3 ORDER BY n + 0 LIMIT 1", []int64{395}},
	} {
		res, acct, points := run(q.sql)
		if got := idList(res.Rows); !slices.Equal(got, q.want) {
			t.Errorf("%s gives %v, want %v", q.sql, got, q.want)
		}
		if peak := acct.PeakMemory(); peak > 1<<20 {
			t.Errorf("%s holds %d bytes, want at most %d", q.sql, peak, 1<<20)
		}
		if points[keys.IndexEntry] != 0 {
			t.Errorf("%s reads %d keys of the indexes, want 0", q.sql, points[keys.IndexEntry])
		}
		// With no WHERE, the scan reads the rows by the primary key, and no
		// index, so that the projection can give them.
		if !strings.Contains(q.sql, "WHERE") && ranged[keys.IndexEntry]+ranged[keys.RowIdMap] != 0 {
			t.Errorf("%s reads %d keys of the indexes and row_id_map, want 0", q.sql, ranged[keys.IndexEntry]+ranged[keys.RowIdMap])
		}
	}
	// LIMIT 0 reads no row: a key of the Sort that fails on each row does
	// not fail. A LIMIT that is not a count fails before the Sort reads a
	// row.
	if res, _, points := run("SELECT id FROM t ORDER BY 1 / (n - n) LIMIT 0"); len(res.Rows) != 0 || points[keys.TableRow] != 0 {
		t.Errorf("LIMIT 0 gives %d rows and reads %d rows, want 0 and 0", len(res.Rows), points[keys.TableRow])
	}
	_, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, "SELECT id FROM t ORDER BY 1 / (n - n) LIMIT $p1", nil, false), bind.Values(types.Null()), &pageTestLeader{})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
		t.Errorf("LIMIT NULL fails with %v, want INVALID_VALUE", err)
	}
}

// A Sort under LIMIT passes the rows of the sort of every row, and the
// error of a key on a row that it reads. The rows of the table come in the
// order of their keys, and the values of s repeat, so the rows of equal
// keys keep that order in both.
func TestASortUnderALimitGivesTheFirstRowsOfTheSort(t *testing.T) {
	tbl, tx := memTable(t, []catalog.Column{{Name: "s", Type: types.Of(types.Int64)}, {Name: "k", Type: types.Of(types.Int64)}}, nil)
	at := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	rng := rand.New(rand.NewPCG(31, 7))
	const n = 60
	for id := range int64(n) {
		k, v, err := at.EncodeRow([]types.Value{types.Int64Value(id), types.Int64Value(int64(rng.IntN(5))), types.Int64Value(1 + int64(rng.IntN(3)))})
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	run := func(sql string) ([][]types.Value, error) {
		res, err := Execute(tx, newMemAcct(t, nil), planSQL(t, tx, sql, nil, false), nil, &pageTestLeader{})
		return res.Rows, err
	}
	for _, order := range []string{"s", "s DESC", "s, k DESC", "k * 2 DESC, s"} {
		all, err := run("SELECT id, s, k FROM t ORDER BY " + order)
		if err != nil {
			t.Fatal(err)
		}
		for limit := 1; limit <= n+1; limit += 7 {
			sql := fmt.Sprintf("SELECT id, s, k FROM t ORDER BY %s LIMIT %d", order, limit)
			got, err := run(sql)
			if err != nil {
				t.Fatalf("%s: %v", sql, err)
			}
			want := all[:min(limit, n)]
			if !slices.EqualFunc(got, want, func(a, b []types.Value) bool { return slices.EqualFunc(a, b, types.Equal) }) {
				t.Errorf("%s gives %v, want %v", sql, idList(got), idList(want))
			}
		}
	}
	// The key fails on the row of id 7, which a scan reads whatever LIMIT
	// keeps.
	if _, err := run("SELECT id FROM t ORDER BY 1 / (id - 7) LIMIT 1"); err == nil {
		t.Error("a key that fails on a row gives no error under LIMIT")
	}
}

// A bitmap scan reads the rows of its candidates under its first read of a
// UNIQUE constraint that no OPTIONAL term alone uses, before its reads of
// indexes, as EXPLAIN orders them: a write of such a row conflicts through
// the read of the constraint.
func TestABitmapScanReadsItsRowsUnderItsUniqueRead(t *testing.T) {
	c, _ := newCoverRun(t)
	for sql, want := range map[string]catalog.KeyKind{
		"SELECT id FROM t WHERE e IN ('e1', 'e2') AND s = 'a'":    catalog.UniqueKeyKind,
		"SELECT id FROM t WHERE (e = 'e1' OR id = 3) AND s = 'a'": catalog.UniqueKeyKind,
		"SELECT id FROM t WHERE OPTIONAL (e = $p1) AND s = 'a'":   catalog.IndexKeyKind,
		"SELECT id FROM t WHERE (k1 = 1 AND k2 > 'k') OR s = 'a'": catalog.UniqueKeyKind,
		"SELECT id FROM t WHERE s = 'a' AND n = 1":                catalog.IndexKeyKind,
		"SELECT id FROM t WHERE (id = 1 OR id = 2) AND n > 0":     catalog.IndexKeyKind,
	} {
		bp := plan.Scans(c.plan(sql, nil))[0].Bitmap
		if bp == nil {
			t.Fatalf("%s reads by no bitmap", sql)
		}
		if got := bitmapRowSource(bp); got == nil || got.Key.Kind() != want {
			t.Errorf("%s reads its rows under %+v, want a read of the kind %v", sql, got, want)
		}
	}
}
