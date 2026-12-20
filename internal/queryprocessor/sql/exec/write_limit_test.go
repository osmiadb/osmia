package exec

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// runWrite runs the UPDATE or the DELETE sql on tx with the parameters
// params, and returns its result, the account of the statement, and the
// keys that it read by their kind.
func runWrite(t *testing.T, tx *pageTestTxn, sql string, params ...types.Value) (Result, *account.Statement, map[keys.Kind]int, error) {
	t.Helper()
	acct := newMemAcct(t, nil)
	tx.points, tx.ranged = map[keys.Kind]int{}, map[keys.Kind]int{}
	defer func() { tx.points, tx.ranged = nil, nil }()
	res, err := Execute(tx, acct, planSQL(t, tx, sql, nil, false), bind.Values(params...), &pageTestLeader{}, new(LastInserts))
	read := tx.ranged
	for k, n := range tx.points {
		read[k] += n
	}
	return res, acct, read, err
}

// An UPDATE or a DELETE whose ORDER BY no key of its scan gives holds the
// rows that LIMIT takes, and not every row that WHERE passes: each row of
// the table is 64 KiB, so a sort of the 400 rows holds 25 MiB. It writes
// those rows in the order of ORDER BY, with the rows of equal keys in the
// order of the primary key, which RETURNING gives.
func TestAWriteWithAnOrderOfNoKeyHoldsTheRowsOfItsLimit(t *testing.T) {
	const n = 400
	for _, q := range []struct {
		sql  string
		want []int64
	}{
		{"UPDATE t SET pad = 'x' WHERE n >= 0 ORDER BY s, n + 0 LIMIT 3 RETURNING id", []int64{399, 392, 385}},
		{"UPDATE t SET pad = 'x' ORDER BY s DESC, id + 0 DESC LIMIT 2 RETURNING id", []int64{398, 391}},
		{"DELETE FROM t WHERE n >= 0 ORDER BY s DESC, pad LIMIT 3 RETURNING id", []int64{6, 13, 20}},
		// Every row ties: the primary key orders them, whatever the order
		// of the scan of the index of n, which is not the order of the key.
		{"DELETE FROM t WHERE n >= 0 ORDER BY s * 0 LIMIT 3 RETURNING id", []int64{1, 2, 3}},
		{"UPDATE t SET pad = 'x' WHERE n >= 0 ORDER BY s * 0 DESC LIMIT 2 RETURNING id", []int64{1, 2}},
	} {
		_, tx := orderTable(t, n, 64<<10)
		res, acct, _, err := runWrite(t, tx, q.sql)
		if err != nil {
			t.Fatalf("%s: %v", q.sql, err)
		}
		if got := idList(res.Rows); !slices.Equal(got, q.want) || res.MatchedCount != opt.Some(uint64(len(q.want))) {
			t.Errorf("%s writes %v, matched=%v, want %v", q.sql, got, res.MatchedCount, q.want)
		}
		if peak := acct.PeakMemory(); peak > 1<<20 {
			t.Errorf("%s holds %d bytes, want at most %d", q.sql, peak, 1<<20)
		}
	}
	// SET runs on the rows that LIMIT takes alone: 100 / s divides by zero
	// on each row whose s is 0, which the order puts last.
	_, tx := orderTable(t, n, 0)
	res, _, _, err := runWrite(t, tx, "UPDATE t SET n = 100 / s WHERE n >= 0 ORDER BY s + 0 DESC, id LIMIT 2 RETURNING id, n")
	if err != nil {
		t.Fatalf("an UPDATE whose SET fails on the rows that LIMIT leaves out: %v", err)
	}
	if want := [][]types.Value{{types.Int64Value(6), types.Int64Value(16)}, {types.Int64Value(13), types.Int64Value(16)}}; !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("the UPDATE returns %v, want %v", res.Rows, want)
	}
}

// An UPDATE or a DELETE whose scan gives the rows in the order of ORDER BY,
// or that has no ORDER BY, writes each row as the scan gives it, and stops
// the scan at the last row that LIMIT takes: it reads that many rows, in
// the order of the key or in its reverse. LIMIT 0 reads no row, and a LIMIT
// that is NULL or negative fails with INVALID_VALUE before a read.
func TestAWriteInTheOrderOfItsKeyStopsAtItsLimit(t *testing.T) {
	const n = 50
	for _, q := range []struct {
		sql  string
		want []int64
	}{
		{"DELETE FROM t ORDER BY id LIMIT 2 RETURNING id", []int64{1, 2}},
		{"DELETE FROM t ORDER BY id DESC LIMIT 2 RETURNING id", []int64{50, 49}},
		{"UPDATE t SET n = n + 1 WHERE id > 10 ORDER BY id LIMIT 3 RETURNING id", []int64{11, 12, 13}},
		{"UPDATE t SET n = n + 1 WHERE id < 40 LIMIT 3 RETURNING id", []int64{1, 2, 3}},
		{"DELETE FROM t ORDER BY id LIMIT 0 RETURNING id", nil},
	} {
		_, tx := orderTable(t, n, 0)
		res, _, read, err := runWrite(t, tx, q.sql)
		if err != nil {
			t.Fatalf("%s: %v", q.sql, err)
		}
		if got := idList(res.Rows); !slices.Equal(got, q.want) {
			t.Errorf("%s writes %v, want %v", q.sql, got, q.want)
		}
		if got := read[keys.TableRow]; got != len(q.want) {
			t.Errorf("%s reads %d rows, want %d", q.sql, got, len(q.want))
		}
	}
	_, tx := orderTable(t, n, 0)
	for _, limit := range []types.Value{types.Null(), types.Int64Value(-1)} {
		_, _, read, err := runWrite(t, tx, "DELETE FROM t ORDER BY id LIMIT $p1", limit)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue || read[keys.TableRow] != 0 {
			t.Errorf("LIMIT %v fails with %v after %d rows, want INVALID_VALUE before a read", limit, err, read[keys.TableRow])
		}
	}
}

// An UPDATE in the order of bitmap indexes reads the candidates of no more
// rows than LIMIT takes: the indexes of s and of n give the order, and the
// scan reads the row IDs of 3 rows, of the 3000.
func TestAWriteInTheOrderOfAnIndexStopsAtItsLimit(t *testing.T) {
	_, tx := orderTable(t, 3000, 0)
	sql := "UPDATE t SET n = n + 1 ORDER BY s DESC, n LIMIT 3 RETURNING id"
	if p := planSQL(t, tx, sql, nil, false).(*plan.Update); p.Sort != nil || p.Scan.Bitmap == nil || len(p.Scan.Bitmap.OrderBy) != 2 {
		t.Fatalf("%s plans the sort %v and the scan %+v, want the order of the indexes of s and n", sql, p.Sort, p.Scan)
	}
	res, _, read, err := runWrite(t, tx, sql)
	if err != nil {
		t.Fatal(err)
	}
	if got := idList(res.Rows); !slices.Equal(got, []int64{2995, 2988, 2981}) {
		t.Errorf("%s writes %v, want [2995 2988 2981]", sql, got)
	}
	if got := read[keys.TableRow] + read[keys.RowIdMap]; got > 6 {
		t.Errorf("%s reads %d rows and row IDs, want at most 6", sql, got)
	}
}

// An UPDATE or a DELETE whose ORDER BY no key of its scan gives, and that
// has no LIMIT, writes every row that WHERE passes in the order of ORDER BY,
// with the rows of equal keys in the order of the primary key, which
// RETURNING gives. The sort holds each of those rows in the working memory
// of the statement until the last write, and the write holds it too: 400
// rows of 64 KiB hold 50 MiB, and 600 rows go past the 64 MiB of
// statement_memory.
func TestAWriteWithAnOrderOfNoKeyAndNoLimitHoldsEveryRow(t *testing.T) {
	const n = 400
	var asc []int64
	for r := range int64(7) {
		for id := int64(1); id <= n; id++ {
			if id%7 == r {
				asc = append(asc, id)
			}
		}
	}
	desc := slices.Clone(asc)
	slices.Reverse(desc)
	for _, q := range []struct {
		sql  string
		want []int64
	}{
		{"UPDATE t SET pad = 'x' WHERE n >= 0 ORDER BY s + 0 RETURNING id", asc},
		{"DELETE FROM t WHERE n >= 0 ORDER BY s + 0 DESC, id + 0 DESC RETURNING id", desc},
	} {
		_, tx := orderTable(t, n, 64<<10)
		var w plan.Written
		switch p := planSQL(t, tx, q.sql, nil, false).(type) {
		case *plan.Update:
			w = p.Written
		case *plan.Delete:
			w = p.Written
		}
		if _, hasLimit := w.Limit.Get(); w.Sort == nil || hasLimit {
			t.Fatalf("%s plans %+v, want a sort without a limit", q.sql, w)
		}
		res, acct, _, err := runWrite(t, tx, q.sql)
		if err != nil {
			t.Fatalf("%s: %v", q.sql, err)
		}
		if got := idList(res.Rows); !slices.Equal(got, q.want) || res.MatchedCount != opt.Some(uint64(n)) {
			t.Errorf("%s writes %v, matched=%v, want %v", q.sql, got, res.MatchedCount, q.want)
		}
		if peak := acct.PeakMemory(); peak < 2*n*64<<10 {
			t.Errorf("%s holds %d bytes, want at least %d", q.sql, peak, 2*n*64<<10)
		}
	}
	_, tx := orderTable(t, 600, 64<<10)
	_, _, _, err := runWrite(t, tx, "DELETE FROM t ORDER BY s + 0")
	wantStatementMemoryLimit(t, "a DELETE that orders 600 rows of 64 KiB without LIMIT", err)
}
