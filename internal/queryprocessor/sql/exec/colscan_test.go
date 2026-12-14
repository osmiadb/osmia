package exec

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/accesstest"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// colTestTxn is a pageTestTxn whose state has a columnar projection. rows
// counts the rows that its scans of ranges read.
type colTestTxn struct {
	*pageTestTxn
	proj *accesstest.Projection
	rows int
}

func (c *colTestTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return c.LookupRange(lower, upper, fn)
}

func (c *colTestTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.pageTestTxn.LookupRange(lower, upper, func(key, value []byte) error {
		if k, _ := keys.KindOf(key); k == keys.TableRow {
			c.rows++
		}
		return fn(key, value)
	})
}

func (c *colTestTxn) ColumnarView(uint64, keyspace.Tenant) (txn.ColumnarView, error) {
	return c.proj, nil
}

func (c *colTestTxn) Written([]byte, []byte, func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (c *colTestTxn) Projected(id uint64) (bool, error) {
	return len(c.proj.TableProjection(id).Parts()) > 0, nil
}

// colState is the state of a pageTestTxn as a seal reads it.
type colState struct{ m *pageTestTxn }

func (s colState) Get(key []byte) ([]byte, bool, error) {
	v, ok := s.m.keys[string(key)]
	return v, ok, nil
}

func (s colState) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.m.LookupRange(lower, upper, fn)
}

// colTable returns the table t of the tests of the columnar scans:
//
//	id INT64, k INT64, v Nullable(INT64), f Nullable(FLOAT64),
//	s Nullable(STRING), j Nullable(JSON), PRIMARY KEY (id), INDEX (k)
func colTable(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(42)
	var ids []catalog.ColumnID
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "k", Type: types.Of(types.Int64)},
		{Name: "v", Type: typestest.Nullable(types.Of(types.Int64))},
		{Name: "f", Type: typestest.Nullable(types.Of(types.Float64))},
		{Name: "s", Type: typestest.Nullable(types.Of(types.String))},
		{Name: "j", Type: typestest.Nullable(types.Of(types.JSON))},
	} {
		id, err := tbl.AddColumn(c.Name, c.Type)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := tbl.SetPrimaryKey("t_pkey", ids[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(ids[1]); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// colWorld returns the KV state of n rows of colTable, from the seed seed,
// whose JSON values have docBytes bytes, sealed into Row Groups of 700
// rows, and then changed: some rows of each Row Group are updated or
// deleted, and new rows are in the hot tail. It returns the Txn of the KV
// Store alone, and the Txn of the KV Store with the projection.
func colWorld(t *testing.T, n int, seed uint64, docBytes int, changes int) (*pageTestTxn, *colTestTxn) {
	t.Helper()
	tbl := colTable(t)
	kv := newPageTestTxn(oneTable{t: tbl})
	at := access.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	r := rand.New(rand.NewPCG(seed, 3))
	row := func(id int64) []types.Value {
		vals := []types.Value{types.Int64Value(id), types.Int64Value(int64(r.IntN(10))), types.Null(), types.Null(), types.Null(), types.Null()}
		if r.IntN(10) > 0 {
			vals[2] = types.Int64Value(int64(r.IntN(1000)))
		}
		if r.IntN(10) > 0 {
			vals[3] = types.Float64Value(float64(r.IntN(1 << 20)))
		}
		if r.IntN(5) > 0 {
			vals[4] = types.StringValue(strings.Repeat("x", []int{1, 255, 256, 257, 400}[r.IntN(5)]))
		}
		if r.IntN(4) > 0 {
			vals[5] = types.JSONValue(`"` + strings.Repeat("j", docBytes) + `"`)
		}
		return vals
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	apply := func(c access.Change) {
		if err := access.ApplyBitmap(kv, acct, &at, "VALUES", c); err != nil {
			t.Fatal(err)
		}
	}
	encode := func(vals []types.Value) *access.Row {
		row, err := access.Encode(at, vals)
		if err != nil {
			t.Fatal(err)
		}
		return &row
	}
	for id := range int64(n) {
		apply(access.Change{New: encode(row(id))})
	}
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, 700, colState{kv}); err != nil {
		t.Fatal(err)
	}
	var rows []access.Row
	if err := access.Scan(kv, acct, at, access.Range{Key: catalog.Key{Kind: catalog.PrimaryKeyKind}}, nil, nil, func(row access.Row, _ int) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	for i := range changes {
		old := rows[r.IntN(len(rows))]
		switch i % 3 {
		case 0:
			apply(access.Change{Old: &old, New: encode(row(old.Values[0].AsInt64()))})
		case 1:
			apply(access.Change{Old: &old})
		default:
			apply(access.Change{New: encode(row(int64(n + i)))})
		}
		rows = slices.DeleteFunc(rows, func(r access.Row) bool { return r.Values[0].AsInt64() == old.Values[0].AsInt64() })
	}
	if err := proj.MarkChanged(at, keyspace.NoTenant(), colState{kv}); err != nil {
		t.Fatal(err)
	}
	return kv, &colTestTxn{pageTestTxn: kv, proj: proj}
}

// colRun is the result of a run of a statement: its rows as text, in order
// when ordered, the reason of its error, and the peak of its working memory.
type colRun struct {
	rows   []string
	reason string
	peak   int64
}

func runCol(t *testing.T, tx Txn, sql string, ordered bool) colRun {
	t.Helper()
	var m *pageTestTxn
	switch tx := tx.(type) {
	case *pageTestTxn:
		m = tx
	case *colTestTxn:
		m = tx.pageTestTxn
	}
	parsed := planSQL(t, m, sql, nil, false)
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	res, err := Execute(tx, acct, parsed, bind.Values(), &pageTestLeader{})
	out := colRun{peak: acct.PeakMemory()}
	if err != nil {
		var e *dberr.Error
		if !errors.As(err, &e) {
			t.Fatalf("%s: %v", sql, err)
		}
		out.reason = fmt.Sprint(e.Reason())
		return out
	}
	for _, row := range res.Rows {
		out.rows = append(out.rows, fmt.Sprint(row))
	}
	if !ordered {
		slices.Sort(out.rows)
	}
	return out
}

// A query over the columnar projection gives the result of the query over
// the KV Store alone: the same rows, the same error, and, for a grouped
// query, the same peak of working memory. The batch terms of WHERE and of
// FILTER keep the order of the evaluation of the terms, so a term that
// fails does not fail for a row that an earlier term drops, and does for a
// row that it keeps. A scan of the candidates of a bitmap reads the files
// in the order of the Row IDs, and a sum of FLOAT64, whose result depends
// on the order of its values, reads every row in the order of the keys
// otherwise.
func TestAQueryOverTheProjectionGivesTheResultOfTheKVStore(t *testing.T) {
	// cols is true for a query that reads batches of the files.
	queries := []struct {
		sql           string
		ordered, cols bool
	}{
		{"SELECT k, count(*) AS c, sum(v) AS s, avg(v) AS a, min(v) AS lo, max(v) AS hi, approx_count_distinct(v) AS d, approx_percentile(v, 0.5) AS p FROM t WHERE v > 10 AND k < 7 GROUP BY k", false, true},
		{"SELECT count(*) FILTER (WHERE v > 500) AS c, sum(v) FILTER (WHERE s IS NULL) AS s, count(s) AS n, max(id) AS m FROM t", false, true},
		{"SELECT k, count(*) AS c FROM t WHERE s = 'x' OR v IN (1, 2, 3) GROUP BY k", false, true},
		{"SELECT k, count(*) AS c FROM t WHERE NOT (v BETWEEN 100 AND 900) AND s IS NOT NULL GROUP BY k", false, true},
		{"SELECT count(*) AS c FROM t WHERE v < 0 AND 100 / (v - v) > 1", false, true},
		{"SELECT count(*) AS c FROM t WHERE v >= 0 AND 100 / (v - v) > 1", false, true},
		{"SELECT count(*) AS c FROM t WHERE 100 / (v - v) > 1 AND v < 0", false, true},
		{"SELECT sum(100 / (v - v)) FILTER (WHERE v < 0) AS s FROM t", false, true},
		{"SELECT sum(f) AS s FROM t WHERE k = 3", false, true},
		{"SELECT sum(f) AS s FROM t WHERE v > 3", false, false},
		{"SELECT id, s, j FROM t WHERE v BETWEEN 100 AND 200", false, true},
		{"SELECT id, s FROM t WHERE k = 4 AND v > 500", false, true},
		{"SELECT id, j FROM t WHERE v > 990 ORDER BY v DESC, id LIMIT 5", true, true},
		{"SELECT id, s FROM t ORDER BY id LIMIT 3", true, false},
		{"SELECT id FROM t LIMIT 0", true, false},
	}
	for seed := range uint64(3) {
		// The last world has no row out of the files.
		kv, col := colWorld(t, 3000, seed, 16, []int{300, 300, 0}[seed])
		for _, q := range queries {
			want := runCol(t, kv, q.sql, q.ordered)
			batches := col.proj.Batches
			got := runCol(t, col, q.sql, q.ordered)
			if read := col.proj.Batches > batches; read != q.cols {
				t.Errorf("seed %d: %s reads batches of the files: %v, want %v", seed, q.sql, read, q.cols)
			}
			if !slices.Equal(got.rows, want.rows) || got.reason != want.reason {
				t.Errorf("seed %d: %s gives %d rows and the error %q over the projection, and %d rows and the error %q over the KV Store", seed, q.sql, len(got.rows), got.reason, len(want.rows), want.reason)
			}
			if strings.Contains(q.sql, "GROUP BY") && got.peak != want.peak {
				t.Errorf("seed %d: %s holds %d bytes over the projection, and %d over the KV Store", seed, q.sql, got.peak, want.peak)
			}
		}
	}
}

// An aggregate over sealed rows reads the batches of the files, whatever
// the size of the values of a JSON column that it does not read, and reads
// no row of the KV Store.
func TestAnAggregateOverSealedRowsReadsNoRowOfTheKVStore(t *testing.T) {
	batches := map[int]int{}
	for _, size := range []int{16, 16 << 10} {
		_, col := colWorld(t, 10_500, 1, size, 0)
		col.points = map[keys.Kind]int{}
		res := runCol(t, col, "SELECT k, count(*) AS c, sum(v) AS s, max(id) AS m FROM t WHERE v > 100 GROUP BY k", false)
		if len(res.rows) == 0 || col.points[keys.TableRow]+col.rows != 0 {
			t.Errorf("an aggregate over %d sealed rows with JSON values of %d bytes gives %d rows, and reads %d rows of the KV Store", 10_500, size, len(res.rows), col.points[keys.TableRow]+col.rows)
		}
		batches[size] = col.proj.Batches
	}
	if batches[16] != batches[16<<10] || batches[16] == 0 {
		t.Errorf("the aggregate reads %v batches for the JSON values of each size", batches)
	}
}

// A query of the top rows by a column of the files reads the late columns
// of the rows of the result alone: at most LIMIT rows of the KV Store.
func TestATopQueryReadsTheLateColumnsOfItsRowsAlone(t *testing.T) {
	kv, col := colWorld(t, 30_000, 2, 64, 0)
	sql := "SELECT id, j FROM t WHERE v > 99 ORDER BY v DESC, id LIMIT 5"
	want := runCol(t, kv, sql, true)
	col.points = map[keys.Kind]int{}
	got := runCol(t, col, sql, true)
	if !slices.Equal(got.rows, want.rows) || len(got.rows) != 5 {
		t.Errorf("%s gives %v over the projection, and %v over the KV Store", sql, got.rows, want.rows)
	}
	if n := col.points[keys.TableRow]; n > 5 {
		t.Errorf("%s reads %d rows of the KV Store, more than 5", sql, n)
	}
}
