package exec

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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

func (c *colTestTxn) Columnar() (txn.Columnar, bool, error) { return c, true, nil }

func (c *colTestTxn) ColumnarView(ids.ObjectID, keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return txn.StateReader(c.proj), true, nil
}

func (c *colTestTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (c *colTestTxn) Projected(id ids.ObjectID) (bool, error) {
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
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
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
			vals[5] = typestest.JSON(`"` + strings.Repeat("j", docBytes) + `"`)
		}
		return vals
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	apply := func(c rowwrite.Change) {
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", c); err != nil {
			t.Fatal(err)
		}
	}
	encode := func(vals []types.Value) opt.Val[rowwrite.CheckedRow] {
		row, err := codec.Encode(at, vals)
		if err != nil {
			t.Fatal(err)
		}
		return checkedRow(t, at, row.Values)
	}
	for id := range int64(n) {
		apply(rowwrite.Change{New: encode(row(id))})
	}
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, 700, colState{kv}); err != nil {
		t.Fatal(err)
	}
	var rows []codec.KVRow
	if err := access.ScanKV(source.TransactionalScan(kv, kv), acct, at, access.Range{Key: catalog.PKKey()}, codec.Every(), nil, func(row codec.KVRow, _ int) (bool, error) {
		rows = append(rows, row)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	for i := range changes {
		old := rows[r.IntN(len(rows))]
		switch i % 3 {
		case 0:
			apply(rowwrite.Change{Old: opt.Some(old), New: encode(row(old.Values()[0].AsInt64()))})
		case 1:
			apply(rowwrite.Change{Old: opt.Some(old)})
		default:
			apply(rowwrite.Change{New: encode(row(int64(n + i)))})
		}
		rows = slices.DeleteFunc(rows, func(r codec.KVRow) bool { return r.Values()[0].AsInt64() == old.Values()[0].AsInt64() })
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
// the KV Store alone: the same rows, the same error, and the same peak of
// working memory. The batch terms of WHERE and of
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
		// Keys that tie: the sort orders the rows that tie by the primary
		// key, and the items read the late columns and fail on those rows
		// alone.
		{"SELECT id, j FROM t WHERE v > 900 ORDER BY v % 7, k + 0 LIMIT 7", true, true},
		{"SELECT id, s, 1000 / (v % 10) AS q FROM t WHERE v >= 0 ORDER BY f IS NULL, k + 0 LIMIT 9", true, true},
		{"SELECT id, 1000 / (v % 50) AS q FROM t WHERE v >= 0 ORDER BY v % 50 LIMIT 3", true, true},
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
			if got.peak != want.peak {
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

// runColParams runs sql as runCol does, with the parameters params.
func runColParams(t *testing.T, tx Txn, sql string, params *bind.ParamValues) colRun {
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
	res, err := Execute(tx, acct, parsed, params, &pageTestLeader{})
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
	slices.Sort(out.rows)
	return out
}

// kvRows returns the rows of the KV Store that col read since its counters
// were reset.
func (c *colTestTxn) kvRows() int { return c.points[keys.TableRow] + c.rows }

// A sort of sealed rows with a large JSON column counts the size of the
// whole row of each row that it holds, as the sort of the rows of the KV
// Store does, and reads the JSON values of the rows of LIMIT alone.
func TestASortOfSealedRowsHoldsTheSizeOfTheWholeRows(t *testing.T) {
	kv, col := colWorld(t, 2000, 4, 16<<10, 0)
	for _, q := range []struct {
		sql   string
		limit bool
	}{
		{"SELECT id, j FROM t WHERE v > 10 ORDER BY v DESC, id LIMIT 5", true},
		{"SELECT id FROM t WHERE v > 10 ORDER BY v DESC, id LIMIT 5", true},
		{"SELECT id, j FROM t ORDER BY f, id", false},
	} {
		want := runCol(t, kv, q.sql, true)
		col.points, col.rows = map[keys.Kind]int{}, 0
		got := runCol(t, col, q.sql, true)
		if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
			t.Errorf("%s holds %d bytes and gives %d rows over the projection, and %d bytes and %d rows over the KV Store", q.sql, got.peak, len(got.rows), want.peak, len(want.rows))
		}
		if n := col.kvRows(); q.limit && n > 5 {
			t.Errorf("%s reads %d rows of the KV Store, more than 5", q.sql, n)
		}
	}
}

// arrWorld returns the KV state of n sealed rows of the table t (id INT64,
// v INT64, arr Nullable(Array(INT64)), PRIMARY KEY (id)), each with an
// Array of elems elements, and its Txn with the projection.
func arrWorld(t *testing.T, n, elems int) (*pageTestTxn, *colTestTxn) {
	t.Helper()
	tbl := catalog.NewTable(43)
	arr := typestest.Must(types.ArrayOf(types.Of(types.Int64)))
	var ids []catalog.ColumnID
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "v", Type: types.Of(types.Int64)},
		{Name: "arr", Type: typestest.Nullable(arr)},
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
	kv := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	es := make([]types.Value, elems)
	for i := range es {
		es[i] = types.Int64Value(int64(i))
	}
	for id := range int64(n) {
		row, err := codec.Encode(at, []types.Value{types.Int64Value(id), types.Int64Value(id % 97), types.ArrayValue(es)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, 700, colState{kv}); err != nil {
		t.Fatal(err)
	}
	return kv, &colTestTxn{pageTestTxn: kv, proj: proj}
}

// The size of a row of an Array counts each element, which its encoding in
// the KV Store does not: a sort of sealed rows over the limit of the
// working memory fails at the same size as the sort of the KV Store.
func TestASortOfSealedArraysFailsAtTheLimitOfTheKVStore(t *testing.T) {
	kv, col := arrWorld(t, 2500, 500)
	for _, sql := range []string{
		"SELECT id, arr FROM t WHERE v >= 0 ORDER BY v DESC, id",
		"SELECT id FROM t WHERE v >= 0 ORDER BY v DESC, id",
	} {
		want := runCol(t, kv, sql, true)
		batches := col.proj.Batches
		got := runCol(t, col, sql, true)
		if col.proj.Batches == batches {
			t.Errorf("%s reads no batch of the files", sql)
		}
		if want.reason != fmt.Sprint(reasons.SizeLimitExceeded) || got.reason != want.reason || got.peak != want.peak {
			t.Errorf("%s fails with %q at %d bytes over the projection, and with %q at %d bytes over the KV Store", sql, got.reason, got.peak, want.reason, want.peak)
		}
	}
}

// After a column is added to the table or dropped from it, the rows of the
// files have the values of the seal: a sort reads the rows that it holds
// from the KV Store, and holds the size that the sort of the KV Store
// holds.
func TestASortAfterAChangeOfTheColumnsHoldsTheSizeOfTheKVStore(t *testing.T) {
	for _, change := range []string{"add", "drop"} {
		kv, col := colWorld(t, 3000, 6, 16, 300)
		def := *kv.cat.(oneTable).t
		def.Columns = slices.Clone(def.Columns)
		switch change {
		case "add":
			def.MaxColumnID++
			def.Columns = append(def.Columns, catalog.Column{ID: def.MaxColumnID, Name: "x", Type: typestest.Nullable(types.Of(types.Int64)), HasOriginDefault: true})
		case "drop":
			// The column f.
			def.Columns = slices.Delete(def.Columns, 3, 4)
		}
		kv.cat = oneTable{t: &def}
		for _, sql := range []string{
			"SELECT id, j FROM t WHERE v > 10 ORDER BY v DESC, id LIMIT 5",
			"SELECT id, s FROM t ORDER BY v, id",
			"SELECT id FROM t WHERE k = 3 ORDER BY v DESC, id",
		} {
			want := runCol(t, kv, sql, true)
			got := runCol(t, col, sql, true)
			if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
				t.Errorf("%s column: %s holds %d bytes and gives %d rows over the projection, and %d bytes and %d rows over the KV Store", change, sql, got.peak, len(got.rows), want.peak, len(want.rows))
			}
		}
	}
}

// A scan of sealed rows reads no row of the KV Store for a column that no
// node reads, under ORDER BY too, and for a column that only an OPTIONAL
// item that the run omits reads: by a scan of every row and through the
// candidates of a bitmap. When the keys of the bitmap hold the other
// columns, the run reads those keys alone, as the statement without the
// item does: no file and no row.
func TestAScanOfSealedRowsLeavesOutTheColumnsThatTheRunDoesNotRead(t *testing.T) {
	kv, col := colWorld(t, 5000, 7, 64, 0)
	omitted := &bind.ParamValues{Values: []types.Value{types.Null()}, Omitted: bind.OptionalMask{1}}
	sent := bind.Values(types.StringValue("x"))
	for _, q := range []struct {
		sql    string
		params *bind.ParamValues
		reads  bool
		cover  bool
	}{
		{"SELECT id FROM t WHERE v > 99 ORDER BY v DESC, id LIMIT 5", nil, false, false},
		{"SELECT id FROM t WHERE k = 5 ORDER BY v DESC, id LIMIT 5", nil, false, false},
		{"SELECT id FROM t WHERE k = 5 ORDER BY v DESC, id", nil, false, false},
		{"SELECT id FROM t WHERE v > 99 AND OPTIONAL (j->>'k' = $k)", omitted, false, false},
		{"SELECT id FROM t WHERE k = 5 AND OPTIONAL (j->>'k' = $k)", omitted, false, true},
		{"SELECT id FROM t WHERE v > 99 AND OPTIONAL (j->>'k' = $k)", sent, true, false},
		{"SELECT count(*) AS c FROM t WHERE k = 5 AND OPTIONAL (j->>'k' = $k)", omitted, false, true},
		{"SELECT k, sum(v + 1) AS s FROM t WHERE v > 99 AND OPTIONAL (j->>'k' = $k) GROUP BY k", omitted, false, false},
		{"SELECT k, sum(v + 1) AS s FROM t WHERE v > 99 AND OPTIONAL (j->>'k' = $k) GROUP BY k", sent, true, false},
		{"SELECT k, sum(v + 1) AS s FROM t GROUP BY k HAVING OPTIONAL (count(j->>'k') > $p)", omitted, false, false},
	} {
		params := q.params
		if params == nil {
			params = bind.Values()
		}
		want := runColParams(t, kv, q.sql, params)
		col.points, col.rows = map[keys.Kind]int{}, 0
		batches := col.proj.Batches
		got := runColParams(t, col, q.sql, params)
		if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
			t.Errorf("%s gives %d rows and holds %d bytes over the projection, and %d rows and %d bytes over the KV Store", q.sql, len(got.rows), got.peak, len(want.rows), want.peak)
		}
		if q.cover {
			if col.proj.Batches != batches || col.kvRows() > 0 {
				t.Errorf("%s reads %d batches of the files and %d rows of the KV Store, want the keys of its bitmap alone", q.sql, col.proj.Batches-batches, col.kvRows())
			}
			continue
		}
		if col.proj.Batches == batches {
			t.Errorf("%s reads no batch of the files", q.sql)
		}
		if n := col.kvRows() + col.points[keys.RowIdMap]; (n > 0) != q.reads {
			t.Errorf("%s reads %d keys of the rows and the row_id_map of the KV Store, want reads %v", q.sql, n, q.reads)
		}
	}
}

// A column that only the items of the SELECT and an OPTIONAL item of WHERE
// read, and whose values the files do not hold, is a late column of the
// rows of the result in a run that omits the item: the query of the top
// rows reads it for the rows of LIMIT alone. A run with the item reads it
// for each row that WHERE evaluates.
func TestAnOmittedOptionalItemLeavesItsColumnToTheResult(t *testing.T) {
	kv, col := colWorld(t, 3000, 12, 64, 0)
	sql := "SELECT id, j FROM t WHERE v > 99 AND OPTIONAL (j->>'k' = $k) ORDER BY v DESC, id LIMIT 5"
	for _, q := range []struct {
		params *bind.ParamValues
		most   int
	}{
		{&bind.ParamValues{Values: []types.Value{types.Null()}, Omitted: bind.OptionalMask{1}}, 5},
		{bind.Values(types.StringValue("x")), 3000},
	} {
		want := runColParams(t, kv, sql, q.params)
		col.points, col.rows = map[keys.Kind]int{}, 0
		got := runColParams(t, col, sql, q.params)
		if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
			t.Errorf("%s gives %v and holds %d bytes over the projection, and %v and %d bytes over the KV Store", sql, got.rows, got.peak, want.rows, want.peak)
		}
		if n := col.kvRows(); n > q.most || q.most == 5 && len(got.rows) != 5 {
			t.Errorf("%s with %v reads %d rows of the KV Store, more than %d", sql, q.params, n, q.most)
		}
	}
}

// A comparison of arithmetic of a column skips the Row Groups whose
// ZoneMaps hold no value for which it is TRUE or fails: the Row Groups of
// the values that overflow stay, so the query fails as the query of the KV
// Store does.
func TestAComparisonOfArithmeticSkipsRowGroups(t *testing.T) {
	kv, col := colWorld(t, 3000, 8, 16, 0)
	for _, q := range []struct {
		sql  string
		none bool
	}{
		{"SELECT count(*) AS c FROM t WHERE v + 10 < -90", true},
		{"SELECT id FROM t WHERE 10 + v < -90", true},
		// A NULL of v reaches the term after it.
		{"SELECT count(*) AS c FROM t WHERE v + 10 < -90 AND 100 / (v - v) > 1", false},
		{"SELECT count(*) AS c FROM t WHERE v + 10 < -90 AND v IS NOT NULL AND 100 / (v - v) > 1", false},
		{"SELECT count(*) AS c FROM t WHERE v - 10 > 980", false},
		{"SELECT count(*) AS c FROM t WHERE v + 9223372036854775000 < 0", false},
		{"SELECT id FROM t WHERE v + 9223372036854775000 < 0", false},
		{"SELECT k, count(*) AS c FROM t WHERE f >= 0 AND v + 10 < -90 GROUP BY k", true},
		{"SELECT k, count(*) AS c FROM t WHERE 100 / (v - v) > 1 AND v + 10 < -90 GROUP BY k", false},
	} {
		want := runCol(t, kv, q.sql, false)
		col.proj.RowGroups = 0
		batches := col.proj.Batches
		got := runCol(t, col, q.sql, false)
		if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
			t.Errorf("%s gives %v and the error %q over the projection, and %v and the error %q over the KV Store", q.sql, got.rows, got.reason, want.rows, want.reason)
		}
		if opened := col.proj.RowGroups; (opened == 0) != q.none {
			t.Errorf("%s opens %d Row Groups, want none: %v", q.sql, opened, q.none)
		}
		if !q.none && col.proj.Batches == batches {
			t.Errorf("%s reads no batch of the files", q.sql)
		}
	}
}

// An aggregate of an OPTIONAL item that the run omits takes no part in the
// batches of a Group: its argument, which the files do not hold, reads no
// row of the KV Store.
func TestAnOmittedOptionalAggregateReadsNoRow(t *testing.T) {
	kv, col := colWorld(t, 3000, 9, 64, 0)
	sql := "SELECT k, count(*) AS c FROM t GROUP BY k HAVING OPTIONAL (count(j->>'k') > $p)"
	omitted := &bind.ParamValues{Values: []types.Value{types.Null()}, Omitted: bind.OptionalMask{1}}
	want := runColParams(t, kv, sql, omitted)
	col.points, col.rows = map[keys.Kind]int{}, 0
	batches := col.proj.Batches
	got := runColParams(t, col, sql, omitted)
	if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
		t.Errorf("%s gives %d rows and the error %q over the projection, and %d rows and the error %q over the KV Store", sql, len(got.rows), got.reason, len(want.rows), want.reason)
	}
	if n := col.kvRows(); n != 0 || col.proj.Batches == batches {
		t.Errorf("%s reads %d rows of the KV Store, and %d batches of the files", sql, n, col.proj.Batches-batches)
	}
	sent := bind.Values(types.Int64Value(100))
	want = runColParams(t, kv, sql, sent)
	got = runColParams(t, col, sql, sent)
	if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
		t.Errorf("%s with the item gives %d rows over the projection, and %d rows over the KV Store", sql, len(got.rows), len(want.rows))
	}
}

// A Project that evaluates its items in batches holds the rows of its
// input by the size of the row in the table, which the files do not store
// for a row of some columns: its scan reads the KV Store, and holds what
// the query over the KV Store holds.
func TestABatchOfItemsHoldsTheSizeOfTheRowsOfTheKVStore(t *testing.T) {
	kv, col := colWorld(t, 3000, 10, 64, 300)
	for _, sql := range []string{
		"SELECT id, (SELECT count(*) FROM t AS u WHERE u.id = t.id) AS c FROM t WHERE v > 500 LIMIT 50",
		"SELECT id, (SELECT count(*) FROM t AS u WHERE u.id = t.id) AS c FROM t WHERE k = 3 LIMIT 50",
	} {
		want := runCol(t, kv, sql, false)
		got := runCol(t, col, sql, false)
		if got.reason != want.reason || got.peak != want.peak || len(got.rows) != len(want.rows) {
			t.Errorf("%s holds %d bytes and gives %d rows over the projection, and %d bytes and %d rows over the KV Store", sql, got.peak, len(got.rows), want.peak, len(want.rows))
		}
	}
}

// arrivalWorld returns the KV state of the rows vals of the table tbl,
// written in their order and sealed, so that the order of their Row IDs is
// not the order of their keys, and its Txn with the projection.
func arrivalWorld(t *testing.T, tbl *catalog.Table, vals ...[]types.Value) (*pageTestTxn, *colTestTxn) {
	t.Helper()
	kv := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	for _, v := range vals {
		row, err := codec.Encode(at, v)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, 700, colState{kv}); err != nil {
		t.Fatal(err)
	}
	return kv, &colTestTxn{pageTestTxn: kv, proj: proj}
}

// LIMIT keeps the first rows of the order of the keys, and the statement
// evaluates WHERE and the items of the SELECT on those rows alone. So a
// query with LIMIT and no ORDER BY reads the rows in the order of the keys,
// and gives the rows and the error of the KV Store, also when the order of
// the Row IDs of the files is another. A query with ORDER BY reads the
// files: a sort whose keys can tie sorts the rows that tie by the primary
// key, and so gives the rows and the error of the KV Store too.
func TestALimitGivesTheRowsAndTheErrorOfTheKVStore(t *testing.T) {
	row := func(id, k int64) []types.Value {
		return []types.Value{types.Int64Value(id), types.Int64Value(k), types.Int64Value(10), types.Null(), types.Null(), types.Null()}
	}
	// The row with the key 2 has the first Row ID, and the row with the
	// key 1, whose k is 0, the second.
	kv, col := arrivalWorld(t, colTable(t), row(2, 1), row(1, 0))
	for _, q := range []struct {
		sql  string
		cols bool
	}{
		{"SELECT id FROM t WHERE v > 0 AND 1 / k > 0 LIMIT 1", false},
		{"SELECT id, 1 / k FROM t WHERE v > 0 LIMIT 1", false},
		{"SELECT id FROM t WHERE v > 0 LIMIT 1", false},
		{"SELECT id, 1 / k FROM t WHERE v > 0 ORDER BY v LIMIT 1", true},
		{"SELECT id FROM t WHERE v > 0 ORDER BY v LIMIT 1", true},
		{"SELECT id, 1 / k FROM t WHERE v > 0 ORDER BY v DESC, id LIMIT 5", true},
	} {
		want := runCol(t, kv, q.sql, true)
		batches := col.proj.Batches
		got := runCol(t, col, q.sql, true)
		if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
			t.Errorf("%s gives %v, %q, and holds %d bytes over the projection, and %v, %q, and %d bytes over the KV Store", q.sql, got.rows, got.reason, got.peak, want.rows, want.reason, want.peak)
		}
		if read := col.proj.Batches > batches; read != q.cols {
			t.Errorf("%s reads batches of the files: %v, want %v", q.sql, read, q.cols)
		}
	}
}

// A Sort whose rows come through the Project of a WITH or of a part of a
// UNION holds them by the size that the Project gives, from the size of
// the row in the table, which the files do not store: its scans read the
// KV Store, and the Sort holds what it holds over the KV Store. So does
// ARRAY(<query>), which holds the rows of its query. The files
// hold each column of the table, so a scan of whole rows could read them.
func TestASortOfAProjectHoldsTheSizeOfTheKVStore(t *testing.T) {
	// The table t: id INT64, k INT64, c1 INT64, ..., c8 INT64,
	// PRIMARY KEY (id), INDEX (k).
	tbl := catalog.NewTable(42)
	var ids []catalog.ColumnID
	for _, name := range []string{"id", "k", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"} {
		id, err := tbl.AddColumn(name, types.Of(types.Int64))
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
	var rows [][]types.Value
	for id := range int64(2000) {
		row := []types.Value{types.Int64Value(id), types.Int64Value(id % 3)}
		for c := range int64(8) {
			row = append(row, types.Int64Value(id*c))
		}
		rows = append(rows, row)
	}
	kv, col := arrivalWorld(t, tbl, rows...)
	for _, sql := range []string{
		"WITH w AS (SELECT id FROM t WHERE k = 0) SELECT id FROM w ORDER BY id",
		"SELECT id FROM t WHERE k = 0 UNION ALL SELECT id FROM t WHERE k = 1 ORDER BY id",
		"SELECT id FROM t WHERE k = 2 UNION SELECT id FROM t WHERE k = 1 ORDER BY id",
		"WITH w AS (SELECT id, c1 FROM t WHERE k = 2) SELECT id FROM w ORDER BY c1, id LIMIT 30",
		"SELECT ARRAY(SELECT y.id FROM t AS y WHERE y.k = 0) AS a FROM t WHERE id = 3",
	} {
		want := runCol(t, kv, sql, true)
		got := runCol(t, col, sql, true)
		if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak || len(want.rows) == 0 {
			t.Errorf("%s holds %d bytes and gives %d rows over the projection, and %d bytes and %d rows over the KV Store", sql, got.peak, len(got.rows), want.peak, len(want.rows))
		}
	}
	// A Sort of the rows of the scan holds them by the size that the files
	// store, and reads the files.
	sql := "SELECT id FROM t WHERE k = 0 ORDER BY c1 DESC, id"
	want := runCol(t, kv, sql, true)
	batches := col.proj.Batches
	col.points, col.rows = map[keys.Kind]int{}, 0
	got := runCol(t, col, sql, true)
	if !slices.Equal(got.rows, want.rows) || got.peak != want.peak || col.kvRows() != 0 {
		t.Errorf("%s holds %d bytes and reads %d rows of the KV Store and %d batches over the projection, and holds %d bytes over the KV Store", sql, got.peak, col.kvRows(), col.proj.Batches-batches, want.peak)
	}
}

// A subquery whose result the statement keeps, IN (<query>) and a subquery
// that gives one value, holds the values that it keeps by their own size:
// over the projection it gives the rows, the error, and the peak of the
// working memory that it gives over the KV Store, at the limit of the
// working memory too. Its scan reads the columns that it uses alone, so a
// scan through the entries of a unique constraint that hold them reads no
// row.
func TestAKeptSubqueryGivesTheResultOfTheKVStore(t *testing.T) {
	// The table t: id INT64, k INT64, arr Nullable(Array(INT64)),
	// e Nullable(STRING), PRIMARY KEY (id), UNIQUE (e).
	tbl := catalog.NewTable(42)
	arr := typestest.Must(types.ArrayOf(types.Of(types.Int64)))
	var ids []catalog.ColumnID
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "k", Type: types.Of(types.Int64)},
		{Name: "arr", Type: typestest.Nullable(arr)},
		{Name: "e", Type: typestest.Nullable(types.Of(types.String))},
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
	if _, err := tbl.AddUnique("t_e_key", ids[3:4]); err != nil {
		t.Fatal(err)
	}
	// Each Array is another value of 1000 elements, which the working
	// memory counts by about 64 KiB: the values of 1400 rows are over the
	// limit, and those of 700 are not.
	const n, elems = 1400, 1000
	rows := make([][]types.Value, n)
	for id := range int64(n) {
		es := make([]types.Value, elems)
		es[0] = types.Int64Value(id)
		for i := 1; i < elems; i++ {
			es[i] = types.Int64Value(int64(i))
		}
		rows[id] = []types.Value{types.Int64Value(id), types.Int64Value(id % 2), types.ArrayValue(es), types.StringValue(fmt.Sprintf("e%04d", id))}
	}
	kv, col := arrivalWorld(t, tbl, rows...)
	for _, q := range []struct {
		sql    string
		reason string
	}{
		{"SELECT count(*) AS c FROM t WHERE arr IN (SELECT y.arr FROM t AS y)", fmt.Sprint(reasons.SizeLimitExceeded)},
		{"SELECT count(*) AS c FROM t WHERE arr IN (SELECT y.arr FROM t AS y WHERE y.k = 0)", ""},
		{"SELECT count(*) AS c FROM t WHERE NOT (arr IN (SELECT y.arr FROM t AS y WHERE y.k = 1))", ""},
		{"SELECT id FROM t WHERE e = (SELECT max(y.e) FROM t AS y WHERE y.k = 0)", ""},
		{"SELECT id FROM t WHERE arr = (SELECT y.arr FROM t AS y WHERE y.id = 7)", ""},
	} {
		want := runCol(t, kv, q.sql, false)
		got := runCol(t, col, q.sql, false)
		if want.reason != q.reason || !slices.Equal(got.rows, want.rows) || got.reason != want.reason || got.peak != want.peak {
			t.Errorf("%s gives %d rows, %q, and holds %d bytes over the projection, and %d rows, %q, and %d bytes over the KV Store; want %q", q.sql, len(got.rows), got.reason, got.peak, len(want.rows), want.reason, want.peak, q.reason)
		}
	}
	for _, sql := range []string{
		"SELECT count(*) AS c FROM t WHERE id IN (SELECT y.id FROM t AS y WHERE y.e > 'e0700')",
		"SELECT k FROM t WHERE id = (SELECT y.id FROM t AS y WHERE y.e = 'e0007')",
	} {
		want := runCol(t, kv, sql, false)
		col.points, col.rows = map[keys.Kind]int{}, 0
		got := runCol(t, col, sql, false)
		if len(want.rows) == 0 || want.reason != "" || !slices.Equal(got.rows, want.rows) || got.peak != want.peak {
			t.Errorf("%s gives %v and holds %d bytes over the projection, and %v, %q, and %d bytes over the KV Store", sql, got.rows, got.peak, want.rows, want.reason, want.peak)
		}
		if n := col.points[keys.TableRow]; n != 0 {
			t.Errorf("%s reads %d rows by their keys, want the entries of t_e_key alone for its subquery", sql, n)
		}
	}
}

type failingColumnarTxn struct {
	*pageTestTxn
	err       error
	failProj  bool
	colCalls  int
	projCalls int
	rowReads  int
}

func (f *failingColumnarTxn) Columnar() (txn.Columnar, bool, error) {
	f.colCalls++
	if !f.failProj {
		if f.colCalls == 1 {
			return nil, false, f.err
		}
		return nil, false, nil
	}
	return f, true, nil
}

func (f *failingColumnarTxn) ColumnarView(ids.ObjectID, keyspace.Tenant) (txn.ColumnarReader, bool, error) {
	return nil, false, f.err
}

func (f *failingColumnarTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func (f *failingColumnarTxn) Projected(ids.ObjectID) (bool, error) {
	f.projCalls++
	if f.failProj && f.projCalls == 1 {
		return false, f.err
	}
	return false, nil
}

func (f *failingColumnarTxn) countRowReads(fn func(key, value []byte) error) func(key, value []byte) error {
	return func(key, value []byte) error {
		if k, _ := keys.KindOf(key); k == keys.TableRow {
			f.rowReads++
		}
		return fn(key, value)
	}
}

func (f *failingColumnarTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return f.pageTestTxn.Scan(src, lower, upper, f.countRowReads(fn))
}

func (f *failingColumnarTxn) ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return f.pageTestTxn.ScanReverse(src, lower, upper, f.countRowReads(fn))
}

func (f *failingColumnarTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return f.pageTestTxn.LookupRange(lower, upper, f.countRowReads(fn))
}

func (f *failingColumnarTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return f.pageTestTxn.LookupRangeReverse(lower, upper, f.countRowReads(fn))
}

func (f *failingColumnarTxn) Cursor() (txn.ReadCursor, error) {
	c, err := f.pageTestTxn.Cursor()
	if err != nil {
		return nil, err
	}
	return &failingColumnarCursor{ReadCursor: c, f: f}, nil
}

type failingColumnarCursor struct {
	txn.ReadCursor
	f *failingColumnarTxn
}

func (c *failingColumnarCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.ReadCursor.LookupRange(lower, upper, c.f.countRowReads(fn))
}

func (c *failingColumnarCursor) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.ReadCursor.LookupRangeReverse(lower, upper, c.f.countRowReads(fn))
}

// TestColumnarErrorPropagates verifies that a one-shot failure from
// Txn.Columnar or Columnar.Projected aborts columnar filter, group, scan,
// bitmap, and key-order pagination paths instead of swallowing the error and
// falling back to the KV Store.
func TestColumnarErrorPropagates(t *testing.T) {
	want := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	kv, _ := colWorld(t, 10, 1, 16, 0)
	tbl := kv.cat.(oneTable).t
	for _, mode := range []struct {
		name     string
		failProj bool
	}{
		{name: "Columnar error"},
		{name: "Projected error", failProj: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			queries := []struct {
				sql  string
				page bool
			}{
				{sql: "SELECT id FROM t WHERE v > 1"},
				{sql: "SELECT k, count(*) FROM t GROUP BY k"},
				{sql: "SELECT id FROM t ORDER BY v"},
				{sql: "SELECT id FROM t WHERE k = 1 ORDER BY k, id", page: true},
			}
			if !mode.failProj {
				queries = append(queries, struct {
					sql  string
					page bool
				}{sql: "SELECT id FROM t WHERE k = 1"})
			}
			for _, q := range queries {
				tx := &failingColumnarTxn{pageTestTxn: kv, err: want, failProj: mode.failProj}
				parsed := planSQL(t, kv, q.sql, nil, q.page)
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				var err error
				if q.page {
					_, err = ExecutePage(tx, acct, parsed, bind.Values(), &pageTestLeader{}, PageRequest{Size: 2})
				} else {
					_, err = Execute(tx, acct, parsed, bind.Values(), &pageTestLeader{})
				}
				if !errors.Is(err, want) {
					t.Errorf("%s (page=%v): err = %v, want %v (colCalls=%d projCalls=%d rowReads=%d)", q.sql, q.page, err, want, tx.colCalls, tx.projCalls, tx.rowReads)
				}
				if tx.colCalls == 0 || mode.failProj && tx.projCalls == 0 {
					t.Errorf("%s (page=%v): columnar check never ran (colCalls=%d projCalls=%d)", q.sql, q.page, tx.colCalls, tx.projCalls)
				}
				if tx.rowReads != 0 {
					t.Errorf("%s (page=%v): read %d KV rows, want 0", q.sql, q.page, tx.rowReads)
				}
			}
			// Exercise both allowSized=true (page) and allowSized=false (scan/bitmap)
			// directly so a Projected error can never collapse to false.
			for _, allowSized := range []bool{false, true} {
				tx := &failingColumnarTxn{pageTestTxn: kv, err: want, failProj: mode.failProj}
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				sc := &tableScanner{
					tx:        Transactional(tx),
					acct:      acct,
					tables:    nil,
					cursors:   nil,
					fences:    nil,
					semis:     nil,
					wants:     nil,
					lacksLate: nil,
				}
				if _, err := sc.columnar(&plan.Scan{Table: bind.Table{TableRef: catalog.TableRef{Def: tbl}}}, allowSized, true); !errors.Is(err, want) {
					t.Errorf("columnar(allowSized=%v, needProjected=true) = %v, want %v", allowSized, err, want)
				}
			}
		})
	}
}

type failingHasRowsTxn struct {
	*pageTestTxn
	failErr error
}

func (f *failingHasRowsTxn) LookupRange(_, _ []byte, fn func(key, value []byte) error) error {
	if f.failErr != nil {
		err := f.failErr
		f.failErr = nil
		return err
	}
	return fn([]byte{1}, []byte{1})
}

func TestTenantFoldRowReturnsErrorWithoutCachingFailure(t *testing.T) {
	tbl := catalog.NewTable(21)
	tbl.TenantType, tbl.TenantColumn = typestest.TenantTypeID, 1
	tbl.Columns = []catalog.Column{
		{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String))},
		{ID: 2, Name: "id", Type: types.Of(types.Int64)},
	}
	tbl.PrimaryKey = catalog.PrimaryKey{Name: "pk", Columns: []catalog.ColumnID{2}}
	tn := tenantKey(t, "acme")
	kv := newPageTestTxn(oneTable{t: tbl})
	kv.tenant = tn

	want := errors.New("has rows failed")
	tx := &failingHasRowsTxn{pageTestTxn: kv, failErr: want}
	acct := account.NewRequest(t.Context(), tn, account.User).Transaction(func() error { return nil }).Statement()
	sc := &tableScanner{
		tx:        Transactional(tx),
		acct:      acct,
		tables:    newTableCache(tn),
		cursors:   nil,
		fences:    nil,
		semis:     nil,
		wants:     nil,
		lacksLate: nil,
	}
	fold := sc.tenantFold(&plan.Scan{Table: bind.Table{TableRef: catalog.TableRef{Def: tbl, Name: "public.t"}, Scoped: true}}, &bind.Env{})

	if row, err := fold.row(); row != nil || !errors.Is(err, want) {
		t.Fatalf("first row() = (%v, %v), want (nil, %v)", row, err, want)
	}
	row, err := fold.row()
	if err != nil || len(row) != 2 || row[0].AsString() != "acme" {
		t.Fatalf("retry row() = (%v, %v), want tenant row for acme", row, err)
	}
}

// sealColRows builds n sealed rows packed into one Row Group of rowGroupRows
// rows with even v values in [0, 1000] and short s strings ("abcdefghij").
func sealColRows(t *testing.T, n, rowGroupRows int) *colTestTxn {
	t.Helper()
	tbl := colTable(t)
	kv := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	for id := range int64(n) {
		vals := []types.Value{
			types.Int64Value(id),
			types.Int64Value(id % 10),
			types.Int64Value((id % 501) * 2),
			types.Float64Value(float64(id)),
			types.StringValue("abcdefghij"),
			types.Null(),
		}
		row, err := codec.Encode(at, vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(kv, acct, &at, "VALUES", rowwrite.Change{New: checkedRow(t, at, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	proj := accesstest.New()
	if err := proj.Seal(at, keyspace.NoTenant(), kv.nextNum, rowGroupRows, colState{kv}); err != nil {
		t.Fatal(err)
	}
	return &colTestTxn{pageTestTxn: kv, proj: proj}
}

type countingWork struct {
	passes int
	at     int
	err    error
}

func (w *countingWork) Pass(int) error {
	w.passes++
	if w.passes == w.at {
		return w.err
	}
	return nil
}

func (*countingWork) RecordComputedValue(int) {}

func TestColumnarZeroMatchFilterAndGroupCheckEveryBatch(t *testing.T) {
	const (
		totalRows = 10 * colpart.MaxBatchRows
		batches   = 10
	)
	col := sealColRows(t, totalRows, totalRows)
	// ZoneMap covers [0, 1000], so v = 501 is never pruned yet matches 0 even rows.
	for _, sql := range []string{
		"SELECT id FROM t WHERE v = 501",
		"SELECT k, count(*) AS c FROM t WHERE v = 501 GROUP BY k",
	} {
		t.Run(sql, func(t *testing.T) {
			parsed := planSQL(t, col.pageTestTxn, sql, nil, false)
			col.proj.Batches = 0
			checks := 0
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
				checks++
				return nil
			}).Statement()
			res, err := Execute(col, acct, parsed, bind.Values(), &pageTestLeader{})
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 0 {
				t.Fatalf("got %d rows, want 0", len(res.Rows))
			}
			if col.proj.Batches != batches {
				t.Fatalf("proj.Batches = %d, want %d", col.proj.Batches, batches)
			}
			if checks < batches {
				t.Errorf("expiry checks = %d, want >= %d", checks, batches)
			}

			// Expiring on the first check aborts within one batch.
			expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
			col.proj.Batches = 0
			expChecks := 0
			expAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
				expChecks++
				return expired
			}).Statement()
			if _, err := Execute(col, expAcct, parsed, bind.Values(), &pageTestLeader{}); !errors.Is(err, expired) {
				t.Fatalf("Execute after expiry = %v, want %v", err, expired)
			}
			if col.proj.Batches > 1 || expChecks != 1 {
				t.Errorf("after expiry: batches=%d checks=%d, want batches<=1 checks=1", col.proj.Batches, expChecks)
			}
		})
	}
}

func TestColumnarScanWith200LikeTermsCountsSmallSteps(t *testing.T) {
	const (
		totalRows = 400
		terms     = 200
	)
	col := sealColRows(t, totalRows, totalRows)
	conds := make([]string, terms)
	for i := range conds {
		conds[i] = "s LIKE '%z%'"
	}
	sql := "SELECT id FROM t WHERE " + strings.Join(conds, " OR ")
	parsed := planSQL(t, col.pageTestTxn, sql, nil, false)
	sel := parsed.(*plan.Select)

	// (a) Counting bind.Work observes >= (rows * terms) / 32 Pass calls.
	spy := &countingWork{}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	r := newIsolatedRun(Transactional(col), acct, &pageTestLeader{}, nil, nil, newTableCache(col.Tenant()), false)
	env := &bind.Env{Work: spy, Queries: testQueriesOf(r)}
	if err := r.rows(sel.Root, env, nil, func([]types.Value, int) (bool, error) { return true, nil }); err != nil {
		t.Fatalf("run: %v", err)
	}
	if want := (totalRows * terms) / 32; spy.passes < want {
		t.Errorf("LIKE Work.Pass calls = %d, want >= %d", spy.passes, want)
	}

	// (b) Error on first Work.Pass stops within 1 row.
	stopErr := errors.New("stopped")
	failFirst := &countingWork{at: 1, err: stopErr}
	col.proj.Batches = 0
	var rowsSeen int
	rFail := newIsolatedRun(Transactional(col), acct, &pageTestLeader{}, nil, nil, newTableCache(col.Tenant()), false)
	origRows := col.rows
	err := rFail.rows(sel.Root, &bind.Env{Work: failFirst, Queries: testQueriesOf(rFail)}, nil, func([]types.Value, int) (bool, error) {
		rowsSeen++
		return true, nil
	})
	if !errors.Is(err, stopErr) || failFirst.passes != 1 || rowsSeen != 0 || col.rows != origRows {
		t.Errorf("failFirst = (err=%v, passes=%d, rowsSeen=%d, kvRows=%d), want (stopErr, 1, 0, %d)", err, failFirst.passes, rowsSeen, col.rows, origRows)
	}

	// (c) Real account expiring on first expiry check aborts promptly with 0 rows.
	expired := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	realChecks := 0
	expAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		realChecks++
		return expired
	}).Statement()
	res, err := Execute(col, expAcct, parsed, bind.Values(), &pageTestLeader{})
	if !errors.Is(err, expired) || realChecks != 1 || len(res.Rows) != 0 {
		t.Errorf("real expiry = (err=%v, checks=%d, rows=%d), want (expired, 1, 0)", err, realChecks, len(res.Rows))
	}
}
