package exec

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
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
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// tsWorld returns the KV state of n sealed rows of the table t
//
//	id INT64, ts Nullable(TIMESTAMP), a Nullable(INT64), b INT64,
//	f Nullable(FLOAT64), PRIMARY KEY (id)
//
// from the seed seed, with some rows updated or deleted after the seal,
// and its Txn with the projection. A few values of a and b are large, so
// that a + b, a - b, and a * b fail for their rows.
func tsWorld(t *testing.T, n int, seed uint64) (*pageTestTxn, *colTestTxn) {
	t.Helper()
	tbl := catalog.NewTable(44)
	var ids []catalog.ColumnID
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "ts", Type: typestest.Nullable(types.Of(types.Timestamp))},
		{Name: "a", Type: typestest.Nullable(types.Of(types.Int64))},
		{Name: "b", Type: types.Of(types.Int64)},
		{Name: "f", Type: typestest.Nullable(types.Of(types.Float64))},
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
	r := rand.New(rand.NewPCG(seed, 9))
	big := func() int64 {
		if r.IntN(200) == 0 {
			return math.MaxInt64 - int64(r.IntN(3))
		}
		return int64(r.IntN(2000)) - 1000
	}
	row := func(id int64) []types.Value {
		vals := []types.Value{types.Int64Value(id), types.Null(), types.Null(), types.Int64Value(big()), types.Null()}
		if r.IntN(10) > 0 {
			// Four days from 2026-01-01, at a random microsecond.
			ts, _ := timeval.TimestampFromMicros(1_767_225_600_000_000 + r.Int64N(4*86_400_000_000))
			vals[1] = types.TimestampValue(ts)
		}
		if r.IntN(8) > 0 {
			vals[2] = types.Int64Value(big())
		}
		if r.IntN(6) > 0 {
			vals[4] = types.Float64Value(float64(r.IntN(1<<16)) / 8)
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
	for i := range n / 20 {
		old := rows[r.IntN(len(rows))]
		if i%2 == 0 {
			apply(rowwrite.Change{Old: opt.Some(old), New: encode(row(old.Values()[0].AsInt64()))})
		} else {
			apply(rowwrite.Change{Old: opt.Some(old)})
		}
		rows = slices.DeleteFunc(rows, func(r codec.KVRow) bool { return r.Values()[0].AsInt64() == old.Values()[0].AsInt64() })
	}
	if err := proj.MarkChanged(at, keyspace.NoTenant(), colState{kv}); err != nil {
		t.Fatal(err)
	}
	return kv, &colTestTxn{pageTestTxn: kv, proj: proj}
}

// planGroup returns the Group of the plan p, or nil.
func planGroup(p plan.Plan) *plan.Group {
	var find func(n plan.Node) *plan.Group
	find = func(n plan.Node) *plan.Group {
		if g, ok := n.(*plan.Group); ok {
			return g
		}
		for _, in := range n.Inputs() {
			if g := find(in); g != nil {
				return g
			}
		}
		return nil
	}
	return find(p.(*plan.Select).Root)
}

// A Group over the projection computes its keys of date_trunc and of
// time_bucket, and its arguments of arithmetic, from the values of the
// batches, and gives the result of the Group over the KV Store: the same
// groups, the same values, and the same error, also for an argument that
// fails for a row, which WHERE or FILTER can drop before it fails. IS [NOT]
// DISTINCT FROM is a batch term, NULL included. The queries take no sum of
// FLOAT64, whose result depends on the order of its values.
func TestAGroupOfComputedKeysAndArgumentsGivesTheResultOfTheKVStore(t *testing.T) {
	queries := []struct {
		sql string
		// fast is true when the feeder takes the values of the rows of the
		// files from the batches, without rows.
		fast bool
	}{
		{"SELECT date_trunc('hour', ts, 'UTC') AS h, count(*) AS c, max(f) AS s FROM t WHERE a > 0 AND a < 500 GROUP BY h", true},
		{"SELECT date_trunc('day', ts, 'Asia/Tokyo') AS d, sum(a + b) AS s, min(a - b) AS lo, max(a * b) AS hi FROM t WHERE a BETWEEN -900 AND 900 AND b < 1001 GROUP BY d", true},
		{"SELECT time_bucket(1h30m, ts) AS w, count(*) AS c, max(f * 2.0) AS m, min(f - 1.5) AS n FROM t GROUP BY w", true},
		{"SELECT time_bucket(1h, ts, TIMESTAMP '2026-01-01T00:20:00Z') AS w, sum(b - 1) AS s FROM t WHERE b < 1001 GROUP BY w", true},
		{"SELECT sum(a * b) AS s FROM t", true},
		{"SELECT sum(a * b) AS s FROM t WHERE b < 1001 AND a < 1001", true},
		{"SELECT sum(a + b) FILTER (WHERE b < 1001) AS s, count(*) FILTER (WHERE a IS NULL) AS n FROM t WHERE a < 1001", true},
		{"SELECT sum(a + b) FILTER (WHERE b < 1001) AS s FROM t", true},
		{"SELECT date_trunc('minute', ts, 'UTC') AS m, sum(a * 3 - b) AS s FROM t WHERE a IS NOT DISTINCT FROM NULL AND b < 1001 GROUP BY m", true},
		{"SELECT count(*) AS c, sum(b) AS s FROM t WHERE a IS NOT DISTINCT FROM 5 OR a IS DISTINCT FROM NULL AND f IS NOT DISTINCT FROM NULL", true},
		{"SELECT count(*) AS c FROM t WHERE a IS DISTINCT FROM 7 AND 100 / (b - b) > 1", true},
		{"SELECT count(*) AS c FROM t WHERE a IS NOT DISTINCT FROM 1000000 AND 100 / (b - b) > 1", true},
		{"SELECT date_trunc('hour', ts, 'UTC') AS h, sum(a) AS s FROM t WHERE f IS NOT DISTINCT FROM 1.5 OR f IS NOT DISTINCT FROM NULL GROUP BY h", true},
		{"SELECT a * 2 AS k, count(*) AS c FROM t WHERE a > -50 AND a < 50 GROUP BY k", true},
	}
	for seed := range uint64(3) {
		kv, col := tsWorld(t, 4000, seed)
		for _, q := range queries {
			want := runCol(t, kv, q.sql, false)
			batches := col.proj.Batches
			got := runCol(t, col, q.sql, false)
			if col.proj.Batches == batches {
				t.Errorf("seed %d: %s reads no batch of the files", seed, q.sql)
			}
			// The peak at an error depends on the rows before the row that
			// fails, which the order of the rows changes.
			if !slices.Equal(got.rows, want.rows) || got.reason != want.reason || want.reason == "" && got.peak != want.peak {
				t.Errorf("seed %d: %s gives %v, the error %q, and %d bytes over the projection, and %v, the error %q, and %d bytes over the KV Store", seed, q.sql, got.rows, got.reason, got.peak, want.rows, want.reason, want.peak)
			}
			if seed > 0 {
				continue
			}
			g := planGroup(planSQL(t, col.pageTestTxn, q.sql, nil, false))
			var s *plan.Scan
			switch in := g.Input.(type) {
			case *plan.Scan:
				s = in
			case *plan.Filter:
				s = in.Input.(*plan.Scan)
			}
			fd := newColFeeder(&groupExecutor{
				tx:              nil,
				acct:            nil,
				lead:            nil,
				scanner:         nil,
				hasSubqueries:   false,
				excludingFenced: false,
				bucketsMade:     nil,
				runRows:         nil,
			}, g, &bind.Env{}, nil, s)
			if fd.fast != q.fast {
				t.Errorf("%s: the feeder takes the values of the batches: %v, want %v", q.sql, fd.fast, q.fast)
			}
		}
	}
}

// A query whose items run a correlated subquery gives over the projection
// the result of the KV Store: the subquery reads the columns of the row
// around it in its condition after the range of its scan too, and runs once
// for the rows with the same values of all of them. A Volatile subquery
// runs for each row, and so does a subquery whose result depends on more
// than its columns.
func TestACorrelatedSubqueryOverTheProjectionGivesTheResultOfTheKVStore(t *testing.T) {
	kv, col := tsWorld(t, 1500, 4)
	for _, sql := range []string{
		"SELECT id, (SELECT count(*) FROM t AS u WHERE u.b = t.b AND u.a > t.a) AS c FROM t WHERE a > 990 ORDER BY id",
		"SELECT id, (SELECT max(u.id) FROM t AS u WHERE u.b < t.b - 900 AND u.a IS NOT DISTINCT FROM t.a) AS m FROM t WHERE b > 990 ORDER BY id",
		"SELECT id, ARRAY(SELECT u.id FROM t AS u WHERE u.a = t.a AND u.b >= t.b ORDER BY u.id LIMIT 3) AS ids FROM t WHERE a < -990 ORDER BY id",
		"SELECT id, (SELECT count(*) FROM t AS u WHERE u.a = t.a AND u.b > t.b) AS c FROM t WHERE a > 900 ORDER BY id LIMIT 7",
		"SELECT id, (SELECT count(*) FROM t AS u WHERE u.a = t.a AND 100 / (u.b - t.b) > 0) AS c FROM t WHERE a > 995 ORDER BY id",
	} {
		want := runCol(t, kv, sql, true)
		got := runCol(t, col, sql, true)
		if len(want.rows)+len(want.reason) == 0 || !slices.Equal(got.rows, want.rows) || got.reason != want.reason {
			t.Errorf("%s gives %v and %q over the projection, and %v and %q over the KV Store", sql, got.rows, got.reason, want.rows, want.reason)
		}
	}
}
