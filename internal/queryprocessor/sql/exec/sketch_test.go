package exec

import (
	"cmp"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// sketchSQL groups the rows of the table of sketchRows by k with each
// Mergeable aggregate whose result does not depend on the order of the
// rows.
const sketchSQL = "SELECT k, approx_count_distinct(s) AS d, approx_count_distinct(x) AS dx, approx_percentile(x, 0.5) AS p50, " +
	"approx_percentile(x, 0.0) AS p0, approx_percentile(x, 1.0) AS p1, approx_percentile(id, 0.9) AS pid, count(*) AS c, count(s) AS cs, " +
	"sum(id) AS su, avg(id) AS av, min(x) AS mn, max(id) AS mx, percentile(x, 0.9) AS pe, " +
	"approx_count_distinct(s) FILTER (WHERE x > 0) AS df FROM t GROUP BY k"

// sketchRows returns the rows of the table (id INT64, k INT64, s
// Nullable(STRING), x Nullable(FLOAT64)): in the group 0, 6,000 rows with
// 3,000 distinct values of s, so that the sketch of the group is dense; in
// the group 1, 300 rows with 30 values; and in the group 2, rows with NULL
// in s and x alone.
func sketchRows(r *rand.Rand) [][]types.Value {
	var rows [][]types.Value
	add := func(k int64, s, x types.Value) {
		rows = append(rows, []types.Value{types.Int64Value(int64(len(rows) + 1)), types.Int64Value(k), s, x})
	}
	for i := range 6000 {
		add(0, types.StringValue(fmt.Sprintf("s%d", i%3000)), types.Float64Value(math.Exp(r.NormFloat64())*float64(1-2*r.IntN(2))))
	}
	for i := range 300 {
		x := types.Null()
		if i%3 != 0 {
			x = types.Float64Value(float64(i % 17))
		}
		add(1, types.StringValue(fmt.Sprintf("t%d", i%30)), x)
	}
	for range 5 {
		add(2, types.Null(), types.Null())
	}
	return rows
}

// sketchTable returns the table of sketchRows, a Txn that holds each row of
// rows, and n Txns that each hold a part of them, split at random.
func sketchTable(t *testing.T, r *rand.Rand, rows [][]types.Value, n int) (*pageTestTxn, []*pageTestTxn) {
	t.Helper()
	s, _ := types.NullableOf(types.Of(types.String))
	x, _ := types.NullableOf(types.Of(types.Float64))
	tbl, all := memTable(t, []catalog.Column{{Name: "k", Type: types.Of(types.Int64)}, {Name: "s", Type: s}, {Name: "x", Type: x}}, rows)
	at := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	parts := make([]*pageTestTxn, n)
	for i := range parts {
		parts[i] = newPageTestTxn(oneTable{t: tbl})
	}
	for _, row := range rows {
		k, v, err := at.EncodeRow(row)
		if err != nil {
			t.Fatal(err)
		}
		if err := parts[r.IntN(n)].Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	return all, parts
}

// groupNode returns the Group of the plan of sql over the table of tx.
func groupNode(t *testing.T, tx *pageTestTxn, sql string) *plan.Group {
	t.Helper()
	n := planSQL(t, tx, sql, nil, false).(*plan.Select).Root
	for {
		if g, ok := n.(*plan.Group); ok {
			return g
		}
		n = n.Inputs()[0]
	}
}

// groupResult is what a run of a Group gave: its rows in the order of their
// keys, the working memory that its groups held at the end of their input,
// and its error.
type groupResult struct {
	rows   [][]types.Value
	memory int64
	err    error
}

// runGroupOn runs the Group n over tx, as group does, with others bytes of
// the working memory held before: on views apart when views is not nil, as
// groupShards does, and on tx alone otherwise, as feed does.
func runGroupOn(t *testing.T, tx *pageTestTxn, n *plan.Group, views []ShardView, others int) groupResult {
	t.Helper()
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	if err := acct.Hold(others); err != nil {
		t.Fatal(err)
	}
	r := newIsolatedRun(Transactional(tx), acct, &pageTestLeader{}, nil, nil, newTableCache(tx.Tenant()), false)
	env := &bind.Env{Work: acct, Queries: testQueriesOf(r)}
	scope := acct.Scope()
	defer scope.Release()
	all := newGroups(scope)
	var res groupResult
	if views != nil {
		mergers := make([]bind.Merger, len(n.Aggregates))
		for j, a := range n.Aggregates {
			m, ok := a.Merger()
			if !ok {
				t.Fatalf("aggregate %d is not mergeable", j)
			}
			mergers[j] = m
		}
		res.err = r.groups.groupShards(n, env, views, mergers, &all)
	} else {
		res.err = r.groups.feed(n, env, nil, &all)
	}
	res.memory = scope.Memory()
	if res.err != nil {
		return res
	}
	res.err = r.groups.passGroups(n, &all, env, func(row []types.Value, _ int) (bool, error) {
		res.rows = append(res.rows, row)
		return true, nil
	})
	slices.SortFunc(res.rows, func(a, b []types.Value) int { return cmp.Compare(a[0].AsInt64(), b[0].AsInt64()) })
	return res
}

// viewsOf returns a ShardView of each Txn of parts, each with its own
// account.
func viewsOf(t *testing.T, parts []*pageTestTxn) []ShardView {
	views := make([]ShardView, len(parts))
	for i, p := range parts {
		views[i] = ShardView{Txn: testSnap{tx: p}, Account: account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })}
	}
	return views
}

// sameRows reports whether a and b have the same rows, with values that
// are identical, also the bits of each FLOAT64.
func sameRows(a, b [][]types.Value) bool {
	return slices.EqualFunc(a, b, func(x, y []types.Value) bool { return slices.EqualFunc(x, y, types.Identical) })
}

// A Group that runs on 2, 4, or 8 shards apart, whose rows are split at
// random, gives the rows, bit for bit, and holds the working memory, byte
// for byte, of the Group that runs on all the rows: for the sketches in
// both forms, and for the other Mergeable aggregates. In the group 0, the
// sketch of approx_count_distinct is dense, and in the group 1 sparse. In
// the group 2, which has no value, approx_count_distinct is 0 and
// approx_percentile NULL.
func TestAGroupOnShardsGivesTheResultOfOneShard(t *testing.T) {
	r := rand.New(rand.NewPCG(21, 22))
	rows := sketchRows(r)
	for _, n := range []int{2, 4, 8} {
		all, parts := sketchTable(t, r, rows, n)
		g := groupNode(t, all, sketchSQL)
		want := runGroupOn(t, all, g, nil, 0)
		if want.err != nil {
			t.Fatal(want.err)
		}
		got := runGroupOn(t, all, g, viewsOf(t, parts), 0)
		if got.err != nil {
			t.Fatalf("%d shards: %v", n, got.err)
		}
		if !sameRows(got.rows, want.rows) || got.memory != want.memory {
			t.Fatalf("%d shards give %s with %d bytes, want %s with %d bytes", n, rowsText(got.rows), got.memory, rowsText(want.rows), want.memory)
		}
		if d := want.rows[0][1].AsInt64(); d < 2925 || d > 3075 {
			t.Fatalf("the estimate of 3,000 distinct values is %d", d)
		}
		if d := want.rows[1][1].AsInt64(); d != 30 {
			t.Fatalf("the estimate of 30 distinct values is %d", d)
		}
		if !want.rows[2][3].IsNull() || want.rows[2][1].AsInt64() != 0 {
			t.Fatalf("the group with no value gives %s", text(want.rows[2]))
		}
	}
}

// rowsText returns the text of rows.
func rowsText(rows [][]types.Value) string {
	var out string
	for _, row := range rows {
		out += "[" + text(row) + "]"
	}
	return out
}

// The Group that holds exactly the limit of the working memory with the
// others that the statement holds runs on one shard and on 8 shards, and
// with one byte more fails with SIZE_LIMIT_EXCEEDED and the limit
// statement_memory on both: the groups of the shards together count as the
// groups of one shard.
func TestAGroupOnShardsReachesTheLimitOfOneShard(t *testing.T) {
	r := rand.New(rand.NewPCG(23, 24))
	all, parts := sketchTable(t, r, sketchRows(r), 8)
	g := groupNode(t, all, sketchSQL)
	need := runGroupOn(t, all, g, nil, 0).memory
	exact := account.MemoryMax - int(need)
	for _, views := range [][]ShardView{nil, viewsOf(t, parts)} {
		if res := runGroupOn(t, all, g, views, exact); res.err != nil {
			t.Fatalf("%d views: the Group at the limit fails: %v", len(views), res.err)
		}
		res := runGroupOn(t, all, g, views, exact+1)
		wantStatementMemoryLimit(t, fmt.Sprintf("%d views, the limit and 1 byte", len(views)), res.err)
	}
}

// withTenant returns g with a tenant column in the table that its input
// reads.
func withTenant(g *plan.Group) *plan.Group {
	n := g.Input
	for {
		if f, ok := n.(*plan.Filter); ok {
			n = f.Input
			continue
		}
		s := n.(*plan.Scan)
		def := *s.Table.Def
		def.TenantType = 7
		s.Table.Def = &def
		return g
	}
}

// testSnap adapts a pageTestTxn to SnapshotContext inside tests only.
type testSnap struct{ tx *pageTestTxn }

func (s testSnap) SnapshotLookup(key []byte) ([]byte, bool, error) { return s.tx.Lookup(key) }
func (s testSnap) SnapshotLookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.tx.LookupRange(lower, upper, fn)
}
func (s testSnap) SnapshotLookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.tx.LookupRangeReverse(lower, upper, fn)
}
func (s testSnap) SnapshotCursor() (txn.ReadCursor, error)               { return s.tx.Cursor() }
func (s testSnap) SnapshotColumnar() (txn.ColumnarSnapshot, bool, error) { return nil, false, nil }
func (s testSnap) SnapshotLookupFirst(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.tx.LookupFirst(lower, upper)
}
func (s testSnap) SnapshotLookupLast(lower, upper []byte) ([]byte, []byte, bool, error) {
	return s.tx.LookupLast(lower, upper)
}
func (s testSnap) StreamEvent(key []byte, pos uint64) ([]byte, error) {
	return s.tx.StreamEvent(key, pos)
}
func (s testSnap) StreamEventAt(id logentry.StreamID, key []byte, pos uint64) ([]byte, error) {
	return s.tx.StreamEventAt(id, key, pos)
}
func (s testSnap) Tenant() tenant.Key      { return s.tx.Tenant() }
func (s testSnap) Time() time.Time         { return s.tx.Time() }
func (s testSnap) Catalog() catalog.Reader { return s.tx.Catalog() }

// shardedTestSnap is a ShardedSnapshotContext that exposes views of its shards.
type shardedTestSnap struct {
	testSnap
	views []ShardView
}

func (s shardedTestSnap) ShardViews() []ShardView { return s.views }

// A Group runs on the shards apart only when its input reads one table with
// a tenant column through Filters, the statement has no subquery, no
// expression follows a path or is Volatile, each aggregate is Mergeable and
// has no DISTINCT, no key has a part of JSON, and the context gives two views
// or more.
func TestAGroupRunsOnTheShardsOnlyWhenEachPartIsLocal(t *testing.T) {
	r := rand.New(rand.NewPCG(25, 26))
	all, parts := sketchTable(t, r, sketchRows(r), 2)
	views := viewsOf(t, parts)
	runOn := func(ctx ReadContext) *groupExecutor {
		return &groupExecutor{
			tx:              ctx,
			acct:            nil,
			lead:            nil,
			scanner:         nil,
			hasSubqueries:   false,
			excludingFenced: false,
			bucketsMade:     nil,
			runRows:         nil,
		}
	}
	sharded := ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: all}, views: views})
	for _, c := range []struct {
		name   string
		run    *groupExecutor
		g      *plan.Group
		left   []types.Value
		sharde bool
	}{
		{"a table with a tenant column", runOn(sharded), withTenant(groupNode(t, all, sketchSQL)), nil, true},
		{"a Filter", runOn(sharded), withTenant(groupNode(t, all, "SELECT count(*) AS c FROM t WHERE x > 0")), nil, true},
		{"a table without a tenant column", runOn(sharded), groupNode(t, all, sketchSQL), nil, false},
		{"a Txn of one shard", runOn(Transactional(all)), withTenant(groupNode(t, all, sketchSQL)), nil, false},
		{"one view", runOn(ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: all}, views: views[:1]})), withTenant(groupNode(t, all, sketchSQL)), nil, false},
		{"DISTINCT", runOn(sharded), withTenant(groupNode(t, all, "SELECT count(DISTINCT s) AS c FROM t")), nil, false},
		{"a row of an item before", runOn(sharded), withTenant(groupNode(t, all, sketchSQL)), []types.Value{types.Int64Value(1)}, false},
		{"a subquery", &groupExecutor{
			tx:              sharded,
			acct:            nil,
			lead:            nil,
			scanner:         nil,
			hasSubqueries:   true,
			excludingFenced: false,
			bucketsMade:     nil,
			runRows:         nil,
		}, withTenant(groupNode(t, all, sketchSQL)), nil, false},
		{"a sum of FLOAT64", runOn(sharded), withTenant(groupNode(t, all, "SELECT sum(x) AS s FROM t")), nil, false},
		{"a min of STRING", runOn(sharded), withTenant(groupNode(t, all, "SELECT min(s) AS m FROM t")), nil, false},
		{"a key of JSON", runOn(sharded), withTenant(groupNode(t, all, "SELECT count(*) AS c FROM t GROUP BY CAST(s AS JSON)")), nil, false},
		{"a key of STRING", runOn(sharded), withTenant(groupNode(t, all, "SELECT count(*) AS c, min(x) AS m FROM t GROUP BY s")), nil, true},
	} {
		views, _ := c.run.shardViews(c.g, c.left)
		if got := views != nil; got != c.sharde {
			t.Errorf("%s: the Group runs on the shards: %t, want %t", c.name, got, c.sharde)
		}
	}
}

// A part that fails fails the Group with its error, and the error of the
// first view in the order of the views wins.
func TestAGroupOnShardsFailsWithTheErrorOfAPart(t *testing.T) {
	r := rand.New(rand.NewPCG(27, 28))
	all, parts := sketchTable(t, r, sketchRows(r), 4)
	g := groupNode(t, all, "SELECT sum(100 / CAST(x AS INT64)) AS q FROM t")
	res := runGroupOn(t, all, g, viewsOf(t, parts), 0)
	if reasonOf(res.err) != reasons.DivisionByZero {
		t.Fatalf("the Group = %v, want DIVISION_BY_ZERO", res.err)
	}
}
