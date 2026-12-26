package exec

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// shardTable returns a table of the columns cols, a Txn that holds each row
// of rows, and the Txns of n shards: the row i is in the shard shard(i).
func shardTable(t *testing.T, cols []catalog.Column, rows [][]types.Value, n int, shard func(i int) int) (*pageTestTxn, []*pageTestTxn) {
	t.Helper()
	tbl, all := memTable(t, cols, rows)
	at := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
	parts := make([]*pageTestTxn, n)
	for i := range parts {
		parts[i] = newPageTestTxn(oneTable{t: tbl})
	}
	for i, row := range rows {
		k, v, err := at.EncodeRow(row)
		if err != nil {
			t.Fatal(err)
		}
		if err := parts[shard(i)].Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	return all, parts
}

// A Group of a CROSS TENANT query over 2 shards gives the rows, and holds
// the working memory, of the Group over all the rows on one shard, also
// where the run on a shard apart would fail, or would hold more working
// memory than the run over all the rows: a sum of FLOAT64 that overflows on one shard alone, a min of
// STRING whose value on one shard is 1 MiB in each of 64 groups while the
// min of all the rows is 1 byte, and a key of JSON whose text on one shard
// is 1 MiB in each of 64 groups while its text on the other shard, which
// has the first rows, is 1 byte.
func TestAGroupOfShardsGivesTheResultOfOneShardWhereAPartDiffers(t *testing.T) {
	wide := strings.Repeat("z", 1<<20)
	wideOne := "1." + strings.Repeat("0", 1<<20)
	i64, f64, str, js := types.Of(types.Int64), types.Of(types.Float64), types.Of(types.String), types.Of(types.JSON)
	firstHalf := func(i int) int { return i / 64 }
	for _, c := range []struct {
		name  string
		cols  []catalog.Column
		rows  [][]types.Value
		shard func(int) int
		sql   string
	}{
		{
			name: "a sum of FLOAT64",
			cols: []catalog.Column{{Name: "f", Type: f64}},
			rows: [][]types.Value{
				{types.Int64Value(1), types.Float64Value(-1e308)},
				{types.Int64Value(2), types.Float64Value(1e308)},
				{types.Int64Value(3), types.Float64Value(1e308)},
			},
			shard: func(i int) int { return min(i, 1) },
			sql:   "SELECT sum(f) AS s, avg(f) AS a FROM t",
		},
		{
			name:  "a min of STRING",
			cols:  []catalog.Column{{Name: "k", Type: i64}, {Name: "s", Type: str}},
			rows:  groupRows(func(i int) types.Value { return types.StringValue([]string{"a", wide}[i/64]) }),
			shard: firstHalf,
			sql:   "SELECT k, min(s) AS m, approx_count_distinct(id) AS d FROM t GROUP BY k",
		},
		{
			name:  "a key of JSON",
			cols:  []catalog.Column{{Name: "k", Type: i64}, {Name: "j", Type: js}},
			rows:  groupRows(func(i int) types.Value { return typestest.JSON([]string{"1", wideOne}[i/64]) }),
			shard: firstHalf,
			sql:   "SELECT k, j, count(*) AS c FROM t GROUP BY k, j",
		},
	} {
		all, parts := shardTable(t, c.cols, c.rows, 2, c.shard)
		g := groupNode(t, all, c.sql)
		want := runGroupOn(t, all, g, nil, 0)
		if want.err != nil {
			t.Fatalf("%s: the Group on one shard fails: %v", c.name, want.err)
		}
		sharded := &groupExecutor{
			tx:              ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: all}, views: viewsOf(t, parts)}),
			acct:            nil,
			lead:            nil,
			scanner:         nil,
			hasSubqueries:   false,
			excludingFenced: false,
			bucketsMade:     nil,
			runRows:         nil,
		}
		views, _ := sharded.shardViews(withTenant(groupNode(t, all, c.sql)), nil)
		got := runGroupOn(t, all, g, views, 0)
		if got.err != nil {
			t.Errorf("%s: the Group on 2 shards (%d views) fails: %v", c.name, len(views), got.err)
			continue
		}
		if !sameRows(got.rows, want.rows) || got.memory != want.memory {
			t.Errorf("%s: the Group on 2 shards gives other rows than on one shard, or holds %d bytes, not %d", c.name, got.memory, want.memory)
		}
	}
}

// groupRows returns 128 rows (id, k, v) of 64 groups k: the row i has the
// id i + 1, the key i % 64, and the value v(i).
func groupRows(v func(i int) types.Value) [][]types.Value {
	rows := make([][]types.Value, 128)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1)), types.Int64Value(int64(i % 64)), v(i)}
	}
	return rows
}

func sortNode(t *testing.T, tx *pageTestTxn, sql string) (*plan.Sort, int64) {
	t.Helper()
	n := planSQL(t, tx, sql, nil, false).(*plan.Select).Root
	var k int64
	for {
		switch cur := n.(type) {
		case *plan.Limit:
			expr, ok := cur.Limit.Get()
			if !ok {
				t.Fatalf("expected LIMIT expression on %s", sql)
			}
			v, err := expr.Eval(nil, &bind.Env{Work: account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()})
			if err != nil {
				t.Fatal(err)
			}
			k = v.AsInt64()
			n = cur.Input
		case *plan.Sort:
			return cur, k
		default:
			n = cur.Inputs()[0]
		}
	}
}

func tenantedShardTable(t *testing.T, rows [][]types.Value, shard func(int) int) (*pageTestTxn, []*pageTestTxn) {
	t.Helper()
	tbl := catalog.NewTable(41)
	for _, c := range []catalog.Column{
		{Name: "tn", Type: typestest.Tenant(types.Of(types.String))},
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "k", Type: types.Of(types.Int64)},
		{Name: "s", Type: types.Of(types.String)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	all := newPageTestTxn(oneTable{t: tbl})
	parts := []*pageTestTxn{newPageTestTxn(oneTable{t: tbl}), newPageTestTxn(oneTable{t: tbl})}
	for i, vals := range rows {
		at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
		at.Tenant = tenantKey(t, vals[0].AsString())
		k, v, err := at.EncodeRow(vals)
		if err != nil {
			t.Fatal(err)
		}
		if err := all.Put(k, v); err != nil {
			t.Fatal(err)
		}
		if err := parts[shard(i)].Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	return all, parts
}

func TestGroupShardsAndTopShardsMergeStatementCounters(t *testing.T) {
	// 1. groupShards: ScannedBytes and MaxValueBytes match 1-shard execution.
	rows40 := make([][]types.Value, 40)
	for i := range rows40 {
		rows40[i] = []types.Value{types.Int64Value(int64(i + 1)), types.Int64Value(int64(i % 4)), types.StringValue("val")}
	}
	allG, partsG := shardTable(t, []catalog.Column{{Name: "k", Type: types.Of(types.Int64)}, {Name: "s", Type: types.Of(types.String)}}, rows40, 2, func(i int) int { return i / 20 })
	gSQL := "SELECT k, count(*) AS c FROM t WHERE s || 'zzzzzzzz' != 'q' GROUP BY k"
	g := groupNode(t, allG, gSQL)
	runG := func(views []ShardView) (*account.Statement, error) {
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		r := newIsolatedRun(Transactional(allG), acct, &pageTestLeader{}, nil, nil, newTableCache(allG.Tenant()), false)
		env := &bind.Env{Work: acct, Queries: testQueriesOf(r)}
		scope := acct.Scope()
		defer scope.Release()
		groups := newGroups(scope)
		if views == nil {
			return acct, r.groups.feed(g, env, nil, &groups)
		}
		mergers := make([]bind.Merger, len(g.Aggregates))
		for j, a := range g.Aggregates {
			m, ok := a.Merger()
			if !ok {
				t.Fatalf("aggregate %d not mergeable", j)
			}
			mergers[j] = m
		}
		return acct, r.groups.groupShards(g, env, views, mergers, &groups)
	}
	wantG, err := runG(nil)
	if err != nil {
		t.Fatal(err)
	}
	gotG, err := runG(viewsOf(t, partsG))
	if err != nil {
		t.Fatal(err)
	}
	if wantG.ScannedBytes() == 0 || gotG.ScannedBytes() != wantG.ScannedBytes() {
		t.Errorf("groupShards ScannedBytes() = %d, want %d (> 0)", gotG.ScannedBytes(), wantG.ScannedBytes())
	}
	if wantG.MaxValueBytes() == 0 || gotG.MaxValueBytes() != wantG.MaxValueBytes() {
		t.Errorf("groupShards MaxValueBytes() = %d, want %d (> 0)", gotG.MaxValueBytes(), wantG.MaxValueBytes())
	}

	// 2. groupShards error path still merges shard counters before returning error.
	errRows := make([][]types.Value, 10)
	for i := range errRows {
		k := int64(i + 1)
		if i == 9 {
			k = 0
		}
		errRows[i] = []types.Value{types.Int64Value(int64(i + 1)), types.Int64Value(k), types.StringValue("val")}
	}
	allGErr, partsGErr := shardTable(t, []catalog.Column{{Name: "k", Type: types.Of(types.Int64)}, {Name: "s", Type: types.Of(types.String)}}, errRows, 2, func(i int) int { return i / 5 })
	gErr := groupNode(t, allGErr, "SELECT sum(100 / k) AS q FROM t WHERE s || 'zzzzzzzz' != 'q'")
	errGAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	rGErr := newIsolatedRun(Transactional(allGErr), errGAcct, &pageTestLeader{}, nil, nil, newTableCache(allGErr.Tenant()), false)
	envGErr := &bind.Env{Work: errGAcct, Queries: testQueriesOf(rGErr)}
	scopeGErr := errGAcct.Scope()
	defer scopeGErr.Release()
	groupsErr := newGroups(scopeGErr)
	mergersErr := make([]bind.Merger, len(gErr.Aggregates))
	for j, a := range gErr.Aggregates {
		m, ok := a.Merger()
		if !ok {
			t.Fatalf("aggregate %d not mergeable", j)
		}
		mergersErr[j] = m
	}
	if err := rGErr.groups.groupShards(gErr, envGErr, viewsOf(t, partsGErr), mergersErr, &groupsErr); reasonOf(err) != reasons.DivisionByZero {
		t.Fatalf("groupShards error path = %v, want DIVISION_BY_ZERO", err)
	}
	if errGAcct.ScannedBytes() == 0 || errGAcct.MaxValueBytes() == 0 {
		t.Errorf("groupShards error path counters = (scanned=%d, maxVal=%d), want both > 0", errGAcct.ScannedBytes(), errGAcct.MaxValueBytes())
	}

	// 3. topShards: ScannedBytes and MaxValueBytes match 1-shard execution.
	tRows := make([][]types.Value, 40)
	for i := range tRows {
		tRows[i] = []types.Value{
			types.StringValue(fmt.Sprintf("t%d", i%2)),
			types.Int64Value(int64(i + 1)),
			types.Int64Value(int64(i % 7)),
			types.StringValue("val"),
		}
	}
	allT, partsT := tenantedShardTable(t, tRows, func(i int) int { return i % 2 })
	sNode, kLimit := sortNode(t, allT, "CROSS TENANT SELECT id, k, s FROM t WHERE s || 'zzzzzzzz' != 'q' ORDER BY k, id LIMIT 10")
	runT := func(views []ShardView) (*account.Statement, []held, error) {
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		r := newIsolatedRun(Transactional(allT), acct, &pageTestLeader{}, nil, nil, newTableCache(allT.Tenant()), false)
		env := &bind.Env{Work: acct, Queries: testQueriesOf(r)}
		scope := acct.Scope()
		defer scope.Release()
		if views == nil {
			out, _, err := r.sorts.topRows(sNode, kLimit, env, nil, scope)
			return acct, out, err
		}
		out, err := r.sorts.topShards(sNode, kLimit, env, views, scope)
		return acct, out, err
	}
	wantT, wantRows, err := runT(nil)
	if err != nil {
		t.Fatal(err)
	}
	gotT, gotRows, err := runT(viewsOf(t, partsT))
	if err != nil {
		t.Fatal(err)
	}
	if len(gotRows) != len(wantRows) || len(gotRows) != 10 {
		t.Fatalf("topShards returned %d rows, want 10 (1-shard=%d)", len(gotRows), len(wantRows))
	}
	if wantT.ScannedBytes() == 0 || gotT.ScannedBytes() != wantT.ScannedBytes() {
		t.Errorf("topShards ScannedBytes() = %d, want %d (> 0)", gotT.ScannedBytes(), wantT.ScannedBytes())
	}
	if wantT.MaxValueBytes() == 0 || gotT.MaxValueBytes() != wantT.MaxValueBytes() {
		t.Errorf("topShards MaxValueBytes() = %d, want %d (> 0)", gotT.MaxValueBytes(), wantT.MaxValueBytes())
	}

	// 4. topShards error path still merges shard counters before returning error.
	tErrRows := make([][]types.Value, 10)
	for i := range tErrRows {
		k := int64(i + 1)
		if i == 9 {
			k = 0
		}
		tErrRows[i] = []types.Value{
			types.StringValue(fmt.Sprintf("t%d", i/5)),
			types.Int64Value(int64(i + 1)),
			types.Int64Value(k),
			types.StringValue("val"),
		}
	}
	allTErr, partsTErr := tenantedShardTable(t, tErrRows, func(i int) int { return i / 5 })
	sErrNode, kErrLimit := sortNode(t, allTErr, "CROSS TENANT SELECT id, k, s FROM t WHERE s || 'zzzzzzzz' != 'q' AND 100 / k > 0 ORDER BY k, id LIMIT 5")
	errTAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	rTErr := newIsolatedRun(Transactional(allTErr), errTAcct, &pageTestLeader{}, nil, nil, newTableCache(allTErr.Tenant()), false)
	envTErr := &bind.Env{Work: errTAcct, Queries: testQueriesOf(rTErr)}
	scopeTErr := errTAcct.Scope()
	defer scopeTErr.Release()
	if _, err := rTErr.sorts.topShards(sErrNode, kErrLimit, envTErr, viewsOf(t, partsTErr), scopeTErr); reasonOf(err) != reasons.DivisionByZero {
		t.Fatalf("topShards error path = %v, want DIVISION_BY_ZERO", err)
	}
	if errTAcct.ScannedBytes() == 0 || errTAcct.MaxValueBytes() == 0 {
		t.Errorf("topShards error path counters = (scanned=%d, maxVal=%d), want both > 0", errTAcct.ScannedBytes(), errTAcct.MaxValueBytes())
	}
}

type expiringAfterReadSnap struct {
	testSnap
	remaining *atomic.Int64
	expired   *atomic.Bool
}

func (s expiringAfterReadSnap) wrapRange(fn func(key, value []byte) error) func(key, value []byte) error {
	return func(key, value []byte) error {
		if err := fn(key, value); err != nil {
			return err
		}
		if k, _ := keys.KindOf(key); k == keys.TableRow && s.remaining.Add(-1) == 0 {
			s.expired.Store(true)
		}
		return nil
	}
}

func (s expiringAfterReadSnap) SnapshotLookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.tx.LookupRange(lower, upper, s.wrapRange(fn))
}

func (s expiringAfterReadSnap) SnapshotCursor() (txn.ReadCursor, error) {
	c, err := s.tx.Cursor()
	if err != nil {
		return nil, err
	}
	return expiringReadCursor{ReadCursor: c, s: s}, nil
}

type expiringReadCursor struct {
	txn.ReadCursor
	s expiringAfterReadSnap
}

func (c expiringReadCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.ReadCursor.LookupRange(lower, upper, c.s.wrapRange(fn))
}

func TestGroupShardsMergeAbortsWhenSnapshotExpires(t *testing.T) {
	const (
		shards         = 2
		groupsPerShard = 1500
		totalRows      = shards * groupsPerShard
	)
	rows := make([][]types.Value, totalRows)
	for i := range rows {
		rows[i] = []types.Value{
			types.StringValue(fmt.Sprintf("t%d", i/groupsPerShard)),
			types.Int64Value(int64(i + 1)),
			types.Int64Value(int64(i)),
			types.StringValue("v"),
		}
	}
	all, parts := tenantedShardTable(t, rows, func(i int) int { return i / groupsPerShard })
	g := groupNode(t, all, "CROSS TENANT SELECT k, count(*) AS c FROM t GROUP BY k")

	var remaining atomic.Int64
	remaining.Store(totalRows)
	var expiredFlag atomic.Bool
	expiredErr := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	checks := 0
	views := make([]ShardView, len(parts))
	for i, p := range parts {
		views[i] = ShardView{
			Txn:     expiringAfterReadSnap{testSnap: testSnap{tx: p}, remaining: &remaining, expired: &expiredFlag},
			Account: account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }),
		}
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		checks++
		if expiredFlag.Load() {
			return expiredErr
		}
		return nil
	}).Statement()
	r := newIsolatedRun(ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: all}, views: views}), acct, &pageTestLeader{}, nil, nil, newTableCache(all.Tenant()), false)
	env := &bind.Env{Work: acct, Queries: testQueriesOf(r)}
	var emitted int
	err := r.groups.group(g, env, nil, func([]types.Value, int) (bool, error) {
		emitted++
		return true, nil
	})
	if remaining.Load() != 0 {
		t.Fatalf("expected all %d shard rows to be read before expiry, remaining=%d", totalRows, remaining.Load())
	}
	if !errors.Is(err, expiredErr) || emitted != 0 || checks == 0 {
		t.Errorf("groupShards after expiry = (err=%v, emitted=%d, checks=%d), want (SNAPSHOT_EXPIRED, 0, >0)", err, emitted, checks)
	}
}

func TestGroupShardsKeptBytesDrivesPassChecksAndAborts(t *testing.T) {
	const (
		shard0Rows = 131_072 // 131,072 * 8 bytes = 1 MiB = 1024 work units
		totalRows  = shard0Rows + 1
	)
	rows := make([][]types.Value, totalRows)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1)), types.Float64Value(float64(i))}
	}
	all, parts := shardTable(t, []catalog.Column{{Name: "f", Type: types.Of(types.Float64)}}, rows, 2, func(i int) int {
		if i < shard0Rows {
			return 0
		}
		return 1
	})
	g := groupNode(t, all, "SELECT percentile(f, 0.5) AS p FROM t")
	mergers := make([]bind.Merger, len(g.Aggregates))
	for j, a := range g.Aggregates {
		m, ok := a.Merger()
		if !ok {
			t.Fatalf("aggregate %d not mergeable", j)
		}
		mergers[j] = m
	}

	// Non-expiring merge triggers expiry check from KeptBytes on a single group.
	okChecks := 0
	okViews := viewsOf(t, parts)
	okAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		okChecks++
		return nil
	}).Statement()
	okRun := newIsolatedRun(Transactional(all), okAcct, &pageTestLeader{}, nil, nil, newTableCache(all.Tenant()), false)
	okScope := okAcct.Scope()
	defer okScope.Release()
	okGroups := newGroups(okScope)
	if err := okRun.groups.groupShards(g, &bind.Env{Work: okAcct, Queries: testQueriesOf(okRun)}, okViews, mergers, &okGroups); err != nil {
		t.Fatalf("groupShards: %v", err)
	}
	if okChecks < 1 {
		t.Errorf("groupShards KeptBytes checks = %d, want >= 1", okChecks)
	}

	// Call groupShards directly so percentile's Result sort cannot mask a missing KeptBytes check.
	var remaining atomic.Int64
	remaining.Store(totalRows)
	var expiredFlag atomic.Bool
	expiredErr := dberr.New(reasons.SnapshotExpired, "snapshot expired")
	expChecks := 0
	views := make([]ShardView, len(parts))
	for i, p := range parts {
		views[i] = ShardView{
			Txn:     expiringAfterReadSnap{testSnap: testSnap{tx: p}, remaining: &remaining, expired: &expiredFlag},
			Account: account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }),
		}
	}
	expAcct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error {
		expChecks++
		if expiredFlag.Load() {
			return expiredErr
		}
		return nil
	}).Statement()
	expRun := newIsolatedRun(Transactional(all), expAcct, &pageTestLeader{}, nil, nil, newTableCache(all.Tenant()), false)
	expScope := expAcct.Scope()
	defer expScope.Release()
	expGroups := newGroups(expScope)
	err := expRun.groups.groupShards(g, &bind.Env{Work: expAcct, Queries: testQueriesOf(expRun)}, views, mergers, &expGroups)
	if remaining.Load() != 0 {
		t.Fatalf("expected all %d shard rows to be read before expiry, remaining=%d", totalRows, remaining.Load())
	}
	if !errors.Is(err, expiredErr) || expChecks != 1 {
		t.Errorf("groupShards after expiry = (err=%v, checks=%d), want (SNAPSHOT_EXPIRED, 1)", err, expChecks)
	}
}
