package exec

import (
	"cmp"
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/seats"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type yieldingExecRows struct {
	pool     *seats.Pool
	tx       *account.Transaction
	yields   int
	unseated int
}

func (y *yieldingExecRows) Columns([]Column) error { return nil }

func (y *yieldingExecRows) Row([]types.Value) error {
	if y.yields > 0 && y.pool.Snapshot().Running == 0 {
		y.unseated++
	}
	y.yields++
	y.tx.Yield()
	return nil
}

func TestProjectBatchAndDrivePageReseatAfterYield(t *testing.T) {
	const totalRows = 20
	rows := make([][]types.Value, totalRows)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1)), types.StringValue(fmt.Sprintf("v%02d", totalRows-i))}
	}
	tbl, txData := memTable(t, []catalog.Column{{Name: "s", Type: types.Of(types.String)}}, rows)
	_ = tbl

	for _, tc := range []struct {
		name string
		sql  string
		page PageRequest
	}{
		{
			name: "project batch correlated subquery",
			sql:  "SELECT id, (SELECT max(b.id) FROM t AS b WHERE b.id = t.id) FROM t",
		},
		{
			name: "emitPageBatch key order",
			sql:  "SELECT id, (SELECT max(b.id) FROM t AS b WHERE b.id = t.id) FROM t ORDER BY id",
			page: PageRequest{Size: 10},
		},
		{
			name: "emitPageBatch heap order",
			sql:  "SELECT id, (SELECT max(b.id) FROM t AS b WHERE b.id = t.id) FROM t ORDER BY s, id",
			page: PageRequest{Size: 10},
		},
		{
			name: "drivePage forward streaming",
			sql:  "SELECT id, s FROM t ORDER BY id",
			page: PageRequest{Size: 10},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := seats.NewPool(clock.Real{}, 1)
			tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
			tx.EnableSeats(pool, seats.NewStatement())
			if err := tx.PassRows(int(seats.HeavyAfter), 0); err != nil {
				t.Fatal(err)
			}
			defer tx.ReleaseTurn()

			pl := planSQL(t, txData, tc.sql, nil, tc.page.Size > 0)
			st := tx.Statement()
			sink := &yieldingExecRows{pool: pool, tx: tx}
			if _, err := StreamPage(ReadOnly(testSnap{tx: txData}), st, pl, nil, &pageTestLeader{}, tc.page, sink); err != nil {
				t.Fatalf("StreamPage: %v", err)
			}
			if sink.yields < 2 {
				t.Fatalf("yields = %d, want >= 2", sink.yields)
			}
			if sink.unseated != 0 {
				t.Fatalf("rows emitted with 0 seats held after yield = %d/%d", sink.unseated, sink.yields)
			}
		})
	}

	t.Run("drivePage forward reseats before returning to scan loop", func(t *testing.T) {
		pool := seats.NewPool(clock.Real{}, 1)
		tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
		tx.EnableSeats(pool, seats.NewStatement())
		if err := tx.PassRows(int(seats.HeavyAfter), 0); err != nil {
			t.Fatal(err)
		}
		defer tx.ReleaseTurn()

		pl := planSQL(t, txData, "SELECT id, s FROM t ORDER BY id", nil, true).(*plan.Select)
		st := tx.Statement()
		pe := &pageExecutor{tx: ReadOnly(testSnap{tx: txData}), acct: st, tables: nil, scanner: nil, paths: nil, semis: nil}
		sink := &yieldingExecRows{pool: pool, tx: tx}
		runningAfterFn := -1
		_, _, err := pe.drivePage(pl.Page, func(fn pageRowFunc) (pageEnd, error) {
			if _, err := fn(codec.Row{Values: rows[0]}, 16); err != nil {
				return pageEnd{}, err
			}
			runningAfterFn = pool.Snapshot().Running
			return pageEnd{}, nil
		}, opt.None[decodedPageToken](), PageRequest{Size: 10}, &bind.Env{Work: st}, sink)
		if err != nil {
			t.Fatalf("drivePage: %v", err)
		}
		if sink.yields != 1 {
			t.Fatalf("yields = %d, want 1", sink.yields)
		}
		if runningAfterFn != 1 {
			t.Fatalf("seats running immediately after drivePage row callback returned = %d, want 1", runningAfterFn)
		}
	})
}

func TestForwardPageCountsOneUnitForEachRow(t *testing.T) {
	const totalRows = 100
	rows := make([][]types.Value, totalRows)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i + 1)), types.StringValue("v")}
	}
	_, txData := memTable(t, []catalog.Column{{Name: "s", Type: types.Of(types.String)}}, rows)

	tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	tx.EnableSeats(seats.NewPool(clock.Real{}, 1), seats.NewStatement())
	pl := planSQL(t, txData, "SELECT id, s FROM t ORDER BY id", nil, true)
	res := &sinkRows{}
	if _, err := StreamPage(ReadOnly(testSnap{tx: txData}), tx.Statement(), pl, nil, &pageTestLeader{}, PageRequest{Size: totalRows}, res); err != nil {
		t.Fatalf("StreamPage: %v", err)
	}
	if res.count != totalRows {
		t.Fatalf("rows = %d, want %d", res.count, totalRows)
	}
	if got := tx.WorkUnits(); got != totalRows {
		t.Fatalf("WorkUnits = %d, want %d", got, totalRows)
	}
}

type runningCheckSnap struct {
	testSnap
	pool    *seats.Pool
	checked *atomic.Int64
	zeroRun *atomic.Int64
}

func (s runningCheckSnap) wrap(fn func(key, value []byte) error) func(key, value []byte) error {
	return func(key, value []byte) error {
		if err := fn(key, value); err != nil {
			return err
		}
		if s.checked.Add(1) == 1 && s.pool.Snapshot().Running == 0 {
			s.zeroRun.Add(1)
		}
		return nil
	}
}

func (s runningCheckSnap) SnapshotLookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.tx.LookupRange(lower, upper, s.wrap(fn))
}

func (s runningCheckSnap) SnapshotCursor() (txn.ReadCursor, error) {
	c, err := s.tx.Cursor()
	if err != nil {
		return nil, err
	}
	return runningCheckCursor{ReadCursor: c, s: s}, nil
}

type runningCheckCursor struct {
	txn.ReadCursor
	s runningCheckSnap
}

func (c runningCheckCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.ReadCursor.LookupRange(lower, upper, c.s.wrap(fn))
}

func TestGroupShardsInheritTurnTakesSeatOnFirstCheck(t *testing.T) {
	rows := make([][]types.Value, 4)
	for i := range rows {
		rows[i] = []types.Value{
			types.StringValue(fmt.Sprintf("t%d", i%2)),
			types.Int64Value(int64(i + 1)),
			types.Int64Value(int64(i % 2)),
			types.StringValue("v"),
		}
	}
	all, parts := tenantedShardTable(t, rows, func(i int) int { return i % 2 })
	g := groupNode(t, all, "CROSS TENANT SELECT k, count(*) AS c FROM t GROUP BY k")
	mergers := make([]bind.Merger, len(g.Aggregates))
	for j, a := range g.Aggregates {
		m, ok := a.Merger()
		if !ok {
			t.Fatalf("aggregate %d not mergeable", j)
		}
		mergers[j] = m
	}

	pool := seats.NewPool(clock.Real{}, 1)
	parentTx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	parentTx.EnableSeats(pool, seats.NewStatement())
	if err := parentTx.PassRows(int(seats.HeavyAfter), 0); err != nil {
		t.Fatal(err)
	}
	defer parentTx.ReleaseTurn()
	parentAcct := parentTx.Statement()

	checked := make([]atomic.Int64, len(parts))
	zeroRun := make([]atomic.Int64, len(parts))
	views := make([]ShardView, len(parts))
	for i, p := range parts {
		views[i] = ShardView{
			Txn:     runningCheckSnap{testSnap: testSnap{tx: p}, pool: pool, checked: &checked[i], zeroRun: &zeroRun[i]},
			Account: account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }),
		}
	}
	r := newIsolatedRun(ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: all}, views: views}), parentAcct, &pageTestLeader{}, nil, nil, newTableCache(all.Tenant()), false)
	scope := parentAcct.Scope()
	defer scope.Release()
	groups := newGroups(scope)
	if err := r.groups.groupShards(g, &bind.Env{Work: parentAcct, Queries: testQueriesOf(r)}, views, mergers, &groups); err != nil {
		t.Fatalf("groupShards: %v", err)
	}
	for i := range parts {
		if checked[i].Load() == 0 {
			t.Fatalf("shard %d emitted no rows", i)
		}
		if zeroRun[i].Load() != 0 {
			t.Fatalf("shard %d ran first row check without holding a seat (zeroRun=%d)", i, zeroRun[i].Load())
		}
	}
}

func TestTopShardsReseatsAndCountsPostForkJoinWork(t *testing.T) {
	const perShard = 2500
	const k = 2000
	rows := make([][]types.Value, 2*perShard)
	for i := range rows {
		rows[i] = []types.Value{
			types.StringValue(fmt.Sprintf("t%d", i/perShard)),
			types.Int64Value(int64(i + 1)),
			types.Int64Value(int64(i)),
			types.StringValue("v"),
		}
	}
	all, parts := tenantedShardTable(t, rows, func(i int) int { return i / perShard })
	sNode, kLimit := sortNode(t, all, fmt.Sprintf("CROSS TENANT SELECT id, k, s FROM t ORDER BY k, id LIMIT %d", k))

	clk := clock.NewVirtual(clock.Real{})
	pool := seats.NewPool(clk, 1)
	var holder seats.Turn
	holder.Enable(pool, seats.NewStatement())
	if err := holder.Step(t.Context(), seats.HeavyAfter, nil); err != nil {
		t.Fatal(err)
	}
	var waited atomic.Int64
	pool.SetWaitObserver(func(time.Duration) { waited.Add(1) })

	parentTx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	parentTx.EnableSeats(pool, seats.NewStatement())
	parentAcct := parentTx.Statement()
	views := viewsOf(t, parts)
	r := newIsolatedRun(ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: all}, views: views}), parentAcct, &pageTestLeader{}, nil, nil, newTableCache(all.Tenant()), false)
	scope := parentAcct.Scope()
	defer scope.Release()

	var out []held
	var topErr error
	if err := testworkers.EachOn(2, 2, func(i int) error {
		if i == 0 {
			out, topErr = r.sorts.topShards(sNode, kLimit, &bind.Env{Work: parentAcct, Queries: testQueriesOf(r)}, views, scope)
			parentTx.FinishStatement()
			return nil
		}
		for pool.Snapshot().Waiting < 1 {
			if waited.Load() > 0 {
				break
			}
			runtime.Gosched()
		}
		holder.Release()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if topErr != nil {
		t.Fatalf("topShards: %v", topErr)
	}
	if len(out) != k {
		t.Fatalf("len(out) = %d, want %d", len(out), k)
	}
	if waited.Load() == 0 {
		t.Fatal("topShards did not queue for a seat after merging light shards past HeavyAfter")
	}
	// The units are those of the parts and, after the ForkJoin, one for each
	// comparison of the two sorts, each held size, and each encoded tenant
	// prefix.
	var want seats.Units
	var sizes []int
	var merged []held
	shardPool := seats.NewPool(clock.Real{}, 2)
	for _, p := range parts {
		tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
		tx.EnableSeats(shardPool, seats.NewStatement())
		acct := tx.Statement()
		sr := newIsolatedRun(Transactional(p), acct, &pageTestLeader{}, nil, nil, newTableCache(p.Tenant()), false)
		sc := acct.Scope()
		part, partSizes, err := sr.sorts.topRows(sNode, kLimit, &bind.Env{Work: acct, Queries: testQueriesOf(sr)}, nil, sc)
		if err != nil {
			t.Fatal(err)
		}
		sc.Release()
		tx.ReleaseTurn()
		want += tx.WorkUnits()
		merged = append(merged, part...)
		sizes = append(sizes, partSizes...)
	}
	slices.SortFunc(sizes, func(a, b int) int {
		want++
		return cmp.Compare(b, a)
	})
	want += seats.Units(min(k, len(sizes)) + len(merged))
	// The keys hold the primary key, so no comparison reaches the tenant.
	slices.SortStableFunc(merged, func(a, b held) int {
		want++
		for i, key := range sNode.Keys {
			if c := compareSorted(a.keys[i], b.keys[i], key.Desc, key.NullsFirst); c != 0 {
				return c
			}
		}
		return 0
	})

	if got := parentTx.WorkUnits(); got != want {
		t.Fatalf("WorkUnits = %d, want %d", got, want)
	}
	if sn := pool.Snapshot(); sn.Running != 0 || sn.Waiting != 0 {
		t.Fatalf("final seat snapshot = %+v, want Running=0 Waiting=0", sn)
	}
}

func TestTopShardsYieldsHeldSeatBeforeForkJoin(t *testing.T) {
	rows := make([][]types.Value, 4)
	for i := range rows {
		rows[i] = []types.Value{
			types.StringValue(fmt.Sprintf("t%d", i%2)),
			types.Int64Value(int64(i + 1)),
			types.Int64Value(int64(i % 2)),
			types.StringValue("v"),
		}
	}
	all, parts := tenantedShardTable(t, rows, func(i int) int { return i % 2 })
	sNode, kLimit := sortNode(t, all, "CROSS TENANT SELECT id, k, s FROM t ORDER BY k, id LIMIT 2")

	pool := seats.NewPool(clock.Real{}, 1)
	parentTx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	parentTx.EnableSeats(pool, seats.NewStatement())
	if err := parentTx.PassRows(int(seats.HeavyAfter), 0); err != nil {
		t.Fatal(err)
	}
	defer parentTx.ReleaseTurn()
	parentAcct := parentTx.Statement()
	views := viewsOf(t, parts)
	r := newIsolatedRun(ShardedReadOnly(shardedTestSnap{testSnap: testSnap{tx: all}, views: views}), parentAcct, &pageTestLeader{}, nil, nil, newTableCache(all.Tenant()), false)
	scope := parentAcct.Scope()
	defer scope.Release()

	out, err := r.sorts.topShards(sNode, kLimit, &bind.Env{Work: parentAcct, Queries: testQueriesOf(r)}, views, scope)
	if err != nil {
		t.Fatalf("topShards with held seat: %v", err)
	}
	if len(out) != 2 {
		t.Fatalf("len(out) = %d, want 2", len(out))
	}
}

func TestRowPipelineSkipStagedReseatsAfterYield(t *testing.T) {
	_, txData := memTable(t, []catalog.Column{{Name: "s", Type: types.Of(types.String)}}, nil)
	ins := planSQL(t, txData, "INSERT INTO t (id, s) VALUES (1, 'a'), (2, 'b')", nil, false).(*plan.Insert)

	pool := seats.NewPool(clock.Real{}, 1)
	tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	tx.EnableSeats(pool, seats.NewStatement())
	if err := tx.PassRows(int(seats.HeavyAfter), 0); err != nil {
		t.Fatal(err)
	}
	defer tx.FinishStatement()

	st := tx.Statement()
	rr := rowRunner{acct: st, runNode: nil}
	calls := 0
	runningOnSecond := -1
	pipe := rowPipeline{
		input:  valuesRowSource{rows: ins.Rows},
		errors: rowErrorSkipStaged{},
	}
	if _, err := pipe.run(rr, &bind.Env{Work: st}, func(int, []types.Value) error {
		calls++
		if calls == 1 {
			tx.Yield()
			return nil
		}
		runningOnSecond = pool.Snapshot().Running
		return nil
	}); err != nil {
		t.Fatalf("runSkipStaged: %v", err)
	}
	if calls != 2 || runningOnSecond != 1 {
		t.Fatalf("calls=%d runningOnSecond=%d, want calls=2 runningOnSecond=1", calls, runningOnSecond)
	}
}

func TestWrittenRowsSortedReseatsAfterYield(t *testing.T) {
	rows := [][]types.Value{
		{types.Int64Value(1), types.StringValue("b")},
		{types.Int64Value(2), types.StringValue("a")},
	}
	_, txData := memTable(t, []catalog.Column{{Name: "s", Type: types.Of(types.String)}}, rows)
	upd := planSQL(t, txData, "UPDATE t SET s = 'x' ORDER BY id + 0", nil, false).(*plan.Update)
	if upd.Sort == nil {
		t.Fatal("expected sorted writtenRows plan")
	}

	pool := seats.NewPool(clock.Real{}, 1)
	tx := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil })
	tx.EnableSeats(pool, seats.NewStatement())
	if err := tx.PassRows(int(seats.HeavyAfter), 0); err != nil {
		t.Fatal(err)
	}
	defer tx.FinishStatement()

	st := tx.Statement()
	r := newIsolatedRun(Transactional(txData), st, &pageTestLeader{}, nil, nil, newTableCache(txData.Tenant()), false)
	d := newTableDML(txData, r)
	calls := 0
	runningOnSecond := -1
	if err := d.writtenRows(&upd.Scan, upd.Where, upd.Written, &bind.Env{Work: st}, func(codec.Row, int) error {
		calls++
		if calls == 1 {
			tx.Yield()
			return nil
		}
		runningOnSecond = pool.Snapshot().Running
		return nil
	}); err != nil {
		t.Fatalf("writtenRows: %v", err)
	}
	if calls != 2 || runningOnSecond != 1 {
		t.Fatalf("calls=%d runningOnSecond=%d, want calls=2 runningOnSecond=1", calls, runningOnSecond)
	}
}
