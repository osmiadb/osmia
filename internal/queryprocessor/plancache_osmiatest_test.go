//go:build osmiatest

package queryprocessor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// With the defect plan_cache_crosses_tenants, a statement that takes its
// plan from the cache runs in the tenant of the request that filled the
// entry: the run of the tenant b reads and writes the rows of the tenant a,
// and differs from a bind in its own transaction.
func TestDefectPlanCacheCrossesTenants(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	a, b, _, _ := setUpCacheObjects(t, l)
	testport.SetDefect(plancache.DefectCrossesTenants, true)
	t.Cleanup(func() { testport.SetDefect(plancache.DefectCrossesTenants, false) })
	plans := &plancache.Cache{}
	differ := 0
	for _, c := range cacheCases() {
		runCached(t, l, plans, a, c)
		if runCached(t, l, plans, b, c) != runCached(t, l, &plancache.Cache{}, b, c) {
			differ++
		}
	}
	if differ == 0 {
		t.Fatal("with the defect, each statement of the tenant b runs as a bind in its own transaction does")
	}
}

// The plan of each family of the statements that the cache keeps, from the
// cache, gives the run of a tenant what a bind in its own transaction
// gives: the result, the error with its metadata, the reads, the page
// tokens, and the request of the commit with its reads of the definitions
// that the statement uses. The tenants a, b, and a again take the plan that
// the first run of a filled, and so do the tenant 7 of tk_int64, a tenant
// of that type that no value of its tenant columns has, and 7 again.
func TestAPlanFromTheCacheRunsInTheTenantOfItsTransaction(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	a, b, seven, bad := setUpCacheObjects(t, l)
	plans := &plancache.Cache{}
	cases := cacheCases()
	keys := map[string]bool{}
	for _, c := range cases {
		keys[fmt.Sprint(c.step.SQL, c.readOnly, c.pageSize > 0)] = true
		tenants := []tenant.Key{a, b, a}
		if strings.Contains(c.step.SQL, "nums") {
			tenants = []tenant.Key{seven, bad, seven}
		}
		for i, tn := range tenants {
			cached := runCached(t, l, plans, tn, c)
			bound := runCached(t, l, &plancache.Cache{}, tn, c)
			if cached != bound {
				t.Errorf("%s in the run %d: the plan from the cache gives\n%+v\nand a bind gives\n%+v", c.step.SQL, i, cached, bound)
			}
		}
	}
	stats := plans.ReadStats()
	wantMisses, wantHits := uint64(len(keys)), uint64(3*len(cases)-len(keys))
	if stats.Misses != wantMisses || stats.Hits != wantHits || stats.Bypasses != 0 || stats.Reuses != 0 {
		t.Errorf("cache stats = %+v, want misses=%d hits=%d bypasses=0 reuses=0", stats, wantMisses, wantHits)
	}
}

// A statement after a DDL statement that committed reads the new catalog
// version: it binds again, and reads the new definition.
func TestADDLStatementGivesTheStatementsAfterItANewPlan(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO t (id) VALUES (1)"))
	before := l.plans.ReadStats()
	first := batch(t, l, step("SELECT * FROM t"))
	afterFirst := l.plans.ReadStats()
	if afterFirst.Misses != before.Misses+1 || afterFirst.Hits != before.Hits {
		t.Errorf("first SELECT * stats = %+v (before %+v), want 1 miss and 0 hits", afterFirst, before)
	}
	batch(t, l, step("SELECT * FROM t"))
	afterHit := l.plans.ReadStats()
	if afterHit.Hits != afterFirst.Hits+1 || afterHit.Misses != afterFirst.Misses {
		t.Errorf("repeated SELECT * stats = %+v (before %+v), want 1 hit and 0 misses", afterHit, afterFirst)
	}
	batch(t, l, step("ALTER TABLE t ADD COLUMN n Nullable(INT64)"))
	afterDDL := l.plans.ReadStats()
	second := batch(t, l, step("SELECT * FROM t"))
	afterSecond := l.plans.ReadStats()
	if len(first[0].Columns) != 1 || len(second[0].Columns) != 2 {
		t.Errorf("SELECT * gives the columns %v before ALTER TABLE and %v after it, want 1 and 2", first[0].Columns, second[0].Columns)
	}
	if afterSecond.Misses != afterDDL.Misses+1 || afterSecond.Hits != afterDDL.Hits {
		t.Errorf("SELECT * after ALTER TABLE stats = %+v (after DDL %+v), want 1 miss and 0 hits", afterSecond, afterDDL)
	}
}

// A batch that runs again on the catalog version of its run before takes
// the plan of each step from that run, without a lookup in the cache.
func TestABatchThatRunsAgainOnTheSameCatalogReusesItsPlans(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE t (id INT64, n INT64, PRIMARY KEY (id))"))
	steps := []Step{step("SELECT * FROM t"), step("INSERT INTO t (id, n) VALUES (1, 1)"), step("UPDATE t SET n = n + 1 WHERE id = 1")}
	plans := &plancache.Cache{}
	b := &batchRun{plans: plans, parsed: parseSteps(t, steps), steps: steps}
	for range 2 {
		if _, err := run(begin(t, l), b, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	afterTwo := plans.ReadStats()
	if want := uint64(len(steps)); afterTwo.Misses != want || afterTwo.Reuses != want || afterTwo.Hits != 0 || afterTwo.Bypasses != 0 {
		t.Fatalf("after 2 runs on same catalog, stats = %+v, want misses=%d reuses=%d hits=0 bypasses=0", afterTwo, want, want)
	}
	batch(t, l, step("ALTER TABLE t ADD COLUMN m Nullable(INT64)"))
	res, err := run(begin(t, l), b, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res[0].Columns) != 3 {
		t.Errorf("after ALTER TABLE, SELECT * returned %d columns, want 3", len(res[0].Columns))
	}
	afterAlter := plans.ReadStats()
	if wantMisses, wantReuses := uint64(2*len(steps)), uint64(len(steps)); afterAlter.Misses != wantMisses || afterAlter.Reuses != wantReuses || afterAlter.Hits != 0 {
		t.Fatalf("after ALTER TABLE, stats = %+v, want misses=%d reuses=%d hits=0", afterAlter, wantMisses, wantReuses)
	}
}

func TestTheCacheStaysWithinItsBoundsUnderConcurrentRequests(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO t (id) VALUES (1)"))
	plans := &plancache.Cache{}
	const texts, workers = 2 * plancache.Entries, 8
	txs := make([]*txn.Tx, workers)
	for i := range txs {
		txs[i] = begin(t, l)
	}
	parsed := make([]*syntax.Parsed, texts)
	for i := range parsed {
		p, perr := syntax.Parse(fmt.Sprintf("SELECT id + %d FROM t", i))
		if perr != nil {
			t.Fatal(perr)
		}
		parsed[i] = p
	}
	if err := testworkers.EachOn(workers, workers, func(w int) error {
		tx := txs[w]
		for i := w; i < 2*texts; i += workers {
			k := (i * 7919) % texts
			pr, err := plans.Prepare(tx, parsed[k], bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(nil))
			if err != nil {
				return err
			}
			stmt, err := tx.BeginStatement(0)
			if err != nil {
				return err
			}
			res, err := exec.Execute(tx, stmt, pr.Plan, pr.Values, l.lead)
			if err != nil {
				return err
			}
			if got := res.Rows[0][0]; !types.Identical(got, types.Int64Value(int64(1+k))) {
				return fmt.Errorf("SELECT id + %d gives %v", k, got)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	totalEntries := 0
	for i, sh := range plans.ReadShardStats() {
		if sh.Entries > plancache.MaxEntriesPerShard || sh.Bytes > plancache.MaxBytesPerShard || sh.Order != sh.Entries {
			t.Errorf("shard %d out of bounds: %+v (max entries %d, max bytes %d)", i, sh, plancache.MaxEntriesPerShard, plancache.MaxBytesPerShard)
		}
		totalEntries += sh.Entries
	}
	if totalEntries == 0 || totalEntries > plancache.Entries {
		t.Errorf("total entries = %d, want in (0, %d]", totalEntries, plancache.Entries)
	}
}
