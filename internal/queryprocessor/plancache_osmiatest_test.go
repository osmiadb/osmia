//go:build osmiatest

package queryprocessor

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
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
	b := &batchRun{plans: plans, parsed: parseSteps(t, steps), steps: steps, auth: DataBatch(internalcap.MintLoopbackDataTx())}
	for range 2 {
		if _, err := run(t.Context(), authorizer{}, l.router, begin(t, l), b, nil, nil, firstStepAuth{}, false, stmtStats{}); err != nil {
			t.Fatal(err)
		}
	}
	afterTwo := plans.ReadStats()
	if want := uint64(len(steps)); afterTwo.Misses != want || afterTwo.Reuses != want || afterTwo.Hits != 0 || afterTwo.Bypasses != 0 {
		t.Fatalf("after 2 runs on same catalog, stats = %+v, want misses=%d reuses=%d hits=0 bypasses=0", afterTwo, want, want)
	}
	batch(t, l, step("ALTER TABLE t ADD COLUMN m Nullable(INT64)"))
	res, err := run(t.Context(), authorizer{}, l.router, begin(t, l), b, nil, nil, firstStepAuth{}, false, stmtStats{})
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

// cacheCase is a statement that the tests of the cache of plans run in the
// transactions of several tenants: its step, whether it runs in a read-only
// transaction, and the size of its pages, or 0.
type cacheCase struct {
	step     Step
	readOnly bool
	pageSize uint32
}

// cacheCases are the statements of each family that the cache keeps,
// over the objects that setUpCacheObjects creates.
func cacheCases() []cacheCase {
	s := func(sql string, params ...types.Value) cacheCase { return cacheCase{step: step(sql, params...)} }
	ro := func(sql string) cacheCase { return cacheCase{step: step(sql), readOnly: true} }
	receipt := types.StringValue("no receipt")
	omitted := Step{SQL: "SELECT id FROM items WHERE OPTIONAL (v = $p1) ORDER BY id", Params: ParamMap{"p1": {State: bind.ParamOmitted}}}
	return []cacheCase{
		s("SELECT id, v FROM items ORDER BY id"),
		s("SELECT id FROM items WHERE v > $p1 ORDER BY id", types.Int64Value(0)),
		s("EXPLAIN SELECT id FROM items WHERE id = 1"),
		{step: step("SELECT id, v FROM items ORDER BY id"), pageSize: 1},
		s("SELECT c.id, c.org.name FROM custs AS c ORDER BY c.id"),
		s("SELECT id FROM items WHERE OPTIONAL (v = $p1) ORDER BY id", types.Int64Value(10)),
		{step: omitted},
		s("SELECT id FROM items WHERE id = $p1"),
		s("INSERT INTO items (id, v) VALUES (100, 1)"),
		s("INSERT INTO items (tn, id, v) VALUES ('a', 101, 1)"),
		s("INSERT INTO nums (id) VALUES (5)"),
		s("UPDATE items SET v = v + 1 WHERE id = 1"),
		s("DELETE FROM items WHERE id = 2"),
		s("EXPLAIN UPDATE items SET v = 0 WHERE id = 1"),
		s("TRUNCATE QUEUE q"),
		s("EMIT INTO ev (n) VALUES (7)"),
		s("EMIT INTO ev (tn, n) VALUES ('a', 8)"),
		s("EMIT ASYNC INTO q (tn, n) VALUES ('b', 9)"),
		s("CANCEL ON ev NAMED 'no event'"),
		s("ACK ON w $p1", receipt),
		s("NAK ON w $p1", receipt),
		s("DEFER ON w $p1 DELAY INTERVAL '5 seconds'", receipt),
		s("TERM ON w $p1", receipt),
		s("REDRIVE FROM dead_letters(w) WHERE n = 1 LIMIT 1"),
		s("INSERT INTO dead_letters(w) (n) VALUES (3) RETURNING tn, n"),
		s("DELETE FROM dead_letters(w) WHERE n = 3"),
		s("TRUNCATE STREAM ev"),
		ro("SELECT * FROM unsettled_events(w)"),
		ro("SELECT * FROM dead_letters(w)"),
		ro("SELECT tn, n FROM scheduled_events(ev)"),
	}
}

// setUpCacheObjects creates the objects of cacheCases in l, with rows of
// the tenants a and b, and returns the tenants a and b of tk_string, and the
// tenant 7 of tk_int64 with a key of the tenant ID "x" of that type, which
// no value of its tenant columns has.
func setUpCacheObjects(t *testing.T, l *Processor) (a, b, seven, bad tenant.Key) {
	t.Helper()
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TENANT TYPE tk_int64 AS INT64"),
		step("CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE TABLE orgs (tn tk_string, id INT64, name STRING, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE TABLE custs (tn tk_string, id INT64, org_id INT64, PRIMARY KEY (tn, id), LINK org (tn, org_id) TO orgs) TENANT KEY (tn)"),
		step("CREATE TABLE nums (tn tk_int64, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE STREAM ev (tn tk_string, n INT64) TENANT KEY (tn)"),
		step("CREATE CONSUMER w ON ev"),
		step("CREATE QUEUE q (tn tk_string, n INT64) TENANT KEY (tn)"),
	)
	var err error
	if a, err = tkString(l, "a"); err != nil {
		t.Fatal(err)
	}
	if b, err = tkString(l, "b"); err != nil {
		t.Fatal(err)
	}
	if seven, err = l.ResolveTenant(t.Context(), "tk_int64", "7", dberr.Sprintf("the tenant of the test")); err != nil {
		t.Fatal(err)
	}
	if bad, err = tenant.Of(seven.TypeID(), types.StringValue("x"), "the tenant of the test"); err != nil {
		t.Fatal(err)
	}
	for i, tn := range []tenant.Key{a, b} {
		n := int64(10 * (i + 1))
		if _, err := l.ExecuteTx(t.Context(), tn, []Step{
			step("INSERT INTO items (id, v) VALUES (1, $p1), (2, $p2), (3, $p3)", types.Int64Value(n), types.Int64Value(n+1), types.Int64Value(n+2)),
			step("INSERT INTO orgs (id, name) VALUES (1, $p1)", types.StringValue(fmt.Sprintf("org of %d", n))),
			step("INSERT INTO custs (id, org_id) VALUES (1, 1), (2, 1)"),
			step("EMIT INTO ev (n) VALUES ($p1) VISIBLE AFTER INTERVAL '1 hour'", types.Int64Value(n)),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	return a, b, seven, bad
}

// cacheRun is what a run of a statement gives that a client or the commit
// sees: the result, the error, the reads of the transaction, and the
// request of its commit. The tests compare the run of a statement whose
// plan comes from the cache with a run that binds it.
type cacheRun struct {
	result, err, reads, commit string
}

// runCached runs c in a new transaction of the tenant tn on the last
// committed state of l, with the plans of plans.
func runCached(t *testing.T, l *Processor, plans *plancache.Cache, tn tenant.Key, c cacheCase) cacheRun {
	t.Helper()
	tx := beginIn(t, l, tn)
	if c.readOnly {
		tx.ReadOnly()
	}
	parsed, err := parse(c.step.SQL, statements.RpcExecuteTx, tn, c.step.Params, c.pageSize > 0)
	if err != nil {
		t.Fatalf("parse %q: %v", c.step.SQL, err)
	}
	page, err := buildPageRequest(l.router, parsed, c.step.Params, tn, c.pageSize, "")
	if err != nil {
		t.Fatal(err)
	}
	res, err := execute(l.router, tx, plans, 0, parsed, c.step, page, l.lead, c.readOnly, nil, nil, nil, nil, nil, loopbackAuth{}, nil, nil)
	out := cacheRun{err: errorText(err), reads: fmt.Sprintf("%+v", tx.Reads())}
	if err == nil {
		res.Complete = nil
		out.result = fmt.Sprintf("%+v", res)
	}
	if !c.readOnly && err == nil {
		req, failure, err := tx.Request()
		// The writes have the numbers that each transaction takes from the
		// leader, such as row IDs, so the runs differ in them.
		out.commit = fmt.Sprintf("reads %+v, %d writes, %d mutations, %v, %v", req.Reads, len(req.Writes), len(req.Mutations), failure, err)
	}
	return out
}

// errorText returns the reason, the message, and the metadata of err, or
// "" for nil.
func errorText(err error) string {
	if err == nil {
		return ""
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return err.Error()
	}
	var md map[string]string
	for _, d := range e.Wire("t").Details() {
		if m, err := connectproto.UnmarshalErrorDetail(d); err == nil {
			if info, ok := m.(*errdetails.ErrorInfo); ok {
				md = info.GetMetadata()
			}
		}
	}
	return fmt.Sprintf("%v: %s %v", e.Reason(), e.Error(), md)
}
