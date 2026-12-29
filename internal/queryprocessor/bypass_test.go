package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestIsSystemBypassOnlyQuery(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want bool
	}{
		{"select system.queries", "SELECT * FROM system.queries", true},
		{"select system.watches", "SELECT * FROM system.watches", true},
		{"explain select system.watches", "EXPLAIN SELECT * FROM system.watches", true},
		{"union system.queries and system.watches", "SELECT id FROM system.queries UNION ALL SELECT id FROM system.watches", true},
		{"cte joining system.queries and system.watches", "WITH w AS (SELECT id FROM system.watches) SELECT id FROM system.queries WHERE id IN (SELECT id FROM w)", true},
		{"exists system.watches", "SELECT 1 WHERE EXISTS (SELECT 1 FROM system.watches)", true},
		{"union system.watches and system.tables", "SELECT * FROM system.watches UNION ALL SELECT * FROM system.tables", false},
		{"exists system.watches with system.tables", "SELECT * FROM system.watches WHERE EXISTS (SELECT 1 FROM system.tables)", false},
		{"exists system.watches with user table", "SELECT * FROM system.watches WHERE EXISTS (SELECT 1 FROM user_t)", false},
		{"union system.watches and user table", "SELECT id FROM system.watches UNION ALL SELECT id FROM user_t", false},
		{"cross tenant system.watches", "CROSS TENANT SELECT * FROM system.watches", false},
		{"explain select system.queries", "EXPLAIN SELECT * FROM system.queries", true},
		{"union system.queries", "SELECT id FROM system.queries UNION ALL SELECT id FROM system.queries", true},
		{"cte from system.queries", "WITH q AS (SELECT * FROM system.queries) SELECT * FROM q", true},
		{"chained cte from system.queries", "WITH q AS (SELECT * FROM system.queries), q2 AS (SELECT * FROM q) SELECT * FROM q2", true},
		{"cte reused in subquery", "WITH q AS (SELECT * FROM system.queries) SELECT * FROM system.queries WHERE id IN (SELECT id FROM q)", true},
		{"exists system.queries", "SELECT 1 WHERE EXISTS (SELECT 1 FROM system.queries)", true},
		{"aggregate over system.queries", "SELECT count(*) FROM system.queries", true},
		{"zero relations", "SELECT 1", false},
		{"union zero relations", "SELECT 1 UNION ALL SELECT 2", false},
		{"cte zero relations", "WITH q AS (SELECT 1) SELECT * FROM q", false},
		{"non-bypass system view", "SELECT * FROM system.tables", false},
		{"union bypass and system.tables", "SELECT * FROM system.queries UNION ALL SELECT * FROM system.tables", false},
		{"union bypass and user table", "SELECT * FROM system.queries UNION ALL SELECT * FROM user_t", false},
		{"user table only", "SELECT * FROM user_t", false},
		{"unqualified queries", "SELECT * FROM queries", false},
		{"public.queries", "SELECT * FROM public.queries", false},
		{"uppercase SYSTEM schema", `SELECT * FROM "SYSTEM".queries`, false},
		{"uppercase QUERIES name", `SELECT * FROM system."QUERIES"`, false},
		{"exists subquery user table", "SELECT * FROM system.queries WHERE EXISTS (SELECT 1 FROM user_t)", false},
		{"in subquery user table", "SELECT * FROM system.queries WHERE id IN (SELECT id FROM user_t)", false},
		{"scalar subquery user table", "SELECT (SELECT count(*) FROM user_t) FROM system.queries", false},
		{"array subquery user table", "SELECT ARRAY(SELECT id FROM user_t) FROM system.queries", false},
		{"order by subquery user table", "SELECT * FROM system.queries ORDER BY (SELECT count(*) FROM user_t)", false},
		{"group by subquery user table", "SELECT count(*) FROM system.queries GROUP BY (SELECT max(id) FROM user_t)", false},
		{"fill from subquery user table", "SELECT id FROM system.queries GROUP BY id FILL FROM (SELECT min(id) FROM user_t) TO 10 STEP 1", false},
		{"fill to subquery user table", "SELECT id FROM system.queries GROUP BY id FILL FROM 1 TO (SELECT max(id) FROM user_t) STEP 1", false},
		{"fill step subquery user table", "SELECT id FROM system.queries GROUP BY id FILL FROM 1 TO 10 STEP (SELECT 1 FROM user_t)", false},
		{"fill time zone subquery user table", "SELECT id FROM system.queries GROUP BY id FILL FROM 1 TO 10 STEP 1 TIME ZONE (SELECT tz FROM user_t)", false},
		{"order by switch subquery user table", "SELECT id FROM system.queries ORDER BY SWITCH $p WHEN 'a' THEN (SELECT count(*) FROM user_t) END", false},
		{"having subquery user table", "SELECT * FROM system.queries GROUP BY id HAVING count(*) > (SELECT count(*) FROM user_t)", false},
		{"limit subquery user table", "SELECT * FROM system.queries LIMIT (SELECT count(*) FROM user_t)", false},
		{"cte shadowed by user table in subquery", "WITH q AS (SELECT * FROM system.queries) SELECT * FROM q WHERE EXISTS (WITH q AS (SELECT * FROM user_t) SELECT * FROM q)", false},
		{"cte shadowed by bypass view in subquery", "WITH q AS (SELECT * FROM system.queries) SELECT * FROM q WHERE EXISTS (WITH q AS (SELECT * FROM system.queries) SELECT * FROM q)", true},
		{"cte of one subquery not visible to sibling subquery", "SELECT * FROM system.queries WHERE EXISTS (WITH u AS (SELECT * FROM system.queries) SELECT * FROM u) AND EXISTS (SELECT * FROM u)", false},
		{"cte of a subquery not visible to later union branch", "SELECT * FROM system.queries WHERE EXISTS (WITH u AS (SELECT * FROM system.queries) SELECT * FROM u) UNION ALL SELECT * FROM u", false},
		{"table function with bypass view", "SELECT * FROM system.queries, unnest(ARRAY[1]) AS u", false},
		{"table function only", "SELECT * FROM unnest(ARRAY[1]) AS u", false},
		{"unused cte referencing user table", "WITH u AS (SELECT * FROM user_t) SELECT * FROM system.queries", false},
		{"qualified name matching cte", "WITH q AS (SELECT * FROM system.queries) SELECT * FROM public.q", false},
		{"self-referencing cte", "WITH a AS (SELECT * FROM a) SELECT * FROM system.queries", false},
		{"cross tenant system.queries", "CROSS TENANT SELECT * FROM system.queries", false},
		{"explain non-query", "EXPLAIN DELETE FROM user_t", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := syntax.Parse(tc.sql)
			if err != nil {
				t.Fatalf("syntax.Parse(%q) = %v", tc.sql, err)
			}
			if got := isSystemBypassOnlyQuery(parsed.Statement); got != tc.want {
				t.Fatalf("isSystemBypassOnlyQuery(%q) = %t, want %t", tc.sql, got, tc.want)
			}
		})
	}

	// Verify mixed system.queries + user_t AST directly (even though the SQL
	// grammar rejects JOIN).
	mixed := &syntax.Query{
		Selects: []*syntax.Select{
			{From: &syntax.From{First: &syntax.TableName{Name: syntax.QualifiedObjectName(&syntax.Ident{Name: "system"}, &syntax.Ident{Name: "queries"})}}},
			{From: &syntax.From{First: &syntax.TableName{Name: syntax.UnqualifiedObjectName(&syntax.Ident{Name: "user_t"})}}},
		},
	}
	if isSystemBypassOnlyQuery(mixed) {
		t.Fatal("mixed system.queries and user_t query bypassed slotgate")
	}
	nestedCross := &syntax.Query{
		Selects: []*syntax.Select{{
			From:  &syntax.From{First: &syntax.TableName{Name: syntax.QualifiedObjectName(&syntax.Ident{Name: "system"}, &syntax.Ident{Name: "queries"})}},
			Where: &syntax.Exists{Query: &syntax.Query{CrossTenant: true, Selects: []*syntax.Select{{From: &syntax.From{First: &syntax.TableName{Name: syntax.QualifiedObjectName(&syntax.Ident{Name: "system"}, &syntax.Ident{Name: "queries"})}}}}}},
		}},
	}
	if isSystemBypassOnlyQuery(nestedCross) {
		t.Fatal("nested CROSS TENANT subquery bypassed slotgate")
	}
}

func fillSlots(t *testing.T, g *slotgate.Gate) {
	t.Helper()
	for range slotgate.MaxInProgress {
		if err := g.Begin(slotgate.KindBatch); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for range slotgate.MaxInProgress {
			g.End(slotgate.KindBatch)
		}
	})
}

func TestMetaAndGlobalSaturatedBypassAndControlJob(t *testing.T) {
	// Single-shard saturation: ControlJob bypasses while StartJob and user
	// queries fail with SERVER_BUSY, and system.queries bypasses.
	l := newEnv(t, true).start(t, clock.Real{})
	batch(t, l, step("CREATE TABLE user_t (id INT64, PRIMARY KEY (id))"))
	fillSlots(t, l.slots)

	_, cjErr := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "ControlJob while saturated", cjErr, reasons.ObjectNotFound)
	_, _, startJobErr := l.StartJob(t.Context(), StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM user_t", Cap: internalcap.MintLoopbackJob()}, nil)
	wantLimit(t, "StartJob while saturated", startJobErr, reasons.ServerBusy, "transactions_in_progress")
	bypassBefore := testport.SceneCount(testport.QuerySlotBypassed)
	if _, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT * FROM system.queries", nil, 0, "", discardRows{}); err != nil {
		t.Fatalf("system.queries while saturated = %v, want nil", err)
	}
	if testport.Enabled && testport.SceneCount(testport.QuerySlotBypassed) <= bypassBefore {
		t.Fatal("system.queries at MaxInProgress did not emit QuerySlotBypassed scene")
	}
	bypassBefore = testport.SceneCount(testport.QuerySlotBypassed)
	if _, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT * FROM system.watches", nil, 0, "", discardRows{}); err != nil {
		t.Fatalf("system.watches while saturated = %v, want nil", err)
	}
	if testport.Enabled && testport.SceneCount(testport.QuerySlotBypassed) <= bypassBefore {
		t.Fatal("system.watches at MaxInProgress did not emit QuerySlotBypassed scene")
	}
	bypassBefore = testport.SceneCount(testport.QuerySlotBypassed)
	if _, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id FROM system.queries UNION ALL SELECT id FROM system.watches", nil, 0, "", discardRows{}); err != nil {
		t.Fatalf("system.queries UNION ALL system.watches while saturated = %v, want nil", err)
	}
	if testport.Enabled && testport.SceneCount(testport.QuerySlotBypassed) <= bypassBefore {
		t.Fatal("system.queries UNION ALL system.watches at MaxInProgress did not emit QuerySlotBypassed scene")
	}
	wantLimit(t, "mixed subquery while saturated", l.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.queries WHERE EXISTS (SELECT 1 FROM user_t)", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "system.watches union system.tables while saturated", l.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.watches UNION ALL SELECT * FROM system.tables", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "system.watches exists system.tables while saturated", l.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.watches WHERE EXISTS (SELECT 1 FROM system.tables)", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "system.watches union user table while saturated", l.Query(t.Context(), tenant.Key{}, "SELECT id FROM system.watches UNION ALL SELECT id FROM user_t", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "system.watches exists user table while saturated", l.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.watches WHERE EXISTS (SELECT 1 FROM user_t)", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "table function while saturated", l.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.queries, unnest(ARRAY[1]) AS u", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "SELECT 1 while saturated", l.Query(t.Context(), tenant.Key{}, "SELECT 1", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")

	// Multi-shard Meta saturated: system.queries and EXPLAIN bypass Meta's
	// slotgate and BeginInFlight, while mixed/user queries fail with
	// SERVER_BUSY and ControlJob stays unblocked.
	e := newMultiEnv(t)
	e.ddl(step("CREATE TABLE shared_m (id INT64, PRIMARY KEY (id))"))
	fillSlots(t, e.query.slots)
	e.router.meta.inFlightMax.Store(1)
	releaseMeta, err := e.router.meta.BeginInFlight(SlotCounted)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseMeta()
	metaBypassBefore := e.router.meta.bypassCalls.Load()
	e.metrics.mu.Lock()
	queryMetricBefore := e.metrics.inProgress[kindQuery]
	e.metrics.mu.Unlock()

	if err := e.query.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.queries", nil, discardRows{}); err != nil {
		t.Fatalf("multi meta-saturated system.queries = %v, want nil", err)
	}
	if err := e.query.Query(t.Context(), tenant.Key{}, "EXPLAIN SELECT * FROM system.queries", nil, discardRows{}); err != nil {
		t.Fatalf("multi meta-saturated EXPLAIN system.queries = %v, want nil", err)
	}
	if err := e.query.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.watches", nil, discardRows{}); err != nil {
		t.Fatalf("multi meta-saturated system.watches = %v, want nil", err)
	}
	if err := e.query.Query(t.Context(), tenant.Key{}, "WITH w AS (SELECT id FROM system.watches) SELECT id FROM system.queries WHERE id IN (SELECT id FROM w)", nil, discardRows{}); err != nil {
		t.Fatalf("multi meta-saturated combined queries+watches = %v, want nil", err)
	}
	if e.router.meta.bypassCalls.Load() <= metaBypassBefore {
		t.Fatal("system.queries did not call Meta BeginInFlight(SlotBypass)")
	}
	e.metrics.mu.Lock()
	queryMetricAfter := e.metrics.inProgress[kindQuery]
	e.metrics.mu.Unlock()
	if queryMetricAfter != queryMetricBefore {
		t.Fatalf("osmia_queries_active{kind=QUERY} changed from %d to %d during bypass", queryMetricBefore, queryMetricAfter)
	}
	_, multiCJErr := e.query.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "multi meta-saturated ControlJob", multiCJErr, reasons.ObjectNotFound)
	wantLimit(t, "multi meta-saturated mixed union", e.query.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.queries UNION ALL SELECT * FROM shared_m", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "multi meta-saturated mixed subquery", e.query.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.queries WHERE EXISTS (SELECT 1 FROM shared_m)", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "multi meta-saturated system.watches exists system.tables", e.query.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.watches WHERE EXISTS (SELECT 1 FROM system.tables)", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "multi meta-saturated system.watches union shared_m", e.query.Query(t.Context(), tenant.Key{}, "SELECT id FROM system.watches UNION ALL SELECT id FROM shared_m", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "multi meta-saturated system.watches exists shared_m", e.query.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.watches WHERE EXISTS (SELECT 1 FROM shared_m)", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	wantLimit(t, "multi meta-saturated SELECT 1", e.query.Query(t.Context(), tenant.Key{}, "SELECT 1", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")

	// Independent Global-saturated + Data-saturated check (Meta NOT saturated).
	g := newMultiEnv(t)
	g.ddl(step("CREATE TABLE shared_g (id INT64, PRIMARY KEY (id))"))
	g.router.global.inFlightMax.Store(1)
	releaseGlobal, err := g.router.global.BeginInFlight(SlotCounted)
	if err != nil {
		t.Fatal(err)
	}
	defer releaseGlobal()
	var dataReleases []func()
	for _, sh := range g.router.dataShards {
		sh.inFlightMax.Store(1)
		rel, err := sh.BeginInFlight(SlotCounted)
		if err != nil {
			t.Fatal(err)
		}
		dataReleases = append(dataReleases, rel)
	}
	defer func() {
		for _, rel := range dataReleases {
			rel()
		}
	}()
	// Normal query touching Global fails with SERVER_BUSY.
	wantLimit(t, "global-saturated normal query", g.query.Query(t.Context(), tenant.Key{}, "SELECT * FROM shared_g", nil, discardRows{}), reasons.ServerBusy, "transactions_in_progress")
	// Diagnostic system.queries succeeds even with Global saturated.
	if err := g.query.Query(t.Context(), tenant.Key{}, "SELECT * FROM system.queries", nil, discardRows{}); err != nil {
		t.Fatalf("global-saturated system.queries = %v, want nil", err)
	}
	// Direct Scatter with Admission=SlotBypass bypasses Global saturation cleanly.
	globalBypassBefore := g.router.global.bypassCalls.Load()
	parsed, perr := syntax.Parse("SELECT * FROM shared_g")
	if perr != nil {
		t.Fatal(perr)
	}
	if _, err := multiview.Scatter(t.Context(), multiview.ScatterDeps{
		Cap:       internalcap.MintLoopbackQuery(),
		Router:    mvRouterAdapter{r: g.router, admission: slotgate.Bypass},
		Snapshots: g.query.snapshots,
		Catalogs:  g.query.catalogs,
		Now:       g.query.now,
		MonoNow:   g.query.monoNow,
		Lead:      g.query.lead,
		Prepare: func(bindTx *multiview.MetaBindView) (multiview.PreparedScatter, error) {
			cp, err := g.query.plans.LookupPlan(bindTx, parsed, bind.Request{Query: true, ReadOnly: true}, nil)
			if err != nil {
				return multiview.PreparedScatter{}, err
			}
			return multiview.PreparedScatter{
				Plan:       cp.Bound.Plan,
				NeedGlobal: false,
				OnGlobal:   nil,
				Stream: func(*multiview.MultiView, *account.Statement, exec.Leader) (exec.PageTokens, error) {
					return exec.PageTokens{}, nil
				},
			}, nil
		},
		NewStatement:         g.query.statement,
		EnableSeats:          nil,
		MinCatalogVersion:    minCatalogVersion,
		ReportCatalogVersion: reportCatalogVersion,
	}, newRequest(t.Context(), tenant.Key{}), multiview.GlobalScope()); err != nil {
		t.Fatalf("global-saturated Scatter SlotBypass = %v", err)
	}
	if g.router.global.bypassCalls.Load() <= globalBypassBefore {
		t.Fatal("global-saturated Scatter SlotBypass did not call Global BeginInFlight(SlotBypass)")
	}
	if g.router.global.ID() == shardmap.GlobalID && g.router.global.inFlight.Load() != 1 {
		t.Fatalf("global inFlight = %d, want 1", g.router.global.inFlight.Load())
	}

	// Verify Scatter with Admission=SlotBypass uses SlotBypass (never SlotCounted)
	// across Meta, Global, AND every Data Shard when all shards are saturated.
	g.router.meta.inFlightMax.Store(1)
	relMeta, err := g.router.meta.BeginInFlight(SlotCounted)
	if err != nil {
		t.Fatal(err)
	}
	defer relMeta()
	for _, sh := range g.shards {
		sh.bypassCalls.Store(0)
		sh.inFlightCalls.Store(0)
	}
	allDeps := multiview.ScatterDeps{
		Cap:       internalcap.MintLoopbackQuery(),
		Router:    mvRouterAdapter{r: g.router, admission: slotgate.Bypass},
		Snapshots: g.query.snapshots,
		Catalogs:  g.query.catalogs,
		Now:       g.query.now,
		MonoNow:   g.query.monoNow,
		Lead:      g.query.lead,
		Prepare: func(*multiview.MetaBindView) (multiview.PreparedScatter, error) {
			return multiview.PreparedScatter{
				Plan:       &plan.Select{Root: &plan.SystemView{View: systemviews.StreamStats, Mode: catalog.ModeNoTenant}},
				NeedGlobal: false,
				OnGlobal:   nil,
				Stream: func(*multiview.MultiView, *account.Statement, exec.Leader) (exec.PageTokens, error) {
					return exec.PageTokens{}, nil
				},
			}, nil
		},
		NewStatement:         g.query.statement,
		EnableSeats:          nil,
		MinCatalogVersion:    minCatalogVersion,
		ReportCatalogVersion: reportCatalogVersion,
	}
	if _, err := multiview.Scatter(t.Context(), allDeps, newRequest(t.Context(), tenant.Key{}), multiview.GlobalScope()); err != nil {
		t.Fatalf("all-shard saturated Scatter SlotBypass = %v, want nil", err)
	}
	for _, sh := range g.shards {
		if sh.bypassCalls.Load() != 1 || sh.inFlightCalls.Load() != 0 {
			t.Errorf("shard %s: bypassCalls=%d inFlightCalls=%d, want 1, 0", sh.id, sh.bypassCalls.Load(), sh.inFlightCalls.Load())
		}
	}
	allDeps.Router = mvRouterAdapter{r: g.router, admission: slotgate.Counted}
	wantLimit(t, "all-shard saturated Scatter SlotCounted", func() error {
		_, err := multiview.Scatter(t.Context(), allDeps, newRequest(t.Context(), tenant.Key{}), multiview.GlobalScope())
		return err
	}(), reasons.ServerBusy, "transactions_in_progress")
}

func TestRequestTagAndTraceIDPropagation(t *testing.T) {
	tag, err := ids.ParseTag("checkout.read")
	if err != nil {
		t.Fatal(err)
	}
	const trace = "0af7651916cd43dd8448eb211c80319c"
	ctx := logging.WithTraceID(WithRequestTag(t.Context(), opt.Some(tag)), trace)
	req := newRequest(ctx, tenant.Key{})
	if got, ok := req.Tag.Get(); !ok || got != tag {
		t.Fatalf("req.Tag = (%v, %t), want (%v, true)", got, ok, tag)
	}
	if req.TraceID != ids.TraceID(trace) {
		t.Fatalf("req.TraceID = %q, want %q", req.TraceID, trace)
	}
	emptyReq := newRequest(WithRequestTag(t.Context(), opt.None[ids.Tag]()), tenant.Key{})
	if emptyReq.Tag.IsSome() || emptyReq.TraceID != "" {
		t.Fatalf("emptyReq = (tag=%v, trace=%q), want (None, \"\")", emptyReq.Tag, emptyReq.TraceID)
	}
}
