package plancache

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestAShardEvictsTheEntryUsedLeastRecently(t *testing.T) {
	var sh planShard
	key := func(i int) cacheKey { return cacheKey{sql: fmt.Sprint(i)} }
	limit := Entries / shards
	for i := range limit {
		sh.put(planEntry{key: key(i), bound: &Bound{}, size: 1}, nil)
	}
	if _, ok := sh.get(key(0)); !ok {
		t.Fatal("the shard does not hold the first entry")
	}
	sh.put(planEntry{key: key(limit), bound: &Bound{}, size: 1}, nil)
	held := slices.Collect(maps.Keys(sh.entries))
	if _, ok := sh.entries[key(0)]; !ok || len(held) != limit {
		t.Errorf("the shard holds %d entries, and the entry used last stays %t", len(held), ok)
	}
	if _, ok := sh.entries[key(1)]; ok {
		t.Error("the shard keeps the entry used least recently")
	}
	big := planEntry{key: key(-1), bound: &Bound{}, size: bytesBound / shards}
	sh.put(big, nil)
	if len(sh.entries) != 1 || sh.bytes != big.size {
		t.Errorf("after an entry of the bytes of the shard, the shard holds %d entries of %d bytes, want the entry alone", len(sh.entries), sh.bytes)
	}
}

type fakeBindSource struct {
	version      logentry.LSN
	wroteCatalog bool
	tn           tenant.Key
}

func (f fakeBindSource) Get(catalog.ReadSource, []byte) ([]byte, bool, error) { return nil, false, nil }
func (f fakeBindSource) LookupRange(_, _ []byte, _ func(key, value []byte) error) error {
	return nil
}
func (f fakeBindSource) Catalog() catalog.Reader         { return nil }
func (f fakeBindSource) SnapshotCatalog() catalog.Reader { return nil }
func (f fakeBindSource) CatalogVersion() logentry.LSN    { return f.version }
func (f fakeBindSource) WroteCatalog() bool              { return f.wroteCatalog }
func (f fakeBindSource) Tenant() tenant.Key              { return f.tn }

func TestLookupBypassHitMissReuseAndCatalogVersion(t *testing.T) {
	c := &Cache{}
	parsed, perr := syntax.Parse("SELECT 1")
	if perr != nil {
		t.Fatal(perr)
	}
	var reuse Reused
	tx1 := fakeBindSource{version: 1}
	cp1, err := c.LookupPlan(tx1, parsed, bind.Request{}, &reuse)
	if err != nil || !cp1.Cached {
		t.Fatalf("first LookupPlan = %+v, %v", cp1, err)
	}
	if _, err := c.LookupPlan(tx1, parsed, bind.Request{}, &reuse); err != nil {
		t.Fatal(err)
	}
	if _, err := c.LookupPlan(tx1, parsed, bind.Request{}, nil); err != nil {
		t.Fatal(err)
	}
	tx2 := fakeBindSource{version: 2}
	if _, err := c.LookupPlan(tx2, parsed, bind.Request{}, &reuse); err != nil {
		t.Fatal(err)
	}
	wroteTx := fakeBindSource{version: 2, wroteCatalog: true}
	cpWrote, err := c.LookupPlan(wroteTx, parsed, bind.Request{}, &reuse)
	if err != nil || cpWrote.Cached {
		t.Fatalf("wroteCatalog LookupPlan = %+v, %v, want uncached", cpWrote, err)
	}
	longParsed, perr := syntax.Parse("SELECT 1 /*" + strings.Repeat(" ", MaxText) + "*/")
	if perr != nil {
		t.Fatal(perr)
	}
	cpLong, err := c.LookupPlan(tx2, longParsed, bind.Request{}, nil)
	if err != nil || cpLong.Cached {
		t.Fatalf("long SQL LookupPlan = %+v, %v, want uncached", cpLong, err)
	}
	if c.misses.Load() != 2 || c.reuses.Load() != 1 || c.hits.Load() != 1 || c.bypass.Load() != 2 {
		t.Fatalf("counters miss=%d reuse=%d hit=%d bypass=%d, want 2,1,1,2",
			c.misses.Load(), c.reuses.Load(), c.hits.Load(), c.bypass.Load())
	}
}

func TestCacheKeyDiscriminatesTenantType(t *testing.T) {
	c := &Cache{}
	parsed, perr := syntax.Parse("SELECT 1")
	if perr != nil {
		t.Fatal(perr)
	}
	tx := fakeBindSource{version: 1}
	t1 := bind.Request{Scope: bind.TenantScope{TenantType: opt.Some(ids.TenantTypeID(1))}}
	t2 := bind.Request{Scope: bind.TenantScope{TenantType: opt.Some(ids.TenantTypeID(2))}}
	none := bind.Request{}
	for _, req := range []bind.Request{t1, t2, none} {
		if _, err := c.LookupPlan(tx, parsed, req, nil); err != nil {
			t.Fatal(err)
		}
	}
	if c.misses.Load() != 3 || c.hits.Load() != 0 {
		t.Fatalf("after 3 distinct tenant scopes: misses=%d hits=%d, want 3, 0", c.misses.Load(), c.hits.Load())
	}
	if _, err := c.LookupPlan(tx, parsed, t1, nil); err != nil {
		t.Fatal(err)
	}
	if c.misses.Load() != 3 || c.hits.Load() != 1 {
		t.Fatalf("after repeating t1: misses=%d hits=%d, want 3, 1", c.misses.Load(), c.hits.Load())
	}
}

func TestCacheableAndBindCatalog(t *testing.T) {
	sel, perr := syntax.Parse("SELECT 1")
	if perr != nil || !cacheable(sel) {
		t.Fatalf("SELECT 1 should be cacheable (err=%v)", perr)
	}
	ddl, perr := syntax.Parse("CREATE TABLE t (id INT64, PRIMARY KEY (id))")
	if perr != nil || cacheable(ddl) {
		t.Fatalf("DDL must not be cacheable (err=%v)", perr)
	}
	long, perr := syntax.Parse("SELECT 1 /*" + strings.Repeat(" ", MaxText) + "*/")
	if perr != nil || cacheable(long) {
		t.Fatalf("over-MaxText query must not be cacheable (err=%v)", perr)
	}
	tx := fakeBindSource{version: 1}
	if bindCatalog(tx, nil, sel).Reads != nil {
		t.Fatal("cacheable statement must bind with nil catalog Reads")
	}
	if bindCatalog(tx, nil, ddl).Reads == nil {
		t.Fatal("DDL must bind with transaction catalog Reads")
	}
}

func TestPlanEntryBytesCountsPrivilegesAndSysviews(t *testing.T) {
	base := planEntryBytes("SELECT 1", &Bound{})
	lp, err := authz.NewLinkPath(dberr.IdentOf(authz.RoleAdmin()))
	if err != nil {
		t.Fatal(err)
	}
	withPriv := planEntryBytes("SELECT 1", &Bound{
		Privileges: []authz.RequiredPrivilege{{
			Privilege: authz.PrivSelect,
			Target:    authz.InstanceTarget(),
			LinkPath:  opt.Some(lp),
		}},
	})
	if got := withPriv - base; got < 88+len(lp.String()) {
		t.Fatalf("privilege byte delta = %d, want >= %d", got, 88+len(lp.String()))
	}
	withSV := planEntryBytes("SELECT 1", &Bound{
		Sysviews: []bind.SysviewReq{{Category: authz.Category1A, Mode: catalog.ModeNoTenant}},
	})
	if got := withSV - base; got < 88 {
		t.Fatalf("sysview byte delta = %d, want >= %d", got, 88)
	}
	parsed, perr := syntax.Parse("SELECT 1 + 2 + 3 + 4 + 5")
	if perr != nil {
		t.Fatal(perr)
	}
	shape := syntax.StatementShapeOf(parsed)
	withShape := planEntryBytes("SELECT 1", &Bound{Shape: shape})
	if got := withShape - base; got != len(shape.Statement.String()) {
		t.Fatalf("shape byte delta = %d, want %d", got, len(shape.Statement.String()))
	}
	withRefs := planEntryBytes("SELECT 1", &Bound{
		CatalogRefs: []bind.CatalogRef{
			bind.NameCatalogRef(catalog.PublicID, "orders"),
			bind.DescriptorCatalogRef(42),
		},
		Watchability: bind.NotWatchable(7, dberr.Const("not watchable")),
	})
	wantDelta := 2*catalogRefBytes + len("orders") + len("not watchable")
	if got := withRefs - base; got != wantDelta {
		t.Fatalf("catalogRefs + watchability byte delta = %d, want %d", got, wantDelta)
	}
}

type staticCatalog struct {
	tbl *catalog.Table
	st  *catalog.Stream
	cn  *catalog.Consumer
}

func (c staticCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns != catalog.PublicID {
		return catalog.NameTarget{}, false, nil
	}
	switch name {
	case "t":
		return c.tbl.Object(), true, nil
	case "s":
		return c.st.Object(), true, nil
	case "c":
		return c.cn.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c staticCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	switch id {
	case c.tbl.ID:
		return c.tbl, true, nil
	case c.st.ID:
		return c.st, true, nil
	case c.cn.ID:
		return c.cn, true, nil
	}
	return nil, false, nil
}

type catBindSource struct {
	version logentry.LSN
	cat     catalog.Reader
}

func (f catBindSource) Get(catalog.ReadSource, []byte) ([]byte, bool, error) { return nil, false, nil }
func (f catBindSource) LookupRange(_, _ []byte, _ func(key, value []byte) error) error {
	return nil
}
func (f catBindSource) Catalog() catalog.Reader         { return f.cat }
func (f catBindSource) SnapshotCatalog() catalog.Reader { return f.cat }
func (f catBindSource) CatalogVersion() logentry.LSN    { return f.version }
func (f catBindSource) WroteCatalog() bool              { return false }
func (f catBindSource) Tenant() tenant.Key              { return tenant.Key{} }

func newCacheWatchCatalog(t *testing.T) staticCatalog {
	t.Helper()
	tbl := catalog.NewTable(7)
	if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("name", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	arr, err := types.ArrayOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("arr", arr); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	st := catalog.NewStream(8)
	if _, err := st.Schema.AddColumn("msg", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	cn := catalog.NewConsumer(st.ID, catalog.PublicName, "s")
	cn.ID = 9
	return staticCatalog{tbl: tbl, st: st, cn: cn}
}

func TestWarmQueryThenWatchPreservesWatchabilityAndCatalogRefs(t *testing.T) {
	cat := newCacheWatchCatalog(t)
	tx := catBindSource{version: 3, cat: cat}
	cache := &Cache{}
	req := bind.Request{Query: true, ReadOnly: true}
	wantRefs := []bind.CatalogRef{
		bind.NameCatalogRef(catalog.PublicID, "t"),
		bind.DescriptorCatalogRef(7),
	}

	cases := []struct {
		name      string
		sql       string
		watchable bool
		refs      []bind.CatalogRef
	}{
		{"valid select", "SELECT id FROM t ORDER BY id LIMIT 5", true, wantRefs},
		{"system view", "SELECT * FROM system.tables", false, nil},
		{"unsettled_events", "SELECT * FROM unsettled_events(c)", false, []bind.CatalogRef{
			bind.NameCatalogRef(catalog.PublicID, "c"),
			bind.DescriptorCatalogRef(8),
			bind.DescriptorCatalogRef(9),
		}},
		{"now", "SELECT NOW() FROM t", false, wantRefs},
		{"uuidv7", "SELECT uuidv7() FROM t", false, wantRefs},
		{"uuidv4", "SELECT uuidv4() FROM t", false, wantRefs},
		{"unordered limit", "SELECT id FROM t LIMIT 5", false, wantRefs},
		{"unordered array", "SELECT ARRAY(SELECT name FROM t) FROM t", false, wantRefs},
		{"two-item unnest pk only", "SELECT t.id, x FROM t, unnest(t.arr) AS x ORDER BY t.id LIMIT 5", false, wantRefs},
		{"optional pin", "SELECT name FROM t WHERE OPTIONAL (id = $p) LIMIT 5", false, wantRefs},
		{"switch bad branch", "SELECT id FROM t ORDER BY SWITCH $s WHEN 'a' THEN id WHEN 'b' THEN name END LIMIT 5", false, wantRefs},
		{"unused cte bad limit", "WITH c AS (SELECT name FROM t LIMIT 5) SELECT id FROM t", false, wantRefs},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parsed, perr := syntax.Parse(tc.sql)
			if perr != nil {
				t.Fatalf("parse %q: %v", tc.sql, perr)
			}
			missBefore, hitBefore := cache.misses.Load(), cache.hits.Load()
			warm, err := cache.LookupPlan(tx, parsed, req, nil)
			if err != nil {
				t.Fatalf("warm LookupPlan(%q): %v", tc.sql, err)
			}
			hit, err := cache.LookupPlan(tx, parsed, req, nil)
			if err != nil {
				t.Fatalf("hit LookupPlan(%q): %v", tc.sql, err)
			}
			if cache.misses.Load() != missBefore+1 || cache.hits.Load() != hitBefore+1 {
				t.Fatalf("cache counters did not show 1 miss + 1 hit")
			}
			if warm.Bound.Watchability.IsWatchable() != tc.watchable || hit.Bound.Watchability.IsWatchable() != tc.watchable {
				t.Fatalf("watchability mismatch: warm=%t hit=%t want=%t",
					warm.Bound.Watchability.IsWatchable(), hit.Bound.Watchability.IsWatchable(), tc.watchable)
			}
			if !slices.Equal(warm.Bound.CatalogRefs, tc.refs) || !slices.Equal(hit.Bound.CatalogRefs, tc.refs) {
				t.Fatalf("CatalogRefs mismatch: warm=%+v hit=%+v want=%+v",
					warm.Bound.CatalogRefs, hit.Bound.CatalogRefs, tc.refs)
			}
		})
	}
}

func TestShardEvictsByCatalogRefsAndWatchabilityBytes(t *testing.T) {
	var sh planShard
	longName := strings.Repeat("a", bytesBound/shards)
	e1 := planEntry{
		key:   cacheKey{sql: "SELECT 1"},
		bound: &Bound{CatalogRefs: []bind.CatalogRef{bind.NameCatalogRef(catalog.PublicID, longName)}},
	}
	e1.size = planEntryBytes(e1.key.sql, e1.bound)
	e2 := planEntry{
		key:   cacheKey{sql: "SELECT 2"},
		bound: &Bound{Watchability: bind.NotWatchable(0, dberr.Const("blocked"))},
	}
	e2.size = planEntryBytes(e2.key.sql, e2.bound)
	sh.put(e1, nil)
	sh.put(e2, nil)
	if len(sh.entries) != 1 || sh.bytes != e2.size {
		t.Fatalf("after adding e2 over byte bound: len=%d bytes=%d, want 1 and %d", len(sh.entries), sh.bytes, e2.size)
	}
	if _, ok := sh.entries[e1.key]; ok {
		t.Fatal("oversized CatalogRefs entry e1 was not evicted")
	}
}

func TestLookupPlanPopulatesBoundShapeOnAllPaths(t *testing.T) {
	c := &Cache{}
	tx := fakeBindSource{version: 1}

	// Cacheable hit/miss path.
	sel, perr := syntax.Parse("select 42")
	if perr != nil {
		t.Fatal(perr)
	}
	wantSel := syntax.StatementShapeOf(sel)
	cpSel, err := c.LookupPlan(tx, sel, bind.Request{}, nil)
	if err != nil || cpSel.Bound.Shape != wantSel {
		t.Fatalf("cacheable LookupPlan shape = (%+v, %v), want %+v", cpSel.Bound.Shape, err, wantSel)
	}

	// Bypass path (wroteCatalog).
	wroteTx := fakeBindSource{version: 1, wroteCatalog: true}
	cpWrote, err := c.LookupPlan(wroteTx, sel, bind.Request{}, nil)
	if err != nil || cpWrote.Cached || cpWrote.Bound.Shape != wantSel {
		t.Fatalf("bypass LookupPlan = (cached=%v, shape=%+v, err=%v), want (false, %+v, nil)", cpWrote.Cached, cpWrote.Bound.Shape, err, wantSel)
	}

	// Bind-error path still returns Bound.Shape.
	bad, perr := syntax.Parse("select 1 + 'x'")
	if perr != nil {
		t.Fatal(perr)
	}
	wantBad := syntax.StatementShapeOf(bad)
	cpBad, err := c.LookupPlan(tx, bad, bind.Request{}, nil)
	if err == nil || cpBad.Bound == nil || cpBad.Bound.Shape != wantBad {
		t.Fatalf("bind-error LookupPlan = (bound=%+v, err=%v), want error with shape %+v", cpBad.Bound, err, wantBad)
	}
}
