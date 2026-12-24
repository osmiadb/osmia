package bind

import (
	"fmt"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type linkTestCatalog struct {
	tables map[string]*catalog.Table
	types  map[string]*catalog.NominalType
	byID   map[catalog.ObjectID]catalog.Descriptor
}

func (c linkTestCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns == catalog.PublicID {
		if tbl, ok := c.tables[name]; ok {
			return catalog.NameTarget{Kind: catalog.KindTable, ID: tbl.ID}, true, nil
		}
		if nt, ok := c.types[name]; ok {
			return catalog.NameTarget{Kind: catalog.KindType, ID: nt.ID}, true, nil
		}
	}
	return catalog.NameTarget{}, false, nil
}

func (c linkTestCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.byID[id]
	return d, ok, nil
}

func TestCrossTenantLinkQuotedUppercaseAliasDoesNotPanic(t *testing.T) {
	orgType := &catalog.NominalType{ID: 200, Base: types.Of(types.String), IsTenant: true}
	orgNom := types.NominalOf(types.NominalTarget{ID: orgType.ID, Schema: catalog.PublicName, Name: "org", IsTenant: true}, types.Of(types.String))
	orgs := catalog.NewTable(20)
	oTenant, _ := orgs.AddColumn("tenant_id", orgNom)
	oID, _ := orgs.AddColumn("id", types.Of(types.Int64))
	_, _ = orgs.AddColumn("name", types.Of(types.String))
	orgs.TenantColumn, orgs.TenantType = oTenant, ids.TenantTypeID(orgType.ID)
	_ = orgs.SetPrimaryKey("_pkey", []catalog.ColumnID{oID})
	orders := catalog.NewTable(21)
	rTenant, _ := orders.AddColumn("tenant_id", orgNom)
	rID, _ := orders.AddColumn("id", types.Of(types.Int64))
	rOrg, _ := orders.AddColumn("org_id", types.Of(types.Int64))
	orders.TenantColumn, orders.TenantType = rTenant, ids.TenantTypeID(orgType.ID)
	_ = orders.SetPrimaryKey("_pkey", []catalog.ColumnID{rID})
	_, _ = orders.AddLink(catalog.Link{
		Name: "org", Columns: []catalog.ColumnID{rOrg}, TargetTable: orgs.ID, TargetSchema: catalog.PublicName, TargetName: "orgs",
	})
	cat := linkTestCatalog{
		tables: map[string]*catalog.Table{"orgs": orgs, "orders": orders},
		types:  map[string]*catalog.NominalType{"org": orgType},
		byID:   map[catalog.ObjectID]catalog.Descriptor{orgs.ID: orgs, orders.ID: orders, orgType.ID: orgType},
	}
	parsed, perr := syntax.Parse(`CROSS TENANT SELECT "MyOrders".org.name FROM orders AS "MyOrders"`)
	if perr != nil {
		t.Fatalf("parse: %v", perr)
	}
	bound, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Query: true, ReadOnly: true})
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	sel := bound.Statement.(*Select)
	q := &stubPathQueries{
		paths: sel.Paths,
		rows:  map[string]map[string][]types.Value{"orgs": {"10": {types.StringValue("acme"), types.Int64Value(10), types.StringValue("Acme")}}},
	}
	env := &Env{Work: unbounded{}, Queries: q}
	row := []types.Value{types.StringValue("acme"), types.Int64Value(1), types.Int64Value(10)}
	got, err := sel.Query.Items[0].Eval(row, env)
	if err != nil {
		t.Fatalf("eval: %v", err)
	}
	if got.AsString() != "Acme" {
		t.Fatalf("got %q, want %q", got.AsString(), "Acme")
	}
	badRow := []types.Value{types.StringValue("bad tenant"), types.Int64Value(1), types.Int64Value(10)}
	if _, err := sel.Query.Items[0].Eval(badRow, env); reasonOf(err) != reasons.InvalidValue || !strings.Contains(err.Error(), "MyOrders") {
		t.Fatalf("invalid tenant err = %v, want INVALID_VALUE mentioning MyOrders", err)
	}
}

type stubPathQueries struct {
	rows  map[string]map[string][]types.Value
	paths []*Path
	calls int
}

func (q *stubPathQueries) Run(SubqueryRef, []types.Value, *Env, func([]types.Value, int) (bool, error)) error {
	return nil
}

func (q *stubPathQueries) SubqueryCache() *SubqueryCache { return NewSubqueryCache(testStatement()) }

func (*stubPathQueries) SemiMode(SemiJoinID, *Env) (SemiMode, error) { return SemiUnchosen, nil }

func (*stubPathQueries) ProbeSemi(SemiJoinRef, []types.Value, []types.Value, *Env) (bool, error) {
	return false, nil
}

func (q *stubPathQueries) Follow(ref PathRef, key []types.Value, _ string) ([]types.Value, bool, error) {
	p := q.paths[ref.Index]
	q.calls++
	byKey := q.rows[p.Target.Object]
	if byKey == nil {
		return nil, false, nil
	}
	var b strings.Builder
	for i, v := range key {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%v", v.AsInt64())
	}
	row, ok := byKey[b.String()]
	return row, ok, nil
}

func newLinkTestCatalog(t *testing.T) linkTestCatalog {
	t.Helper()

	projIDType := &catalog.NominalType{ID: 100, Base: types.Of(types.Int64)}
	taskIDType := &catalog.NominalType{ID: 101, Base: types.Of(types.Int64)}
	projNom := types.NominalOf(types.NominalTarget{ID: projIDType.ID, Schema: catalog.PublicName, Name: "project_id"}, types.Of(types.Int64))
	taskNom := types.NominalOf(types.NominalTarget{ID: taskIDType.ID, Schema: catalog.PublicName, Name: "task_id"}, types.Of(types.Int64))

	nullableInt, _ := types.NullableOf(types.Of(types.Int64))
	strArr, _ := types.ArrayOf(types.Of(types.String))
	strMap, _ := types.MapOf(types.Of(types.String), types.Of(types.Int64))
	innerSt, _ := types.StructOf([]types.Field{{Name: "zip", Type: types.Of(types.String)}, {Name: "code", Type: types.Of(types.Int64)}})
	metaSt, _ := types.StructOf([]types.Field{{Name: "city", Type: types.Of(types.String)}, {Name: "addr", Type: innerSt}})
	nullMetaSt, _ := types.NullableOf(metaSt)

	// Build a depth-16 Struct type (valid) to test MaxDepth=16 vs 17 on .(...).
	deepTyp := types.Of(types.Int64)
	for range types.MaxDepth {
		var err error
		deepTyp, err = types.StructOf([]types.Field{{Name: "a", Type: deepTyp}})
		if err != nil {
			t.Fatal(err)
		}
	}

	// public.projects (id project_id, name STRING, tags Array(STRING), counts Map(STRING, INT64), deep Struct(...depth 16...), PRIMARY KEY (id))
	projects := catalog.NewTable(10)
	pID, _ := projects.AddColumn("id", projNom)
	_, _ = projects.AddColumn("name", types.Of(types.String))
	_, _ = projects.AddColumn("tags", strArr)
	_, _ = projects.AddColumn("counts", strMap)
	_, _ = projects.AddColumn("deep", deepTyp)
	_ = projects.SetPrimaryKey("_pkey", []catalog.ColumnID{pID})

	// public.milestones (project_id project_id, milestone_no INT64, title STRING, tags Array(STRING), counts Map(STRING, INT64), PRIMARY KEY (project_id, milestone_no), LINK project (project_id) TO projects)
	milestones := catalog.NewTable(11)
	mProj, _ := milestones.AddColumn("project_id", projNom)
	mNo, _ := milestones.AddColumn("milestone_no", types.Of(types.Int64))
	_, _ = milestones.AddColumn("title", types.Of(types.String))
	_, _ = milestones.AddColumn("tags", strArr)
	_, _ = milestones.AddColumn("counts", strMap)
	_ = milestones.SetPrimaryKey("_pkey", []catalog.ColumnID{mProj, mNo})
	_, _ = milestones.AddLink(catalog.Link{Name: "project", Columns: []catalog.ColumnID{mProj}, TargetTable: projects.ID, TargetSchema: catalog.PublicName, TargetName: "projects", Enforced: true})

	// public.tasks (id task_id, project_id project_id, milestone_no Nullable(INT64), meta Nullable(Struct(city STRING, addr Struct(zip STRING, code INT64))), body STRING,
	//   PRIMARY KEY (id), LINK project (project_id) TO projects, LINK milestone (project_id, milestone_no) TO milestones)
	tasks := catalog.NewTable(12)
	tID, _ := tasks.AddColumn("id", taskNom)
	tProj, _ := tasks.AddColumn("project_id", projNom)
	tMsNo, _ := tasks.AddColumn("milestone_no", nullableInt)
	_, _ = tasks.AddColumn("meta", nullMetaSt)
	_, _ = tasks.AddColumn("body", types.Of(types.String))
	_ = tasks.SetPrimaryKey("_pkey", []catalog.ColumnID{tID})
	_, _ = tasks.AddLink(catalog.Link{Name: "project", Columns: []catalog.ColumnID{tProj}, TargetTable: projects.ID, TargetSchema: catalog.PublicName, TargetName: "projects", Enforced: true})
	_, _ = tasks.AddLink(catalog.Link{Name: "milestone", Columns: []catalog.ColumnID{tProj, tMsNo}, TargetTable: milestones.ID, TargetSchema: catalog.PublicName, TargetName: "milestones", Enforced: true})

	// Shared and non-shared tables for SHARED link traversal access tests.
	sharedBase := catalog.NewTable(13)
	sbID, _ := sharedBase.AddColumn("id", types.Of(types.Int64))
	_, _ = sharedBase.AddColumn("label", types.Of(types.String))
	_ = sharedBase.SetPrimaryKey("_pkey", []catalog.ColumnID{sbID})
	sharedBase.Shared = true

	nonShared := catalog.NewTable(14)
	nsID, _ := nonShared.AddColumn("id", types.Of(types.Int64))
	_, _ = nonShared.AddColumn("secret", types.Of(types.String))
	_ = nonShared.SetPrimaryKey("_pkey", []catalog.ColumnID{nsID})

	sharedMid := catalog.NewTable(15)
	smID, _ := sharedMid.AddColumn("id", types.Of(types.Int64))
	smBase, _ := sharedMid.AddColumn("base_id", types.Of(types.Int64))
	smSec, _ := sharedMid.AddColumn("sec_id", types.Of(types.Int64))
	_ = sharedMid.SetPrimaryKey("_pkey", []catalog.ColumnID{smID})
	_, _ = sharedMid.AddLink(catalog.Link{Name: "base", Columns: []catalog.ColumnID{smBase}, TargetTable: sharedBase.ID, TargetSchema: catalog.PublicName, TargetName: "shared_base", Enforced: true})
	_, _ = sharedMid.AddLink(catalog.Link{Name: "sec", Columns: []catalog.ColumnID{smSec}, TargetTable: nonShared.ID, TargetSchema: catalog.PublicName, TargetName: "non_shared", Enforced: true})
	sharedMid.Shared = true

	cat := linkTestCatalog{
		tables: map[string]*catalog.Table{
			"projects":    projects,
			"milestones":  milestones,
			"tasks":       tasks,
			"shared_base": sharedBase,
			"non_shared":  nonShared,
			"shared_mid":  sharedMid,
		},
		types: map[string]*catalog.NominalType{
			"project_id": projIDType,
			"task_id":    taskIDType,
		},
		byID: map[catalog.ObjectID]catalog.Descriptor{
			projIDType.ID: projIDType,
			taskIDType.ID: taskIDType,
			projects.ID:   projects,
			milestones.ID: milestones,
			tasks.ID:      tasks,
			sharedBase.ID: sharedBase,
			nonShared.ID:  nonShared,
			sharedMid.ID:  sharedMid,
		},
	}
	return cat
}

func bindSelect(t *testing.T, cat linkTestCatalog, sql string, req Request) *Select {
	t.Helper()
	p, serr := syntax.Parse(sql)
	if serr != nil {
		t.Fatalf("parse %q: %v", sql, serr)
	}
	b, err := Bind(p, Catalog{Uses: cat, Reads: cat}, req)
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	sel, ok := b.Statement.(*Select)
	if !ok {
		t.Fatalf("bind %q = %T, want *Select", sql, b.Statement)
	}
	return sel
}

func TestCompositeLinkPKShortcutPartialNullAndProjections(t *testing.T) {
	cat := newLinkTestCatalog(t)
	pMap, err := types.MapValue([]types.Value{types.StringValue("a")}, []types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	mMap, err := types.MapValue([]types.Value{types.StringValue("k")}, []types.Value{types.Int64Value(7)})
	if err != nil {
		t.Fatal(err)
	}
	queries := &stubPathQueries{
		rows: map[string]map[string][]types.Value{
			"projects": {
				"10": {types.Int64Value(10), types.StringValue("Alpha"), types.ArrayValue([]types.Value{types.StringValue("p1")}), pMap},
			},
			"milestones": {
				"10,1": {types.Int64Value(10), types.Int64Value(1), types.StringValue("M1"), types.ArrayValue([]types.Value{types.StringValue("m1")}), mMap},
			},
		},
	}
	env := &Env{Work: unbounded{}, Queries: queries}

	// 1. Target PK shortcut on composite Nullable LINK:
	//    - Emits NO Path (no target table read).
	//    - Records UsedLink for concurrent DROP LINK conflicts.
	//    - When milestone_no is NULL (partial-NULL composite LINK), t.milestone.project_id
	//      and t.milestone.(project_id, milestone_no) both short-circuit to NULL.
	sel := bindSelect(t, cat, "SELECT t.milestone.project_id, t.milestone.(project_id, milestone_no) FROM tasks AS t", Request{})
	if len(sel.Paths) != 0 {
		t.Fatalf("PK-only paths = %d, want 0", len(sel.Paths))
	}
	if len(sel.Links) != 1 || sel.Links[0].LinkName != "milestone" {
		t.Fatalf("UsedLinks = %+v, want [milestone]", sel.Links)
	}
	if got := []string{sel.Columns[0].Name, sel.Columns[1].Name}; got[0] != "project_id" || got[1] != "milestone" {
		t.Fatalf("default column names = %v, want [project_id milestone]", got)
	}
	if !sel.Columns[0].Type.Nullable() || !sel.Columns[1].Type.Nullable() {
		t.Fatalf("nullable composite link PK outputs = (%s, %s), want both Nullable", sel.Columns[0].Type, sel.Columns[1].Type)
	}

	partialNullRow := []types.Value{types.Int64Value(1), types.Int64Value(10), types.Null(), types.Null(), types.StringValue("b")}
	v0, err := sel.Items[0].Eval(partialNullRow, env)
	if err != nil || !v0.IsNull() {
		t.Fatalf("partial-NULL t.milestone.project_id = %v, %v; want NULL", v0, err)
	}
	v1, err := sel.Items[1].Eval(partialNullRow, env)
	if err != nil || !v1.IsNull() {
		t.Fatalf("partial-NULL t.milestone.(project_id, milestone_no) = %v, %v; want NULL", v1, err)
	}
	if queries.calls != 0 {
		t.Fatalf("PK shortcut called Follow %d times, want 0", queries.calls)
	}

	fullRow := []types.Value{types.Int64Value(2), types.Int64Value(10), types.Int64Value(1), types.Null(), types.StringValue("b")}
	v0, err = sel.Items[0].Eval(fullRow, env)
	if err != nil || v0.AsInt64() != 10 {
		t.Fatalf("non-NULL t.milestone.project_id = %v, %v; want 10", v0, err)
	}
	v1, err = sel.Items[1].Eval(fullRow, env)
	if err != nil || v1.IsNull() || v1.Fields()[0].AsInt64() != 10 || v1.Fields()[1].AsInt64() != 1 {
		t.Fatalf("non-NULL t.milestone.(project_id, milestone_no) = %v, %v; want {10, 1}", v1, err)
	}
	if queries.calls != 0 {
		t.Fatalf("PK shortcut called Follow %d times, want 0", queries.calls)
	}

	// 2. Partial-NULL composite LINK reading non-PK Array/Map/scalar columns:
	//    short-circuits to NULL without reading the target table, also for Array and Map.
	sel2 := bindSelect(t, cat, "SELECT t.milestone.title, t.milestone.tags, t.milestone.counts, t.milestone.(title AS lbl, project.(id, name)) FROM tasks AS t", Request{})
	queries.paths = sel2.Paths
	if len(sel2.Paths) != 2 || sel2.Paths[0].Name != "t.milestone" || sel2.Paths[1].Name != "t.milestone.project" {
		t.Fatalf("deduplicated paths = %+v, want [t.milestone t.milestone.project]", sel2.Paths)
	}
	for i := range 4 {
		v, err := sel2.Items[i].Eval(partialNullRow, env)
		if err != nil {
			t.Fatalf("item %d eval error: %v", i, err)
		}
		if !v.IsNull() {
			t.Fatalf("item %d partial-NULL is not NULL, want NULL", i)
		}
		if !sel2.Columns[i].Type.Nullable() {
			t.Fatalf("item %d has the type %s, want a Nullable type", i, sel2.Columns[i].Type)
		}
	}
	if queries.calls != 0 {
		t.Fatalf("partial-NULL composite link called Follow %d times, want 0", queries.calls)
	}

	// Non-NULL row reads target and populates nested projection.
	projVal, err := sel2.Items[3].Eval(fullRow, env)
	if err != nil || projVal.IsNull() {
		t.Fatalf("full row nested projection = %v, %v; want non-NULL Struct", projVal, err)
	}
	if projVal.Fields()[0].AsString() != "M1" || projVal.Fields()[1].Fields()[0].AsInt64() != 10 || projVal.Fields()[1].Fields()[1].AsString() != "Alpha" {
		t.Fatalf("full row nested projection = %v, want {M1, {10, Alpha}}", projVal)
	}
}

func TestMultiFieldProjectionLimitsAndValidation(t *testing.T) {
	cat := newLinkTestCatalog(t)

	// Bare FROM table/alias and bare LINK rejections, plus duplicate field names.
	for _, sql := range []string{
		"SELECT t.(id, body) FROM tasks AS t",
		"SELECT tasks.(id, body) FROM tasks",
		"SELECT public.tasks.(id, body) FROM tasks",
		"SELECT t.project FROM tasks AS t",
		"SELECT t.milestone.project FROM tasks AS t",
		"SELECT t.project.(id, name AS id) FROM tasks AS t",
		"SELECT t.meta.(city, addr.zip AS city) FROM tasks AS t",
	} {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		if _, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{}); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("bind %q = %v, want INVALID_REQUEST", sql, err)
		}
	}

	// MaxFields limit: 256 passes, 257 fails with INVALID_VALUE (both LINK and Struct).
	makeFields := func(n int, base string) string {
		parts := make([]string, n)
		for i := range n {
			parts[i] = fmt.Sprintf("%s AS f%d", base, i)
		}
		return strings.Join(parts, ", ")
	}
	_ = bindSelect(t, cat, fmt.Sprintf("SELECT t.project.(%s) FROM tasks AS t", makeFields(types.MaxFields, "id")), Request{})
	pOver, err := syntax.Parse(fmt.Sprintf("SELECT t.project.(%s) FROM tasks AS t", makeFields(types.MaxFields+1, "id")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Bind(pOver, Catalog{Uses: cat, Reads: cat}, Request{}); reasonOf(err) != reasons.InvalidValue {
		t.Fatalf("LINK .(...) with %d fields = %v, want INVALID_VALUE", types.MaxFields+1, err)
	}
	_ = bindSelect(t, cat, fmt.Sprintf("SELECT t.meta.(%s) FROM tasks AS t", makeFields(types.MaxFields, "city")), Request{})
	pOverSt, err := syntax.Parse(fmt.Sprintf("SELECT t.meta.(%s) FROM tasks AS t", makeFields(types.MaxFields+1, "city")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Bind(pOverSt, Catalog{Uses: cat, Reads: cat}, Request{}); reasonOf(err) != reasons.InvalidValue {
		t.Fatalf("Struct .(...) with %d fields = %v, want INVALID_VALUE", types.MaxFields+1, err)
	}

	// MaxDepth limit (16): depth 16 passes (t.project.(deep.a) has depth 16),
	// depth 17 fails with INVALID_VALUE (t.project.(deep) wraps a depth-16 field -> depth 17).
	_ = bindSelect(t, cat, "SELECT t.project.(deep.a) FROM tasks AS t", Request{})
	p17, serr := syntax.Parse("SELECT t.project.(deep) FROM tasks AS t")
	if serr != nil {
		t.Fatal(serr)
	}
	if _, err := Bind(p17, Catalog{Uses: cat, Reads: cat}, Request{}); reasonOf(err) != reasons.InvalidValue {
		t.Fatalf("LINK projection exceeding MaxDepth = %v, want INVALID_VALUE", err)
	}
	// Struct .(...) depth 16 passes: (t.project.deep).(a) strips outer Struct and re-wraps depth-15 field -> depth 16.
	_ = bindSelect(t, cat, "SELECT (t.project.deep).(a) AS x FROM tasks AS t", Request{})

	// 32 MiB computed_value limit on Struct .(...) projection.
	selBig := bindSelect(t, cat, "SELECT (STRUCT(t.body AS a, t.body AS b)).(a, b) AS x FROM tasks AS t", Request{})
	bigStr := strings.Repeat("x", 17<<20)
	bigRow := []types.Value{types.Int64Value(1), types.Int64Value(10), types.Null(), types.Null(), types.StringValue(bigStr)}
	if _, err := selBig.Items[0].Eval(bigRow, &Env{Work: unbounded{}}); reasonOf(err) != reasons.SizeLimitExceeded {
		t.Fatalf("34 MiB Struct .(...) eval = %v, want SIZE_LIMIT_EXCEEDED", err)
	}
}

func TestGroupByCompositeLinkAndSharedLinkAccess(t *testing.T) {
	cat := newLinkTestCatalog(t)

	// GROUP BY all constituent columns of composite LINK allows paths and .(...) in SELECT, HAVING, ORDER BY.
	_ = bindSelect(t, cat, "SELECT t.milestone.title, t.milestone.(title AS lbl), count(*) AS n FROM tasks AS t GROUP BY t.project_id, t.milestone_no HAVING t.milestone.title <> '' ORDER BY t.milestone.title", Request{})

	// Missing any constituent column of composite LINK fails with INVALID_REQUEST.
	for _, sql := range []string{
		"SELECT t.milestone.title FROM tasks AS t GROUP BY t.project_id",
		"SELECT t.milestone.(title) FROM tasks AS t GROUP BY t.project_id",
		"SELECT t.project_id FROM tasks AS t GROUP BY t.project_id HAVING t.milestone.title <> ''",
		"SELECT t.project_id FROM tasks AS t GROUP BY t.project_id ORDER BY t.milestone.title",
	} {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		if _, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{}); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("bind %q = %v, want INVALID_REQUEST", sql, err)
		}
	}

	// SHARED -> SHARED allowed in tenanted Query; SHARED -> non-SHARED rejected in tenanted Query and allowed without tenant.
	tn, err := tenant.Parse(typestest.TenantTypeID, "tenant-1", "the tenant ID")
	if err != nil {
		t.Fatal(err)
	}
	_ = bindSelect(t, cat, "SELECT m.base.label FROM shared_mid AS m", Request{Scope: ScopeOf(tn), Query: true})
	_ = bindSelect(t, cat, "SELECT m.sec.secret FROM shared_mid AS m", Request{Query: true})
	for _, sql := range []string{
		"SELECT m.sec.secret FROM shared_mid AS m",
		"SELECT m.sec.id FROM shared_mid AS m",
		"SELECT m.sec.(id, secret) FROM shared_mid AS m",
	} {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		if _, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{Scope: ScopeOf(tn), Query: true}); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("tenanted %q = %v, want INVALID_REQUEST", sql, err)
		}
	}
}

func TestNominalCastUnnestAndDefaultColumnNames(t *testing.T) {
	cat := newLinkTestCatalog(t)

	// CAST(x AS nominal_type), CAST(? AS nominal_type), and FROM unnest(?) AS u(id task_id, ...)
	// all resolve nominal types and record UsedType.
	selCast := bindSelect(t, cat, "SELECT CAST($p1 AS task_id) AS tid, CAST(1 AS project_id) AS pid", Request{})
	if len(selCast.Types) != 2 {
		t.Fatalf("CAST UsedTypes = %+v, want 2 nominal types", selCast.Types)
	}
	if selCast.Columns[0].Type.String() != "public.task_id" || selCast.Columns[1].Type.String() != "public.project_id" {
		t.Fatalf("CAST column types = (%s, %s), want (public.task_id, public.project_id)", selCast.Columns[0].Type, selCast.Columns[1].Type)
	}

	selUnnest := bindSelect(t, cat, "SELECT u.tid, u.pid FROM unnest($p1) AS u(tid task_id, pid project_id)", Request{})
	if len(selUnnest.Types) != 2 {
		t.Fatalf("unnest UsedTypes = %+v, want 2 nominal types", selUnnest.Types)
	}

	// Default output column names for simple '.' chains and .(...) in SELECT,
	// 2+-column scalar subqueries, and ARRAY(<query>).
	selNames := bindSelect(t, cat,
		"SELECT t.project.name, t.milestone.(title), t.meta.addr.zip, "+
			"(SELECT t2.project.name, t2.milestone.(title) FROM tasks AS t2 WHERE t2.id = t.id) AS sub, "+
			"ARRAY(SELECT t2.project.name, t2.milestone.(title) FROM tasks AS t2 WHERE t2.id = t.id) AS arr "+
			"FROM tasks AS t", Request{})
	wantCols := []string{"name", "milestone", "zip", "sub", "arr"}
	for i, want := range wantCols {
		if selNames.Columns[i].Name != want {
			t.Errorf("column %d name = %q, want %q", i, selNames.Columns[i].Name, want)
		}
	}
	if got := selNames.Columns[3].Type.String(); !strings.Contains(got, "name STRING, milestone Nullable(Struct(title STRING))") {
		t.Errorf("scalar subquery type = %s, want fields name and milestone", got)
	}
	if got := selNames.Columns[4].Type.String(); !strings.Contains(got, "name STRING, milestone Nullable(Struct(title STRING))") {
		t.Errorf("ARRAY subquery type = %s, want fields name and milestone", got)
	}

	// REF(...) fails at parse time (reported as SQL_SYNTAX).
	if _, serr := syntax.Parse("CREATE TABLE bad (id INT64, p REF(projects), PRIMARY KEY (id))"); serr == nil {
		t.Fatalf("parse REF(...) succeeded, want syntax error")
	}
}

// keyRunHops is the number of steps of the runs of key steps of
// TestARunOfKeyStepsBindsAndRunsInABoundedStack, more than twice the limit
// of nesting.
const keyRunHops = 2001

// The stacks that a goroutine of
// TestARunOfKeyStepsBindsAndRunsInABoundedStack can use: keyRunStack for a
// run of key steps, and rowStepsStack for a bind that fails at the limit of
// nesting, which recurses for each row-reading step up to the limit. A bind
// or an evaluation that nests for each step of a run of keyRunHops steps, or
// for each of the 20,000 row-reading steps of the long item, needs more.
const (
	keyRunStack   = 256 << 10
	rowStepsStack = 8 << 20
)

// withStack runs fn with the stack of each goroutine limited to size. A
// goroutine that needs more stops the test binary.
func withStack(size int, fn func()) {
	prev := debug.SetMaxStack(size)
	defer debug.SetMaxStack(prev)
	fn()
}

// A step through an ENFORCED link to the primary key of its target reads no
// row, and does not count toward the limit of nesting. A run of steps that
// each take their keys from the primary key of the target before binds,
// and its bind and its evaluation use a bounded stack, in a path and in a
// projection, with and without a Nullable constituent column. Row-reading
// steps over the limit fail with INVALID_VALUE before the bind of a
// projection recurses past the limit.
func TestARunOfKeyStepsBindsAndRunsInABoundedStack(t *testing.T) {
	ddl := []string{fmt.Sprintf("CREATE TABLE c%d (a INT64, b INT64, PRIMARY KEY (a, b))", keyRunHops)}
	for i := keyRunHops - 1; i >= 1; i-- {
		ddl = append(ddl, fmt.Sprintf("CREATE TABLE c%d (a INT64, b INT64, PRIMARY KEY (a, b), LINK l (a, b) TO c%d ENFORCED)", i, i+1))
	}
	ddl = append(ddl, "CREATE TABLE c0 (id INT64, a Nullable(INT64), b Nullable(INT64), ma INT64, mb INT64, r Nullable(INT64), PRIMARY KEY (id), "+
		"INDEX (a), INDEX (b), INDEX (ma), INDEX (mb), LINK l (a, b) TO c1 ENFORCED, LINK m (ma, mb) TO c1 ENFORCED, LINK p (r) TO c0)")
	c := newDDL(t, ddl...)
	run := strings.Repeat(".l", keyRunHops-1)
	full := []types.Value{types.Int64Value(1), types.Int64Value(2), types.Int64Value(3), types.Int64Value(4), types.Int64Value(5), types.Null()}
	partial := []types.Value{types.Int64Value(1), types.Null(), types.Int64Value(3), types.Int64Value(4), types.Int64Value(5), types.Null()}
	i64, st := types.Int64Value, types.StructValue
	for _, tc := range []struct {
		sql           string
		full, partial types.Value
	}{
		{"SELECT x.m" + run + ".a FROM c0 AS x", i64(4), i64(4)},
		{"SELECT x.l" + run + ".b FROM c0 AS x", i64(3), types.Null()},
		{"SELECT x.l" + run + ".(a, b) FROM c0 AS x", st([]types.Value{i64(2), i64(3)}), types.Null()},
		{"SELECT x.l.(a, l" + strings.Repeat(".l", keyRunHops-2) + ".(b) AS deep) FROM c0 AS x", st([]types.Value{i64(2), st([]types.Value{i64(3)})}), types.Null()},
		{"SELECT x.m.(a, l" + strings.Repeat(".l", keyRunHops-2) + ".b AS deep) FROM c0 AS x", st([]types.Value{i64(4), i64(5)}), st([]types.Value{i64(4), i64(5)})},
	} {
		queries := &stubPathQueries{}
		withStack(keyRunStack, func() {
			st, err := c.bind(t, tc.sql)
			if err != nil {
				t.Errorf("%.60s...: %v", tc.sql, err)
				return
			}
			sel := st.(*Select)
			if len(sel.Paths) != 0 {
				t.Errorf("%.60s...: %d paths, want none", tc.sql, len(sel.Paths))
			}
			for _, x := range []struct {
				row  []types.Value
				want types.Value
			}{{full, tc.full}, {partial, tc.partial}} {
				v, err := sel.Items[0].Eval(x.row, &Env{Work: unbounded{}, Queries: queries})
				if err != nil || !types.Identical(v, x.want) {
					t.Errorf("%.60s... on %v = %v, %v, want %v", tc.sql, x.row, v, err, x.want)
				}
			}
		})
		if queries.calls != 0 {
			t.Errorf("%.60s...: %d reads of a row, want none", tc.sql, queries.calls)
		}
	}
	for _, sql := range []string{
		"SELECT x" + strings.Repeat(".p", syntax.MaxDepth+1) + ".id FROM c0 AS x",
		"SELECT x.p.(id, p" + strings.Repeat(".p", syntax.MaxDepth+1) + ".id AS deep) FROM c0 AS x",
		"SELECT x.p.(id, p" + strings.Repeat(".p", 20000) + ".id AS deep) FROM c0 AS x",
	} {
		withStack(rowStepsStack, func() {
			_, err := c.bind(t, sql)
			failsWith(t, fmt.Sprintf("%.60s...", sql), err, reasons.InvalidValue, nil)
		})
	}
}
