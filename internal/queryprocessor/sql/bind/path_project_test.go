package bind

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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

type stubPathQueries struct {
	rows  map[string]map[string][]types.Value
	calls int
}

func (q *stubPathQueries) Run(*Subquery, []types.Value, *Env, func([]types.Value, int) (bool, error)) error {
	return nil
}

func (q *stubPathQueries) Keep(*Subquery, func(func(int) error) (any, error)) (any, error) {
	return nil, nil
}

func (q *stubPathQueries) Follow(p *Path, key []types.Value, _ string) ([]types.Value, bool, error) {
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
	projNom := types.NominalOf(types.NominalTarget{ID: uint64(projIDType.ID), Schema: catalog.PublicName, Name: "project_id"}, types.Of(types.Int64))
	taskNom := types.NominalOf(types.NominalTarget{ID: uint64(taskIDType.ID), Schema: catalog.PublicName, Name: "task_id"}, types.Of(types.Int64))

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
	_, _ = milestones.AddLink("project", []catalog.ColumnID{mProj}, projects.ID, catalog.PublicName, "projects")

	// public.tasks (id task_id, project_id project_id, milestone_no Nullable(INT64), meta Nullable(Struct(city STRING, addr Struct(zip STRING, code INT64))), body STRING,
	//   PRIMARY KEY (id), LINK project (project_id) TO projects, LINK milestone (project_id, milestone_no) TO milestones)
	tasks := catalog.NewTable(12)
	tID, _ := tasks.AddColumn("id", taskNom)
	tProj, _ := tasks.AddColumn("project_id", projNom)
	tMsNo, _ := tasks.AddColumn("milestone_no", nullableInt)
	_, _ = tasks.AddColumn("meta", nullMetaSt)
	_, _ = tasks.AddColumn("body", types.Of(types.String))
	_ = tasks.SetPrimaryKey("_pkey", []catalog.ColumnID{tID})
	_, _ = tasks.AddLink("project", []catalog.ColumnID{tProj}, projects.ID, catalog.PublicName, "projects")
	_, _ = tasks.AddLink("milestone", []catalog.ColumnID{tProj, tMsNo}, milestones.ID, catalog.PublicName, "milestones")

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
	_, _ = sharedMid.AddLink("base", []catalog.ColumnID{smBase}, sharedBase.ID, catalog.PublicName, "shared_base")
	_, _ = sharedMid.AddLink("sec", []catalog.ColumnID{smSec}, nonShared.ID, catalog.PublicName, "non_shared")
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
	env := &Env{Queries: queries}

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
	//    short-circuits without reading target table (Array -> [], Map -> {}, scalar -> NULL).
	sel2 := bindSelect(t, cat, "SELECT t.milestone.title, t.milestone.tags, t.milestone.counts, t.milestone.(title AS lbl, project.(id, name)) FROM tasks AS t", Request{})
	if len(sel2.Paths) != 2 || sel2.Paths[0].Name != "t.milestone" || sel2.Paths[1].Name != "t.milestone.project" {
		t.Fatalf("deduplicated paths = %+v, want [t.milestone t.milestone.project]", sel2.Paths)
	}
	for i, wantNull := range []bool{true, false, false, true} {
		v, err := sel2.Items[i].Eval(partialNullRow, env)
		if err != nil {
			t.Fatalf("item %d eval error: %v", i, err)
		}
		if v.IsNull() != wantNull {
			t.Fatalf("item %d partial-NULL isNull=%v, want %v (val=%v)", i, v.IsNull(), wantNull, v)
		}
		if i == 1 && len(v.Elems()) != 0 {
			t.Fatalf("item 1 partial-NULL array len=%d, want 0", len(v.Elems()))
		}
		if i == 2 && v.Entries() != 0 {
			t.Fatalf("item 2 partial-NULL map len=%d, want 0", v.Entries())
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
	if _, err := selBig.Items[0].Eval(bigRow, &Env{}); reasonOf(err) != reasons.SizeLimitExceeded {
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
	tn, err := tenant.Parse("tenant-1", "test")
	if err != nil {
		t.Fatal(err)
	}
	_ = bindSelect(t, cat, "SELECT m.base.label FROM shared_mid AS m", Request{Tenant: tn, Query: true})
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
		if _, err := Bind(p, Catalog{Uses: cat, Reads: cat}, Request{Tenant: tn, Query: true}); reasonOf(err) != reasons.InvalidRequest {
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
