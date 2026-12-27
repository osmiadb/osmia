package bind

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func newInsertSelectJobCatalog(t *testing.T) (*privCatalog, tenant.Key) {
	t.Helper()
	pc, tn := newPrivCatalog(t)
	arrStr, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	tkType := types.NominalOf(types.NominalTarget{ID: catalog.ObjectID(typestest.TenantTypeID), Schema: catalog.PublicName, Name: "tk_string", IsTenant: true}, types.Of(types.String))
	tt2 := &catalog.NominalType{ID: catalog.ObjectID(typestest.TenantTypeID + 1), Base: types.Of(types.String), IsTenant: true}
	pc.add(catalog.PublicID, "tk_other", tt2)
	tk2Type := types.NominalOf(types.NominalTarget{ID: tt2.ID, Schema: catalog.PublicName, Name: "tk_other", IsTenant: true}, types.Of(types.String))

	// Global destination & source.
	gDst := catalog.NewTable(60)
	gdID, _ := gDst.AddColumn("id", types.Of(types.Int64))
	_, _ = gDst.AddColumn("val", types.Of(types.String))
	_ = gDst.SetPrimaryKey("_pkey", []catalog.ColumnID{gdID})
	pc.add(catalog.PublicID, "g_dst", gDst)

	gSrc := catalog.NewTable(61)
	gsID, _ := gSrc.AddColumn("id", types.Of(types.Int64))
	_, _ = gSrc.AddColumn("val", types.Of(types.String))
	_, _ = gSrc.AddColumn("tags", arrStr)
	_ = gSrc.SetPrimaryKey("_pkey", []catalog.ColumnID{gsID})
	pc.add(catalog.PublicID, "g_src", gSrc)

	// Shared destination & source.
	shDst := catalog.NewTable(62)
	sdID, _ := shDst.AddColumn("id", types.Of(types.Int64))
	_, _ = shDst.AddColumn("val", types.Of(types.String))
	_ = shDst.SetPrimaryKey("_pkey", []catalog.ColumnID{sdID})
	shDst.Shared = true
	pc.add(catalog.PublicID, "sh_dst", shDst)

	shSrc := catalog.NewTable(63)
	ssID, _ := shSrc.AddColumn("id", types.Of(types.Int64))
	_, _ = shSrc.AddColumn("val", types.Of(types.String))
	_ = shSrc.SetPrimaryKey("_pkey", []catalog.ColumnID{ssID})
	shSrc.Shared = true
	pc.add(catalog.PublicID, "sh_src", shSrc)

	// Tenant type 1 destination & source.
	tkDst := catalog.NewTable(64)
	tdTn, _ := tkDst.AddColumn("tn", tkType)
	tdID, _ := tkDst.AddColumn("id", types.Of(types.Int64))
	_, _ = tkDst.AddColumn("val", types.Of(types.String))
	_ = tkDst.SetPrimaryKey("_pkey", []catalog.ColumnID{tdID})
	tkDst.TenantColumn = tdTn
	tkDst.TenantType = typestest.TenantTypeID
	pc.add(catalog.PublicID, "tk_dst", tkDst)

	tkSrc := catalog.NewTable(65)
	tsTn, _ := tkSrc.AddColumn("tn", tkType)
	_, _ = tkSrc.AddColumn("tn2", tkType)
	tsID, _ := tkSrc.AddColumn("id", types.Of(types.Int64))
	_, _ = tkSrc.AddColumn("val", types.Of(types.String))
	_, _ = tkSrc.AddColumn("tags", arrStr)
	_ = tkSrc.SetPrimaryKey("_pkey", []catalog.ColumnID{tsID})
	tkSrc.TenantColumn = tsTn
	tkSrc.TenantType = typestest.TenantTypeID
	pc.add(catalog.PublicID, "tk_src", tkSrc)

	// Tenant type 2 source.
	tk2Src := catalog.NewTable(66)
	t2Tn, _ := tk2Src.AddColumn("tn", tk2Type)
	t2ID, _ := tk2Src.AddColumn("id", types.Of(types.Int64))
	_, _ = tk2Src.AddColumn("val", types.Of(types.String))
	_ = tk2Src.SetPrimaryKey("_pkey", []catalog.ColumnID{t2ID})
	tk2Src.TenantColumn = t2Tn
	tk2Src.TenantType = typestest.TenantTypeID + 1
	pc.add(catalog.PublicID, "tk2_src", tk2Src)

	// Stream source (invalid as FROM[0]).
	st := catalog.NewStream(67)
	_, _ = st.Schema.AddColumn("id", types.Of(types.Int64))
	pc.add(catalog.PublicID, "ev_src", st)

	// Hooked destination & source.
	q := &catalog.Queue{ID: 68}
	_, _ = q.Schema.AddColumn("id", types.Of(types.Int64))
	pc.add(catalog.PublicID, "hook_q", q)

	gHook := catalog.NewTable(69)
	ghID, _ := gHook.AddColumn("id", types.Of(types.Int64))
	_, _ = gHook.AddColumn("val", types.Of(types.String))
	_ = gHook.SetPrimaryKey("_pkey", []catalog.ColumnID{ghID})
	if _, err := catalog.AddOnDeleteEmit(gHook, catalog.OnDeleteEmit{
		Name:            "h",
		Target:          catalog.QueueTarget{ID: q.ID},
		TargetColumnIDs: []catalog.ColumnID{q.Schema.Columns[0].ID},
		Values:          []catalog.Expression{{SQL: "id"}},
		Stage:           catalog.StagePublic,
	}); err != nil {
		t.Fatal(err)
	}
	pc.add(catalog.PublicID, "g_hook", gHook)

	// Stream sources (invalid in subqueries/WITH of TENANT KEY DML jobs).
	tk1Stream := catalog.NewStream(70)
	s1Tn, _ := tk1Stream.Schema.AddColumn("tn", tkType)
	_, _ = tk1Stream.Schema.AddColumn("id", types.Of(types.Int64))
	tk1Stream.Schema.TenantColumn = s1Tn
	tk1Stream.Schema.TenantType = typestest.TenantTypeID
	pc.add(catalog.PublicID, "tk1_stream", tk1Stream)

	tk2Stream := catalog.NewStream(71)
	s2Tn, _ := tk2Stream.Schema.AddColumn("tn", tk2Type)
	_, _ = tk2Stream.Schema.AddColumn("id", types.Of(types.Int64))
	tk2Stream.Schema.TenantColumn = s2Tn
	tk2Stream.Schema.TenantType = typestest.TenantTypeID + 1
	pc.add(catalog.PublicID, "tk2_stream", tk2Stream)

	// Consumer of tk1_stream, the source of dead_letters().
	tk1Stream.Consumers = []catalog.AttachedConsumer{{ID: 73, Namespace: catalog.PublicID, Schema: "public", Name: "c1"}}
	c1 := catalog.NewConsumer(tk1Stream.ID, catalog.PublicName, "tk1_stream")
	c1.ID = 73
	pc.add(catalog.PublicID, "c1", c1)

	// LINK from tk_src to g_src (invalid for single-tenant INSERT ... SELECT).
	tkLinkSrc := catalog.NewTable(72)
	tlTn, _ := tkLinkSrc.AddColumn("tn", tkType)
	tlID, _ := tkLinkSrc.AddColumn("id", types.Of(types.Int64))
	tlGID, _ := tkLinkSrc.AddColumn("gid", types.Of(types.Int64))
	_ = tkLinkSrc.SetPrimaryKey("_pkey", []catalog.ColumnID{tlID})
	_, _ = tkLinkSrc.AddLink(catalog.Link{
		Name:         "g",
		Columns:      []catalog.ColumnID{tlGID},
		TargetTable:  gSrc.ID,
		TargetSchema: "public",
		TargetName:   "g_src",
		Stage:        catalog.StagePublic,
	})
	tkLinkSrc.TenantColumn = tlTn
	tkLinkSrc.TenantType = typestest.TenantTypeID
	pc.add(catalog.PublicID, "tk_link_src", tkLinkSrc)

	return pc, tn
}

func TestInsertSelectJobValidationMatrix(t *testing.T) {
	pc, tn := newInsertSelectJobCatalog(t)
	globalReq := Request{}
	tenantReq := Request{Scope: ScopeOf(tn)}

	cases := []struct {
		name string
		sql  string
		req  Request
		want reasons.Error
	}{
		// Allowed forms.
		{"global to global", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src", globalReq, reasons.Error{}},
		{"global to shared", "START JOB INSERT INTO public.sh_dst (id, val) SELECT id, val FROM public.g_src", globalReq, reasons.Error{}},
		{"shared to global", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.sh_src", globalReq, reasons.Error{}},
		{"shared to shared", "START JOB INSERT INTO public.sh_dst (id, val) SELECT id, val FROM public.sh_src", globalReq, reasons.Error{}},
		{"global with unnest", "START JOB INSERT INTO public.g_dst (id, val) SELECT s.id, tag FROM public.g_src AS s, unnest(s.tags) AS tag", globalReq, reasons.Error{}},
		{"global with cte and subquery", "START JOB INSERT INTO public.g_dst (id, val) WITH c AS (SELECT id FROM public.sh_src) SELECT s.id, (SELECT min(val) FROM public.sh_src WHERE id = s.id) FROM public.g_src AS s WHERE s.id IN (SELECT id FROM c)", globalReq, reasons.Error{}},
		{"global with on conflict do nothing", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src ON CONFLICT (id) DO NOTHING", globalReq, reasons.Error{}},
		{"global with on conflict do update", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src ON CONFLICT (id) DO UPDATE SET val = excluded.val", globalReq, reasons.Error{}},
		{"hooked source allowed", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_hook", globalReq, reasons.Error{}},
		{"single tenant copy", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src", tenantReq, reasons.Error{}},
		{"single tenant shared subquery", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE id IN (SELECT id FROM public.sh_src)", tenantReq, reasons.Error{}},
		{"cross tenant omitted tn", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src", globalReq, reasons.Error{}},
		{"cross tenant direct tn", "START JOB CROSS TENANT INSERT INTO public.tk_dst (tn, id, val) SELECT tn, id, val FROM public.tk_src", globalReq, reasons.Error{}},
		{"cross tenant aliased direct tn", "START JOB CROSS TENANT INSERT INTO public.tk_dst (tn, id, val) SELECT s.tn, s.id, s.val FROM public.tk_src AS s", globalReq, reasons.Error{}},
		{"cross tenant unnest", "START JOB CROSS TENANT INSERT INTO public.tk_dst (tn, id, val) SELECT s.tn, s.id, tag FROM public.tk_src AS s, unnest(s.tags) AS tag", globalReq, reasons.Error{}},

		// Rejected statement shapes (INVALID_REQUEST).
		{"values rejected", "START JOB INSERT INTO public.g_dst (id, val) VALUES (1, 'a')", globalReq, reasons.InvalidRequest},
		{"returning rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src RETURNING id", globalReq, reasons.InvalidRequest},
		{"on row error skip rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src ON ROW ERROR SKIP", globalReq, reasons.InvalidRequest},
		{"group by rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, min(val) FROM public.g_src GROUP BY id", globalReq, reasons.InvalidRequest},
		{"having rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, min(val) FROM public.g_src GROUP BY id HAVING count(*) > 0", globalReq, reasons.InvalidRequest},
		{"top aggregate rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT count(*), 'a' FROM public.g_src", globalReq, reasons.InvalidRequest},
		{"distinct rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT DISTINCT id, val FROM public.g_src", globalReq, reasons.InvalidRequest},
		{"order by rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src ORDER BY id", globalReq, reasons.InvalidRequest},
		{"limit rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src LIMIT 1", globalReq, reasons.InvalidRequest},
		{"union rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src UNION SELECT id, val FROM public.sh_src", globalReq, reasons.InvalidRequest},
		{"standalone unnest rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT u.id, 'a' FROM unnest($ids) AS u(id INT64)", globalReq, reasons.InvalidRequest},
		{"cte as first from rejected", "START JOB INSERT INTO public.g_dst (id, val) WITH c AS (SELECT id, val FROM public.g_src) SELECT id, val FROM c", globalReq, reasons.InvalidRequest},
		{"stream as first from rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, 'a' FROM public.ev_src", globalReq, reasons.InvalidRequest},
		{"system view as first from rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT 1, name FROM system.tables", globalReq, reasons.InvalidRequest},
		{"self read rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_dst", globalReq, reasons.InvalidRequest},
		{"subquery reads dst rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src WHERE EXISTS (SELECT 1 FROM public.g_dst)", globalReq, reasons.InvalidRequest},
		{"unused cte reads dst rejected", "START JOB INSERT INTO public.g_dst (id, val) WITH u AS (SELECT id FROM public.g_dst) SELECT id, val FROM public.g_src", globalReq, reasons.InvalidRequest},
		{"do update pk rejected", "START JOB INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src ON CONFLICT (id) DO UPDATE SET id = excluded.id", globalReq, reasons.InvalidRequest},
		{"do update tenant key rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src ON CONFLICT (id) DO UPDATE SET tn = excluded.tn", tenantReq, reasons.InvalidRequest},

		// Partition correspondence & cross-tenant tenant column mapping (INVALID_REQUEST).
		{"cross tenant global dst rejected", "START JOB CROSS TENANT INSERT INTO public.g_dst (id, val) SELECT id, val FROM public.g_src", globalReq, reasons.InvalidRequest},
		{"cross tenant shared dst rejected", "START JOB CROSS TENANT INSERT INTO public.sh_dst (id, val) SELECT id, val FROM public.sh_src", globalReq, reasons.InvalidRequest},
		{"cross tenant shared to tenant rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.sh_src", globalReq, reasons.InvalidRequest},
		{"cross tenant tenant type mismatch rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk2_src", globalReq, reasons.InvalidRequest},
		{"single tenant shared to tenant rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.sh_src", tenantReq, reasons.InvalidRequest},
		{"cross tenant subquery global rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.g_src)", globalReq, reasons.InvalidRequest},
		{"cross tenant subquery other tenant type rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.tk2_src)", globalReq, reasons.InvalidRequest},
		{"cross tenant subquery other tenant stream rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.tk2_stream)", globalReq, reasons.InvalidRequest},
		{"cross tenant subquery other tenant scheduled_events rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM scheduled_events(public.tk2_stream))", globalReq, reasons.InvalidRequest},
		{"cross tenant subquery same tenant stream rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.tk1_stream)", globalReq, reasons.InvalidRequest},
		{"single tenant subquery global rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.g_src)", tenantReq, reasons.InvalidRequest},
		{"single tenant subquery other tenant type rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.tk2_src)", tenantReq, reasons.InvalidRequest},
		{"single tenant subquery same tenant stream rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.tk1_stream)", tenantReq, reasons.InvalidRequest},
		{"single tenant subquery other tenant stream rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.tk2_stream)", tenantReq, reasons.InvalidRequest},
		{"single tenant subquery dead_letters rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM dead_letters(public.c1))", tenantReq, reasons.InvalidRequest},
		{"cross tenant subquery dead_letters rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM dead_letters(public.c1))", globalReq, reasons.InvalidRequest},
		{"single tenant update shared subquery", "START JOB UPDATE public.tk_dst SET val = 'x' WHERE EXISTS (SELECT 1 FROM public.sh_src)", tenantReq, reasons.Error{}},
		{"single tenant update subquery stream rejected", "START JOB UPDATE public.tk_dst SET val = 'x' WHERE EXISTS (SELECT 1 FROM public.tk1_stream)", tenantReq, reasons.InvalidRequest},
		{"single tenant update subquery dead_letters rejected", "START JOB UPDATE public.tk_dst SET val = 'x' WHERE EXISTS (SELECT 1 FROM dead_letters(public.c1))", tenantReq, reasons.InvalidRequest},
		{"single tenant delete subquery stream rejected", "START JOB DELETE FROM public.tk_dst WHERE EXISTS (SELECT 1 FROM public.tk1_stream)", tenantReq, reasons.InvalidRequest},
		{"single tenant delete subquery dead_letters rejected", "START JOB DELETE FROM public.tk_dst WHERE EXISTS (SELECT 1 FROM dead_letters(public.c1))", tenantReq, reasons.InvalidRequest},
		{"single tenant link to global rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT s.id, s.g.val FROM public.tk_link_src AS s", tenantReq, reasons.InvalidRequest},
		{"cross tenant literal tn rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (tn, id, val) SELECT 't1', id, val FROM public.tk_src", globalReq, reasons.InvalidRequest},
		{"cross tenant expr tn rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (tn, id, val) SELECT COALESCE(tn, 't1'), id, val FROM public.tk_src", globalReq, reasons.InvalidRequest},
		{"cross tenant wrong col tn rejected", "START JOB CROSS TENANT INSERT INTO public.tk_dst (tn, id, val) SELECT tn2, id, val FROM public.tk_src", globalReq, reasons.InvalidRequest},
		{"cross tenant missing tenant scope rejected", "START JOB INSERT INTO public.tk_dst (id, val) SELECT id, val FROM public.tk_src", globalReq, reasons.InvalidRequest},

		// Fail-closed hook gate on destination table.
		{"hooked destination unimplemented", "START JOB INSERT INTO public.g_hook (id, val) SELECT id, val FROM public.g_src", globalReq, reasons.Unimplemented},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := syntax.Parse(tc.sql)
			if err != nil {
				t.Fatalf("parse %q: %v", tc.sql, err)
			}
			_, berr := Bind(p, Catalog{Uses: pc, Reads: pc}, tc.req)
			if got := reasonOf(berr); got != tc.want {
				t.Fatalf("Bind(%q) = %v (%v), want %v", tc.sql, berr, got.Reason(), tc.want.Reason())
			}
			if berr != nil && !strings.Contains(tc.sql, "CROSS TENANT") && strings.Contains(berr.Error(), "START JOB CROSS TENANT") {
				t.Fatalf("non-cross-tenant error for %q wrongly mentions START JOB CROSS TENANT: %v", tc.sql, berr)
			}
		})
	}

	// Verify privilege collection for cross-tenant INSERT ... SELECT ... ON CONFLICT DO UPDATE.
	b, err := bindPriv(t, pc,
		"START JOB CROSS TENANT INSERT INTO public.tk_dst (tn, id, val) SELECT tn, id, val FROM public.tk_src WHERE EXISTS (SELECT 1 FROM public.sh_src) ON CONFLICT (id) DO UPDATE SET val = excluded.val",
		globalReq,
	)
	if err != nil {
		t.Fatalf("bind cross insert upsert: %v", err)
	}
	pub := vn(t, "schema", "public")
	dstT := authz.TableTarget(pub, vn(t, "table", "tk_dst"))
	srcT := authz.TableTarget(pub, vn(t, "table", "tk_src"))
	shT := authz.TableTarget(pub, vn(t, "table", "sh_src"))
	for _, want := range []struct {
		p authz.Privilege
		t authz.PrivilegeTarget
	}{
		{authz.PrivInsert, dstT},
		{authz.PrivUpdate, dstT},
		{authz.PrivJob, dstT},
		{authz.PrivSelect, srcT},
		{authz.PrivJob, srcT},
		{authz.PrivSelect, shT},
		{authz.PrivAnyTenant, authz.TenantTypeTarget(typestest.TenantTypeID)},
	} {
		if !hasPriv(b, want.p, want.t) {
			t.Errorf("missing privilege (%v, %+v) in %+v", want.p, want.t, b.Privileges)
		}
	}
}
