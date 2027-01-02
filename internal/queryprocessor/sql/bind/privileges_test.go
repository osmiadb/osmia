package bind

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type privCatalog struct {
	namespaces map[string]catalog.ObjectID
	names      map[catalog.ObjectID]map[string]catalog.NameTarget
	descs      map[catalog.ObjectID]catalog.Descriptor
	scanErr    error
	descErr    map[catalog.ObjectID]error
}

func newPrivCatalog(t *testing.T) (*privCatalog, tenant.Key) {
	t.Helper()
	pc := &privCatalog{
		namespaces: map[string]catalog.ObjectID{
			catalog.PublicName: catalog.PublicID,
			"other":            2,
			"app":              3,
		},
		names: map[catalog.ObjectID]map[string]catalog.NameTarget{
			catalog.NoNamespace: {
				catalog.PublicName: {Kind: catalog.KindNamespace, ID: catalog.PublicID},
				"other":            {Kind: catalog.KindNamespace, ID: 2},
				"app":              {Kind: catalog.KindNamespace, ID: 3},
			},
			catalog.PublicID: {},
			2:                {},
			3:                {},
		},
		descs: map[catalog.ObjectID]catalog.Descriptor{},
	}
	mustName := func(kind dberr.ConstMsg, s string) types.ValidName {
		vn, err := types.ParseName(kind, s)
		if err != nil {
			t.Fatal(err)
		}
		return vn
	}
	oth := mustName("schema", "other")

	// Tenant type tk_string (ID = typestest.TenantTypeID).
	tt := &catalog.NominalType{ID: catalog.ObjectID(typestest.TenantTypeID), Base: types.Of(types.String), IsTenant: true}
	pc.add(catalog.PublicID, "tk_string", tt)
	tn, err := tenant.Parse(typestest.TenantTypeID, "t1", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	tkType := types.NominalOf(types.NominalTarget{ID: tt.ID, Schema: catalog.PublicName, Name: "tk_string", IsTenant: true}, types.Of(types.String))

	// other.grand: id PK, label STRING (target of parent.g for 2-hop / nested projection tests).
	grand := catalog.NewTable(19)
	gid, _ := grand.AddColumn("id", types.Of(types.Int64))
	_, _ = grand.AddColumn("label", types.Of(types.String))
	_ = grand.SetPrimaryKey("_pkey", []catalog.ColumnID{gid})
	pc.add(2, "grand", grand)

	// other.parent: id PK, code UNIQUE, label STRING, gid -> other.grand.
	parent := catalog.NewTable(20)
	pid, _ := parent.AddColumn("id", types.Of(types.Int64))
	pcode, _ := parent.AddColumn("code", types.Of(types.String))
	_, _ = parent.AddColumn("label", types.Of(types.String))
	pgid, _ := parent.AddColumn("gid", types.Of(types.Int64))
	_ = parent.SetPrimaryKey("_pkey", []catalog.ColumnID{pid})
	uid, _ := parent.AddUnique("parent_code_key", []catalog.ColumnID{pcode})
	_, _ = parent.AddLink(catalog.NewLink(mustName("link", "g"), []catalog.ColumnID{pgid}, grand.ID, oth, mustName("table", "grand"), true, 0))
	pc.add(2, "parent", parent)

	// public.child: id PK, pid -> other.parent (ENFORCED PK), pcode -> other.parent (ENFORCED UNIQUE), val INT64.
	child := catalog.NewTable(21)
	cid, _ := child.AddColumn("id", types.Of(types.Int64))
	cpid, _ := child.AddColumn("pid", types.Of(types.Int64))
	cpcode, _ := child.AddColumn("pcode", types.Of(types.String))
	_, _ = child.AddColumn("val", types.Of(types.Int64))
	_, _ = child.AddColumn("note", types.Of(types.String))
	_ = child.SetPrimaryKey("_pkey", []catalog.ColumnID{cid})
	_, _ = child.AddLink(catalog.NewLink(mustName("link", "p"), []catalog.ColumnID{cpid}, parent.ID, oth, mustName("table", "parent"), true, 0))
	_, _ = child.AddLink(catalog.NewLink(mustName("link", "pu"), []catalog.ColumnID{cpcode}, parent.ID, oth, mustName("table", "parent"), true, uid))
	_, _ = child.AddCheck("chk_val", catalog.Expression{SQL: "val >= 0"})
	pc.add(catalog.PublicID, "child", child)

	// public.tk: tn tk_string, id PK, v INT64, auto_id INT64 AUTO_INCREMENT.
	tk := catalog.NewTable(22)
	tkCol, _ := tk.AddColumn("tn", tkType)
	tkID, _ := tk.AddColumn("id", types.Of(types.Int64))
	_, _ = tk.AddColumn("v", types.Of(types.Int64))
	tkAuto, _ := tk.AddColumn("auto_id", types.Of(types.Int64))
	tkAutoPos, _ := tk.ColumnIndex(tkAuto)
	tk.Columns[tkAutoPos].AutoIncrement = true
	_ = tk.SetPrimaryKey("_pkey", []catalog.ColumnID{tkID})
	tk.TenantColumn = tkCol
	tk.TenantType = typestest.TenantTypeID
	pc.add(catalog.PublicID, "tk", tk)

	// public.shared_t: SHARED id PK, v INT64.
	sharedT := catalog.NewTable(23)
	sid, _ := sharedT.AddColumn("id", types.Of(types.Int64))
	_, _ = sharedT.AddColumn("v", types.Of(types.Int64))
	sharedT.Shared = true
	_ = sharedT.SetPrimaryKey("_pkey", []catalog.ColumnID{sid})
	pc.add(catalog.PublicID, "shared_t", sharedT)

	// public.ev Stream with consumer c1 in schema other.
	ev := catalog.NewStream(30)
	_, _ = ev.Schema.AddColumn("payload", types.Of(types.String))
	ev.Consumers = []catalog.AttachedConsumer{{ID: 31, Namespace: 2, Schema: "other", Name: "c1"}}
	pc.add(catalog.PublicID, "ev", ev)

	// app.ev2 Stream with consumer c2 in schema other (for DROP SCHEMA app CASCADE).
	ev2 := catalog.NewStream(33)
	_, _ = ev2.Schema.AddColumn("payload", types.Of(types.String))
	ev2.Consumers = []catalog.AttachedConsumer{{ID: 34, Namespace: 2, Schema: "other", Name: "c2"}}
	pc.add(3, "ev2", ev2)

	c1 := catalog.NewConsumer(ev.ID, catalog.PublicName, "ev")
	c1.ID = 31
	pc.add(2, "c1", c1)

	// public.q Queue.
	q := &catalog.Queue{ID: 40}
	_, _ = q.Schema.AddColumn("payload", types.Of(types.String))
	pc.add(catalog.PublicID, "q", q)

	// public.sched Schedule.
	sched := &catalog.Schedule{ID: 50, Cron: "* * * * *"}
	pc.add(catalog.PublicID, "sched", sched)

	// public.tk_ev Stream with TENANT KEY.
	tkEv := catalog.NewStream(32)
	tkEvCol, _ := tkEv.Schema.AddColumn("tn", tkType)
	tkEv.Schema.TenantColumn = tkEvCol
	tkEv.Schema.TenantType = typestest.TenantTypeID
	pc.add(catalog.PublicID, "tk_ev", tkEv)

	return pc, tn
}

func (c *privCatalog) add(ns catalog.ObjectID, name string, d catalog.Descriptor) {
	t := d.Object()
	c.names[ns][name] = t
	c.descs[t.ID] = d
}

func (c *privCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	t, ok := c.names[ns][name]
	return t, ok, nil
}

func (c *privCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if err := c.descErr[id]; err != nil {
		return nil, false, err
	}
	d, ok := c.descs[id]
	return d, ok, nil
}

func (c *privCatalog) scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if c.scanErr != nil {
		return c.scanErr
	}
	for ns, objs := range c.names {
		for name, target := range objs {
			k := catalog.NameKey(ns, name)
			if len(lower) > 0 && string(k) < string(lower) {
				continue
			}
			if len(upper) > 0 && string(k) >= string(upper) {
				continue
			}
			v, err := catalog.EncodeNameTarget(target)
			if err != nil {
				return err
			}
			if err := fn(k, v); err != nil {
				return err
			}
		}
	}
	return nil
}

func vn(t *testing.T, kind dberr.ConstMsg, s string) types.ValidName {
	t.Helper()
	v, err := types.ParseName(kind, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func bindPriv(t *testing.T, pc *privCatalog, sql string, req Request) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	return Bind(p, Catalog{Uses: pc, Reads: pc, Snapshot: pc, Scan: pc.scan}, req)
}

func hasPriv(b Bound, priv authz.Privilege, target authz.PrivilegeTarget) bool {
	return slices.ContainsFunc(b.Privileges, func(r authz.RequiredPrivilege) bool {
		return r.Privilege == priv && r.Target == target
	})
}

func TestPreExistenceDDLAndCascadePrivileges(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	pub := vn(t, "schema", "public")
	oth := vn(t, "schema", "other")
	ev := vn(t, "stream", "ev")

	// Pre-existence IF NOT EXISTS / IF EXISTS still record required privilege.
	b, err := bindPriv(t, pc, "CREATE TABLE IF NOT EXISTS public.child (id INT64, PRIMARY KEY (id))", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivCreate, authz.SchemaTarget(pub)) {
		t.Fatalf("missing CREATE on public: %+v", b.Privileges)
	}
	if _, ok := b.Statement.(*Nothing); !ok {
		t.Fatalf("expected *Nothing, got %T", b.Statement)
	}

	b, err = bindPriv(t, pc, "CREATE TABLE IF NOT EXISTS public.child (id INT64, pid INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id))", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivCreate, authz.SchemaTarget(pub)) || !hasPriv(b, authz.PrivAlter, authz.SchemaTarget(oth)) {
		t.Fatalf("expected CREATE(public) + ALTER(other), got %+v", b.Privileges)
	}

	b, err = bindPriv(t, pc, "DROP TABLE IF EXISTS other.missing", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivDrop, authz.SchemaTarget(oth)) {
		t.Fatalf("missing DROP on other: %+v", b.Privileges)
	}

	b, err = bindPriv(t, pc, "CREATE SCHEMA IF NOT EXISTS public", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivCreateSchema, authz.InstanceTarget()) {
		t.Fatalf("missing CREATE SCHEMA: %+v", b.Privileges)
	}

	// CREATE CONSUMER records schema CREATE + stream SUBSCRIBE even on IF NOT EXISTS.
	b, err = bindPriv(t, pc, "CREATE CONSUMER IF NOT EXISTS other.c1 ON public.ev", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivCreate, authz.SchemaTarget(oth)) || !hasPriv(b, authz.PrivSubscribe, authz.StreamTarget(pub, ev)) {
		t.Fatalf("expected CREATE(other) + SUBSCRIBE(public.ev), got %+v", b.Privileges)
	}

	// DROP STREAM CASCADE and DROP SCHEMA CASCADE record DROP on cascaded consumer's schema.
	b, err = bindPriv(t, pc, "DROP STREAM public.ev CASCADE", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivDrop, authz.SchemaTarget(pub)) || !hasPriv(b, authz.PrivDrop, authz.SchemaTarget(oth)) {
		t.Fatalf("DROP STREAM CASCADE expected DROP(public)+DROP(other), got %+v", b.Privileges)
	}

	app := vn(t, "schema", "app")
	b, err = bindPriv(t, pc, "DROP SCHEMA app CASCADE", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivDrop, authz.SchemaTarget(app)) || !hasPriv(b, authz.PrivDrop, authz.SchemaTarget(oth)) {
		t.Fatalf("DROP SCHEMA app CASCADE expected DROP(app)+DROP(other), got %+v", b.Privileges)
	}

	// ALTER TABLE ADD LINK requires ALTER on both table schema and target schema.
	b, err = bindPriv(t, pc, "ALTER TABLE public.child ADD LINK p2 (pid) TO other.parent", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivAlter, authz.SchemaTarget(pub)) || !hasPriv(b, authz.PrivAlter, authz.SchemaTarget(oth)) {
		t.Fatalf("ALTER TABLE ADD LINK expected ALTER(public)+ALTER(other), got %+v", b.Privileges)
	}

	// Invalid TTL expression returns privilege alongside INVALID_REQUEST.
	b, err = bindPriv(t, pc, "ALTER TABLE public.child SET ttl = NOW()", Request{})
	if reasonOf(err) != reasons.InvalidRequest || !hasPriv(b, authz.PrivAlter, authz.SchemaTarget(pub)) {
		t.Fatalf("ALTER TABLE SET ttl = (%+v, %v), want ALTER(public) + INVALID_REQUEST", b.Privileges, err)
	}

	// Auth DDL (including token issuer) sets RequiresAdmin.
	for _, sql := range []string{
		"CREATE ROLE r1",
		"DROP ROLE r1",
		"CREATE TOKEN ISSUER iss FOR 'https://idp.example' SET jwks_url = 'https://idp.example/jwks', audience = 'aud', roles = ARRAY['read_all']",
		"DROP TOKEN ISSUER iss",
	} {
		b, _ = bindPriv(t, pc, sql, Request{})
		if !b.RequiresAdmin {
			t.Errorf("%q: RequiresAdmin = false, want true", sql)
		}
	}
}

func TestUnifiedTargetColumnReferenceSelectRule(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	childTarget := authz.TableTarget(vn(t, "schema", "public"), vn(t, "table", "child"))

	// Cases that MUST NOT require SELECT on target table.
	noSelect := []string{
		"UPDATE public.child SET val = 1",
		"UPDATE public.child SET val = 1 RETURNING 1",
		"DELETE FROM public.child",
		"DELETE FROM public.child LIMIT 1",
		"DELETE FROM public.child RETURNING 42",
		"INSERT INTO public.child (id, pid, pcode, val) VALUES (1, 2, 'a', 3) ON CONFLICT (id) DO UPDATE SET val = excluded.val RETURNING 1",
	}
	for _, sql := range noSelect {
		b, err := bindPriv(t, pc, sql, Request{})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		if hasPriv(b, authz.PrivSelect, childTarget) {
			t.Errorf("%q unexpectedly required SELECT: %+v", sql, b.Privileges)
		}
	}

	// Cases that MUST require SELECT on target table.
	needSelect := []string{
		"UPDATE public.child SET val = val + 1",
		"UPDATE public.child SET val = 1 WHERE id = 1",
		"UPDATE public.child AS c SET val = 1 ORDER BY c.id LIMIT 1",
		"UPDATE public.child SET val = 1 RETURNING note",
		"UPDATE public.child SET val = 1 WHERE EXISTS (SELECT 1 FROM public.shared_t WHERE shared_t.id = child.id)",
		"UPDATE public.child SET val = 1 WHERE child.p.label = 'x'",
		"DELETE FROM public.child WHERE (id, val) IN ((1, 2))",
		"DELETE FROM public.child AS d ORDER BY d.id LIMIT 1",
		"DELETE FROM public.child RETURNING id",
		"INSERT INTO public.child (id, pid, pcode, val) VALUES (1, 2, 'a', 3) ON CONFLICT (id) DO UPDATE SET val = child.val + excluded.val",
		"INSERT INTO public.child (id, pid, pcode, val) VALUES (1, 2, 'a', 3) ON CONFLICT (id) DO UPDATE SET val = excluded.val WHERE child.val > 0",
		"INSERT INTO public.child (id, pid, pcode, val) VALUES (1, 2, 'a', 3) ON CONFLICT (id) DO UPDATE SET val = excluded.val RETURNING val",
	}
	for _, sql := range needSelect {
		b, err := bindPriv(t, pc, sql, Request{})
		if err != nil {
			t.Fatalf("bind %q: %v", sql, err)
		}
		if !hasPriv(b, authz.PrivSelect, childTarget) {
			t.Errorf("%q did not require SELECT: %+v", sql, b.Privileges)
		}
	}
}

func TestLinkTraversalUnprunedCTEsAndStartJob(t *testing.T) {
	pc, tn := newPrivCatalog(t)
	pub := vn(t, "schema", "public")
	oth := vn(t, "schema", "other")
	parentTarget := authz.TableTarget(oth, vn(t, "table", "parent"))
	childTarget := authz.TableTarget(pub, vn(t, "table", "child"))
	sharedTarget := authz.TableTarget(pub, vn(t, "table", "shared_t"))

	// PKShortcut, TargetUnique, 2-hop chain, and nested projectStep all require SELECT on link targets.
	grandTarget := authz.TableTarget(oth, vn(t, "table", "grand"))
	for _, tc := range []struct {
		sql  string
		want authz.PrivilegeTarget
	}{
		{"SELECT c.p.id FROM public.child AS c", parentTarget},
		{"SELECT c.pu.code FROM public.child AS c", parentTarget},
		{"SELECT c.p.(id, label) FROM public.child AS c", parentTarget},
		{"SELECT c.p.g.id FROM public.child AS c", grandTarget},
		{"SELECT c.p.(g.id) FROM public.child AS c", grandTarget},
	} {
		b, err := bindPriv(t, pc, tc.sql, Request{})
		if err != nil {
			t.Fatalf("bind %q: %v", tc.sql, err)
		}
		if !hasPriv(b, authz.PrivSelect, tc.want) {
			t.Errorf("%q missing SELECT on target: %+v", tc.sql, b.Privileges)
		}
	}

	// Unpruned CTE keeps SELECT privilege even when never referenced.
	b, err := bindPriv(t, pc, "WITH unused AS (SELECT id FROM public.shared_t) SELECT id FROM public.child", Request{})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivSelect, sharedTarget) || !hasPriv(b, authz.PrivSelect, childTarget) {
		t.Fatalf("unpruned CTE dropped privilege: %+v", b.Privileges)
	}

	// START JOB INSERT ... SELECT records JOB + INSERT on dst and JOB + SELECT on first FROM table.
	b, err = bindPriv(t, pc, "START JOB INSERT INTO public.child (id, pid, pcode, val) SELECT id, id, 'a', id FROM public.shared_t", Request{})
	if err != nil {
		t.Fatalf("START JOB INSERT err = %v, want nil", err)
	}
	if !hasPriv(b, authz.PrivInsert, childTarget) || !hasPriv(b, authz.PrivJob, childTarget) ||
		!hasPriv(b, authz.PrivSelect, sharedTarget) || !hasPriv(b, authz.PrivJob, sharedTarget) {
		t.Fatalf("START JOB INSERT privileges = %+v", b.Privileges)
	}

	// START JOB CROSS TENANT records ANY TENANT + JOB + UPDATE and binds cleanly.
	b, err = bindPriv(t, pc, "START JOB CROSS TENANT UPDATE public.tk SET v = 1", Request{})
	if err != nil {
		t.Fatalf("START JOB CROSS TENANT err = %v, want nil", err)
	}
	tkTarget := authz.TableTarget(pub, vn(t, "table", "tk"))
	if !hasPriv(b, authz.PrivAnyTenant, authz.TenantTypeTarget(typestest.TenantTypeID)) ||
		!hasPriv(b, authz.PrivJob, tkTarget) || !hasPriv(b, authz.PrivUpdate, tkTarget) {
		t.Fatalf("START JOB CROSS TENANT privileges = %+v", b.Privileges)
	}

	// EMIT ASYNC does not require ANY TENANT.
	b, err = bindPriv(t, pc, "EMIT ASYNC INTO public.tk_ev (tn) VALUES ('t1')", Request{Scope: ScopeOf(tn)})
	if err != nil {
		t.Fatal(err)
	}
	if !hasPriv(b, authz.PrivEmitAsync, authz.StreamTarget(pub, vn(t, "stream", "tk_ev"))) {
		t.Fatalf("EMIT ASYNC missing EMIT_ASYNC: %+v", b.Privileges)
	}
	if hasPriv(b, authz.PrivAnyTenant, authz.TenantTypeTarget(typestest.TenantTypeID)) {
		t.Fatalf("EMIT ASYNC unexpectedly required ANY TENANT: %+v", b.Privileges)
	}

	// DLQ REDRIVE/DELETE/INSERT do not require SELECT on DLQ; SET AUTO_INCREMENT requires INSERT; FENCE/PURGE record tenant type priv.
	qTarget := authz.QueueTarget(pub, vn(t, "queue", "q"))
	for _, tc := range []struct {
		sql  string
		want authz.Privilege
		deny authz.Privilege
		tgt  authz.PrivilegeTarget
		req  Request
	}{
		{"REDRIVE FROM dead_letters(public.q)", authz.PrivRedrive, authz.PrivSelect, qTarget, Request{}},
		{"DELETE FROM dead_letters(public.q)", authz.PrivDelete, authz.PrivSelect, qTarget, Request{}},
		{"INSERT INTO dead_letters(public.q) (payload) VALUES ('x')", authz.PrivInsert, authz.PrivSelect, qTarget, Request{}},
		{"SET AUTO_INCREMENT ON public.tk (auto_id) = 10", authz.PrivInsert, authz.PrivUpdate, tkTarget, Request{Scope: ScopeOf(tn)}},
		{"FENCE TENANT", authz.PrivFence, authz.PrivAnyTenant, authz.TenantTypeTarget(typestest.TenantTypeID), Request{Scope: ScopeOf(tn)}},
		{"PURGE TENANT", authz.PrivPurge, authz.PrivAnyTenant, authz.TenantTypeTarget(typestest.TenantTypeID), Request{Scope: ScopeOf(tn)}},
		{"TRIGGER SCHEDULE public.sched", authz.PrivTrigger, authz.PrivConsume, authz.ScheduleTarget(pub, vn(t, "schedule", "sched")), Request{}},
	} {
		b, err := bindPriv(t, pc, tc.sql, tc.req)
		if err != nil {
			t.Fatalf("bind %q: %v", tc.sql, err)
		}
		if !hasPriv(b, tc.want, tc.tgt) {
			t.Errorf("%q missing %v on target: %+v", tc.sql, tc.want, b.Privileges)
		}
		if hasPriv(b, tc.deny, tc.tgt) {
			t.Errorf("%q unexpectedly required %v: %+v", tc.sql, tc.deny, b.Privileges)
		}
	}
}

func TestAllSystemViewCategories(t *testing.T) {
	counts := map[authz.SystemViewCategory]int{}
	for _, v := range systemviews.All() {
		cat := catalog.SystemViewSpecOf(v).Category
		if cat == authz.CategoryUnspecified {
			t.Errorf("system.%s has unspecified category", v.Name())
		}
		counts[cat]++
	}
	want := map[authz.SystemViewCategory]int{
		authz.Category1A: 12,
		authz.Category1B: 4,
		authz.Category2:  14,
		authz.Category3A: 5,
		authz.Category3B: 3,
		authz.Category4:  2,
	}
	for cat, n := range want {
		if counts[cat] != n {
			t.Errorf("category %d has %d views, want %d", cat, counts[cat], n)
		}
	}
	if len(systemviews.All()) != 40 {
		t.Fatalf("total system views = %d, want 40", len(systemviews.All()))
	}
	// Verify built and unbuilt system views return Sysviews requirements with their categories.
	pc, _ := newPrivCatalog(t)
	bo, err := bindPriv(t, pc, "SELECT * FROM system.tables", Request{Query: true})
	if err != nil || len(bo.Sysviews) != 1 || bo.Sysviews[0].Category != authz.Category1A {
		t.Fatalf("system.tables = (%+v, %v), want Category1A + nil error", bo.Sysviews, err)
	}
	if _, err := bindPriv(t, pc, "SELECT * FROM system.on_delete_emits", Request{Query: true}); err == nil {
		t.Fatal("system.on_delete_emits succeeded, want OBJECT_NOT_FOUND")
	} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.ObjectNotFound {
		t.Fatalf("system.on_delete_emits = %v, want OBJECT_NOT_FOUND", err)
	}
	b, err := bindPriv(t, pc, "SELECT * FROM system.token_issuers", Request{Query: true})
	if err != nil || len(b.Sysviews) != 1 || b.Sysviews[0].Category != authz.Category1B {
		t.Fatalf("system.token_issuers = (%+v, %v), want Category1B + nil error", b.Sysviews, err)
	}
	bs, err := bindPriv(t, pc, "SELECT * FROM system.token_issuer_stats", Request{Query: true})
	if err != nil || len(bs.Sysviews) != 1 || bs.Sysviews[0].Category != authz.Category2 {
		t.Fatalf("system.token_issuer_stats = (%+v, %v), want Category2 + nil error", bs.Sysviews, err)
	}
	bt, err := bindPriv(t, pc, "CROSS TENANT SELECT * FROM system.tenant_stats", Request{Query: true})
	if len(bt.Sysviews) != 1 || bt.Sysviews[0].Category != authz.Category3B {
		t.Fatalf("system.tenant_stats = (%+v, %v), want Category3B", bt.Sysviews, err)
	}
}

func TestCreateConsumerIfNotExistsOnEvent(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	oth := vn(t, "schema", "other")
	evLog := catalog.NewEvent(60)
	evLog.Columns = []catalog.Column{{ID: 1, Name: "payload", Type: types.Of(types.String)}}
	evLog.MaxColumnID = 1
	pc.add(catalog.PublicID, "ev_log", evLog)

	// Existing consumer with IF NOT EXISTS succeeds as Nothing without PrivSubscribe.
	b, err := bindPriv(t, pc, "CREATE CONSUMER IF NOT EXISTS other.c1 ON public.ev_log", Request{})
	if err != nil {
		t.Fatalf("IF NOT EXISTS existing consumer on EVENT = %v, want nil", err)
	}
	if _, ok := b.Statement.(*Nothing); !ok {
		t.Fatalf("stmt = %T, want *Nothing", b.Statement)
	}
	if !hasPriv(b, authz.PrivCreate, authz.SchemaTarget(oth)) {
		t.Fatalf("missing CREATE(other): %+v", b.Privileges)
	}
	if slices.ContainsFunc(b.Privileges, func(r authz.RequiredPrivilege) bool { return r.Privilege == authz.PrivSubscribe }) {
		t.Fatalf("unexpected SUBSCRIBE privilege on EVENT: %+v", b.Privileges)
	}

	// Missing consumer (with or without IF NOT EXISTS) rejects ON <event> before recording PrivSubscribe.
	for _, sql := range []string{
		"CREATE CONSUMER IF NOT EXISTS other.c_new ON public.ev_log",
		"CREATE CONSUMER other.c1 ON public.ev_log",
	} {
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		cat := Catalog{Uses: pc, Reads: pc, Snapshot: pc, Scan: pc.scan}
		binder := newBinder(bindConfig{catalog: cat}, nil, 0)
		if _, err := binder.ddl().bindCreateConsumer(parsed.Statement.(*syntax.CreateConsumer)); reasonOf(err) != reasons.InvalidRequest {
			t.Fatalf("%q err = %v, want INVALID_REQUEST", sql, err)
		}
		if slices.ContainsFunc(binder.s.out.privileges, func(r authz.RequiredPrivilege) bool { return r.Privilege == authz.PrivSubscribe }) {
			t.Fatalf("%q recorded SUBSCRIBE privilege before rejecting EVENT: %+v", sql, binder.s.out.privileges)
		}
	}
}

func TestDropSchemaCascadeFailsClosedOnScanAndDescriptorErrors(t *testing.T) {
	p, perr := syntax.Parse("DROP SCHEMA app CASCADE")
	if perr != nil {
		t.Fatal(perr)
	}
	// Missing Scan returns INTERNAL.
	pc, _ := newPrivCatalog(t)
	if _, err := Bind(p, Catalog{Uses: pc, Reads: pc, Snapshot: pc, Scan: nil}, Request{}); reasonOf(err) != reasons.Internal {
		t.Fatalf("nil Scan DROP SCHEMA CASCADE = %v, want INTERNAL", err)
	}
	// Scan error propagates.
	wantScan := errors.New("scan boom")
	pc.scanErr = wantScan
	if _, err := bindPriv(t, pc, "DROP SCHEMA app CASCADE", Request{}); !errors.Is(err, wantScan) {
		t.Fatalf("failing Scan DROP SCHEMA CASCADE = %v, want %v", err, wantScan)
	}
	// Descriptor error propagates.
	pc.scanErr = nil
	wantDesc := errors.New("desc boom")
	pc.descErr = map[catalog.ObjectID]error{33: wantDesc}
	if _, err := bindPriv(t, pc, "DROP SCHEMA app CASCADE", Request{}); !errors.Is(err, wantDesc) {
		t.Fatalf("failing Descriptor DROP SCHEMA CASCADE = %v, want %v", err, wantDesc)
	}
	// Missing descriptor returns INTERNAL.
	pc.descErr = nil
	delete(pc.descs, 33)
	if _, err := bindPriv(t, pc, "DROP SCHEMA app CASCADE", Request{}); reasonOf(err) != reasons.Internal {
		t.Fatalf("missing Descriptor DROP SCHEMA CASCADE = %v, want INTERNAL", err)
	}
}

func TestRecordPrivilegeFailsClosedOnInvalidInput(t *testing.T) {
	out := &stmtOutput{}
	_, badKindErr := eventKindOf(catalog.KindTable)
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"invalid privilege", out.recordPrivilege(authz.PrivUnspecified, authz.InstanceTarget(), opt.None[authz.LinkPath]())},
		{"invalid target", out.recordPrivilege(authz.PrivSelect, authz.PrivilegeTarget{}, opt.None[authz.LinkPath]())},
		{"invalid schema name", out.recordSchemaPriv(authz.PrivCreate, "BAD_SCHEMA")},
		{"zero tenant type", out.recordTenantTypePriv(authz.PrivFence, 0)},
		{"zero event kind", out.recordEventPriv(authz.PrivSelect, 0, "public", "ev")},
		{"non-event catalog kind", badKindErr},
		{"invalid table name", out.recordTablePriv(authz.PrivSelect, "public", "BAD_TABLE")},
	} {
		if reasonOf(tc.err) != reasons.Internal {
			t.Errorf("%s = %v, want INTERNAL", tc.name, tc.err)
		}
	}
}

func TestStartJobFullPrivilegeCollection(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	pub := vn(t, "schema", "public")
	oth := vn(t, "schema", "other")
	childTarget := authz.TableTarget(pub, vn(t, "table", "child"))
	sharedTarget := authz.TableTarget(pub, vn(t, "table", "shared_t"))
	parentTarget := authz.TableTarget(oth, vn(t, "table", "parent"))
	tkTarget := authz.TableTarget(pub, vn(t, "table", "tk"))

	// START JOB INSERT ... SELECT collects subquery, LINK, and ON CONFLICT privileges,
	// while still rejecting a self-reading source with INVALID_REQUEST.
	sql := "INSERT INTO public.child (id, pid, pcode, val) " +
		"WITH cte AS (SELECT id FROM public.shared_t) " +
		"SELECT c.id, c.pid, c.pcode, (SELECT max(id) FROM cte) " +
		"FROM public.child AS c WHERE c.p.label = 'x' " +
		"ON CONFLICT (id) DO UPDATE SET val = child.val + excluded.val"
	b, err := bindPriv(t, pc, "START JOB "+sql, Request{})
	if reasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("START JOB INSERT self-read err = %v, want INVALID_REQUEST", err)
	}
	for _, want := range []struct {
		p authz.Privilege
		t authz.PrivilegeTarget
	}{
		{authz.PrivInsert, childTarget},
		{authz.PrivJob, childTarget},
		{authz.PrivUpdate, childTarget},
		{authz.PrivSelect, childTarget},
		{authz.PrivSelect, sharedTarget},
		{authz.PrivSelect, parentTarget},
	} {
		if !hasPriv(b, want.p, want.t) {
			t.Errorf("START JOB INSERT missing (%v, %+v) in %+v", want.p, want.t, b.Privileges)
		}
	}

	// START JOB CROSS TENANT UPDATE/DELETE collects target-column SELECT + subquery privileges.
	b, err = bindPriv(t, pc, "START JOB CROSS TENANT UPDATE public.tk SET v = v + 1 WHERE EXISTS (SELECT 1 FROM public.shared_t WHERE shared_t.id = tk.id)", Request{})
	if err != nil {
		t.Fatalf("START JOB CROSS TENANT UPDATE err = %v, want nil", err)
	}
	for _, want := range []struct {
		p authz.Privilege
		t authz.PrivilegeTarget
	}{
		{authz.PrivAnyTenant, authz.TenantTypeTarget(typestest.TenantTypeID)},
		{authz.PrivJob, tkTarget},
		{authz.PrivUpdate, tkTarget},
		{authz.PrivSelect, tkTarget},
		{authz.PrivSelect, sharedTarget},
	} {
		if !hasPriv(b, want.p, want.t) {
			t.Errorf("START JOB CROSS TENANT UPDATE missing (%v, %+v) in %+v", want.p, want.t, b.Privileges)
		}
	}

	b, err = bindPriv(t, pc, "START JOB CROSS TENANT DELETE FROM public.tk WHERE v > 0", Request{})
	if err != nil {
		t.Fatalf("START JOB CROSS TENANT DELETE err = %v, want nil", err)
	}
	if !hasPriv(b, authz.PrivSelect, tkTarget) || !hasPriv(b, authz.PrivDelete, tkTarget) || !hasPriv(b, authz.PrivJob, tkTarget) {
		t.Fatalf("START JOB CROSS TENANT DELETE privileges = %+v", b.Privileges)
	}
}

func TestTTLLinkSelectRecordedOnBind(t *testing.T) {
	pc, _ := newPrivCatalog(t)
	pub := vn(t, "schema", "public")
	oth := vn(t, "schema", "other")
	parentTarget := authz.TableTarget(oth, vn(t, "table", "parent"))

	cases := []struct {
		name    string
		sql     string
		want    authz.Privilege
		wantErr reasons.Error
	}{
		{
			name:    "CREATE TABLE row TTL",
			sql:     "CREATE TABLE public.ttl_row (id INT64, pid INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id)) SET ttl = p.label",
			want:    authz.PrivCreate,
			wantErr: reasons.TypeMismatch,
		},
		{
			name:    "CREATE TABLE row TTL addition RHS link",
			sql:     "CREATE TABLE public.ttl_add (id INT64, pid INT64, created_at INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id)) SET ttl = created_at + p.id",
			want:    authz.PrivCreate,
			wantErr: reasons.TypeMismatch,
		},
		{
			name:    "ALTER TABLE SET ttl",
			sql:     "ALTER TABLE public.child SET ttl = p.label",
			want:    authz.PrivAlter,
			wantErr: reasons.TypeMismatch,
		},
		{
			name:    "ALTER TABLE SET ttl addition RHS link",
			sql:     "ALTER TABLE public.child SET ttl = id + p.id",
			want:    authz.PrivAlter,
			wantErr: reasons.TypeMismatch,
		},
		{
			name:    "ALTER TABLE SET ttl schema.table qualifier",
			sql:     "ALTER TABLE public.child SET ttl = public.child.p.label",
			want:    authz.PrivAlter,
			wantErr: reasons.TypeMismatch,
		},
	}
	for _, tc := range cases {
		b, err := bindPriv(t, pc, tc.sql, Request{})
		if reasonOf(err) != tc.wantErr {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
		}
		if !hasPriv(b, tc.want, authz.SchemaTarget(pub)) {
			t.Errorf("%s: missing %v on public: %+v", tc.name, tc.want, b.Privileges)
		}
		if !hasPriv(b, authz.PrivSelect, parentTarget) {
			t.Errorf("%s: missing SELECT on other.parent: %+v", tc.name, b.Privileges)
		}
	}

	// Pre-existence CREATE TABLE IF NOT EXISTS still records SELECT on TTL link targets.
	b, err := bindPriv(t, pc, "CREATE TABLE IF NOT EXISTS public.child (id INT64, pid INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id)) SET ttl = p.label", Request{})
	if err != nil {
		t.Fatalf("pre-existence CREATE TABLE TTL err = %v, want nil", err)
	}
	if _, ok := b.Statement.(*Nothing); !ok {
		t.Fatalf("pre-existence CREATE TABLE TTL stmt = %T, want *Nothing", b.Statement)
	}
	if !hasPriv(b, authz.PrivCreate, authz.SchemaTarget(pub)) ||
		!hasPriv(b, authz.PrivAlter, authz.SchemaTarget(oth)) ||
		!hasPriv(b, authz.PrivSelect, parentTarget) {
		t.Fatalf("pre-existence CREATE TABLE TTL privileges = %+v, want CREATE(public), ALTER(other), SELECT(other.parent)", b.Privileges)
	}

	// Pre-existence CREATE TABLE with missing link target avoids OBJECT_NOT_FOUND, keeps walking subsequent links, and preserves existence outcomes.
	goneTarget := authz.TableTarget(oth, vn(t, "table", "gone"))
	b, err = bindPriv(t, pc, "CREATE TABLE IF NOT EXISTS public.child (id INT64, pid INT64, LINK p (pid) TO other.gone, PRIMARY KEY (id)) SET ttl = p.id", Request{})
	if err != nil {
		t.Fatalf("IF NOT EXISTS missing TTL link target err = %v, want nil", err)
	}
	if _, ok := b.Statement.(*Nothing); !ok {
		t.Fatalf("IF NOT EXISTS missing TTL link target stmt = %T, want *Nothing", b.Statement)
	}
	if !hasPriv(b, authz.PrivSelect, goneTarget) {
		t.Fatalf("IF NOT EXISTS missing TTL link target privileges = %+v, want SELECT(other.gone)", b.Privileges)
	}

	b, err = bindPriv(t, pc, "CREATE TABLE IF NOT EXISTS public.child (id INT64, mid INT64, pid INT64, LINK m (mid) TO other.gone, LINK p (pid) TO other.parent, PRIMARY KEY (id)) SET ttl = m.x + p.label", Request{})
	if err != nil {
		t.Fatalf("IF NOT EXISTS missing + existing TTL link targets err = %v, want nil", err)
	}
	if _, ok := b.Statement.(*Nothing); !ok {
		t.Fatalf("IF NOT EXISTS missing + existing TTL link targets stmt = %T, want *Nothing", b.Statement)
	}
	if !hasPriv(b, authz.PrivSelect, goneTarget) || !hasPriv(b, authz.PrivSelect, parentTarget) {
		t.Fatalf("IF NOT EXISTS missing + existing TTL link targets privileges = %+v, want SELECT(other.gone) and SELECT(other.parent)", b.Privileges)
	}

	b, err = bindPriv(t, pc, "CREATE TABLE public.child (id INT64, pid INT64, LINK p (pid) TO other.gone, PRIMARY KEY (id)) SET ttl = p.id", Request{})
	if reasonOf(err) != reasons.ObjectAlreadyExists {
		t.Fatalf("existing CREATE TABLE missing TTL link target err = %v, want OBJECT_ALREADY_EXISTS", err)
	}
	if !hasPriv(b, authz.PrivSelect, goneTarget) {
		t.Fatalf("existing CREATE TABLE missing TTL link target privileges = %+v, want SELECT(other.gone)", b.Privileges)
	}

	// Self-referential link in CREATE TABLE avoids OBJECT_NOT_FOUND and records SELECT.
	ndTarget := authz.TableTarget(pub, vn(t, "table", "nd"))
	b, err = bindPriv(t, pc, "CREATE TABLE public.nd (id INT64, pid INT64, LINK p (pid) TO public.nd, PRIMARY KEY (id)) SET ttl = p.id", Request{})
	if reasonOf(err) != reasons.TypeMismatch {
		t.Fatalf("self-link CREATE TABLE TTL err = %v, want TYPE_MISMATCH", err)
	}
	if !hasPriv(b, authz.PrivCreate, authz.SchemaTarget(pub)) || !hasPriv(b, authz.PrivSelect, ndTarget) {
		t.Fatalf("self-link CREATE TABLE TTL privileges = %+v, want CREATE(public), SELECT(public.nd)", b.Privileges)
	}

	// Self-referential link followed by another declared link traverses both targets.
	b, err = bindPriv(t, pc, "CREATE TABLE public.nd2 (id INT64, pid INT64, qid INT64, LINK p (pid) TO public.nd2, LINK q (qid) TO other.parent, PRIMARY KEY (id)) SET ttl = p.q.label", Request{})
	if reasonOf(err) != reasons.TypeMismatch {
		t.Fatalf("chained self-link CREATE TABLE TTL err = %v, want TYPE_MISMATCH", err)
	}
	nd2Target := authz.TableTarget(pub, vn(t, "table", "nd2"))
	if !hasPriv(b, authz.PrivSelect, nd2Target) || !hasPriv(b, authz.PrivSelect, parentTarget) {
		t.Fatalf("chained self-link CREATE TABLE TTL privileges = %+v, want SELECT(public.nd2) and SELECT(other.parent)", b.Privileges)
	}

	// Pre-existence CREATE TABLE with LINK targeting system.* skips that link without aborting later links or failing IF NOT EXISTS.
	b, err = bindPriv(t, pc, "CREATE TABLE IF NOT EXISTS public.child (id INT64, mid INT64, pid INT64, LINK m (mid) TO system.roles, LINK p (pid) TO other.parent, PRIMARY KEY (id)) SET ttl = m.x + p.label", Request{})
	if err != nil {
		t.Fatalf("IF NOT EXISTS system.* TTL link target err = %v, want nil", err)
	}
	if _, ok := b.Statement.(*Nothing); !ok {
		t.Fatalf("IF NOT EXISTS system.* TTL link target stmt = %T, want *Nothing", b.Statement)
	}
	if !hasPriv(b, authz.PrivSelect, parentTarget) {
		t.Fatalf("IF NOT EXISTS system.* TTL link target privileges = %+v, want SELECT(other.parent)", b.Privileges)
	}

	// Non-ObjectNotFound catalog Descriptor errors propagate out of CREATE TABLE TTL binding.
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"plain_error", errors.New("desc boom")},
		{"non_not_found_dberr", dberr.New(reasons.LeaderUnavailable, "catalog unavailable")},
	} {
		t.Run("descriptor_error/"+tc.name, func(t *testing.T) {
			epc, _ := newPrivCatalog(t)
			epc.descErr = map[catalog.ObjectID]error{20: tc.err}
			_, err := bindPriv(t, epc, "CREATE TABLE IF NOT EXISTS public.child (id INT64, pid INT64, LINK p (pid) TO other.parent, PRIMARY KEY (id)) SET ttl = p.label", Request{})
			if !errors.Is(err, tc.err) {
				t.Fatalf("CREATE TABLE TTL with Descriptor error %v got %v, want %v", tc.err, err, tc.err)
			}
		})
	}

	// Invalid quoted target names in CREATE TABLE TTL links never produce INTERNAL errors.
	for _, tc := range []struct {
		name       string
		sql        string
		wantReason reasons.Error
		wantNil    bool
		wantSelect bool
	}{
		{
			name:       "other_bad_missing",
			sql:        `CREATE TABLE IF NOT EXISTS public.child (id INT64, mid INT64, pid INT64, LINK m (mid) TO other."BAD", LINK p (pid) TO other.parent, PRIMARY KEY (id)) SET ttl = m.x + p.label`,
			wantNil:    true,
			wantSelect: true,
		},
		{
			name:       "public_bad_missing",
			sql:        `CREATE TABLE IF NOT EXISTS public.child (id INT64, mid INT64, LINK m (mid) TO public."BAD", PRIMARY KEY (id)) SET ttl = m.x`,
			wantNil:    true,
			wantSelect: false,
		},
		{
			name:       "public_bad_self",
			sql:        `CREATE TABLE IF NOT EXISTS public."BAD" (id INT64, mid INT64, LINK m (mid) TO public."BAD", PRIMARY KEY (id)) SET ttl = m.x`,
			wantReason: reasons.InvalidValue,
			wantSelect: false,
		},
	} {
		t.Run("invalid_quoted_target/"+tc.name, func(t *testing.T) {
			b, err := bindPriv(t, pc, tc.sql, Request{})
			if tc.wantNil {
				if err != nil {
					t.Fatalf("%s: err = %v, want nil", tc.name, err)
				}
				if _, ok := b.Statement.(*Nothing); !ok {
					t.Fatalf("%s: stmt = %T, want *Nothing", tc.name, b.Statement)
				}
			} else if reasonOf(err) != tc.wantReason {
				t.Fatalf("%s: err = %v, want reason %v", tc.name, err, tc.wantReason)
			}
			if tc.wantSelect && !hasPriv(b, authz.PrivSelect, parentTarget) {
				t.Fatalf("%s: missing SELECT(other.parent) in %+v", tc.name, b.Privileges)
			}
		})
	}
}
