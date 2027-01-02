package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type eventReadCat struct {
	global *catalog.Event
	ten    *catalog.Event
}

func newEventReadCat() eventReadCat {
	g := catalog.NewEvent(50)
	g.Columns = []catalog.Column{{ID: 1, Name: "payload", Type: types.Of(types.String), Stage: catalog.StagePublic}}
	g.MaxColumnID = 1

	te := catalog.NewEvent(51)
	te.Columns = []catalog.Column{
		{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String)), Stage: catalog.StagePublic},
		{ID: 2, Name: "payload", Type: types.Of(types.String), Stage: catalog.StagePublic},
	}
	te.MaxColumnID = 2
	te.TenantKey = opt.Some(catalog.TenantKeySpec{Column: 1, Type: typestest.TenantTypeID})
	return eventReadCat{global: g, ten: te}
}

func (c eventReadCat) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "gev":
		return c.global.Object(), true, nil
	case ns == catalog.PublicID && name == "tev":
		return c.ten.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c eventReadCat) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	switch id {
	case c.global.ID:
		return c.global, true, nil
	case c.ten.ID:
		return c.ten, true, nil
	}
	return nil, false, nil
}

func TestFromEventBindingPrivilegesAndRejections(t *testing.T) {
	cat := newEventReadCat()
	tn, err := tenant.Parse(typestest.TenantTypeID, "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	bindSQL := func(sql string, req Request) (Bound, error) {
		t.Helper()
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		return Bind(p, Catalog{Uses: cat, Reads: cat}, req)
	}

	// Single-partition SELECT * returns 5 system columns + declared columns.
	res, err := bindSQL("SELECT * FROM gev", Request{Query: true})
	if err != nil {
		t.Fatalf("SELECT * FROM gev: %v", err)
	}
	sel := res.Statement.(*Select)
	if len(sel.Columns) != 6 || sel.Columns[0].Name != "_event_id" || sel.Columns[1].Name != "_seq" ||
		sel.Columns[2].Name != "_emitted_at" || sel.Columns[3].Name != "_headers" ||
		sel.Columns[4].Name != "_caused_by" || sel.Columns[5].Name != "payload" {
		t.Fatalf("columns = %+v", sel.Columns)
	}
	pub, err := types.ParseName("schema", catalog.PublicName)
	if err != nil {
		t.Fatal(err)
	}
	gevName, err := types.ParseName("event", "gev")
	if err != nil {
		t.Fatal(err)
	}
	tevName, err := types.ParseName("event", "tev")
	if err != nil {
		t.Fatal(err)
	}
	wantGev := []authz.RequiredPrivilege{
		{Privilege: authz.PrivSelect, Target: authz.EventTarget(pub, gevName)},
	}
	if len(res.Privileges) != 1 || res.Privileges[0] != wantGev[0] {
		t.Fatalf("privileges = %+v, want %+v", res.Privileges, wantGev)
	}

	// CROSS TENANT on tenant EVENT requires PrivSelect on the EVENT target and
	// PrivCrossTenantSelect on the tenant type.
	crossRes, err := bindSQL("CROSS TENANT SELECT * FROM tev", Request{Query: true})
	if err != nil {
		t.Fatalf("CROSS TENANT SELECT * FROM tev: %v", err)
	}
	wantCross := []authz.RequiredPrivilege{
		{Privilege: authz.PrivSelect, Target: authz.EventTarget(pub, tevName)},
		{Privilege: authz.PrivCrossTenantSelect, Target: authz.TenantTypeTarget(typestest.TenantTypeID)},
	}
	for _, w := range wantCross {
		found := false
		for _, g := range crossRes.Privileges {
			if g == w {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("cross privileges = %+v, missing %+v", crossRes.Privileges, w)
		}
	}
	if len(crossRes.Privileges) != len(wantCross) {
		t.Fatalf("cross privileges = %+v, want exact %+v", crossRes.Privileges, wantCross)
	}
	if _, err := bindSQL("CROSS TENANT EXCLUDING FENCED SELECT * FROM tev", Request{Query: true}); err != nil {
		t.Fatalf("CROSS TENANT EXCLUDING FENCED: %v", err)
	}

	// Scope mismatches fail with INVALID_REQUEST.
	for _, tc := range []struct {
		sql string
		req Request
	}{
		{"SELECT * FROM tev", Request{Query: true}},
		{"SELECT * FROM gev", Request{Scope: ScopeOf(tn), Query: true}},
		{"CROSS TENANT SELECT * FROM gev", Request{Query: true}},
	} {
		if _, err := bindSQL(tc.sql, tc.req); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("%q reason = %v, want INVALID_REQUEST", tc.sql, reasonOf(err))
		}
	}

	// Stream/Queue/Consumer table functions reject EVENT with INVALID_REQUEST.
	for _, fn := range []string{"scheduled_events(gev)", "dead_letters(gev)", "unsettled_events(gev)"} {
		if _, err := bindSQL("SELECT * FROM "+fn, Request{Query: true}); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("%s reason = %v, want INVALID_REQUEST", fn, reasonOf(err))
		}
	}

	// Watch accepts SELECT on EVENT with deterministic unique key ordering.
	wRes, err := bindSQL("SELECT _seq, payload FROM tev ORDER BY _seq", Request{Scope: ScopeOf(tn), Query: true})
	if err != nil {
		t.Fatalf("bind Watch SELECT from tev: %v", err)
	}
	if !wRes.Watchability.Match(WatchabilityCases[bool]{
		Watchable:    func() bool { return true },
		NotWatchable: func(int, dberr.Msg) bool { return false },
	}) {
		t.Errorf("SELECT _seq, payload FROM tev ORDER BY _seq should be watchable, got %+v", wRes.Watchability)
	}
	// Paginated SELECT completes ORDER BY with _seq.
	pagRes, err := bindSQL("SELECT payload FROM tev ORDER BY tn DESC", Request{Scope: ScopeOf(tn), Query: true, Paginated: true})
	if err != nil {
		t.Fatalf("paginated SELECT from tev: %v", err)
	}
	if len(pagRes.Statement.(*Select).Order) != 2 {
		t.Fatalf("paginated order = %+v, want [tn DESC, _seq DESC]", pagRes.Statement.(*Select).Order)
	}
}
