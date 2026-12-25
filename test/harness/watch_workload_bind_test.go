package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func newWatchBindCatalog(t *testing.T) m33BindCatalog {
	t.Helper()
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)
	byt := types.Of(types.Bytes)
	tagsType, err := types.ArrayOf(str)
	if err != nil {
		t.Fatal(err)
	}
	tnCol := typestest.Tenant(str)

	makeTable := func(id catalog.ObjectID, shared bool, cols ...catalog.Column) *catalog.Table {
		tbl := &catalog.Table{
			ID:              id,
			KeyVersion:      catalog.KeyVersion1,
			MaxColumnID:     catalog.ColumnID(len(cols)),
			MaxConstraintID: 1,
			Shared:          shared,
			Columns:         cols,
			PrimaryKey:      catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
		}
		if !shared {
			for _, c := range cols {
				if c.Name == "tn" {
					tbl.TenantColumn = c.ID
					tbl.TenantType = typestest.TenantTypeID
					tbl.PrimaryKey.Columns = []catalog.ColumnID{2}
				}
			}
		}
		return tbl
	}

	plans := makeTable(301, true,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "lim", Type: i64},
	)
	globalTbl := makeTable(302, false,
		catalog.Column{ID: 1, Name: "id", Type: i64},
		catalog.Column{ID: 2, Name: "val", Type: i64},
	)
	tiers := makeTable(303, false,
		catalog.Column{ID: 1, Name: "tn", Type: tnCol},
		catalog.Column{ID: 2, Name: "id", Type: i64},
		catalog.Column{ID: 3, Name: "name", Type: str},
	)
	customers := makeTable(304, false,
		catalog.Column{ID: 1, Name: "tn", Type: tnCol},
		catalog.Column{ID: 2, Name: "id", Type: i64},
		catalog.Column{ID: 3, Name: "tier_id", Type: i64},
	)
	tierLink := catalog.NewLink(mustValidName(t, "tier"), []catalog.ColumnID{3}, tiers.ID, mustValidName(t, "public"), mustValidName(t, "w_tiers"), false, 0)
	tierLink.ID = 1
	customers.Links = []catalog.Link{tierLink}
	customers.MaxLinkID = 1

	orders := makeTable(305, false,
		catalog.Column{ID: 1, Name: "tn", Type: tnCol},
		catalog.Column{ID: 2, Name: "id", Type: i64},
		catalog.Column{ID: 3, Name: "customer_id", Type: i64},
	)
	custLink := catalog.NewLink(mustValidName(t, "customer"), []catalog.ColumnID{3}, customers.ID, mustValidName(t, "public"), mustValidName(t, "w_customers"), false, 0)
	custLink.ID = 1
	orders.Links = []catalog.Link{custLink}
	orders.MaxLinkID = 1

	items := makeTable(306, false,
		catalog.Column{ID: 1, Name: "tn", Type: tnCol},
		catalog.Column{ID: 2, Name: "id", Type: i64},
		catalog.Column{ID: 3, Name: "qty", Type: i64},
		catalog.Column{ID: 4, Name: "plan_id", Type: i64},
		catalog.Column{ID: 5, Name: "tags", Type: tagsType},
	)
	planLink := catalog.NewLink(mustValidName(t, "plan"), []catalog.ColumnID{4}, plans.ID, mustValidName(t, "public"), mustValidName(t, "w_plans"), false, 0)
	planLink.ID = 1
	items.Links = []catalog.Link{planLink}
	items.MaxLinkID = 1

	st := catalog.NewStream(307)
	if _, err := st.Schema.AddColumn("tn", tnCol); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Schema.AddColumn("type", str); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Schema.AddColumn("payload", byt); err != nil {
		t.Fatal(err)
	}
	st.Schema.TenantColumn = 1
	st.Schema.TenantType = typestest.TenantTypeID

	cons := catalog.NewConsumer(st.ID, catalog.PublicName, "w_events")
	cons.ID = 308
	cons.Start = catalog.StartEarliest{}
	cons.MaxInflight = opt.Some[uint64](8)
	cons.AckWait = 30_000_000
	cons.MaxDeliver = 3
	cons.RetryDelayMin = 1_000_000
	cons.RetryDelayMax = 2_000_000

	return m33BindCatalog{
		names: map[string]catalog.NameTarget{
			"w_plans":     {Kind: catalog.KindTable, ID: plans.ID},
			"w_global":    {Kind: catalog.KindTable, ID: globalTbl.ID},
			"w_tiers":     {Kind: catalog.KindTable, ID: tiers.ID},
			"w_customers": {Kind: catalog.KindTable, ID: customers.ID},
			"w_orders":    {Kind: catalog.KindTable, ID: orders.ID},
			"w_items":     {Kind: catalog.KindTable, ID: items.ID},
			"w_events":    {Kind: catalog.KindStream, ID: st.ID},
			"w_consumer":  {Kind: catalog.KindConsumer, ID: cons.ID},
		},
		descs: map[catalog.ObjectID]catalog.Descriptor{
			plans.ID:     plans,
			globalTbl.ID: globalTbl,
			tiers.ID:     tiers,
			customers.ID: customers,
			orders.ID:    orders,
			items.ID:     items,
			st.ID:        st,
			cons.ID:      cons,
		},
	}
}

func mustValidName(t *testing.T, s string) types.ValidName {
	t.Helper()
	n, err := types.ParseName("object", s)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func watchParamMap(t *testing.T, vals []history.Value) queryprocessor.ParamMap {
	t.Helper()
	if len(vals) == 0 {
		return nil
	}
	out := make(queryprocessor.ParamMap, len(vals))
	for i, v := range vals {
		name := "p" + string(rune('1'+i))
		switch {
		case v.Int64 != nil:
			out[name] = queryprocessor.ParamSlot{State: bind.ParamValue, Value: types.Int64Value(*v.Int64)}
		case v.String != nil:
			out[name] = queryprocessor.ParamSlot{State: bind.ParamValue, Value: types.StringValue(*v.String)}
		default:
			t.Fatalf("unsupported watch load param %+v", v)
		}
	}
	return out
}

func TestWatchWorkloadBind(t *testing.T) {
	cat := newWatchBindCatalog(t)
	bc := bind.Catalog{Uses: cat, Reads: cat}
	specs := workload.NewWatchLoad(workload.WatchLoadConfig{
		Seed:       42,
		TenantType: "h_tenant",
		Tenants:    []string{"t0", "t1"},
	})
	if len(specs) != 16 {
		t.Fatalf("len(specs) = %d, want 16", len(specs))
	}
	for i, spec := range specs {
		p, err := syntax.Parse(spec.SQL)
		if err != nil {
			t.Fatalf("spec %d (%s) parse %q: %v", i, spec.Tag, spec.SQL, err)
		}
		var tn tenant.Key
		if tid, has := spec.Tenant.Get(); has {
			var terr error
			tn, terr = tenant.Parse(typestest.TenantTypeID, tid, "tenant")
			if terr != nil {
				t.Fatalf("spec %d tenant.Parse(%q): %v", i, tid, terr)
			}
		}
		if spec.Kind == workload.WatchSpecKillWatch {
			kw, ok := p.Statement.(*syntax.KillWatch)
			if !ok {
				t.Fatalf("spec %d (%s) parsed as %T, want *syntax.KillWatch", i, spec.Tag, p.Statement)
			}
			if _, _, err := bind.BindKillUUID(p, kw.ID, "KILL WATCH"); err != nil {
				t.Fatalf("spec %d BindKillUUID(%q): %v", i, spec.SQL, err)
			}
			continue
		}
		var pageSize uint32
		if ps, ok := spec.PageSize.Get(); ok {
			pageSize = ps
		}
		var pageToken string
		if pt, ok := spec.PageToken.Get(); ok {
			pageToken = pt
		}
		params := watchParamMap(t, spec.Params)
		if err := queryprocessor.ValidateWatchRequest(tn, spec.SQL, params, pageSize, pageToken); err != nil {
			t.Fatalf("spec %d (%s) ValidateWatchRequest(%q) failed: %v", i, spec.Tag, spec.SQL, err)
		}
		bound, berr := bind.Bind(p, bc, bind.Request{
			Scope:     bind.ScopeOf(tn),
			Query:     true,
			ReadOnly:  true,
			Paginated: pageSize > 0,
		})
		if berr != nil {
			t.Fatalf("spec %d (%s) bind.Bind(%q) failed: %v", i, spec.Tag, spec.SQL, berr)
		}
		if err := bound.Watchability.Err(); err != nil {
			t.Fatalf("spec %d (%s) Watchability rejected %q: %v", i, spec.Tag, spec.SQL, err)
		}
		for _, ddl := range spec.DDLSteps {
			if _, derr := syntax.Parse(ddl); derr != nil {
				t.Fatalf("spec %d (%s) DDL parse %q: %v", i, spec.Tag, ddl, derr)
			}
		}
	}
}
