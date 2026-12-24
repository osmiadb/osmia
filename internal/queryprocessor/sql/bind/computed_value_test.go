package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestMaxValueBytesRecordsAllComputedExpressions(t *testing.T) {
	cat := twoTables(t)
	i := types.Int64Value
	uRows := [][]types.Value{
		{i(1), i(10), types.ArrayValue(nil)},
		{i(2), i(20), types.ArrayValue(nil)},
	}
	cases := []struct {
		name string
		sql  string
		row  []types.Value
		want uint64
	}{
		{
			name: "string concat",
			sql:  "SELECT 'abc' || 'defgh' AS v FROM t",
			want: uint64(account.BytesMemorySize(len("abcdefgh"))),
		},
		{
			name: "bytes concat",
			sql:  "SELECT X'0102' || X'030405' AS v FROM t",
			want: uint64(account.BytesMemorySize(5)),
		},
		{
			name: "struct literal",
			sql:  "SELECT STRUCT('hello' AS a, 42 AS b) AS v FROM t",
			want: uint64(account.ValueSlotBytes + account.BytesMemorySize(len("hello")) + account.ValueSlotBytes),
		},
		{
			name: "array literal",
			sql:  "SELECT ARRAY['aa', 'bbbb'] AS v FROM t",
			want: uint64(account.ValueSlotBytes + account.BytesMemorySize(2) + account.BytesMemorySize(4)),
		},
		{
			name: "map literal",
			sql:  "SELECT MAP['k' => 'val'] AS v FROM t",
			want: uint64(account.ValueSlotBytes + account.BytesMemorySize(1) + account.BytesMemorySize(3)),
		},
		{
			name: "cast",
			sql:  "SELECT CAST(123456 AS STRING) AS v FROM t",
			want: uint64(account.BytesMemorySize(len("123456"))),
		},
		{
			name: "map_keys",
			sql:  "SELECT map_keys(CAST($p1 AS Map(STRING, INT64))) AS v FROM t",
			want: uint64(account.ValueSlotBytes + account.BytesMemorySize(2) + account.BytesMemorySize(3)),
		},
		{
			name: "json_set",
			sql:  `SELECT json_set(CAST('{"a":1}' AS JSON), '$.b', 'hello') AS v FROM t`,
			want: uint64(account.BytesMemorySize(len(`{"a":1,"b":"hello"}`))),
		},
		{
			name: "json_array",
			sql:  `SELECT json_array('ab', 'cde') AS v FROM t`,
			// bd.value checks the buffer length before appending the closing ']'.
			want: uint64(account.BytesMemorySize(len(`["ab","cde"`))),
		},
		{
			name: "json_object",
			sql:  `SELECT json_object('k', 'hello') AS v FROM t`,
			// bd.value checks the buffer length before appending the closing '}'.
			want: uint64(account.BytesMemorySize(len(`{"k":"hello"`))),
		},
		{
			name: "struct projection",
			sql:  "SELECT STRUCT('abc' AS a, 'de' AS b).(a, b) AS v FROM t",
			want: uint64(account.ValueSlotBytes + account.BytesMemorySize(3) + account.BytesMemorySize(2)),
		},
		{
			name: "scalar subquery multi-column",
			sql:  "SELECT (SELECT id, ref FROM u WHERE ref = 10) AS v FROM t",
			// oneScan returns full 3-column u rows (id, ref, tags).
			want: uint64(account.ValueSlotBytes + 3*account.ValueSlotBytes),
		},
		{
			name: "array subquery",
			sql:  "SELECT ARRAY(SELECT id FROM u) AS v FROM t",
			want: uint64(account.ValueSlotBytes + 2*account.ValueSlotBytes),
		},
		{
			name: "upper fast path",
			sql:  "SELECT upper('abȺ') AS v FROM t",
			want: uint64(account.BytesMemorySize(len("ABⱥ"))),
		},
		{
			name: "lower fast path",
			sql:  "SELECT lower('ABȺ') AS v FROM t",
			want: uint64(account.BytesMemorySize(len("abⱥ"))),
		},
	}
	mapParam, err := types.MapValue(
		[]types.Value{types.StringValue("aa"), types.StringValue("bbb")},
		[]types.Value{types.Int64Value(1), types.Int64Value(2)},
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sel := selectIn(t, c.sql, cat)
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			env := &Env{Work: acct, Queries: newKeeper(uRows, sel.Subqueries)}
			if c.name == "map_keys" {
				env.Params = []types.Value{mapParam}
			}
			v, err := sel.Items[0].Eval(c.row, env)
			if err != nil {
				t.Fatalf("%s: %v", c.sql, err)
			}
			want := c.want
			if c.name == "upper fast path" || c.name == "lower fast path" {
				want = uint64(account.BytesMemorySize(len(v.AsString())))
			}
			if got := acct.MaxValueBytes(); got != want {
				t.Errorf("%s: MaxValueBytes() = %d, want %d (value=%v)", c.sql, got, want, v)
			}
		})
	}
}

func TestMaxValueBytesRecordsLinkProjection(t *testing.T) {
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
	parsed, perr := syntax.Parse(`CROSS TENANT SELECT o.org.(id, name) AS v FROM orders AS o`)
	if perr != nil {
		t.Fatalf("parse: %v", perr)
	}
	bound, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Query: true, ReadOnly: true})
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	sel := bound.Statement.(*Select)
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	q := &stubPathQueries{
		paths: sel.Paths,
		rows:  map[string]map[string][]types.Value{"orgs": {"10": {types.StringValue("acme"), types.Int64Value(10), types.StringValue("AcmeCorp")}}},
	}
	env := &Env{Work: acct, Queries: q}
	row := []types.Value{types.StringValue("acme"), types.Int64Value(1), types.Int64Value(10)}
	if _, err := sel.Items[0].Eval(row, env); err != nil {
		t.Fatalf("eval: %v", err)
	}
	want := uint64(account.ValueSlotBytes + account.ValueSlotBytes + account.BytesMemorySize(len("AcmeCorp")))
	if got := acct.MaxValueBytes(); got != want {
		t.Errorf("link projection MaxValueBytes() = %d, want %d", got, want)
	}
}
