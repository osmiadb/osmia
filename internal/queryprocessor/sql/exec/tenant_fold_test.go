package exec

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// foldOf returns the TenantFold of the scan of the table t (tn, a tenant
// column over STRING, a INT64, PRIMARY KEY (a)) by the SELECT with the
// condition where, in the tenant x.
func foldOf(t *testing.T, where string) *plan.TenantFold {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{{Name: "tn", Type: typestest.Tenant(types.Of(types.String))}, {Name: "a", Type: types.Of(types.Int64)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TenantColumn, tbl.TenantType = 1, typestest.TenantTypeID
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse("SELECT * FROM t WHERE " + where)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{Scope: bind.ScopeOf(tenantKey(t, "x"))})
	if err != nil {
		t.Fatal(err)
	}
	f := plan.Scans(plan.Build(s.Statement))[0].Fold
	if f == nil {
		t.Fatalf("the scan of %s settles nothing for a tenant", where)
	}
	return f
}

func tenantKey(t *testing.T, id string) tenant.Key {
	t.Helper()
	k, err := tenant.Parse(typestest.TenantTypeID, id, "the tenant")
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// A tenant whose terms of WHERE that are constant within it hold is read. A
// term that is FALSE or NULL skips the tenant. A term whose evaluation
// fails before a term that is FALSE or NULL leaves the tenant to the
// evaluation of WHERE on each of its rows, which fails only when the tenant
// has a row: the cache does not fail. The terms are evaluated in the order
// of WHERE, so a term that is FALSE before a term that fails skips the
// tenant. The row of the cache holds the tenant ID in the tenant column.
func TestTheTermsOfATenantSettleItsVerdict(t *testing.T) {
	const (
		isX      = "CAST(tn AS STRING) = 'x'"
		isNull   = "CAST(NULLIF(tn, tn) AS STRING) = 'x'"
		byLength = "1 / (char_length(CAST(tn AS STRING)) - 1) > 0"
		isAB     = "CAST(tn AS STRING) = 'ab'"
	)
	for _, c := range []struct {
		where  string
		tenant string
		want   TenantVerdict
	}{
		{isX, "x", TenantScan},
		{isX, "y", TenantSkip},
		{isNull, "x", TenantSkip},
		{byLength + " AND " + isAB, "x", TenantUnsettled},
		{byLength + " AND " + isAB, "ab", TenantScan},
		{byLength + " AND " + isX, "ab", TenantSkip},
		{isAB + " AND " + byLength, "x", TenantSkip},
	} {
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		f := foldOf(t, c.where)
		cache := NewTenantConstCache(f, types.String, nil, &bind.Env{Work: acct}, acct)
		got, err := cache.Settle(tenantKey(t, c.tenant))
		if err != nil || got != c.want {
			t.Errorf("%s in the tenant %s = %v, %v; want %v", c.where, c.tenant, got, err, c.want)
		}
		if v := cache.Row()[f.Offset+f.TenantPos]; v.AsString() != c.tenant {
			t.Errorf("%s: the row of the cache holds %v in the tenant column, want %s", c.where, v, c.tenant)
		}
		if again, err := cache.Settle(tenantKey(t, c.tenant)); err != nil || again != got {
			t.Errorf("%s: a second Settle of the tenant %s = %v, %v; want %v", c.where, c.tenant, again, err, got)
		}
	}
}
