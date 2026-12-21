package check

import (
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// The tenants of tenantRequests.
const (
	tenantA = "tenant-a"
	tenantB = "tenant-b"
)

func TestSameDefinitionComparesTheTenantColumn(t *testing.T) {
	parse := func(sql string) *syntax.CreateTable {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement.(*syntax.CreateTable)
	}
	withTenant := parse(workload.CreateData("tn0", false))
	without := parse(workload.CreateData("t0", false))
	table := func(tenant bool) *catalog.Table {
		cols := []catalog.Column{
			{ID: 1, Name: "g", Type: types.NominalOf(types.NominalTarget{ID: 900, Schema: catalog.PublicName, Name: "h_tenant", IsTenant: true}, types.Of(types.String))},
			{ID: 2, Name: "k", Type: types.Of(types.Int64)},
			{ID: 3, Name: "w", Type: types.Of(types.String)},
			{ID: 4, Name: "b", Type: typestest.Nullable(types.Of(types.Bool))},
			{ID: 5, Name: "n", Type: types.Of(types.Int64)},
		}
		t := &catalog.Table{ID: 9, ColumnSchema: catalog.ColumnSchema{Columns: cols, MaxColumnID: 5}, PrimaryKey: catalog.PrimaryKey{Columns: []catalog.ColumnID{2}}}
		if tenant {
			t.TenantColumn, t.TenantType = 1, 900
		} else {
			t.Columns = cols[1:]
			t.PrimaryKey.Columns = []catalog.ColumnID{2}
		}
		return t
	}
	sameDefinition := func(s *syntax.CreateTable, t *catalog.Table) error {
		return txmodel.SameDefinitionWith(s, nil, t, testTenantType, sameRules)
	}
	if err := sameDefinition(withTenant, table(true)); err != nil {
		t.Errorf("sameDefinition of a table with the tenant column of its statement: %v", err)
	}
	if err := sameDefinition(without, table(false)); err != nil {
		t.Errorf("sameDefinition of a table without a tenant column: %v", err)
	}
	noTenant := table(true)
	noTenant.TenantColumn = 0
	if err := sameDefinition(withTenant, noTenant); err == nil || !strings.Contains(err.Error(), `the tenant column is "" in the descriptor, and "g" in the statement`) {
		t.Errorf("sameDefinition of a table without the tenant column of its statement returned %v", err)
	}
}

// testTenantType resolves h_tenant, the tenant type of the loads, as the
// tenant type with the object ID 900.
func testTenantType(name string) (*catalog.NominalType, bool) {
	if name != "h_tenant" {
		return nil, false
	}
	return &catalog.NominalType{ID: 900, Base: types.Of(types.String), IsTenant: true}, true
}
