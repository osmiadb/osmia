//go:build !osmiatest

package node

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// TestASealOfTheReleaseBuildRunsNoDefectCode makes the fill of a seal and
// the fill of a build of the same table, and fills a row of a tenant with
// each. The release build has no defect switch, so the seal keeps no count
// and no copy of the tenant: it allocates as much as the build. The row
// decodes, so that no error is made: the race detector drops items of the
// pools of package fmt at random, so the allocations of an error vary.
func TestASealOfTheReleaseBuildRunsNoDefectCode(t *testing.T) {
	def := &catalog.Table{
		ID: 31,
		ColumnSchema: catalog.ColumnSchema{
			Columns: []catalog.Column{
				{ID: 1, Name: "id", Type: types.Of(types.Int64)},
				{ID: 2, Name: "v", Type: types.Of(types.Int64)},
			},
			MaxColumnID: 2,
		},
		PrimaryKey: catalog.PrimaryKey{Name: "t_pkey", Columns: []catalog.ColumnID{1}},
	}
	p := colproj.New(def)
	key, value, err := access.Prepare(catalog.TableRef{Def: def}).EncodeRowWithID([]types.Value{types.Int64Value(1), types.Int64Value(2)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	allocs := func(newFill func(*colproj.Projection) statemachine.RowFill) float64 {
		return testing.AllocsPerRun(100, func() {
			fill := newFill(p)
			r := &colpart.Row{RowID: 1, EncTenant: []byte("a tenant of the seal")}
			if ok, err := fill(r, key, value); !ok || err != nil {
				t.Fatalf("the fill of the row returned %t, %v, want true and no error", ok, err)
			}
		})
	}
	build := func(p *colproj.Projection) statemachine.RowFill { return p.Fill }
	if seal, build := allocs(sealFill), allocs(build); seal != build {
		t.Errorf("the fill of a seal and a row allocates %v times, want %v, as the fill of a build", seal, build)
	}
}
