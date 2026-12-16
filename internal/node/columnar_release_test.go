//go:build !osmiatest

package node

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// TestASealOfTheReleaseBuildRunsNoDefectCode makes the fill of a seal and
// the fill of a build of the same table, and fills a row of a tenant with
// each. The release build has no defect switch, so the seal keeps no count
// and no copy of the tenant: it allocates as much as the build.
func TestASealOfTheReleaseBuildRunsNoDefectCode(t *testing.T) {
	def := &catalog.Table{
		ID: 31,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "v", Type: types.Of(types.Int64)},
		},
		PrimaryKey:  catalog.PrimaryKey{Name: "t_pkey", Columns: []catalog.ColumnID{1}},
		MaxColumnID: 2,
	}
	cols, pos := projected(def)
	allocs := func(newFill func(*catalog.Table, []columnar.Column, []int) statemachine.RowFill) float64 {
		return testing.AllocsPerRun(100, func() {
			fill := newFill(def, cols, pos)
			r := &columnar.Row{RowID: 1, EncTenant: []byte("a tenant of the seal")}
			_, _ = fill(r, nil, nil)
		})
	}
	if seal, build := allocs(sealFill), allocs(rowFill); seal != build {
		t.Errorf("the fill of a seal and a row allocates %v times, want %v, as the fill of a build", seal, build)
	}
}
