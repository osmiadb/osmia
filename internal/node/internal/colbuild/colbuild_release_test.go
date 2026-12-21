//go:build !osmiatest

package colbuild

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// TestASealOfTheReleaseBuildRunsNoDefectCode confirms sealFill in release
// builds allocates identically to p.Fill.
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
	key, value, err := codec.Prepare(catalog.TableRef{Def: def}).EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(2)})
	if err != nil {
		t.Fatal(err)
	}
	value = codec.PrependRowID(value, 1)
	allocs := func(newFill func(*colproj.Projection) statemachine.RowFill) float64 {
		return testing.AllocsPerRun(100, func() {
			fill := newFill(p)
			r := &colpart.Row{RowID: 1, EncTenant: []byte("a tenant of the seal")}
			if ok, err := fill(r, key, value); !ok || err != nil {
				t.Fatalf("fill returned %t, %v, want true, nil", ok, err)
			}
		})
	}
	build := func(p *colproj.Projection) statemachine.RowFill { return p.Fill }
	if seal, build := allocs(sealFill), allocs(build); seal != build {
		t.Errorf("sealFill allocates %v times, want %v (same as p.Fill)", seal, build)
	}
}
