package colproj_test

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/colproj"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestProjectionExcludesNonPublicColumns(t *testing.T) {
	def := table(t, 12, types.Of(types.Int64), types.Of(types.Int64), types.Of(types.String))
	def.Columns[1].Stage = catalog.StageDeleteOnly
	def.Columns[2].Stage = catalog.StageWriteOnly
	got := colproj.New(def).Columns()
	want := []colpart.Column{
		{ID: 1, Kind: colpart.KindInt64},
		{ID: 4, Kind: colpart.KindString},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Columns() = %v, want %v (only StagePublic)", got, want)
	}
}
