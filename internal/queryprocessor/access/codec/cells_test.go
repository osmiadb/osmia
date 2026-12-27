package codec

import (
	"bytes"
	"testing"

	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// TestNoCellWithoutSmallThresholds verifies that without small thresholds,
// encoding a 1 MiB value keeps it inline and produces no row_cell marks.
func TestNoCellWithoutSmallThresholds(t *testing.T) {
	testport.SetSmallThresholds(false)

	def := catalog.NewTable(120)
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("body", types.Of(types.Bytes)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	tbl := Prepare(catalog.TableRef{Def: def, Name: "public.no_cell"})
	big := types.BytesValue(string(bytes.Repeat([]byte("a"), 1<<20)))
	row, err := Encode(tbl, []types.Value{types.Int64Value(1), big})
	if err != nil {
		t.Fatal(err)
	}
	if len(row.Cells()) != 0 {
		t.Fatalf("Encode produced %d row_cell entries without small thresholds, want 0", len(row.Cells()))
	}
	if len(row.Marks()) != 0 {
		t.Fatalf("Encode produced %d row marks without small thresholds, want 0", len(row.Marks()))
	}
	var marks int
	if err := rowvalue.WalkMarks(row.Value(), func(uint32, rowvalue.Mark) error {
		marks++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if marks != 0 {
		t.Fatalf("WalkMarks found %d marks without small thresholds, want 0", marks)
	}
}
