package codec

import (
	"bytes"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func prepareCellThresholdTable(t *testing.T, id ids.ObjectID, colType types.Type) Table {
	t.Helper()
	def := catalog.NewTable(id)
	pk, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("body", colType); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("t_pkey", []catalog.ColumnID{pk}); err != nil {
		t.Fatal(err)
	}
	return Prepare(catalog.TableRef{Def: def, Name: "public.cell_thr"})
}

func countWalkMarks(t *testing.T, rowValue []byte) int {
	t.Helper()
	var marks int
	if err := rowvalue.WalkMarks(rowValue, func(uint32, rowvalue.Mark) error {
		marks++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return marks
}

// TestCellProducedWithoutSmallThresholds verifies that without small
// thresholds, encoding a 1 MiB value stores it in exactly one row_cell key
// with one matching mark.
func TestCellProducedWithoutSmallThresholds(t *testing.T) {
	testport.SetSmallThresholds(false)

	tbl := prepareCellThresholdTable(t, 120, types.Of(types.Bytes))
	payload := bytes.Repeat([]byte("a"), 1<<20)
	row, err := Encode(tbl, []types.Value{types.Int64Value(1), types.BytesValue(string(payload))})
	if err != nil {
		t.Fatal(err)
	}
	if len(row.Cells()) != 1 {
		t.Fatalf("Encode produced %d row_cell entries without small thresholds, want 1", len(row.Cells()))
	}
	if len(row.Marks()) != 1 {
		t.Fatalf("Encode produced %d row marks without small thresholds, want 1", len(row.Marks()))
	}
	if marks := countWalkMarks(t, row.Value()); marks != 1 {
		t.Fatalf("WalkMarks found %d marks without small thresholds, want 1", marks)
	}
	c := row.Cells()[0]
	if !bytes.Equal(c.Payload, payload) {
		t.Fatalf("row_cell payload len = %d, want %d with matching bytes", len(c.Payload), len(payload))
	}
	if c.Mark.EncodedLength != uint64(len(payload)) || c.Mark != row.Marks()[0].Mark {
		t.Fatalf("row_cell mark = %+v, row mark = %+v, want matching mark with EncodedLength=%d", c.Mark, row.Marks()[0].Mark, len(payload))
	}
}

// TestCellSplitThresholdBoundary verifies the exact 16,383 B vs 16,384 B
// split boundary without small thresholds for both BYTES and STRING columns.
func TestCellSplitThresholdBoundary(t *testing.T) {
	testport.SetSmallThresholds(false)

	const thr = int(CellMinimum)
	if thr != 16<<10 {
		t.Fatalf("CellMinimum = %d, want %d", thr, 16<<10)
	}

	cases := []struct {
		name       string
		tableID    ids.ObjectID
		colType    types.Type
		value      func(size int) types.Value
		wantPrefix bool
	}{
		{
			name:    "bytes",
			tableID: 121,
			colType: types.Of(types.Bytes),
			value: func(size int) types.Value {
				return types.BytesValue(string(bytes.Repeat([]byte("b"), size)))
			},
		},
		{
			name:    "string",
			tableID: 122,
			colType: types.Of(types.String),
			value: func(size int) types.Value {
				return types.StringValue(strings.Repeat("s", size))
			},
			wantPrefix: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := prepareCellThresholdTable(t, tc.tableID, tc.colType)

			below, err := Encode(tbl, []types.Value{types.Int64Value(1), tc.value(thr - 1)})
			if err != nil {
				t.Fatal(err)
			}
			if len(below.Cells()) != 0 || len(below.Marks()) != 0 || countWalkMarks(t, below.Value()) != 0 {
				t.Fatalf("size %d produced cells=%d marks=%d walk=%d, want 0", thr-1, len(below.Cells()), len(below.Marks()), countWalkMarks(t, below.Value()))
			}

			at, err := Encode(tbl, []types.Value{types.Int64Value(2), tc.value(thr)})
			if err != nil {
				t.Fatal(err)
			}
			if len(at.Cells()) != 1 || len(at.Marks()) != 1 || countWalkMarks(t, at.Value()) != 1 {
				t.Fatalf("size %d produced cells=%d marks=%d walk=%d, want 1", thr, len(at.Cells()), len(at.Marks()), countWalkMarks(t, at.Value()))
			}
			m := at.Cells()[0].Mark
			if m.EncodedLength != uint64(thr) || m.HasPrefix != tc.wantPrefix {
				t.Fatalf("size %d mark = %+v, want EncodedLength=%d HasPrefix=%t", thr, m, thr, tc.wantPrefix)
			}
		})
	}
}
