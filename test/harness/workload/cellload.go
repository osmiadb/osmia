package workload

import (
	"bytes"
	"strings"

	"github.com/osmiadb/osmia/test/harness/history"
)

// CellTable holds the fixed external-cell workload table.
const CellTable = "cells_t"

const (
	cellLargeBytes = 700
	cellMidBytes   = 600
	cellSmallBytes = 64
)

// CellCreateSteps returns the DDL statement creating CellTable.
func CellCreateSteps() []history.Step {
	return []history.Step{{
		SQL: "CREATE TABLE " + CellTable + " (id INT64, note INT64, big BYTES, txt STRING, PRIMARY KEY (id))",
	}}
}

// CellPlan returns a fixed sequential workload exercising external row_cell
// writes, untouched kept cells, same-length replacements, shrinks below the
// 512 B small threshold, DROP COLUMN followed by another column update, and
// row deletion. It is a free function so workload.Planner gains no methods.
func CellPlan(p *Planner) []TxOp {
	bigA := history.BytesValue(bytes.Repeat([]byte("a"), cellLargeBytes))
	bigB := history.BytesValue(bytes.Repeat([]byte("b"), cellLargeBytes))
	bigMid := history.BytesValue(bytes.Repeat([]byte("m"), cellMidBytes))
	smallB := history.BytesValue(bytes.Repeat([]byte("s"), cellSmallBytes))
	txtBig := history.StringValue(strings.Repeat("t", cellLargeBytes))
	txtSmall := history.StringValue(strings.Repeat("u", cellSmallBytes))

	ins := ExecuteTxOp("", p.Marked([]history.Step{
		{
			SQL:    "INSERT INTO " + CellTable + " (id, note, big, txt) VALUES ($p1, $p2, $p3, $p4)",
			Params: []history.Value{history.Int64Value(1), history.Int64Value(1), bigA, txtBig},
		},
		{
			SQL:    "INSERT INTO " + CellTable + " (id, note, big, txt) VALUES ($p1, $p2, $p3, $p4)",
			Params: []history.Value{history.Int64Value(2), history.Int64Value(1), smallB, txtSmall},
		},
	})...)
	ins.MinLatestCatalog = true

	keep := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "UPDATE " + CellTable + " SET note = $p1 WHERE id = $p2",
		Params: []history.Value{history.Int64Value(2), history.Int64Value(1)},
	}})...)
	keep.MinLatestCatalog = true

	replaceAndGrow := ExecuteTxOp("", p.Marked([]history.Step{
		{
			SQL:    "UPDATE " + CellTable + " SET big = $p1 WHERE id = $p2",
			Params: []history.Value{bigB, history.Int64Value(1)},
		},
		{
			SQL:    "UPDATE " + CellTable + " SET big = $p1, txt = $p2 WHERE id = $p3",
			Params: []history.Value{bigMid, txtBig, history.Int64Value(2)},
		},
	})...)
	replaceAndGrow.MinLatestCatalog = true

	shrink := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "UPDATE " + CellTable + " SET big = $p1, txt = $p2 WHERE id = $p3",
		Params: []history.Value{smallB, txtSmall, history.Int64Value(1)},
	}})...)
	shrink.MinLatestCatalog = true

	dropCol := p.DDLOp([]history.Step{{SQL: "ALTER TABLE " + CellTable + " DROP COLUMN big"}})
	dropCol.MinLatestCatalog = true

	afterDrop := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "UPDATE " + CellTable + " SET note = $p1 WHERE id = $p2",
		Params: []history.Value{history.Int64Value(3), history.Int64Value(2)},
	}})...)
	afterDrop.MinLatestCatalog = true

	del := ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "DELETE FROM " + CellTable + " WHERE id = $p1",
		Params: []history.Value{history.Int64Value(2)},
	}})...)
	del.MinLatestCatalog = true

	return []TxOp{ins, keep, replaceAndGrow, shrink, dropCol, afterDrop, del}
}
