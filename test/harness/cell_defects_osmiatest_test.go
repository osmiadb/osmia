//go:build osmiatest

package harness

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func cellStep(sql string, params ...history.Value) history.Step {
	return history.Step{SQL: sql, Params: params}
}

func cellCheckViolation(part string) violationKind {
	return violationKind{
		name: "TX-2 from txmodel.CheckCells containing " + part,
		is: func(v history.Violation) bool {
			return v.Invariant == "TX-2" &&
				strings.Contains(v.Message, "the committed entry at LSN") &&
				strings.Contains(v.Message, part)
		},
	}
}

func TestRunFaultsCellKeptOnShrink(t *testing.T) {
	checkDefect(t, testport.DefectCellKeptOnShrink, cellCheckViolation("was not deleted (shrink)"), serverScript(func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
		big := history.BytesValue(bytes.Repeat([]byte("a"), 700))
		small := history.BytesValue(bytes.Repeat([]byte("s"), 64))
		ins := workload.ExecuteTxOp("", p.Marked([]history.Step{
			cellStep("INSERT INTO "+workload.CellTable+" (id, note, big, txt) VALUES ($p1, $p2, $p3, $p4)",
				history.Int64Value(101), history.Int64Value(1), big, history.StringValue("small")),
		})...)
		ins.MinLatestCatalog = true
		shrink := workload.ExecuteTxOp("", p.Marked([]history.Step{
			cellStep("UPDATE "+workload.CellTable+" SET big = $p1 WHERE id = $p2", small, history.Int64Value(101)),
		})...)
		shrink.MinLatestCatalog = true
		return []workload.TxOp{ins, shrink}
	}))
}

func TestRunFaultsCellKeptAfterDropColumn(t *testing.T) {
	checkDefect(t, testport.DefectCellKeptAfterDropColumn, cellCheckViolation("was not deleted (drop_column)"), serverScript(func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
		big := history.BytesValue(bytes.Repeat([]byte("a"), 700))
		ins := workload.ExecuteTxOp("", p.Marked([]history.Step{
			cellStep("INSERT INTO "+workload.CellTable+" (id, note, big, txt) VALUES ($p1, $p2, $p3, $p4)",
				history.Int64Value(101), history.Int64Value(1), big, history.StringValue("small")),
		})...)
		ins.MinLatestCatalog = true
		drop := p.DDLOp([]history.Step{{SQL: "ALTER TABLE " + workload.CellTable + " DROP COLUMN big"}})
		drop.MinLatestCatalog = true
		upd := workload.ExecuteTxOp("", p.Marked([]history.Step{
			cellStep("UPDATE "+workload.CellTable+" SET note = $p1 WHERE id = $p2", history.Int64Value(2), history.Int64Value(101)),
		})...)
		upd.MinLatestCatalog = true
		return []workload.TxOp{ins, drop, upd}
	}))
}

func TestRunFaultsCellComparedByLength(t *testing.T) {
	checkDefect(t, testport.DefectCellComparedByLength, cellCheckViolation("is missing for mark on table_row"), serverScript(func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
		bigA := history.BytesValue(bytes.Repeat([]byte("a"), 700))
		bigB := history.BytesValue(bytes.Repeat([]byte("b"), 700))
		ins := workload.ExecuteTxOp("", p.Marked([]history.Step{
			cellStep("INSERT INTO "+workload.CellTable+" (id, note, big, txt) VALUES ($p1, $p2, $p3, $p4)",
				history.Int64Value(101), history.Int64Value(1), bigA, history.StringValue("small")),
		})...)
		ins.MinLatestCatalog = true
		upd := workload.ExecuteTxOp("", p.Marked([]history.Step{
			cellStep("UPDATE "+workload.CellTable+" SET big = $p1 WHERE id = $p2", bigB, history.Int64Value(101)),
		})...)
		upd.MinLatestCatalog = true
		return []workload.TxOp{ins, upd}
	}))
}

func TestRunFaultsCellLostByBuildAgain(t *testing.T) {
	inner := serverScript(func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
		big := history.BytesValue(bytes.Repeat([]byte("a"), 700))
		alter := p.DDLOp([]history.Step{{SQL: "ALTER TABLE " + workload.CellTable + " ADD COLUMN extra INT64 DEFAULT 1"}})
		alter.MinLatestCatalog = true
		tx := workload.BetweenTxOp("",
			p.Marked([]history.Step{
				cellStep("INSERT INTO "+workload.CellTable+" (id, note, big, txt) VALUES ($p1, $p2, $p3, $p4)",
					history.Int64Value(101), history.Int64Value(1), big, history.StringValue("small")),
			}),
			workload.NewBetweenPlain(alter),
			func([]history.StepResult) ([]history.Step, bool) {
				return nil, false
			},
		)
		tx.MinLatestCatalog = true
		return []workload.TxOp{tx}
	})
	checkDefect(t, testport.DefectCellLostByBuildAgain, cellCheckViolation("is missing for mark on table_row"), func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		res, n, err := inner(ctx, root, s, defects)
		if err != nil {
			return res, n, err
		}
		if res.Scenes[check.SceneAlterRowsBuiltAgain] == 0 {
			return res, n, fmt.Errorf("expected scene %s > 0, got 0 (scenes=%v)", check.SceneAlterRowsBuiltAgain, res.Scenes)
		}
		return res, n, nil
	})
}
