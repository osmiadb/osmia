package plan

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

func TestExistsFormIsNeverPushedDownDirectly(t *testing.T) {
	tbl := keyed(t)
	bmCols := bitmapColumns(tbl)
	pkKey := pkAndUniqueKeyDefs(tbl)[0]
	bt := bind.Table{Scoped: true, Schema: "public", Object: "t"}
	bt.Def = tbl

	// Semi-join EXISTS: top-level AND creates SemiJoinPred, while
	// extractBitmapExpr on ExistsForm itself returns nil.
	semiBound := boundOf(t, tbl, "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.a = t.a)", nil).(*bind.Select)
	if _, ok := semiBound.Where.Form().(bind.ExistsForm); !ok {
		t.Fatalf("expected ExistsForm, got %T", semiBound.Where.Form())
	}
	if pred := extractBitmapExpr(semiBound.Where, &bt, Place{}, bmCols, true, pkKey, linkMatchOverApprox); pred != nil {
		t.Fatalf("extractBitmapExpr pushed down ExistsForm directly: %#v", pred)
	}
	semiPlan := Build(semiBound).(*Select)
	if len(Scans(semiPlan)[0].Semis) != 1 {
		t.Fatalf("expected 1 SemiJoin on scan, got %d", len(Scans(semiPlan)[0].Semis))
	}

	// Non-semi-join EXISTS (inside OR): neither SemiJoin nor bitmap pushdown occurs.
	orBound := boundOf(t, tbl, "SELECT * FROM t WHERE d = 1 OR EXISTS (SELECT 1 FROM t AS u WHERE u.a = t.a)", nil).(*bind.Select)
	orPlan := Build(orBound).(*Select)
	scan := Scans(orPlan)[0]
	if scan.Bitmap != nil {
		t.Fatalf("expected no bitmap pushdown for OR with EXISTS, got %#v", scan.Bitmap)
	}
	if len(scan.Semis) != 0 {
		t.Fatalf("expected no SemiJoin for OR with EXISTS, got %d", len(scan.Semis))
	}
}
