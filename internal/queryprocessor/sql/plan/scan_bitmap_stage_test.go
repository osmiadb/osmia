package plan

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

func TestBitmapLowerFoldAndQueryStages(t *testing.T) {
	tbl := keyed(t)
	bt := bind.Table{Scoped: true, Schema: "public", Object: "t"}
	bt.Def = tbl
	bmCols := bitmapColumns(tbl)
	pkKey := pkAndUniqueKeyDefs(tbl)[0]

	// Range merging outside NOT produces one tight RangePred; under NOT,
	// BETWEEN keeps lower and upper bounds separate inside AndPred.
	selMerged := boundOf(t, tbl, "SELECT * FROM t WHERE d >= 10 AND d <= 20", nil).(*bind.Select)
	merged := extractAnd(terms(selMerged.Where), &bt, Place{}, bmCols, true, pkKey, linkMatchOverApprox)
	rp, ok := merged.(*RangePred)
	if !ok || len(rp.Lower) != 1 || len(rp.Upper) != 1 {
		t.Fatalf("merged range = %T (%+v), want single *RangePred with 1 lower and 1 upper bound", merged, merged)
	}
	if hasNonPKBitmapLeaf(merged) != true || !indexInWhere(merged) {
		t.Fatalf("merged predicate flags wrong: hasNonPK=%v indexInWhere=%v", hasNonPKBitmapLeaf(merged), indexInWhere(merged))
	}

	selNotBetween := boundOf(t, tbl, "SELECT * FROM t WHERE NOT (d BETWEEN 10 AND 20)", nil).(*bind.Select)
	notPred, ok := extractBitmapExpr(selNotBetween.Where, &bt, Place{}, bmCols, true, pkKey, linkMatchOverApprox).(*NotPred)
	if !ok {
		t.Fatalf("NOT BETWEEN = %T, want *NotPred", notPred)
	}
	if _, ok := notPred.Child.(*AndPred); !ok {
		t.Fatalf("NOT BETWEEN child = %T, want *AndPred", notPred.Child)
	}

	// Optional isolation: omittable is true only when every top-level term is OPTIONAL.
	selOptOnly := boundOf(t, tbl, "SELECT * FROM t WHERE OPTIONAL (d = $x) AND OPTIONAL (f = $y)", nil).(*bind.Select)
	optPred := extractAnd(terms(selOptOnly.Where), &bt, Place{}, bmCols, true, pkKey, linkMatchOverApprox)
	if !omittable(optPred) {
		t.Fatalf("expected all-OPTIONAL predicate to be omittable: %+v", optPred)
	}

	selMixed := boundOf(t, tbl, "SELECT * FROM t WHERE f = 2 AND OPTIONAL (a = $x)", nil).(*bind.Select)
	mixedPred := extractAnd(terms(selMixed.Where), &bt, Place{}, bmCols, true, pkKey, linkMatchOverApprox)
	if omittable(mixedPred) {
		t.Fatalf("expected mixed required+OPTIONAL predicate not to be omittable: %+v", mixedPred)
	}
	if !keyOnlyInBitmap(mixedPred, false) {
		t.Fatalf("expected OPTIONAL PK leaf to report keyOnlyInBitmap=true: %+v", mixedPred)
	}

	// Required PK + UNIQUE terms combine keys; OPTIONAL key leaf does not count.
	selCombined := boundOf(t, tbl, "SELECT * FROM t WHERE a = 1 AND c = 2 AND f = 3", nil).(*bind.Select)
	combinedPred := extractAnd(terms(selCombined.Where), &bt, Place{}, bmCols, true, pkKey, linkMatchOverApprox)
	if !keysCombined(combinedPred) {
		t.Fatalf("expected PK+UNIQUE AND to report keysCombined=true: %+v", combinedPred)
	}

	// Verify nonNullColumns excludes OPTIONAL terms and includes =, BETWEEN, IS NOT NULL.
	selNN := boundOf(t, tbl, "SELECT * FROM t WHERE d IS NOT NULL AND OPTIONAL (f = $x)", nil).(*bind.Select)
	gotNN := nonNullColumns(terms(selNN.Where), &bt, Place{})
	wantNN := []bool{false, false, false, true, false, false, false}
	if !slices.Equal(gotNN, wantNN) {
		t.Fatalf("nonNullColumns = %v, want %v", gotNN, wantNN)
	}

	// Verify isOptionalExpr distinguishes OptionalForm from CompareForm.
	optTerms := terms(selMixed.Where)
	if isOptionalExpr(optTerms[0]) || !isOptionalExpr(optTerms[1]) {
		t.Fatalf("isOptionalExpr returned (%v, %v), want (false, true)", isOptionalExpr(optTerms[0]), isOptionalExpr(optTerms[1]))
	}
}
