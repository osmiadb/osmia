package plan

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestCanonicalOrderStrategyAndPaginationContract(t *testing.T) {
	tbl := uniques(t)
	bt := bind.Table{Scoped: true, Schema: "public", Object: "t"}
	bt.Def = tbl
	bmCols := bitmapColumns(tbl)

	// orderOnly bails out on a PK prefix so Priority 3c handles it directly
	// even when a UNIQUE constraint mirrors the PK column, whereas
	// orderWithWhere chooses keyBitmapOrder on PRIMARY KEY.
	pkMirror := catalog.NewTable(50)
	if _, err := pkMirror.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := pkMirror.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := pkMirror.AddUnique("uq_id", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	btMirror := bind.Table{Scoped: true, Schema: "public", Object: "t"}
	btMirror.Def = pkMirror
	selPKMirror := boundOf(t, pkMirror, "SELECT * FROM t ORDER BY id DESC", nil).(*bind.Select)
	if isOrderedChoice(planBitmapOrder(orderRequest{table: &btMirror, at: Place{}, order: selPKMirror.Order, bmCols: nil, nonNull: nil, mode: orderPaginated}, orderOnly)) {
		t.Fatal("orderOnly should defer PK order to Priority 3c even when a UNIQUE constraint covers the PK")
	}

	selPK := boundOf(t, tbl, "SELECT * FROM t ORDER BY id DESC", nil).(*bind.Select)
	pkReq := orderRequest{table: &bt, at: Place{}, order: selPK.Order, bmCols: bmCols, nonNull: nil, mode: orderPaginated}
	if isOrderedChoice(planBitmapOrder(pkReq, orderOnly)) {
		t.Fatal("orderOnly should defer PK order to Priority 3c full PK scan")
	}
	wherePKChoice := planBitmapOrder(pkReq, orderWithWhere)
	if usesBitmapIndex(wherePKChoice) {
		t.Fatal("PK keyBitmapOrder must not report usesBitmapIndex=true")
	}
	if !matchBitmapOrderChoice(wherePKChoice, bitmapOrderChoiceCases[bool]{
		None:      func(noBitmapOrder) bool { return false },
		Index:     func(indexBitmapOrder) bool { return false },
		CrossLink: func(crossLinkBitmapOrder) bool { return false },
		Key:       func(k keyBitmapOrder) bool { return k.key == catalog.PKKey() && k.desc },
	}) {
		t.Fatalf("orderWithWhere PK choice = %#v, want descending PK keyBitmapOrder", wherePKChoice)
	}

	// Verify applyBitmapOrder populates OrderByKey and matchScanOrder classifies
	// paginated descending OrderByKey as ReverseKeyOrder while regular mode
	// classifies it as ForwardKeyOrder.
	var bp BitmapPlan
	applyBitmapOrder(&bp, wherePKChoice)
	scan := &Scan{Table: bt, Bitmap: &bp}
	if got := matchScanOrder(selPK.Order, scan, orderPaginated); got != ReverseKeyOrder {
		t.Fatalf("paginated matchScanOrder = %v, want ReverseKeyOrder", got)
	}
	if got := matchScanOrder(selPK.Order, scan, orderRegular); got != ForwardKeyOrder {
		t.Fatalf("regular matchScanOrder = %v, want ForwardKeyOrder", got)
	}

	// Verify indexBitmapOrder reports usesBitmapIndex=true and handles
	// regular vs paginated tail PK requirements identically.
	selIdx := boundOf(t, tbl, "SELECT * FROM t ORDER BY w DESC", nil).(*bind.Select)
	idxChoice := planBitmapOrder(orderRequest{table: &bt, at: Place{}, order: selIdx.Order, bmCols: bmCols, nonNull: nil, mode: orderRegular}, orderOnly)
	if !usesBitmapIndex(idxChoice) || !isOrderedChoice(idxChoice) {
		t.Fatalf("indexBitmapOrder flags wrong: usesBM=%v ordered=%v", usesBitmapIndex(idxChoice), isOrderedChoice(idxChoice))
	}
	if _, ok := matchOrderTailPK(nil, true, tbl, Place{}, orderRegular); !ok {
		t.Fatal("matchOrderTailPK rejected empty tail in orderRegular mode")
	}
	if _, ok := matchOrderTailPK(nil, true, tbl, Place{}, orderPaginated); ok {
		t.Fatal("matchOrderTailPK accepted empty tail in orderPaginated mode with 1-col PK")
	}

	// Verify uniqueKeyOrder requires nonNull proof for nullable UNIQUE columns
	// and rejects trailing non-key columns.
	parsed, perr := syntax.Parse("SELECT * FROM t WHERE u2 IS NOT NULL ORDER BY u2 DESC, id ASC")
	if perr != nil {
		t.Fatal(perr)
	}
	cat := oneTable{t: tbl}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Paginated: true})
	if err != nil {
		t.Fatal(err)
	}
	selUQ := bound.Statement.(*bind.Select)
	if _, _, ok := uniqueKeyOrder(&bt, selUQ.Order, Place{}, make([]bool, len(tbl.Columns))); ok {
		t.Fatal("uniqueKeyOrder accepted nullable UNIQUE column without nonNull proof")
	}
	nn := nonNullColumns(terms(selUQ.Where), &bt, Place{})
	if key, desc, ok := uniqueKeyOrder(&bt, selUQ.Order, Place{}, nn); !ok || key.Kind() != catalog.UniqueKeyKind || !desc {
		t.Fatalf("uniqueKeyOrder with nonNull proof = (%v, %v, %v), want (UNIQUE, true, true)", key, desc, ok)
	}
}
