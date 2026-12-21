package plan

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestLinkMatchKindControlsResolveLinkChainAndExtractLinkEqual(t *testing.T) {
	target := catalog.NewTable(2)
	targetIDCol, err := target.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	targetCodeCol, err := target.AddColumn("code", types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	if err := target.SetPrimaryKey("_pkey", []catalog.ColumnID{targetIDCol}); err != nil {
		t.Fatal(err)
	}
	if _, err := target.AddUnique("uq_code", []catalog.ColumnID{targetCodeCol}); err != nil {
		t.Fatal(err)
	}

	origin := catalog.NewTable(1)
	originIDCol, err := origin.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	originRefCol, err := origin.AddColumn("target_id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := origin.SetPrimaryKey("_pkey", []catalog.ColumnID{originIDCol}); err != nil {
		t.Fatal(err)
	}
	if _, err := origin.AddIndex(originRefCol); err != nil {
		t.Fatal(err)
	}

	nonEnforcedLink := &catalog.Link{ID: 1, Name: "tgt", Columns: []catalog.ColumnID{originRefCol}, TargetTable: target.ID, Enforced: false}
	enforcedLink := &catalog.Link{ID: 2, Name: "tgt_e", Columns: []catalog.ColumnID{originRefCol}, TargetTable: target.ID, Enforced: true}

	originTbl := &bind.Table{TableRef: catalog.TableRef{Def: origin, Name: "public.origin"}}
	targetTbl := bind.Table{TableRef: catalog.TableRef{Def: target, Name: "public.target"}}
	path := &bind.Path{Index: 0, Target: targetTbl}
	bmCols := bitmapColumns(origin)
	pkKey := pkAndUniqueKeyDefs(origin)[0]

	nonEnforcedLC := bind.LinkColumn{
		Hops:   []bind.LinkHop{{Link: nonEnforcedLink, OriginDef: origin, Target: targetTbl, ColPos: []catalog.ColPos{1}, Path: path}},
		ColPos: 1,
	}
	if _, ok := resolveLinkChain(nonEnforcedLC, originTbl, linkMatchExact); ok {
		t.Fatal("resolveLinkChain accepted non-enforced link under linkMatchExact")
	}
	chain, ok := resolveLinkChain(nonEnforcedLC, originTbl, linkMatchOverApprox)
	if !ok {
		t.Fatal("resolveLinkChain rejected non-enforced link under linkMatchOverApprox")
	}
	if !matchResolvedLinkChain(chain, resolvedLinkChainCases[bool]{
		Local: func(localShortcutChain) bool { return false },
		Remote: func(rc remoteLinkChain) bool {
			return len(rc.hops) == 1 && rc.targetPos == 1 && !rc.multiShortcutNullHop.IsSome()
		},
	}) {
		t.Fatalf("unexpected resolved chain for non-enforced remote link: %#v", chain)
	}

	shortcutLC := bind.LinkColumn{
		Hops:   []bind.LinkHop{{Link: enforcedLink, OriginDef: origin, Target: targetTbl, ColPos: []catalog.ColPos{1}}},
		ColPos: 0,
		Key:    opt.Some(0),
	}
	shortcutChain, ok := resolveLinkChain(shortcutLC, originTbl, linkMatchOverApprox)
	if !ok {
		t.Fatal("resolveLinkChain rejected 1-hop shortcut under linkMatchOverApprox")
	}
	if !matchResolvedLinkChain(shortcutChain, resolvedLinkChainCases[bool]{
		Local:  func(sc localShortcutChain) bool { return sc.keyIdx == 0 && len(sc.hop.ColPos) == 1 },
		Remote: func(remoteLinkChain) bool { return false },
	}) {
		t.Fatalf("expected localShortcutChain, got %#v", shortcutChain)
	}
	val := &bind.Expr{}
	for _, tc := range []struct {
		name string
		call func(lc bind.LinkColumn, mode linkMatchKind) BitmapPredicate
	}{
		{
			name: "extractLinkCompare",
			call: func(lc bind.LinkColumn, mode linkMatchKind) BitmapPredicate {
				return extractLinkCompare(lc, syntax.OpGt, val, originTbl, bmCols, true, pkKey, mode)
			},
		},
		{
			name: "extractLinkIn",
			call: func(lc bind.LinkColumn, mode linkMatchKind) BitmapPredicate {
				return extractLinkIn(lc, []*bind.Expr{val}, originTbl, bmCols, true, pkKey, mode)
			},
		},
		{
			name: "extractLinkInArray",
			call: func(lc bind.LinkColumn, mode linkMatchKind) BitmapPredicate {
				return extractLinkInArray(lc, val, originTbl, bmCols, true, pkKey, mode)
			},
		},
		{
			name: "extractLinkInQuery",
			call: func(lc bind.LinkColumn, mode linkMatchKind) BitmapPredicate {
				return extractLinkInQuery(lc, val, originTbl, bmCols, true, pkKey, mode)
			},
		},
		{
			name: "extractLinkBetween",
			call: func(lc bind.LinkColumn, mode linkMatchKind) BitmapPredicate {
				return extractLinkBetween(lc, val, val, originTbl, bmCols, true, pkKey, mode)
			},
		},
	} {
		if got := tc.call(shortcutLC, linkMatchExact); got != nil {
			t.Fatalf("%s accepted local shortcut under linkMatchExact: %#v", tc.name, got)
		}
		if got := tc.call(shortcutLC, linkMatchOverApprox); got == nil {
			t.Fatalf("%s rejected local shortcut under linkMatchOverApprox", tc.name)
		}
		enforcedUniqueLC := bind.LinkColumn{
			Hops:   []bind.LinkHop{{Link: enforcedLink, OriginDef: origin, Target: targetTbl, ColPos: []catalog.ColPos{1}, Path: path}},
			ColPos: 1,
		}
		if got := tc.call(enforcedUniqueLC, linkMatchExact); got != nil {
			t.Fatalf("%s accepted target UNIQUE under linkMatchExact: %#v", tc.name, got)
		}
		if got := tc.call(enforcedUniqueLC, linkMatchOverApprox); got == nil {
			t.Fatalf("%s rejected target UNIQUE under linkMatchOverApprox", tc.name)
		}
	}
}

func TestMultiHopNullableCompositeShortcutAndCrossLinkOrder(t *testing.T) {
	grand := catalog.NewTable(30)
	grandID, err := grand.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	grandRank, err := grand.AddColumn("rank", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := grand.SetPrimaryKey("_pkey", []catalog.ColumnID{grandID}); err != nil {
		t.Fatal(err)
	}
	if _, err := grand.AddIndex(grandRank); err != nil {
		t.Fatal(err)
	}

	mid := catalog.NewTable(20)
	midA, err := mid.AddColumn("a", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	midB, err := mid.AddColumn("b", nullable(t, types.Of(types.Int64)))
	if err != nil {
		t.Fatal(err)
	}
	midGrand, err := mid.AddColumn("grand_id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := mid.SetPrimaryKey("_pkey", []catalog.ColumnID{midA}); err != nil {
		t.Fatal(err)
	}
	if _, err := mid.AddIndex(midB); err != nil {
		t.Fatal(err)
	}
	if _, err := mid.AddIndex(midGrand); err != nil {
		t.Fatal(err)
	}

	root := catalog.NewTable(10)
	rootID, err := root.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	rootMid, err := root.AddColumn("mid_a", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := root.SetPrimaryKey("_pkey", []catalog.ColumnID{rootID}); err != nil {
		t.Fatal(err)
	}
	if _, err := root.AddIndex(rootMid); err != nil {
		t.Fatal(err)
	}

	grandTbl := bind.Table{TableRef: catalog.TableRef{Def: grand, Name: "public.grand"}}
	midTbl := bind.Table{TableRef: catalog.TableRef{Def: mid, Name: "public.mid"}}
	rootTbl := &bind.Table{TableRef: catalog.TableRef{Def: root, Name: "public.root"}}

	linkRootMid := &catalog.Link{ID: 1, Name: "mid", Columns: []catalog.ColumnID{rootMid}, TargetTable: mid.ID, Enforced: true}
	linkMidGrand := &catalog.Link{ID: 2, Name: "grand", Columns: []catalog.ColumnID{midA, midB}, TargetTable: grand.ID, Enforced: true}
	p0 := &bind.Path{Index: 0, Target: midTbl}

	multiLC := bind.LinkColumn{
		Hops: []bind.LinkHop{
			{Link: linkRootMid, OriginDef: root, Target: midTbl, ColPos: []catalog.ColPos{1}, Path: p0},
			{Link: linkMidGrand, OriginDef: mid, Target: grandTbl, ColPos: []catalog.ColPos{0, 1}, Nullable: true},
		},
		ColPos: 0,
		Key:    opt.Some(0),
	}
	chain, ok := resolveLinkChain(multiLC, rootTbl, linkMatchOverApprox)
	if !ok {
		t.Fatal("resolveLinkChain rejected valid 2-hop nullable composite shortcut")
	}
	if !matchResolvedLinkChain(chain, resolvedLinkChainCases[bool]{
		Local: func(localShortcutChain) bool { return false },
		Remote: func(rc remoteLinkChain) bool {
			return len(rc.hops) == 1 && rc.target.Def == mid && rc.targetPos == 0 && rc.multiShortcutNullHop.IsSome()
		},
	}) {
		t.Fatalf("unexpected 2-hop resolved chain: %#v", chain)
	}
	val := &bind.Expr{}
	if got := extractLinkCompare(multiLC, syntax.OpEq, val, rootTbl, bitmapColumns(root), true, pkAndUniqueKeyDefs(root)[0], linkMatchExact); got != nil {
		t.Fatalf("expected nil for multi-hop nullable composite shortcut under linkMatchExact, got %#v", got)
	}
	if got := extractLinkIsNull(multiLC, rootTbl, bitmapColumns(root), true, pkAndUniqueKeyDefs(root)[0], linkMatchExact); got == nil {
		t.Fatal("expected LinkPred with IsNull for 2-hop nullable composite shortcut IS NULL")
	}
	if got := extractLinkCompare(multiLC, syntax.OpEq, val, rootTbl, bitmapColumns(root), true, pkAndUniqueKeyDefs(root)[0], linkMatchOverApprox); got == nil {
		t.Fatal("expected LinkPred for 2-hop nullable composite shortcut under linkMatchOverApprox")
	}

	// Verify planCrossLinkOrder rejects non-enforced 1-hop links and handles
	// enforced 1-hop target-index links cleanly for regular vs paginated mode.
	cat := tables{"root": root, "mid": mid, "grand": grand}
	if _, err := root.AddLink(catalog.Link{ID: 3, Name: "mid_e", Columns: []catalog.ColumnID{rootMid}, TargetTable: mid.ID, TargetSchema: "public", TargetName: "mid", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := root.AddLink(catalog.Link{ID: 4, Name: "mid_opt", Columns: []catalog.ColumnID{rootMid}, TargetTable: mid.ID, TargetSchema: "public", TargetName: "mid", Enforced: false}); err != nil {
		t.Fatal(err)
	}
	selEnforced := selectOf(t, cat, "SELECT root.id FROM root ORDER BY root.mid_e.grand_id DESC, root.id DESC")
	reqEnforced := orderRequest{
		table:   rootTbl,
		at:      Place{},
		order:   selEnforced.Order,
		bmCols:  bitmapColumns(root),
		nonNull: nil,
		mode:    orderPaginated,
	}
	cl, ok := planCrossLinkOrder(reqEnforced)
	if !ok {
		t.Fatal("planCrossLinkOrder rejected enforced 1-hop target-index ORDER BY")
	}
	if !matchCrossLinkOrderPlan(cl, crossLinkOrderPlanCases[bool]{
		Shortcut:    func(nullableShortcutOrder) bool { return false },
		TargetIndex: func(ti targetIndexCrossLinkOrder) bool { return ti.pkDesc && ti.order.Desc },
	}) {
		t.Fatalf("unexpected crossLinkOrderPlan: %#v", cl)
	}
	var bp BitmapPlan
	applyCrossLinkOrder(&bp, cl)
	if !bp.KeyOrdered || bp.CrossLinkOrder == nil || !bp.OrderPKDesc {
		t.Fatalf("applyCrossLinkOrder produced unexpected BitmapPlan: %+v", bp)
	}

	selNonEnforced := selectOf(t, cat, "SELECT root.id FROM root ORDER BY root.mid_opt.grand_id")
	if _, ok := planCrossLinkOrder(orderRequest{
		table:   rootTbl,
		at:      Place{},
		order:   selNonEnforced.Order,
		bmCols:  bitmapColumns(root),
		nonNull: nil,
		mode:    orderRegular,
	}); ok {
		t.Fatal("planCrossLinkOrder accepted non-enforced 1-hop link")
	}

	// Case 1: nullable composite PK shortcut ORDER BY emits nullableShortcutOrder.
	ms := catalog.NewTable(40)
	msProj, err := ms.AddColumn("project_id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	msNum, err := ms.AddColumn("ms_num", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := ms.SetPrimaryKey("_pkey", []catalog.ColumnID{msProj, msNum}); err != nil {
		t.Fatal(err)
	}
	items := catalog.NewTable(41)
	itemID, err := items.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	itemProj, err := items.AddColumn("project_id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	itemNum, err := items.AddColumn("ms_num", nullable(t, types.Of(types.Int64)))
	if err != nil {
		t.Fatal(err)
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{itemID}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(itemProj); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(itemNum); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddLink(catalog.Link{ID: 5, Name: "ms", Columns: []catalog.ColumnID{itemProj, itemNum}, TargetTable: ms.ID, TargetSchema: "public", TargetName: "ms", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	msCat := tables{"items": items, "ms": ms}
	selShortcut := selectOf(t, msCat, "SELECT items.id FROM items ORDER BY items.ms.project_id, items.id")
	itemsTbl := &bind.Table{TableRef: catalog.TableRef{Def: items, Name: "public.items"}}
	scPlan, ok := planCrossLinkOrder(orderRequest{
		table:   itemsTbl,
		at:      Place{},
		order:   selShortcut.Order,
		bmCols:  bitmapColumns(items),
		nonNull: nil,
		mode:    orderPaginated,
	})
	if !ok {
		t.Fatal("planCrossLinkOrder rejected nullable composite PK shortcut ORDER BY")
	}
	if !matchCrossLinkOrderPlan(scPlan, crossLinkOrderPlanCases[bool]{
		Shortcut:    func(s nullableShortcutOrder) bool { return s.extraNull != nil && s.orderCol.Pos == 1 },
		TargetIndex: func(targetIndexCrossLinkOrder) bool { return false },
	}) {
		t.Fatalf("expected nullableShortcutOrder, got %#v", scPlan)
	}
	var scBP BitmapPlan
	applyCrossLinkOrder(&scBP, scPlan)
	if !scBP.KeyOrdered || len(scBP.OrderBy) != 1 || scBP.ExtraNullWhere == nil {
		t.Fatalf("applyCrossLinkOrder shortcut produced unexpected BitmapPlan: %+v", scBP)
	}

	itemsBMCols := bitmapColumns(items)
	shortcutLC, ok := selShortcut.Order[0].Value.LinkColumn()
	if !ok {
		t.Fatal("expected LinkColumn for items.ms.project_id")
	}
	isNullPred := extractLinkIsNull(shortcutLC, itemsTbl, itemsBMCols, true, pkAndUniqueKeyDefs(items)[0], linkMatchExact)
	if isNullPred == nil || !MatchBitmapPredicate(isNullPred, BitmapPredicateCases[bool]{
		And:          func(*AndPred) bool { return false },
		Or:           func(*OrPred) bool { return false },
		Not:          func(*NotPred) bool { return false },
		Optional:     func(*OptionalPred) bool { return false },
		Eq:           func(*EqPred) bool { return false },
		In:           func(*InPred) bool { return false },
		InQuery:      func(*InQueryPred) bool { return false },
		InArray:      func(*InArrayPred) bool { return false },
		Range:        func(*RangePred) bool { return false },
		IsNull:       func(p *IsNullPred) bool { return p.Pos == 2 && p.IndexID == itemsBMCols[2].indexID },
		Has:          func(*HasPred) bool { return false },
		HasAny:       func(*HasAnyPred) bool { return false },
		HasAll:       func(*HasAllPred) bool { return false },
		PK:           func(*PKPred) bool { return false },
		Unique:       func(*UniquePred) bool { return false },
		Link:         func(*LinkPred) bool { return false },
		NotDistinct:  func(*NotDistinctPred) bool { return false },
		TupleInQuery: func(*TupleInQueryPred) bool { return false },
		SemiJoin:     func(*SemiJoinPred) bool { return false },
	}) {
		t.Fatalf("extractLinkIsNull local shortcut = %#v, want IsNullPred on ms_num (pos 2)", isNullPred)
	}
}

func TestCrossLinkOrderCompositePKPagination(t *testing.T) {
	tgt := catalog.NewTable(60)
	tgtID, err := tgt.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	tgtR, err := tgt.AddColumn("r", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tgt.SetPrimaryKey("_pkey", []catalog.ColumnID{tgtID}); err != nil {
		t.Fatal(err)
	}
	if _, err := tgt.AddIndex(tgtR); err != nil {
		t.Fatal(err)
	}

	orig := catalog.NewTable(61)
	origA, err := orig.AddColumn("a", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	origB, err := orig.AddColumn("b", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	origRef, err := orig.AddColumn("ref", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := orig.SetPrimaryKey("_pkey", []catalog.ColumnID{origA, origB}); err != nil {
		t.Fatal(err)
	}
	if _, err := orig.AddIndex(origRef); err != nil {
		t.Fatal(err)
	}
	if _, err := orig.AddLink(catalog.Link{
		ID:           1,
		Name:         "l",
		Columns:      []catalog.ColumnID{origRef},
		TargetTable:  tgt.ID,
		TargetSchema: "public",
		TargetName:   "tgt",
		Enforced:     true,
	}); err != nil {
		t.Fatal(err)
	}

	cat := tables{"o": orig, "tgt": tgt}
	origTbl := &bind.Table{TableRef: catalog.TableRef{Def: orig, Name: "public.o"}}
	bmCols := bitmapColumns(orig)

	for _, tc := range []struct {
		sql  string
		mode orderMode
		want bool
	}{
		{sql: "SELECT o.a, o.b FROM o ORDER BY o.l.r, o.a, o.b", mode: orderPaginated, want: true},
		{sql: "SELECT o.a, o.b FROM o ORDER BY o.l.r, o.a", mode: orderPaginated, want: false},
		{sql: "SELECT o.a, o.b FROM o ORDER BY o.l.r, o.a", mode: orderRegular, want: true},
	} {
		sel := selectOf(t, cat, tc.sql)
		cl, ok := planCrossLinkOrder(orderRequest{
			table:   origTbl,
			at:      Place{},
			order:   sel.Order,
			bmCols:  bmCols,
			nonNull: nil,
			mode:    tc.mode,
		})
		if ok != tc.want {
			t.Fatalf("planCrossLinkOrder(%q, mode=%v) ok=%v, want %v (plan=%#v)", tc.sql, tc.mode, ok, tc.want, cl)
		}
	}
}
