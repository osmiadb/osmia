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
	if _, _, _, _, _, _, ok := resolveLinkChain(nonEnforcedLC, originTbl, linkMatchExact); ok {
		t.Fatal("resolveLinkChain accepted non-enforced link under linkMatchExact")
	}
	if _, _, _, _, _, _, ok := resolveLinkChain(nonEnforcedLC, originTbl, linkMatchOverApprox); !ok {
		t.Fatal("resolveLinkChain rejected non-enforced link under linkMatchOverApprox")
	}

	shortcutLC := bind.LinkColumn{
		Hops:   []bind.LinkHop{{Link: enforcedLink, OriginDef: origin, Target: targetTbl, ColPos: []catalog.ColPos{1}}},
		ColPos: 0,
		Key:    opt.Some(0),
	}
	leaf := func(pos catalog.ColPos, bmCols map[catalog.ColPos]bitmapCol, hasBM bool, pkKey keyDef) BitmapPredicate {
		return &EqPred{IndexID: bmCols[pos].indexID, Pos: pos}
	}
	if got := extractLinkEqual(shortcutLC, originTbl, bmCols, true, pkKey, linkMatchExact, Column{}, leaf); got != nil {
		t.Fatalf("extractLinkEqual accepted local shortcut under linkMatchExact: %#v", got)
	}
	if got := extractLinkEqual(shortcutLC, originTbl, bmCols, true, pkKey, linkMatchOverApprox, Column{}, leaf); got == nil {
		t.Fatal("extractLinkEqual rejected local shortcut under linkMatchOverApprox")
	}

	enforcedUniqueLC := bind.LinkColumn{
		Hops:   []bind.LinkHop{{Link: enforcedLink, OriginDef: origin, Target: targetTbl, ColPos: []catalog.ColPos{1}, Path: path}},
		ColPos: 1,
	}
	col := Column{Equal: []EqConstraint{{IsNull: false}}}
	if got := extractLinkEqual(enforcedUniqueLC, originTbl, bmCols, true, pkKey, linkMatchExact, col, leaf); got != nil {
		t.Fatalf("extractLinkEqual accepted target UNIQUE under linkMatchExact: %#v", got)
	}
	if got := extractLinkEqual(enforcedUniqueLC, originTbl, bmCols, true, pkKey, linkMatchOverApprox, col, leaf); got == nil {
		t.Fatal("extractLinkEqual rejected target UNIQUE under linkMatchOverApprox")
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
		if got := tc.call(enforcedUniqueLC, linkMatchExact); got != nil {
			t.Fatalf("%s accepted target UNIQUE under linkMatchExact: %#v", tc.name, got)
		}
		if got := tc.call(enforcedUniqueLC, linkMatchOverApprox); got == nil {
			t.Fatalf("%s rejected target UNIQUE under linkMatchOverApprox", tc.name)
		}
	}
}
