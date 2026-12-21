package plan

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestSelectAccessPathRankingAndFallback(t *testing.T) {
	tbl := catalog.NewTable(31)
	for _, c := range []catalog.Column{
		{Name: "a", Type: types.Of(types.Int64)},
		{Name: "b", Type: types.Of(types.Int64)},
		{Name: "u1", Type: types.Of(types.Int64)},
		{Name: "u2", Type: types.Of(types.Int64)},
		{Name: "idx", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("uq_b_u1", []catalog.ColumnID{3, 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("uq_a_u1", []catalog.ColumnID{3, 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("uq_c_u2", []catalog.ColumnID{4, 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(5); err != nil {
		t.Fatal(err)
	}
	bt := bind.Table{Scoped: true, Schema: "public", Object: "t"}
	bt.Def = tbl
	keys := pkAndUniqueKeyDefs(tbl)

	// bestKeyPrefix breaks equal-length prefix ties by equality column count
	// (uq_c_u2 has u2 = 2 with equal=1; PK has a > 1 with equal=0).
	selTie := boundOf(t, tbl, "SELECT * FROM t WHERE a > 1 AND u2 = 2", nil).(*bind.Select)
	cTie := conditionsOf(terms(selTie.Where), &bt, Place{})
	bestTie, ok := bestKeyPrefix(cTie, keys)
	if !ok {
		t.Fatal("expected matching key prefix")
	}
	_, name, _ := catalog.KeyName(tbl, bestTie.Key, len(bestTie.Columns))
	if name != "uq_c_u2" {
		t.Fatalf("bestKeyPrefix tie-break picked %q, want %q", name, "uq_c_u2")
	}

	// bestKeyPrefix prefers longer prefix over shorter prefix (uq_a_u1 matches u1 = 2 AND a > 1).
	selLonger := boundOf(t, tbl, "SELECT * FROM t WHERE a > 1 AND u1 = 2", nil).(*bind.Select)
	cLonger := conditionsOf(terms(selLonger.Where), &bt, Place{})
	bestLonger, ok := bestKeyPrefix(cLonger, keys)
	if !ok {
		t.Fatal("expected matching longer key prefix")
	}
	_, longerName, _ := catalog.KeyName(tbl, bestLonger.Key, len(bestLonger.Columns))
	if longerName != "uq_a_u1" || len(bestLonger.Columns) != 2 {
		t.Fatalf("bestKeyPrefix longer picked (%q, %d), want (uq_a_u1, 2)", longerName, len(bestLonger.Columns))
	}

	// singleEqRange beats fullEqRange and bitmap indexes (Priority 1a).
	selSingle := boundOf(t, tbl, "SELECT * FROM t WHERE a = 1 AND b = 2 AND idx = 3", nil).(*bind.Select)
	apSingle := selectAccessPath(selectScanRequest{
		table:   &bt,
		at:      Place{},
		conds:   terms(selSingle.Where),
		settled: nil,
		order:   selSingle.Order,
		mode:    orderRegular,
	})
	if !matchAccessPath(apSingle, accessPathCases[bool]{
		FullPK:   func(fullPKAccess) bool { return false },
		KeyRange: func(a keyRangeAccess) bool { return a.rng.Key == catalog.PKKey() && len(a.rng.Columns) == 2 },
		Bitmap:   func(bitmapAccess) bool { return false },
	}) {
		t.Fatalf("Priority 1a selected %#v, want PK keyRangeAccess(2)", apSingle)
	}

	// Priority 1b reads full equality via PK when no bitmap index participates.
	selFull := boundOf(t, tbl, "SELECT * FROM t WHERE a IN (1, 2) AND b = 3", nil).(*bind.Select)
	apFull := selectAccessPath(selectScanRequest{
		table:   &bt,
		at:      Place{},
		conds:   terms(selFull.Where),
		settled: nil,
		order:   selFull.Order,
		mode:    orderRegular,
	})
	if !matchAccessPath(apFull, accessPathCases[bool]{
		FullPK:   func(fullPKAccess) bool { return false },
		KeyRange: func(a keyRangeAccess) bool { return a.rng.Key == catalog.PKKey() && len(a.rng.Columns) == 2 },
		Bitmap:   func(bitmapAccess) bool { return false },
	}) {
		t.Fatalf("Priority 1b selected %#v, want PK keyRangeAccess(2)", apFull)
	}

	// Priority 2 chooses bitmapAccess when a bitmap index narrows WHERE.
	selBM := boundOf(t, tbl, "SELECT * FROM t WHERE a > 1 AND idx = 3", nil).(*bind.Select)
	apBM := selectAccessPath(selectScanRequest{
		table:   &bt,
		at:      Place{},
		conds:   terms(selBM.Where),
		settled: nil,
		order:   selBM.Order,
		mode:    orderRegular,
	})
	if !matchAccessPath(apBM, accessPathCases[bool]{
		FullPK:   func(fullPKAccess) bool { return false },
		KeyRange: func(keyRangeAccess) bool { return false },
		Bitmap:   func(a bitmapAccess) bool { return a.plan != nil && a.plan.Where != nil },
	}) {
		t.Fatalf("Priority 2 selected %#v, want bitmapAccess", apBM)
	}

	// Priority 3c falls back to fullPKAccess when nothing narrows or orders.
	selNone := boundOf(t, tbl, "SELECT * FROM t", nil).(*bind.Select)
	apNone := selectAccessPath(selectScanRequest{
		table:   &bt,
		at:      Place{},
		conds:   terms(selNone.Where),
		settled: nil,
		order:   selNone.Order,
		mode:    orderRegular,
	})
	if !matchAccessPath(apNone, accessPathCases[bool]{
		FullPK:   func(fullPKAccess) bool { return true },
		KeyRange: func(keyRangeAccess) bool { return false },
		Bitmap:   func(bitmapAccess) bool { return false },
	}) {
		t.Fatalf("Priority 3c selected %#v, want fullPKAccess", apNone)
	}

	// shouldUseBitmap returns false when bmWhere is nil even with ORDER BY bitmap index.
	if shouldUseBitmap(nil, true) {
		t.Fatal("shouldUseBitmap(nil, true) = true, want false")
	}
}

func TestOrderOnlyBitmapPlanExactFlag(t *testing.T) {
	tbl := uniques(t)
	bt := bind.Table{Scoped: true, Schema: "public", Object: "t"}
	bt.Def = tbl

	for _, tc := range []struct {
		sql       string
		wantExact bool
	}{
		{sql: "SELECT * FROM t WHERE x + v > 5 ORDER BY w", wantExact: false},
		{sql: "SELECT * FROM t ORDER BY w", wantExact: true},
	} {
		sel := boundOf(t, tbl, tc.sql, nil).(*bind.Select)
		ap := selectAccessPath(selectScanRequest{
			table:   &bt,
			at:      Place{},
			conds:   terms(sel.Where),
			settled: nil,
			order:   sel.Order,
			mode:    orderRegular,
		})
		if !matchAccessPath(ap, accessPathCases[bool]{
			FullPK:   func(fullPKAccess) bool { return false },
			KeyRange: func(keyRangeAccess) bool { return false },
			Bitmap: func(a bitmapAccess) bool {
				return a.plan != nil && a.plan.Where == nil && a.plan.Exact == tc.wantExact
			},
		}) {
			t.Fatalf("selectAccessPath(%q) = %#v, want order-only bitmapAccess with Exact=%v", tc.sql, ap, tc.wantExact)
		}
	}
}
