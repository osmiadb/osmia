package access

import (
	"bytes"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"slices"
	"testing"
)

func TestCrossLinkPageSkipOrderValue(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}

	targetsDef := catalog.NewTable(611)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "grp", Type: ni64}} {
		if _, err := targetsDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	grpIdx, err := targetsDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}

	originsDef := catalog.NewTable(612)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "tid", Type: ni64}} {
		if _, err := originsDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := originsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tidIdx, err := originsDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}

	targets := codec.Prepare(catalog.TableRef{Def: targetsDef, Name: "public.targets"})
	origins := codec.Prepare(catalog.TableRef{Def: originsDef, Name: "public.origins"})
	tx := newBitmapMemTxn()
	acct := statement(t)

	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10)},
		{types.Int64Value(2), types.Int64Value(10)},
		{types.Int64Value(3), types.Int64Value(20)},
		{types.Int64Value(4), types.Int64Value(20)},
		{types.Int64Value(5), types.Int64Value(30)},
		{types.Int64Value(6), types.Null()},
	} {
		if err := rowwrite.Apply(tx, acct, &targets, "VALUES", rowwrite.Change{New: encoded(t, targets, r)}); err != nil {
			t.Fatal(err)
		}
	}
	// Group 10: origins 1, 2, 3. Group 20: origins 4, 5, 6. Group 30: origin 7.
	// Merged NULL group: origin 8 (target 6 with grp=NULL) and origin 9 (unset tid=NULL).
	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(1)},
		{types.Int64Value(2), types.Int64Value(2)},
		{types.Int64Value(3), types.Int64Value(1)},
		{types.Int64Value(4), types.Int64Value(3)},
		{types.Int64Value(5), types.Int64Value(4)},
		{types.Int64Value(6), types.Int64Value(3)},
		{types.Int64Value(7), types.Int64Value(5)},
		{types.Int64Value(8), types.Int64Value(6)},
		{types.Int64Value(9), types.Null()},
	} {
		if err := rowwrite.Apply(tx, acct, &origins, "VALUES", rowwrite.Change{New: encoded(t, origins, r)}); err != nil {
			t.Fatal(err)
		}
	}

	hop := scanplan.LinkHop[codec.Table, catalog.ReadSource]{
		Link:     catalog.Link{Columns: []catalog.ColumnID{2}},
		Origin:   origins,
		Target:   targets,
		Nullable: true,
		Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 1, Nullable: true, Access: scanplan.LinkColIndex[catalog.ReadSource]{IndexID: tidIdx}}},
	}

	cases := []struct {
		name       string
		desc       bool
		nullsFirst bool
		pkDesc     bool
		reverse    bool
		boundary   *BitmapPageBoundary
		wantIDs    []int64
		wantErr    bool
	}{
		{
			name:     "SkipTrueExclusiveAsc",
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), Inclusive: false, SkipOrderValue: true},
			wantIDs:  []int64{7, 8, 9},
		},
		{
			name:     "SkipTrueInclusiveAsc",
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), Inclusive: true, SkipOrderValue: true},
			wantIDs:  []int64{4, 5, 6, 7, 8, 9},
		},
		{
			name:     "SkipFalseExclusiveAsc",
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), PKValues: []types.Value{types.Int64Value(5)}, Inclusive: false, SkipOrderValue: false},
			wantIDs:  []int64{6, 7, 8, 9},
		},
		{
			name:     "SkipFalseInclusiveAsc",
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), PKValues: []types.Value{types.Int64Value(5)}, Inclusive: true, SkipOrderValue: false},
			wantIDs:  []int64{5, 6, 7, 8, 9},
		},
		{
			name:     "SkipTrueExclusiveDesc",
			desc:     true,
			pkDesc:   true,
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), Inclusive: false, SkipOrderValue: true},
			wantIDs:  []int64{3, 2, 1, 9, 8},
		},
		{
			name:     "SkipTrueInclusiveDesc",
			desc:     true,
			pkDesc:   true,
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), Inclusive: true, SkipOrderValue: true},
			wantIDs:  []int64{6, 5, 4, 3, 2, 1, 9, 8},
		},
		{
			name:     "SkipFalseExclusiveDesc",
			desc:     true,
			pkDesc:   true,
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), PKValues: []types.Value{types.Int64Value(5)}, Inclusive: false, SkipOrderValue: false},
			wantIDs:  []int64{4, 3, 2, 1, 9, 8},
		},
		{
			name:     "SkipFalseInclusiveDesc",
			desc:     true,
			pkDesc:   true,
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), PKValues: []types.Value{types.Int64Value(5)}, Inclusive: true, SkipOrderValue: false},
			wantIDs:  []int64{5, 4, 3, 2, 1, 9, 8},
		},
		{
			name:       "SkipTrueNullExclusiveNullsFirst",
			nullsFirst: true,
			boundary:   &BitmapPageBoundary{OrderValue: types.Null(), Inclusive: false, SkipOrderValue: true},
			wantIDs:    []int64{1, 2, 3, 4, 5, 6, 7},
		},
		{
			name:       "SkipFalseNullExclusiveNullsFirst",
			nullsFirst: true,
			boundary:   &BitmapPageBoundary{OrderValue: types.Null(), PKValues: []types.Value{types.Int64Value(8)}, Inclusive: false, SkipOrderValue: false},
			wantIDs:    []int64{9, 1, 2, 3, 4, 5, 6, 7},
		},
		{
			name:     "SkipTrueExclusiveReverse",
			reverse:  true,
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), Inclusive: false, SkipOrderValue: true},
			wantIDs:  []int64{3, 2, 1},
		},
		{
			name:     "SkipFalseExclusiveReverse",
			reverse:  true,
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), PKValues: []types.Value{types.Int64Value(5)}, Inclusive: false, SkipOrderValue: false},
			wantIDs:  []int64{4, 3, 2, 1},
		},
		{
			name:     "SkipFalseMissingPKRejected",
			boundary: &BitmapPageBoundary{OrderValue: types.Int64Value(20), Inclusive: false, SkipOrderValue: false},
			wantErr:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got []int64
			_, err := ScanCrossLinkPage(source.TransactionalScan(tx, tx), acct, origins, CrossLinkPageOptions{
				Need:         codec.Every(),
				Hop:          hop,
				OrderIndexID: grpIdx,
				Desc:         tc.desc,
				NullsFirst:   tc.nullsFirst,
				PKDesc:       tc.pkDesc,
				Reverse:      tc.reverse,
				Boundary:     tc.boundary,
				OrderLower:   nil,
				OrderUpper:   nil,
				NullOrder:    NullOrderAll,
				Where:        nil,
				LazyLinks:    nil,
				OrderSource:  nil,
				RowSource:    nil,
				ScanLimit:    UnlimitedPageScan(),
				Want:         opt.None[uint64](),
				Residual:     false,
				Columnar:     nil,
			}, func(row codec.Row, _ types.Value, _ int) (PageAction, error) {
				got = append(got, row.Values[0].AsInt64())
				return PageContinue, nil
			})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got rows %v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ScanCrossLinkPage: %v", err)
			}
			if !slices.Equal(got, tc.wantIDs) {
				t.Fatalf("got IDs %v, want %v", got, tc.wantIDs)
			}
		})
	}
}

func TestCrossLinkPageLookaheadMidTieGroup(t *testing.T) {
	i64 := types.Of(types.Int64)

	build := func(t *testing.T, includeThirdMatch bool) (tx *bitmapMemTxn, origins codec.Table, originRowPrefix []byte, opts CrossLinkPageOptions, lazyOpts CrossLinkPageOptions) {
		t.Helper()
		targetsDef := catalog.NewTable(621)
		for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "grp", Type: i64}} {
			if _, err := targetsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		grpIdx, err := targetsDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}

		filtersDef := catalog.NewTable(622)
		for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "flag", Type: i64}} {
			if _, err := filtersDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := filtersDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		flagIdx, err := filtersDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}

		originsDef := catalog.NewTable(623)
		for _, c := range []catalog.Column{
			{Name: "id", Type: i64},
			{Name: "tid", Type: i64},
			{Name: "fid", Type: i64},
			{Name: "keep", Type: i64},
		} {
			if _, err := originsDef.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := originsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		tidIdx, err := originsDef.AddIndex(2)
		if err != nil {
			t.Fatal(err)
		}
		fidIdx, err := originsDef.AddIndex(3)
		if err != nil {
			t.Fatal(err)
		}
		keepIdx, err := originsDef.AddIndex(4)
		if err != nil {
			t.Fatal(err)
		}

		targets := codec.Prepare(catalog.TableRef{Def: targetsDef, Name: "public.targets"})
		filters := codec.Prepare(catalog.TableRef{Def: filtersDef, Name: "public.filters"})
		origins = codec.Prepare(catalog.TableRef{Def: originsDef, Name: "public.origins"})
		tx = newBitmapMemTxn()
		acct := statement(t)

		if err := rowwrite.Apply(tx, acct, &targets, "VALUES", rowwrite.Change{New: encoded(t, targets, []types.Value{types.Int64Value(1), types.Int64Value(10)})}); err != nil {
			t.Fatal(err)
		}
		// 9 matching filters (flag=1) vs 2-3 local matching origins so prepareAdaptiveLinks keeps lazyProbes lazy.
		for id := int64(1); id <= 9; id++ {
			if err := rowwrite.Apply(tx, acct, &filters, "VALUES", rowwrite.Change{New: encoded(t, filters, []types.Value{types.Int64Value(id), types.Int64Value(1)})}); err != nil {
				t.Fatal(err)
			}
		}
		if err := rowwrite.Apply(tx, acct, &filters, "VALUES", rowwrite.Change{New: encoded(t, filters, []types.Value{types.Int64Value(10), types.Int64Value(0)})}); err != nil {
			t.Fatal(err)
		}

		originRows := [][]types.Value{
			{types.Int64Value(1), types.Int64Value(1), types.Int64Value(1), types.Int64Value(1)},
			{types.Int64Value(2), types.Int64Value(1), types.Int64Value(10), types.Int64Value(1)},
		}
		if includeThirdMatch {
			originRows = append(originRows, []types.Value{types.Int64Value(3), types.Int64Value(1), types.Int64Value(2), types.Int64Value(1)})
		}
		for _, r := range originRows {
			if err := rowwrite.Apply(tx, acct, &origins, "VALUES", rowwrite.Change{New: encoded(t, origins, r)}); err != nil {
				t.Fatal(err)
			}
		}

		originKT, err := codec.KeyTenant(origins.Def, origins.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		originRowPrefix, err = tablekey.TableRowPrefix(origins.Def.ID, originKT)
		if err != nil {
			t.Fatal(err)
		}

		hop := scanplan.LinkHop[codec.Table, catalog.ReadSource]{
			Link:   catalog.Link{Columns: []catalog.ColumnID{2}},
			Origin: origins,
			Target: targets,
			Cols:   []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 1, Access: scanplan.LinkColIndex[catalog.ReadSource]{IndexID: tidIdx}}},
		}
		opts = CrossLinkPageOptions{
			Need:         codec.Every(),
			Hop:          hop,
			OrderIndexID: grpIdx,
			Desc:         false,
			NullsFirst:   false,
			PKDesc:       false,
			Reverse:      false,
			Boundary:     nil,
			OrderLower:   nil,
			OrderUpper:   nil,
			NullOrder:    NullOrderAll,
			Where:        nil,
			LazyLinks:    nil,
			OrderSource:  nil,
			RowSource:    nil,
			ScanLimit:    UnlimitedPageScan(),
			Want:         opt.None[uint64](),
			Residual:     false,
			Columnar:     nil,
		}
		lazyOpts = CrossLinkPageOptions{
			Need:         codec.Every(),
			Hop:          hop,
			OrderIndexID: grpIdx,
			Desc:         false,
			NullsFirst:   false,
			PKDesc:       false,
			Reverse:      false,
			Boundary:     nil,
			OrderLower:   nil,
			OrderUpper:   nil,
			NullOrder:    NullOrderAll,
			Where:        EqPred{IndexID: keepIdx, Value: types.Int64Value(1)},
			LazyLinks: []AdaptiveLinkPred{{
				Link: BitmapLinkExpr{
					Hops: []scanplan.LinkHop[codec.Table, catalog.ReadSource]{{
						Origin: origins,
						Target: filters,
						Cols:   []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 2, Access: scanplan.LinkColIndex[catalog.ReadSource]{IndexID: fidIdx}}},
					}},
					Target: BitmapTargetPred{Expr: EqPred{IndexID: flagIdx, Value: types.Int64Value(1)}},
				},
			}},
			OrderSource: nil,
			RowSource:   nil,
			ScanLimit:   UnlimitedPageScan(),
			Want:        opt.None[uint64](),
			Residual:    false,
			Columnar:    nil,
		}
		return tx, origins, originRowPrefix, opts, lazyOpts
	}

	countOriginLookups := func(tx *bitmapMemTxn, prefix []byte) int {
		total := 0
		for k, cnt := range tx.lookupCounts {
			if bytes.HasPrefix([]byte(k), prefix) {
				total += cnt
			}
		}
		return total
	}

	cases := []struct {
		name              string
		includeThirdMatch bool
		withLazy          bool
		wantHasMore       bool
	}{
		{name: "MatchedWithoutLazyProbes", includeThirdMatch: true, withLazy: false, wantHasMore: true},
		{name: "MatchedWithLazyProbes", includeThirdMatch: true, withLazy: true, wantHasMore: true},
		{name: "UnmatchedLazyProbeMidTieGroup", includeThirdMatch: false, withLazy: true, wantHasMore: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx, origins, originRowPrefix, plainOpts, lazyOpts := build(t, tc.includeThirdMatch)
			opts := plainOpts
			if tc.withLazy {
				opts = lazyOpts
			}

			// Measure baseline bytes for emitting only the first row via PageStop.
			tx.resetCounters()
			stopRes, err := ScanCrossLinkPage(source.TransactionalScan(tx, tx), statement(t), origins, opts, func(_ codec.Row, _ types.Value, _ int) (PageAction, error) {
				return PageStop, nil
			})
			if err != nil {
				t.Fatalf("baseline PageStop: %v", err)
			}

			tx.resetCounters()
			var gotIDs []int64
			res, err := ScanCrossLinkPage(source.TransactionalScan(tx, tx), statement(t), origins, opts, func(row codec.Row, _ types.Value, _ int) (PageAction, error) {
				gotIDs = append(gotIDs, row.Values[0].AsInt64())
				return PageLookahead, nil
			})
			if err != nil {
				t.Fatalf("PageLookahead: %v", err)
			}
			if !slices.Equal(gotIDs, []int64{1}) {
				t.Fatalf("fn called for IDs %v, want [1] (must not invoke fn during PageLookahead)", gotIDs)
			}
			if res.HasMore != tc.wantHasMore {
				t.Fatalf("HasMore = %v, want %v", res.HasMore, tc.wantHasMore)
			}
			if res.CutOff {
				t.Fatalf("CutOff = true, want false")
			}
			if len(res.LastScannedRow) == 0 || res.LastScannedRow[0].AsInt64() != 1 {
				t.Fatalf("LastScannedRow = %v, want ID 1", res.LastScannedRow)
			}
			if lookups := countOriginLookups(tx, originRowPrefix); lookups != 1 {
				t.Fatalf("origin table_row lookups = %d, want 1 (must not fetch table_row during PageLookahead)", lookups)
			}
			if res.ScannedBytes != stopRes.ScannedBytes {
				t.Fatalf("ScannedBytes = %d, want %d (must not charge bytes during PageLookahead)", res.ScannedBytes, stopRes.ScannedBytes)
			}
		})
	}
}
