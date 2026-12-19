package access

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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

	targets := Prepare(catalog.TableRef{Def: targetsDef, Name: "public.targets"})
	origins := Prepare(catalog.TableRef{Def: originsDef, Name: "public.origins"})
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
		if err := Apply(tx, acct, &targets, "VALUES", Change{New: encoded(t, targets, r)}); err != nil {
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
		if err := Apply(tx, acct, &origins, "VALUES", Change{New: encoded(t, origins, r)}); err != nil {
			t.Fatal(err)
		}
	}

	hop := scanplan.LinkHop[Table, catalog.ReadSource]{
		Link:     catalog.Link{Columns: []catalog.ColumnID{2}},
		Origin:   origins,
		Target:   targets,
		Nullable: true,
		Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 1, Nullable: true, Access: scanplan.LinkColIndex[catalog.ReadSource]{Key: catalog.Key{Kind: catalog.IndexKeyKind, ID: uint32(tidIdx)}}}},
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
			_, err := ScanCrossLinkPage(tx, acct, origins, CrossLinkPageOptions{
				Hop:          hop,
				OrderIndexID: uint32(grpIdx),
				Desc:         tc.desc,
				NullsFirst:   tc.nullsFirst,
				PKDesc:       tc.pkDesc,
				Reverse:      tc.reverse,
				Boundary:     tc.boundary,
				ScanLimit:    PageScanNoLimit,
			}, func(row Row, _ types.Value, _ int) (PageAction, error) {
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
