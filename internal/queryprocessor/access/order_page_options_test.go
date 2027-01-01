package access

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestNullOrderModeAndOptionValidation(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	def := catalog.NewTable(640)
	if _, err := def.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("grp", ni64); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	grpIdx, err := def.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.t_opt"})
	grpKey := catalog.IndexKey(grpIdx)
	acct := statement(t)

	// Disjoint predicates on the same index collapse to Some(empty).
	for _, tc := range []struct {
		name  string
		where BitmapPredicate
	}{
		{"null_and_not_null", AndPred{Children: []BitmapPredicate{IsNullPred{IndexID: grpIdx}, NotPred{Child: IsNullPred{IndexID: grpIdx}}}}},
		{"null_and_eq", AndPred{Children: []BitmapPredicate{IsNullPred{IndexID: grpIdx}, EqPred{IndexID: grpIdx, Value: types.Int64Value(10)}}}},
		{"empty_range", RangePred{IndexID: grpIdx, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(20), Inclusive: true}}, Upper: []scanplan.Bound[types.Value]{{Value: types.Int64Value(10), Inclusive: true}}}},
		{"empty_in", InPred{IndexID: grpIdx, Values: nil}},
	} {
		if tc.name == "null_and_not_null" {
			// NOT does not narrow; check TakeKeys leaves it unnarrowed except for IS NULL.
			ks, rest, err := TakeKeys(tbl, acct, grpKey, tc.where)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			got, ok := ks.Get()
			if !ok || got.IsEmpty() || rest == nil {
				t.Fatalf("%s: got (ks=%v, rest=%T), want non-empty IS NULL KeySet and residual NOT", tc.name, ks, rest)
			}
			continue
		}
		ks, rest, err := TakeKeys(tbl, acct, grpKey, tc.where)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		got, ok := ks.Get()
		if !ok || !got.IsEmpty() {
			t.Fatalf("%s: got (ks=%v, rest=%T), want Some(empty)", tc.name, ks, rest)
		}
	}

	// Zero-value PageScanLimit resolves to DefaultPageScanLimit (never unlimited).
	var zeroLimit PageScanLimit
	resolved := zeroLimit.resolve()
	if n, ok := resolved.Get(); !ok || n != pageScanLimit() {
		t.Fatalf("zero PageScanLimit.resolve() = %v, want Some(%d)", resolved, pageScanLimit())
	}
	if !UnlimitedPageScan().IsUnlimited() || DefaultPageScanLimit().IsUnlimited() || mustBytesLimit(t, 64).IsUnlimited() {
		t.Fatalf("unexpected IsUnlimited results")
	}
	if _, err := BytesPageScanLimit(0); err == nil {
		t.Fatalf("BytesPageScanLimit(0): expected error, got nil")
	}
	if _, err := BytesPageScanLimit(-1); err == nil {
		t.Fatalf("BytesPageScanLimit(-1): expected error, got nil")
	}

	validBase := OrderPageOptions{
		OrderIndexID: 1,
		Desc:         false,
		NullsFirst:   false,
		PKDesc:       false,
		Reverse:      false,
		Boundary:     nil,
		Keys:         opt.None[scanplan.KeySet](),
		Where:        nil,
		LazyLinks:    nil,
		OrderSource:  nil,
		RowSource:    nil,
		ScanLimit:    DefaultPageScanLimit(),
		Want:         opt.None[uint64](),
		Residual:     false,
		Columnar:     nil,
	}
	if _, err := validBase.validate(); err != nil {
		t.Fatalf("valid options failed validation: %v", err)
	}
	for _, tc := range []struct {
		name string
		edit func(*OrderPageOptions)
	}{
		{"zero_want", func(o *OrderPageOptions) { o.Want = opt.Some(uint64(0)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := validBase
			tc.edit(&o)
			if _, err := o.validate(); err == nil {
				t.Fatalf("%s: expected validation error, got nil", tc.name)
			}
		})
	}

	// Wrong-space KeySet returns dberr.Internal from buildOrderPagePhases.
	pkSpace, err := tablekey.TableRowSpan(def.ID, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	spec, err := codec.BitmapIndexByID(def, grpIdx)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = buildOrderPagePhases(def.ID, spec, keyspace.NoTenant(), false, false, orderPhaseOptions{
		keys: opt.Some(scanplan.EmptyKeySet(pkSpace)),
	})
	var dbe *dberr.Error
	if !errors.As(err, &dbe) || dbe.Reason() != reasons.Internal {
		t.Fatalf("wrong-space KeySet err = %v, want InternalError", err)
	}
}

func TestOrderPageOptionsNullOrderAndResidualWantGuard(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}

	targetsDef := catalog.NewTable(641)
	for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "grp", Type: ni64}} {
		if _, err := targetsDef.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tGrpIdx, err := targetsDef.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}

	originsDef := catalog.NewTable(642)
	for _, c := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "tid", Type: ni64},
		{Name: "grp", Type: ni64},
		{Name: "flag", Type: i64},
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
	oGrpIdx, err := originsDef.AddIndex(3)
	if err != nil {
		t.Fatal(err)
	}
	flagIdx, err := originsDef.AddIndex(4)
	if err != nil {
		t.Fatal(err)
	}

	targets := codec.Prepare(catalog.TableRef{Def: targetsDef, Name: "public.targets"})
	origins := codec.Prepare(catalog.TableRef{Def: originsDef, Name: "public.origins"})
	tx := newBitmapMemTxn()
	acct := statement(t)

	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(10)},
		{types.Int64Value(2), types.Int64Value(20)},
		{types.Int64Value(3), types.Int64Value(30)},
		{types.Int64Value(4), types.Null()},
	} {
		if err := rowwrite.Apply(tx, acct, &targets, "VALUES", rowwrite.Change{New: checkedRow(t, targets, r)}); err != nil {
			t.Fatal(err)
		}
	}
	// Ordered by grp ASC NULLS LAST: 1 (10), 2 (20), 3 (30), 4 (NULL target grp), 5 (unset tid).
	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(1), types.Int64Value(10), types.Int64Value(1)},
		{types.Int64Value(2), types.Int64Value(2), types.Int64Value(20), types.Int64Value(1)},
		{types.Int64Value(3), types.Int64Value(3), types.Int64Value(30), types.Int64Value(1)},
		{types.Int64Value(4), types.Int64Value(4), types.Null(), types.Int64Value(1)},
		{types.Int64Value(5), types.Null(), types.Null(), types.Int64Value(1)},
	} {
		if err := rowwrite.Apply(tx, acct, &origins, "VALUES", rowwrite.Change{New: checkedRow(t, origins, r)}); err != nil {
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

	buildKeys := func(tbl codec.Table, idx catalog.IndexID, mode string) opt.Val[scanplan.KeySet] {
		t.Helper()
		space, err := tablekey.BitmapForwardSpan(tbl.Def.ID, idx, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		switch mode {
		case "all":
			return opt.None[scanplan.KeySet]()
		case "empty":
			return opt.Some(scanplan.EmptyKeySet(space))
		case "null_only":
			nullSpan, err := tablekey.BitmapForwardValueSpan(tbl.Def.ID, idx, keyspace.NoTenant(), tablekey.BitmapNull())
			if err != nil {
				t.Fatal(err)
			}
			ks, err := scanplan.KeySetOf(space, nullSpan)
			if err != nil {
				t.Fatal(err)
			}
			return opt.Some(ks)
		case "non_null":
			nonNullSpan, err := tablekey.BitmapForwardRangeSpan(tbl.Def.ID, idx, keyspace.NoTenant(), nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			ks, err := scanplan.KeySetOf(space, nonNullSpan)
			if err != nil {
				t.Fatal(err)
			}
			return opt.Some(ks)
		default:
			t.Fatalf("unknown mode %q", mode)
			return opt.None[scanplan.KeySet]()
		}
	}

	run := func(name string, where BitmapPredicate, keys opt.Val[scanplan.KeySet], want opt.Val[uint64], residual bool, fn func(id int64) PageAction) ([]int64, error) {
		var ids []int64
		switch name {
		case "bitmap_forward", "bitmap_topk":
			_, err := ScanBitmapPage(source.TransactionalScan(tx, tx), statement(t), origins, codec.Every(), BitmapPageOptions{
				OrderIndexID:   oGrpIdx,
				Desc:           false,
				NullsFirst:     false,
				PKDesc:         false,
				Reverse:        false,
				Boundary:       nil,
				Keys:           keys,
				Where:          where,
				LazyLinks:      nil,
				OrderSource:    nil,
				RowSource:      nil,
				ScanLimit:      UnlimitedPageScan(),
				Want:           want,
				Residual:       residual,
				Columnar:       nil,
				ThenBy:         nil,
				ExtraNullWhere: nil,
				Columns:        nil,
			}, func(row codec.Row, _ int) (PageAction, error) {
				id := row.Values[0].AsInt64()
				ids = append(ids, id)
				return fn(id), nil
			})
			return ids, err
		default:
			_, err := ScanCrossLinkPage(source.TransactionalScan(tx, tx), statement(t), origins, codec.Every(), CrossLinkPageOptions{
				Hop:          hop,
				OrderIndexID: tGrpIdx,
				Desc:         false,
				NullsFirst:   false,
				PKDesc:       false,
				Reverse:      false,
				Boundary:     nil,
				Keys:         keys,
				Where:        where,
				LazyLinks:    nil,
				OrderSource:  nil,
				RowSource:    nil,
				ScanLimit:    UnlimitedPageScan(),
				Want:         want,
				Residual:     residual,
				Columnar:     nil,
			}, func(row codec.Row, _ types.Value, _ int) (PageAction, error) {
				id := row.Values[0].AsInt64()
				ids = append(ids, id)
				return fn(id), nil
			})
			return ids, err
		}
	}

	modes := []struct {
		name  string
		where BitmapPredicate
		tbl   codec.Table
		idx   catalog.IndexID
	}{
		{"bitmap_forward", nil, origins, oGrpIdx},
		{"bitmap_topk", EqPred{IndexID: flagIdx, Value: types.Int64Value(1)}, origins, oGrpIdx},
		{"cross_link", nil, targets, tGrpIdx},
	}
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			for _, nc := range []struct {
				mode string
				want []int64
			}{
				{"all", []int64{1, 2, 3, 4, 5}},
				{"null_only", []int64{4, 5}},
				{"non_null", []int64{1, 2, 3}},
				{"empty", nil},
			} {
				got, err := run(m.name, m.where, buildKeys(m.tbl, m.idx, nc.mode), opt.None[uint64](), false, func(int64) PageAction { return PageContinue })
				if err != nil {
					t.Fatalf("keys=%s: %v", nc.mode, err)
				}
				if !slices.Equal(got, nc.want) {
					t.Fatalf("keys=%s: got %v, want %v", nc.mode, got, nc.want)
				}
			}

			// Residual == true disables Want bounding so callback can discard rows 1 and 2.
			gotAll, err := run(m.name, m.where, opt.None[scanplan.KeySet](), opt.Some(uint64(2)), true, func(int64) PageAction { return PageContinue })
			if err != nil {
				t.Fatalf("Residual=true Want=2: %v", err)
			}
			if !slices.Equal(gotAll, []int64{1, 2, 3, 4, 5}) {
				t.Fatalf("Residual=true Want=2: got %v, want [1 2 3 4 5]", gotAll)
			}

			var kept []int64
			_, err = run(m.name, m.where, opt.None[scanplan.KeySet](), opt.Some(uint64(2)), true, func(id int64) PageAction {
				if id > 2 {
					kept = append(kept, id)
				}
				if len(kept) == 2 {
					return PageStop
				}
				return PageContinue
			})
			if err != nil {
				t.Fatalf("Residual=true filter: %v", err)
			}
			if !slices.Equal(kept, []int64{3, 4}) {
				t.Fatalf("Residual=true filter: kept %v, want [3 4]", kept)
			}
		})
	}
}

// TestCrossLinkTieHeapBoundsPeakMemory verifies that ScanCrossLinkPage bounds
// tie-group memory with a top-K max-heap when Residual is false and gathers
// all ties when Residual is true, across both bitmap-indexed and PK-prefix
// origin tables.
func TestCrossLinkTieHeapBoundsPeakMemory(t *testing.T) {
	const totalTies = 120
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)

	for _, tc := range []struct {
		name          string
		indexedOrigin bool
		pkDesc        bool
	}{
		{"bitmap_asc", true, false},
		{"bitmap_desc", true, true},
		{"pk_prefix_asc", false, false},
		{"pk_prefix_desc", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			targetsDef := catalog.NewTable(651)
			for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "grp", Type: i64}} {
				if _, err := targetsDef.AddColumn(c.Name, c.Type); err != nil {
					t.Fatal(err)
				}
			}
			if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
				t.Fatal(err)
			}
			tGrpIdx, err := targetsDef.AddIndex(2)
			if err != nil {
				t.Fatal(err)
			}

			originsDef := catalog.NewTable(652)
			for _, c := range []catalog.Column{{Name: "tid", Type: i64}, {Name: "id", Type: i64}, {Name: "pad", Type: str}} {
				if _, err := originsDef.AddColumn(c.Name, c.Type); err != nil {
					t.Fatal(err)
				}
			}
			if tc.indexedOrigin {
				if err := originsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := originsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
					t.Fatal(err)
				}
			}
			var hopCol scanplan.LinkColSource[catalog.ReadSource] = scanplan.LinkColPKPrefix[catalog.ReadSource]{}
			if tc.indexedOrigin {
				tidIdx, err := originsDef.AddIndex(1)
				if err != nil {
					t.Fatal(err)
				}
				hopCol = scanplan.LinkColIndex[catalog.ReadSource]{IndexID: tidIdx}
			}

			targets := codec.Prepare(catalog.TableRef{Def: targetsDef, Name: "public.targets"})
			origins := codec.Prepare(catalog.TableRef{Def: originsDef, Name: "public.origins"})
			tx := newBitmapMemTxn()
			setup := statement(t)
			if err := rowwrite.Apply(tx, setup, &targets, "VALUES", rowwrite.Change{New: checkedRow(t, targets, []types.Value{types.Int64Value(1), types.Int64Value(10)})}); err != nil {
				t.Fatal(err)
			}
			for id := int64(1); id <= totalTies; id++ {
				if err := rowwrite.Apply(tx, setup, &origins, "VALUES", rowwrite.Change{New: checkedRow(t, origins, []types.Value{types.Int64Value(1), types.Int64Value(id), types.StringValue("x")})}); err != nil {
					t.Fatal(err)
				}
			}
			hop := scanplan.LinkHop[codec.Table, catalog.ReadSource]{
				Link:     catalog.Link{Columns: []catalog.ColumnID{1}},
				Origin:   origins,
				Target:   targets,
				Nullable: false,
				Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 0, Nullable: false, Access: hopCol}},
			}

			run := func(residual bool, fn func(id int64) PageAction) ([]int64, int64) {
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				var got []int64
				_, err := ScanCrossLinkPage(source.TransactionalScan(tx, tx), acct, origins, codec.Every(), CrossLinkPageOptions{
					Hop:          hop,
					OrderIndexID: tGrpIdx,
					Desc:         false,
					NullsFirst:   false,
					PKDesc:       tc.pkDesc,
					Reverse:      false,
					Boundary:     nil,
					Keys:         opt.None[scanplan.KeySet](),
					Where:        nil,
					LazyLinks:    nil,
					OrderSource:  nil,
					RowSource:    nil,
					ScanLimit:    UnlimitedPageScan(),
					Want:         opt.Some(uint64(3)),
					Residual:     residual,
					Columnar:     nil,
				}, func(row codec.Row, _ types.Value, _ int) (PageAction, error) {
					id := row.Values[1].AsInt64()
					got = append(got, id)
					return fn(id), nil
				})
				if err != nil {
					t.Fatalf("ScanCrossLinkPage(residual=%v): %v", residual, err)
				}
				return got, acct.PeakMemory()
			}

			var wantTop, wantAfterSkip []int64
			if tc.pkDesc {
				wantTop = []int64{120, 119, 118}
				wantAfterSkip = []int64{20, 19, 18}
			} else {
				wantTop = []int64{1, 2, 3}
				wantAfterSkip = []int64{101, 102, 103}
			}

			seen := 0
			gotTop, boundedPeak := run(false, func(int64) PageAction {
				seen++
				if seen == 3 {
					return PageStop
				}
				return PageContinue
			})
			if !slices.Equal(gotTop, wantTop) {
				t.Fatalf("bounded got %v, want %v", gotTop, wantTop)
			}

			var kept []int64
			skipped := 0
			_, unboundedPeak := run(true, func(id int64) PageAction {
				if skipped < 100 {
					skipped++
					return PageContinue
				}
				kept = append(kept, id)
				if len(kept) == 3 {
					return PageStop
				}
				return PageContinue
			})
			if !slices.Equal(kept, wantAfterSkip) {
				t.Fatalf("unbounded residual got %v, want %v", kept, wantAfterSkip)
			}
			if boundedPeak >= unboundedPeak {
				t.Fatalf("expected bounded tie heap peak memory (%d) < unbounded residual peak memory (%d)", boundedPeak, unboundedPeak)
			}
		})
	}

	t.Run("variable_size_pk_delta", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			indexedOrigin bool
			pkDesc        bool
			insertPKs     []string
			wantTop       []string
			keptIdx       [2]int
		}{
			{
				name:          "bitmap_asc",
				indexedOrigin: true,
				pkDesc:        false,
				// RowID order: 401B (root), 1B, 1B (delta=-400), 251B (delta=+250), 601B (delta=+600).
				insertPKs: []string{
					"z" + strings.Repeat("9", 400),
					"m",
					"c",
					"a" + strings.Repeat("1", 250),
					"b" + strings.Repeat("2", 600),
				},
				wantTop: []string{
					"a" + strings.Repeat("1", 250),
					"b" + strings.Repeat("2", 600),
				},
				keptIdx: [2]int{3, 4},
			},
			{
				name:          "pk_prefix_desc",
				indexedOrigin: false,
				pkDesc:        true,
				// Scan order is ascending PK: 401B (root), 1B, 1B (delta=-400), 251B (delta=+250), 601B (delta=+600).
				insertPKs: []string{
					"a" + strings.Repeat("1", 400),
					"b",
					"c",
					"d" + strings.Repeat("2", 250),
					"e" + strings.Repeat("3", 600),
				},
				wantTop: []string{
					"e" + strings.Repeat("3", 600),
					"d" + strings.Repeat("2", 250),
				},
				keptIdx: [2]int{3, 4},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				targetsDef := catalog.NewTable(661)
				for _, c := range []catalog.Column{{Name: "id", Type: i64}, {Name: "grp", Type: i64}} {
					if _, err := targetsDef.AddColumn(c.Name, c.Type); err != nil {
						t.Fatal(err)
					}
				}
				if err := targetsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
					t.Fatal(err)
				}
				tGrpIdx, err := targetsDef.AddIndex(2)
				if err != nil {
					t.Fatal(err)
				}

				originsDef := catalog.NewTable(662)
				for _, c := range []catalog.Column{{Name: "tid", Type: i64}, {Name: "id", Type: str}} {
					if _, err := originsDef.AddColumn(c.Name, c.Type); err != nil {
						t.Fatal(err)
					}
				}
				if tc.indexedOrigin {
					if err := originsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := originsDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
						t.Fatal(err)
					}
				}
				var (
					hopCol       scanplan.LinkColSource[catalog.ReadSource] = scanplan.LinkColPKPrefix[catalog.ReadSource]{}
					originTIDIdx catalog.IndexID
				)
				if tc.indexedOrigin {
					tidIdx, err := originsDef.AddIndex(1)
					if err != nil {
						t.Fatal(err)
					}
					originTIDIdx = tidIdx
					hopCol = scanplan.LinkColIndex[catalog.ReadSource]{IndexID: tidIdx}
				}

				targets := codec.Prepare(catalog.TableRef{Def: targetsDef, Name: "public.targets"})
				origins := codec.Prepare(catalog.TableRef{Def: originsDef, Name: "public.origins"})
				tx := newBitmapMemTxn()
				setup := statement(t)
				if err := rowwrite.Apply(tx, setup, &targets, "VALUES", rowwrite.Change{New: checkedRow(t, targets, []types.Value{types.Int64Value(1), types.Int64Value(10)})}); err != nil {
					t.Fatal(err)
				}
				for _, pk := range tc.insertPKs {
					if err := rowwrite.Apply(tx, setup, &origins, "VALUES", rowwrite.Change{New: checkedRow(t, origins, []types.Value{types.Int64Value(1), types.StringValue(pk)})}); err != nil {
						t.Fatal(err)
					}
				}
				hop := scanplan.LinkHop[codec.Table, catalog.ReadSource]{
					Link:     catalog.Link{Columns: []catalog.ColumnID{1}},
					Origin:   origins,
					Target:   targets,
					Nullable: false,
					Cols:     []scanplan.LinkCol[catalog.ReadSource]{{ColPos: 0, Nullable: false, Access: hopCol}},
				}

				// Compute exact expected chunk, origin bitmap, and kept tie bytes from stored keys.
				tkt, err := codec.KeyTenant(targets.Def, targets.Tenant)
				if err != nil {
					t.Fatal(err)
				}
				fwdPrefix, err := tablekey.IndexEntryPrefix(targets.Def.ID, tGrpIdx, tkt)
				if err != nil {
					t.Fatal(err)
				}
				idxSpan, err := tablekey.IndexEntrySpan(targets.Def.ID, tGrpIdx, tkt.Scope())
				if err != nil {
					t.Fatal(err)
				}
				var chunkBytes int64
				if err := tx.Scan(nil, idxSpan.Start, idxSpan.End, func(key, val []byte) error {
					if len(key) > len(fwdPrefix) && key[len(fwdPrefix)] == 0x00 {
						chunkBytes += int64(len(val))
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				okt, err := codec.KeyTenant(origins.Def, origins.Tenant)
				if err != nil {
					t.Fatal(err)
				}
				var (
					originBMBytes int64
					keptHeld      int64
				)
				keptSet := map[string]bool{
					tc.insertPKs[tc.keptIdx[0]]: true,
					tc.insertPKs[tc.keptIdx[1]]: true,
				}
				if tc.indexedOrigin {
					bm := bitmap.NewRoaring()
					origFwdPrefix, err := tablekey.IndexEntryPrefix(origins.Def.ID, originTIDIdx, okt)
					if err != nil {
						t.Fatal(err)
					}
					origIdxSpan, err := tablekey.IndexEntrySpan(origins.Def.ID, originTIDIdx, okt.Scope())
					if err != nil {
						t.Fatal(err)
					}
					origChunks := 0
					if err := tx.Scan(nil, origIdxSpan.Start, origIdxSpan.End, func(key, val []byte) error {
						if len(key) > len(origFwdPrefix) && key[len(origFwdPrefix)] == 0x00 {
							origChunks++
							return bm.AddChunk(0, val)
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					if origChunks != 1 {
						t.Fatalf("expected 1 forward chunk on origins.tid, got %d", origChunks)
					}
					mapSpan, err := tablekey.RowIdMapSpan(origins.Def.ID, okt.Scope())
					if err != nil {
						t.Fatal(err)
					}
					if err := tx.Scan(nil, mapSpan.Start, mapSpan.End, func(key, pkBytes []byte) error {
						rowKey, err := tablekey.TableRowPrefix(origins.Def.ID, okt)
						if err != nil {
							return err
						}
						rowKey = append(rowKey, pkBytes...)
						rowVal, found, err := tx.Lookup(rowKey)
						if err != nil || !found {
							t.Fatalf("Lookup(%x): found=%v err=%v", rowKey, found, err)
						}
						st, err := origins.DecodeStored(rowKey, rowVal)
						if err != nil {
							return err
						}
						kvRow, err := st.Row(nil, codec.Every())
						if err != nil {
							return err
						}
						vals := kvRow.Values()
						if keptSet[vals[1].AsString()] {
							keptHeld += int64(account.BitmapOrderEntryOverhead + len(key) + len(pkBytes))
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					// Mirror pullBackHop, which populates out via Or(acc).
					out := bitmap.NewRoaring()
					out.Or(bm)
					originBMBytes = out.ByteSize()
				} else {
					rowSpan, err := tablekey.TableRowSpan(origins.Def.ID, okt.Scope())
					if err != nil {
						t.Fatal(err)
					}
					if err := tx.Scan(nil, rowSpan.Start, rowSpan.End, func(key, val []byte) error {
						st, err := origins.DecodeStored(key, val)
						if err != nil {
							return err
						}
						kvRow, err := st.Row(nil, codec.Every())
						if err != nil {
							return err
						}
						vals := kvRow.Values()
						if keptSet[vals[1].AsString()] {
							keptHeld += int64(account.BitmapOrderEntryOverhead + len(key) + len(val))
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				}
				targetPKHeld := int64(account.ValuesMemorySize([]types.Value{types.Int64Value(1)}))
				wantCallbackMem := chunkBytes + targetPKHeld + keptHeld
				wantPeakMem := chunkBytes + targetPKHeld + originBMBytes + keptHeld

				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				var (
					got         []string
					callbackMem int64
				)
				_, err = ScanCrossLinkPage(source.TransactionalScan(tx, tx), acct, origins, codec.Every(), CrossLinkPageOptions{
					Hop:          hop,
					OrderIndexID: tGrpIdx,
					Desc:         false,
					NullsFirst:   false,
					PKDesc:       tc.pkDesc,
					Reverse:      false,
					Boundary:     nil,
					Keys:         opt.None[scanplan.KeySet](),
					Where:        nil,
					LazyLinks:    nil,
					OrderSource:  nil,
					RowSource:    nil,
					ScanLimit:    UnlimitedPageScan(),
					Want:         opt.Some(uint64(2)),
					Residual:     false,
					Columnar:     nil,
				}, func(row codec.Row, _ types.Value, _ int) (PageAction, error) {
					if len(got) == 0 {
						callbackMem = acct.Memory()
					}
					got = append(got, row.Values[1].AsString())
					if len(got) == 2 {
						return PageStop, nil
					}
					return PageContinue, nil
				})
				if err != nil {
					t.Fatalf("ScanCrossLinkPage: %v", err)
				}
				if !slices.Equal(got, tc.wantTop) {
					t.Fatalf("got %q, want %q", got, tc.wantTop)
				}
				if callbackMem != wantCallbackMem {
					t.Fatalf("callback acct.Memory() = %d, want %d", callbackMem, wantCallbackMem)
				}
				if acct.Memory() != 0 {
					t.Fatalf("final acct.Memory() = %d, want 0", acct.Memory())
				}
				if acct.PeakMemory() != wantPeakMem {
					t.Fatalf("acct.PeakMemory() = %d, want %d", acct.PeakMemory(), wantPeakMem)
				}
			})
		}
	})
}
