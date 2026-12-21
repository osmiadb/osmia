package access

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestNullOrderModeAndOptionValidation(t *testing.T) {
	narrowCases := []struct {
		cur, next NullOrderMode
		want      NullOrderMode
		wantOK    bool
	}{
		{NullOrderAll, NullOrderAll, NullOrderAll, true},
		{NullOrderAll, NullOrderOnly, NullOrderOnly, true},
		{NullOrderAll, NullOrderExclude, NullOrderExclude, true},
		{NullOrderOnly, NullOrderAll, NullOrderOnly, true},
		{NullOrderOnly, NullOrderOnly, NullOrderOnly, true},
		{NullOrderOnly, NullOrderExclude, NullOrderOnly, false},
		{NullOrderExclude, NullOrderAll, NullOrderExclude, true},
		{NullOrderExclude, NullOrderExclude, NullOrderExclude, true},
		{NullOrderExclude, NullOrderOnly, NullOrderExclude, false},
		{0, NullOrderAll, 0, false},
		{NullOrderAll, 0, 0, false},
		{NullOrderOnly, 0, 0, false},
		{NullOrderExclude, 0, 0, false},
	}
	for _, tc := range narrowCases {
		got, ok := tc.cur.Narrow(tc.next)
		if ok != tc.wantOK || got != tc.want {
			t.Errorf("(%d).Narrow(%d) = (%d, %v), want (%d, %v)", tc.cur, tc.next, got, ok, tc.want, tc.wantOK)
		}
	}

	// Zero-value PageScanLimit resolves to DefaultPageScanLimit (never unlimited).
	var zeroLimit PageScanLimit
	resolved, err := zeroLimit.resolve()
	if err != nil {
		t.Fatalf("zero PageScanLimit.resolve(): %v", err)
	}
	if n, ok := resolved.Get(); !ok || n != pageScanLimit() {
		t.Fatalf("zero PageScanLimit.resolve() = %v, want Some(%d)", resolved, pageScanLimit())
	}
	if !UnlimitedPageScan().IsUnlimited() || DefaultPageScanLimit().IsUnlimited() || BytesPageScanLimit(64).IsUnlimited() {
		t.Fatalf("unexpected IsUnlimited results")
	}

	validBase := OrderPageOptions{
		OrderIndexID: 1,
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
		{"zero_null_order", func(o *OrderPageOptions) { o.NullOrder = 0 }},
		{"invalid_null_order", func(o *OrderPageOptions) { o.NullOrder = 99 }},
		{"zero_want", func(o *OrderPageOptions) { o.Want = opt.Some(uint64(0)) }},
		{"zero_bytes_limit", func(o *OrderPageOptions) { o.ScanLimit = BytesPageScanLimit(0) }},
		{"neg_bytes_limit", func(o *OrderPageOptions) { o.ScanLimit = BytesPageScanLimit(-1) }},
		{"invalid_limit_mode", func(o *OrderPageOptions) { o.ScanLimit = PageScanLimit{mode: 99} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := validBase
			tc.edit(&o)
			if _, err := o.validate(); err == nil {
				t.Fatalf("%s: expected validation error, got nil", tc.name)
			}
		})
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
		if err := rowwrite.Apply(tx, acct, &targets, "VALUES", rowwrite.Change{New: encoded(t, targets, r)}); err != nil {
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

	run := func(name string, where BitmapPredicate, nullOrder NullOrderMode, want opt.Val[uint64], residual bool, fn func(id int64) PageAction) ([]int64, error) {
		var ids []int64
		switch name {
		case "bitmap_forward", "bitmap_topk":
			_, err := ScanBitmapPage(source.TransactionalScan(tx, tx), statement(t), origins, BitmapPageOptions{
				OrderIndexID:   oGrpIdx,
				Desc:           false,
				NullsFirst:     false,
				PKDesc:         false,
				Reverse:        false,
				Boundary:       nil,
				OrderLower:     nil,
				OrderUpper:     nil,
				NullOrder:      nullOrder,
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
			_, err := ScanCrossLinkPage(source.TransactionalScan(tx, tx), statement(t), origins, CrossLinkPageOptions{
				Hop:          hop,
				OrderIndexID: tGrpIdx,
				Desc:         false,
				NullsFirst:   false,
				PKDesc:       false,
				Reverse:      false,
				Boundary:     nil,
				OrderLower:   nil,
				OrderUpper:   nil,
				NullOrder:    nullOrder,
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
	}{
		{"bitmap_forward", nil},
		{"bitmap_topk", EqPred{IndexID: flagIdx, Value: types.Int64Value(1)}},
		{"cross_link", nil},
	}
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			if _, err := run(m.name, m.where, 0, opt.None[uint64](), false, func(int64) PageAction { return PageContinue }); err == nil {
				t.Fatalf("expected error for zero NullOrderMode")
			}
			for _, nc := range []struct {
				mode NullOrderMode
				want []int64
			}{
				{NullOrderAll, []int64{1, 2, 3, 4, 5}},
				{NullOrderOnly, []int64{4, 5}},
				{NullOrderExclude, []int64{1, 2, 3}},
			} {
				got, err := run(m.name, m.where, nc.mode, opt.None[uint64](), false, func(int64) PageAction { return PageContinue })
				if err != nil {
					t.Fatalf("nullOrder=%d: %v", nc.mode, err)
				}
				if !slices.Equal(got, nc.want) {
					t.Fatalf("nullOrder=%d: got %v, want %v", nc.mode, got, nc.want)
				}
			}

			// Residual == false stops early at Want = 2 even when callback returns PageContinue.
			gotCap, err := run(m.name, m.where, NullOrderAll, opt.Some(uint64(2)), false, func(int64) PageAction { return PageContinue })
			if err != nil {
				t.Fatalf("Residual=false Want=2: %v", err)
			}
			if !slices.Equal(gotCap, []int64{1, 2}) {
				t.Fatalf("Residual=false Want=2: got %v, want [1 2]", gotCap)
			}

			// Residual == true disables Want early stop so callback can discard rows 1 and 2.
			gotAll, err := run(m.name, m.where, NullOrderAll, opt.Some(uint64(2)), true, func(int64) PageAction { return PageContinue })
			if err != nil {
				t.Fatalf("Residual=true Want=2: %v", err)
			}
			if !slices.Equal(gotAll, []int64{1, 2, 3, 4, 5}) {
				t.Fatalf("Residual=true Want=2: got %v, want [1 2 3 4 5]", gotAll)
			}

			var kept []int64
			_, err = run(m.name, m.where, NullOrderAll, opt.Some(uint64(2)), true, func(id int64) PageAction {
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
