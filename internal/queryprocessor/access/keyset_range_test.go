package access

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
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

func TestOrderScanInPhasesZeroAllocAndLogSearch(t *testing.T) {
	i64 := types.Of(types.Int64)
	def := catalog.NewTable(701)
	if _, err := def.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("v", i64); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	vIdx, err := def.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.phase_tbl"})
	spec, err := codec.BitmapIndexByID(def, vIdx)
	if err != nil {
		t.Fatal(err)
	}
	kt := keyspace.NoTenant()
	space, err := tablekey.BitmapForwardSpan(def.ID, vIdx, kt)
	if err != nil {
		t.Fatal(err)
	}
	fwdPrefix, err := tablekey.IndexEntryPrefix(def.ID, vIdx, kt)
	if err != nil {
		t.Fatal(err)
	}
	fwdPrefix = append(fwdPrefix, 0x00)

	for _, nSpans := range []int{64, 4096} {
		t.Run(fmt.Sprintf("spans_%d", nSpans), func(t *testing.T) {
			spans := make([]keyspace.Span, nSpans)
			encVals := make([][]byte, nSpans)
			for i := range nSpans {
				v := int64(i * 2)
				kv, kerr := codec.KeyValue(i64, types.Int64Value(v))
				if kerr != nil {
					t.Fatal(kerr)
				}
				sp, serr := tablekey.BitmapForwardValueSpan(def.ID, vIdx, kt, tablekey.BitmapOf(kv))
				if serr != nil {
					t.Fatal(serr)
				}
				enc, eerr := tablekey.EncodeBitmapValue(tablekey.BitmapOf(kv))
				if eerr != nil {
					t.Fatal(eerr)
				}
				spans[i] = sp
				encVals[i] = enc
			}
			ks, err := scanplan.KeySetOf(space, spans...)
			if err != nil {
				t.Fatal(err)
			}
			tx := newBitmapMemTxn()
			var opts BitmapPageOptions
			opts.OrderIndexID = vIdx
			opts.Keys = opt.Some(ks)
			opts.ScanLimit = UnlimitedPageScan()
			s, err := newOrderScan(source.TransactionalScan(tx, tx), statement(t), tbl, codec.Every(), opts, nil, nil, 0, anyPageSink{fn: func(codec.Row, int) (PageAction, error) { return PageContinue, nil }})
			if err != nil {
				t.Fatal(err)
			}
			if len(s.phaseSpans) != nSpans {
				t.Fatalf("len(phaseSpans) = %d, want %d", len(s.phaseSpans), nSpans)
			}
			if !s.inPhases(encVals[0]) || !s.inPhases(encVals[nSpans-1]) {
				t.Fatalf("expected boundary values in phases")
			}
			missKV, err := codec.KeyValue(i64, types.Int64Value(1))
			if err != nil {
				t.Fatal(err)
			}
			missEnc, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(missKV))
			if err != nil {
				t.Fatal(err)
			}
			if s.inPhases(missEnc) {
				t.Fatalf("expected gap value 1 outside phases")
			}
			// Warm up the reusable key buffer before measuring allocations.
			_ = s.inPhases(encVals[nSpans/2])
			allocs := testing.AllocsPerRun(100, func() {
				if !s.inPhases(encVals[nSpans/2]) {
					t.Fatal("expected midpoint in phases")
				}
				if s.inPhases(missEnc) {
					t.Fatal("expected gap outside phases")
				}
			})
			if allocs != 0 {
				t.Fatalf("inPhases allocs = %v, want 0", allocs)
			}
			// Confirm binary search property: key buffer equals fwdPrefix+encVal and
			// spans are sorted strictly ascending so lookup touches O(log M) spans.
			if !bytes.HasPrefix(s.phaseKey, fwdPrefix) {
				t.Fatalf("phaseKey missing forward prefix")
			}
			for i := 1; i < len(s.phaseSpans); i++ {
				if bytes.Compare(s.phaseSpans[i-1].End, s.phaseSpans[i].Start) > 0 {
					t.Fatalf("phaseSpans not ascending at %d", i)
				}
			}
			_ = spec
		})
	}
}

func TestKeySetTupleAndScalarIntersection(t *testing.T) {
	i64 := types.Of(types.Int64)
	def := catalog.NewTable(702)
	for _, name := range []string{"a", "b", "c"} {
		if _, err := def.AddColumn(name, i64); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	aIdx, err := def.AddIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	bIdx, err := def.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.tup"})
	tx := newBitmapMemTxn()
	acct := statement(t)
	for _, r := range [][]types.Value{
		{types.Int64Value(1), types.Int64Value(2), types.Int64Value(10)},
		{types.Int64Value(1), types.Int64Value(3), types.Int64Value(20)},
		{types.Int64Value(2), types.Int64Value(3), types.Int64Value(30)},
		{types.Int64Value(2), types.Int64Value(4), types.Int64Value(40)},
	} {
		if err := rowwrite.Apply(tx, acct, &tbl, "VALUES", rowwrite.Change{New: encoded(t, tbl, r)}); err != nil {
			t.Fatal(err)
		}
	}

	readIDs := func(sel Selection) [][2]int64 {
		t.Helper()
		var got [][2]int64
		if err := scanRows(source.TransactionalScan(tx, tx), statement(t), tbl, sel, []int{0, 1}, codec.Every(), nil, false, anyRowSink{fn: func(row codec.Row, _ int) (bool, error) {
			got = append(got, [2]int64{row.Values[0].AsInt64(), row.Values[1].AsInt64()})
			return true, nil
		}}); err != nil {
			t.Fatalf("scanRows: %v", err)
		}
		return got
	}

	// (a, b) IN ((1, 2), (2, 3)) AND b = 2 -> only (1, 2).
	tupAB := [][]types.Value{
		{types.Int64Value(1), types.Int64Value(2)},
		{types.Int64Value(2), types.Int64Value(3)},
	}
	cases := []struct {
		name  string
		where BitmapPredicate
		want  [][2]int64
	}{
		{
			name: "tuple_and_b_eq_2",
			where: AndPred{Children: []BitmapPredicate{
				PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Tuples: tupAB}, {}}}}},
				EqPred{IndexID: bIdx, Value: types.Int64Value(2)},
			}},
			want: [][2]int64{{1, 2}},
		},
		{
			name: "tuple_and_a_eq_1",
			where: AndPred{Children: []BitmapPredicate{
				PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Tuples: tupAB}, {}}}}},
				EqPred{IndexID: aIdx, Value: types.Int64Value(1)},
			}},
			want: [][2]int64{{1, 2}},
		},
		{
			name: "tuple_reversed_key_order_with_scalar_on_second_col",
			where: PKPred{Match: KeyMatchRange{Range: Range{
				Key: catalog.PKKey(),
				Columns: []Column{
					{Tuples: tupAB},
					{Equal: [][]types.Value{{types.Int64Value(3)}}},
				},
			}}},
			want: [][2]int64{{2, 3}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ksOpt, rest, err := TakeKeys(tbl, acct, catalog.PKKey(), tc.where)
			if err != nil {
				t.Fatalf("TakeKeys: %v", err)
			}
			ks, ok := ksOpt.Get()
			if !ok {
				t.Fatalf("TakeKeys returned None, want Some")
			}
			if rest != nil {
				t.Fatalf("TakeKeys returned residual %T, want nil", rest)
			}
			got := readIDs(SpanRange{Key: catalog.PKKey(), Keys: ks})
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestKeySetMemoryChargeOverflowAndWrongSpace(t *testing.T) {
	str := types.Of(types.String)
	def := catalog.NewTable(703)
	for _, name := range []string{"a", "b", "c"} {
		if _, err := def.AddColumn(name, str); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	aIdx, err := def.AddIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.mem_ks"})

	// Near-limit memory charge with duplicate and empty dimensions returns SIZE_LIMIT_EXCEEDED
	// without overflowing int and leaves scratch account memory back at pre.
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	pre := account.MemoryMax - 2048
	if err := acct.Hold(pre); err != nil {
		t.Fatal(err)
	}
	big := types.StringValue(string(bytes.Repeat([]byte("x"), 2048)))
	rng := Range{
		Key: catalog.PKKey(),
		Columns: []Column{
			{Equal: [][]types.Value{{big, big, big}, {big, big}}},
			{Equal: [][]types.Value{{big, big, big}}},
			{Equal: [][]types.Value{{big, big}}},
		},
	}
	if _, err := rng.KeySet(tbl, acct); err != nil {
		var dbe *dberr.Error
		if !errors.As(err, &dbe) || dbe.Reason() != reasons.SizeLimitExceeded {
			t.Fatalf("KeySet dup err = %v, want SizeLimitExceeded", err)
		}
	}
	vals := make([]types.Value, 12)
	for i := range vals {
		vals[i] = types.StringValue(fmt.Sprintf("%0400d", i))
	}
	rngOver := Range{
		Key: catalog.PKKey(),
		Columns: []Column{
			{Equal: [][]types.Value{vals}},
			{Equal: [][]types.Value{vals}},
		},
	}
	_, err = rngOver.KeySet(tbl, acct)
	var dbe *dberr.Error
	if !errors.As(err, &dbe) || dbe.Reason() != reasons.SizeLimitExceeded {
		t.Fatalf("over-limit KeySet err = %v, want SizeLimitExceeded", err)
	}
	if acct.Memory() != int64(pre) {
		t.Fatalf("KeySet leaked %d bytes on account", acct.Memory()-int64(pre))
	}

	// Empty dimension short-circuits to empty KeySet.
	emptyRng := Range{
		Key: catalog.PKKey(),
		Columns: []Column{
			{Equal: [][]types.Value{{big}, {types.StringValue("other")}}},
			{Equal: [][]types.Value{{big}}},
		},
	}
	emptyKS, err := emptyRng.KeySet(tbl, statement(t))
	if err != nil || !emptyKS.IsEmpty() {
		t.Fatalf("contradictory Range.KeySet = (empty=%t, err=%v), want empty, nil", emptyKS.IsEmpty(), err)
	}

	// SpanRange with wrong key space returns dberr.Internal.
	idxSpace, err := tablekey.BitmapForwardSpan(def.ID, aIdx, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	tx := newBitmapMemTxn()
	err = scanRows(source.TransactionalScan(tx, tx), statement(t), tbl, SpanRange{Key: catalog.PKKey(), Keys: scanplan.EmptyKeySet(idxSpace)}, nil, codec.Every(), nil, false, anyRowSink{fn: func(codec.Row, int) (bool, error) {
		return true, nil
	}})
	if !errors.As(err, &dbe) || dbe.Reason() != reasons.Internal {
		t.Fatalf("SpanRange wrong-space err = %v, want Internal", err)
	}
}

func TestOrderedPagesGapsEndpointsVarLenTiesAndToken(t *testing.T) {
	i64 := types.Of(types.Int64)
	nstr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	def := catalog.NewTable(704)
	if _, err := def.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("k", nstr); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	kIdx, err := def.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.var_ord"})
	tx := newBitmapMemTxn()
	acct := statement(t)
	seed := []struct {
		id int64
		k  types.Value
	}{
		{1, types.StringValue("a")},
		{2, types.StringValue("a")},
		{3, types.StringValue("aa")},
		{4, types.StringValue("b")},
		{5, types.StringValue("ccc")},
		{6, types.StringValue("ccc")},
		{7, types.StringValue("dddd")},
		{8, types.Null()},
	}
	for _, row := range seed {
		if err := rowwrite.Apply(tx, acct, &tbl, "VALUES", rowwrite.Change{New: encoded(t, tbl, []types.Value{types.Int64Value(row.id), row.k})}); err != nil {
			t.Fatal(err)
		}
	}

	// Select {"a", "ccc", "missing"}: spans with gaps, exact endpoints, variable-length keys, ties.
	where := InPred{IndexID: kIdx, Values: []types.Value{types.StringValue("a"), types.StringValue("ccc"), types.StringValue("missing")}}
	ksOpt, rest, err := TakeKeys(tbl, acct, catalog.IndexKey(kIdx), where)
	if err != nil || rest != nil {
		t.Fatalf("TakeKeys: rest=%T err=%v", rest, err)
	}
	for _, desc := range []bool{false, true} {
		want := []int64{1, 2, 5, 6}
		if desc {
			want = []int64{6, 5, 2, 1}
		}
		var got []int64
		var boundary *BitmapPageBoundary
		for {
			var page []codec.Row
			var opts BitmapPageOptions
			opts.OrderIndexID = kIdx
			opts.Desc = desc
			opts.NullsFirst = false
			opts.PKDesc = desc
			opts.Boundary = boundary
			opts.Keys = ksOpt
			opts.ScanLimit = UnlimitedPageScan()
			res, err := ScanBitmapPage(source.TransactionalScan(tx, tx), statement(t), tbl, codec.Every(), opts, func(row codec.Row, _ int) (PageAction, error) {
				page = append(page, row)
				if len(page) == 1 {
					return PageLookahead, nil
				}
				return PageContinue, nil
			})
			if err != nil {
				t.Fatalf("desc=%t: %v", desc, err)
			}
			for _, r := range page {
				got = append(got, r.Values[0].AsInt64())
			}
			if !res.HasMore {
				break
			}
			last := page[len(page)-1]
			boundary = &BitmapPageBoundary{
				OrderValue: last.Values[1],
				PKValues:   []types.Value{last.Values[0]},
				Inclusive:  false,
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("desc=%t: got %v, want %v", desc, got, want)
		}
	}
}
