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
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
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

	var cmpsBySize [2]int
	for idx, nSpans := range []int{64, 4096} {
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
			missKV, err := codec.KeyValue(i64, types.Int64Value(1))
			if err != nil {
				t.Fatal(err)
			}
			missEnc, err := tablekey.EncodeBitmapValue(tablekey.BitmapOf(missKV))
			if err != nil {
				t.Fatal(err)
			}
			beforeCmps := s.phaseCmps
			if !s.inPhases(encVals[0]) || !s.inPhases(encVals[nSpans-1]) {
				t.Fatalf("expected boundary values in phases")
			}
			if !s.inPhases(encVals[nSpans/2]) {
				t.Fatalf("expected midpoint in phases")
			}
			if s.inPhases(missEnc) {
				t.Fatalf("expected gap value 1 outside phases")
			}
			cmpsBySize[idx] = s.phaseCmps - beforeCmps
			if cmpsBySize[idx] == 0 {
				t.Fatalf("phaseCmps recorded 0 comparisons for %d spans", nSpans)
			}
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
			// spans are sorted strictly ascending.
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
	if cmpsBySize[0] > 4*8 || cmpsBySize[1] > 4*14 || cmpsBySize[1] > 3*cmpsBySize[0] {
		t.Fatalf("inPhases comparisons grew super-logarithmically: 64 spans=%d, 4096 spans=%d", cmpsBySize[0], cmpsBySize[1])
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

	// Tight memory budget that ONLY the deduplicated product (1 span) fits:
	// the raw duplicate Cartesian product (5*3*2 = 30 spans) exceeds 64 KiB.
	big := types.StringValue(string(bytes.Repeat([]byte("x"), 2048)))
	rng := Range{
		Key: catalog.PKKey(),
		Columns: []Column{
			{Equal: [][]types.Value{{big, big, big}, {big, big}}},
			{Equal: [][]types.Value{{big, big, big}}},
			{Equal: [][]types.Value{{big, big}}},
		},
	}
	probeAcct := statement(t)
	if _, err := rng.KeySet(tbl, probeAcct); err != nil {
		t.Fatalf("probe dup KeySet: %v", err)
	}
	dedupPeak := probeAcct.PeakMemory()
	// Budget allows the deduplicated peak plus 4 KiB headroom, far below raw 30x (~740 KiB).
	budget := int(dedupPeak) + 4096
	if budget >= 128*1024 {
		t.Fatalf("deduplicated PeakMemory unexpectedly high: %d bytes", dedupPeak)
	}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	pre := account.MemoryMax - budget
	if err := acct.Hold(pre); err != nil {
		t.Fatal(err)
	}
	ksDup, err := rng.KeySet(tbl, acct)
	if err != nil {
		t.Fatalf("deduplicated multi-col IN must succeed under tight budget %d: %v", budget, err)
	}
	if ksDup.Len() != 1 {
		t.Fatalf("deduplicated KeySet len = %d, want 1", ksDup.Len())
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

func TestKeySetDecimalTupleBounds(t *testing.T) {
	i64 := types.Of(types.Int64)
	decType, err := types.DecimalOf(5, 1)
	if err != nil {
		t.Fatal(err)
	}
	def := catalog.NewTable(710)
	if _, err := def.AddColumn("a", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("b", decType); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.dec_tup"})
	mustDec := func(s string) types.Value {
		d, derr := decimal.Parse(s)
		if derr != nil {
			t.Fatalf("decimal.Parse(%q): %v", s, derr)
		}
		return types.DecimalValue(d)
	}
	d12 := mustDec("1.2")
	cases := []struct {
		name      string
		col       Column
		wantEmpty bool
	}{
		{"gt_1_15_keeps", Column{Lower: []scanplan.Bound[types.Value]{{Value: mustDec("1.15"), Inclusive: false}}}, false},
		{"lt_1_25_keeps", Column{Upper: []scanplan.Bound[types.Value]{{Value: mustDec("1.25"), Inclusive: false}}}, false},
		{"ge_1_15_keeps", Column{Lower: []scanplan.Bound[types.Value]{{Value: mustDec("1.15"), Inclusive: true}}}, false},
		{"le_1_25_keeps", Column{Upper: []scanplan.Bound[types.Value]{{Value: mustDec("1.25"), Inclusive: true}}}, false},
		{"gt_1_2_drops", Column{Lower: []scanplan.Bound[types.Value]{{Value: d12, Inclusive: false}}}, true},
		{"lt_1_2_drops", Column{Upper: []scanplan.Bound[types.Value]{{Value: d12, Inclusive: false}}}, true},
		{"gt_1_25_drops", Column{Lower: []scanplan.Bound[types.Value]{{Value: mustDec("1.25"), Inclusive: false}}}, true},
		{"lt_1_15_drops", Column{Upper: []scanplan.Bound[types.Value]{{Value: mustDec("1.15"), Inclusive: false}}}, true},
		{"within_1_15_1_25_keeps", Column{Within: []Interval{{Lo: mustDec("1.15"), Hi: mustDec("1.25")}}}, false},
		{"within_1_21_1_24_drops", Column{Within: []Interval{{Lo: mustDec("1.21"), Hi: mustDec("1.24")}}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ks, err := (Range{
				Key: catalog.PKKey(),
				Columns: []Column{
					{Tuples: [][]types.Value{{types.Int64Value(1), d12}}},
					tc.col,
				},
			}).KeySet(tbl, statement(t))
			if err != nil {
				t.Fatalf("KeySet: %v", err)
			}
			if ks.IsEmpty() != tc.wantEmpty {
				t.Fatalf("IsEmpty() = %t, want %t", ks.IsEmpty(), tc.wantEmpty)
			}
		})
	}
}

func TestTakeKeysLinearMemoryScaling(t *testing.T) {
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)
	def := catalog.NewTable(711)
	if _, err := def.AddColumn("s", str); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	sIdx, err := def.AddIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	idIdx, err := def.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.lin_mem"})

	// 1,000 ints in IN must succeed.
	intVals := make([]types.Value, 1000)
	for i := range intVals {
		intVals[i] = types.Int64Value(int64(i))
	}
	if ks, _, err := TakeKeys(tbl, statement(t), catalog.IndexKey(idIdx), InPred{IndexID: idIdx, Values: intVals}); err != nil || !ks.IsSome() {
		t.Fatalf("InPred(1000 ints): hasKS=%t err=%v", ks.IsSome(), err)
	}

	mustKS := func(t *testing.T, v opt.Val[scanplan.KeySet]) scanplan.KeySet {
		t.Helper()
		ks, ok := v.Get()
		if !ok {
			t.Fatalf("expected Some(KeySet), got None")
		}
		return ks
	}
	measure := func(n int, build func(vals []types.Value) BitmapPredicate) int64 {
		t.Helper()
		vals := make([]types.Value, n)
		for i := range n {
			vals[i] = types.StringValue(fmt.Sprintf("%040d", i))
		}
		acct := statement(t)
		ks, _, err := TakeKeys(tbl, acct, catalog.IndexKey(sIdx), build(vals))
		if err != nil {
			t.Fatalf("TakeKeys(n=%d): %v", n, err)
		}
		if gotLen := mustKS(t, ks).Len(); gotLen != n {
			t.Fatalf("TakeKeys(n=%d): len=%d, want %d", n, gotLen, n)
		}
		return acct.PeakMemory()
	}

	for _, tc := range []struct {
		name  string
		build func([]types.Value) BitmapPredicate
	}{
		{"in_pred", func(vs []types.Value) BitmapPredicate { return InPred{IndexID: sIdx, Values: vs} }},
		{"or_pred", func(vs []types.Value) BitmapPredicate {
			ors := make([]BitmapPredicate, len(vs))
			for i, v := range vs {
				ors[i] = EqPred{IndexID: sIdx, Value: v}
			}
			return OrPred{Children: ors}
		}},
		{"index_col_keyset_equal", func(vs []types.Value) BitmapPredicate {
			return PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Equal: [][]types.Value{vs}}}}}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p1k := measure(1000, tc.build)
			p5k := measure(5000, tc.build)
			p10k := measure(10000, tc.build)
			if p5k == 0 || float64(p10k)/float64(p5k) > 2.6 {
				t.Fatalf("%s PeakMemory non-linear: 1k=%d, 5k=%d, 10k=%d (ratio 10k/5k=%.2f)", tc.name, p1k, p5k, p10k, float64(p10k)/float64(p5k))
			}
		})
	}
}

func TestTakeKeysUniquePredWithinAndCompositeOr(t *testing.T) {
	i64 := types.Of(types.Int64)
	def := catalog.NewTable(712)
	for _, name := range []string{"a", "b", "c"} {
		if _, err := def.AddColumn(name, i64); err != nil {
			t.Fatal(err)
		}
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	uqB, err := def.AddUnique("uq_b", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	uqBC, err := def.AddUnique("uq_bc", []catalog.ColumnID{2, 3})
	if err != nil {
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
	cIdx, err := def.AddIndex(3)
	if err != nil {
		t.Fatal(err)
	}
	tbl := codec.Prepare(catalog.TableRef{Def: def, Name: "public.tk_r1"})
	acct := statement(t)

	// F3: unconsumed UniquePred leaves must remain in rest.
	uqB20 := UniquePred{
		Key:   catalog.UniqueKey(uqB),
		Match: KeyMatchRange{Range: Range{Key: catalog.UniqueKey(uqB), Columns: []Column{{Equal: [][]types.Value{{types.Int64Value(20)}}}}}},
	}
	if ks, rest, err := TakeKeys(tbl, acct, catalog.PKKey(), uqB20); err != nil || ks.IsSome() || rest == nil {
		t.Fatalf("UniquePred(b=20) = (hasKS=%t, rest=%#v, err=%v), want (false, non-nil, nil)", ks.IsSome(), rest, err)
	}
	uqBC12 := UniquePred{
		Key: catalog.UniqueKey(uqBC),
		Match: KeyMatchRange{Range: Range{Key: catalog.UniqueKey(uqBC), Columns: []Column{
			{Equal: [][]types.Value{{types.Int64Value(1)}}},
			{Equal: [][]types.Value{{types.Int64Value(2)}}},
		}}},
	}
	if ks, rest, err := TakeKeys(tbl, acct, catalog.PKKey(), uqBC12); err != nil || ks.IsSome() || rest == nil {
		t.Fatalf("UniquePred(b=1,c=2) = (hasKS=%t, rest=%#v, err=%v), want (false, non-nil, nil)", ks.IsSome(), rest, err)
	}
	aGt0 := PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(0), Inclusive: false}}}}}}}
	if ks, rest, err := TakeKeys(tbl, acct, catalog.PKKey(), AndPred{Children: []BitmapPredicate{aGt0, uqB20}}); err != nil || !ks.IsSome() || rest == nil {
		t.Fatalf("a>0 AND UniquePred(b=20) = (hasKS=%t, rest=%#v, err=%v), want (true, non-nil, nil)", ks.IsSome(), rest, err)
	}
	// When UniquePred is only partially covered by prefixLen=2 (a=1 AND b>2 AND UniquePred(b=1,c=2)? Use Range on b>2 + c=2).
	aEq1 := PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Equal: [][]types.Value{{types.Int64Value(1)}}}}}}}
	bGt2 := RangePred{IndexID: bIdx, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(2), Inclusive: false}}}
	uqBCGe := UniquePred{
		Key: catalog.UniqueKey(uqBC),
		Match: KeyMatchRange{Range: Range{Key: catalog.UniqueKey(uqBC), Columns: []Column{
			{Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(3), Inclusive: true}}},
		}}},
	}
	// b>=3 is fully covered by prefixLen=2 (a=1, b>2): consumed cleanly with rest==nil.
	if ks, rest, err := TakeKeys(tbl, acct, catalog.PKKey(), AndPred{Children: []BitmapPredicate{aEq1, bGt2, uqBCGe}}); err != nil || !ks.IsSome() || rest != nil {
		t.Fatalf("a=1 AND b>2 AND UniquePred(b>=3) = (hasKS=%t, rest=%#v, err=%v), want (true, nil, nil)", ks.IsSome(), rest, err)
	}
	// b=1 is at col 1 (< prefixLen=2), c=2 is at col 2 (>= prefixLen=2): UniquePred(b>=1, c=2) stays in rest.
	if ks, rest, err := TakeKeys(tbl, acct, catalog.PKKey(), AndPred{Children: []BitmapPredicate{
		aEq1,
		bGt2,
		UniquePred{
			Key: catalog.UniqueKey(uqBC),
			Match: KeyMatchRange{Range: Range{Key: catalog.UniqueKey(uqBC), Columns: []Column{
				{Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(1), Inclusive: true}}},
				{Equal: [][]types.Value{{types.Int64Value(2)}}},
			}}},
		},
	}}); err != nil || !ks.IsSome() || rest == nil {
		t.Fatalf("a=1 AND b>2 AND UniquePred(b>=1,c=2) = (hasKS=%t, rest=%#v, err=%v), want (true, non-nil, nil)", ks.IsSome(), rest, err)
	}

	// F4: Within conjuncts must intersect, not union.
	withinDef := catalog.NewTable(713)
	if _, err := withinDef.AddColumn("a", i64); err != nil {
		t.Fatal(err)
	}
	if err := withinDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	withinTbl := codec.Prepare(catalog.TableRef{Def: withinDef, Name: "public.within_tbl"})
	txW := newBitmapMemTxn()
	for _, v := range []int64{0, 4, 5, 10, 11, 20, 25, 30, 100} {
		if err := rowwrite.Apply(txW, acct, &withinTbl, "VALUES", rowwrite.Change{New: encoded(t, withinTbl, []types.Value{types.Int64Value(v)})}); err != nil {
			t.Fatal(err)
		}
	}
	readA := func(ks scanplan.KeySet) []int64 {
		t.Helper()
		var out []int64
		if err := scanRows(source.TransactionalScan(txW, txW), statement(t), withinTbl, SpanRange{Key: catalog.PKKey(), Keys: ks}, []int{0}, codec.Every(), nil, false, anyRowSink{fn: func(row codec.Row, _ int) (bool, error) {
			out = append(out, row.Values[0].AsInt64())
			return true, nil
		}}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	wPred := AndPred{Children: []BitmapPredicate{
		PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Within: []Interval{{Lo: types.Int64Value(5), Hi: types.Int64Value(100)}}}}}}},
		PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Within: []Interval{{Lo: types.Int64Value(0), Hi: types.Int64Value(10)}}}}}}},
	}}
	ksW, restW, err := TakeKeys(withinTbl, acct, catalog.PKKey(), wPred)
	if err != nil || restW != nil || !ksW.IsSome() {
		t.Fatalf("Within intersect: hasKS=%t rest=%#v err=%v", ksW.IsSome(), restW, err)
	}
	if ksVal, ok := ksW.Get(); !ok || !slices.Equal(readA(ksVal), []int64{5, 10}) {
		t.Fatalf("Within [5,100] AND [0,10] matched ok=%t, want [5 10]", ok)
	}
	wDisjoint := AndPred{Children: []BitmapPredicate{
		PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Within: []Interval{{Lo: types.Int64Value(0), Hi: types.Int64Value(5)}}}}}}},
		PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Within: []Interval{{Lo: types.Int64Value(10), Hi: types.Int64Value(20)}}}}}}},
	}}
	if ksD, restD, err := TakeKeys(withinTbl, acct, catalog.PKKey(), wDisjoint); err != nil || restD != nil {
		t.Fatalf("disjoint Within = (hasKS=%t, rest=%#v, err=%v), want empty nil", ksD.IsSome(), restD, err)
	} else if ksVal, ok := ksD.Get(); !ok || !ksVal.IsEmpty() {
		t.Fatalf("disjoint Within = (hasKS=%t, empty=%t), want Some(empty)", ok, ok && ksVal.IsEmpty())
	}
	wMulti := AndPred{Children: []BitmapPredicate{
		PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Within: []Interval{{Lo: types.Int64Value(0), Hi: types.Int64Value(10)}, {Lo: types.Int64Value(20), Hi: types.Int64Value(30)}}}}}}},
		PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Within: []Interval{{Lo: types.Int64Value(5), Hi: types.Int64Value(25)}}}}}}},
	}}
	if ksM, restM, err := TakeKeys(withinTbl, acct, catalog.PKKey(), wMulti); err != nil || restM != nil {
		t.Fatalf("multi Within: hasKS=%t rest=%#v err=%v", ksM.IsSome(), restM, err)
	} else if ksVal, ok := ksM.Get(); !ok || !slices.Equal(readA(ksVal), []int64{5, 10, 20, 25}) {
		t.Fatalf("multi Within matched ok=%t, want [5 10 20 25]", ok)
	}

	// F5: PKPred outerPrefix and outer later-column extension on composite OR.
	defAB := catalog.NewTable(714)
	if _, err := defAB.AddColumn("a", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := defAB.AddColumn("b", i64); err != nil {
		t.Fatal(err)
	}
	if err := defAB.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	abAIdx, err := defAB.AddIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	abBIdx, err := defAB.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	tblAB := codec.Prepare(catalog.TableRef{Def: defAB, Name: "public.ab_or"})
	p5a := AndPred{Children: []BitmapPredicate{
		PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{{Equal: [][]types.Value{{types.Int64Value(1)}}}}}}},
		OrPred{Children: []BitmapPredicate{EqPred{IndexID: abBIdx, Value: types.Int64Value(2)}, EqPred{IndexID: abBIdx, Value: types.Int64Value(10)}}},
	}}
	if ks, rest, err := TakeKeys(tblAB, acct, catalog.PKKey(), p5a); err != nil || rest != nil {
		t.Fatalf("PKPred(a=1) AND (b=2 OR b=10): hasKS=%t rest=%#v err=%v", ks.IsSome(), rest, err)
	} else if ksVal, ok := ks.Get(); !ok || ksVal.Len() != 2 {
		t.Fatalf("PKPred(a=1) AND (b=2 OR b=10): ok=%t len=%d, want len=2", ok, ksVal.Len())
	} else {
		gapKey, kerr := codec.BuildRowKey(defAB, keyspace.NoTenant(), []types.Value{types.Int64Value(1), types.Int64Value(5)})
		if kerr != nil {
			t.Fatal(kerr)
		}
		hit := false
		_ = ksVal.Each(false, func(sp keyspace.Span) error {
			if bytes.Compare(gapKey, sp.Start) >= 0 && bytes.Compare(gapKey, sp.End) < 0 {
				hit = true
			}
			return nil
		})
		if hit {
			t.Fatalf("PKPred(a=1) AND (b=2 OR b=10) unexpectedly included gap (1, 5)")
		}
	}
	p5b := AndPred{Children: []BitmapPredicate{
		EqPred{IndexID: abBIdx, Value: types.Int64Value(3)},
		OrPred{Children: []BitmapPredicate{EqPred{IndexID: abAIdx, Value: types.Int64Value(1)}, EqPred{IndexID: abAIdx, Value: types.Int64Value(7)}}},
	}}
	if ks, rest, err := TakeKeys(tblAB, acct, catalog.PKKey(), p5b); err != nil || rest != nil {
		t.Fatalf("b=3 AND (a=1 OR a=7): hasKS=%t rest=%#v err=%v", ks.IsSome(), rest, err)
	} else if ksVal, ok := ks.Get(); !ok || ksVal.Len() != 2 {
		t.Fatalf("b=3 AND (a=1 OR a=7): ok=%t len=%d, want len=2", ok, ksVal.Len())
	}
	// 3-col outer later column extension: a=1 AND c=5 AND (b=2 OR b=10).
	p5c := AndPred{Children: []BitmapPredicate{
		EqPred{IndexID: aIdx, Value: types.Int64Value(1)},
		EqPred{IndexID: cIdx, Value: types.Int64Value(5)},
		OrPred{Children: []BitmapPredicate{EqPred{IndexID: bIdx, Value: types.Int64Value(2)}, EqPred{IndexID: bIdx, Value: types.Int64Value(10)}}},
	}}
	if ks, rest, err := TakeKeys(tbl, acct, catalog.PKKey(), p5c); err != nil || rest != nil {
		t.Fatalf("a=1 AND c=5 AND (b=2 OR b=10): hasKS=%t rest=%#v err=%v", ks.IsSome(), rest, err)
	} else if ksVal, ok := ks.Get(); !ok || ksVal.Len() != 2 {
		t.Fatalf("a=1 AND c=5 AND (b=2 OR b=10): ok=%t len=%d, want len=2", ok, ksVal.Len())
	}

	// b=3 AND (a=1 OR a>7): consumes OR cleanly, keeps b=3 in rest, excludes (1,4).
	p5d := AndPred{Children: []BitmapPredicate{
		EqPred{IndexID: abBIdx, Value: types.Int64Value(3)},
		OrPred{Children: []BitmapPredicate{
			EqPred{IndexID: abAIdx, Value: types.Int64Value(1)},
			RangePred{IndexID: abAIdx, Lower: []scanplan.Bound[types.Value]{{Value: types.Int64Value(7), Inclusive: false}}},
		}},
	}}
	if ks, rest, err := TakeKeys(tblAB, acct, catalog.PKKey(), p5d); err != nil {
		t.Fatalf("b=3 AND (a=1 OR a>7): %v", err)
	} else if _, isEq := rest.(EqPred); !isEq {
		t.Fatalf("b=3 AND (a=1 OR a>7) rest = %#v, want EqPred(b=3)", rest)
	} else if ksVal, ok := ks.Get(); !ok {
		t.Fatalf("b=3 AND (a=1 OR a>7): expected Some(KeySet)")
	} else {
		gapKey, kerr := codec.BuildRowKey(defAB, keyspace.NoTenant(), []types.Value{types.Int64Value(1), types.Int64Value(4)})
		if kerr != nil {
			t.Fatal(kerr)
		}
		hit := false
		_ = ksVal.Each(false, func(sp keyspace.Span) error {
			if bytes.Compare(gapKey, sp.Start) >= 0 && bytes.Compare(gapKey, sp.End) < 0 {
				hit = true
			}
			return nil
		})
		if hit {
			t.Fatalf("b=3 AND (a=1 OR a>7) unexpectedly included gap (1, 4)")
		}
	}

	// F6: takeIndexKeys extracts leading tuple column values while keeping orig in rest.
	p6 := PKPred{Match: KeyMatchRange{Range: Range{Key: catalog.PKKey(), Columns: []Column{
		{Tuples: [][]types.Value{{types.Int64Value(1), types.Int64Value(2)}, {types.Int64Value(10), types.Int64Value(3)}, {types.Int64Value(3), types.Null()}}},
		{},
	}}}}
	ks6, rest6, err := TakeKeys(tblAB, acct, catalog.IndexKey(abAIdx), p6)
	if err != nil || rest6 == nil {
		t.Fatalf("TakeKeys(INDEX:a, TupleIn) = (hasKS=%t, rest=%#v, err=%v), want Some non-nil rest", ks6.IsSome(), rest6, err)
	} else if ksVal, ok := ks6.Get(); !ok || ksVal.Len() != 2 {
		t.Fatalf("TakeKeys(INDEX:a, TupleIn) = (ok=%t, len=%d), want Some len=2", ok, ksVal.Len())
	}
}
