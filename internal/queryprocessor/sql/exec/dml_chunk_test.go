package exec

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestExecuteDMLChunkReadWriteAndMemoryCaps(t *testing.T) {
	_, tx := orderTable(t, 6, 1024)
	pl := planSQL(t, tx, "UPDATE t SET pad = $b", nil, false)
	pv := bind.Values(types.StringValue(strings.Repeat("y", 1024)))
	frozen := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	// Tight MaxReadBytes splits after visiting fewer than 6 rows.
	resRead, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, pv, &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  2500,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(MaxReadBytes): %v", err)
	}
	if resRead.ReachedEnd || resRead.ProcessedRows == 0 || resRead.ProcessedRows >= 6 || !resRead.LastPK.IsSome() {
		t.Fatalf("MaxReadBytes chunk = %+v, want partial chunk (0 < rows < 6, ReachedEnd=false)", resRead)
	}

	// Tight MaxWriteBytes splits after the first row whose estimated write exceeds the cap.
	resWrite, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, pv, &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 1500,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(MaxWriteBytes): %v", err)
	}
	if resWrite.ReachedEnd || resWrite.ProcessedRows != 1 || !resWrite.LastPK.IsSome() {
		t.Fatalf("MaxWriteBytes chunk = %+v, want 1 row with ReachedEnd=false", resWrite)
	}

	// Existing statement working memory (such as a 40 MiB materialized subquery)
	// must not shrink a chunk of small changed rows.
	_, smallTx := orderTable(t, 50, 64)
	smallPlan := planSQL(t, smallTx, "UPDATE t SET pad = $b", nil, false)
	memAcct := newMemAcct(t, nil)
	if err := memAcct.Hold(40 << 20); err != nil {
		t.Fatal(err)
	}
	resMem, err := ExecuteDMLChunk(smallTx, memAcct, smallPlan, bind.Values(types.StringValue("ok")), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(pre-held 40 MiB): %v", err)
	}
	if !resMem.ReachedEnd || resMem.ProcessedRows != 50 {
		t.Fatalf("pre-held 40 MiB chunk = %+v, want all 50 rows in 1 chunk", resMem)
	}

	// Wide changed rows still split once held changed-row bytes reach MemoryMax/2,
	// well before hitting MemoryMax (40 * 1 MiB < 64 MiB).
	_, wideTx := orderTable(t, 40, 64)
	widePlan := planSQL(t, wideTx, "UPDATE t SET pad = $b", nil, false)
	resWide, err := ExecuteDMLChunk(wideTx, newMemAcct(t, nil), widePlan, bind.Values(types.StringValue(strings.Repeat("w", 1<<20))), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  1 << 30,
		MaxWriteBytes: 1 << 30,
		FrozenNow:     frozen,
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(wide changed rows): %v", err)
	}
	if resWide.ReachedEnd || resWide.ProcessedRows == 0 || resWide.ProcessedRows >= 40 || !resWide.LastPK.IsSome() {
		t.Fatalf("wide changed rows chunk = %+v, want split before MemoryMax (0 < rows < 40, ReachedEnd=false)", resWide)
	}
}

func TestResolveChunkKeySetValidationAndFallback(t *testing.T) {
	def := catalog.NewTable(901)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	ct := codec.Prepare(catalog.TableRef{Def: def, Name: "public.t"})
	rowSpace, err := tablekey.TableRowSpan(def.ID, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	otherTableSpace, err := tablekey.TableRowSpan(902, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	indexSpace, err := tablekey.IndexEntrySpan(def.ID, 1, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	tnSpace, err := tablekey.TableRowSpan(def.ID, keyspace.ForTenant(typestest.TenantTypeID, "a").Scope())
	if err != nil {
		t.Fatal(err)
	}
	k1, err := codec.BuildRowKey(def, keyspace.NoTenant(), []types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	k5, err := codec.BuildRowKey(def, keyspace.NoTenant(), []types.Value{types.Int64Value(5)})
	if err != nil {
		t.Fatal(err)
	}
	_, _, pk1, err := tablekey.DecodeTableRowPrefix(k1, def.TenantTypeID())
	if err != nil {
		t.Fatal(err)
	}
	otherDef := catalog.NewTable(902)
	if _, err := otherDef.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := otherDef.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	otherKey, err := codec.BuildRowKey(otherDef, keyspace.NoTenant(), []types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	wrongNonEmpty, err := scanplan.KeySetOf(otherTableSpace, keyspace.Span{Start: otherKey, End: codec.KeyAfter(otherKey)})
	if err != nil {
		t.Fatal(err)
	}
	validNarrow, err := scanplan.KeySetOf(rowSpace,
		keyspace.Span{Start: k1, End: codec.KeyAfter(k1)},
		keyspace.Span{Start: k5, End: codec.KeyAfter(k5)},
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("none_falls_back_to_full_partition", func(t *testing.T) {
		ks, err := resolveChunkKeySet(ct, tenant.Key{}, &plan.Scan{}, &bind.Env{}, opt.None[[]byte](), func(*plan.Scan, *bind.Env) (opt.Val[scanplan.KeySet], error) {
			return opt.None[scanplan.KeySet](), nil
		})
		if err != nil {
			t.Fatalf("resolveChunkKeySet(None): %v", err)
		}
		spans := ks.Spans()
		if len(spans) != 1 || !bytes.Equal(spans[0].Start, rowSpace.Start) || !bytes.Equal(spans[0].End, rowSpace.End) {
			t.Fatalf("None fallback spans = %+v, want full rowSpace [%x, %x)", spans, rowSpace.Start, rowSpace.End)
		}
	})

	t.Run("matching_empty_succeeds", func(t *testing.T) {
		ks, err := resolveChunkKeySet(ct, tenant.Key{}, &plan.Scan{}, &bind.Env{}, opt.None[[]byte](), func(*plan.Scan, *bind.Env) (opt.Val[scanplan.KeySet], error) {
			return opt.Some(scanplan.EmptyKeySet(rowSpace)), nil
		})
		if err != nil {
			t.Fatalf("resolveChunkKeySet(matching empty): %v", err)
		}
		if !ks.IsEmpty() {
			t.Fatalf("expected empty KeySet, got %+v", ks.Spans())
		}
	})

	t.Run("resumes_after_pk", func(t *testing.T) {
		ks, err := resolveChunkKeySet(ct, tenant.Key{}, &plan.Scan{}, &bind.Env{}, opt.Some(pk1), func(*plan.Scan, *bind.Env) (opt.Val[scanplan.KeySet], error) {
			return opt.Some(validNarrow), nil
		})
		if err != nil {
			t.Fatalf("resolveChunkKeySet(afterPK): %v", err)
		}
		spans := ks.Spans()
		if len(spans) != 1 || !bytes.Equal(spans[0].Start, k5) || !bytes.Equal(spans[0].End, codec.KeyAfter(k5)) {
			t.Fatalf("resumed spans = %+v, want [%x, %x)", spans, k5, codec.KeyAfter(k5))
		}
	})

	for _, tc := range []struct {
		name string
		ks   scanplan.KeySet
	}{
		{"zero_keyset", scanplan.KeySet{}},
		{"wrong_table_non_empty", wrongNonEmpty},
		{"wrong_table_empty", scanplan.EmptyKeySet(otherTableSpace)},
		{"wrong_index_empty", scanplan.EmptyKeySet(indexSpace)},
		{"wrong_tenant_empty", scanplan.EmptyKeySet(tnSpace)},
	} {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			_, err := resolveChunkKeySet(ct, tenant.Key{}, &plan.Scan{}, &bind.Env{}, opt.None[[]byte](), func(*plan.Scan, *bind.Env) (opt.Val[scanplan.KeySet], error) {
				return opt.Some(tc.ks), nil
			})
			if err == nil {
				t.Fatalf("%s: expected dberr.Internal error, got nil", tc.name)
			}
			de, ok := errors.AsType[*dberr.Error](err)
			if !ok || de.Reason() != reasons.Internal {
				t.Fatalf("%s: err = %v, want *dberr.Error with reason INTERNAL", tc.name, err)
			}
		})
	}
}

func makeChunkTestTables(t *testing.T) (main, inner, comp, dst *catalog.Table) {
	t.Helper()
	i64 := types.Of(types.Int64)

	main = catalog.NewTable(911)
	for _, c := range []struct {
		name string
		typ  types.Type
	}{
		{"id", i64},
		{"u", i64},
		{"v", i64},
		{"flag", i64},
		{"pad", types.Of(types.String)},
	} {
		if _, err := main.AddColumn(c.name, c.typ); err != nil {
			t.Fatal(err)
		}
	}
	if err := main.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := main.AddUnique("uq_u", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := main.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := main.AddIndex(4); err != nil {
		t.Fatal(err)
	}

	inner = catalog.NewTable(912)
	if _, err := inner.AddColumn("k", i64); err != nil {
		t.Fatal(err)
	}
	if err := inner.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}

	comp = catalog.NewTable(913)
	for _, name := range []string{"a", "b", "v"} {
		if _, err := comp.AddColumn(name, i64); err != nil {
			t.Fatal(err)
		}
	}
	if err := comp.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}

	dst = catalog.NewTable(914)
	if _, err := dst.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.AddColumn("v", i64); err != nil {
		t.Fatal(err)
	}
	if err := dst.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return main, inner, comp, dst
}

func rowIDsAndV(t *testing.T, tx *pageTestTxn, def *catalog.Table) map[int64]int64 {
	t.Helper()
	ct := codec.Prepare(catalog.TableRef{Def: def, Name: "public.t"})
	sp, err := tablekey.TableRowSpan(def.ID, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	out := map[int64]int64{}
	err = tx.LookupRange(sp.Start, sp.End, func(k, v []byte) error {
		row, derr := access.DecodeKVRow(nil, newMemAcct(t, nil), ct, k, v, codec.Every())
		if derr != nil {
			return derr
		}
		out[row.Values()[0].AsInt64()] = row.Values()[2].AsInt64()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

type ghostDeleteTxn struct {
	*recordingTxn
	deleteBeforeGet map[string]bool
	rangeCalls      int
}

func (g *ghostDeleteTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	g.rangeCalls++
	return g.recordingTxn.LookupRange(lower, upper, fn)
}

func (g *ghostDeleteTxn) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if g.deleteBeforeGet[string(key)] {
		delete(g.deleteBeforeGet, string(key))
		if err := g.Delete(key); err != nil {
			return nil, false, err
		}
	}
	return g.recordingTxn.Get(src, key)
}

func hasRangeReadForTable(reads []recordedRead, def *catalog.Table) bool {
	rowSp, err := tablekey.TableRowSpan(def.ID, keyspace.NoTenant().Scope())
	if err != nil {
		return false
	}
	mapSp, err := tablekey.RowIdMapSpan(def.ID, keyspace.NoTenant().Scope())
	if err != nil {
		return false
	}
	overlaps := func(r recordedRead, sp keyspace.Span) bool {
		if len(r.upper) == 0 {
			return false
		}
		return bytes.Compare(r.lower, sp.End) < 0 && bytes.Compare(sp.Start, r.upper) < 0
	}
	for _, r := range reads {
		if overlaps(r, rowSp) || overlaps(r, mapSp) {
			return true
		}
		for _, ix := range def.Indexes {
			if isp, ierr := tablekey.IndexEntrySpan(def.ID, ix.ID, keyspace.NoTenant().Scope()); ierr == nil && overlaps(r, isp) {
				return true
			}
		}
		for _, uq := range def.Uniques {
			if usp, uerr := tablekey.UniqueEntrySpan(def.ID, uq.ID, keyspace.NoTenant().Scope()); uerr == nil && overlaps(r, usp) {
				return true
			}
		}
	}
	return false
}

func TestExecuteDMLChunkNarrowedEdgeCases(t *testing.T) {
	frozen := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	defaultOpts := func(after opt.Val[[]byte], maxRows int) DMLChunkOptions {
		return DMLChunkOptions{
			AfterPK:       after,
			MaxRows:       maxRows,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		}
	}

	t.Run("empty_gaps_endpoints_residual_false_and_no_remaining_span", func(t *testing.T) {
		main, inner, comp, dst := makeChunkTestTables(t)
		cat := newMultiCatalog(
			namedTable{"t", main}, namedTable{"i", inner},
			namedTable{"c", comp}, namedTable{"dst", dst},
		)
		base := newPageTestTxn(cat)
		for _, id := range []int64{1, 2, 3, 4, 10} {
			seedTableRows(t, base, "t", main, tenant.Key{}, [][]types.Value{
				{types.Int64Value(id), types.Int64Value(id * 10), types.Int64Value(id * 10), types.Int64Value(1), types.StringValue("p")},
			})
		}

		// Disjoint IN (1, 5, 10) where 5 is missing: single chunk visits only 1 and 10.
		rtx := &recordingTxn{pageTestTxn: base}
		pl := planSQL(t, base, "UPDATE t SET v = v + 1 WHERE id IN (1, 5, 10)", nil, false)
		res, err := ExecuteDMLChunk(rtx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10))
		if err != nil {
			t.Fatal(err)
		}
		if res.ProcessedRows != 2 || !res.ReachedEnd {
			t.Fatalf("disjoint IN = %+v, want ProcessedRows=2 ReachedEnd=true", res)
		}
		if hasRangeReadForTable(rtx.reads, main) {
			t.Fatalf("disjoint IN recorded outer range read: %+v", rtx.reads)
		}
		kOf := func(id int64) []byte {
			k, kerr := codec.BuildRowKey(main, keyspace.NoTenant(), []types.Value{types.Int64Value(id)})
			if kerr != nil {
				t.Fatal(kerr)
			}
			return k
		}
		pointKeys := func(reads []recordedRead) map[string]bool {
			out := map[string]bool{}
			for _, rr := range reads {
				if len(rr.upper) == 0 {
					out[string(rr.lower)] = true
				}
			}
			return out
		}
		pts := pointKeys(rtx.reads)
		if !pts[string(kOf(1))] || !pts[string(kOf(10))] {
			t.Fatalf("disjoint IN missing point reads on {1, 10}: %+v", rtx.reads)
		}
		for _, skippedID := range []int64{2, 3, 4} {
			if pts[string(kOf(skippedID))] {
				t.Fatalf("disjoint IN unexpectedly point-read unvisited row %d", skippedID)
			}
		}
		got := rowIDsAndV(t, base, main)
		if got[1] != 11 || got[2] != 20 || got[3] != 30 || got[4] != 40 || got[10] != 101 {
			t.Fatalf("rows after disjoint IN = %+v", got)
		}

		// No remaining row after cursor (LastPK = pk(10)) returns (0, None, true).
		rtxAfter := &ghostDeleteTxn{recordingTxn: &recordingTxn{pageTestTxn: base}}
		resAfter, err := ExecuteDMLChunk(rtxAfter, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, defaultOpts(res.LastPK, 10))
		if err != nil {
			t.Fatal(err)
		}
		if resAfter.ProcessedRows != 0 || resAfter.LastPK.IsSome() || !resAfter.ReachedEnd {
			t.Fatalf("after last span = %+v, want {0, None, true}", resAfter)
		}
		// Cursor strictly past the last span's End performs zero LookupRange calls.
		k11, err := codec.BuildRowKey(main, keyspace.NoTenant(), []types.Value{types.Int64Value(11)})
		if err != nil {
			t.Fatal(err)
		}
		_, _, pk11, err := tablekey.DecodeTableRowPrefix(k11, main.TenantTypeID())
		if err != nil {
			t.Fatal(err)
		}
		rtxPast := &ghostDeleteTxn{recordingTxn: &recordingTxn{pageTestTxn: base}}
		resPast, err := ExecuteDMLChunk(rtxPast, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, defaultOpts(opt.Some(pk11), 10))
		if err != nil {
			t.Fatal(err)
		}
		if resPast.ProcessedRows != 0 || resPast.LastPK.IsSome() || !resPast.ReachedEnd || rtxPast.rangeCalls != 0 {
			t.Fatalf("past last span = (%+v, rangeCalls=%d), want {0, None, true, 0}", resPast, rtxPast.rangeCalls)
		}

		// Empty predicate IN (NULL) returns (0, None, true) with zero range lookups.
		rtxEmpty := &ghostDeleteTxn{recordingTxn: &recordingTxn{pageTestTxn: base}}
		plEmpty := planSQL(t, base, "UPDATE t SET v = v + 1 WHERE id IN (NULL)", nil, false)
		resEmpty, err := ExecuteDMLChunk(rtxEmpty, newMemAcct(t, nil), plEmpty, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10))
		if err != nil {
			t.Fatal(err)
		}
		if resEmpty.ProcessedRows != 0 || resEmpty.LastPK.IsSome() || !resEmpty.ReachedEnd || rtxEmpty.rangeCalls != 0 {
			t.Fatalf("empty predicate = (%+v, rangeCalls=%d), want {0, None, true, 0}", resEmpty, rtxEmpty.rangeCalls)
		}

		// Exact inclusive and exclusive endpoints.
		plIncl := planSQL(t, base, "UPDATE t SET v = v + 100 WHERE id >= 2 AND id <= 3", nil, false)
		resIncl, err := ExecuteDMLChunk(base, newMemAcct(t, nil), plIncl, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10))
		if err != nil || resIncl.ProcessedRows != 2 || !resIncl.ReachedEnd {
			t.Fatalf("inclusive endpoints = (%+v, %v), want 2 rows", resIncl, err)
		}
		plExcl := planSQL(t, base, "UPDATE t SET v = v + 1000 WHERE id > 2 AND id < 4", nil, false)
		resExcl, err := ExecuteDMLChunk(base, newMemAcct(t, nil), plExcl, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10))
		if err != nil || resExcl.ProcessedRows != 1 || !resExcl.ReachedEnd {
			t.Fatalf("exclusive endpoints = (%+v, %v), want 1 row", resExcl, err)
		}
		got = rowIDsAndV(t, base, main)
		if got[2] != 120 || got[3] != 1130 || got[4] != 40 {
			t.Fatalf("rows after endpoint updates = %+v", got)
		}

		// All residual predicates false still advances scannedRows and LastPK across chunks.
		plFalse := planSQL(t, base, "UPDATE t SET v = 0 WHERE id IN (1, 3, 10) AND pad = 'nope'", nil, false)
		c1, err := ExecuteDMLChunk(base, newMemAcct(t, nil), plFalse, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 2))
		if err != nil || c1.ProcessedRows != 0 || c1.ReachedEnd || !c1.LastPK.IsSome() {
			t.Fatalf("residual false chunk 1 = (%+v, %v), want ProcessedRows=0 ReachedEnd=false LastPK=Some", c1, err)
		}
		c2, err := ExecuteDMLChunk(base, newMemAcct(t, nil), plFalse, bind.Values(), &pageTestLeader{}, defaultOpts(c1.LastPK, 2))
		if err != nil || c2.ProcessedRows != 0 || !c2.ReachedEnd {
			t.Fatalf("residual false chunk 2 = (%+v, %v), want ProcessedRows=0 ReachedEnd=true", c2, err)
		}
	})

	t.Run("deleted_cursor_row_and_ghost_row_before_get", func(t *testing.T) {
		main, inner, comp, dst := makeChunkTestTables(t)
		cat := newMultiCatalog(
			namedTable{"t", main}, namedTable{"i", inner},
			namedTable{"c", comp}, namedTable{"dst", dst},
		)
		base := newPageTestTxn(cat)
		for _, id := range []int64{1, 3, 7} {
			seedTableRows(t, base, "t", main, tenant.Key{}, [][]types.Value{
				{types.Int64Value(id), types.Int64Value(id * 10), types.Int64Value(0), types.Int64Value(1), types.StringValue("p")},
			})
		}
		k1, err := codec.BuildRowKey(main, keyspace.NoTenant(), []types.Value{types.Int64Value(1)})
		if err != nil {
			t.Fatal(err)
		}
		// Ghost row: id=1 is returned by LookupRange (batchFull=true with maxRows=1),
		// then deleted before d.tx.Get. scannedRows stays 0 so loop must continue to id=3.
		gtx := &ghostDeleteTxn{
			recordingTxn:    &recordingTxn{pageTestTxn: base},
			deleteBeforeGet: map[string]bool{string(k1): true},
		}
		pl := planSQL(t, base, "UPDATE t SET v = 99 WHERE id >= 1 AND id <= 7", nil, false)
		c1, err := ExecuteDMLChunk(gtx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 1))
		if err != nil {
			t.Fatalf("ghost row chunk 1: %v", err)
		}
		if c1.ProcessedRows != 1 || c1.ReachedEnd || !c1.LastPK.IsSome() {
			t.Fatalf("ghost row chunk 1 = %+v, want row 3 updated with ReachedEnd=false", c1)
		}
		k3, err := codec.BuildRowKey(main, keyspace.NoTenant(), []types.Value{types.Int64Value(3)})
		if err != nil {
			t.Fatal(err)
		}
		_, _, pk3, err := tablekey.DecodeTableRowPrefix(k3, main.TenantTypeID())
		if err != nil {
			t.Fatal(err)
		}
		gotPK1, hasPK1 := c1.LastPK.Get()
		if !hasPK1 || !bytes.Equal(gotPK1, pk3) {
			t.Fatalf("ghost row chunk 1 LastPK = (%x, %t), want %x", gotPK1, hasPK1, pk3)
		}
		afterC1 := rowIDsAndV(t, base, main)
		if _, ok := afterC1[1]; ok {
			t.Fatalf("ghost row id=1 still present after c1: %+v", afterC1)
		}
		if afterC1[3] != 99 {
			t.Fatalf("after c1 rows = %+v, want id=3 v=99", afterC1)
		}
		sawK1, sawK3 := false, false
		for _, rr := range gtx.reads {
			if len(rr.upper) != 0 {
				continue
			}
			if bytes.Equal(rr.lower, k1) {
				sawK1 = true
			}
			if bytes.Equal(rr.lower, k3) {
				sawK3 = true
			}
		}
		if !sawK1 || !sawK3 {
			t.Fatalf("ghost row chunk 1 point reads: sawK1=%t sawK3=%t reads=%+v", sawK1, sawK3, gtx.reads)
		}
		// Delete cursor row (id=3) before chunk 2 resumes past AfterPK.
		if err := base.Delete(k3); err != nil {
			t.Fatal(err)
		}
		c2, err := ExecuteDMLChunk(base, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, defaultOpts(c1.LastPK, 1))
		if err != nil {
			t.Fatalf("deleted cursor chunk 2: %v", err)
		}
		if c2.ProcessedRows != 1 || !c2.ReachedEnd {
			t.Fatalf("deleted cursor chunk 2 = %+v, want row 7 updated with ReachedEnd=true", c2)
		}
		if got := rowIDsAndV(t, base, main); got[7] != 99 {
			t.Fatalf("rows after deleted cursor resume = %+v, want id=7 v=99", got)
		}
	})

	t.Run("read_write_caps_across_disjoint_spans", func(t *testing.T) {
		main, inner, comp, dst := makeChunkTestTables(t)
		cat := newMultiCatalog(
			namedTable{"t", main}, namedTable{"i", inner},
			namedTable{"c", comp}, namedTable{"dst", dst},
		)
		base := newPageTestTxn(cat)
		big := strings.Repeat("z", 1024)
		for _, id := range []int64{1, 5, 10} {
			seedTableRows(t, base, "t", main, tenant.Key{}, [][]types.Value{
				{types.Int64Value(id), types.Int64Value(id * 10), types.Int64Value(0), types.Int64Value(1), types.StringValue(big)},
			})
		}
		pl := planSQL(t, base, "UPDATE t SET pad = $b WHERE id IN (1, 5, 10)", nil, false)
		pv := bind.Values(types.StringValue(strings.Repeat("y", 1024)))
		resRead, err := ExecuteDMLChunk(base, newMemAcct(t, nil), pl, pv, &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       opt.None[[]byte](),
			MaxRows:       10,
			MaxReadBytes:  1500,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		})
		if err != nil || resRead.ReachedEnd || resRead.ProcessedRows != 1 || !resRead.LastPK.IsSome() {
			t.Fatalf("disjoint MaxReadBytes = (%+v, %v), want 1 row with ReachedEnd=false", resRead, err)
		}
		resWrite, err := ExecuteDMLChunk(base, newMemAcct(t, nil), pl, pv, &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       resRead.LastPK,
			MaxRows:       10,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 1500,
			FrozenNow:     frozen,
		})
		if err != nil || resWrite.ReachedEnd || resWrite.ProcessedRows != 1 || !resWrite.LastPK.IsSome() {
			t.Fatalf("disjoint MaxWriteBytes = (%+v, %v), want 1 row with ReachedEnd=false", resWrite, err)
		}
		resEnd, err := ExecuteDMLChunk(base, newMemAcct(t, nil), pl, pv, &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       resWrite.LastPK,
			MaxRows:       10,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		})
		if err != nil || !resEnd.ReachedEnd || resEnd.ProcessedRows != 1 {
			t.Fatalf("disjoint final chunk = (%+v, %v), want 1 row with ReachedEnd=true", resEnd, err)
		}

		// Held-memory cap across disjoint IN spans with wide updated rows and
		// MaxWriteBytes too large to stop before heldBytes reaches MemoryMax/2.
		heldTx := newPageTestTxn(cat)
		inIDs := make([]string, 0, 40)
		for i := range 40 {
			id := int64(i*3 + 2)
			inIDs = append(inIDs, strconv.FormatInt(id, 10))
			seedTableRows(t, heldTx, "t", main, tenant.Key{}, [][]types.Value{
				{types.Int64Value(id), types.Int64Value(id), types.Int64Value(0), types.Int64Value(1), types.StringValue("s")},
			})
		}
		plHeld := planSQL(t, heldTx, "UPDATE t SET pad = $b WHERE id IN ("+strings.Join(inIDs, ", ")+")", nil, false)
		pvHeld := bind.Values(types.StringValue(strings.Repeat("w", 1<<20)))
		h1, err := ExecuteDMLChunk(heldTx, newMemAcct(t, nil), plHeld, pvHeld, &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       opt.None[[]byte](),
			MaxRows:       100,
			MaxReadBytes:  1 << 30,
			MaxWriteBytes: 1 << 30,
			FrozenNow:     frozen,
		})
		if err != nil || h1.ReachedEnd || h1.ProcessedRows == 0 || h1.ProcessedRows >= 40 || !h1.LastPK.IsSome() {
			t.Fatalf("disjoint heldBytes chunk 1 = (%+v, %v), want partial chunk (0 < rows < 40, ReachedEnd=false)", h1, err)
		}
		h2, err := ExecuteDMLChunk(heldTx, newMemAcct(t, nil), plHeld, pvHeld, &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       h1.LastPK,
			MaxRows:       100,
			MaxReadBytes:  1 << 30,
			MaxWriteBytes: 1 << 30,
			FrozenNow:     frozen,
		})
		if err != nil || !h2.ReachedEnd || h1.ProcessedRows+h2.ProcessedRows != 40 {
			t.Fatalf("disjoint heldBytes chunk 2 = (%+v, %v), want total 40 rows with ReachedEnd=true (h1=%+v)", h2, err, h1)
		}
	})

	t.Run("pass_called_on_empty_spans", func(t *testing.T) {
		main, inner, comp, dst := makeChunkTestTables(t)
		cat := newMultiCatalog(
			namedTable{"t", main}, namedTable{"i", inner},
			namedTable{"c", comp}, namedTable{"dst", dst},
		)
		tx := newPageTestTxn(cat)
		rowSpace, err := tablekey.TableRowSpan(main.ID, keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		spans := make([]keyspace.Span, 0, 1100)
		for i := range 1100 {
			k, err := codec.BuildRowKey(main, keyspace.NoTenant(), []types.Value{types.Int64Value(int64(i*2 + 1))})
			if err != nil {
				t.Fatal(err)
			}
			spans = append(spans, keyspace.Span{Start: k, End: codec.KeyAfter(k)})
		}
		ks, err := scanplan.KeySetOf(rowSpace, spans...)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		acct := account.NewRequest(ctx, tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		ct := codec.Prepare(catalog.TableRef{Def: main, Name: "public.t"})
		_, err = access.ScanChunk(access.ScanChunkConfig{
			Source:             Transactional(tx).scanSource(),
			LookupRange:        tx.LookupRange,
			Get:                tx.Get,
			Account:            acct,
			Table:              ct,
			KeySet:             ks,
			Need:               codec.Every(),
			MaxRows:            opt.Some(10),
			SubBatchCap:        opt.None[int](),
			MaxReadBytes:       64 << 20,
			MaxWriteBytes:      64 << 20,
			MaxHeldBytes:       opt.Some[int64](account.MemoryMax / 2),
			MinStatementMemory: opt.None[int64](),
			ReadRecordReserve:  opt.None[int64](),
			CountScanBytes:     true,
		}, func(codec.KVRow, []byte, int) (access.ScanChunkVisitResult, error) {
			return access.ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ScanChunk over 1100 empty spans with canceled ctx err = %v, want context.Canceled", err)
		}
	})

	t.Run("composite_pk_unique_fallback_and_pk_plus_secondary", func(t *testing.T) {
		main, inner, comp, dst := makeChunkTestTables(t)
		cat := newMultiCatalog(
			namedTable{"t", main}, namedTable{"i", inner},
			namedTable{"c", comp}, namedTable{"dst", dst},
		)
		base := newPageTestTxn(cat)
		for _, r := range [][]types.Value{
			{types.Int64Value(1), types.Int64Value(1), types.Int64Value(0)},
			{types.Int64Value(1), types.Int64Value(2), types.Int64Value(0)},
			{types.Int64Value(2), types.Int64Value(1), types.Int64Value(0)},
			{types.Int64Value(3), types.Int64Value(1), types.Int64Value(0)},
		} {
			seedTableRows(t, base, "c", comp, tenant.Key{}, [][]types.Value{r})
		}
		rtxC := &recordingTxn{pageTestTxn: base}
		plComp := planSQL(t, base, "UPDATE c SET v = 7 WHERE a = 1 AND b >= 2", nil, false)
		resComp, err := ExecuteDMLChunk(rtxC, newMemAcct(t, nil), plComp, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10))
		if err != nil || resComp.ProcessedRows != 1 || !resComp.ReachedEnd {
			t.Fatalf("composite PK prefix = (%+v, %v), want 1 row", resComp, err)
		}
		if hasRangeReadForTable(rtxC.reads, comp) {
			t.Fatalf("composite PK prefix recorded outer range read: %+v", rtxC.reads)
		}
		for _, id := range []int64{1, 2, 3, 5} {
			seedTableRows(t, base, "t", main, tenant.Key{}, [][]types.Value{
				{types.Int64Value(id), types.Int64Value(id * 10), types.Int64Value(id * 10), types.Int64Value(1), types.StringValue("p")},
			})
		}
		// UNIQUE-only lookup falls back to full partition (None) and still updates the matching row.
		plUq := planSQL(t, base, "UPDATE t SET v = 222 WHERE u = 20", nil, false)
		resUq, err := ExecuteDMLChunk(base, newMemAcct(t, nil), plUq, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10))
		if err != nil || resUq.ProcessedRows != 1 || !resUq.ReachedEnd {
			t.Fatalf("UNIQUE-only fallback = (%+v, %v), want 1 row", resUq, err)
		}
		// PK + secondary index narrows by PK with zero outer range reads.
		rtxPS := &recordingTxn{pageTestTxn: base}
		plPS := planSQL(t, base, "UPDATE t SET v = 333 WHERE id IN (1, 3, 5) AND v = 30", nil, false)
		resPS, err := ExecuteDMLChunk(rtxPS, newMemAcct(t, nil), plPS, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10))
		if err != nil || resPS.ProcessedRows != 1 || !resPS.ReachedEnd {
			t.Fatalf("PK+secondary = (%+v, %v), want 1 row", resPS, err)
		}
		if hasRangeReadForTable(rtxPS.reads, main) {
			t.Fatalf("PK+secondary recorded outer range read: %+v", rtxPS.reads)
		}
		got := rowIDsAndV(t, base, main)
		if got[2] != 222 || got[3] != 333 || got[1] != 10 || got[5] != 50 {
			t.Fatalf("rows after UNIQUE/PK+secondary = %+v", got)
		}
	})

	t.Run("pulled_back_vs_lazy_semijoin_and_div_by_zero_skipped", func(t *testing.T) {
		main, inner, comp, dst := makeChunkTestTables(t)
		cat := newMultiCatalog(
			namedTable{"t", main}, namedTable{"i", inner},
			namedTable{"c", comp}, namedTable{"dst", dst},
		)
		base := newPageTestTxn(cat)
		for id := int64(1); id <= 1024; id++ {
			v := id
			if id == 2 {
				v = 0
			}
			seedTableRows(t, base, "t", main, tenant.Key{}, [][]types.Value{
				{types.Int64Value(id), types.Int64Value(id), types.Int64Value(v), types.Int64Value(1), types.StringValue("p")},
			})
		}
		// Seed 1025 inner keys so flag=1 (1024 outer rows) stays lazy.
		for k := int64(1); k <= 1025; k++ {
			seedTableRows(t, base, "i", inner, tenant.Key{}, [][]types.Value{{types.Int64Value(k)}})
		}
		// Pulled-back semi-join: small inner query (k <= 3) pulls back into PK spans.
		rPull := &recordingTxn{pageTestTxn: base}
		plPull := planSQL(t, base, "UPDATE t SET pad = 'pull' WHERE flag = 1 AND id IN (SELECT k FROM i WHERE k <= 3)", nil, false)
		resPull, err := ExecuteDMLChunk(rPull, newMemAcct(t, nil), plPull, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10))
		if err != nil || resPull.ProcessedRows != 3 || !resPull.ReachedEnd {
			t.Fatalf("pulled-back semi-join = (%+v, %v), want 3 rows", resPull, err)
		}
		if hasRangeReadForTable(rPull.reads, main) {
			t.Fatalf("pulled-back semi-join recorded outer range read: %+v", rPull.reads)
		}
		if !hasReadForTable(rPull.reads, inner, tenant.Key{}) {
			t.Fatalf("pulled-back semi-join dropped inner OCC read on i: %+v", rPull.reads)
		}
		mainRowSp, err := tablekey.TableRowSpan(main.ID, keyspace.NoTenant().Scope())
		if err != nil {
			t.Fatal(err)
		}
		gotMainPts := map[string]bool{}
		for _, rr := range rPull.reads {
			if bytes.Compare(rr.lower, mainRowSp.Start) >= 0 && bytes.Compare(rr.lower, mainRowSp.End) < 0 {
				if len(rr.upper) != 0 {
					t.Fatalf("pulled-back semi-join recorded range read on main: %+v", rr)
				}
				gotMainPts[string(rr.lower)] = true
			}
		}
		if len(gotMainPts) != 3 {
			t.Fatalf("pulled-back semi-join main point reads = %d, want 3", len(gotMainPts))
		}
		for _, id := range []int64{1, 2, 3} {
			rk, kerr := codec.BuildRowKey(main, keyspace.NoTenant(), []types.Value{types.Int64Value(id)})
			if kerr != nil {
				t.Fatal(kerr)
			}
			if !gotMainPts[string(rk)] {
				t.Fatalf("pulled-back semi-join missing main point read for id=%d", id)
			}
		}

		// Lazy semi-join: 1024 outer candidates with 1025 inner keys stays SemiLazy (primaryKeySet == None).
		plLazy := planSQL(t, base, "DELETE FROM t WHERE flag = 1 AND (v + 0) >= 1024 AND id IN (SELECT k FROM i WHERE k >= 1)", nil, false)
		rLazyCheck, envLazy := newRun(Transactional(base), base, newMemAcct(t, nil), plLazy, bind.Values(), &pageTestLeader{})
		ksLazy, lazyErr := rLazyCheck.scanner.primaryKeySet(plan.Scans(plLazy)[0], envLazy)
		_ = rLazyCheck.cursors.close()
		if lazyErr != nil {
			t.Fatalf("lazy semi-join primaryKeySet: %v", lazyErr)
		}
		if ksLazy.IsSome() {
			t.Fatalf("lazy semi-join primaryKeySet = Some, want None")
		}
		rLazyExec := &recordingTxn{pageTestTxn: base}
		resLazy, err := ExecuteDMLChunk(rLazyExec, newMemAcct(t, nil), plLazy, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 2000))
		if err != nil || resLazy.ProcessedRows != 1 || !resLazy.ReachedEnd {
			t.Fatalf("lazy semi-join = (%+v, %v), want 1 deleted row (id=1024)", resLazy, err)
		}
		if hasRangeReadForTable(rLazyExec.reads, main) {
			t.Fatalf("lazy semi-join recorded outer range read on main: %+v", rLazyExec.reads)
		}
		if _, ok := rowIDsAndV(t, base, main)[1024]; ok {
			t.Fatal("lazy semi-join failed to delete id=1024")
		}

		// Division by zero outside narrowed PK span does not run (UPDATE, DELETE, INSERT ... SELECT).
		plUpdDiv := planSQL(t, base, "UPDATE t SET pad = 'ok' WHERE id = 1 AND 1 / v > 0", nil, false)
		if res, err := ExecuteDMLChunk(base, newMemAcct(t, nil), plUpdDiv, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10)); err != nil || res.ProcessedRows != 1 {
			t.Fatalf("UPDATE div0 outside span = (%+v, %v), want 1 row", res, err)
		}
		plInsDiv := planSQL(t, base, "INSERT INTO dst (id, v) SELECT id, v FROM t WHERE id = 1 AND 1 / v > 0", nil, false)
		if res, err := ExecuteDMLChunk(base, newMemAcct(t, nil), plInsDiv, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10)); err != nil || res.ProcessedRows != 1 {
			t.Fatalf("INSERT SELECT div0 outside span = (%+v, %v), want 1 row", res, err)
		}
		plDelDiv := planSQL(t, base, "DELETE FROM t WHERE id = 1 AND 1 / v > 0", nil, false)
		if res, err := ExecuteDMLChunk(base, newMemAcct(t, nil), plDelDiv, bind.Values(), &pageTestLeader{}, defaultOpts(opt.None[[]byte](), 10)); err != nil || res.ProcessedRows != 1 {
			t.Fatalf("DELETE div0 outside span = (%+v, %v), want 1 row", res, err)
		}
	})

	t.Run("insert_select_filter_and_unnest_residuals", func(t *testing.T) {
		arrStr, err := types.ArrayOf(types.Of(types.String))
		if err != nil {
			t.Fatal(err)
		}
		src := catalog.NewTable(921)
		sID, _ := src.AddColumn("id", types.Of(types.Int64))
		_, _ = src.AddColumn("keep", types.Of(types.Int64))
		_, _ = src.AddColumn("tags", arrStr)
		_ = src.SetPrimaryKey("_pkey", []catalog.ColumnID{sID})

		dst := catalog.NewTable(922)
		dID, _ := dst.AddColumn("id", types.Of(types.Int64))
		dTag, _ := dst.AddColumn("tag", types.Of(types.String))
		_ = dst.SetPrimaryKey("_pkey", []catalog.ColumnID{dID, dTag})

		cat := newMultiCatalog(namedTable{"src", src}, namedTable{"dst", dst})
		tx := newPageTestTxn(cat)
		for _, r := range []struct {
			id, keep int64
			tags     []types.Value
		}{
			{1, 1, []types.Value{types.StringValue("a"), types.StringValue("skip")}},
			{2, 0, []types.Value{types.StringValue("a")}},
			{5, 1, []types.Value{types.StringValue("skip")}},
			{9, 1, []types.Value{types.StringValue("b")}},
		} {
			seedTableRows(t, tx, "src", src, tenant.Key{}, [][]types.Value{
				{types.Int64Value(r.id), types.Int64Value(r.keep), types.ArrayValue(r.tags)},
			})
		}
		rtx := &recordingTxn{pageTestTxn: tx}
		pl := planSQL(t, tx, "INSERT INTO dst (id, tag) SELECT s.id, tag FROM src AS s, unnest(s.tags) AS tag WHERE s.id IN (1, 2, 5, 9) AND s.keep = 1 AND tag <> 'skip'", nil, false)
		var (
			after   = opt.None[[]byte]()
			total   uint64
			chunks  int
			reached bool
		)
		for !reached {
			res, e := ExecuteDMLChunk(rtx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, defaultOpts(after, 1))
			if e != nil {
				t.Fatalf("INSERT SELECT chunk %d: %v", chunks, e)
			}
			total += res.ProcessedRows
			after = res.LastPK
			reached = res.ReachedEnd
			chunks++
			if chunks > 10 {
				t.Fatal("too many chunks")
			}
		}
		if total != 2 {
			t.Fatalf("INSERT SELECT total = %d, want 2 ((1,'a'), (9,'b'))", total)
		}
		if hasRangeReadForTable(rtx.reads, src) {
			t.Fatalf("INSERT SELECT recorded outer range read on src: %+v", rtx.reads)
		}

		// Disjoint-span INSERT ... SELECT enforces MaxReadBytes and MaxWriteBytes caps.
		srcW := catalog.NewTable(923)
		swID, _ := srcW.AddColumn("id", types.Of(types.Int64))
		_, _ = srcW.AddColumn("pad", types.Of(types.String))
		_ = srcW.SetPrimaryKey("_pkey", []catalog.ColumnID{swID})
		dstW := catalog.NewTable(924)
		dwID, _ := dstW.AddColumn("id", types.Of(types.Int64))
		_, _ = dstW.AddColumn("pad", types.Of(types.String))
		_ = dstW.SetPrimaryKey("_pkey", []catalog.ColumnID{dwID})
		catW := newMultiCatalog(namedTable{"srcw", srcW}, namedTable{"dstw", dstW})
		txW := newPageTestTxn(catW)
		wide := strings.Repeat("z", 1024)
		for _, id := range []int64{1, 5, 10} {
			seedTableRows(t, txW, "srcw", srcW, tenant.Key{}, [][]types.Value{
				{types.Int64Value(id), types.StringValue(wide)},
			})
		}
		plW := planSQL(t, txW, "INSERT INTO dstw (id, pad) SELECT id, pad FROM srcw WHERE id IN (1, 5, 10)", nil, false)
		wRead, err := ExecuteDMLChunk(txW, newMemAcct(t, nil), plW, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       opt.None[[]byte](),
			MaxRows:       10,
			MaxReadBytes:  1500,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		})
		if err != nil || wRead.ReachedEnd || wRead.ProcessedRows != 1 || !wRead.LastPK.IsSome() {
			t.Fatalf("INSERT SELECT MaxReadBytes = (%+v, %v), want 1 row non-terminal", wRead, err)
		}
		wWrite, err := ExecuteDMLChunk(txW, newMemAcct(t, nil), plW, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       wRead.LastPK,
			MaxRows:       10,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 500,
			FrozenNow:     frozen,
		})
		if err != nil || wWrite.ReachedEnd || wWrite.ProcessedRows != 1 || !wWrite.LastPK.IsSome() {
			t.Fatalf("INSERT SELECT MaxWriteBytes = (%+v, %v), want 1 row non-terminal", wWrite, err)
		}
		wEnd, err := ExecuteDMLChunk(txW, newMemAcct(t, nil), plW, bind.Values(), &pageTestLeader{}, DMLChunkOptions{
			AfterPK:       wWrite.LastPK,
			MaxRows:       10,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		})
		if err != nil || !wEnd.ReachedEnd || wEnd.ProcessedRows != 1 {
			t.Fatalf("INSERT SELECT final chunk = (%+v, %v), want 1 row terminal", wEnd, err)
		}
	})
}

func TestExecuteDMLChunkPlanFlipsAndDynamicINOracle(t *testing.T) {
	frozen := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	opts := func(after opt.Val[[]byte], maxRows int) DMLChunkOptions {
		return DMLChunkOptions{
			AfterPK:       after,
			MaxRows:       maxRows,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		}
	}

	t.Run("range_bitmap_flips_between_chunks", func(t *testing.T) {
		tbl := catalog.NewTable(931)
		if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddColumn("v", types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
		if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		cat := newMultiCatalog(namedTable{"t", tbl})
		tx := newPageTestTxn(cat)
		for _, id := range []int64{1, 3, 5, 7} {
			seedTableRows(t, tx, "t", tbl, tenant.Key{}, [][]types.Value{
				{types.Int64Value(id), types.Int64Value(10)},
			})
		}
		// Every row has v = 10; IN (1, 5, 7) excludes row 3.
		// Flip Range -> Bitmap after chunk 1, then Bitmap -> Range after chunk 2.
		const sql = "UPDATE t SET v = 99 WHERE id IN (1, 5, 7) AND v = 10"

		pl1 := planSQL(t, tx, sql, nil, false)
		if plan.Scans(pl1)[0].Bitmap != nil {
			t.Fatal("expected initial Range plan before index exists")
		}
		c1, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl1, bind.Values(), &pageTestLeader{}, opts(opt.None[[]byte](), 1))
		if err != nil || c1.ProcessedRows != 1 || c1.ReachedEnd {
			t.Fatalf("Range chunk 1 = (%+v, %v), want 1 row non-terminal", c1, err)
		}

		// Add index metadata on v so planSQL switches to a Bitmap plan;
		// primaryKeySet still narrows the PK scan directly to {1, 5, 7}.
		if _, err := tbl.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		pl2 := planSQL(t, tx, sql, nil, false)
		if plan.Scans(pl2)[0].Bitmap == nil {
			t.Fatal("expected Bitmap plan after adding index on v")
		}
		c2, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl2, bind.Values(), &pageTestLeader{}, opts(c1.LastPK, 1))
		if err != nil || c2.ProcessedRows != 1 || c2.ReachedEnd {
			t.Fatalf("Bitmap chunk 2 = (%+v, %v), want 1 row non-terminal", c2, err)
		}

		// Drop index on v so Range plan is chosen again.
		tbl.Indexes = nil
		pl3 := planSQL(t, tx, sql, nil, false)
		if plan.Scans(pl3)[0].Bitmap != nil {
			t.Fatal("expected Range plan after dropping index on v")
		}
		c3, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl3, bind.Values(), &pageTestLeader{}, opts(c2.LastPK, 1))
		if err != nil || c3.ProcessedRows != 1 || !c3.ReachedEnd {
			t.Fatalf("Range chunk 3 = (%+v, %v), want 1 row terminal", c3, err)
		}
		// Check whole result matches expected rows.
		ct := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
		sp, _ := tablekey.TableRowSpan(tbl.ID, keyspace.NoTenant().Scope())
		got := map[int64]int64{}
		_ = tx.LookupRange(sp.Start, sp.End, func(k, v []byte) error {
			row, derr := access.DecodeKVRow(nil, newMemAcct(t, nil), ct, k, v, codec.Every())
			if derr != nil {
				return derr
			}
			got[row.Values()[0].AsInt64()] = row.Values()[1].AsInt64()
			return nil
		})
		if got[1] != 99 || got[3] != 10 || got[5] != 99 || got[7] != 99 {
			t.Fatalf("rows after Range<->Bitmap flips = %+v, want {1:99 3:10 5:99 7:99}", got)
		}
	})

	t.Run("dynamic_in_cursor_relative_snapshot_oracle", func(t *testing.T) {
		outer := catalog.NewTable(941)
		if _, err := outer.AddColumn("id", types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
		if _, err := outer.AddColumn("v", types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
		if err := outer.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		inner := catalog.NewTable(942)
		if _, err := inner.AddColumn("k", types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
		if err := inner.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		cat := newMultiCatalog(namedTable{"outer_t", outer}, namedTable{"inner_t", inner})
		tx := newPageTestTxn(cat)
		outerIDs := []int64{1, 3, 7, 20}
		for _, id := range outerIDs {
			seedTableRows(t, tx, "outer_t", outer, tenant.Key{}, [][]types.Value{{types.Int64Value(id), types.Int64Value(0)}})
		}
		setInner := func(ks []int64) {
			t.Helper()
			sp, err := tablekey.TableRowSpan(inner.ID, keyspace.NoTenant().Scope())
			if err != nil {
				t.Fatal(err)
			}
			if err := tx.DeleteRange(sp.Start, opt.Some(sp.End)); err != nil {
				t.Fatal(err)
			}
			for _, k := range ks {
				seedTableRows(t, tx, "inner_t", inner, tenant.Key{}, [][]types.Value{{types.Int64Value(k)}})
			}
		}
		readOuter := func() map[int64]int64 {
			t.Helper()
			ct := codec.Prepare(catalog.TableRef{Def: outer, Name: "public.outer_t"})
			sp, _ := tablekey.TableRowSpan(outer.ID, keyspace.NoTenant().Scope())
			m := map[int64]int64{}
			if err := tx.LookupRange(sp.Start, sp.End, func(k, v []byte) error {
				row, derr := access.DecodeKVRow(nil, newMemAcct(t, nil), ct, k, v, codec.Every())
				if derr != nil {
					return derr
				}
				m[row.Values()[0].AsInt64()] = row.Values()[1].AsInt64()
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			return m
		}
		pkOf := func(id int64) []byte {
			t.Helper()
			rk, err := codec.BuildRowKey(outer, keyspace.NoTenant(), []types.Value{types.Int64Value(id)})
			if err != nil {
				t.Fatal(err)
			}
			_, _, pk, err := tablekey.DecodeTableRowPrefix(rk, outer.TenantTypeID())
			if err != nil {
				t.Fatal(err)
			}
			return pk
		}
		idOfPK := func(pk opt.Val[[]byte]) opt.Val[int64] {
			b, ok := pk.Get()
			if !ok {
				return opt.None[int64]()
			}
			for _, id := range outerIDs {
				if bytes.Equal(pkOf(id), b) {
					return opt.Some(id)
				}
			}
			t.Fatalf("unknown PK bytes %x", b)
			return opt.None[int64]()
		}

		// Snapshot schedule: {7, 20} -> {3, 20} (inserts 3 behind cursor 7, drops 7).
		// Chunk 1 entry=None, snapshot={7,20}: mutates 7, exit=7.
		// Chunk 2 entry=7, snapshot={3,20}: mutates 20 (strictly over (7, 20]), NOT 3 behind cursor).
		const sql = "UPDATE outer_t SET v = v + 1 WHERE id IN (SELECT k FROM inner_t)"
		snapshots := [][]int64{
			{7, 20},
			{3, 20},
		}
		entry := opt.None[[]byte]()
		var mutatedAll []int64
		for i, snap := range snapshots {
			setInner(snap)
			before := readOuter()
			pl := planSQL(t, tx, sql, nil, false)
			res, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, opts(entry, 1))
			if err != nil {
				t.Fatalf("chunk %d: %v", i, err)
			}
			after := readOuter()
			entryID, hasEntry := idOfPK(entry).Get()
			exitID, hasExit := idOfPK(res.LastPK).Get()
			if !hasExit && !res.ReachedEnd {
				t.Fatalf("chunk %d: non-terminal with no LastPK", i)
			}
			snapSet := map[int64]bool{}
			for _, k := range snap {
				snapSet[k] = true
			}
			for _, id := range outerIDs {
				inWindow := (!hasEntry || id > entryID) && (!hasExit || id <= exitID)
				wantDelta := int64(0)
				if inWindow && snapSet[id] {
					wantDelta = 1
					mutatedAll = append(mutatedAll, id)
				}
				if gotDelta := after[id] - before[id]; gotDelta != wantDelta {
					t.Fatalf("chunk %d (snap=%v entry=%v exit=%v) id=%d delta=%d, want %d", i, snap, entryID, exitID, id, gotDelta, wantDelta)
				}
			}
			entry = res.LastPK
			if res.ReachedEnd {
				break
			}
		}
		if !slices.Equal(mutatedAll, []int64{7, 20}) {
			t.Fatalf("mutated IDs = %v, want [7 20] (3 inserted behind cursor must be skipped)", mutatedAll)
		}

		// Insert a newly eligible key ahead of cursor: {1, 20} -> {7, 20} -> {7, 20}.
		tx3 := newPageTestTxn(cat)
		tx = tx3
		for _, id := range outerIDs {
			seedTableRows(t, tx, "outer_t", outer, tenant.Key{}, [][]types.Value{{types.Int64Value(id), types.Int64Value(0)}})
		}
		var aheadMutated []int64
		aheadSnaps := [][]int64{{1, 20}, {7, 20}, {7, 20}}
		entry = opt.None[[]byte]()
		for i, snap := range aheadSnaps {
			setInner(snap)
			before := readOuter()
			pl := planSQL(t, tx, sql, nil, false)
			res, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{}, opts(entry, 1))
			if err != nil {
				t.Fatalf("ahead chunk %d: %v", i, err)
			}
			after := readOuter()
			entryID, hasEntry := idOfPK(entry).Get()
			exitID, hasExit := idOfPK(res.LastPK).Get()
			if !hasExit && !res.ReachedEnd {
				t.Fatalf("ahead chunk %d: non-terminal with no LastPK", i)
			}
			snapSet := map[int64]bool{}
			for _, k := range snap {
				snapSet[k] = true
			}
			for _, id := range outerIDs {
				inWindow := (!hasEntry || id > entryID) && (!hasExit || id <= exitID)
				wantDelta := int64(0)
				if inWindow && snapSet[id] {
					wantDelta = 1
					aheadMutated = append(aheadMutated, id)
				}
				if gotDelta := after[id] - before[id]; gotDelta != wantDelta {
					t.Fatalf("ahead chunk %d (snap=%v entry=%v exit=%v) id=%d delta=%d, want %d", i, snap, entryID, exitID, id, gotDelta, wantDelta)
				}
			}
			entry = res.LastPK
			if res.ReachedEnd {
				break
			}
		}
		if !slices.Equal(aheadMutated, []int64{1, 7, 20}) {
			t.Fatalf("ahead mutated IDs = %v, want [1 7 20]", aheadMutated)
		}

		// Static predicate whole-result equivalence against full scan.
		txNarrow := newPageTestTxn(cat)
		txFull := newPageTestTxn(cat)
		for _, id := range outerIDs {
			seedTableRows(t, txNarrow, "outer_t", outer, tenant.Key{}, [][]types.Value{{types.Int64Value(id), types.Int64Value(0)}})
			seedTableRows(t, txFull, "outer_t", outer, tenant.Key{}, [][]types.Value{{types.Int64Value(id), types.Int64Value(0)}})
		}
		plN := planSQL(t, txNarrow, "UPDATE outer_t SET v = 42 WHERE id IN (3, 20) AND v = 0", nil, false)
		plF := planSQL(t, txFull, "UPDATE outer_t SET v = 42 WHERE (id + 0) IN (3, 20) AND v = 0", nil, false)
		entry = opt.None[[]byte]()
		for {
			res, err := ExecuteDMLChunk(txNarrow, newMemAcct(t, nil), plN, bind.Values(), &pageTestLeader{}, opts(entry, 1))
			if err != nil {
				t.Fatal(err)
			}
			entry = res.LastPK
			if res.ReachedEnd {
				break
			}
		}
		if _, err := ExecuteDMLChunk(txFull, newMemAcct(t, nil), plF, bind.Values(), &pageTestLeader{}, opts(opt.None[[]byte](), 100)); err != nil {
			t.Fatal(err)
		}
		tx = txNarrow
		gotN := readOuter()
		tx = txFull
		gotF := readOuter()
		for _, id := range outerIDs {
			if gotN[id] != gotF[id] {
				t.Fatalf("static equivalence mismatch at id=%d: narrowed=%d full=%d", id, gotN[id], gotF[id])
			}
		}
	})
}

func TestScanKeySetRowsSuffixAllocsFlat(t *testing.T) {
	sizes := workmeter.Sizes{Small: 100, Large: 10000}
	def := catalog.NewTable(951)
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat := newMultiCatalog(namedTable{"t", def})
	rowSpace, err := tablekey.TableRowSpan(def.ID, keyspace.NoTenant().Scope())
	if err != nil {
		t.Fatal(err)
	}
	frozen := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	buildFixture := func(n int) (*pageTestTxn, scanplan.KeySet, *tableDML, *bind.Env, codec.Table, []byte) {
		tx := newPageTestTxn(cat)
		// Non-adjacent gaps (stride 3) prevent KeySetOf from coalescing spans.
		spans := make([]keyspace.Span, 0, n)
		for i := range n {
			id := int64(i*3 + 2)
			k, err := codec.BuildRowKey(def, keyspace.NoTenant(), []types.Value{types.Int64Value(id)})
			if err != nil {
				t.Fatal(err)
			}
			spans = append(spans, keyspace.Span{Start: k, End: codec.KeyAfter(k)})
		}
		seedTableRows(t, tx, "t", def, tenant.Key{}, [][]types.Value{
			{types.Int64Value(2), types.Int64Value(1)},
			{types.Int64Value(5), types.Int64Value(1)},
			{types.Int64Value(8), types.Int64Value(1)},
		})
		k2, err := codec.BuildRowKey(def, keyspace.NoTenant(), []types.Value{types.Int64Value(2)})
		if err != nil {
			t.Fatal(err)
		}
		_, _, pk2, err := tablekey.DecodeTableRowPrefix(k2, def.TenantTypeID())
		if err != nil {
			t.Fatal(err)
		}
		ks, err := scanplan.KeySetOf(rowSpace, spans...)
		if err != nil {
			t.Fatal(err)
		}
		if ks.Len() != n {
			t.Fatalf("ks.Len() = %d, want %d disjoint spans", ks.Len(), n)
		}
		pl := planSQL(t, tx, "UPDATE t SET v = 2", nil, false)
		r, env := newRun(Transactional(tx), tx, newMemAcct(t, nil), pl, bind.Values(), &pageTestLeader{})
		t.Cleanup(func() { _ = r.cursors.close() })
		ct := codec.Prepare(catalog.TableRef{Def: def, Name: "public.t"})
		return tx, ks, newTableDML(tx, r), env, ct, pk2
	}

	visits := map[int]uint64{}
	workmeter.Check(t, "resolveChunkKeySet+ScanChunk suffix allocs", sizes, workmeter.Flat{Slack: 2}, func(n int) uint64 {
		tx, ks, d, env, ct, pk2 := buildFixture(n)
		opts := DMLChunkOptions{
			AfterPK:       opt.Some(pk2),
			MaxRows:       1,
			MaxReadBytes:  64 << 20,
			MaxWriteBytes: 64 << 20,
			FrozenNow:     frozen,
		}
		var lastVisits uint64
		allocs := testing.AllocsPerRun(1, func() {
			lastVisits = 0
			resolved, rerr := resolveChunkKeySet(ct, tenant.Key{}, &plan.Scan{}, env, opts.AfterPK, func(*plan.Scan, *bind.Env) (opt.Val[scanplan.KeySet], error) {
				return opt.Some(ks), nil
			})
			if rerr != nil {
				t.Fatalf("n=%d: resolveChunkKeySet: %v", n, rerr)
			}
			lookup := func(lower, upper []byte, fn func(key, value []byte) error) error {
				lastVisits++
				return tx.LookupRange(lower, upper, fn)
			}
			res, err := access.ScanChunk(access.ScanChunkConfig{
				Source:             Transactional(tx).scanSource(),
				LookupRange:        lookup,
				Get:                d.tx.Get,
				Account:            d.acct,
				Table:              ct,
				KeySet:             resolved,
				Need:               codec.Every(),
				MaxRows:            opt.Some(opts.MaxRows),
				SubBatchCap:        opt.None[int](),
				MaxReadBytes:       opts.MaxReadBytes,
				MaxWriteBytes:      opts.MaxWriteBytes,
				MaxHeldBytes:       opt.Some[int64](account.MemoryMax / 2),
				MinStatementMemory: opt.None[int64](),
				ReadRecordReserve:  opt.None[int64](),
				CountScanBytes:     true,
			}, func(codec.KVRow, []byte, int) (access.ScanChunkVisitResult, error) {
				return access.ScanChunkAccept{WriteBytes: 0, HeldBytes: 0}, nil
			})
			if err != nil || res.ReachedEnd {
				t.Fatalf("n=%d: ScanChunk = (reached=%t, err=%v), want (false, nil)", n, res.ReachedEnd, err)
			}
		})
		visits[n] = lastVisits
		return uint64(allocs)
	})
	if visits[sizes.Small] != 1 || visits[sizes.Large] != 1 {
		t.Fatalf("ScanChunk suffix visits: small=%d large=%d, want 1 and 1", visits[sizes.Small], visits[sizes.Large])
	}
	t.Logf("ScanChunk suffix visits: n=%d -> %d, n=%d -> %d", sizes.Small, visits[sizes.Small], sizes.Large, visits[sizes.Large])
}
