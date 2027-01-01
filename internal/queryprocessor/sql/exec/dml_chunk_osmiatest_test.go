//go:build osmiatest

package exec

import (
	"bytes"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// badBool is a payload byte that no decode of a BOOL accepts. A column that
// holds it can only be skipped or copied, so a chunk that decodes it fails.
const badBool = 2

// chunkNeedTable returns a table whose rows have a column that WHERE reads
// (w), one that SET reads (src), one that SET writes (dst), one that only an
// index reads (ix), and one that no statement reads (flag), which holds
// badBool in every row. It returns the key of each row.
func chunkNeedTable(t *testing.T) (*pageTestTxn, []string) {
	t.Helper()
	tbl := catalog.NewTable(31)
	for _, c := range []struct {
		name string
		kind types.Kind
	}{{"id", types.Int64}, {"w", types.Int64}, {"src", types.Int64}, {"dst", types.Int64}, {"ix", types.Int64}, {"flag", types.Bool}} {
		if _, err := tbl.AddColumn(c.name, types.Of(c.kind)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddIndex(5); err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(oneTable{t: tbl})
	at := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	var rowKeys []string
	for id := range int64(3) {
		row, err := rowwrite.NewCheckedRow(at, []types.Value{
			types.Int64Value(id), types.Int64Value(1), types.Int64Value(id * 10),
			types.Int64Value(0), types.Int64Value(id), types.BoolValue(true),
		}, nil, allowAllCheck)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, newMemAcct(t, nil), &at, "VALUES", rowwrite.Change{New: opt.Some(row)}); err != nil {
			t.Fatal(err)
		}
		value := tx.keys[string(row.Key())]
		if len(value) == 0 || value[len(value)-1] != 1 {
			t.Fatalf("row %d: value %x does not end with the true BOOL of flag", id, value)
		}
		value[len(value)-1] = badBool
		rowKeys = append(rowKeys, string(row.Key()))
	}
	return tx, rowKeys
}

func runNeedChunk(t *testing.T, tx *pageTestTxn, sql string) DMLChunkResult {
	t.Helper()
	res, err := ExecuteDMLChunk(tx, newMemAcct(t, nil), planSQL(t, tx, sql, nil, false), bind.Values(), &pageTestLeader{}, DMLChunkOptions{
		AfterPK:       opt.None[[]byte](),
		MaxRows:       100,
		MaxReadBytes:  64 << 20,
		MaxWriteBytes: 64 << 20,
		FrozenNow:     time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("ExecuteDMLChunk(%s): %v", sql, err)
	}
	return res
}

// A chunk decodes only the columns that its statement and the maintenance of
// the table read. A column that it does not read keeps its stored bytes, and a
// column that it reads but did not request is a hole, which panics.
func TestDMLChunkDecodesOnlyTheColumnsItNeeds(t *testing.T) {
	t.Run("update", func(t *testing.T) {
		tx, rowKeys := chunkNeedTable(t)
		res := runNeedChunk(t, tx, "UPDATE t SET dst = src + 1 WHERE w = 1")
		if res.ProcessedRows != 3 || !res.ReachedEnd {
			t.Fatalf("chunk = %+v, want 3 rows and the end", res)
		}
		for _, key := range rowKeys {
			value := tx.keys[key]
			if len(value) == 0 || value[len(value)-1] != badBool {
				t.Fatalf("value %x, want the stored byte of flag kept", value)
			}
		}
	})
	t.Run("delete", func(t *testing.T) {
		tx, rowKeys := chunkNeedTable(t)
		res := runNeedChunk(t, tx, "DELETE FROM t WHERE w = 1")
		if res.ProcessedRows != 3 || !res.ReachedEnd {
			t.Fatalf("chunk = %+v, want 3 rows and the end", res)
		}
		for _, key := range rowKeys {
			if _, ok := tx.keys[key]; ok {
				t.Fatalf("the row %x remains", key)
			}
		}
	})
}

func TestResolveChunkKeySetCrossTenantBleedBypass(t *testing.T) {
	def := catalog.NewTable(32)
	if _, err := def.AddColumn("g", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	def.TenantType = typestest.TenantTypeID
	def.TenantColumn = 1
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	tn, err := tenant.Parse(typestest.TenantTypeID, "t1", "test")
	if err != nil {
		t.Fatal(err)
	}
	ct := codec.Prepare(catalog.TableRef{Def: def, Name: "public.b"})
	// Mirror updateChunk/deleteChunk clearing t.Tenant under DefectDMLChunkCrossTenantBleed.
	ct.Tenant = tenant.Key{}
	kt, err := codec.KeyTenant(def, tn)
	if err != nil {
		t.Fatal(err)
	}
	rowSpace, err := tablekey.TableRowSpan(def.ID, kt.Scope())
	if err != nil {
		t.Fatal(err)
	}
	groupSpace := tablekey.TableRowGroupSpan(def.ID)

	testport.SetDefect(testport.DefectDMLChunkCrossTenantBleed, true)
	t.Cleanup(func() { testport.SetDefect(testport.DefectDMLChunkCrossTenantBleed, false) })

	called := 0
	badKeySet := func(*plan.Scan, *bind.Env) (opt.Val[scanplan.KeySet], error) {
		called++
		return opt.Some(scanplan.EmptyKeySet(groupSpace)), nil
	}
	ks, err := resolveChunkKeySet(ct, tn, &plan.Scan{}, &bind.Env{}, opt.None[[]byte](), badKeySet)
	if err != nil {
		t.Fatalf("resolveChunkKeySet(bleed): %v", err)
	}
	if called != 0 {
		t.Fatalf("primaryKeySet called %d times under bleed defect, want 0", called)
	}
	spans := ks.Spans()
	if len(spans) != 1 || !bytes.Equal(spans[0].Start, rowSpace.Start) || !bytes.Equal(spans[0].End, groupSpace.End) {
		t.Fatalf("bleed spans = %+v, want [%x, %x)", spans, rowSpace.Start, groupSpace.End)
	}

	k1, err := codec.BuildRowKey(def, kt, []types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	_, _, pk1, err := tablekey.DecodeTableRowPrefix(k1, def.TenantTypeID())
	if err != nil {
		t.Fatal(err)
	}
	lastKey, err := codec.TableRowKeyFromPK(def.ID, kt, pk1)
	if err != nil {
		t.Fatal(err)
	}
	ksAfter, err := resolveChunkKeySet(ct, tn, &plan.Scan{}, &bind.Env{}, opt.Some(pk1), badKeySet)
	if err != nil {
		t.Fatalf("resolveChunkKeySet(bleed, afterPK): %v", err)
	}
	if called != 0 {
		t.Fatalf("primaryKeySet called %d times under bleed defect with afterPK, want 0", called)
	}
	afterSpans := ksAfter.Spans()
	wantStart := codec.KeyAfter(lastKey)
	if len(afterSpans) != 1 || !bytes.Equal(afterSpans[0].Start, wantStart) || !bytes.Equal(afterSpans[0].End, groupSpace.End) {
		t.Fatalf("bleed afterPK spans = %+v, want [%x, %x)", afterSpans, wantStart, groupSpace.End)
	}
}
