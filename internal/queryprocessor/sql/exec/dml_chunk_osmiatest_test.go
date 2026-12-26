//go:build osmiatest

package exec

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
		row, err := codec.Encode(at, []types.Value{
			types.Int64Value(id), types.Int64Value(1), types.Int64Value(id * 10),
			types.Int64Value(0), types.Int64Value(id), types.BoolValue(true),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, newMemAcct(t, nil), &at, "VALUES", rowwrite.Change{New: &row}); err != nil {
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
