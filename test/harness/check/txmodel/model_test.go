package txmodel

import (
	"bytes"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestModelApplyTracksTableVersionsAndCanBeNoOpDDL(t *testing.T) {
	m := NewModel(sqlmodel.DefaultTenantLayout())
	tbl := catalog.NewTable(42)
	k, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{k}); err != nil {
		t.Fatal(err)
	}
	ch := NewEntryChanges()
	ch.Names["t"] = 42
	ch.Tables[42] = tbl
	if err := m.Apply(1, ch, nil); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	v := m.Version("t", 1)
	if v == nil || v.Table == nil || v.Table.ID != 42 {
		t.Fatalf("Version(t, 1) = %+v, want table ID 42", v)
	}
	p, perr := syntax.Parse("CREATE TABLE IF NOT EXISTS t (k INT64, PRIMARY KEY (k))")
	if perr != nil {
		t.Fatal(perr)
	}
	if !CanBeNoOpDDL([]syntax.Statement{p.Statement}) {
		t.Fatal("CanBeNoOpDDL returned false for CREATE TABLE IF NOT EXISTS")
	}
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{"CREATE EVENT el_t (type STRING, payload BYTES)", false},
		{"CREATE EVENT IF NOT EXISTS el_t (type STRING, payload BYTES)", true},
		{"DROP EVENT el_t", false},
		{"DROP EVENT IF EXISTS el_t", true},
	} {
		ep, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatal(perr)
		}
		if got := CanBeNoOpDDL([]syntax.Statement{ep.Statement}); got != tc.want {
			t.Errorf("CanBeNoOpDDL(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
	if EntryRowViolations(logentry.LSN(1), NewEntryChanges()) != nil {
		t.Fatal("EntryRowViolations returned violations for empty EntryChanges")
	}
	rawKey, err := RowRawKey(tbl, []history.Value{history.Int64Value(7)})
	if err != nil || len(rawKey) == 0 {
		t.Fatalf("RowRawKey = (%x, %v), want non-empty key", rawKey, err)
	}
}

func TestModelCellsEffectsAndRangeDelete(t *testing.T) {
	tbl := cellTestTable(71)
	big := bytes.Repeat([]byte("m"), 600)
	rk, rv, ck := buildMarkedRow(t, tbl, 1, 1, 3, big, true)

	empty := NewEntryChanges()
	if got := empty.TableEffects(); len(got) != 0 {
		t.Fatalf("empty TableEffects = %v, want empty", got)
	}
	if !empty.NoDataOrCatalogEffects() {
		t.Fatal("empty NoDataOrCatalogEffects = false, want true")
	}
	if empty.HasNonStatsEffects() {
		t.Fatal("empty HasNonStatsEffects = true, want false")
	}

	cellOnly := NewEntryChanges()
	cellOnly.Cells = []logentry.Mutation{logentry.TablePut{Key: ck, Value: big}}
	if got := cellOnly.TableEffects(); !slices.Equal(got, []string{"rows"}) {
		t.Fatalf("cellOnly TableEffects = %v, want [rows]", got)
	}
	if cellOnly.NoDataOrCatalogEffects() {
		t.Fatal("cellOnly NoDataOrCatalogEffects = true, want false")
	}
	if !cellOnly.HasNonStatsEffects() {
		t.Fatal("cellOnly HasNonStatsEffects = false, want true")
	}

	m := newModelWithCellTable(t, tbl)
	chPut, vs, _ := runCellEntry(t, m, 2,
		logentry.TablePut{Key: rk, Value: rv},
		logentry.TablePut{Key: ck, Value: big},
	)
	requireClean(t, vs)
	if err := m.Apply(2, chPut, nil); err != nil {
		t.Fatal(err)
	}
	if len(m.rows[tbl.ID]) != 1 || len(m.cells) != 1 {
		t.Fatalf("after put: rows=%d cells=%d, want 1 and 1", len(m.rows[tbl.ID]), len(m.cells))
	}
	rowSpan := tablekey.TableRowGroupSpan(tbl.ID)
	cellSpan := tablekey.RowCellGroupSpan(tbl.ID)
	chRange, _, _ := runCellEntry(t, m, 3,
		logentry.TableDeleteRange{Lower: rowSpan.Start, Upper: rowSpan.End},
		logentry.TableDeleteRange{Lower: cellSpan.Start, Upper: cellSpan.End},
	)
	if err := m.Apply(3, chRange, nil); err != nil {
		t.Fatal(err)
	}
	if len(m.rows[tbl.ID]) != 0 || len(m.cells) != 0 {
		t.Fatalf("after row+cell range delete: rows=%d cells=%d, want 0 and 0", len(m.rows[tbl.ID]), len(m.cells))
	}
}
