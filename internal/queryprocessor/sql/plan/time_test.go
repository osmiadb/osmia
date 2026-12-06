package plan

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// facts returns the Append-Only table with the object ID 7:
//
//	at TIMESTAMP, a INT64, b STRING, c INT64, TIME INDEX (at), INDEX (b), INDEX (a)
func facts(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	tbl.AppendOnly = true
	for _, c := range []catalog.Column{{Name: "at", Type: types.Of(types.Timestamp)}, {Name: "a", Type: types.Of(types.Int64)}, {Name: "b", Type: types.Of(types.String)}, {Name: "c", Type: types.Of(types.Int64)}} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	tbl.TimeIndexColumn = 1
	for _, col := range []catalog.ColumnID{3, 2} {
		if _, err := tbl.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := catalog.EncodeDescriptor(tbl); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// A read of an Append-Only table is a read by its TIME INDEX. The
// conditions of the outermost AND on the column of TIME INDEX narrow its
// range: the comparisons, BETWEEN, '=', and IN. The conditions of equality
// on the indexed columns, '=' and IN, are its filters, in the byte order of
// the names of their columns. A condition under OR, on a column with no
// index, or IS NULL narrows nothing.
func TestTheReadOfAnAppendOnlyTableUsesItsTimeIndex(t *testing.T) {
	tbl := facts(t)
	for _, c := range []struct {
		where   string
		narrows bool
		filters []string
	}{
		{"", false, nil},
		{"WHERE at >= '2026-01-01T00:00:00Z'", true, nil},
		{"WHERE at BETWEEN '2026-01-01T00:00:00Z' AND '2026-01-02T00:00:00Z'", true, nil},
		{"WHERE at = '2026-01-01T00:00:00Z' AND c = 1", true, nil},
		{"WHERE at IN ('2026-01-01T00:00:00Z', '2026-01-03T00:00:00Z')", true, nil},
		{"WHERE b = 'x' AND a IN (1, 2)", false, []string{"a", "b"}},
		{"WHERE a = 1 OR at > '2026-01-01T00:00:00Z'", false, nil},
		{"WHERE c = 1 AND a > 3", false, nil},
		{"WHERE b IS NULL", false, nil},
	} {
		p := planOf(t, tbl, "SELECT * FROM t "+c.where, nil)
		scans := Scans(p)
		if len(scans) != 1 || scans[0].Time == nil {
			t.Fatalf("%s: the plan has the scans %v, want a read by the TIME INDEX", c.where, scans)
		}
		reads := Reads(p)
		if len(reads) != 1 {
			t.Fatalf("%s: the plan has the reads %v, want one", c.where, reads)
		}
		r := reads[0]
		var cols []string
		if c.narrows {
			cols = []string{"at"}
		}
		if r.KeyType != "TIME INDEX" || r.KeyName != "" || !slices.Equal(r.RangeColumns, cols) || !slices.Equal(r.FilterIndexes, c.filters) && len(r.FilterIndexes)+len(c.filters) > 0 {
			t.Errorf("%s: the read is %+v, want TIME INDEX, the range columns %v, and the filters %v", c.where, r, cols, c.filters)
		}
	}
}
