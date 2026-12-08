package plan

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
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
		if r.KeyType != "TIME_INDEX" || r.KeyName != "" || !slices.Equal(r.RangeColumns, cols) || !slices.Equal(r.FilterIndexes, c.filters) && len(r.FilterIndexes)+len(c.filters) > 0 {
			t.Errorf("%s: the read is %+v, want TIME INDEX, the range columns %v, and the filters %v", c.where, r, cols, c.filters)
		}
	}
}

// hasSort reports whether a node under n sorts its rows.
func hasSort(n Node) bool {
	if _, ok := n.(*Sort); ok {
		return true
	}
	return slices.ContainsFunc(n.Inputs(), hasSort)
}

// A read of an Append-Only table gives the rows of one tenant in the order
// of their time index values, so an ORDER BY of the column of TIME INDEX
// alone needs no sort: the scan reads in reverse for DESC, and a LIMIT stops
// it. An ORDER BY with another item, or of a grouped query, sorts.
func TestAnOrderOfTheTimeIndexAloneReadsTheTableInOrder(t *testing.T) {
	tbl := facts(t)
	for _, c := range []struct {
		sql           string
		sort, reverse bool
	}{
		{"SELECT a FROM t ORDER BY at", false, false},
		{"SELECT a FROM t WHERE a > 1 ORDER BY at DESC LIMIT 3", false, true},
		{"SELECT a FROM t ORDER BY at, a", true, false},
		{"SELECT a FROM t ORDER BY at DESC, a", true, false},
		{"SELECT a FROM t ORDER BY a", true, false},
		{"SELECT max(a) AS m FROM t GROUP BY at ORDER BY at", true, false},
		{"SELECT DISTINCT at FROM t ORDER BY at DESC", true, false},
	} {
		p := planOf(t, tbl, c.sql, nil)
		s := Scans(p)[0]
		if got := hasSort(p.(*Select).Root); got != c.sort || s.Time.Reverse != c.reverse {
			t.Errorf("%s: sort %v, reverse %v; want %v, %v", c.sql, got, s.Time.Reverse, c.sort, c.reverse)
		}
	}
}

// The terms of the WHERE of a query that reads an Append-Only table alone
// are in its scan, which evaluates them, and no Filter is left. A join keeps
// its terms, and a paginated SELECT keeps its WHERE for its pages, whose
// scan gives the sequence number of each row after its columns.
func TestTheWhereOfAnAppendOnlyTableAloneIsInItsScan(t *testing.T) {
	tbl := facts(t)
	p := planOf(t, tbl, "SELECT a FROM t WHERE a > 1 AND b = 'x'", nil)
	s := Scans(p)[0]
	if len(s.Time.Where) != 2 || s.Time.Seq || s.Width() != len(tbl.Columns) {
		t.Errorf("the scan has %d terms, Seq %v, and the width %d; want 2, false, and %d", len(s.Time.Where), s.Time.Seq, s.Width(), len(tbl.Columns))
	}
	if _, ok := p.(*Select).Root.(*Project).Input.(*Scan); !ok {
		t.Errorf("the input of the items is %T, want the scan", p.(*Select).Root.(*Project).Input)
	}
	joined := planOf(t, tbl, "SELECT t.a, x FROM t, unnest(ARRAY[1, 2]) AS x WHERE t.a > x", nil)
	for _, s := range Scans(joined) {
		if len(s.Time.Where) != 0 {
			t.Errorf("a scan of a join has %d terms, want none", len(s.Time.Where))
		}
	}
	for _, c := range []struct {
		order string
		want  KeyOrder
	}{
		{"at", ForwardKeyOrder},
		{"at DESC", ReverseKeyOrder},
		{"a", NoKeyOrder},
		{"at, a", NoKeyOrder},
	} {
		parsed, perr := syntax.Parse("SELECT a FROM t WHERE a > 1 ORDER BY " + c.order)
		if perr != nil {
			t.Fatal(perr)
		}
		st, err := bind.Bind(parsed, bind.Catalog{Uses: oneTable{t: tbl}, Reads: oneTable{t: tbl}}, bind.Request{Paginated: true})
		if err != nil {
			t.Fatal(err)
		}
		pp := Build(st.Statement).(*Select).Page
		if pp.KeyOrder != c.want || pp.Where == nil || !pp.Scan.Time.Seq || pp.Scan.Width() != len(tbl.Columns)+1 {
			t.Errorf("ORDER BY %s: the page has the key order %v, the WHERE %v, Seq %v, and the width %d; want %v, a WHERE, true, and %d", c.order, pp.KeyOrder, pp.Where != nil, pp.Scan.Time.Seq, pp.Scan.Width(), c.want, len(tbl.Columns)+1)
		}
		last := pp.Order[len(pp.Order)-1]
		if last.Value.Slot != len(tbl.Columns) || last.Value.Type().Kind() != types.Uint64 || last.Desc != pp.Order[len(pp.Order)-2].Desc {
			t.Errorf("ORDER BY %s: the last key reads the slot %d of the type %v, want the sequence number in the slot %d, in the direction of the key before it", c.order, last.Value.Slot, last.Value.Type(), len(tbl.Columns))
		}
	}
}
