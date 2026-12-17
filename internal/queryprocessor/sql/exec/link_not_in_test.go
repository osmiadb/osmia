package exec

import (
	"fmt"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// x IN (<query>) is FALSE when the query gives no row, also when x is NULL:
// the column of the target of an unset LINK, and a NULL column of the
// target. So NOT (s.t.u IN (<query>)) keeps every row of the source when
// the query gives no row, alone, in an AND, and inside NOT with another
// condition, through the bitmap indexes of the source or without them, and
// through the UNIQUE constraint of the target or through its bitmap index.
func TestNotInAnEmptyQueryKeepsTheRowsOfANullLinkColumn(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name                     string
		sourceIndex, targetIndex bool
	}{
		{name: "an indexed source and a target with a UNIQUE constraint", sourceIndex: true},
		{name: "an indexed source and an indexed target", sourceIndex: true, targetIndex: true},
		{name: "a source without indexes and a target with a UNIQUE constraint"},
		{name: "a source without indexes and an indexed target", targetIndex: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			// targets (id INT64, u Nullable(INT64), PRIMARY KEY (id), UNIQUE (u))
			targets := catalog.NewTable(201)
			for _, col := range []catalog.Column{{Name: "id", Type: i64}, {Name: "u", Type: ni64}} {
				if _, err := targets.AddColumn(col.Name, col.Type); err != nil {
					t.Fatal(err)
				}
			}
			if err := targets.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
				t.Fatal(err)
			}
			if _, err := targets.AddUnique("targets_u_key", []catalog.ColumnID{2}); err != nil {
				t.Fatal(err)
			}
			if c.targetIndex {
				if _, err := targets.AddIndex(2); err != nil {
					t.Fatal(err)
				}
			}
			// sources (id INT64, tid Nullable(INT64), PRIMARY KEY (id),
			//          LINK t(tid) TO targets ENFORCED)
			sources := catalog.NewTable(202)
			for _, col := range []catalog.Column{{Name: "id", Type: i64}, {Name: "tid", Type: ni64}} {
				if _, err := sources.AddColumn(col.Name, col.Type); err != nil {
					t.Fatal(err)
				}
			}
			if err := sources.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
				t.Fatal(err)
			}
			if c.sourceIndex {
				if _, err := sources.AddIndex(2); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := sources.AddLink(catalog.Link{Name: "t", Columns: []catalog.ColumnID{2}, TargetTable: targets.ID, TargetSchema: "public", TargetName: "targets", Enforced: true}); err != nil {
				t.Fatal(err)
			}
			// empties (id INT64, u Nullable(INT64), PRIMARY KEY (id))
			empties := catalog.NewTable(203)
			for _, col := range []catalog.Column{{Name: "id", Type: i64}, {Name: "u", Type: ni64}} {
				if _, err := empties.AddColumn(col.Name, col.Type); err != nil {
					t.Fatal(err)
				}
			}
			if err := empties.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
				t.Fatal(err)
			}
			cat := newMultiCatalog(namedTable{"targets", targets}, namedTable{"sources", sources}, namedTable{"empties", empties})
			tx := newPageTestTxn(cat)
			execSQL(t, tx, cat, "INSERT INTO targets (id, u) VALUES (1, 10), (2, NULL), (3, 30)")
			// The source 1 names a target with u, 2 a target whose u is
			// NULL, and 3 no target.
			execSQL(t, tx, cat, "INSERT INTO sources (id, tid) VALUES (1, 1), (2, 2), (3, NULL)")
			ids := func(sql string) []string {
				t.Helper()
				var out []string
				for _, row := range execSQL(t, tx, cat, sql).Rows {
					out = append(out, fmt.Sprint(row[0]))
				}
				slices.Sort(out)
				return out
			}
			all := ids("SELECT id FROM sources")
			for _, where := range []string{
				"NOT (s.t.u IN (SELECT e.u FROM empties AS e))",
				"NOT (s.t.u IN (SELECT e.u FROM empties AS e)) AND s.id > 0",
				"NOT (s.t.u IN (SELECT e.u FROM empties AS e) AND s.id > 0)",
				"NOT (s.t.u IN (SELECT e.u FROM empties AS e) OR s.id < 0)",
			} {
				if got := ids("SELECT id FROM sources AS s WHERE " + where); !slices.Equal(got, all) {
					t.Errorf("%s gives %v, want %v", where, got, all)
				}
			}
			if got := ids("SELECT id FROM sources AS s WHERE s.t.u IN (SELECT e.u FROM empties AS e)"); len(got) != 0 {
				t.Errorf("s.t.u IN (<empty query>) gives %v, want no row", got)
			}
		})
	}
}

// a.b.c.id, the primary key of the target of two ENFORCED links whose keys
// are the primary keys of their targets, is the key a.bid. NOT (a.b.c.id IN
// (<query>)) keeps the row whose link is unset when the query gives no row,
// and NOT has(ARRAY[], a.b.c.id), which is UNKNOWN on it, drops it.
func TestNotInAnEmptyQueryKeepsTheRowsOfANullLinkToAPrimaryKey(t *testing.T) {
	i64 := types.Of(types.Int64)
	ni64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	table := func(id catalog.ObjectID, cols ...catalog.Column) *catalog.Table {
		t.Helper()
		tab := catalog.NewTable(id)
		for _, col := range cols {
			if _, err := tab.AddColumn(col.Name, col.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := tab.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		return tab
	}
	// c (id INT64, PRIMARY KEY (id))
	c := table(211, catalog.Column{Name: "id", Type: i64})
	// b (cid INT64, other INT64, PRIMARY KEY (cid), INDEX (other),
	//    LINK c(cid) TO c ENFORCED)
	b := table(212, catalog.Column{Name: "cid", Type: i64}, catalog.Column{Name: "other", Type: i64})
	if _, err := b.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := b.AddLink(catalog.Link{Name: "c", Columns: []catalog.ColumnID{1}, TargetTable: c.ID, TargetSchema: "public", TargetName: "c", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	// a (id INT64, bid Nullable(INT64), PRIMARY KEY (id), INDEX (bid),
	//    LINK b(bid) TO b ENFORCED)
	a := table(213, catalog.Column{Name: "id", Type: i64}, catalog.Column{Name: "bid", Type: ni64})
	if _, err := a.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := a.AddLink(catalog.Link{Name: "b", Columns: []catalog.ColumnID{2}, TargetTable: b.ID, TargetSchema: "public", TargetName: "b", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	// empties (id INT64, PRIMARY KEY (id))
	empties := table(214, catalog.Column{Name: "id", Type: i64})
	cat := newMultiCatalog(namedTable{"c", c}, namedTable{"b", b}, namedTable{"a", a}, namedTable{"empties", empties})
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO c (id) VALUES (1)")
	execSQL(t, tx, cat, "INSERT INTO b (cid, other) VALUES (1, 10)")
	execSQL(t, tx, cat, "INSERT INTO a (id, bid) VALUES (1, 1), (2, NULL)")
	ids := func(sql string) []string {
		t.Helper()
		var out []string
		for _, row := range execSQL(t, tx, cat, sql).Rows {
			out = append(out, fmt.Sprint(row[0].AsInt64()))
		}
		slices.Sort(out)
		return out
	}
	for _, q := range []struct {
		where string
		want  []string
	}{
		{"NOT (a.b.c.id IN (SELECT id FROM empties))", []string{"1", "2"}},
		{"NOT (a.b.c.id IN (SELECT id FROM empties)) AND a.id > 0", []string{"1", "2"}},
		{"NOT has(ARRAY[], a.b.c.id)", []string{"1"}},
		{"a.b.c.id IN (SELECT id FROM empties)", nil},
	} {
		if got := ids("SELECT id FROM a WHERE " + q.where); !slices.Equal(got, q.want) {
			t.Errorf("%s gives %v, want %v", q.where, got, q.want)
		}
	}
}
