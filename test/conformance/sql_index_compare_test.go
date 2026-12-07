package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"github.com/osmiadb/osmia/test/querygen"
)

// The sizes of TestIndexesGiveTheRowsOfTablesWithoutThem: the rounds, and
// in each round, the rows that it inserts into each table, the writes, and
// the queries.
const (
	indexRounds           = 3
	indexInserts          = 4
	indexWrites           = 15
	indexQueries          = 70
	indexPaginatedQueries = 20
)

// indexKeyKinds are the kinds of the keys that the reads of the queries of
// TestIndexesGiveTheRowsOfTablesWithoutThem must choose, by the key_type of
// EXPLAIN: PRIMARY KEY, UNIQUE, scalar INDEX, multi-valued INDEX on an Array
// column, automatic REF index, PRIMARY KEY of a link, multi-index bitmap
// combination (2+ single-column indexes on one table read), and ORDER BY-only
// INDEX (empty range_columns).
var indexKeyKinds = []string{
	"PRIMARY_KEY",
	"UNIQUE",
	"INDEX",
	"multi-valued INDEX",
	"REF",
	"PRIMARY KEY of a link",
	"multi-index bitmap",
	"ORDER BY INDEX",
}

// Single-column bitmap indexes, unique constraints, and the reverse keys of
// links do not change the rows of a read. A generator makes two sets of tables
// with the same columns. The tables of one set have multiple inline single-
// column INDEX (<column>) declarations on scalar and Array columns, unique
// constraints, and links with automatic REF indexes (plus one composite
// primary key beginning with its link). The tables of the other set have only
// their primary keys, and an INT64 column in the place of each link. The same
// rows go into both sets, and the same writes change them: an UPDATE of one
// row that changes its keys and its links, a DELETE of one row, and an UPDATE
// and a DELETE whose conditions choose their rows, which return the same rows
// on both sets. Then generated unpaginated and forward/backward paginated
// queries combining AND, OR, NOT, equality, IN, IN (<query>), range bounds,
// BETWEEN, IS NULL / IS NOT NULL, has, has_any, has_all (including ARRAY[]),
// and ORDER BY (ASC, DESC, NULLS FIRST, NULLS LAST) give the same rows on both
// sets. The test fails when the reads on the set with indexes do not choose
// each kind of key and multi-index combination.
func TestIndexesGiveTheRowsOfTablesWithoutThem(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          batchOnly("it writes its rows in batches, and runs its queries with Query, whose rows do not depend on the send mode"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			g := querygen.NewIndexGen(newGenerator(t).r)
			var create []*osmiav1.SqlStep
			for _, tw := range g.Create() {
				create = append(create, twinSteps(tw)...)
			}
			cl.batch(t, create...)
			keys := map[string]int{}
			for range indexRounds {
				var inserts []*osmiav1.SqlStep
				for _, tw := range g.Insert(indexInserts) {
					inserts = append(inserts, twinSteps(tw)...)
				}
				cl.batch(t, inserts...)
				for range indexWrites {
					tw := g.Write()
					res := cl.batch(t, twinSteps(tw)...)
					what := func() string { return fmt.Sprintf("the write %s and the write %s", tw.Indexed, tw.Plain) }
					if res[0].GetCount() != res[1].GetCount() {
						t.Errorf("%s: the counts %d and %d, want them equal", what(), res[0].GetCount(), res[1].GetCount())
					}
					checkTwinRows(t, what, false, res[0].GetRows().GetRows(), res[1].GetRows().GetRows())
				}
				for range indexQueries {
					tw := g.Query()
					checkTwinQuery(t, cl, tw)
					countKeys(t, cl, tw.Indexed, keys)
				}
				for pIdx := range indexPaginatedQueries {
					tw := g.PaginatedQuery()
					checkTwinPaginatedQuery(t, cl, tw, uint32(1+(pIdx%3)))
					countKeys(t, cl, tw.Indexed, keys)
				}
			}
			t.Logf("the reads of the queries chose the keys %v", keys)
			for _, k := range indexKeyKinds {
				if keys[k] == 0 {
					t.Errorf("no read of a query chose a key of the kind %s", k)
				}
			}
		},
	})
}

// twinSteps returns the steps of the forms of tw: the form for the tables
// without indexes, when it has one, after the form for the tables with
// them.
func twinSteps(tw querygen.Twin) []*osmiav1.SqlStep {
	steps := []*osmiav1.SqlStep{sqlStep(tw.Indexed)}
	if tw.Plain != "" {
		steps = append(steps, sqlStep(tw.Plain))
	}
	return steps
}

// checkTwinQuery runs the two forms of the query tw with Query, and checks
// that they give the same rows.
func checkTwinQuery(t *testing.T, cl *client, tw querygen.Twin) {
	t.Helper()
	what := func() string { return fmt.Sprintf("the query %s and the query %s", tw.Indexed, tw.Plain) }
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: tw.Indexed})
	want, wantRes := cl.query(t, &osmiav1.QueryRequest{Sql: tw.Plain})
	if got.code != 0 || want.code != 0 {
		t.Errorf("%s: %v and %v, want their rows", what(), got, want)
		return
	}
	checkTwinRows(t, what, tw.Ordered, res.GetRows(), wantRes.GetRows())
}

// checkTwinRows checks that the rows got of the form for the tables with
// indexes are the rows want of the other form: in the same order when
// ordered is true, and as multisets otherwise.
func checkTwinRows(t *testing.T, what func() string, ordered bool, got, want []*osmiav1.Row) {
	t.Helper()
	gotKeys, wantKeys := rowKeys(t, got), rowKeys(t, want)
	if !ordered {
		slices.Sort(gotKeys)
		slices.Sort(wantKeys)
	}
	if !slices.Equal(gotKeys, wantKeys) {
		t.Errorf("%s: the tables with indexes give the rows\n%s\nand the tables without them\n%s", what(), strings.Join(gotKeys, "\n"), strings.Join(wantKeys, "\n"))
	}
}

// checkTwinPaginatedQuery checks that forward and backward paginated walks of
// tw.Indexed match its unpaginated reference, and match tw.Plain when both
// share the same completed ORDER BY.
func checkTwinPaginatedQuery(t *testing.T, cl *client, tw querygen.PaginatedTwin, pageSize uint32) {
	t.Helper()
	gotRef, refRes := cl.query(t, &osmiav1.QueryRequest{Sql: tw.RefIndexed})
	if gotRef.code != 0 {
		t.Errorf("unpaginated reference %s = %v, want its rows", tw.RefIndexed, gotRef)
		return
	}
	wantRows := refRes.GetRows()
	if tw.SameOrder {
		gotPlain, plainRes := cl.query(t, &osmiav1.QueryRequest{Sql: tw.RefPlain})
		if gotPlain.code != 0 {
			t.Errorf("unpaginated plain reference %s = %v, want its rows", tw.RefPlain, gotPlain)
			return
		}
		checkTwinRows(t, func() string { return fmt.Sprintf("paginated ref %s vs %s", tw.RefIndexed, tw.RefPlain) }, true, wantRows, plainRes.GetRows())
	}

	var fwd []*osmiav1.Row
	var tok, lastPrev string
	var lastPage []*osmiav1.Row
	for pages := 0; ; pages++ {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: tw.Indexed, PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Errorf("forward page %d of %s = %v, want rows", pages, tw.Indexed, out)
			return
		}
		fwd = append(fwd, res.GetRows()...)
		lastPrev = res.GetPrevPageToken()
		lastPage = res.GetRows()
		if res.GetNextPageToken() == "" {
			break
		}
		tok = res.GetNextPageToken()
		if pages > len(wantRows)+5 {
			t.Errorf("forward pagination loop exceeded bound on %s", tw.Indexed)
			return
		}
	}
	checkTwinRows(t, func() string { return fmt.Sprintf("forward pagination of %s (page_size=%d)", tw.Indexed, pageSize) }, true, fwd, wantRows)

	if lastPrev == "" {
		return
	}
	revPages := [][]*osmiav1.Row{lastPage}
	for bPages, tok := 0, lastPrev; tok != ""; bPages++ {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: tw.Indexed, PageSize: pageSize, PageToken: tok})
		if out.code != 0 {
			t.Errorf("backward page %d of %s = %v, want rows", bPages, tw.Indexed, out)
			return
		}
		revPages = append(revPages, res.GetRows())
		tok = res.GetPrevPageToken()
		if bPages > len(wantRows)+5 {
			t.Errorf("backward pagination loop exceeded bound on %s", tw.Indexed)
			return
		}
	}
	var bwd []*osmiav1.Row
	for i := len(revPages) - 1; i >= 0; i-- {
		bwd = append(bwd, revPages[i]...)
	}
	checkTwinRows(t, func() string { return fmt.Sprintf("backward pagination of %s (page_size=%d)", tw.Indexed, pageSize) }, true, bwd, wantRows)
}

// countKeys adds to keys the kind of the key of each read of the query sql
// that EXPLAIN shows, including ORDER BY-only INDEX reads and multi-index
// bitmap combinations on one table read.
func countKeys(t *testing.T, cl *client, sql string, keys map[string]int) {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "EXPLAIN " + sql})
	if got.code != 0 {
		t.Errorf("EXPLAIN %s = %v, want its rows", sql, got)
		return
	}
	byPath := map[string]int{}
	for _, row := range res.GetRows() {
		vs := row.GetValues()
		kind := vs[3].GetStringValue()
		cols := vs[5].GetArrayValue().GetValues()
		path := vs[7].GetStringValue()
		if kind == "INDEX" || kind == "REF" {
			byPath[path]++
		}
		switch {
		case len(cols) == 0 && kind == "INDEX":
			keys["ORDER BY INDEX"]++
			continue
		case len(cols) == 0:
			continue
		case kind == "INDEX" && slices.Contains([]string{"tags", "names"}, cols[0].GetStringValue()):
			kind = "multi-valued INDEX"
		case kind == "PRIMARY_KEY" && cols[0].GetStringValue() == querygen.KeyLink:
			kind = "PRIMARY KEY of a link"
		}
		keys[kind]++
	}
	for _, n := range byPath {
		if n >= 2 {
			keys["multi-index bitmap"]++
		}
	}
}
