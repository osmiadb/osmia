package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// pageIDs returns the ids of the rows of sql with the parameters params, a
// page of size at a time, forward from the first page, and then back from
// the last page that gave rows, with the ids of the rows before that page.
func pageIDs(t *testing.T, cl *client, sql string, params map[string]*osmiav1.Value, size uint32) (forward, back, before []int64) {
	t.Helper()
	var prev string
	var start int
	tok := ""
	for range 1000 {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, Params: params, PageSize: size, PageToken: tok})
		if out.code != 0 {
			t.Fatalf("page of %s after %q = %+v", sql, tok, out)
		}
		rows := rowInt64s(res.GetRows(), 0)
		if len(rows) > 0 {
			prev, start = res.GetPrevPageToken(), len(forward)
		}
		forward = append(forward, rows...)
		if tok = res.GetNextPageToken(); tok == "" {
			break
		}
	}
	before = forward[:start]
	for tok := prev; tok != ""; {
		out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: sql, Params: params, PageSize: size, PageToken: tok})
		if out.code != 0 {
			t.Fatalf("page of %s before %q = %+v", sql, tok, out)
		}
		back = append(rowInt64s(res.GetRows(), 0), back...)
		tok = res.GetPrevPageToken()
	}
	return forward, back, before
}

// An ORDER BY of several columns with an index each, each item with its own
// direction and place of NULL, reads in the order of the indexes: EXPLAIN
// gives key_ordered TRUE for the read of the first, and each branch of ORDER
// BY SWITCH gives the read of each of its indexes with its label, in the
// order of its items, and the read of WHERE once more without a label when
// WHERE narrows one of them. Pages forward and back give the rows of the
// order completed by the primary key, across ties and NULL values, with a
// WHERE that keeps few rows and with one that keeps most.
func TestAnOrderOfSeveralIndexedColumnsReadsInTheOrderOfTheIndexes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it writes the rows in a batch, and reads pages and EXPLAIN by Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE work (id INT64, status STRING, due Nullable(INT64), priority Nullable(INT64), created INT64, "+
				"PRIMARY KEY (id), INDEX (status), INDEX (due), INDEX (priority), INDEX (created))"))
			var rows []string
			for id := 1; id <= 60; id++ {
				status := []string{"open", "open", "open", "blocked", "done"}[id%5]
				due, priority := "NULL", "NULL"
				if id%4 != 0 {
					due = fmt.Sprint(id % 6)
				}
				if id%7 != 0 {
					priority = fmt.Sprint(id % 3)
				}
				rows = append(rows, fmt.Sprintf("(%d, '%s', %s, %s, %d)", id, status, due, priority, 1000-id))
			}
			cl.batch(t, sqlStep("INSERT INTO work (id, status, due, priority, created) VALUES "+strings.Join(rows, ", ")))

			const multi = "SELECT id FROM work ORDER BY due ASC NULLS LAST, priority DESC"
			explain := func(sql string, params map[string]*osmiav1.Value, want ...*osmiav1.Row) {
				t.Helper()
				out, res := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "EXPLAIN " + sql, Params: params, PageSize: 1})
				if out.code != 0 {
					t.Fatalf("EXPLAIN %s with page_size = 1 = %+v", sql, out)
				}
				checkRowSet(t, "EXPLAIN "+sql+" with page_size = 1", res.GetColumns(), res.GetRows(), explainColumns, want, true)
			}
			explain(multi, nil, paged(keyRead("work", "INDEX", "due"), true), withScope(keyRead("work", "INDEX", "priority"), "CANDIDATES"))
			const sw = "SELECT id FROM work WHERE status = $s AND priority >= 0 ORDER BY SWITCH $o DEFAULT 'newest' " +
				"WHEN 'due_soon' THEN due ASC NULLS LAST, priority DESC WHEN 'newest' THEN created DESC END"
			explain(sw, map[string]*osmiav1.Value{"s": stringValue("open"), "o": stringValue("due_soon")},
				keyRead("work", "INDEX", "priority", "priority"),
				keyRead("work", "INDEX", "status", "status"),
				paged(branch(withScope(keyRead("work", "INDEX", "due"), "ADAPTIVE"), "due_soon"), true),
				paged(branch(keyRead("work", "INDEX", "priority", "priority"), "due_soon"), true),
				paged(branch(withScope(keyRead("work", "INDEX", "created"), "ADAPTIVE"), "newest"), true),
			)

			for _, tc := range []struct {
				sql    string
				params map[string]*osmiav1.Value
				// order is the statement of the order that a page reads, the
				// primary key in the direction of the last item.
				order string
			}{
				{multi, nil, multi + ", id DESC"},
				{"SELECT id FROM work WHERE status = 'blocked' ORDER BY priority ASC NULLS FIRST, due DESC", nil,
					"SELECT id FROM work WHERE status = 'blocked' ORDER BY priority ASC NULLS FIRST, due DESC, id DESC"},
				{"SELECT id FROM work WHERE status <> 'done' ORDER BY priority DESC NULLS LAST, due ASC NULLS FIRST", nil,
					"SELECT id FROM work WHERE status <> 'done' ORDER BY priority DESC NULLS LAST, due ASC NULLS FIRST, id ASC"},
				{sw, map[string]*osmiav1.Value{"s": stringValue("open"), "o": stringValue("due_soon")},
					"SELECT id FROM work WHERE status = 'open' AND priority >= 0 ORDER BY due ASC NULLS LAST, priority DESC, id DESC"},
			} {
				want := cl.queryIDs(t, tc.order, nil)
				if len(want) < 5 {
					t.Fatalf("%s has %d rows, want more", tc.order, len(want))
				}
				for _, size := range []uint32{1, 3, 7} {
					forward, back, before := pageIDs(t, cl, tc.sql, tc.params, size)
					if !slices.Equal(forward, want) {
						t.Errorf("%s in pages of %d = %v, want %v", tc.sql, size, forward, want)
					}
					if !slices.Equal(back, before) {
						t.Errorf("%s back in pages of %d = %v, want %v", tc.sql, size, back, before)
					}
				}
			}
		},
	})
}

// A page of a WHERE that keeps a few old rows, in the order of an index of
// a column on which thousands of newer rows of other projects come first,
// gives those rows in one page, and a concurrent insert of a row of another
// project and status commits with the transaction of the page: the page reads the
// values of the index for the rows of WHERE, and no range of the index.
func TestAPageOfFewRowsOfWhereGivesThemAndLeavesOtherRowsFree(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE tasks (id INT64, project INT64, status STRING, created INT64, PRIMARY KEY (id), INDEX (project), INDEX (status), INDEX (created))"),
			sqlStep("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
		)
		cl.batch(t, sqlStep("INSERT INTO tasks (id, project, status, created) VALUES (1, 1, 'BLOCKED', 1), (2, 1, 'BLOCKED', 2), (3, 1, 'BLOCKED', 3), (4, 1, 'OPEN', 4)"))
		for batch := range 10 {
			var rows []string
			for i := range 1000 {
				id := 100 + batch*1000 + i
				rows = append(rows, fmt.Sprintf("(%d, %d, 'BLOCKED', %d)", id, 2+id%5, 1000+id))
			}
			cl.batch(t, sqlStep("INSERT INTO tasks (id, project, status, created) VALUES "+strings.Join(rows, ", ")))
		}
		const sql = "SELECT id FROM tasks WHERE project = 1 AND status = 'BLOCKED' ORDER BY created DESC"
		tx := cl.begin(t, &osmiav1.BeginTx{})
		r := tx.run(t, pageStep(sql, 20, ""))
		if got := rowInt64s(r.GetRows().GetRows(), 0); !slices.Equal(got, []int64{3, 2, 1}) || r.GetNextPageToken() != "" {
			t.Fatalf("%s with page_size = 20 = %v next %q, want [3 2 1] and no next page", sql, got, r.GetNextPageToken())
		}
		tx.run(t, sqlStep("INSERT INTO log (id) VALUES (1)"))
		cl.batch(t, sqlStep("INSERT INTO tasks (id, project, status, created) VALUES (99999, 2, 'OPEN', 99999)"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("commit after an insert into another project = %v, want committed", got)
		}
	}))
}
