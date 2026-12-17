package queryprocessor

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
)

// semiTables creates the tables of the tests of the semi-joins, with their
// rows: o, the outer rows, of 2,000 rows with x = id % 1,500 and flag = id %
// 500; i, the inner rows, of 1,500 rows with y = id and tag = id % 300;
// marks, which a transaction writes to; po and few, outer rows without
// indexes, of the ids 0 to 1,999 and 1 to 3; and fewx, of the ids 1 to 3
// with x = id and an index of x.
func semiTables(t *testing.T, l *Processor) {
	t.Helper()
	batch(t, l,
		step("CREATE TABLE o (id INT64, x INT64, flag INT64, PRIMARY KEY (id), INDEX (x), INDEX (flag))"),
		step("CREATE TABLE i (id INT64, y INT64, tag INT64, PRIMARY KEY (id), INDEX (y), INDEX (tag))"),
		step("CREATE TABLE marks (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE po (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE few (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE fewx (id INT64, x INT64, PRIMARY KEY (id), INDEX (x))"),
	)
	var os, is []string
	for id := range 2000 {
		os = append(os, fmt.Sprintf("(%d, %d, %d)", id, id%1500, id%500))
	}
	for id := range 1500 {
		is = append(is, fmt.Sprintf("(%d, %d, %d)", id, id, id%300))
	}
	var ps []string
	for id := range 2000 {
		ps = append(ps, fmt.Sprintf("(%d)", id))
	}
	batch(t, l,
		step("INSERT INTO o (id, x, flag) VALUES "+strings.Join(os, ", ")),
		step("INSERT INTO i (id, y, tag) VALUES "+strings.Join(is, ", ")),
		step("INSERT INTO po (id) VALUES "+strings.Join(ps, ", ")),
		step("INSERT INTO few (id) VALUES (1), (2), (3)"),
		step("INSERT INTO fewx (id, x) VALUES (1, 1), (2, 2), (3, 3)"),
	)
}

// outerIDs returns the ids of the rows of o for which keep holds, in order.
func outerIDs(keep func(id, x, flag int) bool) []int64 {
	var out []int64
	for id := range 2000 {
		if keep(id, id%1500, id%500) {
			out = append(out, int64(id))
		}
	}
	return out
}

// idsOf returns the first column of the rows of res as INT64 values.
func idsOf(res exec.Result) []int64 {
	out := make([]int64, len(res.Rows))
	for i, r := range res.Rows {
		out[i] = r[0].AsInt64()
	}
	return out
}

// A semi-join of a scan pulls back the inner keys when they are few: the
// transaction reads the inner rows of its other condition, and conflicts
// with a write of an inner row that the condition holds for, whatever its
// key. It probes lazily when the scan has few candidates of its other
// conditions, or when the inner keys are many: it reads the inner rows of
// the keys of the outer rows that it evaluates alone, so a write of an
// inner row of another key does not conflict, and a write of a probed key
// does. LIMIT stops the probes with the scan. IN and a correlated EXISTS
// choose alike, and both give the rows of the condition.
func TestASemiJoinPullsBackFewInnerKeysAndProbesLazilyOtherwise(t *testing.T) {
	inTag1 := func(x int) bool { return x < 1500 && x%300 == 1 }
	unprobed := "INSERT INTO i (id, y, tag) VALUES (100000, 100000, 1)"
	for _, c := range []struct {
		name, sql string
		want      []int64
		// probed is a write of an inner row of a key that the probes read,
		// or "" for a Pullback, which conflicts with unprobed.
		probed string
	}{
		{
			name: "IN pulls back the few inner keys of its condition",
			sql:  "SELECT o.id FROM o WHERE o.x IN (SELECT i.y FROM i WHERE i.tag = 1) ORDER BY o.id",
			want: outerIDs(func(_, x, _ int) bool { return inTag1(x) }),
		},
		{
			name: "EXISTS pulls back the few inner keys of its condition",
			sql:  "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.y = o.x AND i.tag = 1) ORDER BY o.id",
			want: outerIDs(func(_, x, _ int) bool { return inTag1(x) }),
		},
		{
			name:   "IN probes the keys of few candidates",
			sql:    "SELECT o.id FROM o WHERE o.flag = 1 AND o.x IN (SELECT i.y FROM i WHERE i.tag = 1) ORDER BY o.id",
			want:   outerIDs(func(_, x, flag int) bool { return flag == 1 && inTag1(x) }),
			probed: "INSERT INTO i (id, y, tag) VALUES (100001, 501, 7)",
		},
		{
			name:   "EXISTS probes the keys of few candidates",
			sql:    "SELECT o.id FROM o WHERE o.flag = 1 AND EXISTS (SELECT 1 FROM i WHERE i.y = o.x AND i.tag = 1) ORDER BY o.id",
			want:   outerIDs(func(_, x, flag int) bool { return flag == 1 && inTag1(x) }),
			probed: "INSERT INTO i (id, y, tag) VALUES (100001, 501, 7)",
		},
		{
			name: "IN pulls back for a scan by a key of many rows",
			sql:  "SELECT po.id FROM po WHERE po.id IN (SELECT i.y FROM i WHERE i.tag = 1) ORDER BY po.id",
			want: []int64{1, 301, 601, 901, 1201},
		},
		{
			name:   "EXISTS probes the rows of a scan by a key of few rows",
			sql:    "SELECT few.id FROM few WHERE EXISTS (SELECT 1 FROM i WHERE i.y = few.id AND i.tag = 1) ORDER BY few.id",
			want:   []int64{1},
			probed: "INSERT INTO i (id, y, tag) VALUES (100001, 2, 7)",
		},
		{
			name:   "IN alone probes the keys of fewer rows than its inner keys",
			sql:    "SELECT fewx.id FROM fewx WHERE fewx.x IN (SELECT i.y FROM i WHERE i.tag = 1) ORDER BY fewx.id",
			want:   []int64{1},
			probed: "INSERT INTO i (id, y, tag) VALUES (100001, 2, 7)",
		},
		{
			name:   "IN probes the keys of the rows up to LIMIT when the inner keys are many",
			sql:    "SELECT o.id FROM o WHERE o.x IN (SELECT i.y FROM i WHERE i.tag >= 0) LIMIT 5",
			want:   []int64{0, 1, 2, 3, 4},
			probed: "INSERT INTO i (id, y, tag) VALUES (100001, 2, 7)",
		},
		{
			name:   "EXISTS probes the keys of the rows up to LIMIT when the inner keys are many",
			sql:    "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.y = o.x) LIMIT 5",
			want:   []int64{0, 1, 2, 3, 4},
			probed: "INSERT INTO i (id, y, tag) VALUES (100001, 2, 7)",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			semiTables(t, l)
			if got := idsOf(query(t, l, c.sql)); !slices.Equal(got, c.want) {
				t.Fatalf("%s = %v, want %v", c.sql, got, c.want)
			}
			conflicts := func(write string) bool {
				t.Helper()
				a := begin(t, l)
				res := runIn(t, a, step(c.sql), step("INSERT INTO marks (id) VALUES (1)"))
				if got := idsOf(res[0]); !slices.Equal(got, c.want) {
					t.Errorf("%s in a transaction = %v, want %v", c.sql, got, c.want)
				}
				batch(t, l, step(write))
				err := l.commit(t.Context(), a, l.adj.Commit)
				if err != nil && !errors.Is(err, errConflict) {
					t.Fatalf("the commit of the transaction after %s = %v", write, err)
				}
				batch(t, l, step("DELETE FROM marks"), step("DELETE FROM i WHERE id >= 100000"))
				return err != nil
			}
			if c.probed == "" {
				if !conflicts(unprobed) {
					t.Errorf("a Pullback of %s does not conflict with %s, a write of an inner row of its condition", c.sql, unprobed)
				}
				return
			}
			if conflicts(unprobed) {
				t.Errorf("a Lazy-probe of %s conflicts with %s, a write of an inner key that it did not probe", c.sql, unprobed)
			}
			if !conflicts(c.probed) {
				t.Errorf("a Lazy-probe of %s does not conflict with %s, a write of an inner key that it probed", c.sql, c.probed)
			}
		})
	}
}

// The plan of a semi-join holds the reads of both ways, as EXPLAIN shows:
// the outer rows by the index of the key, which a Lazy-probe reads without
// the narrowing, the inner rows of the condition for Pullback, and the
// inner rows of a key for Lazy-probe, in the order of the text.
func TestExplainOfASemiJoinListsTheReadsOfBothWays(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	semiTables(t, l)
	for _, c := range []struct {
		sql  string
		want []string
	}{
		{
			sql:  "EXPLAIN SELECT o.id FROM o WHERE o.x IN (SELECT i.y FROM i WHERE i.tag = 1)",
			want: []string{"o x [x]", "i tag [tag]", "i y [y]"},
		},
		{
			sql:  "EXPLAIN SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.y = o.x AND i.tag = 1)",
			want: []string{"o x [x]", "i y [y]", "i tag [tag]"},
		},
		{
			sql:  "EXPLAIN SELECT o.id FROM o WHERE o.flag = 1 AND (o.id, o.x) IN (SELECT i.id, i.y FROM i WHERE i.tag = 1)",
			want: []string{"o flag [flag]", "o x [x]", "i tag [tag]", "i PRIMARY_KEY [id]"},
		},
	} {
		res := query(t, l, c.sql)
		var got []string
		for _, r := range res.Rows {
			name := r[3].AsString()
			if !r[4].IsNull() {
				name = r[4].AsString()
			}
			var cols []string
			for _, v := range r[5].Elems() {
				cols = append(cols, v.AsString())
			}
			got = append(got, fmt.Sprintf("%s %s [%s]", r[2].AsString(), name, strings.Join(cols, " ")))
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s = %v, want %v", c.sql, got, c.want)
		}
	}
}
