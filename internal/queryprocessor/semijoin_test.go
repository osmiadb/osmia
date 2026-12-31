package queryprocessor

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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
			name: "IN pulls back more inner keys than a count reads when the bitmap of the other conditions holds more candidates",
			sql:  "SELECT o.id FROM o WHERE o.flag >= 0 AND o.x IN (SELECT i.y FROM i WHERE i.tag >= 0)",
			want: outerIDs(func(int, int, int) bool { return true }),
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
				err := commitTx(t.Context(), l, a, l.adj.Commit)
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
			want: []string{"o PRIMARY_KEY []", "o x [x]", "i tag [tag]", "i y [y]"},
		},
		{
			sql:  "EXPLAIN SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.y = o.x AND i.tag = 1)",
			want: []string{"o PRIMARY_KEY []", "o x [x]", "i y [y]", "i tag [tag]"},
		},
		{
			sql:  "EXPLAIN SELECT o.id FROM o WHERE o.flag = 1 AND (o.id, o.x) IN (SELECT i.id, i.y FROM i WHERE i.tag = 1)",
			want: []string{"o flag [flag]", "o x [x]", "i tag [tag]", "i PRIMARY_KEY [id]"},
		},
	} {
		if got := explainReads(t, l, c.sql); !slices.Equal(got, c.want) {
			t.Errorf("%s = %v, want %v", c.sql, got, c.want)
		}
	}
}

// explainReads returns the reads that the EXPLAIN sql lists, each as the
// table, the key or the index, and its columns.
func explainReads(t *testing.T, l *Processor, sql string) []string {
	t.Helper()
	var got []string
	for _, r := range query(t, l, sql).Rows {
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
	return got
}

// semiItemTables creates the tables of the tests of the items and of ORDER
// BY of the query of a semi-join, with the tables of semiTables: iv, of
// the keys y of 1 to 10, with v = 0 for the key 1, v = 2 for the key 10,
// and v = 1 for the others, and a link t to ivt.
func semiItemTables(t *testing.T, l *Processor) {
	t.Helper()
	semiTables(t, l)
	batch(t, l,
		step("CREATE TABLE ivt (id INT64, w INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE iv (id INT64, y INT64, v INT64, t_id INT64, PRIMARY KEY (id), INDEX (y), LINK t (t_id) TO ivt)"),
	)
	var rows []string
	for y := 1; y <= 10; y++ {
		v := 1
		switch y {
		case 1:
			v = 0
		case 10:
			v = 2
		}
		rows = append(rows, fmt.Sprintf("(%d, %d, %d, 1)", y, y, v))
	}
	batch(t, l,
		step("INSERT INTO ivt (id, w) VALUES (1, 1)"),
		step("INSERT INTO iv (id, y, v, t_id) VALUES "+strings.Join(rows, ", ")),
	)
}

// The query of a semi-join reads the row of the query around it only in
// the conditions of its key, and has no subquery, no path, and no item of
// ORDER BY, nor an item of EXISTS, whose evaluation can fail: Pull and
// Probe evaluate them on different rows, or not at all. A query that has
// one is no semi-join, and reads as any other IN and EXISTS do, whatever
// the number of the candidates of the scan: the scan of o reads o without
// the narrowing of a semi-join, and EXPLAIN lists no Probe of IN. An
// expression that fails on an inner row, of a probed key or of another,
// fails the statement for a scan of many candidates, which would pull
// back, as for a scan of few, which would probe lazily. Neither is a
// condition of IN other than a comparison of columns with constants and
// parameters, nor an item of EXISTS that reads no operand and can fail.
func TestAQueryThatCanDifferInTheTwoWaysIsNoSemiJoin(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	semiItemTables(t, l)
	for _, sql := range []string{
		"SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM iv WHERE iv.y = o.x ORDER BY o.flag)",
		"SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM iv WHERE iv.y = o.x ORDER BY (SELECT ivt.w FROM ivt WHERE ivt.id = 1))",
		"SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM iv WHERE iv.y = o.x ORDER BY iv.t.w)",
		"SELECT o.id FROM o WHERE EXISTS (SELECT o.flag FROM iv WHERE iv.y = o.x)",
	} {
		if got := explainReads(t, l, "EXPLAIN "+sql); len(got) == 0 || got[0] != "o PRIMARY_KEY []" {
			t.Errorf("EXPLAIN %s = %v, want a read of o by its primary key first, as no semi-join narrows it", sql, got)
		}
	}
	for _, sql := range []string{
		"SELECT o.id FROM o WHERE o.x IN (SELECT iv.y FROM iv ORDER BY (SELECT ivt.w FROM ivt WHERE ivt.id = 1))",
		"SELECT o.id FROM o WHERE o.x IN (SELECT iv.y FROM iv ORDER BY iv.t.w)",
	} {
		if got := explainReads(t, l, "EXPLAIN "+sql); slices.Contains(got, "iv y [y]") {
			t.Errorf("EXPLAIN %s = %v, want no Probe, a read of iv by its index y", sql, got)
		}
	}
	for _, sql := range []string{
		"SELECT o.id FROM o WHERE %sEXISTS (SELECT 1 / iv.v FROM iv WHERE iv.y = o.x) ORDER BY o.id",
		"SELECT o.id FROM o WHERE %sEXISTS (SELECT 1 FROM iv WHERE iv.y = o.x ORDER BY 1 / iv.v) ORDER BY o.id",
		"SELECT o.id FROM o WHERE %so.x IN (SELECT iv.y FROM iv ORDER BY 1 / (iv.v - 2)) ORDER BY o.id",
		"SELECT o.id FROM o WHERE %so.x IN (SELECT iv.y FROM iv WHERE 1 / (iv.v - 2) < 0) ORDER BY o.id",
	} {
		for _, few := range []string{"", "o.flag = 1 AND "} {
			q := fmt.Sprintf(sql, few)
			err := l.Query(t.Context(), tenant.Key{}, q, nil, &queryRows{})
			wantReason(t, q, err, reasons.DivisionByZero)
		}
	}
	// Division by zero fails on each row that the statement evaluates it on.
	for _, few := range []string{"", "o.flag = 1 AND "} {
		q := fmt.Sprintf("SELECT o.id FROM o WHERE %sEXISTS (SELECT 1 / 0 FROM iv WHERE iv.y = o.x) ORDER BY o.id", few)
		err := l.Query(t.Context(), tenant.Key{}, q, nil, &queryRows{})
		wantReason(t, q, err, reasons.DivisionByZero)
	}
}

// pab is a table without indexes of the keys (a, a) for a of 0 to 1,999.
func pabTable(t *testing.T, l *Processor) {
	t.Helper()
	batch(t, l, step("CREATE TABLE pab (a INT64, b INT64, PRIMARY KEY (a, b))"))
	var rows []string
	for a := range 2000 {
		rows = append(rows, fmt.Sprintf("(%d, %d)", a, a))
	}
	batch(t, l, step("INSERT INTO pab (a, b) VALUES "+strings.Join(rows, ", ")))
}

// A scan chooses for its semi-joins by its own candidates: the rows of its
// range of a key, of the bounds of its order, and of its page, with the
// other conditions, whether the semi-join narrows the scan or not. So a
// scan of fewer candidates than inner keys probes lazily: a write of an
// inner row of a key that it did not probe does not conflict, and a write
// of a probed key does. A Lazy-probe of a scan that reads no other
// condition reads the outer rows that it takes alone, up to LIMIT and the
// end of a page: a write of another outer row does not conflict.
func TestAScanChoosesForItsSemiJoinsByItsOwnCandidates(t *testing.T) {
	unprobed := "INSERT INTO i (id, y, tag) VALUES (100000, 100000, 1)"
	outer := "INSERT INTO o (id, x, flag) VALUES (999999, 999999, 999999)"
	for _, c := range []struct {
		name, sql string
		page      uint32
		want      []int64
		// quiet holds writes that do not conflict, and loud writes that do.
		quiet, loud []string
	}{
		{
			name:  "in the order of the primary key up to LIMIT",
			sql:   "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.y = o.x) ORDER BY o.id LIMIT 5",
			want:  []int64{0, 1, 2, 3, 4},
			quiet: []string{unprobed, outer},
			loud:  []string{"INSERT INTO i (id, y, tag) VALUES (100001, 2, 7)"},
		},
		{
			name:  "in the order of an index up to LIMIT",
			sql:   "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.y = o.x) ORDER BY o.x LIMIT 5",
			want:  []int64{0, 1500, 1, 1501, 2},
			quiet: []string{unprobed, outer},
			loud:  []string{"INSERT INTO i (id, y, tag) VALUES (100001, 2, 7)"},
		},
		{
			name:  "in a page in the order of the primary key",
			sql:   "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.y = o.x) ORDER BY o.id",
			page:  5,
			want:  []int64{0, 1, 2, 3, 4},
			quiet: []string{unprobed, outer},
			loud:  []string{"INSERT INTO i (id, y, tag) VALUES (100001, 2, 7)"},
		},
		{
			name:  "in a page in the order of an index",
			sql:   "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.y = o.x) ORDER BY o.x",
			page:  5,
			want:  []int64{0, 1500, 1, 1501, 2},
			quiet: []string{unprobed, outer},
			loud:  []string{"INSERT INTO i (id, y, tag) VALUES (100001, 2, 7)"},
		},
		{
			name:  "of a range of the primary key in its order",
			sql:   "SELECT o.id FROM o WHERE o.id BETWEEN 300 AND 302 AND EXISTS (SELECT 1 FROM i WHERE i.y = o.x AND i.tag = 1) ORDER BY o.id",
			want:  []int64{301},
			quiet: []string{unprobed, outer},
			loud:  []string{"INSERT INTO i (id, y, tag) VALUES (100001, 300, 7)"},
		},
		{
			name:  "of a value of an index in its order",
			sql:   "SELECT o.id FROM o WHERE o.flag = 301 AND EXISTS (SELECT 1 FROM i WHERE i.y = o.x AND i.tag = 1) ORDER BY o.flag",
			want:  []int64{301, 1801},
			quiet: []string{unprobed, outer},
			loud:  []string{"INSERT INTO i (id, y, tag) VALUES (100001, 801, 7)"},
		},
		{
			name:  "of a key whose semi-join does not narrow it",
			sql:   "SELECT o.id FROM o WHERE o.id = 301 AND EXISTS (SELECT 1 FROM i WHERE i.y = o.x AND i.tag = 1)",
			want:  []int64{301},
			quiet: []string{unprobed, outer},
			loud:  []string{"INSERT INTO i (id, y, tag) VALUES (100001, 301, 7)"},
		},
		{
			name:  "of a range of the first column of a key of tuples",
			sql:   "SELECT pab.a FROM pab WHERE (pab.a, pab.b) IN (SELECT i.id, i.y FROM i WHERE i.tag = 1) AND pab.a >= 300 AND pab.a <= 302 ORDER BY pab.a",
			want:  []int64{301},
			quiet: []string{unprobed, "INSERT INTO pab (a, b) VALUES (5, 100005)"},
		},
		{
			name:  "of a range of the first column of a key of many tuples",
			sql:   "SELECT pab.a FROM pab WHERE (pab.a, pab.b) IN (SELECT i.id, i.y FROM i) AND pab.a >= 1200 AND pab.a <= 1202 ORDER BY pab.a",
			want:  []int64{1200, 1201, 1202},
			quiet: []string{unprobed, "INSERT INTO pab (a, b) VALUES (5, 100005)"},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			semiTables(t, l)
			pabTable(t, l)
			check := func(res exec.Result) {
				t.Helper()
				if got := idsOf(res); !slices.Equal(got, c.want) {
					t.Errorf("%s in a transaction = %v, want %v", c.sql, got, c.want)
				}
			}
			// commitAfter reads in a transaction, writes write in another, and
			// returns the error of the commit of the first. A page reads in an
			// interactive transaction.
			commitAfter := func(write string) error {
				t.Helper()
				if c.page == 0 {
					a := begin(t, l)
					res := runIn(t, a, step(c.sql), step("INSERT INTO marks (id) VALUES (1)"))
					check(res[0])
					batch(t, l, step(write))
					return commitTx(t.Context(), l, a, l.adj.Commit)
				}
				return l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
					res, err := it.Execute(Step{SQL: c.sql, PageSize: c.page})
					if err != nil {
						return Rollback, err
					}
					check(res)
					if _, err := it.Execute(step("INSERT INTO marks (id) VALUES (1)")); err != nil {
						return Rollback, err
					}
					batch(t, l, step(write))
					return Commit, nil
				})
			}
			conflicts := func(write string) bool {
				t.Helper()
				err := commitAfter(write)
				if e, ok := errors.AsType[*dberr.Error](err); ok && e.Reason() == reasons.TxConflict {
					err = errConflict
				}
				if err != nil && !errors.Is(err, errConflict) {
					t.Fatalf("the commit of the transaction after %s = %v", write, err)
				}
				batch(t, l, step("DELETE FROM marks"), step("DELETE FROM i WHERE id >= 100000"), step("DELETE FROM o WHERE id >= 100000"), step("DELETE FROM pab WHERE b >= 100000"))
				return err != nil
			}
			for _, w := range c.quiet {
				if conflicts(w) {
					t.Errorf("%s conflicts with %s", c.sql, w)
				}
			}
			for _, w := range c.loud {
				if !conflicts(w) {
					t.Errorf("%s does not conflict with %s, a write of an inner key that it probed", c.sql, w)
				}
			}
		})
	}
}
