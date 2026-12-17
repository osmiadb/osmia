package queryprocessor

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// truth is a value of the three-valued logic in the oracle of the tests: 1
// for TRUE, 0 for FALSE, and -1 for UNKNOWN.
type truth int

// eqTruth is a = b for two values of a tuple, nil for NULL.
func eqTruth(a, b *int64) truth {
	switch {
	case a == nil || b == nil:
		return -1
	case *a == *b:
		return 1
	}
	return 0
}

// tupleEq is the comparison of two tuples: the AND of the comparisons of
// their values.
func tupleEq(a, b []*int64) truth {
	t := truth(1)
	for i := range a {
		switch eqTruth(a[i], b[i]) {
		case 0:
			return 0
		case -1:
			t = -1
		}
	}
	return t
}

// tupleIn is a IN the tuples of list: the OR of the comparisons.
func tupleIn(a []*int64, list [][]*int64) truth {
	t := truth(0)
	for _, b := range list {
		switch tupleEq(a, b) {
		case 1:
			return 1
		case -1:
			t = -1
		}
	}
	return t
}

// sqlOf writes the value v of a tuple in SQL.
func sqlOf(v *int64) string {
	if v == nil {
		return "NULL"
	}
	return fmt.Sprint(*v)
}

// tupleSQL writes the tuple vs in SQL.
func tupleSQL(vs []*int64) string {
	parts := make([]string, len(vs))
	for i, v := range vs {
		parts[i] = sqlOf(v)
	}
	return "(" + strings.Join(parts, ", ") + ")"
}

// truthOf returns the truth of a value of a query: NULL for UNKNOWN.
func truthOf(v types.Value) truth {
	switch {
	case v.IsNull():
		return -1
	case v.AsBool():
		return 1
	}
	return 0
}

// A tuple on the left of IN compares with each tuple of a list, and with
// each row of a query of as many columns, as AND compares the values at
// each place: (5, 9) NOT IN ((1, NULL)) is TRUE, as 5 = 1 is FALSE, and
// (1, 9) NOT IN ((1, NULL)) is UNKNOWN, as 9 = NULL is UNKNOWN. IN is TRUE
// when one comparison is TRUE, else UNKNOWN when one is UNKNOWN. The test
// checks each pair of the tuples on the left and each set of tuples on the
// right, from a list and from a query, against the logic of the oracle.
func TestATupleInComparesEachPlaceInTheLogicOfAnd(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	v := func(n int64) *int64 { return &n }
	values := []*int64{nil, v(1), v(5), v(9)}
	var lefts [][]*int64
	for _, a := range values {
		for _, b := range values {
			lefts = append(lefts, []*int64{a, b})
		}
	}
	sets := [][][]*int64{
		{},
		{{v(1), nil}},
		{{nil, v(9)}},
		{{v(1), nil}, {nil, v(9)}},
		{{v(1), v(9)}},
		{{v(5), v(5)}, {v(1), nil}},
		{{nil, nil}},
	}
	batch(t, l, step("CREATE TABLE r (id INT64, a Nullable(INT64), b Nullable(INT64), PRIMARY KEY (id))"))
	for si, set := range sets {
		batch(t, l, step("DELETE FROM r"))
		if len(set) > 0 {
			var rows []string
			for i, tu := range set {
				rows = append(rows, fmt.Sprintf("(%d, %s, %s)", i, sqlOf(tu[0]), sqlOf(tu[1])))
			}
			batch(t, l, step("INSERT INTO r (id, a, b) VALUES "+strings.Join(rows, ", ")))
		}
		var list []string
		for _, tu := range set {
			list = append(list, tupleSQL(tu))
		}
		for _, a := range lefts {
			want := tupleIn(a, set)
			left := fmt.Sprintf("(CAST(%s AS Nullable(INT64)), CAST(%s AS Nullable(INT64)))", sqlOf(a[0]), sqlOf(a[1]))
			var forms []string
			if len(set) > 0 {
				forms = append(forms, left+" %s IN ("+strings.Join(list, ", ")+")")
			}
			forms = append(forms, left+" %s IN (SELECT r.a, r.b FROM r)")
			for _, form := range forms {
				for _, not := range []bool{false, true} {
					w := want
					op := ""
					if not {
						op = "NOT"
						if w >= 0 {
							w = 1 - w
						}
					}
					sql := "SELECT " + fmt.Sprintf(form, op)
					res := query(t, l, sql)
					if got := truthOf(res.Rows[0][0]); got != w {
						t.Errorf("set %d: %s = %d, want %d", si, sql, got, w)
					}
				}
			}
		}
	}
}

// A tuple is on the left of IN and in its list alone: a tuple elsewhere,
// an element of the list that is not a tuple, and a tuple or a query of
// another size fail with INVALID_REQUEST. A tuple of more than 256
// expressions fails with INVALID_VALUE, and one of 256 runs. The values at
// one place compare as the operands of =, so values of two types fail with
// TYPE_MISMATCH.
func TestATupleIsOnlyInIn(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE r (id INT64, a INT64, s STRING, PRIMARY KEY (id))"))
	tuple := func(n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprint(i)
		}
		return "(" + strings.Join(parts, ", ") + ")"
	}
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT (1, 2)", reasons.InvalidRequest},
		{"SELECT * FROM r WHERE (a, s) = (1, 'x')", reasons.InvalidRequest},
		{"SELECT a FROM r WHERE a IN ((1, 2))", reasons.InvalidRequest},
		{"SELECT a FROM r WHERE (a, s) IN (1, 2)", reasons.InvalidRequest},
		{"SELECT a FROM r WHERE (a, s) IN ((1, 'x', 2))", reasons.InvalidRequest},
		{"SELECT a FROM r WHERE (a, s) IN (SELECT r.a FROM r)", reasons.InvalidRequest},
		{"SELECT a FROM r WHERE (a, s, id) NOT IN (SELECT r.a, r.s FROM r)", reasons.InvalidRequest},
		{"SELECT a FROM r WHERE (a, s) IN ((1, 2))", reasons.TypeMismatch},
		{"SELECT a FROM r WHERE (a, s) IN (SELECT r.s, r.a FROM r)", reasons.TypeMismatch},
		{"SELECT " + tuple(257) + " IN (" + tuple(257) + ")", reasons.InvalidValue},
		{"SELECT " + tuple(257) + " IN (SELECT 1)", reasons.InvalidValue},
	} {
		err := l.Query(t.Context(), tenant.Key{}, c.sql, nil, &queryRows{})
		wantReason(t, firstChars(c.sql), err, c.want)
	}
	for _, n := range []int{2, 256} {
		res := query(t, l, "SELECT "+tuple(n)+" IN ("+tuple(n)+"), "+tuple(n)+" NOT IN ("+tuple(n)+"), "+tuple(n)+" IN (SELECT "+strings.Trim(tuple(n), "()")+")")
		if got := res.Rows[0]; truthOf(got[0]) != 1 || truthOf(got[1]) != 0 || truthOf(got[2]) != 1 {
			t.Errorf("tuples of %d values: IN, NOT IN, and IN (<query>) of the same tuple = %v, want TRUE, FALSE, TRUE", n, got)
		}
	}
}

// firstChars returns the first characters of s, for the name of a case.
func firstChars(s string) string {
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return s
}

// A tuple of the columns of a primary key or a UNIQUE constraint, in any
// order, narrows the read of the key to the keys of its tuples: the whole
// key directly, and the first columns of the key as its longest prefix. It
// reads one range for each tuple without NULL, and not the product of the
// values of each column. The rows are those of the same condition written
// with AND and OR.
func TestATupleInNarrowsAKeyToItsTuples(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE k (a INT64, b INT64, c INT64, v Nullable(INT64), PRIMARY KEY (a, b, c), CONSTRAINT k_vc UNIQUE (v, c))"))
	var rows []string
	n := 0
	for a := 1; a <= 4; a++ {
		for b := 1; b <= 4; b++ {
			for c := 1; c <= 2; c++ {
				n++
				rows = append(rows, fmt.Sprintf("(%d, %d, %d, %d)", a, b, c, n))
			}
		}
	}
	batch(t, l, step("INSERT INTO k (a, b, c, v) VALUES "+strings.Join(rows, ", ")))
	count := countCursors(l)
	for _, c := range []struct {
		where, same string
		key         string
		cols        []string
		ranges      int
	}{
		{
			where: "(b, a) IN ((1, 2), (2, 1), (1, NULL))", same: "(b = 1 AND a = 2) OR (b = 2 AND a = 1)",
			key: "PRIMARY_KEY", cols: []string{"a", "b"}, ranges: 2,
		},
		{
			where: "(a, b, c) IN ((1, 2, 1), (2, 1, 2), (3, 3, 3))", same: "a = 1 AND b = 2 AND c = 1 OR a = 2 AND b = 1 AND c = 2",
			key: "PRIMARY_KEY", cols: []string{"a", "b", "c"}, ranges: 3,
		},
		{
			where: "a = 2 AND (c, b) IN ((1, 4), (2, 3))", same: "a = 2 AND (c = 1 AND b = 4 OR c = 2 AND b = 3)",
			key: "PRIMARY_KEY", cols: []string{"a", "b", "c"}, ranges: 2,
		},
		{
			where: "(a, b) IN (SELECT k2.b, k2.a FROM k AS k2 WHERE k2.c = 1 AND k2.a <= 2 AND k2.b > 3)", same: "(a = 4 AND b = 1) OR (a = 4 AND b = 2)",
			// The query reads its range twice: once to count its keys
			// without a record, and once to keep them, and the scan of k
			// reads a range for each of its 2 keys.
			key: "PRIMARY_KEY", cols: []string{"a", "b"}, ranges: 2 + 2,
		},
		{
			where: "(c, v) IN ((1, 1), (2, 4), (2, 5))", same: "c = 1 AND v = 1 OR c = 2 AND v = 4",
			key: "UNIQUE", cols: []string{"v", "c"}, ranges: 3,
		},
	} {
		want := query(t, l, "SELECT a, b, c FROM k WHERE "+c.same+" ORDER BY a, b, c")
		count.counts()
		got := query(t, l, "SELECT a, b, c FROM k WHERE "+c.where+" ORDER BY a, b, c")
		if _, _, scans := count.counts(); scans != c.ranges {
			t.Errorf("WHERE %s reads %d ranges, want %d", c.where, scans, c.ranges)
		}
		if fmt.Sprint(got.Rows) != fmt.Sprint(want.Rows) {
			t.Errorf("WHERE %s = %v, want the rows of WHERE %s, %v", c.where, got.Rows, c.same, want.Rows)
		}
		ex := query(t, l, "EXPLAIN SELECT a, b, c FROM k WHERE "+c.where)
		pathAt := slices.IndexFunc(ex.Columns, func(c exec.Column) bool { return c.Name == "path" })
		i := slices.IndexFunc(ex.Rows, func(r []types.Value) bool { return r[pathAt].AsString() == "k" })
		top := ex.Rows[i]
		var cols []string
		for _, v := range top[5].Elems() {
			cols = append(cols, v.AsString())
		}
		if top[3].AsString() != c.key || fmt.Sprint(cols) != fmt.Sprint(c.cols) {
			t.Errorf("EXPLAIN of WHERE %s reads %v by %v, want %s by %v", c.where, top[3], cols, c.key, c.cols)
		}
	}
}

// Through single-column bitmap indexes, a tuple narrows the rows to those
// whose columns take the values of one tuple together: the OR of the AND
// of the indexes of its columns for each tuple of a list or of a query,
// and never the AND of the values of each column apart, which would give
// (1, 1) for (a, b) IN ((1, 2), (2, 1)). A tuple of the columns of a
// composite primary key or UNIQUE constraint reads their keys. NOT IN of a
// list holds the three-valued logic of its tuples. The rows are those of a
// table without indexes.
func TestATupleInNarrowsBitmapIndexesToItsTuples(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	for _, name := range []string{"plain", "idx"} {
		extra := ""
		if name == "idx" {
			extra = ", INDEX (a), INDEX (b), CONSTRAINT idx_cd UNIQUE (c, d)"
		}
		batch(t, l, step("CREATE TABLE "+name+" (id INT64, k INT64, a Nullable(INT64), b Nullable(INT64), c INT64, d INT64, PRIMARY KEY (id, k)"+extra+")"))
		var rows []string
		n := 0
		for a := 0; a <= 3; a++ {
			for b := 0; b <= 3; b++ {
				n++
				av, bv := fmt.Sprint(a), fmt.Sprint(b)
				if a == 0 {
					av = "NULL"
				}
				if b == 0 {
					bv = "NULL"
				}
				rows = append(rows, fmt.Sprintf("(%d, %d, %s, %s, %d, %d)", n, n%3, av, bv, n%5, n))
			}
		}
		batch(t, l, step("INSERT INTO "+name+" (id, k, a, b, c, d) VALUES "+strings.Join(rows, ", ")))
	}
	batch(t, l, step("CREATE TABLE pairs (x INT64, y INT64, PRIMARY KEY (x, y))"))
	batch(t, l, step("INSERT INTO pairs (x, y) VALUES (1, 2), (2, 1), (3, 3)"))
	for _, c := range []struct {
		where string
		reads []string
	}{
		{"(a, b) IN ((1, 2), (2, 1))", []string{"a", "b"}},
		{"(b, a) IN ((1, 2), (2, 1), (3, NULL))", []string{"a", "b"}},
		{"NOT ((a, b) IN ((1, 2), (2, 1), (3, NULL)))", []string{"a", "b"}},
		{"(a, b) IN ((1, 2), (2, 1)) OR a = 3", []string{"a", "b"}},
		{"(a, b) IN (SELECT pairs.x, pairs.y FROM pairs)", []string{"a", "b"}},
		{"(b, a) IN (SELECT pairs.x, pairs.y FROM pairs WHERE pairs.x < 3) AND a > 1", []string{"a", "b"}},
		{"(k, id) IN ((1, 1), (2, 2), (1, 4))", []string{"PRIMARY_KEY"}},
		{"(id, k) IN (SELECT pairs.y, pairs.x FROM pairs)", []string{"PRIMARY_KEY"}},
		{"(d, c) IN ((1, 1), (2, 2), (3, 2)) AND a = 1", []string{"idx_cd", "a"}},
	} {
		want := query(t, l, "SELECT id FROM plain WHERE "+c.where+" ORDER BY id")
		got := query(t, l, "SELECT id FROM idx WHERE "+c.where+" ORDER BY id")
		if fmt.Sprint(got.Rows) != fmt.Sprint(want.Rows) {
			t.Errorf("the rows of idx WHERE %s = %v, want the rows of plain %v", c.where, got.Rows, want.Rows)
		}
		ex := query(t, l, "EXPLAIN SELECT id FROM idx WHERE "+c.where)
		pathAt := slices.IndexFunc(ex.Columns, func(c exec.Column) bool { return c.Name == "path" })
		var reads []string
		for _, r := range ex.Rows {
			if r[pathAt].AsString() != "idx" {
				continue
			}
			name := r[3].AsString()
			if !r[4].IsNull() {
				name = r[4].AsString()
			}
			reads = append(reads, name)
		}
		for _, r := range c.reads {
			if !slices.Contains(reads, r) {
				t.Errorf("EXPLAIN of idx WHERE %s reads %v, want a read of %s", c.where, reads, r)
			}
		}
	}
}
