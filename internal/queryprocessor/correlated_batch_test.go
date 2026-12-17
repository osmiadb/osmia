package queryprocessor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// pairs creates the tables a and b, of 30 rows each: the row id of a has k
// = id % 3 and v = id % 2, and the row id of b has k = id % 3 and v = id % 4.
func pairs(t *testing.T, l *Processor) {
	t.Helper()
	batch(t, l,
		step("CREATE TABLE a (id INT64, k INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE b (id INT64, k INT64, v INT64, PRIMARY KEY (id))"),
	)
	var as, bs []string
	for id := 1; id <= 30; id++ {
		as = append(as, fmt.Sprintf("(%d, %d, %d)", id, id%3, id%2))
		bs = append(bs, fmt.Sprintf("(%d, %d, %d)", id, id%3, id%4))
	}
	batch(t, l,
		step("INSERT INTO a (id, k, v) VALUES "+strings.Join(as, ", ")),
		step("INSERT INTO b (id, k, v) VALUES "+strings.Join(bs, ", ")),
	)
}

// A correlated subquery of an item of the SELECT runs once for the rows of
// a batch with the same values of the columns that it reads of the row
// around it: all of them, also those that its condition reads after the
// range of its scan, such as a.v in b.v > a.v. So the subquery gives each
// row the result of its own values. A Volatile subquery runs for each row.
func TestACorrelatedSubqueryRunsOnceForTheRowsWithTheSameValues(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	pairs(t, l)
	count := countCursors(l)
	res := query(t, l, "SELECT a.id, (SELECT count(*) FROM b WHERE b.k = a.k AND b.v > a.v) AS c FROM a")
	if len(res.Rows) != 30 {
		t.Fatalf("the query gives %d rows, want 30", len(res.Rows))
	}
	for _, row := range res.Rows {
		id := row[0].AsInt64()
		want := 0
		for b := int64(1); b <= 30; b++ {
			if b%3 == id%3 && b%4 > id%2 {
				want++
			}
		}
		if !types.Equal(row[1], types.Int64Value(int64(want))) {
			t.Errorf("the row %d has the count %v, want %d", id, row[1], want)
		}
	}
	// The scan of a, and the scan of b for each of the 6 pairs of k and v.
	if _, _, scans := count.counts(); scans != 1+6 {
		t.Errorf("the query reads %d ranges, want 7: one of a, and one of b for each pair of k and v", scans)
	}
	res = query(t, l, "SELECT a.id, (SELECT uuidv7() FROM b WHERE b.k = a.k LIMIT 1) AS u FROM a")
	seen := map[string]bool{}
	for _, row := range res.Rows {
		seen[fmt.Sprint(row[1])] = true
	}
	if _, _, scans := count.counts(); len(seen) != 30 || scans != 1+30 {
		t.Errorf("the Volatile subquery gives %d values in %d reads, want 30 values in 31 reads", len(seen), scans)
	}
}

// X IN (subquery) in an item of the SELECT evaluates X for each row: two
// rows with the same values of the columns that the subquery reads, and
// another X, take each the result of their own X, in Query and in a
// transaction that writes. An X that fails for one of them fails the query.
func TestInWithACorrelatedSubqueryEvaluatesItsOperandForEachRow(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l,
		step("CREATE TABLE o (id INT64, k INT64, x INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE s (id INT64, k INT64, v INT64, PRIMARY KEY (id))"),
	)
	batch(t, l,
		step("INSERT INTO o (id, k, x) VALUES (1, 10, 100), (2, 10, 200)"),
		step("INSERT INTO s (id, k, v) VALUES (1, 10, 100)"),
	)
	const sql = "SELECT o.id, o.x IN (SELECT s.v FROM s WHERE s.k = o.k) AS hit FROM o"
	want := [][]types.Value{
		row(i64(1), types.BoolValue(true)),
		row(i64(2), types.BoolValue(false)),
	}
	if res := query(t, l, sql); !rowsEqual(res.Rows, want) {
		t.Errorf("Query %s = %v, want %v", sql, res.Rows, want)
	}
	res := batch(t, l, step("INSERT INTO s (id, k, v) VALUES (2, 20, 0)"), step(sql))
	if !rowsEqual(res[1].Rows, want) {
		t.Errorf("ExecuteTx %s = %v, want %v", sql, res[1].Rows, want)
	}
	const fails = "SELECT o.id, (1 / (o.id - 2)) IN (SELECT s.v FROM s WHERE s.k = o.k) AS hit FROM o"
	err := l.Query(t.Context(), tenant.Key{}, fails, nil, &queryRows{})
	wantReason(t, "Query "+fails, err, reasons.DivisionByZero)
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO s (id, k, v) VALUES (3, 20, 0)"), step(fails)}, nil, nil)
	wantReason(t, "ExecuteTx "+fails, err, reasons.DivisionByZero)
}

// The items of the SELECT are evaluated for the rows of LIMIT alone: an item
// that fails for a row after LIMIT does not fail the query, and the reads
// of the query hold no target of a link and no range of a subquery of such
// a row.
func TestTheItemsOfTheRowsAfterLimitReadNothing(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	ordersAndLines(t, l)
	batch(t, l,
		step("CREATE TABLE c (id INT64, name STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE inv (id INT64, oid INT64, customer_id INT64, PRIMARY KEY (id), LINK customer (customer_id) TO c)"),
	)
	batch(t, l,
		step("INSERT INTO c (id, name) VALUES (1, 'ann'), (2, 'bob'), (3, 'cy')"),
		step("INSERT INTO inv (id, oid, customer_id) VALUES (10, 1, 1), (11, 3, 2), (12, 4, 3)"),
	)
	tx := begin(t, l)
	const sql = "SELECT i.id, 100 / (i.id - 12) AS q, i.customer.name AS name, ARRAY(SELECT l.n FROM l WHERE l.oid = i.oid) AS ns FROM inv AS i ORDER BY i.id LIMIT 2"
	// The range of inv, and for each of the invoices 10 and 11 the row of
	// its customer and the lines of its order.
	if rows, reads := runCounted(t, tx, 0, sql); rows != 2 || reads != 5 {
		t.Errorf("%s returns %d rows and records %d reads, want 2 rows and 5 reads", sql, rows, reads)
	}
}
