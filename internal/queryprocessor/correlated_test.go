package queryprocessor

import (
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// runCounted runs the statement sql as the statement i of the transaction tx,
// and returns its number of rows and the number of the reads that it adds
// to the record of the transaction.
func runCounted(t *testing.T, tx *txn.Tx, i int, sql string) (rows, reads int) {
	t.Helper()
	parsed, err := parse(sql, statements.RpcTransaction, tenant.Key{}, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	before := len(tx.Reads())
	st, err := tx.BeginStatement(i)
	if err != nil {
		t.Fatal(err)
	}
	pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(nil))
	p := pr.Plan
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	res, err := exec.Execute(tx, st, p, nil, nil)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return len(res.Rows), len(tx.Reads()) - before
}

// A subquery reads its table again for each row of the query around it,
// and the record of the reads of its transaction keeps each range once: a
// table that the subquery reads whole, and a range that does not depend on
// the row around it, are one read each, and a range that the row around it
// narrows is a read for each such row. So the record grows with the ranges
// that the statement reads, and not with its rows.
func TestASubqueryRecordsEachRangeThatItReadsOnce(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	fill(t, l, 50)
	tx := begin(t, l)
	for i, c := range []struct {
		sql   string
		rows  int
		reads int
	}{
		{"SELECT a.id FROM t AS a WHERE a.id <= 3 AND EXISTS (SELECT 1 FROM t AS b WHERE b.s <> '')", 3, 2},
		{"SELECT a.id, (SELECT b.s FROM t AS b WHERE b.id = 7) AS s FROM t AS a", 50, 2},
		{"SELECT a.id, ARRAY(SELECT b.id FROM t AS b WHERE b.id = 7) AS ids FROM t AS a WHERE EXISTS (SELECT 1 FROM t AS c WHERE c.id <= 2)", 50, 3},
		{"SELECT a.id, (SELECT b.s FROM t AS b WHERE b.id = a.id) AS s FROM t AS a", 50, 51},
		{"SELECT a.id, (SELECT b.s FROM t AS b WHERE b.id = a.id - a.id + 9) AS s FROM t AS a", 50, 2},
	} {
		rows, reads := runCounted(t, tx, i, c.sql)
		if rows != c.rows || reads != c.reads {
			t.Errorf("%s returns %d rows and records %d reads, want %d rows and %d reads", c.sql, rows, reads, c.rows, c.reads)
		}
		if err := tx.Recount(); err != nil {
			t.Errorf("after %s: %v", c.sql, err)
		}
	}
}

// ordersAndLines creates the tables o, of the orders, and l, of their
// lines, with their rows. The orders 2 and 4 have x = 0, the order 2 has no
// line, and the order 4 has one.
func ordersAndLines(t *testing.T, l *Processor) {
	t.Helper()
	batch(t, l,
		step("CREATE TABLE o (id INT64, x INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE l (oid INT64, n INT64, PRIMARY KEY (oid, n))"),
		step("CREATE TABLE log (id INT64, PRIMARY KEY (id))"),
	)
	batch(t, l,
		step("INSERT INTO o (id, x) VALUES (1, 1), (2, 0), (3, 1), (4, 0)"),
		step("INSERT INTO l (oid, n) VALUES (1, 1), (1, 2), (3, 1), (4, 1)"),
	)
}

// lines reads the orders with the lines of each, as an Array.
const lines = "SELECT o.id, ARRAY(SELECT l.n FROM l WHERE l.oid = o.id ORDER BY l.n) AS ns FROM o"

// The lines of an order are read only for an order that WHERE keeps: the
// record of the reads has no range of the lines of an order that WHERE
// removed. A term of WHERE with a subquery that is no semi-join, as EXISTS
// with LIMIT is, reads the lines of each order for which the terms before it
// are TRUE. EXISTS reads the lines of an order up to its first line, and
// ARRAY reads them all: two reads for an order with a line that both read.
// An EXISTS that is a semi-join, whose keys of the lines are no more than
// the orders, pulls them back: it reads the lines once, and the orders of
// their keys alone.
func TestASubqueryReadsNothingForARowThatWhereRemoves(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	ordersAndLines(t, l)
	tx := begin(t, l)
	for i, c := range []struct {
		sql   string
		rows  int
		reads int
	}{
		// The table of the orders, and the lines of each order.
		{lines, 4, 5},
		{lines + " WHERE o.x <> 0", 2, 3},
		{lines + " WHERE o.x <> 0 AND EXISTS (SELECT 1 FROM l WHERE l.oid = o.id AND l.n > 1 LIMIT 1)", 1, 4},
		{lines + " WHERE EXISTS (SELECT 1 FROM l WHERE l.oid = o.id LIMIT 1) AND o.x <> 0", 2, 7},
		// The lines with n > 1 once, the order 1 of their key, and its lines.
		{lines + " WHERE o.x <> 0 AND EXISTS (SELECT 1 FROM l WHERE l.oid = o.id AND l.n > 1)", 1, 3},
		// The lines once, the orders 1, 3, and 4 of their keys, and the
		// lines of the orders 1 and 3, which o.x <> 0 keeps.
		{lines + " WHERE EXISTS (SELECT 1 FROM l WHERE l.oid = o.id) AND o.x <> 0", 2, 6},
		{lines + " WHERE o.x <> 0 OR EXISTS (SELECT 1 FROM l WHERE l.oid = o.id AND l.n > 5)", 2, 5},
	} {
		rows, reads := runCounted(t, tx, i, c.sql)
		if rows != c.rows || reads != c.reads {
			t.Errorf("%s returns %d rows and records %d reads, want %d rows and %d reads", c.sql, rows, reads, c.rows, c.reads)
		}
	}
}

// A transaction with a subquery conflicts with a later write into a range
// that the subquery read. It reads no line of an order that WHERE removes,
// so a new line of that order is no conflict.
func TestASubqueryDoesNotConflictOnTheRangesOfARowThatWhereRemoves(t *testing.T) {
	for _, c := range []struct {
		name     string
		a, b     string
		conflict bool
	}{
		{"a term of the orders, and a line of an order that it removes", lines + " WHERE o.x <> 0", "INSERT INTO l (oid, n) VALUES (4, 2)", false},
		{"a term of the orders, and a line of an order with no line that it removes", lines + " WHERE o.x <> 0", "INSERT INTO l (oid, n) VALUES (2, 1)", false},
		{"a term of the orders, and a line of an order that it keeps", lines + " WHERE o.x <> 0", "INSERT INTO l (oid, n) VALUES (3, 2)", true},
		{"no WHERE, and a line of an order", lines, "INSERT INTO l (oid, n) VALUES (4, 2)", true},
		{"a term of the orders, and an order", lines + " WHERE o.x <> 0", "INSERT INTO o (id, x) VALUES (5, 0)", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			ordersAndLines(t, l)
			a := begin(t, l)
			// A writes a row, so that its commit checks its reads.
			runIn(t, a, step(c.a), step("INSERT INTO log (id) VALUES (1)"))
			batch(t, l, step(c.b))
			err := commitTx(t.Context(), l, a, l.adj.Commit)
			switch {
			case c.conflict && !errors.Is(err, errConflict):
				t.Errorf("the commit of A = %v, want a conflict", err)
			case !c.conflict && err != nil:
				t.Errorf("the commit of A = %v, want nil", err)
			}
		})
	}
}

// nestedStack is the stack that subqueries at the limit of the nesting may
// use. Go stops the process when the stack of a goroutine exceeds the limit
// that debug.SetMaxStack sets, so a statement that needs more stack ends
// the test binary.
const nestedStack = 8 << 20

// nestedSubqueries returns a query of n levels: each level reads the table
// t in a subquery of the level around it, at the key of the row of that
// level. Each level is two levels of nesting: the subquery and the item of
// its FROM.
func nestedSubqueries(n int) string {
	expr := fmt.Sprintf("a%d.id", n-1)
	for k := n - 1; k >= 1; k-- {
		expr = fmt.Sprintf("(SELECT %s FROM t AS a%d WHERE a%d.id = a%d.id)", expr, k, k, k-1)
	}
	return "SELECT " + expr + " AS id FROM t AS a0"
}

// Subqueries inside each other, as deep as the nesting of a statement
// allows, run with the stack limited to nestedStack: the run of each uses
// stack, and the limit of the nesting bounds it.
func TestSubqueriesAtTheNestingLimitRunInASmallStack(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	fill(t, l, 3)
	levels := (syntax.MaxDepth + 1) / 2
	old := debug.SetMaxStack(nestedStack)
	defer debug.SetMaxStack(old)
	if res := batch(t, l, step(nestedSubqueries(levels))); len(res[0].Rows) != 3 {
		t.Errorf("the %d levels of subqueries return %d rows, want 3", levels, len(res[0].Rows))
	}
	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(nestedSubqueries(levels + 1))}, nil, nil)
	wantReason(t, "subqueries one level over the limit of the nesting", err, reasons.InvalidValue)
}

// A query with unnest after a comma that sorts holds each row of the pair,
// and counts the row of the table, as the table stores it, and the element.
// One that does not sort holds no row of its table. The rows over the
// limit of the working memory fail the statement with SIZE_LIMIT_EXCEEDED.
func TestAQueryWithUnnestCountsTheRowsThatItHolds(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	fill(t, l, 50)
	tbl := tableOf(t, l, "t")
	tx := begin(t, l)
	// held is the size of the rows with an id up to 25, as the table
	// stores them, and ids the size of their ids in a result.
	var sorted, ids int64
	span := catalog.RowSpan(tbl.ID)
	err := tx.Scan(nil, span.Start, span.End, func(key, value []byte) error {
		st, err := (codec.Table{TableRef: catalog.TableRef{Def: tbl}}).DecodeStored(key, value)
		var row []types.Value
		if err == nil {
			var kv codec.KVRow
			if kv, err = st.Row(nil, codec.Every()); err == nil {
				row = kv.Values()
			}
		}
		if err == nil && row[0].AsInt64() <= 25 {
			joined := append(row, types.Int64Value(1))
			joinedSize := len(key) + len(value) + account.ValuesMemorySize([]types.Value{types.Int64Value(1)})
			sorted += int64(account.SortRowOverhead + account.RowMemorySize(joinedSize, joined) + account.ValueSlotBytes)
			ids += int64(account.CollectedRowSize(row[:1]))
		}
		return err
	})
	if err != nil || sorted == 0 {
		t.Fatalf("the scan of t = %v with %d bytes of rows up to 25, want rows", err, sorted)
	}
	for i, c := range []struct {
		sql  string
		want int64
	}{
		{"SELECT a.id FROM t AS a, unnest(ARRAY[1]) AS x WHERE a.id <= 25", ids},
		{"SELECT a.id FROM t AS a, unnest(ARRAY[1]) AS x WHERE a.id <= 25 ORDER BY a.s", sorted + ids},
	} {
		parsed, err := parse(c.sql, statements.RpcTransaction, tenant.Key{}, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		st, err := tx.BeginStatement(i)
		if err != nil {
			t.Fatal(err)
		}
		pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(nil))
		p := pr.Plan
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if _, err := exec.Execute(tx, st, p, nil, nil); err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if st.Memory() != c.want {
			t.Errorf("the account of %s counts %d bytes of rows, want %d", c.sql, st.Memory(), c.want)
		}
	}
	// Each row of wide has a value of 16 KiB, and each of its 400 pairs
	// with an element counts it: the sort holds the rows up to the limit,
	// of the 8,000 rows of the query.
	batch(t, l, step("CREATE TABLE wide (id INT64, s STRING, PRIMARY KEY (id))"))
	var steps []Step
	for id := range 20 {
		steps = append(steps, step("INSERT INTO wide (id, s) VALUES ($p1, $p2)", i64(int64(id)), str(strings.Repeat("w", 16<<10))))
	}
	batch(t, l, steps...)
	if rows := int64(20 * 400); rows*(16<<10) <= account.MemoryMax {
		t.Fatalf("the rows of the query have %d bytes, under the limit of %d bytes", rows*(16<<10), int64(account.MemoryMax))
	}
	elements := make([]string, 400)
	for i := range elements {
		elements[i] = fmt.Sprint(i + 1)
	}
	pairs := "SELECT a.id FROM wide AS a, unnest(ARRAY[" + strings.Join(elements, ", ") + "]) AS x"
	tx = begin(t, l)
	for i, c := range []struct {
		sql  string
		over bool
	}{
		{pairs + " ORDER BY a.s", true},
		{pairs + " WHERE x = 1 ORDER BY a.s", false},
	} {
		parsed, err := parse(c.sql, statements.RpcTransaction, tenant.Key{}, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		st, err := tx.BeginStatement(i)
		if err != nil {
			t.Fatal(err)
		}
		pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(nil))
		p := pr.Plan
		if err != nil {
			t.Fatal(err)
		}
		_, err = exec.Execute(tx, st, p, nil, nil)
		if c.over {
			wantLimit(t, c.sql, err, reasons.SizeLimitExceeded, "statement_memory")
		} else if err != nil {
			t.Errorf("%s: %v, want the rows under the limit", c.sql, err)
		}
		if st.Memory() > account.MemoryMax {
			t.Errorf("the account of %s counts %d bytes, over the limit", c.sql, st.Memory())
		}
	}
}
