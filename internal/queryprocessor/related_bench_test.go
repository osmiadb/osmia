package queryprocessor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
)

// The benchmarks of this file measure the reads of related rows: a parent
// with its children through a correlated ARRAY(<query>), a page of parents
// with their children, and a page of rows with the row that a path names.
// The rows are in the data files of the KV Store, and its block cache holds
// them.

// relatedParents is the number of the parents of the benchmarks.
const relatedParents = 2000

// relatedFill makes the tables p of relatedParents parents, c of n children
// for each parent, and o of relatedParents rows that each name a parent
// through a path, far from the parent of the row before. It writes the rows
// to the data files.
func relatedFill(b *testing.B, e *env, l *Processor, n int) {
	b.Helper()
	batch(b, l, step("CREATE TABLE p (id INT64, s STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE c (parent_id INT64, seq INT64, s STRING, PRIMARY KEY (parent_id, seq), LINK parent (parent_id) TO p)"),
		step("CREATE TABLE o (id INT64, customer_id INT64, PRIMARY KEY (id), LINK customer (customer_id) TO p)"))
	pad := strings.Repeat("x", 90)
	insert := func(head string, rows int, row func(sql *strings.Builder, r int)) {
		for first := 0; first < rows; first += 500 {
			var sql strings.Builder
			sql.WriteString(head)
			for r := first; r < min(first+500, rows); r++ {
				if r > first {
					sql.WriteString(", ")
				}
				row(&sql, r)
			}
			batch(b, l, step(sql.String()))
		}
	}
	insert("INSERT INTO p (id, s) VALUES ", relatedParents, func(sql *strings.Builder, r int) {
		fmt.Fprintf(sql, "(%d, '%s%08d')", r, pad, r)
	})
	insert("INSERT INTO c (parent_id, seq, s) VALUES ", relatedParents*n, func(sql *strings.Builder, r int) {
		fmt.Fprintf(sql, "(%d, %d, '%s%08d')", r/n, r%n, pad, r)
	})
	insert("INSERT INTO o (id, customer_id) VALUES ", relatedParents, func(sql *strings.Builder, r int) {
		fmt.Fprintf(sql, "(%d, %d)", r, r*7919%relatedParents)
	})
	tables, _ := e.machine.Layers()
	if err := tables.Flush(); err != nil {
		b.Fatalf("flush the KV Store: %v", err)
	}
}

// BenchmarkRelatedRows measures the reads of related rows, for 1, 10, and
// 100 children of each parent.
func BenchmarkRelatedRows(b *testing.B) {
	for _, n := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("children=%d", n), func(b *testing.B) {
			e := newEnv(b, true)
			l := e.start(b, clock.Real{})
			relatedFill(b, e, l, n)
			sub := "ARRAY(SELECT c.seq, c.s FROM c WHERE c.parent = p.id ORDER BY c.seq)"
			read := func(b *testing.B, rows int, sql func(i int) string) {
				tx := begin(b, l)
				for i := range 2 * relatedParents {
					runIn(b, tx, step(sql(i)))
				}
				i := 0
				for b.Loop() {
					res := runIn(b, tx, step(sql(i)))
					if len(res[0].Rows) != rows {
						b.Fatalf("%d rows, want %d", len(res[0].Rows), rows)
					}
					i++
				}
			}
			b.Run("read=aggregate", func(b *testing.B) {
				read(b, 1, func(i int) string {
					return fmt.Sprintf("SELECT p.id, p.s, %s FROM p WHERE p.id = %d", sub, i*7919%relatedParents)
				})
			})
			b.Run("read=page", func(b *testing.B) {
				read(b, 50, func(i int) string {
					return fmt.Sprintf("SELECT p.id, p.s, %s FROM p WHERE p.id >= %d ORDER BY p.id LIMIT 50", sub, i*7919%(relatedParents-50))
				})
			})
			if n == 1 {
				b.Run("read=path_page", func(b *testing.B) {
					read(b, 50, func(i int) string {
						return fmt.Sprintf("SELECT o.id, o.customer.s FROM o WHERE o.id >= %d ORDER BY o.id LIMIT 50", i*7919%(relatedParents-50))
					})
				})
			}
		})
	}
}

// BenchmarkRelatedRowsAfterWrites measures a page of 50 parents with their
// children, read in a transaction that wrote 10, 1,000, or 100,000 rows of
// another table before. The writes are outside the ranges that the page
// reads.
func BenchmarkRelatedRowsAfterWrites(b *testing.B) {
	for _, n := range []int{10, 1000, 100000} {
		b.Run(fmt.Sprintf("writes=%d", n), func(b *testing.B) {
			e := newEnv(b, true)
			l := e.start(b, clock.Real{})
			relatedFill(b, e, l, 1)
			batch(b, l, step("CREATE TABLE w (id INT64, s STRING, PRIMARY KEY (id))"))
			tx := begin(b, l)
			run := func(sql string) []exec.Result {
				res, err := run(b.Context(), authorizer{}, l.router, tx, &batchRun{plans: &plancache.Cache{}, parsed: parseSteps(b, []Step{step(sql)}), steps: []Step{step(sql)}, auth: DataBatch(internalcap.MintLoopbackDataTx())}, nil, nil, firstStepAuth{}, false, stmtStats{})
				if err != nil {
					b.Fatalf("run %s: %v", sql, err)
				}
				return res
			}
			pad := strings.Repeat("x", 90)
			for first := 0; first < n; first += 500 {
				var sql strings.Builder
				sql.WriteString("INSERT INTO w (id, s) VALUES ")
				for r := first; r < min(first+500, n); r++ {
					if r > first {
						sql.WriteString(", ")
					}
					// The ids are out of order, as the keys of an index
					// often are.
					fmt.Fprintf(&sql, "(%d, '%s')", r*7919%n, pad)
				}
				run(sql.String())
			}
			page := func(i int) string {
				return fmt.Sprintf("SELECT p.id, p.s, ARRAY(SELECT c.seq, c.s FROM c WHERE c.parent = p.id ORDER BY c.seq) FROM p WHERE p.id >= %d ORDER BY p.id LIMIT 50", i*7919%(relatedParents-50))
			}
			for i := range 200 {
				run(page(i))
			}
			i := 0
			for b.Loop() {
				if res := run(page(i)); len(res[0].Rows) != 50 {
					b.Fatalf("%d rows, want 50", len(res[0].Rows))
				}
				i++
			}
			if err := tx.Recount(); err != nil {
				b.Fatal(err)
			}
		})
	}
}
