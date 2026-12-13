package queryprocessor

import (
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// The benchmarks of this file measure the commit path of a short batch: its
// statements, the record of its reads, its commit request, the decision of
// the Adjudicator, and the wait until the State Machine applied its entry.
// The Journal and the state are in memory, so no sync of a disk is in the
// time.

// BenchmarkACommitOfAnUpdateByItsKey measures a batch that changes one row,
// which it reads by its primary key.
func BenchmarkACommitOfAnUpdateByItsKey(b *testing.B) {
	l := newEnv(b, true).start(b, clock.Real{})
	batch(b, l, step("CREATE TABLE t (id INT64, n INT64, PRIMARY KEY (id))"))
	batch(b, l, step("INSERT INTO t (id, n) VALUES (1, 0)"))
	update := step("UPDATE t SET n = n + 1 WHERE id = 1")
	b.ReportAllocs()
	for b.Loop() {
		batch(b, l, update)
	}
}

// BenchmarkACommitOfAnInsertWithAUniqueConstraint measures a batch that adds
// one row to a table with a unique constraint: the reads of the primary key
// and of the entry of the constraint, which find no row.
func BenchmarkACommitOfAnInsertWithAUniqueConstraint(b *testing.B) {
	l := newEnv(b, true).start(b, clock.Real{})
	batch(b, l, step("CREATE TABLE u (id INT64, email STRING, PRIMARY KEY (id), CONSTRAINT u_email UNIQUE (email))"))
	b.ReportAllocs()
	id := int64(0)
	for b.Loop() {
		id++
		batch(b, l, step("INSERT INTO u (id, email) VALUES ($p1, $p2)", i64(id), str(fmt.Sprintf("user%d@example.com", id))))
	}
}
