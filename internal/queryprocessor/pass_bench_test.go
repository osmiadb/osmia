package queryprocessor

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// The benchmarks of this file measure what decides the amount of work
// between two checks of the account of a transaction: the time of one
// check, and the time of one turn of the cheapest and of the costliest
// loops. The checks take a small part of the time of the loops when a check
// takes much less than the amount of the cheapest turns, and a loop stops
// soon after its end when the amount of the costliest turns takes little
// time.

// BenchmarkACheckOfTheAccount measures one check of the account of a
// transaction: the context of its request, and the leader time of the limit
// of its snapshot.
func BenchmarkACheckOfTheAccount(b *testing.B) {
	l := newEnv(b, true).start(b, clock.Real{})
	tx := begin(b, l)
	for b.Loop() {
		if err := tx.CheckLive(); err != nil {
			b.Fatal(err)
		}
	}
}

// benchRows is the number of the rows of the benchmarks of the loops.
const benchRows = 20000

// BenchmarkATurnOfAScan measures a scan that reads each row of a table of
// small rows, and returns none. Its time for each row is the time of one
// turn.
func BenchmarkATurnOfAScan(b *testing.B) {
	l := newEnv(b, true).start(b, clock.Real{})
	fill(b, l, benchRows)
	tx := begin(b, l)
	scan := step("SELECT * FROM t WHERE s = 'none'")
	for b.Loop() {
		runIn(b, tx, scan)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*benchRows), "ns/turn")
}

// BenchmarkATurnOfASort measures a scan that reads and sorts the small rows
// of a table. Its time for each row, less the time of a turn of a scan, is
// the time of the comparisons of one row: the merge sort makes at most
// log2 n comparisons for each of n rows, so a turn of the sort takes that
// time over log2 n.
func BenchmarkATurnOfASort(b *testing.B) {
	l := newEnv(b, true).start(b, clock.Real{})
	fill(b, l, benchRows)
	tx := begin(b, l)
	sort := step("SELECT id FROM t WHERE s != 'none' ORDER BY s LIMIT 1")
	for b.Loop() {
		runIn(b, tx, sort)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*benchRows), "ns/row")
}

// BenchmarkAKiBOfAScanOfLargeRows measures a scan that reads each row of a
// table of rows of 1 MiB, and returns none. Its time for each KiB is the
// time of one unit of work of a turn.
func BenchmarkAKiBOfAScanOfLargeRows(b *testing.B) {
	const rows = 32
	l := newEnv(b, true).start(b, clock.Real{})
	batch(b, l, step("CREATE TABLE t (id INT64, s STRING, PRIMARY KEY (id))"))
	large := strings.Repeat("x", 1<<20)
	for id := range rows {
		batch(b, l, step("INSERT INTO t (id, s) VALUES ($p1, $p2)", i64(int64(id)), str(large)))
	}
	tx := begin(b, l)
	scan := step("SELECT id FROM t WHERE s = 'none'")
	for b.Loop() {
		runIn(b, tx, scan)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows*1024), "ns/KiB")
}
