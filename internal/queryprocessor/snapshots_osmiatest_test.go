//go:build osmiatest

package queryprocessor

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/multiview"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A query reads its rows in chunks of keys and of bytes, and passes every
// row in the order of the result, as a batch reads them.
func TestAQueryPassesEveryRowAcrossTheChunksOfItsScan(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	const small = 2*multiview.ChunkKeys + 10
	fill(t, l, small)
	// Each large row has more bytes than a chunk.
	large := strings.Repeat("x", multiview.ChunkBytes+1)
	for id := small + 1; id <= small+3; id++ {
		batch(t, l, step("INSERT INTO t (id, s) VALUES ($p1, $p2)", i64(int64(id)), str(large)))
	}
	want := batch(t, l, step("SELECT * FROM t"))[0]
	got := query(t, l, "SELECT * FROM t")
	if len(got.Rows) != small+3 || !reflect.DeepEqual(got, want) {
		t.Errorf("the query passed %d rows, and the batch read %d rows; want the same %d rows", len(got.Rows), len(want.Rows), small+3)
	}
}

// A query checks the limit of its snapshot before each chunk that it reads.
// The clock passes the limit while the query passes the first row, so the
// query passes the rest of the first chunk, and then fails. A query whose
// clock stops at the limit passes every row.
func TestAQueryFailsAfterItsRowsWhenItHoldsItsSnapshotPastTheLimit(t *testing.T) {
	c := &setClock{now: t0}
	l := newEnv(t, true).start(t, c)
	const n = 3 * multiview.ChunkKeys
	fill(t, l, n)
	rows := &queryRows{wait: c.advance(snapshots.HoldMax)}
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT * FROM t", nil, rows); err != nil || !reflect.DeepEqual(rows.Rows, filled(n)) {
		t.Errorf("a query that held its snapshot for the limit = %v with %d rows, want every row of the %d", err, len(rows.Rows), n)
	}
	rows = &queryRows{wait: c.advance(snapshots.HoldMax + time.Nanosecond)}
	err := l.Query(t.Context(), tenant.Key{}, "SELECT * FROM t", nil, rows)
	wantReason(t, "a query that held its snapshot past the limit", err, reasons.SnapshotExpired)
	if !reflect.DeepEqual(rows.Rows, filled(multiview.ChunkKeys)) {
		t.Errorf("the query past the limit passed %d rows, want the first %d rows of the result", len(rows.Rows), multiview.ChunkKeys)
	}
	if got := l.Snapshots().Len(); got != 0 {
		t.Errorf("%d snapshots live after the queries ended, want 0", got)
	}
}

// A query waits in its first row, as for a client that does not read. A
// commit before the limit leaves its snapshot. After the clock passed the
// limit, the next commit ends the snapshot, although the query does not
// read. When the query goes on, it fails after the rows of the chunk that
// it read before.
func TestACommitEndsTheSnapshotOfAQueryThatWaitsPastTheLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &setClock{now: t0}
		l := newEnv(t, true).start(t, c)
		fill(t, l, 2*multiview.ChunkKeys)
		reached, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		rows := &queryRows{wait: func() {
			once.Do(func() {
				close(reached)
				<-resume
			})
		}}
		done := make(chan error, 1)
		go func() { done <- l.Query(t.Context(), tenant.Key{}, "SELECT * FROM t", nil, rows) }()
		<-reached
		batch(t, l, step("INSERT INTO t (id, s) VALUES (-1, 'before')"))
		if n := l.Snapshots().Len(); n != 1 {
			t.Fatalf("%d snapshots live after a commit before the limit of the query, want the snapshot of the query", n)
		}
		c.set(t0.Add(snapshots.HoldMax + time.Nanosecond))
		batch(t, l, step("INSERT INTO t (id, s) VALUES (-2, 'after')"))
		if n := l.Snapshots().Len(); n != 0 {
			t.Errorf("%d snapshots live after a commit past the limit of the query, want none", n)
		}
		close(resume)
		wantReason(t, "the query that waited past the limit", <-done, reasons.SnapshotExpired)
		if !reflect.DeepEqual(rows.Rows, filled(multiview.ChunkKeys)) {
			t.Errorf("the query passed %d rows, want the first %d rows of the result", len(rows.Rows), multiview.ChunkKeys)
		}
	})
}

// filled returns the first n rows of the table that fill makes.
func filled(n int) [][]types.Value {
	rows := make([][]types.Value, n)
	for i := range rows {
		rows[i] = row(i64(int64(i+1)), str(fmt.Sprint(i+1)))
	}
	return rows
}
