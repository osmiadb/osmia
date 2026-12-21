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
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// setClock is a clock that stands still at the time that the test sets.
// Other goroutines can read it while the test sets it.
type setClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *setClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *setClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// advance returns the function that moves c forward by d, for the fit of a
// batch or the wait of a query. The function moves c once, at its first call.
func (c *setClock) advance(d time.Duration) func() {
	var once sync.Once
	return func() { once.Do(func() { c.set(c.Now().Add(d)) }) }
}

// fill creates the table t with the columns id and s, and inserts the rows
// with the ids from 1 up to n, each with the string of its id.
func fill(t testing.TB, l *Processor, n int) {
	t.Helper()
	batch(t, l, step("CREATE TABLE t (id INT64, s STRING, PRIMARY KEY (id))"))
	var sql strings.Builder
	sql.WriteString("INSERT INTO t (id, s) VALUES ")
	for id := 1; id <= n; id++ {
		if id > 1 {
			sql.WriteString(", ")
		}
		fmt.Fprintf(&sql, "(%d, '%d')", id, id)
	}
	batch(t, l, step(sql.String()))
}

// filled returns the first n rows of the table that fill makes.
func filled(n int) [][]types.Value {
	rows := make([][]types.Value, n)
	for i := range rows {
		rows[i] = row(i64(int64(i+1)), str(fmt.Sprint(i+1)))
	}
	return rows
}

// A batch that holds its snapshot up to the limit commits. A batch that
// holds it 1 ns longer fails with SNAPSHOT_EXPIRED at its commit, writes
// nothing, and does not run again, also when it only read. The clock moves
// in the fit of each batch, after its statements and before its commit.
func TestABatchThatHoldsItsSnapshotPastTheLimitFails(t *testing.T) {
	e := newEnv(t, true)
	metrics := newRecordedMetrics()
	c := &setClock{now: t0}
	l, err := startOn(t.Context(), e.log, e.machine.Views(), c, metrics)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step(createT))
	hold := func(d time.Duration) func([]exec.Result) error {
		move := c.advance(d)
		return func([]exec.Result) error {
			move()
			return nil
		}
	}
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)")}, hold(snapshots.HoldMax), nil); err != nil {
		t.Fatalf("a batch that held its snapshot for the limit = %v, want its commit", err)
	}
	committed := e.log.CommittedLSN()
	for _, sql := range []string{"INSERT INTO t (id, name, ok) VALUES (2, 'b', NULL)", "SELECT * FROM t"} {
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(sql)}, hold(snapshots.HoldMax+time.Nanosecond), nil)
		wantReason(t, "a batch of "+sql+" that held its snapshot past the limit", err, reasons.SnapshotExpired)
	}
	if after := e.log.CommittedLSN(); after != committed {
		t.Errorf("the batches past the limit committed the entries up to LSN %d after LSN %d, want none", after, committed)
	}
	checkRows(t, "SELECT after the batches", query(t, l, "SELECT * FROM t"), [][]types.Value{row(i64(1), str("a"), types.Null())})
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	if metrics.commits[kindBatch] != 2 || len(metrics.conflicts) != 0 {
		t.Errorf("the metrics have %v commits and %v conflicts, want 2 commits of %s and no conflict", metrics.commits, metrics.conflicts, kindBatch)
	}
	if n := l.Snapshots().Len(); n != 0 {
		t.Errorf("%d snapshots live after the batches ended, want 0", n)
	}
}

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

// tickClock is a clock that stands still until the test starts it. Then it
// moves forward by its tick at each read, as the time goes on while the
// Query Processor works.
type tickClock struct {
	mu   sync.Mutex
	now  time.Time
	tick time.Duration
}

func (c *tickClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(c.tick)
	return c.now
}

// start makes each later read move c forward by tick.
func (c *tickClock) start(tick time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tick = tick
}

// A query whose evaluation of one row passes the limit of its snapshot fails
// with SNAPSHOT_EXPIRED before it passes the row. The leader time moves one
// minute at each read once the query passed its first row. So the limit
// passes while the query evaluates the second row: json_contains of two
// arrays of objects, which compares the objects in pairs, and checks the
// limit as it goes. The first row is the first row of the result.
func TestAQueryFailsWhenTheEvaluationOfOneRowPassesTheLimit(t *testing.T) {
	c := &tickClock{now: t0}
	l := newEnv(t, true).start(t, c)
	batch(t, l, step("CREATE TABLE t (id INT64, doc JSON, PRIMARY KEY (id))"))
	const n = 400
	doc, candidate := make([]string, n), make([]string, n)
	for i := range n {
		doc[i] = fmt.Sprintf(`{"k":%d}`, i)
		candidate[i] = fmt.Sprintf(`{"k":%d}`, n-1-i)
	}
	array := func(elems []string) types.Value { return typestest.JSON("[" + strings.Join(elems, ",") + "]") }
	batch(t, l, step("INSERT INTO t (id, doc) VALUES (1, $p1), (2, $p2)", typestest.JSON("[]"), array(doc)))
	rows := &queryRows{wait: func() { c.start(time.Minute) }}
	err := l.Query(t.Context(), tenant.Key{}, "SELECT id, json_contains(doc, $p1) FROM t", paramsOf(array(candidate)), rows)
	wantReason(t, "a query whose evaluation of one row passed the limit", err, reasons.SnapshotExpired)
	if want := [][]types.Value{row(i64(1), types.BoolValue(false))}; !reflect.DeepEqual(rows.Rows, want) {
		t.Errorf("the query passed %d rows, want the first row alone, with FALSE", len(rows.Rows))
	}
	if got := l.Snapshots().Len(); got != 0 {
		t.Errorf("%d snapshots live after the query ended, want 0", got)
	}
}
