package queryprocessor

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)")}, hold(snapshotHoldMax), nil); err != nil {
		t.Fatalf("a batch that held its snapshot for the limit = %v, want its commit", err)
	}
	committed := e.log.CommittedLSN()
	for _, sql := range []string{"INSERT INTO t (id, name, ok) VALUES (2, 'b', NULL)", "SELECT * FROM t"} {
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(sql)}, hold(snapshotHoldMax+time.Nanosecond), nil)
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
	const small = 2*queryChunkKeys + 10
	fill(t, l, small)
	// Each large row has more bytes than a chunk.
	large := strings.Repeat("x", queryChunkBytes+1)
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
	const n = 3 * queryChunkKeys
	fill(t, l, n)
	rows := &queryRows{wait: c.advance(snapshotHoldMax)}
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT * FROM t", nil, rows); err != nil || !reflect.DeepEqual(rows.Rows, filled(n)) {
		t.Errorf("a query that held its snapshot for the limit = %v with %d rows, want every row of the %d", err, len(rows.Rows), n)
	}
	rows = &queryRows{wait: c.advance(snapshotHoldMax + time.Nanosecond)}
	err := l.Query(t.Context(), tenant.Key{}, "SELECT * FROM t", nil, rows)
	wantReason(t, "a query that held its snapshot past the limit", err, reasons.SnapshotExpired)
	if !reflect.DeepEqual(rows.Rows, filled(queryChunkKeys)) {
		t.Errorf("the query past the limit passed %d rows, want the first %d rows of the result", len(rows.Rows), queryChunkKeys)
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
		fill(t, l, 2*queryChunkKeys)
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
		c.set(t0.Add(snapshotHoldMax + time.Nanosecond))
		batch(t, l, step("INSERT INTO t (id, s) VALUES (-2, 'after')"))
		if n := l.Snapshots().Len(); n != 0 {
			t.Errorf("%d snapshots live after a commit past the limit of the query, want none", n)
		}
		close(resume)
		wantReason(t, "the query that waited past the limit", <-done, reasons.SnapshotExpired)
		if !reflect.DeepEqual(rows.Rows, filled(queryChunkKeys)) {
			t.Errorf("the query passed %d rows, want the first %d rows of the result", len(rows.Rows), queryChunkKeys)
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

// The age of the oldest live snapshot is the leader time since the leader
// took it. After the release of the oldest one, it is the age of the next
// one. With no live snapshot, it is 0.
func TestTheAgeOfTheOldestSnapshot(t *testing.T) {
	c := &setClock{now: t0}
	s := newSnapshots(c.Now)
	if got := s.OldestAge(); got != 0 {
		t.Errorf("the age with no snapshot = %s, want 0", got)
	}
	older := s.add(1, t0)
	c.set(t0.Add(time.Minute))
	newer := s.add(2, c.Now())
	c.set(t0.Add(4 * time.Minute))
	if got := s.OldestAge(); got != 4*time.Minute {
		t.Errorf("the age with two snapshots = %s, want 4m0s", got)
	}
	s.release(older)
	if got := s.OldestAge(); got != 3*time.Minute {
		t.Errorf("the age after the release of the older snapshot = %s, want 3m0s", got)
	}
	s.release(newer)
	if got := s.OldestAge(); got != 0 {
		t.Errorf("the age after the release of every snapshot = %s, want 0", got)
	}
}

// endAll ends each live snapshot: a watched one at once through its
// function, in the order of the LSNs, and one that its holder checks at its
// next check. A snapshot that the registry adds before resume is ended too,
// and a watch of it ends it at once. After resume, a new snapshot lives.
func TestEndAllEndsEverySnapshotUntilResume(t *testing.T) {
	c := &setClock{now: t0}
	s := newSnapshots(c.Now)
	var ended []string
	watched := func(name string) func(error) {
		return func(err error) {
			if !isLeaderUnavailable(err) {
				t.Errorf("the end of %s has the error %v, want LEADER_UNAVAILABLE", name, err)
			}
			ended = append(ended, name)
		}
	}
	second := s.add(2, t0)
	s.watch(second, holderQuery, watched("second"))
	first := s.add(1, t0)
	s.watch(first, holderTransaction, watched("first"))
	checked := s.add(3, t0)

	end := dberr.New(reasons.LeaderUnavailable, "the shard stopped leading")
	s.endAll(end)
	if !reflect.DeepEqual(ended, []string{"first", "second"}) {
		t.Errorf("endAll ended %v, want first and second, in the order of their LSNs", ended)
	}
	if err := s.check(checked, holderTransaction); !isLeaderUnavailable(err) {
		t.Errorf("the check of a snapshot that endAll ended = %v, want LEADER_UNAVAILABLE", err)
	}
	later := s.add(4, t0)
	if err := s.check(later, holderQuery); !isLeaderUnavailable(err) {
		t.Errorf("the check of a snapshot added after endAll = %v, want LEADER_UNAVAILABLE", err)
	}
	s.watch(later, holderQuery, watched("later"))
	if !reflect.DeepEqual(ended, []string{"first", "second", "later"}) {
		t.Errorf("the watch of a snapshot added after endAll ended %v, want it ended at once", ended)
	}

	s.resume()
	fresh := s.add(5, t0)
	if err := s.check(fresh, holderQuery); err != nil {
		t.Errorf("the check of a snapshot added after resume = %v, want nil", err)
	}
	for _, snap := range []*Snapshot{first, second, checked, later, fresh} {
		s.release(snap)
	}
}

// isLeaderUnavailable reports whether err is LEADER_UNAVAILABLE.
func isLeaderUnavailable(err error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == reasons.LeaderUnavailable
}
