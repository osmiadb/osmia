package queryprocessor

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// setClock is a clock that stands still at the time that the test sets.
// Other goroutines can read it while the test sets it. mono is separate from
// now so set moves only the wall clock and never moves the monotonic reading
// backwards; advance moves both forward.
type setClock struct {
	mu   sync.Mutex
	now  time.Time
	mono time.Duration
}

func (c *setClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.now)
}

func (c *setClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.mono)
}

func (c *setClock) set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

// advance returns the function that moves c forward by d, for the fit of a
// batch or the wait of a query. The function moves c once, at its first call.
func (c *setClock) advance(d time.Duration) func() {
	return sync.OnceFunc(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.now = c.now.Add(d)
		c.mono += d
	})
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

// tickClock is a clock that stands still until the test starts it. Then it
// moves forward by its tick at each read, as the time goes on while the
// Query Processor works.
type tickClock struct {
	mu      sync.Mutex
	now     time.Time
	tick    time.Duration
	elapsed time.Duration
}

func (c *tickClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(c.tick)
	c.elapsed += c.tick
	return clock.WallOf(c.now)
}

func (c *tickClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(c.tick)
	c.elapsed += c.tick
	return clock.MonoFromElapsed(c.elapsed)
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

// TestSnapshotLifeIgnoresWallClockJumps checks that moving only the wall clock
// forward or backward neither expires a snapshot nor alters its reported age,
// while moving the monotonic clock past HoldMax expires both transactions and
// paged queries.
func TestSnapshotLifeIgnoresWallClockJumps(t *testing.T) {
	e := newEnv(t, true)
	c := &setClock{now: t0}
	l, err := startOn(t.Context(), e.log, e.machine.Views(), c, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO t (id) VALUES (1), (2), (3)"))

	// Forward +1h wall jump keeps both a transaction and a paged query alive with age 0.
	jumpFwd := func([]exec.Result) error {
		c.set(t0.Add(time.Hour))
		if age := l.Snapshots().OldestAge(); age != 0 {
			t.Errorf("OldestAge after +1h wall jump = %s, want 0", age)
		}
		return nil
	}
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id) VALUES (4)")}, jumpFwd, nil); err != nil {
		t.Fatalf("tx after +1h wall jump = %v, want commit", err)
	}
	var qRows queryRows
	qRows.wait = func() {
		c.set(t0.Add(2 * time.Hour))
		if age := l.Snapshots().OldestAge(); age != 0 {
			t.Errorf("query OldestAge after +1h wall jump = %s, want 0", age)
		}
	}
	if _, err := l.QueryPage(t.Context(), tenant.Key{}, "SELECT id FROM t ORDER BY id", nil, 2, "", &qRows); err != nil {
		t.Fatalf("paged query after +1h wall jump = %v, want success", err)
	}

	// Backward -1h wall jump followed by HoldMax+1ns monotonic advance expires both.
	backThenExpire := func(d time.Duration) func() {
		move := c.advance(d)
		return func() {
			c.set(t0.Add(-time.Hour))
			move()
		}
	}
	moveTx := backThenExpire(snapshots.HoldMax + time.Nanosecond)
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO t (id) VALUES (5)")}, func([]exec.Result) error {
		moveTx()
		return nil
	}, nil)
	wantReason(t, "tx after -1h wall jump and HoldMax+1ns mono", err, reasons.SnapshotExpired)

	moveQ := backThenExpire(snapshots.HoldMax + time.Nanosecond)
	qRows = queryRows{wait: moveQ}
	err = l.Query(t.Context(), tenant.Key{}, "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.id = t.id LIMIT 1) ORDER BY id", nil, &qRows)
	wantReason(t, "query after -1h wall jump and HoldMax+1ns mono", err, reasons.SnapshotExpired)
}
