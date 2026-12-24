package queryprocessor

import (
	"errors"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// cursorCount is the State Machine as the Query Processor asks it, which
// counts the cursors of its views, their reads, and the cursors that are
// open when their view closes.
type cursorCount struct {
	Storage

	mu                    sync.Mutex
	opened, closed, scans int
	openAtTheCloseOfAView int
	// fail, when it is not nil, is the error of each new cursor, and
	// failClose the error of each close of a cursor.
	fail, failClose error
}

// countCursors counts the cursors of the views of l from now on.
func countCursors(l *Processor) *cursorCount {
	s := &cursorCount{Storage: l.storage}
	l.storage = s
	return s
}

// counts returns the numbers of the cursors that opened, that closed, and
// of their reads, since the last call.
func (s *cursorCount) counts() (opened, closed, scans int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	opened, closed, scans = s.opened, s.closed, s.scans
	s.opened, s.closed, s.scans = 0, 0, 0
	return opened, closed, scans
}

func (s *cursorCount) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return &countedView{View: v, s: s}, nil
}

// countedView is a view of a cursorCount.
type countedView struct {
	View
	s *cursorCount
	// open is the number of its cursors that are open.
	open int
}

func (v *countedView) Cursor() (cursor.RangeCursor, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.s.fail != nil {
		return nil, v.s.fail
	}
	c, err := v.View.Cursor()
	if err != nil {
		return nil, err
	}
	v.s.opened++
	v.open++
	return &countedCursor{RangeCursor: c, v: v}, nil
}

func (v *countedView) Close() error {
	v.s.mu.Lock()
	v.s.openAtTheCloseOfAView += v.open
	v.s.mu.Unlock()
	return v.View.Close()
}

// countedCursor is a cursor of a countedView.
type countedCursor struct {
	cursor.RangeCursor
	v *countedView
}

func (c *countedCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	c.v.s.mu.Lock()
	c.v.s.scans++
	c.v.s.mu.Unlock()
	return c.RangeCursor.Scan(lower, upper, fn)
}

func (c *countedCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	c.v.s.mu.Lock()
	c.v.s.scans++
	c.v.s.mu.Unlock()
	return c.RangeCursor.ScanReverse(lower, upper, fn)
}

func (c *countedCursor) Close() error {
	c.v.s.mu.Lock()
	c.v.s.closed++
	c.v.open--
	failClose := c.v.s.failClose
	c.v.s.mu.Unlock()
	return errors.Join(c.RangeCursor.Close(), failClose)
}

// A statement reads the rows of each scan and of each path through one
// cursor, which it keeps from one outer row to the next, and closes when it
// ends: a page of orders reads the lines of each order through the cursor
// of the subquery, and the invoices read each customer that they name once,
// for all the invoices of a batch. A query and a transaction both read so,
// and the rows are the rows of the statement.
func TestAStatementReadsEachScanAndPathThroughOneCursor(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	ordersAndLines(t, l)
	batch(t, l,
		step("CREATE TABLE c (id INT64, name STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE inv (id INT64, customer_id INT64, PRIMARY KEY (id), LINK customer (customer_id) TO c)"),
	)
	batch(t, l,
		step("INSERT INTO c (id, name) VALUES (1, 'ann'), (2, 'bob')"),
		step("INSERT INTO inv (id, customer_id) VALUES (10, 1), (11, 2), (12, 1)"),
	)
	count := countCursors(l)
	for _, c := range []struct {
		sql string
		// scans is the number of the reads: one of the outer scan, one of
		// the scan for each outer row, and one of each target of the path.
		scans int
		want  [][]types.Value
	}{
		{lines, 1 + 4, [][]types.Value{
			row(i64(1), arr(i64(1), i64(2))), row(i64(2), arr()), row(i64(3), arr(i64(1))), row(i64(4), arr(i64(1))),
		}},
		{"SELECT i.id, i.customer.name AS name FROM inv AS i", 1 + 2, [][]types.Value{
			row(i64(10), str("ann")), row(i64(11), str("bob")), row(i64(12), str("ann")),
		}},
	} {
		sameRows(t, "the query "+c.sql, query(t, l, c.sql), c.want)
		if opened, closed, scans := count.counts(); opened != 2 || closed != 2 || scans != c.scans {
			t.Errorf("the query %s opened %d cursors, closed %d, and read %d ranges through them, want 2, 2, and %d", c.sql, opened, closed, scans, c.scans)
		}
		sameRows(t, "the batch "+c.sql, batch(t, l, step(c.sql))[0], c.want)
		if opened, closed, scans := count.counts(); opened != 2 || closed != 2 || scans != c.scans {
			t.Errorf("the batch %s opened %d cursors, closed %d, and read %d ranges through them, want 2, 2, and %d", c.sql, opened, closed, scans, c.scans)
		}
	}
}

// A statement that fails closes the cursors that it opened.
func TestAStatementThatFailsClosesItsCursors(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	ordersAndLines(t, l)
	count := countCursors(l)
	sql := "SELECT o.id, ARRAY(SELECT l.n FROM l WHERE l.oid = o.id) AS ns, 1 / o.x AS y FROM o"
	err := l.Query(t.Context(), tenant.Key{}, sql, nil, &queryRows{})
	wantReason(t, "the query that divides by zero", err, reasons.DivisionByZero)
	if opened, closed, _ := count.counts(); opened != 2 || closed != 2 {
		t.Errorf("the query that failed opened %d cursors and closed %d, want 2 and 2", opened, closed)
	}
	tx := begin(t, l)
	steps := []Step{step(sql)}
	_, err = run(t.Context(), authorizer{}, l.router, tx, &batchRun{plans: &plancache.Cache{}, parsed: parseSteps(t, steps), steps: steps, auth: DataBatch(internalcap.MintLoopbackDataTx())}, nil, nil, firstStepAuth{}, false, stmtStats{})
	wantReason(t, "the statement that divides by zero", err, reasons.DivisionByZero)
	if opened, closed, _ := count.counts(); opened != 2 || closed != 2 {
		t.Errorf("the statement that failed opened %d cursors and closed %d, want 2 and 2", opened, closed)
	}
}

// A statement fails when it cannot open the cursor of a scan, or when the
// close of a cursor fails, with the error of the cursor.
func TestAStatementFailsWithTheErrorOfACursor(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	ordersAndLines(t, l)
	count := countCursors(l)
	for _, c := range []struct {
		what string
		// atClose is true when the close of the cursor fails, and else the
		// open fails.
		atClose bool
		err     error
	}{
		{"does not open", false, errors.New("the cursor does not open")},
		{"fails to close", true, errors.New("the cursor fails to close")},
	} {
		count.fail, count.failClose = c.err, nil
		if c.atClose {
			count.fail, count.failClose = nil, c.err
		}
		if err := l.Query(t.Context(), tenant.Key{}, lines, nil, &queryRows{}); !errors.Is(err, c.err) {
			t.Errorf("the query whose cursor %s = %v, want %v", c.what, err, c.err)
		}
		tx := begin(t, l)
		steps := []Step{step(lines)}
		if _, err := run(t.Context(), authorizer{}, l.router, tx, &batchRun{plans: &plancache.Cache{}, parsed: parseSteps(t, steps), steps: steps, auth: DataBatch(internalcap.MintLoopbackDataTx())}, nil, nil, firstStepAuth{}, false, stmtStats{}); !errors.Is(err, c.err) {
			t.Errorf("the statement whose cursor %s = %v, want %v", c.what, err, c.err)
		}
	}
}

// A query that waits past the limit of its snapshot, in its first row,
// loses its snapshot at the next commit, which closes the cursors of the
// query before its view. When the query goes on, the next read of its
// subquery fails with SNAPSHOT_EXPIRED. The subquery is in WHERE, which the
// query evaluates for a row before it passes the row: an item of the SELECT
// runs for a batch of rows before the first row of the batch. Its LIMIT
// keeps it from being a semi-join, which could read the lines once before
// the first row.
func TestTheEndOfTheSnapshotOfAQueryClosesItsCursorsFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &setClock{now: t0}
		l := newEnv(t, true).start(t, c)
		ordersAndLines(t, l)
		count := countCursors(l)
		reached, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		rows := &queryRows{wait: func() {
			once.Do(func() {
				close(reached)
				<-resume
			})
		}}
		done := make(chan error, 1)
		go func() {
			done <- l.Query(t.Context(), tenant.Key{}, "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM l WHERE l.oid = o.id LIMIT 1)", nil, rows)
		}()
		<-reached
		c.set(t0.Add(snapshots.HoldMax + time.Nanosecond))
		batch(t, l, step("INSERT INTO log (id) VALUES (1)"))
		close(resume)
		wantReason(t, "the query that waited past the limit", <-done, reasons.SnapshotExpired)
		count.mu.Lock()
		defer count.mu.Unlock()
		if count.opened != 2 || count.closed != 2 || count.openAtTheCloseOfAView != 0 {
			t.Errorf("the query opened %d cursors and closed %d, and %d were open when a view closed; want 2, 2, and 0", count.opened, count.closed, count.openAtTheCloseOfAView)
		}
	})
}

// arr returns the Array of the values vs.
func arr(vs ...types.Value) types.Value { return types.ArrayValue(vs) }

// sameRows fails the test when the result res does not have the rows want,
// in that order.
func sameRows(t *testing.T, what string, res exec.Result, want [][]types.Value) {
	t.Helper()
	if !reflect.DeepEqual(res.Rows, want) {
		t.Errorf("%s gives the rows %+v, want %+v", what, res.Rows, want)
	}
}
